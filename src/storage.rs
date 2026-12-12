//! One writer owns the dataset. No query or historical scan on the event path.
mod arrow;
mod index;
mod offline;
pub use offline::{export, local_market, rebuild, verify, verify_scope};

use crate::model::{Frame, Market, StorageConfig};
use anyhow::{Context, Result, ensure};
use arrow_array::{Array, Int64Array, RecordBatch, StringArray, UInt32Array, UInt64Array};
use chrono::{DateTime, Utc};
use index::{Facts, stamp};
use parquet::{
    arrow::{
        ArrowWriter,
        arrow_reader::{ParquetRecordBatchReader, ParquetRecordBatchReaderBuilder},
    },
    basic::{Compression, ZstdLevel},
    file::properties::WriterProperties,
};
use rusqlite::{Connection, OptionalExtension};
use serde_json::{Value, json};
use std::{
    fs::{self, File},
    io::Write,
    path::{Path, PathBuf},
    time::{Duration, Instant},
};

fn column<'a, T: 'static>(batch: &'a RecordBatch, name: &str) -> Result<&'a T> {
    batch
        .column_by_name(name)
        .and_then(|c| c.as_any().downcast_ref::<T>())
        .with_context(|| format!("expected column {name}"))
}
fn string<'a>(batch: &'a RecordBatch, name: &str, n: usize) -> Result<&'a str> {
    Ok(column::<StringArray>(batch, name)?.value(n))
}
fn reader(path: &Path) -> Result<ParquetRecordBatchReader> {
    Ok(ParquetRecordBatchReaderBuilder::try_new(File::open(path)?)?
        .with_batch_size(8192)
        .build()?)
}
fn props(level: i32) -> Result<WriterProperties> {
    Ok(WriterProperties::builder()
        .set_compression(Compression::ZSTD(ZstdLevel::try_new(level)?))
        .set_max_row_group_row_count(Some(50_000))
        .set_max_row_group_bytes(Some(16 << 20))
        .build())
}

const NS_PER_HOUR: i64 = 3_600_000_000_000;
type Rows = Vec<(String, String, String, String)>;
struct Segment {
    path: String,
    hour: i64,
    opened: Instant,
    writer: ArrowWriter<File>,
    facts: Facts,
}
struct Raw {
    path: String,
    hour: i64,
    opened: Instant,
    encoder: zstd::stream::write::Encoder<'static, File>,
    bytes: usize,
}

#[derive(Default)]
struct Counters {
    rows: usize,
    batches: usize,
    singles: usize,
    groups: usize,
    files: usize,
    bytes: u64,
    lost: usize,
}

/// Blocking single-writer API. Run on a dedicated thread.
pub struct Storage {
    root: PathBuf,
    db: Connection,
    cfg: StorageConfig,
    segment: Option<Segment>,
    raw: Option<Raw>,
    counts: Counters,
    dirty_days: std::collections::BTreeSet<String>,
    active: Vec<String>,
    _lock: File,
}

impl Storage {
    pub fn open(root: &Path, config: &StorageConfig) -> Result<Self> {
        ensure!(
            config.compression == "zstd"
                && config.file_size_mib > 0
                && config.seal_interval_seconds > 0,
            "invalid file settings"
        );
        props(config.compression_level)?;
        let lock = index::lock(root)?;
        let db_path = root.join(index::FILENAME);
        ensure!(
            db_path.try_exists()?
                || !["metadata", "orderbook", "quality"]
                    .iter()
                    .any(|d| root.join(d).is_dir()),
            "dataset index missing. Run index rebuild before collection"
        );
        let mut db = index::database(&db_path)?;
        let lost = index::recover(root, &mut db)?;
        let interrupted = db
            .query_row("SELECT value FROM state WHERE key='running'", [], |r| {
                r.get::<_, String>(0)
            })
            .optional()?
            .is_some();
        let active = active_ids(&db)?;
        db.execute(
            "INSERT OR REPLACE INTO state VALUES('running',?)",
            [stamp().to_string()],
        )?;
        let mut s = Self {
            active,
            root: root.to_owned(),
            db,
            cfg: config.clone(),
            segment: None,
            raw: None,
            counts: Counters {
                lost,
                ..Default::default()
            },
            dirty_days: Default::default(),
            _lock: lock,
        };
        if lost > 0 || interrupted {
            let last_ms: Option<i64> = s.db.query_row(
                "SELECT MAX(end_ms) FROM files WHERE kind='orderbook'",
                [],
                |r| r.get(0),
            )?;
            s.quality(&json!({"at_ms":Utc::now().timestamp_millis(),"gaps":[{"reason":"unpublished_tail","files":lost,"interrupted":interrupted,"last_committed_ms":last_ms,"until":"next_snapshot"}]}))?;
        }
        Ok(s)
    }
    pub fn metrics(&self) -> Value {
        let c = &self.counts;
        json!({"rows":c.rows,"arrow_batches":c.batches,"events_per_arrow_batch":c.rows as f64 / c.batches.max(1) as f64,
            "single_row_batches":c.singles,"parquet_write_calls":c.batches,"row_groups_written":c.groups,
            "files":c.files,"bytes":c.bytes,"recovery_pending":c.lost})
    }
    fn limit(&self) -> usize {
        (self.cfg.file_size_mib as usize).saturating_mul(1 << 20)
    }
    pub fn write(&mut self, batch: Vec<Frame>) -> Result<()> {
        // Split only at a change in UTC hour. Preserve per-connection arrival order.
        for frames in batch.chunk_by(|a, b| {
            a.received_timestamp_ns.div_euclid(NS_PER_HOUR)
                == b.received_timestamp_ns.div_euclid(NS_PER_HOUR)
        }) {
            let hour = frames[0].received_timestamp_ns.div_euclid(NS_PER_HOUR);
            if self.segment.as_ref().is_some_and(|s| s.hour != hour) {
                self.seal()?;
            }
            if self.cfg.save_raw {
                self.append_raw(hour, frames)?;
            }
            if !frames.iter().any(|f| !f.events.is_empty()) {
                continue;
            }
            let mut initial = Facts {
                kind: "orderbook".to_owned(),
                ..Default::default()
            };
            let facts = self
                .segment
                .as_mut()
                .map(|s| &mut s.facts)
                .unwrap_or(&mut initial);
            let batch = arrow::batch(frames, facts)?;
            if self.segment.is_none() {
                let prefix = DateTime::from_timestamp_nanos(frames[0].received_timestamp_ns)
                    .format("date=%Y-%m-%d/hour=%H");
                let path = format!("orderbook/{prefix}/part-{}.parquet", stamp());
                let file = index::create(&self.root, &self.db, &path)?;
                let writer = ArrowWriter::try_new(
                    file,
                    batch.schema(),
                    Some(props(self.cfg.compression_level)?),
                )?;
                self.segment = Some(Segment {
                    path,
                    hour,
                    opened: Instant::now(),
                    writer,
                    facts: initial,
                });
            }
            let limit = self.limit();
            let segment = self.segment.as_mut().unwrap();
            segment.writer.write(&batch)?;
            self.counts.batches += 1;
            self.counts.rows += batch.num_rows();
            self.counts.singles += usize::from(batch.num_rows() == 1);
            if segment.writer.bytes_written() + segment.writer.in_progress_size() >= limit {
                self.seal()?;
            }
        }
        self.tick()
    }

    fn append_raw(&mut self, hour: i64, frames: &[Frame]) -> Result<()> {
        if self.raw.as_ref().is_some_and(|s| s.hour != hour) {
            self.seal_raw()?;
        }
        for f in frames {
            let Some(bytes) = &f.raw else {
                continue;
            };
            if self.raw.is_none() {
                let prefix = DateTime::from_timestamp_nanos(f.received_timestamp_ns)
                    .format("date=%Y-%m-%d/hour=%H");
                let path = format!("raw/{prefix}/part-{}.jsonl.zst", stamp());
                let file = index::create(&self.root, &self.db, &path)?;
                let encoder = zstd::stream::write::Encoder::new(file, self.cfg.compression_level)?;
                self.raw = Some(Raw {
                    path,
                    hour,
                    opened: Instant::now(),
                    encoder,
                    bytes: 0,
                });
            }
            let raw = self.raw.as_mut().unwrap();
            write!(
                raw.encoder,
                "{{\"connection_id\":{},\"connection_epoch\":{},\"receive_sequence\":{},\"received_timestamp_ns\":{},\"raw\":",
                f.connection_id, f.connection_epoch, f.receive_sequence, f.received_timestamp_ns
            )?;
            serde_json::to_writer(&mut raw.encoder, std::str::from_utf8(bytes)?)?;
            raw.encoder.write_all(b"}\n")?;
            raw.bytes += bytes.len();
        }
        if self.raw.as_ref().is_some_and(|s| s.bytes >= self.limit()) {
            self.seal_raw()?;
        }
        Ok(())
    }

    pub fn tick(&mut self) -> Result<()> {
        let max = Duration::from_secs(self.cfg.seal_interval_seconds);
        if self
            .segment
            .as_ref()
            .is_some_and(|s| s.opened.elapsed() >= max)
        {
            self.seal()?;
        }
        if self.raw.as_ref().is_some_and(|s| s.opened.elapsed() >= max) {
            self.seal_raw()?;
        }
        Ok(())
    }

    fn seal_raw(&mut self) -> Result<()> {
        if let Some(raw) = self.raw.take() {
            let file = raw.encoder.finish()?;
            let len = file.metadata()?.len();
            index::publish(file, &self.root.join(&raw.path))?;
            self.db
                .execute("DELETE FROM pending WHERE path=?", [&raw.path])?;
            self.counts.bytes += len;
        }
        Ok(())
    }

    fn seal(&mut self) -> Result<()> {
        let Some(mut seg) = self.segment.take() else {
            return Ok(());
        };
        seg.writer.append_key_value_metadata(seg.facts.kv()?);
        let file = seg.writer.inner().try_clone()?;
        let footer = seg.writer.close()?;
        self.counts.groups += footer.num_row_groups();
        self.finish_file(&seg.path, seg.facts, file, &[])?;
        self.counts.files += 1;
        Ok(())
    }
    fn finish_file(
        &mut self,
        path: &str,
        facts: Facts,
        file: File,
        markets: &[(String, String, String, String)],
    ) -> Result<()> {
        let len = file.metadata()?.len();
        index::publish(file, &self.root.join(path))?;
        let tx = self.db.transaction()?;
        index::inventory(&tx, &self.root, path, &facts)?;
        for (id, slug, _, body) in markets {
            index::market(&tx, id, slug, facts.start, body)?;
        }
        tx.execute("DELETE FROM pending WHERE path=?", [path])?;
        tx.commit()?;
        self.counts.bytes += len;
        let date = day(facts.start)?;
        if self.dirty_days.insert(date.clone()) && self.dirty_days.len() > 1 {
            self.summarize(Some(&date))?;
        }
        Ok(())
    }
    fn auxiliary(&mut self, kind: &str, ms: i64, rows: Rows) -> Result<()> {
        if rows.is_empty() {
            return Ok(());
        }
        let day = day(ms)?;
        let path = if matches!(kind, "coverage" | "gaps") {
            format!("quality/date={day}/{kind}-{}.parquet", stamp())
        } else {
            format!("metadata/{kind}/date={day}/part-{}.parquet", stamp())
        };
        let file = index::create(&self.root, &self.db, &path)?;
        let batch = arrow::aux(ms, &rows)?;
        let mut writer = ArrowWriter::try_new(
            file.try_clone()?,
            batch.schema(),
            Some(props(self.cfg.compression_level)?),
        )?;
        let facts = Facts {
            kind: kind.into(),
            rows: rows.len(),
            start: ms,
            end: ms,
            markets: rows
                .iter()
                .map(|r| r.0.clone())
                .filter(|s| !s.is_empty())
                .collect(),
            assets: rows
                .iter()
                .map(|r| r.2.clone())
                .filter(|s| !s.is_empty())
                .collect(),
        };
        writer.append_key_value_metadata(facts.kv()?);
        writer.write(&batch)?;
        writer.close()?;
        self.finish_file(
            &path,
            facts,
            file,
            if kind == "markets" { &rows } else { &[] },
        )
    }

    pub fn metadata(&mut self, markets: &[Market]) -> Result<()> {
        let ms = Utc::now().timestamp_millis();
        let mut records = Rows::new();
        let mut assets = Rows::new();
        let mut events = Rows::new();
        let mut series = Rows::new();
        {
            let mut find = self.db.prepare("SELECT body FROM markets WHERE id=?")?;
            for m in markets {
                let body = serde_json::to_string(m)?;
                let previous: Option<String> = find.query_row([&m.id], |r| r.get(0)).optional()?;
                if previous.as_ref() == Some(&body) {
                    continue;
                }
                records.push((m.id.clone(), m.slug.clone(), String::new(), body));
                for o in &m.outcomes {
                    assets.push((
                        m.id.clone(),
                        m.slug.clone(),
                        o.asset_id.clone(),
                        serde_json::to_string(o)?,
                    ));
                }
                for (ids, items) in [(&m.series_ids, &mut series), (&m.event_ids, &mut events)] {
                    for id in ids {
                        items.push((
                            m.id.clone(),
                            m.slug.clone(),
                            String::new(),
                            serde_json::to_string(&json!({"id":id}))?,
                        ));
                    }
                }
            }
        }
        // Register the market version last. A failed companion write will be retried on restart.
        self.auxiliary("series", ms, series)?;
        self.auxiliary("events", ms, events)?;
        self.auxiliary("assets", ms, assets)?;
        self.auxiliary("markets", ms, records)?;
        // Metadata receives the full current selection. Avoid a transaction if unchanged.
        let mut next = markets
            .iter()
            .filter(|m| m.selected)
            .map(|m| m.id.clone())
            .collect::<Vec<_>>();
        next.sort_unstable();
        next.dedup();
        if next != self.active {
            self.db.execute(
                "INSERT OR REPLACE INTO state VALUES('active',?)",
                [serde_json::to_string(&next)?],
            )?;
            self.active = next;
        }
        Ok(())
    }
    pub fn quality(&mut self, report: &Value) -> Result<()> {
        let ms = report["at_ms"]
            .as_i64()
            .unwrap_or_else(|| Utc::now().timestamp_millis());
        for kind in ["coverage", "gaps"] {
            let Some(items) = report[kind].as_array() else {
                continue;
            };
            let mut rows = Rows::new();
            for item in items {
                rows.push((
                    item["market_id"].as_str().unwrap_or_default().to_owned(),
                    String::new(),
                    item["asset_id"].as_str().unwrap_or_default().to_owned(),
                    serde_json::to_string(item)?,
                ));
            }
            self.auxiliary(kind, ms, rows)?;
        }
        Ok(())
    }
    pub fn close(&mut self) -> Result<()> {
        self.seal_raw()?;
        self.seal()?;
        self.summarize(None)?;
        self.db
            .execute("DELETE FROM state WHERE key='running'", [])?;
        Ok(())
    }
    fn summarize(&mut self, except: Option<&str>) -> Result<()> {
        // Restrict the aggregate to the UTC day being closed, regardless of historical depth.
        for day in &self.dirty_days {
            if except == Some(day.as_str()) {
                continue;
            }
            let start = chrono::NaiveDate::parse_from_str(day, "%Y-%m-%d")?
                .and_hms_opt(0, 0, 0)
                .unwrap()
                .and_utc()
                .timestamp_millis();
            let mut query=self.db.prepare("SELECT kind,COUNT(*),SUM(rows),SUM(bytes) FROM files WHERE start_ms>=? AND start_ms<? GROUP BY kind")?;
            let summary=query.query_map([start,start+86_400_000],|r|{
                Ok(json!({"kind":r.get::<_,String>(0)?,"files":r.get::<_,i64>(1)?,"rows":r.get::<_,i64>(2)?,"bytes":r.get::<_,i64>(3)?}))
            })?.collect::<rusqlite::Result<Vec<_>>>()?;
            index::atomic_json(
                &self.root.join(format!("quality/date={day}/manifest.json")),
                &json!({"date":day,"schema_version":1,"summary":summary}),
            )?;
        }
        self.dirty_days.retain(|d| except == Some(d.as_str()));
        Ok(())
    }
    pub fn finish(mut self) -> Result<()> {
        self.close()
    }
}
fn day(ms: i64) -> Result<String> {
    Ok(DateTime::from_timestamp_millis(ms)
        .context("invalid time")?
        .format("%Y-%m-%d")
        .to_string())
}

fn active_ids(db: &Connection) -> Result<Vec<String>> {
    let stored: Option<String> = db
        .query_row("SELECT value FROM state WHERE key='active'", [], |r| {
            r.get(0)
        })
        .optional()?;
    Ok(match stored {
        Some(body) => serde_json::from_str(&body)?,
        None => vec![],
    })
}
/// Read only the last selected market set. Callers still refresh eligibility before subscribing.
pub fn active_markets(root: &Path) -> Result<Vec<Market>> {
    if !root.join(index::FILENAME).is_file() {
        return Ok(vec![]);
    }
    let db = index::read_db(root)?;
    let ids = active_ids(&db)?;
    let mut find = db.prepare("SELECT body FROM markets WHERE id=?")?;
    ids.iter()
        .map(|id| {
            let body: String = find.query_row([id], |row| row.get(0))?;
            Ok(serde_json::from_str(&body)?)
        })
        .collect()
}
