//! Offline tools intentionally do not run as part of ingestion.
use super::*;
use arrow_array::{BooleanArray, ListArray, StructArray};
use arrow_select::filter::filter_record_batch;
use rusqlite::params;
use std::{
    collections::{BTreeMap, HashMap, HashSet},
    io::BufWriter,
};

pub fn local_market(root: &Path, slug: &str) -> Result<Value> {
    if !root.join(index::FILENAME).is_file() {
        return Ok(Value::Null);
    }
    let db = index::read_db(root)?;
    let row: Option<(String, String)> = db
        .query_row(
            "SELECT id,body FROM markets WHERE slug=? ORDER BY observed_ms DESC LIMIT 1",
            [slug],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?;
    let Some((id, body)) = row else {
        return Ok(Value::Null);
    };
    let market: Value = serde_json::from_str(&body)?;
    Ok(db.query_row("SELECT COUNT(*),MIN(start_ms),MAX(end_ms) FROM files JOIN market_files USING(path) WHERE id=? AND kind='orderbook'",[id], |r| {
        Ok(json!({"market":market,"files":r.get::<_,i64>(0)?,"min_file_ms":r.get::<_,Option<i64>>(1)?,"max_file_ms":r.get::<_,Option<i64>>(2)?}))
    })?)
}

fn walk(root: &Path, path: &Path, paths: &mut Vec<String>) -> Result<()> {
    if !path.try_exists()? {
        return Ok(());
    }
    for entry in fs::read_dir(path)? {
        let entry = entry?;
        let kind = entry.file_type()?;
        if kind.is_dir() {
            walk(root, &entry.path(), paths)?;
        }
        if kind.is_file() && entry.path().extension().is_some_and(|s| s == "parquet") {
            paths.push(
                entry
                    .path()
                    .strip_prefix(root)?
                    .to_str()
                    .context("not a UTF8 path")?
                    .to_owned(),
            );
        }
    }
    Ok(())
}
pub fn rebuild(root: &Path) -> Result<Value> {
    ensure!(root.is_dir(), "missing dataset");
    let _lock = index::lock(root)?;
    let mut paths = vec![];
    for folder in ["orderbook", "quality", "metadata"] {
        walk(root, &root.join(folder), &mut paths)?;
    }
    ensure!(!paths.is_empty(), "no finalized data to rebuild");
    paths.sort();
    let staging = root
        .join("state")
        .join(format!("rebuild-{}.sqlite", stamp()));
    let mut db = index::database(&staging)?;
    let tx = db.transaction()?;
    for path in &paths {
        index::insert_from_file(&tx, root, path).with_context(|| format!("cannot index {path}"))?;
    }
    tx.commit()?;
    drop(db);
    let dest = root.join(index::FILENAME);
    if dest.try_exists()? {
        fs::hard_link(
            &dest,
            root.join("state")
                .join(format!("backup-{}.sqlite", stamp())),
        )?;
    }
    fs::rename(staging, dest)?;
    File::open(root.join("state"))?.sync_all()?;
    Ok(json!({"indexed_files":paths.len()}))
}

#[derive(Default)]
struct Audit {
    last: HashMap<(u32, u64), (u64, u32)>,
    seen: HashMap<(u32, u64, String), Receipt>,
    gaps: Boundaries,
    pending: HashSet<(u32, u64, String)>,
    by_asset: HashMap<String, HashSet<String>>,
    before_snapshot: u64,
    unmapped: u64,
    snapshots: u64,
    deltas: u64,
    books: HashMap<String, Replay>,
    applied: u64,
}

#[derive(Clone, Copy)]
struct Receipt {
    sequence: u64,
    ns: i64,
}

#[derive(Default)]
struct Boundaries {
    // Keyed by connection, epoch and frame. A damaged frame can have no
    // order book rows, so also check the interval since the last snapshot.
    damaged: BTreeMap<(u32, u64, u64), HashSet<String>>,
    timed: HashMap<u32, Vec<TimedGap>>,
}

struct TimedGap {
    at: i64,
    decode: bool,
    affected: HashSet<String>,
}

impl Boundaries {
    fn record(&mut self, v: &Value) {
        let Some(connection) = v["connection_id"].as_u64() else {
            return;
        };
        let connection = connection as u32;
        let affected = v["asset_ids"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(Value::as_str)
            .map(str::to_owned);
        if v["error_type"] == "book_decode"
            && let (Some(epoch), Some(seq)) = (
                v["connection_epoch"].as_u64(),
                v["receive_sequence"].as_u64(),
            )
        {
            // Newly interrupted and already interrupted assets can share a frame.
            self.damaged
                .entry((connection, epoch, seq))
                .or_default()
                .extend(affected);
        } else if let Some(at) = v["at_ns"].as_i64() {
            self.timed.entry(connection).or_default().push(TimedGap {
                at,
                decode: v["reason"] == "undecodable book update",
                affected: affected.collect(),
            });
        }
    }

    // Use the same closed frame interval for audit and replay. A snapshot
    // checks its own frame. Legacy outages only have a receipt timestamp.
    fn blocks(
        &self,
        (c, epoch): (u32, u64),
        asset: &str,
        snapshot: Receipt,
        received: Receipt,
    ) -> bool {
        let affects = |ids: &HashSet<String>| ids.is_empty() || ids.contains(asset);
        if !self.damaged.is_empty()
            && self
                .damaged
                .range((c, epoch, snapshot.sequence)..=(c, epoch, received.sequence))
                .any(|(_, ids)| affects(ids))
        {
            return true;
        }
        self.timed.get(&c).is_some_and(|items| {
            items.iter().any(|g| {
                (g.at > snapshot.ns || (g.decode && g.at == snapshot.ns))
                    && g.at <= received.ns
                    && affects(&g.affected)
            })
        })
    }
}
impl Audit {
    fn observe(&mut self, b: &RecordBatch) -> Result<()> {
        let changes = column::<ListArray>(b, "price_changes")?;
        let assets = column::<StringArray>(b, "asset_id")?;
        let ts = column::<Int64Array>(b, "received_timestamp_ns")?;
        for i in 0..b.num_rows() {
            let c = column::<UInt32Array>(b, "connection_id")?.value(i);
            let epoch = column::<UInt64Array>(b, "connection_epoch")?.value(i);
            let order = (
                column::<UInt64Array>(b, "receive_sequence")?.value(i),
                column::<UInt32Array>(b, "message_index")?.value(i),
            );
            if let Some(last) = self.last.insert((c, epoch), order) {
                ensure!(
                    order > last,
                    "nonmonotonic message in connection {c} epoch {epoch}: {last:?} then {order:?}"
                );
            }
            let received = Receipt {
                sequence: order.0,
                ns: ts.value(i),
            };
            let market = string(b, "market_id", i)?;
            let mut check = |id: &str, snapshot: bool, delta: bool| -> Result<()> {
                if let Some(ids) = self.by_asset.get(id) {
                    ensure!(ids.contains(market), "wrong market {market} for asset {id}");
                } else {
                    self.unmapped += 1;
                }
                let key = (c, epoch, id.to_owned());
                if snapshot {
                    self.snapshots += 1;
                    if !self.gaps.blocks((c, epoch), id, received, received) {
                        self.seen.insert(key, received);
                    }
                } else if delta {
                    self.deltas += 1;
                    if self.seen.get(&key).is_none_or(|&snapshot| {
                        self.gaps.blocks((c, epoch), id, snapshot, received)
                    }) {
                        self.before_snapshot += 1;
                        self.pending.insert(key);
                    }
                }
                Ok(())
            };
            if !changes.is_null(i) {
                let group = changes.value(i);
                let values = group
                    .as_any()
                    .downcast_ref::<StructArray>()
                    .context("missing changes")?;
                let ids = values
                    .column_by_name("asset_id")
                    .and_then(|a| a.as_any().downcast_ref::<StringArray>())
                    .context("missing asset IDs")?;
                for id in ids.iter().flatten() {
                    check(id, false, true)?;
                }
            } else if !assets.is_null(i) {
                check(
                    assets.value(i),
                    string(b, "event_type", i)? == "book",
                    false,
                )?;
            }
        }
        Ok(())
    }
}
pub fn verify(root: &Path, deep: bool) -> Result<Value> {
    verify_scope(root, deep, None, i64::MIN, i64::MAX)
}

fn ranged(b: &RecordBatch, id: Option<&str>, from: i64, to: i64) -> Result<RecordBatch> {
    let markets = column::<StringArray>(b, "market_id")?;
    let recv = column::<Int64Array>(b, "received_timestamp_ns")?;
    let mask = BooleanArray::from_iter((0..b.num_rows()).map(|i| {
        Some(
            id.is_none_or(|m| markets.value(i) == m)
                && (from..to).contains(&recv.value(i).div_euclid(1_000_000)),
        )
    }));
    Ok(filter_record_batch(b, &mask)?)
}

struct IndexedFile {
    path: String,
    kind: String,
    rows: i64,
    bytes: i64,
}

struct VerifyPlan {
    mid: Option<String>,
    files: Vec<IndexedFile>,
    pending: i64,
}

// Keep only owned index entries. No SQLite cursor or transaction may span file I/O.
fn verify_plan(root: &Path, slug: Option<&str>, from_ms: i64, to_ms: i64) -> Result<VerifyPlan> {
    let mut db = index::read_db(root)?;
    let tx = db.transaction()?;
    let mid: Option<String> = match slug {
        Some(slug) => Some(
            tx.query_row(
                "SELECT id FROM markets WHERE slug=? ORDER BY observed_ms DESC LIMIT 1",
                [slug],
                |r| r.get(0),
            )
            .context("market unavailable in local index")?,
        ),
        None => None,
    };
    let sql = "SELECT path,kind,rows,bytes FROM files
        WHERE (kind<>'orderbook' OR (end_ms>=?1 AND start_ms<?2))
          AND (?3 IS NULL OR kind='gaps' OR path IN (SELECT path FROM market_files WHERE id=?3))
        ORDER BY CASE WHEN kind='assets' THEN 0 WHEN kind='gaps' THEN 1 ELSE 2 END,substr(path,-27),path";
    let files = tx
        .prepare(sql)?
        .query_map(params![from_ms, to_ms, mid], |row| {
            Ok(IndexedFile {
                path: row.get(0)?,
                kind: row.get(1)?,
                rows: row.get(2)?,
                bytes: row.get(3)?,
            })
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let pending = tx.query_row("SELECT count(*) FROM pending", [], |r| r.get(0))?;
    tx.commit()?;
    Ok(VerifyPlan {
        mid,
        files,
        pending,
    })
}

/// Event ranges are half open. Read all versions of matching asset mappings,
/// including versions observed before the first requested event.
pub fn verify_scope(
    root: &Path,
    deep: bool,
    slug: Option<&str>,
    from_ms: i64,
    to_ms: i64,
) -> Result<Value> {
    ensure!(from_ms < to_ms, "empty time range");
    let plan = verify_plan(root, slug, from_ms, to_ms)?;
    verify_files(root, deep, slug, from_ms, to_ms, plan)
}

fn verify_files(
    root: &Path,
    deep: bool,
    slug: Option<&str>,
    from_ms: i64,
    to_ms: i64,
    plan: VerifyPlan,
) -> Result<Value> {
    let VerifyPlan {
        mid,
        files,
        pending,
    } = plan;
    let scanned = files.len();
    let mut rows = 0usize;
    let mut audit = Audit::default();
    let mut gaps = 0usize;
    let mut latest: HashMap<String, bool> = HashMap::new();
    let mut ids = HashSet::new();
    let scoped = mid.is_some() || from_ms != i64::MIN || to_ms != i64::MAX;
    for file in files {
        let rel = file.path;
        let kind = file.kind;
        let path = index::safe(root, &rel)?;
        let facts = Facts::from_file(&path).with_context(|| format!("verify {rel}"))?;
        ensure!(
            facts.rows as i64 == file.rows
                && facts.kind == kind
                && fs::metadata(&path)?.len() as i64 == file.bytes,
            "file differs from index: {rel}"
        );
        let contextual = matches!(kind.as_str(), "coverage" | "gaps");
        if !(deep || contextual || scoped && matches!(kind.as_str(), "orderbook" | "assets")) {
            if kind == "orderbook" {
                rows += facts.rows;
            }
            continue;
        }
        let mut decoded = 0;
        for b in reader(&path)? {
            let b = b?;
            decoded += b.num_rows();
            match kind.as_str() {
                "orderbook" => {
                    let view = if scoped {
                        ranged(&b, mid.as_deref(), from_ms, to_ms)?
                    } else {
                        b
                    };
                    rows += view.num_rows();
                    if deep {
                        audit.observe(&view).with_context(|| format!("in {rel}"))?;
                        if mid.is_some() {
                            audit.replay(&view)?;
                        }
                    }
                }
                "assets" => {
                    for i in 0..b.num_rows() {
                        let market = string(&b, "market_id", i)?;
                        if mid.as_deref().is_some_and(|v| v != market) {
                            continue;
                        }
                        let asset = string(&b, "asset_id", i)?;
                        ids.insert(asset.to_owned());
                        audit
                            .by_asset
                            .entry(asset.to_owned())
                            .or_default()
                            .insert(market.to_owned());
                    }
                }
                "coverage" | "gaps" => {
                    for i in 0..b.num_rows() {
                        let market = string(&b, "market_id", i)?;
                        if !market.is_empty() && mid.as_deref().is_some_and(|v| v != market) {
                            continue;
                        }
                        let v: Value = serde_json::from_str(string(&b, "payload", i)?)?;
                        if kind == "gaps" {
                            if mid.is_none() || relevant_gap(&v, &ids) {
                                gaps += usize::from(v["continuation"] != true);
                                if deep {
                                    audit.gaps.record(&v);
                                }
                            }
                            continue;
                        }
                        let ready = match v.get("first_snapshot_ns") {
                            Some(first) => !first.is_null(),
                            None => {
                                !v["first_snapshot_at"].is_null()
                                    || !v["first_snapshot_at_ns"].is_null()
                                    || v["snapshot_count"].as_u64().unwrap_or(0) > 0
                                    || v["snapshots"].as_u64().unwrap_or(0) > 0
                            }
                        };
                        latest.insert(string(&b, "asset_id", i)?.to_owned(), ready);
                    }
                }
                _ => {}
            }
        }
        ensure!(decoded == facts.rows, "decoded row mismatch: {rel}");
    }
    let mut result = json!({"files":scanned,"rows":rows,"deep":deep,"known_gaps":gaps,"pending_files":pending,
        "coverage_assets":latest.len(),"missing_initial_snapshots":latest.values().filter(|&&x|!x).count()});
    if scoped {
        result["scope"] = json!({"slug":slug,"from_ms":from_ms,"to_ms":to_ms,"coverage_and_gaps":"market history"});
    }
    if deep {
        result["deep_audit"] = json!({"snapshots":audit.snapshots,"delta_entries":audit.deltas,"before_snapshot":audit.before_snapshot,
            "unmapped_entries":audit.unmapped,"asset_epochs_before_snapshot":audit.pending.len()});
        if mid.is_some() {
            result["deep_audit"]["replay"] = json!({"updates_applied":audit.applied,"asset_books":audit.books.len(),
                "last_depth":audit.books.iter().map(|(id,book)|(id,book.levels.len())).collect::<std::collections::BTreeMap<_,_>>()});
        }
    }
    Ok(result)
}
fn relevant_gap(v: &Value, assets: &HashSet<String>) -> bool {
    v["asset_ids"].as_array().is_none_or(|ids| {
        ids.is_empty()
            || ids
                .iter()
                .filter_map(Value::as_str)
                .any(|id| assets.contains(id))
    })
}

struct ExportPlan {
    id: String,
    body: String,
    paths: Vec<String>,
    auxiliary: Vec<(String, String)>,
}

fn export_plan(root: &Path, slug: &str, from_ms: i64, to_ms: i64) -> Result<ExportPlan> {
    let mut db = index::read_db(root)?;
    let tx = db.transaction()?;
    let (id, body): (String, String) = tx
        .query_row(
            "SELECT id,body FROM markets WHERE slug=? ORDER BY observed_ms DESC LIMIT 1",
            [slug],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .context("market unavailable in local index")?;
    let sql = "SELECT path FROM files JOIN market_files USING(path)
        WHERE id=?1 AND kind='orderbook' AND end_ms>=?2 AND start_ms<?3
        ORDER BY substr(path,-27),path";
    let paths = tx
        .prepare(sql)?
        .query_map(params![id, from_ms, to_ms], |r| r.get(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let sql = "SELECT kind,path FROM files
        WHERE (kind IN ('markets','coverage') AND path IN (SELECT path FROM market_files WHERE id=?))
           OR kind='gaps'
        ORDER BY kind DESC,start_ms,path";
    let auxiliary = tx
        .prepare(sql)?
        .query_map([&id], |r| Ok((r.get(0)?, r.get(1)?)))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    tx.commit()?;
    Ok(ExportPlan {
        id,
        body,
        paths,
        auxiliary,
    })
}

// Execute the filter against the file index first. Arrow filtering preserves list nesting.
pub fn export(
    root: &Path,
    slug: &str,
    from_ms: i64,
    to_ms: i64,
    out: &Path,
    jsonl: bool,
) -> Result<Value> {
    ensure!(from_ms < to_ms, "empty time range");
    let plan = export_plan(root, slug, from_ms, to_ms)?;
    export_files(root, from_ms, to_ms, out, jsonl, plan)
}

fn export_files(
    root: &Path,
    from_ms: i64,
    to_ms: i64,
    out: &Path,
    jsonl: bool,
    plan: ExportPlan,
) -> Result<Value> {
    let ExportPlan {
        id,
        body,
        paths,
        auxiliary,
    } = plan;
    let market: Market = serde_json::from_str(&body)?;
    let mut assets: HashSet<String> = market.outcomes.iter().map(|a| a.asset_id.clone()).collect();
    let data_name = if jsonl {
        "orderbook.jsonl"
    } else {
        "orderbook.parquet"
    };
    fs::create_dir_all(out)?;
    for name in [data_name, "market.json", "metadata.jsonl", "quality.jsonl"] {
        ensure!(
            !out.join(name).try_exists()?,
            "output already exists: {name}"
        );
    }
    let mut count = 0usize;
    let mut parquet: Option<ArrowWriter<File>> = None;
    let mut lines: Option<BufWriter<File>> = None;
    for rel in paths {
        for b in reader(&index::safe(root, &rel)?)? {
            let b = b?;
            let b = ranged(&b, Some(&id), from_ms, to_ms)?;
            if b.num_rows() == 0 {
                continue;
            }
            count += b.num_rows();
            if jsonl {
                let file = match &mut lines {
                    Some(f) => f,
                    None => lines.insert(BufWriter::new(File::create_new(out.join(data_name))?)),
                };
                for n in 0..b.num_rows() {
                    serde_json::to_writer(&mut *file, &arrow::event_json(&b, n)?)?;
                    writeln!(file)?;
                }
            } else {
                let writer = match &mut parquet {
                    Some(w) => w,
                    None => parquet.insert(ArrowWriter::try_new(
                        File::create_new(out.join(data_name))?,
                        b.schema(),
                        Some(props(1)?),
                    )?),
                };
                writer.write(&b)?;
            }
        }
    }
    if let Some(w) = parquet {
        w.close()?;
    }
    if let Some(mut f) = lines {
        f.flush()?;
    }
    let mut versions = BufWriter::new(File::create_new(out.join("metadata.jsonl"))?);
    let mut quality = BufWriter::new(File::create_new(out.join("quality.jsonl"))?);
    for (kind, path) in auxiliary {
        for b in reader(&index::safe(root, &path)?)? {
            let b = b?;
            for i in 0..b.num_rows() {
                let mid = string(&b, "market_id", i)?;
                if mid != id && (kind != "gaps" || !mid.is_empty()) {
                    continue;
                }
                let v: Value = serde_json::from_str(string(&b, "payload", i)?)?;
                let observed = column::<Int64Array>(&b, "observed_at_ms")?.value(i);
                let file = if kind == "markets" {
                    if let Some(items) = v["outcomes"].as_array() {
                        assets.extend(
                            items
                                .iter()
                                .filter_map(|a| a["asset_id"].as_str().map(str::to_owned)),
                        );
                    }
                    &mut versions
                } else {
                    if let Some(ids) = v["asset_ids"].as_array()
                        && !ids.is_empty()
                        && !ids
                            .iter()
                            .filter_map(Value::as_str)
                            .any(|id| assets.contains(id))
                    {
                        continue;
                    }
                    &mut quality
                };
                writeln!(
                    file,
                    "{}",
                    json!({"observed_at_ms":observed,"kind":kind,"payload":v})
                )?;
            }
        }
    }
    versions.flush()?;
    quality.flush()?;
    let mut info = File::create_new(out.join("market.json"))?;
    info.write_all(body.as_bytes())?;
    info.sync_all()?;
    Ok(json!({"market_id":id,"rows":count,"output":out,"format":if jsonl{"jsonl"}else{"parquet"}}))
}

/// Scoped, offline-only replay. Never apply updates from one connection era to another.
struct Replay {
    snapshot: Receipt,
    origin: (u32, u64),
    levels: HashMap<(bool, String), String>,
}
impl Replay {
    fn update(&mut self, buy: bool, price: &str, size: &str) {
        let key = if price.contains('.') {
            price.trim_end_matches('0').trim_end_matches('.')
        } else {
            price
        };
        if size.bytes().all(|b| matches!(b, b'0' | b'.')) {
            self.levels.remove(&(buy, key.to_owned()));
        } else {
            self.levels.insert((buy, key.to_owned()), size.to_owned());
        }
    }
}
impl Audit {
    fn replay(&mut self, batch: &RecordBatch) -> Result<()> {
        let c = column::<UInt32Array>(batch, "connection_id")?;
        let epoch = column::<UInt64Array>(batch, "connection_epoch")?;
        let ts = column::<Int64Array>(batch, "received_timestamp_ns")?;
        let seq = column::<UInt64Array>(batch, "receive_sequence")?;
        let bids = column::<ListArray>(batch, "bids")?;
        let asks = column::<ListArray>(batch, "asks")?;
        let changes = column::<ListArray>(batch, "price_changes")?;
        for i in 0..batch.num_rows() {
            let origin = (c.value(i), epoch.value(i));
            let received = Receipt {
                sequence: seq.value(i),
                ns: ts.value(i),
            };
            if !bids.is_null(i) {
                let id = string(batch, "asset_id", i)?;
                if self.gaps.blocks(origin, id, received, received) {
                    continue;
                }
                let mut book = Replay {
                    snapshot: received,
                    origin,
                    levels: HashMap::new(),
                };
                for (buy, levels) in [(true, bids), (false, asks)] {
                    let side = levels.value(i);
                    let rows = side
                        .as_any()
                        .downcast_ref::<StructArray>()
                        .context("invalid book")?;
                    let price = text_field(rows, "price")?;
                    let size = text_field(rows, "size")?;
                    for n in 0..rows.len() {
                        book.update(buy, price.value(n), size.value(n));
                    }
                }
                self.books.insert(id.to_owned(), book);
            } else if !changes.is_null(i) {
                let group = changes.value(i);
                let rows = group
                    .as_any()
                    .downcast_ref::<StructArray>()
                    .context("invalid update")?;
                let asset = text_field(rows, "asset_id")?;
                let side = text_field(rows, "side")?;
                let price = text_field(rows, "price")?;
                let size = text_field(rows, "size")?;
                for n in 0..rows.len() {
                    if let Some(book) = self.books.get_mut(asset.value(n))
                        && book.origin == origin
                        && !self
                            .gaps
                            .blocks(origin, asset.value(n), book.snapshot, received)
                    {
                        let buy = match side.value(n) {
                            "BUY" => true,
                            "SELL" => false,
                            _ => continue,
                        };
                        book.update(buy, price.value(n), size.value(n));
                        self.applied += 1;
                    }
                }
            }
        }
        Ok(())
    }
}
fn text_field<'a>(rows: &'a StructArray, field: &str) -> Result<&'a StringArray> {
    rows.column_by_name(field)
        .and_then(|a| a.as_any().downcast_ref())
        .with_context(|| format!("missing field {field}"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::{Event, Outcome};
    use std::{sync::mpsc, thread};
    use tempfile::tempdir;

    fn frame(seq: u64) -> Frame {
        Frame {
            receive_sequence: seq,
            events: vec![Event {
                market_id: "m".into(),
                asset_id: Some("a".into()),
                event_type: "book".into(),
                ..Default::default()
            }],
            ..Default::default()
        }
    }

    fn publish(writer: &mut Storage, seq: u64) -> Result<()> {
        writer.metadata(&[Market {
            id: "m".into(),
            slug: "test".into(),
            question: seq.to_string(),
            outcomes: vec![Outcome {
                asset_id: "a".into(),
                ..Default::default()
            }],
            ..Default::default()
        }])?;
        writer.write(vec![frame(seq)])?;
        writer.seal()?;
        writer.quality(&json!({
            "coverage":[{"market_id":"m","asset_id":"a","snapshot_count":seq}],
            "gaps":[{"reason":"test"}]
        }))
    }

    fn check_export(out: &Path, versions: usize) -> Result<()> {
        let body: Market = serde_json::from_reader(File::open(out.join("market.json"))?)?;
        assert_eq!(body.question, versions.to_string());
        for (name, count) in [
            ("orderbook", versions),
            ("metadata", versions),
            ("quality", 2 * versions),
        ] {
            let lines = fs::read_to_string(out.join(format!("{name}.jsonl")))?;
            assert_eq!(lines.lines().count(), count, "{name}");
        }
        Ok(())
    }

    #[test]
    fn offline_scans_release_the_index_and_keep_their_original_file_sets() -> Result<()> {
        let tmp = tempdir()?;
        let root = tmp.path();
        let mut writer = Storage::open(root, &StorageConfig::default())?;
        writer.db.busy_timeout(Duration::ZERO)?;
        publish(&mut writer, 1)?;

        thread::scope(|scope| -> Result<()> {
            let (ready, wait_ready) = mpsc::channel();
            let (resume, wait_resume) = mpsc::channel();
            let reader = scope.spawn(move || -> Result<()> {
                let light = verify_plan(root, None, i64::MIN, i64::MAX)?;
                let deep = verify_plan(root, Some("test"), 0, 1)?;
                let export = export_plan(root, "test", 0, 1)?;
                ready.send(())?;
                wait_resume.recv_timeout(Duration::from_secs(5))?;

                let plain = verify_files(root, false, None, i64::MIN, i64::MAX, light)?;
                let audit = verify_files(root, true, Some("test"), 0, 1, deep)?;
                assert_eq!(audit["deep_audit"]["snapshots"], 1);
                for report in [plain, audit] {
                    assert_eq!(report["rows"], 1);
                    assert_eq!(report["pending_files"], 0);
                    assert_eq!(report["known_gaps"], 1);
                }
                let out = root.join("first");
                export_files(root, 0, 1, &out, true, export)?;
                check_export(&out, 1)
            });

            // Commit on another connection before the reader opens any Parquet file.
            wait_ready.recv_timeout(Duration::from_secs(5))?;
            publish(&mut writer, 2)?;
            writer.write(vec![frame(3)])?; // Leave a pending file for the next scan.
            resume.send(())?;
            reader.join().unwrap()
        })?;

        let fresh = verify(root, true)?;
        assert_eq!(fresh["rows"], 2);
        assert_eq!(fresh["pending_files"], 1);
        assert_eq!(fresh["known_gaps"], 2);
        let out = root.join("second");
        export(root, "test", 0, 1, &out, true)?;
        check_export(&out, 2)?;
        writer.finish()
    }
}
