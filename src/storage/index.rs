//! The pending row is the durable write intent. Startup only visits those rows.
//! A compact copy of the index facts in each footer also permits offline rebuild.
use super::*;
use parquet::file::metadata::KeyValue;
use rusqlite::{Connection, OpenFlags, params};
use serde::{Deserialize, Serialize};
use std::{collections::BTreeSet, fs::OpenOptions, path::PathBuf, time::Duration};
pub(super) const FILENAME: &str = "state/registry.sqlite";
const FACTS: &str = "pm_collect.file_v1";

#[derive(Debug, Default, Serialize, Deserialize)]
pub(super) struct Facts {
    pub kind: String,
    pub rows: usize,
    pub start: i64,
    pub end: i64,
    pub markets: BTreeSet<String>,
    pub assets: BTreeSet<String>,
}

impl Facts {
    pub fn kv(&self) -> Result<KeyValue> {
        Ok(KeyValue::new(
            FACTS.to_owned(),
            serde_json::to_string(self)?,
        ))
    }
    pub fn from_file(path: &Path) -> Result<Self> {
        let builder = ParquetRecordBatchReaderBuilder::try_new(File::open(path)?)?;
        let footer = builder.metadata().file_metadata();
        let data = footer
            .key_value_metadata()
            .into_iter()
            .flatten()
            .find(|item| item.key == FACTS)
            .and_then(|item| item.value.as_deref())
            .context("missing pm-collect footer")?;
        let facts: Self = serde_json::from_str(data)?;
        ensure!(facts.rows as i64 == footer.num_rows(), "row count mismatch");
        Ok(facts)
    }
}
pub(super) fn lock(root: &Path) -> Result<File> {
    fs::create_dir_all(root.join("state"))?;
    let file = OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .open(root.join("state/writer.lock"))?;
    file.try_lock()
        .context("another writer owns this dataset")?;
    Ok(file)
}

pub(super) fn database(path: &Path) -> Result<Connection> {
    let db = Connection::open(path)?;
    db.busy_timeout(Duration::from_secs(3))?;
    db.execute_batch(
        "PRAGMA synchronous=FULL;
         CREATE TABLE IF NOT EXISTS pending(path TEXT PRIMARY KEY);
         CREATE TABLE IF NOT EXISTS files(
            path TEXT PRIMARY KEY, kind TEXT NOT NULL, rows INTEGER NOT NULL,
            start_ms INTEGER NOT NULL, end_ms INTEGER NOT NULL, bytes INTEGER NOT NULL);
         CREATE INDEX IF NOT EXISTS by_time ON files(start_ms);
         CREATE INDEX IF NOT EXISTS by_kind ON files(kind,end_ms);
         CREATE TABLE IF NOT EXISTS markets(
            id TEXT PRIMARY KEY, slug TEXT NOT NULL, observed_ms INTEGER NOT NULL, body TEXT NOT NULL);
         CREATE INDEX IF NOT EXISTS market_slugs ON markets(slug);
         CREATE TABLE IF NOT EXISTS market_files(id TEXT, path TEXT, PRIMARY KEY(id,path));
         CREATE TABLE IF NOT EXISTS asset_files(id TEXT, path TEXT, PRIMARY KEY(id,path));
         CREATE TABLE IF NOT EXISTS state(key TEXT PRIMARY KEY, value TEXT NOT NULL);"
    )?;
    Ok(db)
}
pub(super) fn read_db(root: &Path) -> Result<Connection> {
    let db = Connection::open_with_flags(root.join(FILENAME), OpenFlags::SQLITE_OPEN_READ_ONLY)
        .context("open dataset index, use index rebuild for a missing index")?;
    db.busy_timeout(Duration::from_secs(3))?;
    Ok(db)
}

pub(super) fn inventory(db: &Connection, root: &Path, rel: &str, facts: &Facts) -> Result<()> {
    let bytes = fs::metadata(root.join(rel))?.len();
    db.execute(
        "INSERT INTO files VALUES(?,?,?,?,?,?)",
        params![
            rel,
            facts.kind,
            facts.rows as i64,
            facts.start,
            facts.end,
            bytes as i64
        ],
    )?;
    let mut markets = db.prepare("INSERT INTO market_files VALUES(?,?)")?;
    for id in &facts.markets {
        markets.execute(params![id, rel])?;
    }
    let mut assets = db.prepare("INSERT INTO asset_files VALUES(?,?)")?;
    for id in &facts.assets {
        assets.execute(params![id, rel])?;
    }
    Ok(())
}
pub(super) fn market(db: &Connection, id: &str, slug: &str, ms: i64, body: &str) -> Result<()> {
    db.execute(
        "INSERT INTO markets VALUES(?,?,?,?) ON CONFLICT(id) DO UPDATE SET
       slug=excluded.slug, observed_ms=excluded.observed_ms, body=excluded.body
       WHERE excluded.observed_ms>=markets.observed_ms",
        params![id, slug, ms, body],
    )?;
    Ok(())
}

pub(super) fn insert_from_file(db: &Connection, root: &Path, rel: &str) -> Result<()> {
    let path = root.join(rel);
    let facts = Facts::from_file(&path)?;
    inventory(db, root, rel, &facts)?;
    if facts.kind == "markets" {
        for batch in reader(&path)? {
            let batch = batch?;
            for n in 0..batch.num_rows() {
                market(
                    db,
                    string(&batch, "market_id", n)?,
                    string(&batch, "slug", n)?,
                    column::<Int64Array>(&batch, "observed_at_ms")?.value(n),
                    string(&batch, "payload", n)?,
                )?;
            }
        }
    }
    Ok(())
}
pub(super) fn safe(root: &Path, rel: &str) -> Result<PathBuf> {
    ensure!(
        Path::new(rel)
            .components()
            .all(|c| matches!(c, std::path::Component::Normal(_))),
        "unsafe file index entry"
    );
    Ok(root.join(rel))
}
pub(super) fn recover(root: &Path, db: &mut Connection) -> Result<usize> {
    let pending = db
        .prepare("SELECT path FROM pending")?
        .query_map([], |r| r.get::<_, String>(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let mut lost = 0;
    for rel in pending {
        let path = safe(root, &rel)?;
        let temp = tmp(&path);
        let tx = db.transaction()?;
        if path.try_exists()? {
            if rel.ends_with(".parquet") {
                insert_from_file(&tx, root, &rel)?;
            }
            if temp.try_exists()? {
                fs::remove_file(&temp)?;
            }
        } else {
            lost += 1;
            if temp.try_exists()? {
                let quarantine = path.with_extension(format!("incomplete-{}", stamp()));
                fs::rename(&temp, quarantine)?;
            }
        }
        tx.execute("DELETE FROM pending WHERE path=?", [rel])?;
        tx.commit()?;
    }
    Ok(lost)
}

pub(super) fn stamp() -> i64 {
    chrono::Utc::now().timestamp_nanos_opt().unwrap_or_default()
}
pub(super) fn tmp(path: &Path) -> PathBuf {
    let mut tmp = path.as_os_str().to_owned();
    tmp.push(".partial");
    tmp.into()
}
pub(super) fn create(root: &Path, db: &Connection, rel: &str) -> Result<File> {
    let path = root.join(rel);
    fs::create_dir_all(path.parent().unwrap())?;
    ensure!(
        !path.try_exists()?,
        "refusing to overwrite {}",
        path.display()
    );
    db.execute("INSERT INTO pending VALUES(?)", [rel])?;
    Ok(File::create_new(tmp(&path))?)
}
pub(super) fn publish(file: File, path: &Path) -> Result<()> {
    file.sync_all()?;
    let tmp = tmp(path);
    // Atomic no-replace publication even when another file already has this name.
    fs::hard_link(&tmp, path)?;
    fs::remove_file(tmp)?;
    File::open(path.parent().context("missing dataset parent")?)?.sync_all()?;
    Ok(())
}
pub(super) fn atomic_json(path: &Path, value: &Value) -> Result<()> {
    fs::create_dir_all(path.parent().context("missing parent")?)?;
    let tmp = tmp(path);
    let file = File::create(&tmp)?;
    serde_json::to_writer(&file, value)?;
    file.sync_all()?;
    fs::rename(tmp, path)?;
    Ok(())
}
