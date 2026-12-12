//! The blocking writer owns Parquet, SQLite and publication. The channel has
//! a fixed message bound, and each queued frame retains its byte permits.
use crate::{
    model::{Frame, Market, StorageConfig},
    storage::Storage,
};
use anyhow::{Result, ensure};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    path::PathBuf,
    sync::mpsc::{self, RecvTimeoutError, SyncSender},
    thread,
    time::{Duration, Instant},
};
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct Runtime {
    pub batch_rows: usize,
    pub batch_memory_mib: usize,
    pub flush_interval_ms: u64,
    pub queue_memory_mib: usize,
    pub max_connections: usize,
    pub max_assets_per_connection: usize,
    pub max_assets: Option<usize>,
    pub http_concurrency: usize,
    pub status_interval_seconds: u64,
    pub log_level: String,
}
impl Default for Runtime {
    fn default() -> Self {
        Self {
            batch_rows: 8192,
            batch_memory_mib: 8,
            flush_interval_ms: 1000,
            queue_memory_mib: 128,
            max_connections: 8,
            max_assets_per_connection: 250,
            max_assets: None,
            http_concurrency: 4,
            status_interval_seconds: 10,
            log_level: "info".into(),
        }
    }
}
impl Runtime {
    pub fn check(&self) -> Result<()> {
        ensure!(
            (1..=1_000_000).contains(&self.batch_rows)
                && (1..=4096).contains(&self.queue_memory_mib)
                && self.batch_memory_mib > 0
                && self.batch_memory_mib <= self.queue_memory_mib
                && (1..=60000).contains(&self.flush_interval_ms)
                && (1..=86400).contains(&self.status_interval_seconds)
                && (1..=1024).contains(&self.max_connections)
                && (1..=1_000_000).contains(&self.max_assets_per_connection)
                && matches!(self.log_level.as_str(), "info" | "warn" | "error")
                && self.max_assets != Some(0),
            "invalid runtime limits"
        );
        Ok(())
    }
}
pub enum Input {
    Frame(Frame),
    Metadata(Vec<Market>),
    Report(Value),
}
#[derive(Default)]
pub struct Times {
    bins: [u64; 32],
    count: u64,
    max: u64,
}
impl Times {
    pub fn record(&mut self, us: u64) {
        self.count += 1;
        self.max = self.max.max(us);
        self.bins[us.max(1).ilog2().min(31) as usize] += 1;
    }
    pub fn json(&self) -> Value {
        let p = |pct| {
            let mut acc = 0;
            for (i, n) in self.bins.iter().enumerate() {
                acc += *n;
                if acc * 100 >= self.count * pct {
                    return ((2u64 << i) - 1).min(self.max);
                }
            }
            self.max
        };
        json!({"n":self.count,"p50_us_upper":p(50u64),"p95_us_upper":p(95),"p99_us_upper":p(99),"max_us":self.max})
    }
}
pub type WriterHandle = thread::JoinHandle<Result<Value>>;
pub fn writer(
    root: PathBuf,
    config: StorageConfig,
    rt: Runtime,
) -> Result<(SyncSender<Input>, WriterHandle)> {
    rt.check()?;
    let mut store = Storage::open(&root, &config)?;
    let (tx, rx) = mpsc::sync_channel::<Input>(16384);
    let handle = thread::Builder::new()
        .name("pm-writer".into())
        .spawn(move || {
            let mut frames = Vec::new();
            let mut count = 0;
            let mut bytes = 0;
            let flush = Duration::from_millis(rt.flush_interval_ms);
            let mut next = Instant::now() + flush;
            let mut times = Times::default();
            let mut high = 0;
            let mut quality = None;
            loop {
                let mut end = false;
                match rx.recv_timeout(next.saturating_duration_since(Instant::now())) {
                    Ok(Input::Frame(f)) => {
                        count += f.events.len().max(1);
                        bytes += f
                            .permit
                            .as_ref()
                            .map_or(f.wire_bytes * 4 + 512 * f.events.len(), |p| p.num_permits());
                        frames.push(f);
                    }
                    Ok(Input::Metadata(m)) => store.metadata(&m)?,
                    Ok(Input::Report(report)) => quality = Some(report),
                    Err(RecvTimeoutError::Timeout) => (),
                    Err(RecvTimeoutError::Disconnected) => end = true,
                }
                if !end
                    && quality.is_none()
                    && count < rt.batch_rows
                    && bytes < (rt.batch_memory_mib << 20)
                    && Instant::now() < next
                {
                    continue;
                }
                if !frames.is_empty() {
                    let start = Instant::now();
                    high = high.max(count);
                    store.write(std::mem::take(&mut frames))?;
                    times.record(start.elapsed().as_micros() as u64);
                    count = 0;
                    bytes = 0;
                } else {
                    store.tick()?;
                }
                if let Some(report) = quality.take() {
                    store.quality(&report)?;
                }
                if end {
                    break;
                }
                next = Instant::now() + flush;
            }
            store.close()?;
            let mut metrics = store.metrics();
            metrics["max_batch_events"] = json!(high);
            metrics["batch_latency"] = times.json();
            Ok(metrics)
        })?;
    Ok((tx, handle))
}
