//! Keep catalog I/O off the stream. Stable whole-market placement avoids
//! reconnects and duplicate subscriptions when one selector changes.
use crate::{
    batch::{self, Input, Runtime, Times},
    discovery::Discovery,
    model::{Market, Notice, StorageConfig},
    network::NetworkTransport,
    quality::{Quality, now},
    ws,
};
use anyhow::{Context, Result, bail, ensure};
use serde_json::{Value, json};
use std::{
    collections::{HashMap, HashSet},
    path::{Path, PathBuf},
    sync::{
        Arc,
        mpsc::{SyncSender, TrySendError},
    },
    time::{Duration, Instant},
};
use tokio::sync::{Semaphore, mpsc, watch};

pub fn assign(catalog: &mut [Market], prev: &[Vec<Market>], rt: &Runtime) -> Vec<Vec<Market>> {
    let mut owners = HashMap::new();
    for (i, g) in prev.iter().enumerate() {
        for m in g {
            owners.insert(m.id.as_str(), i);
        }
    }
    let mut groups = vec![Vec::<Market>::new(); rt.max_connections];
    let mut loads = vec![0usize; groups.len()];
    let mut tokens = HashSet::new();
    let mut conditions = HashSet::new();
    let mut space = rt.max_assets.unwrap_or(usize::MAX);
    let mut ordered: Vec<_> = catalog.iter_mut().filter(|m| m.selected).collect();
    ordered.sort_by(|a, b| {
        owners
            .contains_key(b.id.as_str())
            .cmp(&owners.contains_key(a.id.as_str()))
            .then(a.id.cmp(&b.id))
    });
    for m in ordered {
        let n = m.outcomes.len();
        if n == 0
            || ws::Routes::new(std::slice::from_ref(m)).is_err()
            || conditions.contains(&m.condition_id)
            || m.outcomes.iter().any(|o| tokens.contains(&o.asset_id))
            || m.outcomes
                .iter()
                .map(|o| &o.asset_id)
                .collect::<HashSet<_>>()
                .len()
                != n
        {
            m.selected = false;
            m.reason = "invalid_or_conflicting_mapping".into();
            continue;
        }
        let idx = owners
            .get(m.id.as_str())
            .copied()
            .filter(|&i| i < groups.len() && loads[i] + n <= rt.max_assets_per_connection)
            .or_else(|| {
                loads
                    .iter()
                    .position(|cnt| cnt + n <= rt.max_assets_per_connection)
            });
        let Some(i) = idx.filter(|_| n <= space) else {
            m.selected = false;
            m.reason = "capacity".into();
            continue;
        };
        tokens.extend(m.outcomes.iter().map(|o| o.asset_id.clone()));
        conditions.insert(m.condition_id.clone());
        space -= n;
        loads[i] += n;
        groups[i].push(m.clone());
    }
    groups
}
pub fn preview(markets: &[Market], groups: &[Vec<Market>]) -> Value {
    let mut reasons = std::collections::BTreeMap::new();
    for m in markets.iter().filter(|m| !m.selected) {
        *reasons.entry(&m.reason).or_insert(0usize) += 1;
    }
    json!({"matched_events":markets.iter().flat_map(|m|m.event_ids.iter()).collect::<HashSet<_>>().len(),
        "matched_series":markets.iter().flat_map(|m|m.series_ids.iter()).collect::<HashSet<_>>().len(),
        "matched_markets":markets.len(),"eligible_markets":markets.iter().filter(|m|m.selected).count(),
        "waiting_markets":markets.iter().filter(|m|m.reason=="scheduled").count(),
        "unique_assets":markets.iter().filter(|m|m.selected).map(|m|m.outcomes.len()).sum::<usize>(),
        "estimated_connections":groups.iter().filter(|g|!g.is_empty()).count(),"excluded":reasons})
}

async fn enqueue(tx: &SyncSender<Input>, input: Input) -> Result<()> {
    match tx.try_send(input) {
        Ok(()) => Ok(()),
        Err(TrySendError::Full(item)) => {
            let tx = tx.clone();
            tokio::task::spawn_blocking(move || tx.send(item))
                .await?
                .context("writer stopped")
        }
        Err(_) => bail!("writer stopped"),
    }
}
async fn status(root: &Path, data: Value) -> Result<()> {
    let path = root.to_owned();
    tokio::task::spawn_blocking(move || -> Result<()> {
        let formatted = serde_json::to_vec(&data)?;
        std::fs::write(path.join(".status.tmp"), formatted)?;
        std::fs::rename(path.join(".status.tmp"), path.join("status.json"))?;
        Ok(())
    })
    .await?
}
async fn stop_signal() {
    #[cfg(unix)]
    if let Ok(mut term) = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
    {
        tokio::select! {_=term.recv()=>(),_=tokio::signal::ctrl_c()=>()}
        return;
    }
    let _ = tokio::signal::ctrl_c().await;
}
pub struct Job {
    pub root: PathBuf,
    pub storage: StorageConfig,
    pub runtime: Runtime,
    pub transport: NetworkTransport,
    pub discovery: Discovery,
    pub duration: Option<Duration>,
    pub exact_only: bool,
}
impl Job {
    pub async fn run(mut self, mut markets: Vec<Market>) -> Result<Value> {
        let rt = &self.runtime;
        rt.check()?;
        let (writer, handle) = batch::writer(self.root.clone(), self.storage.clone(), rt.clone())?;
        let (out, mut messages) = mpsc::channel(4096);
        let budget = Arc::new(Semaphore::new(rt.queue_memory_mib << 20));
        let mut subs = Vec::new();
        let mut workers = tokio::task::JoinSet::new();
        for i in 0..rt.max_connections {
            let (tx, watch) = watch::channel(vec![]);
            workers.spawn(ws::run_worker(
                i as u32,
                self.transport.clone(),
                watch,
                ws::Output::Collector(out.clone()),
                self.storage.save_raw,
                budget.clone(),
            ));
            subs.push(tx);
        }
        drop(out);
        let prior = crate::storage::active_markets(&self.root)?;
        let mut groups = assign(&mut markets, &[prior], rt);
        let mut q = Quality::default();
        q.reset(&groups);
        let mut summary = preview(&markets, &groups);
        let verbose = rt.log_level == "info";
        let warnings = rt.log_level != "error";
        if verbose {
            eprintln!("{summary}");
        }
        let (catalog_tx, mut catalogs) = mpsc::channel(1);
        let (hint, mut hints) = mpsc::channel(1);
        let discover = tokio::spawn(async move {
            let mut last = Instant::now();
            loop {
                let force = tokio::select! {
                    _=tokio::time::sleep(Duration::from_secs(10))=>false,
                    Some(force)=hints.recv()=>{tokio::time::sleep(Duration::from_secs(10).saturating_sub(last.elapsed())).await;force}
                };
                if force {
                    self.discovery.invalidate();
                }
                match self.discovery.refresh().await {
                    Ok(m) => {
                        if warnings {
                            for w in self.discovery.warnings() {
                                eprintln!("directory: {w}");
                            }
                        }
                        if catalog_tx.send(m).await.is_err() {
                            break;
                        }
                    }
                    Err(e) => {
                        eprintln!("directory refresh failed, retaining previous targets: {e:#}")
                    }
                }
                last = Instant::now();
            }
        });
        let started = Instant::now();
        let mut last_report = started;
        let mut last_events = 0;
        let mut last_sample = started;
        let mut period =
            tokio::time::interval(Duration::from_secs(rt.status_interval_seconds.min(60)));
        period.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let deadline =
            tokio::time::sleep(self.duration.unwrap_or(Duration::from_secs(3_153_600_000)));
        let stop = stop_signal();
        tokio::pin!(deadline, stop);
        let mut reason = None;
        let mut peak = 0;
        let mut delays = Times::default();
        let mut resolved = HashSet::new();
        enum Wake {
            End(&'static str),
            Data(Option<ws::Delivery>),
            Directory(Option<Vec<Market>>),
            Tick,
        }
        let result: Result<()> = async {
            enqueue(&writer, Input::Metadata(markets.clone())).await?;
            for (i, g) in groups.iter().enumerate() {
                if !g.is_empty() {
                    subs[i].send(g.clone())?;
                }
            }
            loop {
                // Dropping every watch sender stops new receives. Drain queued
                // frames before closing the single writer, even on SIGTERM.
                if reason.is_some() && !subs.is_empty() {
                    subs.clear();
                    discover.abort();
                }
                let wake = tokio::select! {
                    _ = &mut stop, if reason.is_none() => Wake::End("signal"),
                    _ = &mut deadline, if reason.is_none() => Wake::End("duration"),
                    result = workers.join_next(), if reason.is_none() && !workers.is_empty() => {
                        if let Some(r) = result { r??; }
                        bail!("worker exited unexpectedly")
                    }
                    n = messages.recv() => Wake::Data(n),
                    c = catalogs.recv(), if reason.is_none() => Wake::Directory(c),
                    _ = period.tick(), if reason.is_none() => Wake::Tick,
                };
                match wake {
                    Wake::End(end) => reason = Some(end),
                    Wake::Data(rec) => {
                        let Some(ws::Delivery { notice, damaged }) = rec else {
                            ensure!(reason.is_some(), "all workers stopped unexpectedly");
                            break;
                        };
                        match notice {
                            Notice::Frame(f) => {
                                for e in &f.events {
                                    if e.event_type == "market_resolved" {
                                        resolved.insert(e.market_id.clone());
                                        let _ = hint.try_send(true);
                                    }
                                }
                                q.observe(&f, damaged.map(|routes| routes.asset_ids()));
                                let at = f.received_timestamp_ns;
                                peak = peak.max((rt.queue_memory_mib << 20) - budget.available_permits());
                                enqueue(&writer, Input::Frame(f)).await?;
                                delays.record((now() - at).max(0) as u64 / 1000);
                            }
                            Notice::Gap {
                                connection_id,
                                asset_ids,
                                reason,
                                at_ns,
                            } => {
                                if warnings {
                                    eprintln!("gap on connection {connection_id}: {reason}");
                                }
                                q.gap(connection_id, asset_ids, reason, at_ns)
                            }
                            Notice::Subscribed {
                                connection_id,
                                asset_ids,
                                at_ns,
                            } => q.subscribed(connection_id, &asset_ids, at_ns),
                            Notice::Error(s) => eprintln!("{s}"),
                            Notice::Refresh => {
                                let _ = hint.try_send(false);
                            }
                        }
                    }
                    Wake::Directory(c) => {
                        let mut next = c.context("discovery worker stopped")?;
                        for m in &mut next {
                            if resolved.contains(&m.id) {
                                m.selected = false;
                                m.reason = "resolved".into();
                            }
                        }
                        resolved.retain(|id| next.iter().any(|m| m.id == *id));
                        if markets == next {
                            continue;
                        }
                        let assigned = assign(&mut next, &groups, rt);
                        if markets == next {
                            continue;
                        }
                        let mut changes = next.clone();
                        let active: HashSet<_> = next.iter().map(|m| &m.id).collect();
                        for m in markets
                            .iter()
                            .filter(|m| m.selected && !active.contains(&m.id))
                        {
                            let mut ended = m.clone();
                            ended.selected = false;
                            ended.reason = "outside_selection".into();
                            changes.push(ended);
                        }
                        enqueue(&writer, Input::Metadata(changes)).await?;
                        summary = preview(&next, &assigned);
                        if verbose {
                            eprintln!("{summary}");
                        }
                        q.reset(&assigned);
                        for (i, g) in assigned.iter().enumerate() {
                            if *g != groups[i] {
                                subs[i].send(g.clone())?;
                            }
                        }
                        groups = assigned;
                        markets = next;
                        if self.exact_only
                            && !markets.is_empty()
                            && markets
                                .iter()
                                .all(|m| m.closed || m.archived || m.reason == "resolved")
                        {
                            reason = Some("closed");
                        }
                    }
                    Wake::Tick => {
                        ensure!(!handle.is_finished(), "writer terminated");
                        let rate = (q.events - last_events) as f64
                            / last_sample.elapsed().as_secs_f64().max(0.001);
                        let report = json!({"at_ms":now()/1_000_000,"pid":std::process::id(),"elapsed_s":started.elapsed().as_secs(),"state":"running","events_per_s":rate.round(),"discovery":summary,"stream":q.stats(),"network":self.transport.metrics(),"peak_queue_bytes":peak,"queue_bytes":(rt.queue_memory_mib<<20)-budget.available_permits()});
                        if verbose {
                            eprintln!("{report}");
                        }
                        status(&self.root, report).await?;
                        last_events = q.events;
                        last_sample = Instant::now();
                        if last_report.elapsed() >= Duration::from_secs(60) {
                            enqueue(&writer, Input::Report(q.report(None))).await?;
                            last_report = Instant::now();
                        }
                    }
                }
            }
            while let Some(r) = workers.join_next().await {
                r??;
            }
            Ok(())
            }.await;
        discover.abort();
        drop(subs);
        workers.abort_all();
        let stats = q.stats();
        let end = reason.unwrap_or("failed");
        let _ = enqueue(&writer, Input::Report(q.report(Some(end)))).await;
        drop(writer);
        let written = tokio::task::spawn_blocking(move || handle.join())
            .await?
            .map_err(|_| anyhow::anyhow!("writer panic"))
            .and_then(|v| v);
        let metrics = match written {
            Ok(v) => v,
            Err(err) => {
                let _=status(&self.root,json!({"state":"failed","error":format!("{err:#}"),"stream":stats,"at_ms":now()/1_000_000})).await;
                return Err(err);
            }
        };
        let missing = q.had_targets && !q.had_baseline;
        let end = if missing || metrics["rows"] != q.events || result.is_err() {
            "failed"
        } else {
            end
        };

        let report = json!({"at_ms":now()/1_000_000,"state":end,"elapsed_s":started.elapsed().as_secs_f64(),"discovery":summary,"stream":stats,"network":self.transport.metrics(),"writer":metrics,"enqueue_latency":delays.json(),"peak_queue_bytes":peak});
        status(&self.root, report.clone()).await?;
        result?;
        ensure!(
            !missing,
            "no initial usable order book was received for any selected asset"
        );
        ensure!(metrics["rows"] == q.events, "writer count mismatch");
        Ok(report)
    }
}
