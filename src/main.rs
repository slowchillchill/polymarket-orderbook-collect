use anyhow::{Context, Result, bail, ensure};
use chrono::{DateTime, NaiveDate, Utc};
use clap::Parser;
use polymarket_orderbook_collect::{
    config::{Config, expand},
    discovery::Discovery,
    model::Selector,
    network::NetworkTransport,
    runtime::{Job, assign, preview},
    storage,
};
use serde_json::{Value, json};
use std::{
    path::{Path, PathBuf},
    time::Duration,
};

/// Record public Polymarket depth. Use preview to inspect a selection first.
#[derive(Parser)]
#[command(
    name = "pm-collect",
    version,
    after_help = "Examples:
  pm-collect preview series btc-updown-5m
  pm-collect type nba-moneyline --duration 30m
  pm-collect run --config examples/multi-market.toml
  pm-collect verify ./data --deep
  pm-collect export market SLUG --data ./data --output ./sample
  pm-collect index rebuild ./data"
)]
struct Args {
    /// market, event, series, type, tag, all, run, preview, list, search, status, verify, export, index
    command: String,
    /// Target slug, preset name or command arguments
    args: Vec<String>,
    #[arg(long)]
    config: Option<PathBuf>,
    /// Existing dataset for status, verify and export
    #[arg(long)]
    data: Option<PathBuf>,
    #[arg(long)]
    output: Option<PathBuf>,
    /// Seconds, or a duration ending in s, m or h
    #[arg(long)]
    duration: Option<String>,
    #[arg(long, value_delimiter = ',')]
    market_type: Vec<String>,
    /// Seconds before the scheduled start
    #[arg(long)]
    start_before: Option<u64>,
    #[arg(long)]
    max_assets: Option<usize>,
    #[arg(long)]
    max_connections: Option<usize>,
    #[arg(long)]
    raw: bool,
    /// UTC date or RFC3339, inclusive
    #[arg(long)]
    from: Option<String>,
    /// UTC date or RFC3339, exclusive
    #[arg(long)]
    to: Option<String>,
    #[arg(long)]
    deep: bool,
    /// Limit verify to one market
    #[arg(long)]
    market: Option<String>,
    /// Export as JSON lines instead of Parquet
    #[arg(long)]
    jsonl: bool,
    /// Compact machine-readable output
    #[arg(long)]
    json: bool,
    #[arg(long,value_parser=["info","warn","error"])]
    log_level: Option<String>,
}
fn date(s: &str) -> Result<i64> {
    if let Ok(d) = NaiveDate::parse_from_str(s, "%Y-%m-%d") {
        return Ok(d.and_hms_opt(0, 0, 0).unwrap().and_utc().timestamp_millis());
    }
    Ok(DateTime::parse_from_rfc3339(s)?.timestamp_millis())
}
fn duration(s: &str) -> Result<Duration> {
    let (number, mul) = match s.as_bytes().last() {
        Some(b'h') => (&s[..s.len() - 1], 3600),
        Some(b'm') => (&s[..s.len() - 1], 60),
        Some(b's') => (&s[..s.len() - 1], 1),
        _ => (s, 1),
    };
    let secs = number
        .parse::<u64>()?
        .checked_mul(mul)
        .context("duration overflow")?;
    ensure!((1..=3_153_600_000).contains(&secs), "invalid duration");
    Ok(Duration::from_secs(secs))
}
fn target(args: &[String]) -> Result<&str> {
    ensure!(args.len() == 1, "expected one target");
    Ok(&args[0])
}
fn range(args: &Args) -> Result<(i64, i64)> {
    let from = args
        .from
        .as_deref()
        .map(date)
        .transpose()?
        .unwrap_or(i64::MIN);
    let to = args
        .to
        .as_deref()
        .map(date)
        .transpose()?
        .unwrap_or(i64::MAX);
    ensure!(from < to, "empty time range");
    Ok((from, to))
}
async fn execute(a: &Args) -> Result<Value> {
    let mut cfg = Config::load(a.config.as_deref())?;
    let root = expand(
        a.data
            .as_deref()
            .unwrap_or_else(|| Path::new(&cfg.storage.directory)),
    );
    let p = &a.args;
    let (from, to) = range(a)?;
    match a.command.as_str() {
        "verify" | "status" => {
            ensure!(p.len() <= 1, "unexpected arguments");
            let dir = p.first().map(|p| expand(p.as_ref())).unwrap_or(root);
            if a.command == "status" {
                return Ok(serde_json::from_reader(std::fs::File::open(
                    dir.join("status.json"),
                )?)?);
            }
            return storage::verify_scope(&dir, a.deep, a.market.as_deref(), from, to);
        }
        "index" => {
            ensure!(
                p.first().is_some_and(|s| s == "rebuild") && p.len() <= 2,
                "index rebuild [DATASET]"
            );
            return storage::rebuild(&p.get(1).map(|p| expand(p.as_ref())).unwrap_or(root));
        }
        "export" => {
            ensure!(
                p.len() == 2 && p[0] == "market",
                "export market SLUG --output DIRECTORY"
            );
            return storage::export(
                &root,
                &p[1],
                from,
                to,
                &expand(a.output.as_deref().context("export needs --output")?),
                a.jsonl,
            );
        }
        _ => (),
    }
    let rt = &mut cfg.runtime;
    if let Some(level) = &a.log_level {
        rt.log_level = level.clone();
    }
    if let Some(n) = a.max_connections {
        rt.max_connections = n
    }
    if let Some(n) = a.max_assets {
        rt.max_assets = Some(n)
    }
    rt.check()?;
    cfg.storage.save_raw |= a.raw;
    let net = NetworkTransport::with_limit(&cfg.network, rt.http_concurrency)?;
    let dry = a.command == "preview";
    let (cmd, rest) = if dry {
        let (cmd, rest) = p.split_first().context("preview needs a selector or run")?;
        (cmd.as_str(), rest)
    } else {
        (a.command.as_str(), p.as_slice())
    };
    if matches!(cmd, "list" | "search") {
        let mut d = Discovery::new(net, vec![], cfg.selectors, 300);
        return if cmd == "list" {
            d.list(target(rest)?).await
        } else {
            d.search(&rest.join(" ")).await
        };
    }
    match cmd {
        "run" => ensure!(
            rest.is_empty() && !cfg.collectors.is_empty(),
            "run requires configured [[collectors]]"
        ),
        "all" | "market" | "event" | "series" | "type" | "tag" | "custom" => {
            let value = if cmd == "all" {
                ensure!(rest.is_empty(), "all takes no target");
                String::new()
            } else {
                target(rest)?.to_owned()
            };
            cfg.collectors = vec![Selector {
                selector: cmd.into(),
                value,
                ..Default::default()
            }];
        }
        _ => bail!("unknown command, see pm-collect --help"),
    }
    for c in &mut cfg.collectors {
        if !a.market_type.is_empty() {
            c.market_types = a.market_type.clone();
        }
        c.start_before_seconds = a.start_before.or(c.start_before_seconds);
        ensure!(
            dry || c.selector != "all" || rt.max_assets.is_some(),
            "all requires an explicit --max-assets"
        );
    }
    let exact_only = cfg
        .collectors
        .iter()
        .all(|c| matches!(c.selector.as_str(), "market" | "event"));
    let mut discovery = Discovery::new(
        net.clone(),
        cfg.collectors,
        cfg.selectors,
        cfg.discovery.metadata_cache_seconds,
    );
    discovery.set_refresh_seconds(cfg.discovery.refresh_seconds);
    if !dry && from > Utc::now().timestamp_millis() {
        let delay =
            Duration::from_millis(from.saturating_sub(Utc::now().timestamp_millis()) as u64);
        tokio::time::sleep(delay).await;
    }
    let mut markets = discovery.refresh().await?;
    for warning in discovery.warnings() {
        eprintln!("discovery: {warning}");
    }
    let root = a.output.as_deref().map(expand).unwrap_or(root);
    if dry {
        let groups = assign(&mut markets, &[], rt);
        return Ok(
            json!({"summary":preview(&markets,&groups),"markets":markets,"warnings":discovery.warnings(),"network":net.metrics()}),
        );
    }
    if exact_only && (markets.is_empty() || markets.iter().all(|m| m.closed || m.archived)) {
        let mut available = vec![];
        for m in &markets {
            available.push(storage::local_market(&root, &m.slug)?);
        }
        return Ok(
            json!({"state":"closed_or_no_matches","markets":markets,"local":available,"message":"Historical L2 is available only from previously recorded data."}),
        );
    }
    let mut limit = a.duration.as_deref().map(duration).transpose()?;
    if to != i64::MAX {
        let ms = to - Utc::now().timestamp_millis();
        ensure!(ms > 0, "capture deadline is in the past");
        let until = Duration::from_millis(ms as u64);
        limit = Some(limit.map_or(until, |d| d.min(until)));
    }
    Job {
        root,
        storage: cfg.storage,
        runtime: cfg.runtime,
        transport: net,
        discovery,
        duration: limit,
        exact_only,
    }
    .run(markets)
    .await
}

#[tokio::main(worker_threads = 4)]
async fn main() -> Result<()> {
    let args = Args::parse();
    let v = execute(&args).await?;
    if args.json {
        println!("{v}");
    } else {
        println!("{}", serde_json::to_string_pretty(&v)?);
    }
    Ok(())
}
