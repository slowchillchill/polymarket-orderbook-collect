//! Deterministic paced input, using the same decoder, batching and publication as pm-collect.
use anyhow::{Result, ensure};
use polymarket_orderbook_collect::{
    batch::{Input, Runtime, Times, writer},
    model::{Market, Outcome, StorageConfig},
    ws::{Routes, decode},
};
use serde_json::json;
use std::{
    path::PathBuf,
    time::{Duration, Instant},
};
fn main() -> Result<()> {
    let mut args = std::env::args().skip(1);
    let root = PathBuf::from(
        args.next()
            .expect("benchmark <empty path> [seconds] [rows per batch]"),
    );
    let seconds: u64 = args.next().as_deref().unwrap_or("600").parse()?;
    let batch_rows = args.next().as_deref().unwrap_or("8192").parse()?;
    ensure!(
        !root.exists() && seconds > 0,
        "benchmark needs a fresh output directory and positive duration"
    );
    let condition = format!("0x{:064x}", 42);
    let market = Market {
        id: "1".into(),
        slug: "bench".into(),
        condition_id: condition.clone(),
        outcomes: ["1", "2"]
            .iter()
            .map(|id| Outcome {
                asset_id: (*id).into(),
                ..Default::default()
            })
            .collect(),
        ..Default::default()
    };
    let routes = Routes::new(std::slice::from_ref(&market))?;
    let (tx, h) = writer(
        root.clone(),
        StorageConfig::default(),
        Runtime {
            batch_rows,
            ..Default::default()
        },
    )?;
    tx.send(Input::Metadata(vec![market]))?;
    let levels: Vec<_> = (1..=48)
        .map(|n| json!({"price":format!("0.{n:02}"),"size":format!("{}.5",n*10)}))
        .collect();
    let asks: Vec<_> = (52..=99)
        .map(|n| json!({"price":format!("0.{n:02}"),"size":format!("{}.5",n*10)}))
        .collect();
    let mut fixtures = Vec::new();
    for n in 0..100 {
        let mut v = match n {
            0 | 1 => {
                json!({"event_type":"book","asset_id":(n+1).to_string(),"bids":levels,"asks":asks})
            }
            2 => {
                json!({"event_type":"tick_size_change","asset_id":"1","old_tick_size":"0.01","new_tick_size":"0.001"})
            }
            3..=9 => {
                json!({"event_type":"last_trade_price","asset_id":"1","side":"BUY","price":"0.46","size":"88"})
            }
            10..=24 => {
                json!({"event_type":"best_bid_ask","asset_id":"2","best_bid":"0.48","best_ask":"0.52"})
            }
            _ => {
                let mut ch =
                    vec![json!({"asset_id":"1","price":"0.46","size":n.to_string(),"side":"BUY"})];
                if n % 2 == 0 {
                    ch.push(
                        json!({"asset_id":"2","price":"0.54","size":n.to_string(),"side":"SELL"}),
                    );
                }
                json!({"event_type":"price_change","price_changes":ch})
            }
        };
        v["market"] = json!(condition);
        v["timestamp"] = json!("1797000000000");
        fixtures.push(v.to_string());
    }
    let mut input_bytes = 0usize;
    let mut changes = 0usize;
    let mut messages = 0u64;
    let mut peak = 0;
    let mut latency = Times::default();
    let mut count = 0u64;
    let start = Instant::now();
    for cycle in 0..seconds * 50 {
        let mut n = 0;
        while n < 100 {
            let k = if n == 0 { 2 } else { 1 };
            let pair;
            let text = if k == 2 {
                pair = format!("[{},{}]", fixtures[0], fixtures[1]);
                &pair
            } else {
                &fixtures[n]
            };
            let mark = Instant::now();
            let frame = decode(
                text,
                &routes,
                0,
                1,
                messages,
                1_797_000_000_000_000_000 + count as i64 * 200_000,
                false,
            )?;
            ensure!(
                frame.errors == 0 && frame.events.len() == k,
                "decode failed at {count}"
            );
            input_bytes += text.len();
            changes += frame
                .events
                .iter()
                .map(|e| e.price_changes.len())
                .sum::<usize>();
            tx.send(Input::Frame(frame))?;
            latency.record(mark.elapsed().as_micros() as u64);
            messages += 1;
            count += k as u64;
            n += k;
        }
        let target = start + Duration::from_millis(20 * (cycle + 1));
        std::thread::sleep(target.saturating_duration_since(Instant::now()));
        peak = peak.max(Instant::now().saturating_duration_since(target).as_millis());
        if (cycle + 1) % 3000 == 0 {
            eprintln!(
                "{}",
                json!({"events":count,"seconds":start.elapsed().as_secs_f64(),"input_bytes":input_bytes,"max_schedule_lag_ms":peak})
            );
        }
    }
    let drain = Instant::now();
    drop(tx);
    let metrics = h.join().expect("writer panicked")?;
    let elapsed = drain.elapsed().as_secs_f64();
    println!(
        "{}",
        json!({"seconds":start.elapsed().as_secs_f64(),"events":count,"wire_messages":messages,"changes":changes,"input_bytes":input_bytes,"writer":metrics,"enqueue_latency":latency.json(),"max_schedule_lag_ms":peak,"drain_seconds":elapsed})
    );
    ensure!(
        metrics["rows"] == count && count == seconds * 5000 && elapsed < 5.0,
        "output mismatch or slow drain"
    );
    Ok(())
}
