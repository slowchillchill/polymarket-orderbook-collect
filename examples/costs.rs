//! Illustrative hot-operation comparisons, not a replay of another system.
use polymarket_client_sdk_v2::types::{Decimal, U256};
use serde_json::json;
use std::{
    collections::{BTreeMap, HashMap},
    hint::black_box,
    time::Instant,
};
fn measure<T>(mut f: impl FnMut() -> T) -> u128 {
    let mut samples = [0; 5];
    for t in &mut samples {
        let start = Instant::now();
        for i in 0..100_000 {
            black_box(i);
            black_box(f());
        }
        *t = start.elapsed().as_nanos() / 100_000;
    }
    samples.sort();
    samples[2]
}
fn main() {
    let keys: Vec<U256> = (0..128).map(|i| U256::MAX - U256::from(i)).collect();
    let native: HashMap<_, _> = keys
        .iter()
        .copied()
        .enumerate()
        .map(|(i, k)| (k, i))
        .collect();
    let text: BTreeMap<_, _> = native.iter().map(|(k, v)| (k.to_string(), *v)).collect();
    let token = keys[42];
    let price = "0.78123".parse::<Decimal>().unwrap();
    let stamp = chrono::DateTime::from_timestamp_millis(1797000000000).unwrap();
    let prefix = stamp.format("date=%Y-%m-%d/hour=%H").to_string();
    let result = json!({
        "metric":"median nanoseconds per operation (5 x 100000)",
        "asset_text":measure(||text.get(&black_box(token).to_string())),
        "asset_native":measure(||native.get(black_box(&token))),
        "decimal_roundtrip":measure(||black_box(price).to_string().parse::<Decimal>().unwrap()),
        "decimal_typed":measure(||black_box(price)),
        "format_partition":measure(||black_box(stamp).format("date=%Y-%m-%d/hour=%H").to_string()),
        "cached_partition":measure(||black_box(&prefix)),
    });
    println!("{result}");
}
