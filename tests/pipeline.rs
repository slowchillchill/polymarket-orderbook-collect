use futures_util::{SinkExt, StreamExt};
use polymarket_orderbook_collect::{
    batch::Runtime,
    discovery::Discovery,
    model::{Market, Outcome, StorageConfig},
    network::{NetworkConfig, NetworkTransport},
    runtime::{Job, assign},
    storage,
};
use serde_json::{Value, json};
use std::{fs, path::Path, time::Duration};
use tokio::net::TcpListener;
use tokio_tungstenite::{accept_async, tungstenite::Message};

fn market(id: u32) -> Market {
    Market {
        id: id.to_string(),
        condition_id: format!("0x{id:064x}"),
        slug: format!("test-{id}"),
        outcomes: [2 * id, 2 * id + 1]
            .iter()
            .map(|n| Outcome {
                asset_id: n.to_string(),
                ..Default::default()
            })
            .collect(),
        selected: true,
        ..Default::default()
    }
}
#[test]
fn stable_capacity_keeps_both_outcomes_together() {
    let mut initial = vec![market(1), market(2), market(3)];
    let rt = Runtime {
        max_connections: 2,
        max_assets_per_connection: 3,
        max_assets: Some(5),
        ..Default::default()
    };
    let groups = assign(&mut initial, &[], &rt);
    assert_eq!(initial[2].reason, "capacity");
    let mut next = vec![market(2), market(4)];
    let groups = assign(&mut next, &groups, &rt);
    assert_eq!(groups[1][0].id, "2");
    assert_eq!(groups[0][0].id, "4");
}

fn book(asset: &str) -> Value {
    json!({"event_type":"book","asset_id":asset,"market":market(1).condition_id,"bids":[],"asks":[]})
}

fn delta(asset: &str) -> Value {
    json!({"market":market(1).condition_id,"event_type":"price_change",
        "price_changes":[{"asset_id":asset,"price":"0.473","size":"225.1","side":"BUY"}]})
}

async fn collect(root: &Path, frames: Vec<String>, save_raw: bool) -> anyhow::Result<Value> {
    let server = TcpListener::bind("127.0.0.1:0").await?;
    let net = NetworkTransport::new(&NetworkConfig::default())?
        .with_ws_url(&format!("ws://{}", server.local_addr()?));
    let fake = tokio::spawn(async move {
        let mut sock = accept_async(server.accept().await.unwrap().0)
            .await
            .unwrap();
        let sub = sock.next().await.unwrap().unwrap().into_text().unwrap();
        assert!(sub.contains("assets_ids"));
        for text in frames {
            sock.send(Message::text(text)).await.unwrap();
        }
        let _ = sock.next().await;
    });
    let job = Job {
        root: root.into(),
        storage: StorageConfig {
            save_raw,
            ..Default::default()
        },
        runtime: Runtime::default(),
        discovery: Discovery::new(net.clone(), vec![], vec![], 60),
        transport: net,
        duration: Some(Duration::from_millis(450)),
        exact_only: true,
    };
    let report = tokio::time::timeout(Duration::from_secs(4), job.run(vec![market(1)])).await?;
    fake.await?;
    report
}

fn audit(root: &Path) -> anyhow::Result<Value> {
    storage::verify_scope(root, true, Some("test-1"), i64::MIN, i64::MAX)
}

#[tokio::test]
async fn two_sessions_raw_archive_and_drain_after_signal_timer() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    for _ in 0..2 {
        // Two identical messages still represent two separate receipts.
        let frames = vec![
            json!([book("2"), book("3")]).to_string(),
            delta("2").to_string(),
            delta("2").to_string(),
        ];
        let report = collect(dir.path(), frames, true).await?;
        assert_eq!(report["stream"]["ready"], 2);
        assert_eq!(report["stream"]["events"], 4);
        assert_eq!(report["writer"]["rows"], 4);
        assert_eq!(report["writer"]["arrow_batches"], 1);
    }
    assert_eq!(storage::active_markets(dir.path())?.len(), 1);
    assert_eq!(audit(dir.path())?["rows"], 8);
    Ok(())
}

#[tokio::test]
async fn damaged_frame_cannot_supply_initial_books_in_either_order() -> anyhow::Result<()> {
    let mut bad = delta("2");
    bad["price_changes"][0]
        .as_object_mut()
        .unwrap()
        .remove("size");
    for mixed in [
        json!([book("2"), book("3"), bad]),
        json!([bad, book("2"), book("3")]),
    ] {
        let dir = tempfile::tempdir()?;
        let frames = vec![
            mixed.to_string(),
            json!([delta("2"), delta("3")]).to_string(),
        ];
        let error = collect(dir.path(), frames, false).await.unwrap_err();
        assert!(error.to_string().contains("no initial"));
        let report: Value = serde_json::from_slice(&fs::read(dir.path().join("status.json"))?)?;
        assert_eq!(report["state"], "failed");
        assert_eq!(report["stream"]["ready"], 0);
        assert_eq!(report["stream"]["snapshots"], 2);
        assert_eq!(report["stream"]["parse_errors"], 1);
        let v = audit(dir.path())?;
        assert_eq!(v["rows"], 4);
        assert_eq!(v["missing_initial_snapshots"], 2);
        assert_eq!(v["deep_audit"]["before_snapshot"], 2);
        assert_eq!(v["deep_audit"]["replay"]["updates_applied"], 0);
    }
    Ok(())
}

#[tokio::test]
async fn only_a_later_clean_book_recovers_its_asset() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let bad_trade =
        json!({"event_type":"last_trade_price","market":market(1).condition_id,"asset_id":"2"});
    let frames = vec![
        json!([book("2"), book("3")]).to_string(),
        // No structured event survives this message, but it still invalidates both books.
        "invalid JSON".to_string(),
        delta("2").to_string(),
        json!([delta("2"), {"event_type":"book"}, book("3")]).to_string(),
        // A broken trade and a late book for a removed asset do not affect continuity.
        json!([bad_trade, book("99"), book("2")]).to_string(),
        json!([delta("2"), delta("3")]).to_string(),
    ];
    let report = collect(dir.path(), frames, true).await?;
    assert_eq!(report["stream"]["ready"], 1);
    assert_eq!(report["stream"]["parse_errors"], 3);
    assert_eq!(report["stream"]["known_gaps"], 1);
    let v = audit(dir.path())?;
    assert_eq!(v["known_gaps"], 1);
    assert_eq!(v["rows"], 8);
    assert_eq!(v["deep_audit"]["before_snapshot"], 3);
    assert_eq!(v["deep_audit"]["replay"]["updates_applied"], 1);
    Ok(())
}

#[tokio::test]
async fn subscription_without_baseline_is_not_reported_as_a_success() {
    let dir = tempfile::tempdir().unwrap();
    let server = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let net = NetworkTransport::new(&NetworkConfig::default())
        .unwrap()
        .with_ws_url(&format!("ws://{}", server.local_addr().unwrap()));
    let job = Job {
        root: dir.path().into(),
        storage: StorageConfig::default(),
        runtime: Runtime::default(),
        discovery: Discovery::new(net.clone(), vec![], vec![], 60),
        transport: net,
        duration: Some(Duration::from_millis(150)),
        exact_only: true,
    };
    let error = job.run(vec![market(1)]).await.unwrap_err();
    assert!(error.to_string().contains("no initial"));
    let report: serde_json::Value =
        serde_json::from_slice(&std::fs::read(dir.path().join("status.json")).unwrap()).unwrap();
    assert_eq!(report["state"], "failed");
}
