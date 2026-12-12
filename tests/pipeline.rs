use futures_util::{SinkExt, StreamExt};
use polymarket_orderbook_collect::{
    batch::Runtime,
    discovery::Discovery,
    model::{Market, Outcome, StorageConfig},
    network::{NetworkConfig, NetworkTransport},
    runtime::{Job, assign},
    storage,
};
use serde_json::json;
use std::time::Duration;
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

#[tokio::test]
async fn two_sessions_raw_archive_and_drain_after_signal_timer() {
    let dir = tempfile::tempdir().unwrap();
    let m = market(1);
    for _ in 0..2 {
        let server = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let net = NetworkTransport::new(&NetworkConfig::default())
            .unwrap()
            .with_ws_url(&format!("ws://{}", server.local_addr().unwrap()));
        let c = m.condition_id.clone();
        let fake = tokio::spawn(async move {
            let mut sock = accept_async(server.accept().await.unwrap().0)
                .await
                .unwrap();
            let sub = sock.next().await.unwrap().unwrap().into_text().unwrap();
            assert!(sub.contains("assets_ids"));
            sock.send(Message::text(
                json!([
                    {"event_type":"book","asset_id":"2","market":c,"bids":[],"asks":[]},
                    {"event_type":"book","asset_id":"3","market":c,"bids":[],"asks":[]}
                ])
                .to_string(),
            ))
            .await
            .unwrap();
            // Two identical messages still represent two separate receipts.
            for _ in 0..2 {
                sock.send(Message::text(json!({"market":c,"event_type":"price_change","price_changes":[{"asset_id":"2","price":"0.473","size":"225.1","side":"BUY"}]}).to_string())).await.unwrap();
            }
            let _ = sock.next().await;
        });
        let job = Job {
            root: dir.path().into(),
            storage: StorageConfig {
                save_raw: true,
                ..Default::default()
            },
            runtime: Runtime::default(),
            discovery: Discovery::new(net.clone(), vec![], vec![], 60),
            transport: net,
            duration: Some(Duration::from_millis(450)),
            exact_only: true,
        };
        let report = tokio::time::timeout(Duration::from_secs(4), job.run(vec![m.clone()]))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(report["stream"]["ready"], 2);
        assert_eq!(report["stream"]["events"], 4);
        assert_eq!(report["writer"]["rows"], 4);
        assert_eq!(report["writer"]["arrow_batches"], 1);
        fake.await.unwrap();
    }
    assert_eq!(storage::active_markets(dir.path()).unwrap().len(), 1);
    let audit =
        storage::verify_scope(dir.path(), true, Some("test-1"), i64::MIN, i64::MAX).unwrap();
    assert_eq!(audit["rows"], 8, "{audit}");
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
