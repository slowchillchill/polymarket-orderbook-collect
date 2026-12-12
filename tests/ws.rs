//! No public endpoint is contacted by these tests.
use futures_util::{SinkExt, StreamExt};
use polymarket_orderbook_collect::{
    model::{Market, Notice, Outcome},
    network::{NetworkConfig, NetworkTransport},
    ws::{Routes, decode, worker},
};
use serde_json::{Value, json};
use std::sync::Arc;
use std::time::Duration;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Semaphore, mpsc, watch};
use tokio::time::timeout;
use tokio_tungstenite::{WebSocketStream, accept_async, tungstenite::Message};

fn market(id: u32, assets: &[u32]) -> Market {
    Market {
        id: id.to_string(),
        condition_id: format!("0x{id:064x}"),
        outcomes: assets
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

fn book(id: u32, asset: u32) -> Value {
    json!({"market":format!("0x{id:064x}"),"event_type":"book","asset_id":asset.to_string(),
           "timestamp":"1700000000123","seq":20,"hash":"book-hash",
           "bids":[{"price":"0.5000","size":"123456789012345678901234.000001"}],"asks":[]})
}

#[test]
fn decode_preserves_groups_precision_and_extra_fields() {
    let routes = Routes::new(&[market(1, &[101, 102])]).unwrap();
    let cond = format!("0x{:064x}", 1);
    let mut events = json!([
        book(1,101),
        {"market":cond,"event_type":"price_change","price_changes":[
            {"asset_id":"101","price":"0.11","side":"BUY","size":"0","hash":"h1"},
            {"asset_id":"9999","price":"0.25","side":"BUY","size":"1"},
            {"asset_id":"102","price":"0.89","side":"SELL","size":"21","best_bid":"0.5"}]},
        {"market":cond,"event_type":"tick_size_change","asset_id":"101","new_tick_size":"0.001","old_tick_size":"0.01"},
        {"market":cond,"event_type":"last_trade_price","asset_id":"101","price":"0.123","size":"50","side":"BUY","fee_rate_bps":12},
        {"market":cond,"event_type":"best_bid_ask","asset_id":"102","best_ask":null,"best_bid":"0.123"},
        {"market":cond,"event_type":"new_market","assets_ids":["101","102"],"id":"1"},
        {"market":cond,"event_type":"market_resolved","winning_asset_id":"101"},
    ]);
    let text = events.to_string();
    let frame = decode(&text, &routes, 2, 3, 4, 5, true).unwrap();
    assert_eq!(frame.wire_bytes, text.len());
    assert_eq!(frame.raw.unwrap(), text.as_bytes());
    assert_eq!(frame.errors, 0);
    assert_eq!(frame.events.len(), 7);
    let rows = frame.events;
    assert_eq!(rows[0].bids[0].price, "0.5000");
    assert_eq!(rows[0].bids[0].size, "123456789012345678901234.000001");
    assert_eq!(rows[0].exchange_timestamp_ms, Some(1700000000123));
    assert_eq!(rows[0].hash.as_deref(), Some("book-hash"));
    assert_eq!(rows[0].extra.as_deref(), Some("{\"seq\":20}"));
    assert_eq!(rows[1].price_changes.len(), 2);
    assert_eq!(rows[1].price_changes[1].index, 2);
    assert_eq!(rows[1].price_changes[1].asset_id, "102");
    assert!(rows[2].extra.as_deref().unwrap().contains("new_tick_size"));
    assert_eq!(rows[3].price.as_deref(), Some("0.123"));
    assert_eq!(rows[4].best_ask, None);
    assert_eq!(rows[5].message_index, 5);
    assert!(
        rows[6]
            .extra
            .as_deref()
            .unwrap()
            .contains("winning_asset_id")
    );
    events[0]["bids"][0]["price"] =
        serde_json::from_str("0.12345678901234567890123456789").unwrap();
    let n = decode(&events[0].to_string(), &routes, 1, 2, 3, 4, false).unwrap();
    assert_eq!(n.events[0].bids[0].price, "0.12345678901234567890123456789");
}

#[test]
fn mixed_array_errors_and_late_messages_are_isolated() {
    let routes = Routes::new(&[market(1, &[101])]).unwrap();
    let mut bad = book(1, 101);
    bad["asks"] = Value::Null;
    let frame = decode(
        &json!([
            book(1,101),bad,book(2,101),book(2,102),{"event_type":"new_type"},book(1,101)
        ])
        .to_string(),
        &routes,
        1,
        2,
        3,
        4,
        false,
    )
    .unwrap();
    assert_eq!(frame.errors, 3);
    assert_eq!(frame.events.len(), 2);
    assert_eq!(frame.events[1].message_index, 5);
    assert!(frame.raw.is_none());
    assert!(decode("invalid", &routes, 1, 2, 3, 4, false).is_err());
    assert!(Routes::new(&[market(1, &[101]), market(2, &[101])]).is_err());
}

type Socket = WebSocketStream<TcpStream>;
struct Harness {
    listener: TcpListener,
    targets: watch::Sender<Vec<Market>>,
    notices: mpsc::Receiver<Notice>,
    task: tokio::task::JoinHandle<anyhow::Result<()>>,
}
impl Harness {
    async fn new(budget: usize) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let transport = NetworkTransport::new(&NetworkConfig::default())
            .unwrap()
            .with_ws_url(&format!(
                "ws://{}/ws/market",
                listener.local_addr().unwrap()
            ));
        let (targets, rx) = watch::channel(vec![market(1, &[101, 102])]);
        let (tx, notices) = mpsc::channel(32);
        let task = tokio::spawn(worker(
            7,
            transport,
            rx,
            tx,
            true,
            Arc::new(Semaphore::new(budget)),
        ));
        Self {
            listener,
            targets,
            notices,
            task,
        }
    }
    async fn accept(&self) -> Socket {
        let (s, _) = timeout(Duration::from_secs(5), self.listener.accept())
            .await
            .unwrap()
            .unwrap();
        accept_async(s).await.unwrap()
    }
    async fn notice(&mut self) -> Notice {
        timeout(Duration::from_secs(5), self.notices.recv())
            .await
            .unwrap()
            .unwrap()
    }
    async fn stop(self) {
        drop(self.targets);
        timeout(Duration::from_secs(5), self.task)
            .await
            .unwrap()
            .unwrap()
            .unwrap()
    }
}
async fn read_sub(s: &mut Socket) -> Value {
    let msg = timeout(Duration::from_secs(3), s.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    serde_json::from_str(msg.to_text().unwrap()).unwrap()
}

#[tokio::test]
async fn dynamic_subscriptions_then_reconnect_use_latest_set() {
    let mut h = Harness::new(1_000_000).await;
    let mut s = h.accept().await;
    let sub = read_sub(&mut s).await;
    assert_eq!(sub["assets_ids"], json!(["101", "102"]));
    assert_eq!(sub["custom_feature_enabled"], true);
    assert!(matches!(
        h.notice().await,
        Notice::Subscribed {
            connection_id: 7,
            ..
        }
    ));
    let payload = book(1, 101).to_string();
    s.send(Message::text(payload.clone())).await.unwrap();
    let Notice::Frame(first) = h.notice().await else {
        panic!("missing book")
    };
    assert_eq!(first.receive_sequence, 1);
    assert_eq!(first.raw.as_deref(), Some(payload.as_bytes()));
    h.targets
        .send(vec![market(1, &[102]), market(2, &[201])])
        .unwrap();
    let add = read_sub(&mut s).await;
    assert_eq!(add["operation"], "subscribe");
    assert_eq!(add["assets_ids"], json!(["201"]));
    let remove = read_sub(&mut s).await;
    assert_eq!(remove["operation"], "unsubscribe");
    assert_eq!(remove["assets_ids"], json!(["101"]));
    assert!(matches!(h.notice().await,Notice::Subscribed{asset_ids,..} if asset_ids==["201"]));
    s.close(None).await.unwrap();
    assert!(matches!(
        h.notice().await,
        Notice::Gap {
            connection_id: 7,
            ..
        }
    ));
    h.targets.send(vec![market(2, &[201, 202])]).unwrap();
    let mut s = h.accept().await;
    let renew = read_sub(&mut s).await;
    assert_eq!(renew["assets_ids"], json!(["201", "202"]));
    assert_eq!(renew["initial_dump"], true);
    assert!(matches!(h.notice().await, Notice::Subscribed { .. }));
    s.send(Message::text(book(2, 202).to_string()))
        .await
        .unwrap();
    let Notice::Frame(next) = h.notice().await else {
        panic!("expected snapshot")
    };
    assert!(next.connection_epoch > first.connection_epoch);
    assert_eq!(next.receive_sequence, 1);
    h.stop().await;
}

#[tokio::test]
async fn saturation_records_a_gap() {
    let mut h = Harness::new(1).await;
    let mut s = h.accept().await;
    read_sub(&mut s).await;
    assert!(matches!(h.notice().await, Notice::Subscribed { .. }));
    s.send(Message::text(book(1, 101).to_string()))
        .await
        .unwrap();
    assert!(matches!(h.notice().await,Notice::Gap{reason,..} if reason.contains("saturated")));
    h.stop().await;
}

#[tokio::test]
async fn missing_snapshot_is_per_asset_and_silence_is_not_failure() {
    let mut h = Harness::new(1_000_000).await;
    let mut s = h.accept().await;
    read_sub(&mut s).await;
    assert!(matches!(h.notice().await, Notice::Subscribed { .. }));
    s.send(Message::text(book(1, 101).to_string()))
        .await
        .unwrap();
    assert!(matches!(h.notice().await, Notice::Frame(_)));
    // The legal sibling is archived with its original index and wire bytes,
    // but it must not remove 102 from the initial snapshot timer.
    let mixed = json!([{"event_type":"price_change"}, book(1, 102)]).to_string();
    s.send(Message::text(mixed.clone())).await.unwrap();
    assert!(matches!(h.notice().await, Notice::Error(_)));
    assert!(matches!(h.notice().await, Notice::Gap { .. }));
    let Notice::Frame(frame) = h.notice().await else {
        panic!("missing damaged frame")
    };
    assert_eq!(frame.events[0].message_index, 1);
    assert_eq!(frame.raw.as_deref(), Some(mixed.as_bytes()));
    for i in 1..=3 {
        tokio::time::pause();
        tokio::time::advance(Duration::from_secs(10)).await;
        tokio::time::resume();
        let ping = s.next().await.unwrap().unwrap();
        assert_eq!(ping.to_text().unwrap(), "PING");
        s.send(Message::text("PONG")).await.unwrap();
        if i == 3 {
            assert!(matches!(h.notice().await,Notice::Gap{asset_ids,..} if asset_ids==["102"]));
        }
        // A subsequent server message acts as a barrier after the PONG.
        s.send(Message::text(book(1, 101).to_string()))
            .await
            .unwrap();
        assert!(matches!(h.notice().await, Notice::Frame(_)));
    }
    h.stop().await;
}

#[tokio::test]
async fn heartbeat_timeout_triggers_connection_gap() {
    let mut h = Harness::new(1_000_000).await;
    let mut s = h.accept().await;
    read_sub(&mut s).await;
    assert!(matches!(h.notice().await, Notice::Subscribed { .. }));
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(20)).await;
    assert!(matches!(h.notice().await,Notice::Gap{asset_ids,reason,..}
        if asset_ids.is_empty() && reason.contains("heartbeat")));
    tokio::time::resume();
    h.stop().await;
}
