//! Simulated Gamma directory. All sockets use numeric loopback addresses only.
use polymarket_orderbook_collect::{
    discovery::Discovery,
    model::Selector,
    network::{HttpStatus, NetworkConfig, NetworkTransport},
};
use serde_json::{Value, json};
use std::sync::{Arc, Mutex};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
};

struct Directory {
    base: String,
    paths: Arc<Mutex<Vec<String>>>,
}

async fn directory(service: impl Fn(&str, usize) -> (u16, Value) + Send + 'static) -> Directory {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let paths = Arc::new(Mutex::new(vec![]));
    let seen = paths.clone();
    tokio::spawn(async move {
        loop {
            let (mut connection, _) = listener.accept().await.unwrap();
            let mut bytes = vec![0; 4096];
            let mut used = 0;
            while !bytes[..used].windows(4).any(|w| w == b"\r\n\r\n") {
                let read = connection.read(&mut bytes[used..]).await.unwrap();
                if read == 0 {
                    break;
                }
                used += read;
            }
            let req = std::str::from_utf8(&bytes[..used])
                .unwrap()
                .split_ascii_whitespace()
                .nth(1)
                .unwrap();
            let number = {
                let mut paths = seen.lock().unwrap();
                paths.push(req.to_string());
                paths.len()
            };
            let (code, val) = service(req, number);
            let body = val.to_string();
            let response = format!(
                "HTTP/1.1 {code} Test\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            connection.write_all(response.as_bytes()).await.unwrap();
        }
    });
    Directory { base, paths }
}
impl Directory {
    fn client(&self, selectors: Vec<Selector>, custom: Vec<Selector>) -> Discovery {
        Discovery::new(
            NetworkTransport::new(&NetworkConfig::default()).unwrap(),
            selectors,
            custom,
            300,
        )
        .with_base_url(&self.base)
    }
    fn count(&self) -> usize {
        self.paths.lock().unwrap().len()
    }
}

fn rule(selector: &str, value: &str) -> Selector {
    Selector {
        selector: selector.to_string(),
        value: value.to_string(),
        ..Default::default()
    }
}
fn market(id: usize, slug: &str) -> Value {
    json!({
        "id":id.to_string(),"slug":slug,"conditionId":format!("0x{id:064x}"),
        "outcomes":"[\"Yes\",\"No\"]","clobTokenIds":[format!("{}1",id),format!("{}2",id)],
        "enableOrderBook":true,"active":true,"closed":false,
        "orderPriceMinTickSize":0.01,"orderMinSize":5,"acceptingOrders":false,
    })
}

#[tokio::test]
async fn exact_market_does_not_expand_event() {
    let dir = directory(|req, _| {
        let mut closed = market(1, "same");
        closed["closed"] = true.into();
        let live = market(2, "live");
        if req.starts_with("/markets/slug/same") {
            (200, closed)
        } else if req.starts_with("/events/slug/same") {
            (
                200,
                json!({"id":"80","slug":"same","markets":[closed,live]}),
            )
        } else {
            (404, Value::Null)
        }
    })
    .await;
    let only = dir
        .client(vec![rule("market", "same")], vec![])
        .refresh()
        .await
        .unwrap();
    assert_eq!(only.len(), 1);
    assert_eq!(only[0].reason, "closed");
    let event = dir
        .client(vec![rule("event", "same")], vec![])
        .refresh()
        .await
        .unwrap();
    assert_eq!(event.len(), 2);
    assert!(event[1].selected);
    assert_eq!(event[1].event_ids, ["80"]);
    assert!(event[1].series_ids.is_empty());
    assert_eq!(event[1].tick_size.as_deref(), Some("0.01"));
    assert_eq!(event[1].accepting_orders, Some(false));
    let err = dir
        .client(vec![rule("market", "missing")], vec![])
        .refresh()
        .await
        .unwrap_err();
    assert_eq!(err.downcast_ref::<HttpStatus>().unwrap().0, 404);
    assert_eq!(dir.count(), 3);
}

#[tokio::test]
async fn aliases_share_requests_and_keep_only_two_windows() {
    let dir=directory(|req,_|{
        let slug=req.trim_end_matches('?').strip_prefix("/events/slug/").unwrap();
        let t:usize=slug.rsplit('-').next().unwrap().parse().unwrap();
        let mut m=market(t,slug);
        m["outcomes"]=json!(["Up","Down"]);
        (200,json!({"id":t,"slug":slug,"series":[{"id":10684,"slug":"btc-up-or-down-5m"}],"markets":[m]}))
    }).await;
    let mut d = dir.client(
        vec![
            rule("series", "btc-updown-5m"),
            rule("type", "btc-up-or-down-5m"),
        ],
        vec![],
    );
    let both = d.refresh_at(605_000).await.unwrap();
    assert_eq!(both.len(), 2);
    assert_eq!(both[0].sources.len(), 2);
    assert_eq!(both[0].series_ids, ["10684"]);
    assert_eq!(both[0].outcomes[0].label, "Up");
    assert_eq!(dir.count(), 2);
    d.refresh_at(610_000).await.unwrap();
    assert_eq!(dir.count(), 2);
    let after = d.refresh_at(900_000).await.unwrap();
    assert_eq!(dir.count(), 3);
    assert!(!after.iter().any(|m| m.slug.ends_with("-600")));
}

#[tokio::test]
async fn confirmed_series_required_and_404_future_waits() {
    let dir = directory(|req, _| {
        if req.contains("-900") {
            return (404, Value::Null);
        }
        let slug = "btc-updown-5m-600";
        (
            200,
            json!({"slug":slug,"seriesSlug":"eth-up-or-down-5m","markets":[market(1,slug)]}),
        )
    })
    .await;
    let mut d = dir.client(vec![rule("series", "btc-updown-5m")], vec![]);
    assert!(d.refresh_at(620_000).await.unwrap().is_empty());
    assert_eq!(d.warnings().len(), 1);
    assert!(d.warnings()[0].contains("not identified"));
    assert_eq!(dir.count(), 2);
}

#[tokio::test]
async fn league_schedule_and_submarket() {
    let dir = directory(|req, _| {
        if req.starts_with("/sports") {
            return (
                200,
                json!([{"sport":"nba","primaryTagId":745,"series":"10345"}]),
            );
        }
        assert!(req.contains("tag_id=745") && req.contains("sports_market_types=moneyline"));
        let mut winner = market(1, "game");
        winner["outcomes"] = json!(["Bulls", "Hornets"]);
        winner["sportsMarketType"] = "moneyline".into();
        winner["gameStartTime"] = "1970-01-01 03:00:00+00".into();
        let mut other = market(2, "game-spread");
        other["sportsMarketType"] = "spreads".into();
        (200, json!({"markets":[winner,other]}))
    })
    .await;
    let mut d = dir.client(vec![rule("type", "nba-moneyline")], vec![]);
    let before = d.refresh_at(7_199_999).await.unwrap();
    assert_eq!(before.len(), 1);
    assert_eq!(before[0].reason, "scheduled");
    let start = d.refresh_at(7_200_000).await.unwrap();
    assert!(start[0].selected);
    assert_eq!(start[0].outcomes[1].label, "Hornets");
    assert_eq!(dir.count(), 2);
}

#[tokio::test]
async fn partial_pagination_does_not_replace_known_target_and_another_scope_updates() {
    let dir=directory(|req,i|{
        if req.starts_with("/markets/slug/single") {
            let mut single=market(3,"single");
            single["orderMinSize"]=if i<=3{json!(5)}else{json!(10)};
            return (200,single);
        }
        assert!(req.contains("tag_slug=weather"));
        if req.contains("after_cursor=second") && i>3 {return (400,Value::Null);}
        let next=if req.contains("after_cursor=second") {Value::Null}else{json!("second")};
        let id=if next.is_null(){2}else{1};
        let title=if id==1{"Sunny"}else{"Highest Temperature"};
        (200,json!({"events":[{"id":id,"title":title,"markets":[market(id,"temperature")]}],"next_cursor":next}))
    }).await;
    let filter = Selector {
        name: "highs".into(),
        tag_slug: Some("weather".into()),
        title_contains: Some("highest".into()),
        ..Default::default()
    };
    let mut d = dir.client(
        vec![rule("market", "single"), rule("type", "highs")],
        vec![filter],
    );
    let first = d.refresh().await.unwrap();
    assert_eq!(first.len(), 2);
    assert_eq!(first[0].id, "2");
    assert_eq!(dir.count(), 3);
    d.invalidate();
    let second = d.refresh().await.unwrap();
    assert_eq!(second[0], first[0]);
    assert_eq!(second[1].minimum_order_size.as_deref(), Some("10"));
    assert_eq!(d.warnings().len(), 1);
}

#[tokio::test]
async fn natural_outcome_map_and_bad_array_do_not_shift_labels() {
    let dir = directory(|_, _| {
        let mut v2 = market(1, "position");
        v2["version"] = "v2".into();
        v2["positionIds"] = json!(["91", "92"]);
        let mut bad = market(2, "broken");
        bad["clobTokenIds"] = json!(["43", null, "44"]);
        (200, json!({"slug":"examples","markets":[v2,bad]}))
    })
    .await;
    let both = dir
        .client(vec![rule("event", "examples")], vec![])
        .refresh()
        .await
        .unwrap();
    assert!(both[0].selected);
    assert_eq!(both[0].outcomes[1].asset_kind, "position");
    assert_eq!(both[0].outcomes[1].asset_id, "92");
    assert!(!both[1].selected);
    assert_eq!(both[1].reason, "missing_or_invalid_mapping");
}

#[tokio::test]
async fn slug_resolves_to_generic_series_and_direct_id_uses_the_same_page() {
    let dir=directory(|req,_|{
        if req.starts_with("/series?") {
            assert!(req.contains("slug=weather-daily"));
            return (200,json!([{"id":17,"slug":"weather-daily"}]));
        }
        assert!(req.contains("series_id=17"));
        let m=market(4,"daily");
        (200,json!({"events":[{"id":"a","series":[{"id":"17","slug":"weather-daily"}],"markets":[m]}]}))
    }).await;
    let mut d = dir.client(
        vec![rule("series", "weather-daily"), rule("series", "17")],
        vec![],
    );
    let first = d.refresh().await.unwrap();
    assert_eq!(first[0].sources.len(), 2);
    assert_eq!(first[0].series_ids, ["17"]);
    d.invalidate();
    d.refresh().await.unwrap();
    assert_eq!(dir.count(), 3);
}

#[tokio::test]
async fn broken_permanent_target_is_not_retried_with_healthy_neighbor() {
    let dir = directory(|req, _| {
        if req.contains("broken") {
            (404, Value::Null)
        } else {
            (200, market(1, "healthy"))
        }
    })
    .await;
    let mut d = dir.client(
        vec![rule("market", "broken"), rule("market", "healthy")],
        vec![],
    );
    for _ in 0..3 {
        assert_eq!(d.refresh().await.unwrap()[0].slug, "healthy");
        assert_eq!(d.warnings().len(), 1);
    }
    assert_eq!(dir.count(), 2);
}

#[tokio::test]
async fn conflict_isolated_from_unrelated_market() {
    let dir = directory(|req, _| {
        if req.starts_with("/markets") {
            (200, market(1, "m"))
        } else {
            let mut conflict = market(1, "m");
            conflict["clobTokenIds"] = json!(["31", "32"]);
            (
                200,
                json!({"slug":"m","markets":[conflict,market(2,"live")]}),
            )
        }
    })
    .await;
    let result = dir
        .client(vec![rule("market", "m"), rule("event", "m")], vec![])
        .refresh()
        .await
        .unwrap();
    assert!(!result[0].selected);
    assert_eq!(result[0].reason, "conflicting_mapping");
    assert!(result[1].selected);
}

#[tokio::test]
async fn duplicate_assets_do_not_disturb_an_unrelated_market() {
    let dir = directory(|_, _| {
        let mut conflicting = market(2, "b");
        conflicting["clobTokenIds"] = json!(["11", "21"]);
        (
            200,
            json!({"markets":[market(1,"a"),conflicting,market(3,"c")]}),
        )
    })
    .await;
    let mut rows = dir
        .client(vec![rule("all", "")], vec![])
        .refresh()
        .await
        .unwrap();
    assert_eq!(rows.len(), 3);
    polymarket_orderbook_collect::runtime::assign(&mut rows, &[], &Default::default());
    assert_eq!(rows[..2].iter().filter(|m| m.selected).count(), 1);
    assert!(rows[2].selected);
}

#[tokio::test]
async fn custom_rule_requires_all_filters_and_accepts_any_requested_market_type() {
    let dir=directory(|req,_|{
        if req.starts_with("/sports") {return (200,json!([{"sport":"nba","primaryTagId":745}]));}
        assert!(req.contains("tag_id=745"));
        let mut winner=market(1,"game-a");
        winner["sportsMarketType"]="moneyline".into();
        let mut total=market(2,"game-a-total");
        total["sportsMarketType"]="totals".into();
        let mut other=market(3,"game-b");
        other["sportsMarketType"]="totals".into();
        (200,json!({"events":[{"id":"1","tags":[{"slug":"featured"}],"markets":[winner,total]},{"id":"2","markets":[other]}]}))
    }).await;
    let custom = Selector {
        name: "main".into(),
        market_types: vec!["moneyline".into(), "totals".into()],
        sport: Some("nba".into()),
        tag_slug: Some("featured".into()),
        slug_prefix: Some("game-".into()),
        ..Default::default()
    };
    let rows = dir
        .client(vec![rule("type", "main")], vec![custom])
        .refresh()
        .await
        .unwrap();
    assert_eq!(rows.len(), 2);
    assert!(
        rows.iter()
            .all(|m| m.selected && m.reason == "game_start_unknown")
    );
}
