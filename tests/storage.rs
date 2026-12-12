use polymarket_orderbook_collect::{
    model::{Change, Event, Frame, Level, Market, Outcome, StorageConfig},
    storage::{Storage, export, local_market, rebuild, verify},
};
use rusqlite::Connection;
use serde_json::{Value, json};
use std::{fs, path::Path};
use tempfile::tempdir;

fn market() -> Market {
    Market {
        id: "42".into(),
        slug: "test-market".into(),
        condition_id: "condition".into(),
        outcomes: ["up", "down"]
            .into_iter()
            .enumerate()
            .map(|(index, key)| Outcome {
                index,
                asset_id: key.into(),
                label: key.into(),
                asset_kind: "token".into(),
            })
            .collect(),
        ..Market::default()
    }
}

fn frame(seq: u64, ns: i64) -> Frame {
    Frame {
        received_timestamp_ns: ns,
        connection_epoch: 1,
        connection_id: 42,
        receive_sequence: seq,
        raw: Some(b" [1.00,null] ".to_vec()),
        events: vec![
            Event {
                market_id: "42".into(),
                condition_id: "condition".into(),
                event_type: "book".into(),
                asset_id: Some("up".into()),
                bids: vec![Level {
                    price: "0.00000100".into(),
                    size: "3333333333333333333333.12399999".into(),
                }],
                ..Default::default()
            },
            Event {
                message_index: 1,
                market_id: "42".into(),
                condition_id: "condition".into(),
                event_type: "price_change".into(),
                price_changes: ["down", "up"]
                    .into_iter()
                    .enumerate()
                    .map(|(i, id)| Change {
                        index: i as u32,
                        asset_id: id.into(),
                        price: "0.123".into(),
                        size: "4".into(),
                        side: "BUY".into(),
                        ..Default::default()
                    })
                    .collect(),
                ..Default::default()
            },
        ],
        ..Default::default()
    }
}

fn db(path: &Path) -> Connection {
    Connection::open(path.join("state/registry.sqlite")).unwrap()
}

#[test]
fn nested_parquet_roundtrip_and_export() -> anyhow::Result<()> {
    let d = tempdir()?;
    let root = d.path();
    let config = StorageConfig {
        save_raw: true,
        ..Default::default()
    };
    let mut s = Storage::open(root, &config)?;
    assert!(Storage::open(root, &config).is_err());
    s.metadata(&[market()])?;
    s.metadata(&[market()])?;
    s.write(vec![
        frame(1, 100),
        frame(2, 200),
        frame(3, 86_400_000_000_000),
    ])?;
    s.quality(&json!({"at_ms":100,"coverage":[{"market_id":"42","asset_id":"up","snapshot_count":1}],"gaps":[{"reason":"test"}]}))?;
    s.close()?;
    assert_eq!(s.metrics()["arrow_batches"], 2);
    assert_eq!(s.metrics()["rows"], 6);
    drop(s);
    let files: i64 =
        db(root).query_row("SELECT COUNT(*) FROM files WHERE kind='markets'", [], |r| {
            r.get(0)
        })?;
    assert_eq!(files, 1);
    let report = verify(root, true)?;
    assert_eq!(report["rows"], 6);
    assert_eq!(report["known_gaps"], 1);
    assert_eq!(report["deep_audit"]["delta_entries"], 6);
    assert_eq!(report["deep_audit"]["unmapped_entries"], 0);
    assert_eq!(report["deep_audit"]["before_snapshot"], 3);
    let raw = fs::read_dir(root.join("raw/date=1970-01-01/hour=00"))?
        .next()
        .unwrap()?
        .path();
    let bytes = zstd::decode_all(fs::File::open(raw)?)?;
    let raw: Value = serde_json::from_str(std::str::from_utf8(&bytes)?.lines().next().unwrap())?;
    assert_eq!(raw["raw"], " [1.00,null] ");
    let out = tempdir()?;
    let result = export(root, "test-market", 0, 1, out.path(), true)?;
    assert_eq!(result["rows"], 4);
    let rows = fs::read_to_string(out.path().join("orderbook.jsonl"))?
        .lines()
        .map(serde_json::from_str::<Value>)
        .collect::<serde_json::Result<Vec<_>>>()?;
    assert_eq!(rows[0]["bids"][0]["price"], "0.00000100");
    assert_eq!(
        rows[0]["bids"][0]["size"],
        "3333333333333333333333.12399999"
    );
    assert_eq!(rows[1]["price_changes"][0]["asset_id"], "down");
    assert_eq!(rows[1]["price_changes"][1]["index"], 1);
    assert!(export(root, "test-market", 0, 1, out.path(), true).is_err());
    let out = tempdir()?;
    assert_eq!(
        export(root, "test-market", 1, i64::MAX, out.path(), false)?["rows"],
        2
    );
    fs::remove_file(root.join("state/registry.sqlite"))?;
    rebuild(root)?;
    assert_eq!(local_market(root, "test-market")?["files"], 2);
    assert_eq!(verify(root, false)?["rows"], 6);
    Ok(())
}
#[test]
fn crash_tail_only_recovery() -> anyhow::Result<()> {
    let d = tempdir()?;
    let root = d.path();
    let cfg = StorageConfig::default();
    {
        let mut s = Storage::open(root, &cfg)?;
        s.metadata(&[market()])?;
        s.write(vec![frame(1, 0)])?;
        s.write(vec![frame(2, 3_600_000_000_000)])?;
        // Simulate a crash after publishing the first partition and before the second seal.
    }
    let db = db(root);
    let path: String = db.query_row("SELECT path FROM files WHERE kind='orderbook'", [], |r| {
        r.get(0)
    })?;
    // Re-create the window after atomic publication but before the index transaction.
    db.execute("INSERT INTO pending VALUES(?)", [&path])?;
    for table in ["market_files", "asset_files", "files"] {
        db.execute(&format!("DELETE FROM {table} WHERE path=?"), [&path])?;
    }
    drop(db);
    let s = Storage::open(root, &cfg)?;
    assert_eq!(s.metrics()["recovery_pending"], 1);
    s.finish()?;
    let v = verify(root, true)?;
    assert_eq!(v["rows"], 2);
    assert_eq!(v["known_gaps"], 1);
    assert_eq!(v["pending_files"], 0);
    Ok(())
}
#[test]
fn historical_damage_is_offline_only() -> anyhow::Result<()> {
    let d = tempdir()?;
    let root = d.path();
    let cfg = StorageConfig::default();
    let mut s = Storage::open(root, &cfg)?;
    s.write(vec![frame(1, 1)])?;
    s.finish()?;
    let file: String =
        db(root).query_row("SELECT path FROM files WHERE kind='orderbook'", [], |r| {
            r.get(0)
        })?;
    fs::write(root.join(file), b"broken")?;
    Storage::open(root, &cfg)?.finish()?;
    assert!(verify(root, false).is_err());
    assert!(rebuild(root).is_err());
    Ok(())
}

#[test]
fn scoped_replay_tracks_only_requested_asset_market() -> anyhow::Result<()> {
    let d = tempdir()?;
    let root = d.path();
    let mut s = Storage::open(root, &StorageConfig::default())?;
    let mut m = market();
    m.selected = true;
    s.metadata(&[m])?;
    let mut a = frame(1, 10);
    let mut remove = a.events[1].clone();
    remove.message_index = 2;
    remove.price_changes = vec![Change {
        asset_id: "up".into(),
        price: "0.000001".into(),
        size: "0.0".into(),
        side: "BUY".into(),
        ..Default::default()
    }];
    a.events.push(remove);
    a.events.push(Event {
        market_id: "999".into(),
        event_type: "last_trade_price".into(),
        message_index: 3,
        ..Default::default()
    });
    s.write(vec![a, frame(2, 2_000_000)])?;
    s.finish()?;
    assert_eq!(
        polymarket_orderbook_collect::storage::active_markets(root)?.len(),
        1
    );
    let v =
        polymarket_orderbook_collect::storage::verify_scope(root, true, Some("test-market"), 0, 1)?;
    assert_eq!(v["rows"], 3);
    assert_eq!(v["deep_audit"]["replay"]["last_depth"]["up"], 1);
    assert_eq!(v["deep_audit"]["replay"]["updates_applied"], 2);
    let v = polymarket_orderbook_collect::storage::verify_scope(
        root,
        false,
        Some("test-market"),
        1,
        3,
    )?;
    assert_eq!(v["rows"], 2);
    let mut s = Storage::open(root, &StorageConfig::default())?;
    s.metadata(&[])?;
    s.finish()?;
    assert!(polymarket_orderbook_collect::storage::active_markets(root)?.is_empty());
    Ok(())
}

#[test]
fn replay_waits_for_next_snapshot_after_gap() -> anyhow::Result<()> {
    let d = tempdir()?;
    let mut s = Storage::open(d.path(), &StorageConfig::default())?;
    s.metadata(&[market()])?;
    let mut after = frame(2, 300);
    after.events.remove(0);
    s.write(vec![frame(1, 100), after, frame(3, 400)])?;
    s.quality(&json!({"at_ms":10,"gaps":[{"connection_id":42,"asset_ids":["up"],"at_ns":200}]}))?;
    s.finish()?;
    let v = polymarket_orderbook_collect::storage::verify_scope(
        d.path(),
        true,
        Some("test-market"),
        0,
        1,
    )?;
    assert_eq!(v["deep_audit"]["replay"]["updates_applied"], 2);
    assert_eq!(v["deep_audit"]["before_snapshot"], 4);
    Ok(())
}

#[test]
fn damaged_frames_use_epoch_and_sequence_even_when_receipt_times_tie() -> anyhow::Result<()> {
    let d = tempdir()?;
    let mut s = Storage::open(d.path(), &StorageConfig::default())?;
    s.metadata(&[market()])?;
    // All frames share a wall-clock time. Frame 2 has no usable siblings,
    // frame 4 has a book and a delta, and frame 6 is the first clean book.
    let mut rows = Vec::new();
    for seq in [1, 3, 4, 5, 6] {
        let mut f = frame(seq, 100);
        f.events[1].price_changes.remove(0);
        if seq == 3 || seq == 5 {
            f.events.remove(0);
        }
        rows.push(f);
    }
    let mut next_epoch = frame(2, 100);
    next_epoch.connection_epoch = 2;
    next_epoch.events[1].price_changes.remove(0);
    rows.push(next_epoch);
    s.write(rows)?;
    for seq in [2, 4] {
        s.quality(&json!({"at_ms":seq,"gaps":[{
            "connection_id":42,"asset_ids":["up"],"at_ns":100,
            "error_type":"book_decode","connection_epoch":1,
            "receive_sequence":seq,"continuation":seq==4
        }]}))?;
    }
    s.finish()?;
    let v = polymarket_orderbook_collect::storage::verify_scope(
        d.path(),
        true,
        Some("test-market"),
        0,
        1,
    )?;
    assert_eq!(v["known_gaps"], 1);
    let audit = &v["deep_audit"];
    assert_eq!(audit["snapshots"], 4);
    assert_eq!(audit["delta_entries"], 6);
    assert_eq!(audit["before_snapshot"], 3);
    assert_eq!(audit["replay"]["updates_applied"], 3);
    assert_eq!(audit["replay"]["last_depth"]["up"], 2);
    Ok(())
}

#[test]
fn legacy_decode_gap_at_the_snapshot_time_cannot_prove_recovery() -> anyhow::Result<()> {
    let d = tempdir()?;
    let mut s = Storage::open(d.path(), &StorageConfig::default())?;
    s.metadata(&[market()])?;
    let mut after = frame(2, 101);
    after.events.remove(0);
    s.write(vec![frame(1, 100), after, frame(3, 102)])?;
    s.quality(
        &json!({"gaps":[{"connection_id":42,"asset_ids":["up"],"at_ns":100,
        "reason":"undecodable book update"}]}),
    )?;
    s.finish()?;
    let v = polymarket_orderbook_collect::storage::verify_scope(
        d.path(),
        true,
        Some("test-market"),
        0,
        1,
    )?;
    assert_eq!(v["deep_audit"]["before_snapshot"], 5);
    assert_eq!(v["deep_audit"]["replay"]["updates_applied"], 1);
    Ok(())
}
