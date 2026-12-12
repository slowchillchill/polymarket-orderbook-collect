//! Asset coverage is an observation, not a guarantee of exchange-side delivery.
use crate::model::{Frame, Market};
use serde::Serialize;
use serde_json::{Value, json};
use std::collections::{BTreeMap, HashSet};
#[derive(Serialize, Default)]
struct Coverage {
    asset_id: String,
    market_id: String,
    connection_id: u32,
    discovered_at_ns: i64,
    subscribe_requested_at_ns: Option<i64>,
    first_snapshot_ns: Option<i64>,
    last_message_ns: Option<i64>,
    snapshot_count: u64,
    delta_count: u64,
    trade_count: u64,
    reconnect_count: u64,
    known_gap_count: u64,
    known_gap_duration_ns: i64,
    open_gap_ns: Option<i64>,
    ready: bool,
    unresolved_at_stop: bool,
    stopped_at_ns: Option<i64>,
    stop_reason: Option<String>,
}
impl Coverage {
    fn stop(&mut self, ts: i64, reason: &str) {
        self.stopped_at_ns = Some(ts);
        self.stop_reason = Some(reason.into());
        self.unresolved_at_stop = self.open_gap_ns.is_some();
        if let Some(t) = self.open_gap_ns.take() {
            self.known_gap_duration_ns += (ts - t).max(0);
        }
    }
    fn observe(&mut self, kind: &str, ts: i64, book_error: bool) {
        self.last_message_ns = Some(ts);
        match kind {
            "book" => {
                self.snapshot_count += 1;
                if book_error {
                    return;
                }
                self.first_snapshot_ns.get_or_insert(ts);
                self.ready = true;
                if let Some(g) = self.open_gap_ns.take() {
                    self.known_gap_duration_ns += (ts - g).max(0);
                }
            }
            "price_change" => self.delta_count += 1,
            "last_trade_price" => self.trade_count += 1,
            _ => (),
        }
    }
}
#[derive(Default)]
pub(crate) struct Quality {
    assets: BTreeMap<String, Coverage>,
    gaps: Vec<Value>,
    pub frames: u64,
    pub events: u64,
    pub changes: u64,
    pub bytes: u64,
    pub errors: u64,
    pub gap_count: u64,
    pub had_targets: bool,
    pub had_baseline: bool,
    snapshots: u64,
    pub subscriptions: u64,
}
pub(crate) fn now() -> i64 {
    chrono::Utc::now().timestamp_nanos_opt().unwrap()
}
impl Quality {
    pub fn reset(&mut self, desired: &[Vec<Market>]) {
        let ts = now();
        let mut keep = HashSet::new();
        for (i, group) in desired.iter().enumerate() {
            for m in group {
                for o in &m.outcomes {
                    self.had_targets = true;
                    keep.insert(&o.asset_id);
                    let c = self
                        .assets
                        .entry(o.asset_id.clone())
                        .or_insert_with(|| Coverage {
                            asset_id: o.asset_id.clone(),
                            market_id: m.id.clone(),
                            discovered_at_ns: ts,
                            ..Default::default()
                        });
                    c.connection_id = i as u32;
                    c.stopped_at_ns = None;
                    c.stop_reason = None;
                }
            }
        }
        for (id, c) in self.assets.iter_mut() {
            if !keep.contains(id) && c.stopped_at_ns.is_none() {
                c.stop(ts, "removed");
                c.ready = false;
            }
        }
    }
    pub fn subscribed(&mut self, id: u32, assets: &[String], at: i64) {
        for a in assets {
            if let Some(c) = self.assets.get_mut(a) {
                if c.subscribe_requested_at_ns.replace(at).is_some() {
                    c.reconnect_count += 1;
                }
                self.subscriptions += 1;
                c.connection_id = id;
                c.ready = false;
            }
        }
    }
    pub fn gap(&mut self, id: u32, assets: Vec<String>, reason: String, at: i64) {
        self.interrupt(id, assets, &reason, at, None);
    }

    fn interrupt(
        &mut self,
        id: u32,
        mut assets: Vec<String>,
        reason: &str,
        at: i64,
        damaged: Option<&Frame>,
    ) {
        if assets.is_empty() {
            assets = self
                .assets
                .values()
                .filter(|c| c.connection_id == id && c.stopped_at_ns.is_none())
                .map(|c| c.asset_id.clone())
                .collect();
        }
        // An open gap already blocks deltas. Only a new damaged book
        // needs another position to prevent a false recovery during replay.
        let books: HashSet<_> = damaged
            .into_iter()
            .flat_map(|f| &f.events)
            .filter(|e| e.event_type == "book")
            .filter_map(|e| e.asset_id.as_deref())
            .collect();
        let mut continued = Vec::new();
        assets.retain(|a| {
            // Directory updates can overtake a queued frame. Keep its boundary
            // even after the old coverage was reported, without touching a new owner.
            let Some(c) = self.assets.get_mut(a).filter(|c| c.connection_id == id) else {
                return damaged.is_some();
            };
            if c.stopped_at_ns.is_some() && damaged.is_none() {
                return false;
            }
            if c.open_gap_ns.is_some() || (c.stopped_at_ns.is_some() && c.unresolved_at_stop) {
                if books.contains(a.as_str()) {
                    continued.push(a.clone());
                }
                return false;
            }
            c.known_gap_count += 1;
            c.ready = false;
            if let Some(stop) = c.stopped_at_ns {
                c.unresolved_at_stop = true;
                c.known_gap_duration_ns += (stop - at).max(0);
            } else {
                c.open_gap_ns = Some(at);
            }
            true
        });
        self.gap_count += u64::from(!assets.is_empty());
        for (affected, continuation) in [(assets, false), (continued, true)] {
            if affected.is_empty() {
                continue;
            }
            let mut gap =
                json!({"at_ns":at,"connection_id":id,"asset_ids":affected,"reason":reason});
            if let Some(f) = damaged {
                gap["error_type"] = json!("book_decode");
                gap["connection_epoch"] = json!(f.connection_epoch);
                gap["receive_sequence"] = json!(f.receive_sequence);
                if continuation {
                    gap["continuation"] = json!(true);
                }
            }
            self.gaps.push(gap);
        }
    }

    pub fn observe(&mut self, f: &Frame, damaged_assets: Option<Vec<String>>) {
        let book_error = damaged_assets.is_some();
        if let Some(assets) = damaged_assets {
            self.interrupt(
                f.connection_id,
                assets,
                "undecodable book update",
                f.received_timestamp_ns,
                Some(f),
            );
        }
        self.frames += 1;
        self.events += f.events.len() as u64;
        self.bytes += f.wire_bytes as u64;
        self.errors += f.errors as u64;
        for e in &f.events {
            if e.event_type == "book" {
                self.snapshots += 1;
                self.had_baseline |= !book_error;
            }
            if let Some(a) = &e.asset_id
                && let Some(c) = self.assets.get_mut(a)
            {
                c.observe(&e.event_type, f.received_timestamp_ns, book_error);
            }
            self.changes += e.price_changes.len() as u64;
            for change in &e.price_changes {
                if let Some(c) = self.assets.get_mut(&change.asset_id) {
                    c.observe("price_change", f.received_timestamp_ns, book_error);
                }
            }
        }
    }
    pub fn stats(&self) -> Value {
        json!({"snapshots":self.snapshots,"events":self.events,"wire_messages":self.frames,"price_changes":self.changes,"input_bytes":self.bytes,
        "parse_errors":self.errors,"known_gaps":self.gap_count,"subscriptions":self.subscriptions,
        "assets":self.assets.values().filter(|c|c.stopped_at_ns.is_none()).count(),
        "ready":self.assets.values().filter(|c|c.ready&&c.stopped_at_ns.is_none()).count()})
    }
    pub fn report(&mut self, stop: Option<&str>) -> Value {
        let ts = now();
        if let Some(reason) = stop {
            for c in self
                .assets
                .values_mut()
                .filter(|c| c.stopped_at_ns.is_none())
            {
                c.stop(ts, reason);
            }
        }
        let v = json!({"at_ms":ts/1_000_000,"coverage":self.assets.values().collect::<Vec<_>>(),"gaps":std::mem::take(&mut self.gaps)});
        self.assets.retain(|_, c| c.stopped_at_ns.is_none());
        v
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::{Event, Outcome};
    #[test]
    fn retries_do_not_multiply_the_gap() {
        let mut q = Quality::default();
        q.reset(&[vec![Market {
            id: "1".into(),
            outcomes: vec![Outcome {
                asset_id: "42".into(),
                ..Default::default()
            }],
            ..Default::default()
        }]]);
        q.subscribed(0, &["42".into()], 10);
        q.gap(0, vec![], "lost".into(), 20);
        q.gap(0, vec![], "redial".into(), 30);
        assert_eq!(q.gap_count, 1);
        q.subscribed(0, &["42".into()], 35);
        q.observe(
            &Frame {
                received_timestamp_ns: 40,
                events: vec![Event {
                    asset_id: Some("42".into()),
                    event_type: "book".into(),
                    ..Default::default()
                }],
                ..Default::default()
            },
            None,
        );
        let v = q.report(None);
        assert_eq!(v["coverage"][0]["known_gap_duration_ns"], 20);
        assert_eq!(v["coverage"][0]["reconnect_count"], 1);
        assert_eq!(v["gaps"].as_array().unwrap().len(), 1);
        q.gap(0, vec![], "lost".into(), 50);
        assert_eq!(
            q.report(Some("duration"))["coverage"][0]["unresolved_at_stop"],
            true
        );
    }

    #[test]
    fn damaged_books_continue_an_open_gap_across_reports_on_one_connection() {
        let mut q = Quality::default();
        let group = |asset: &str| {
            vec![Market {
                outcomes: vec![Outcome {
                    asset_id: asset.into(),
                    ..Default::default()
                }],
                ..Default::default()
            }]
        };
        q.reset(&[group("A"), group("B")]);
        let book = |connection_id, asset: &str, seq| Frame {
            connection_id,
            connection_epoch: 17,
            receive_sequence: seq,
            received_timestamp_ns: seq as i64,
            events: vec![Event {
                asset_id: Some(asset.into()),
                event_type: "book".into(),
                ..Default::default()
            }],
            ..Default::default()
        };
        q.subscribed(0, &["A".into()], 0);
        q.subscribed(1, &["B".into()], 0);
        q.observe(&book(1, "B", 1), None);
        q.observe(&book(0, "A", 1), Some(vec!["A".into()]));
        let first = q.report(None);
        assert_eq!(first["gaps"][0]["asset_ids"], json!(["A"]));
        assert_eq!(first["gaps"][0]["receive_sequence"], 1);
        assert_eq!(first["coverage"][0]["first_snapshot_ns"], Value::Null);
        assert_eq!(first["coverage"][1]["ready"], true);
        q.observe(
            &Frame {
                connection_id: 0,
                receive_sequence: 2,
                ..Default::default()
            },
            Some(vec!["A".into()]),
        );
        q.observe(&book(0, "A", 3), Some(vec!["A".into()]));
        let second = q.report(None);
        assert_eq!(second["gaps"].as_array().unwrap().len(), 1);
        let marker = &second["gaps"][0];
        assert_eq!(marker["continuation"], true);
        assert_eq!(marker["error_type"], "book_decode");
        assert_eq!(marker["connection_epoch"], 17);
        assert_eq!(marker["receive_sequence"], 3);
        assert_eq!(q.stats()["known_gaps"], 1);
        assert_eq!(q.stats()["ready"], 1);
        q.observe(&book(0, "A", 4), None);
        let final_report = q.report(None);
        let a = &final_report["coverage"][0];
        assert_eq!(a["first_snapshot_ns"], 4);
        assert_eq!(a["known_gap_duration_ns"], 3);
        assert_eq!(a["snapshot_count"], 3);
        assert_eq!(a["known_gap_count"], 1);
        assert_eq!(q.stats()["ready"], 2);

        // A queued frame still belongs to A after the scheduler selects C.
        q.reset(&[group("C"), group("B")]);
        q.observe(&book(0, "A", 5), Some(vec!["A".into()]));
        let rotated = q.report(None);
        assert_eq!(rotated["gaps"][0]["asset_ids"], json!(["A"]));
        assert_eq!(rotated["coverage"][0]["unresolved_at_stop"], true);
        assert_eq!(rotated["coverage"][2]["known_gap_count"], 0);
    }
}
