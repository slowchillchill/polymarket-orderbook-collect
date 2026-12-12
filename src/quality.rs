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
    fn observe(&mut self, kind: &str, ts: i64) {
        self.last_message_ns = Some(ts);
        match kind {
            "book" => {
                self.first_snapshot_ns.get_or_insert(ts);
                self.snapshot_count += 1;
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
    pub snapshots: u64,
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
    pub fn gap(&mut self, id: u32, mut assets: Vec<String>, reason: String, at: i64) {
        if assets.is_empty() {
            assets = self
                .assets
                .values()
                .filter(|c| c.connection_id == id && c.stopped_at_ns.is_none())
                .map(|c| c.asset_id.clone())
                .collect();
        }
        assets.retain(|a| {
            self.assets
                .get(a)
                .is_some_and(|c| c.open_gap_ns.is_none() && c.stopped_at_ns.is_none())
        });
        if assets.is_empty() {
            return;
        }
        for a in &assets {
            if let Some(c) = self.assets.get_mut(a) {
                c.known_gap_count += 1;
                c.ready = false;
                c.open_gap_ns.get_or_insert(at);
            }
        }
        self.gap_count += 1;
        self.gaps
            .push(json!({"at_ns":at,"connection_id":id,"asset_ids":assets,"reason":reason}));
    }
    pub fn observe(&mut self, f: &Frame) {
        self.frames += 1;
        self.events += f.events.len() as u64;
        self.bytes += f.wire_bytes as u64;
        self.errors += f.errors as u64;
        for e in &f.events {
            self.snapshots += u64::from(e.event_type == "book");
            if let Some(a) = &e.asset_id
                && let Some(c) = self.assets.get_mut(a)
            {
                c.observe(&e.event_type, f.received_timestamp_ns);
            }
            self.changes += e.price_changes.len() as u64;
            for change in &e.price_changes {
                if let Some(c) = self.assets.get_mut(&change.asset_id) {
                    c.observe("price_change", f.received_timestamp_ns);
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
        q.observe(&Frame {
            received_timestamp_ns: 40,
            events: vec![Event {
                asset_id: Some("42".into()),
                event_type: "book".into(),
                ..Default::default()
            }],
            ..Default::default()
        });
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
}
