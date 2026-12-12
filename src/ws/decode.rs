//! Decode once at the network boundary. No price arithmetic or book rebuilding here.
use std::collections::HashMap;

use anyhow::{Context, Result, bail, ensure};
use polymarket_client_sdk_v2::types::{B256, U256};
use serde_json::{Map, Value};

use crate::model::{Change, Event, Frame, Level, Market};

#[derive(Default)]
pub struct Routes {
    pub(super) assets: HashMap<U256, B256>,
    markets: HashMap<B256, String>,
}

impl Routes {
    /// Construct a routing table only when the desired subscription set changes.
    pub fn new(markets: &[Market]) -> Result<Self> {
        let mut table = Self::default();
        for market in markets {
            let condition = market
                .condition_id
                .parse::<B256>()
                .context("bad condition ID")?;
            if let Some(id) = table.markets.insert(condition, market.id.clone()) {
                ensure!(
                    id == market.id,
                    "conflicting markets for condition {condition}"
                );
            }
            for outcome in &market.outcomes {
                let token = outcome.asset_id.parse::<U256>().context("bad asset ID")?;
                if let Some(id) = table.assets.insert(token, condition) {
                    ensure!(id == condition, "conflicting markets for asset {token}");
                }
            }
        }
        Ok(table)
    }

    pub(crate) fn asset_ids(&self) -> Vec<String> {
        self.assets.keys().map(U256::to_string).collect()
    }

    fn matches(&self, token: &str, condition: B256) -> Result<bool> {
        let Some(expected) = self.assets.get(&token.parse::<U256>()?) else {
            // A late message for an asset just removed from the subscription.
            return Ok(false);
        };
        ensure!(
            *expected == condition,
            "asset {token} has conflicting market"
        );
        Ok(true)
    }
}

type Fields = Map<String, Value>;

fn take(fields: &mut Fields, key: &'static str) -> Option<String> {
    match fields.remove(key)? {
        Value::String(value) if !value.is_empty() => Some(value),
        Value::Number(value) => Some(value.to_string()),
        _ => None,
    }
}

fn required(fields: &mut Fields, key: &'static str) -> Result<String> {
    take(fields, key).with_context(|| format!("missing {key}"))
}

fn array(fields: &mut Fields, key: &'static str) -> Result<Vec<Value>> {
    match fields.remove(key) {
        Some(Value::Array(items)) => Ok(items),
        _ => bail!("missing array {key}"),
    }
}

fn depth(fields: &mut Fields, key: &'static str) -> Result<Vec<Level>> {
    array(fields, key)?
        .into_iter()
        .map(|mut v| {
            let row = v.as_object_mut().context("invalid book level")?;
            Ok(Level {
                price: required(row, "price")?,
                size: required(row, "size")?,
            })
        })
        .collect()
}

fn changes(fields: &mut Fields, routes: &Routes, condition: B256) -> Result<Vec<Change>> {
    let entries = array(fields, "price_changes")?;
    ensure!(!entries.is_empty(), "empty price change");
    let mut result = Vec::with_capacity(entries.len());
    for (i, mut entry) in entries.into_iter().enumerate() {
        let item = entry.as_object_mut().context("invalid price change")?;
        let asset_id = required(item, "asset_id")?;
        if !routes.matches(&asset_id, condition)? {
            continue;
        }
        let side = required(item, "side")?;
        ensure!(
            matches!(side.as_str(), "BUY" | "SELL"),
            "unknown price change side"
        );
        result.push(Change {
            index: i as u32,
            asset_id,
            side,
            price: required(item, "price")?,
            size: required(item, "size")?,
            hash: take(item, "hash"),
            best_bid: take(item, "best_bid"),
            best_ask: take(item, "best_ask"),
        });
    }
    Ok(result)
}

fn item(mut value: Value, routes: &Routes, index: u32) -> Result<Option<Event>> {
    let obj = value.as_object_mut().context("expected an object")?;
    let event_type = required(obj, "event_type")?;
    let condition_id = required(obj, "market")?;
    let condition = condition_id.parse::<B256>()?;
    let mut event = Event {
        message_index: index,
        condition_id,
        event_type,
        exchange_timestamp_ms: take(obj, "timestamp").map(|s| s.parse()).transpose()?,
        hash: take(obj, "hash"),
        ..Event::default()
    };
    match event.event_type.as_str() {
        "new_market" | "market_resolved" => {
            // Broadcast notifications for other markets are discovery hints only.
            if !routes.markets.contains_key(&condition) {
                return Ok(None);
            }
        }
        "price_change" => {
            event.price_changes = changes(obj, routes, condition)?;
            if event.price_changes.is_empty() {
                return Ok(None);
            }
        }
        "book" | "best_bid_ask" | "last_trade_price" | "tick_size_change" => {
            let id = required(obj, "asset_id")?;
            if !routes.matches(&id, condition)? {
                return Ok(None);
            }
            event.asset_id = Some(id);
            match event.event_type.as_str() {
                "book" => {
                    event.bids = depth(obj, "bids")?;
                    event.asks = depth(obj, "asks")?;
                }
                "best_bid_ask" => {
                    event.best_bid = take(obj, "best_bid");
                    event.best_ask = take(obj, "best_ask");
                }
                "last_trade_price" => {
                    event.price = Some(required(obj, "price")?);
                    event.size = take(obj, "size");
                    event.side = take(obj, "side");
                }
                _ => ensure!(
                    obj.get("new_tick_size").is_some_and(|v| !v.is_null()),
                    "missing new_tick_size"
                ),
            }
        }
        _ => bail!("unknown event type"),
    }
    event.market_id = routes
        .markets
        .get(&condition)
        .context("missing market route")?
        .clone();
    // Preserve e.g. exchange sequence, tick sizes and settlement fields, including
    // future additions, without serializing the book or the entire frame again.
    if !obj.is_empty() {
        event.extra = Some(serde_json::to_string(obj)?)
    }
    Ok(Some(event))
}

#[derive(Default)]
pub(super) struct Diagnostics {
    pub refresh: bool,
    pub gap: bool,
    pub first_error: Option<String>,
}

pub(super) fn decode_into(text: &str, routes: &Routes, frame: &mut Frame) -> Result<Diagnostics> {
    let mut diagnostics = Diagnostics::default();
    let mut consume = |index, value: Value| {
        let kind = value.get("event_type").and_then(Value::as_str);
        let affects_book = matches!(
            kind,
            Some("book" | "price_change" | "tick_size_change") | None
        );
        diagnostics.refresh |= matches!(kind, Some("new_market" | "market_resolved"));
        match item(value, routes, index) {
            Ok(Some(event)) => frame.events.push(event),
            Ok(None) => (),
            Err(error) => {
                frame.errors += 1;
                diagnostics.gap |= affects_book;
                if diagnostics.first_error.is_none() {
                    diagnostics.first_error = Some(format!("array index {index}: {error}"));
                }
            }
        }
    };
    match serde_json::from_str::<Value>(text)? {
        Value::Array(items) => {
            for (i, value) in items.into_iter().enumerate() {
                consume(i as u32, value)
            }
        }
        single => consume(0, single),
    }
    Ok(diagnostics)
}

/// Decode an already received frame. Malformed array members do not discard siblings.
/// A malformed JSON document is reported as an error.
pub fn decode(
    text: &str,
    routes: &Routes,
    connection_id: u32,
    epoch: u64,
    sequence: u64,
    received_ns: i64,
    save_raw: bool,
) -> Result<Frame> {
    let mut frame = Frame {
        wire_bytes: text.len(),
        connection_id,
        connection_epoch: epoch,
        receive_sequence: sequence,
        received_timestamp_ns: received_ns,
        raw: save_raw.then(|| text.as_bytes().to_vec()),
        ..Frame::default()
    };
    decode_into(text, routes, &mut frame)?;
    Ok(frame)
}
