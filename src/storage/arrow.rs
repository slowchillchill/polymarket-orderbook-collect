use super::*;
use arrow_array::builder::{
    ArrayBuilder, ListBuilder, StringBuilder, StructBuilder, UInt32Builder,
};
use arrow_array::{ArrayRef, ListArray, StructArray};
use arrow_schema::{DataType, Field, Fields, Schema};
use std::sync::{Arc, OnceLock};

const LEVEL: &[&str] = &["price", "size"];
const CHANGE: &[&str] = &[
    "asset_id", "price", "size", "side", "hash", "best_bid", "best_ask",
];

fn list(names: &[&str], index: bool) -> ListBuilder<StructBuilder> {
    let mut fields: Vec<Field> = names
        .iter()
        .map(|s| Field::new(*s, DataType::Utf8, true))
        .collect();
    let mut builders: Vec<Box<dyn ArrayBuilder>> = names
        .iter()
        .map(|_| Box::new(StringBuilder::new()) as Box<dyn ArrayBuilder>)
        .collect();
    if index {
        fields.push(Field::new("index", DataType::UInt32, true));
        builders.push(Box::new(UInt32Builder::new()));
    }
    ListBuilder::new(StructBuilder::new(Fields::from(fields), builders))
}
fn fill(row: &mut StructBuilder, values: &[Option<&str>]) {
    for (index, value) in values.iter().enumerate() {
        row.field_builder::<StringBuilder>(index)
            .unwrap()
            .append_option(*value);
    }
    row.append(true);
}

pub(super) fn batch(frames: &[Frame], facts: &mut Facts) -> Result<RecordBatch> {
    static SCHEMA: OnceLock<Arc<Schema>> = OnceLock::new();
    let mut bids = list(LEVEL, false);
    let mut asks = list(LEVEL, false);
    let mut changes = list(CHANGE, true);
    let mut rows = Vec::with_capacity(frames.iter().map(|f| f.events.len()).sum());
    for f in frames {
        let ms = f.received_timestamp_ns.div_euclid(1_000_000);
        if facts.rows == 0 {
            facts.start = ms;
            facts.end = ms;
        }
        facts.start = facts.start.min(ms);
        facts.end = facts.end.max(ms);
        for e in &f.events {
            facts.rows += 1;
            rows.push((f, e));
            if !facts.markets.contains(&e.market_id) {
                facts.markets.insert(e.market_id.clone());
            }
            if let Some(id) = &e.asset_id
                && !facts.assets.contains(id)
            {
                facts.assets.insert(id.clone());
            }
            for (side, levels) in [(&mut bids, &e.bids), (&mut asks, &e.asks)] {
                for v in levels {
                    fill(side.values(), &[Some(&v.price), Some(&v.size)]);
                }
                side.append(e.event_type == "book");
            }
            for c in &e.price_changes {
                if !facts.assets.contains(&c.asset_id) {
                    facts.assets.insert(c.asset_id.clone());
                }
                let row = changes.values();
                row.field_builder::<UInt32Builder>(CHANGE.len())
                    .unwrap()
                    .append_value(c.index);
                fill(
                    row,
                    &[
                        Some(&c.asset_id),
                        Some(&c.price),
                        Some(&c.size),
                        Some(&c.side),
                        c.hash.as_deref(),
                        c.best_bid.as_deref(),
                        c.best_ask.as_deref(),
                    ],
                );
            }
            changes.append(e.event_type == "price_change");
        }
    }
    macro_rules! strings {
        ($key:ident) => {
            Arc::new(StringArray::from_iter(
                rows.iter().map(|(_, e)| e.$key.as_deref()),
            )) as ArrayRef
        };
    }
    macro_rules! required {
        ($key:ident) => {
            Arc::new(StringArray::from_iter_values(
                rows.iter().map(|(_, e)| e.$key.as_str()),
            )) as ArrayRef
        };
    }
    let columns: Vec<(&str, ArrayRef)> = vec![
        (
            "received_timestamp_ns",
            Arc::new(Int64Array::from_iter_values(
                rows.iter().map(|(f, _)| f.received_timestamp_ns),
            )),
        ),
        (
            "exchange_timestamp_ms",
            Arc::new(Int64Array::from_iter(
                rows.iter().map(|(_, e)| e.exchange_timestamp_ms),
            )),
        ),
        (
            "connection_id",
            Arc::new(UInt32Array::from_iter_values(
                rows.iter().map(|(f, _)| f.connection_id),
            )),
        ),
        (
            "connection_epoch",
            Arc::new(UInt64Array::from_iter_values(
                rows.iter().map(|(f, _)| f.connection_epoch),
            )),
        ),
        (
            "receive_sequence",
            Arc::new(UInt64Array::from_iter_values(
                rows.iter().map(|(f, _)| f.receive_sequence),
            )),
        ),
        (
            "message_index",
            Arc::new(UInt32Array::from_iter_values(
                rows.iter().map(|(_, e)| e.message_index),
            )),
        ),
        ("market_id", required!(market_id)),
        ("condition_id", required!(condition_id)),
        ("asset_id", strings!(asset_id)),
        ("event_type", required!(event_type)),
        ("bids", Arc::new(bids.finish())),
        ("asks", Arc::new(asks.finish())),
        ("price_changes", Arc::new(changes.finish())),
        ("price", strings!(price)),
        ("size", strings!(size)),
        ("side", strings!(side)),
        ("hash", strings!(hash)),
        ("best_bid", strings!(best_bid)),
        ("best_ask", strings!(best_ask)),
        ("extra", strings!(extra)),
    ];
    let schema = SCHEMA.get_or_init(|| {
        Arc::new(Schema::new(
            columns
                .iter()
                .map(|(n, a)| Field::new(*n, a.data_type().clone(), true))
                .collect::<Vec<_>>(),
        ))
    });
    Ok(RecordBatch::try_new(
        schema.clone(),
        columns.into_iter().map(|(_, a)| a).collect(),
    )?)
}

pub(super) fn aux(ms: i64, rows: &[(String, String, String, String)]) -> Result<RecordBatch> {
    Ok(RecordBatch::try_from_iter(vec![
        (
            "observed_at_ms",
            Arc::new(Int64Array::from(vec![ms; rows.len()])) as ArrayRef,
        ),
        (
            "market_id",
            Arc::new(StringArray::from_iter_values(
                rows.iter().map(|v| v.0.as_str()),
            )),
        ),
        (
            "slug",
            Arc::new(StringArray::from_iter_values(
                rows.iter().map(|v| v.1.as_str()),
            )),
        ),
        (
            "asset_id",
            Arc::new(StringArray::from_iter_values(
                rows.iter().map(|v| v.2.as_str()),
            )),
        ),
        (
            "payload",
            Arc::new(StringArray::from_iter_values(
                rows.iter().map(|v| v.3.as_str()),
            )),
        ),
    ])?)
}

pub(super) fn event_json(batch: &RecordBatch, n: usize) -> Result<Value> {
    let mut row = serde_json::Map::new();
    let schema = batch.schema();
    for (field, array) in schema.fields().iter().zip(batch.columns()) {
        let value = if array.is_null(n) {
            Value::Null
        } else if let Some(list) = array.as_any().downcast_ref::<ListArray>() {
            let children = list.value(n);
            let values = children
                .as_any()
                .downcast_ref::<StructArray>()
                .context("expected struct items")?;
            let mut items = Vec::new();
            for i in 0..values.len() {
                let mut item = serde_json::Map::new();
                for (f, a) in values.fields().iter().zip(values.columns()) {
                    item.insert(f.name().to_owned(), scalar(a, i)?);
                }
                items.push(Value::Object(item));
            }
            Value::Array(items)
        } else {
            scalar(array, n)?
        };
        row.insert(field.name().to_owned(), value);
    }
    Ok(Value::Object(row))
}
fn scalar(array: &ArrayRef, n: usize) -> Result<Value> {
    if array.is_null(n) {
        return Ok(Value::Null);
    }
    macro_rules! value {
        ($ty:ty) => {
            if let Some(col) = array.as_any().downcast_ref::<$ty>() {
                return Ok(json!(col.value(n)));
            }
        };
    }
    value!(Int64Array);
    value!(StringArray);
    value!(UInt32Array);
    value!(UInt64Array);
    anyhow::bail!("unsupported projection {:?}", array.data_type())
}
