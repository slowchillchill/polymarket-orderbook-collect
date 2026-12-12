use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Debug, Clone, Serialize, Deserialize, Default, PartialEq, Eq)]
#[serde(default)]
pub struct Market {
    pub id: String,
    pub slug: String,
    pub condition_id: String,
    pub question: String,
    pub event_ids: Vec<String>,
    pub series_ids: Vec<String>,
    pub tags: Vec<String>,
    pub sports_market_type: Option<String>,
    pub start_ms: Option<i64>,
    pub end_ms: Option<i64>,
    pub game_start_ms: Option<i64>,
    pub active: bool,
    pub closed: bool,
    pub archived: bool,
    pub enable_order_book: bool,
    pub accepting_orders: Option<bool>,
    pub tick_size: Option<String>,
    pub minimum_order_size: Option<String>,
    pub negative_risk: bool,
    pub outcomes: Vec<Outcome>,
    pub selected: bool,
    pub reason: String,
    pub sources: Vec<String>,
    pub extra: Value,
}
#[derive(Debug, Clone, Serialize, Deserialize, Default, PartialEq, Eq)]
#[serde(default)]
pub struct Outcome {
    pub index: usize,
    pub label: String,
    pub asset_id: String,
    pub asset_kind: String,
}
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(default, deny_unknown_fields)]
pub struct Selector {
    pub name: String,
    pub selector: String,
    pub value: String,
    pub schedule: String,
    pub start_before_seconds: Option<u64>,
    pub market_types: Vec<String>,
    pub sport: Option<String>,
    pub tag_slug: Option<String>,
    pub series_slug: Option<String>,
    pub title_contains: Option<String>,
    pub slug_prefix: Option<String>,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct StorageConfig {
    pub directory: String,
    pub compression: String,
    pub compression_level: i32,
    pub save_raw: bool,
    pub file_size_mib: u64,
    pub seal_interval_seconds: u64,
}
impl Default for StorageConfig {
    fn default() -> Self {
        Self {
            directory: "./data".into(),
            compression: "zstd".into(),
            compression_level: 1,
            save_raw: false,
            file_size_mib: 128,
            seal_interval_seconds: 60,
        }
    }
}
#[derive(Debug, Default, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct Level {
    pub price: String,
    pub size: String,
}
#[derive(Debug, Default, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct Change {
    pub index: u32,
    pub asset_id: String,
    pub price: String,
    pub size: String,
    pub side: String,
    pub hash: Option<String>,
    pub best_bid: Option<String>,
    pub best_ask: Option<String>,
}
#[derive(Debug, Default, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct Event {
    pub message_index: u32,
    pub exchange_timestamp_ms: Option<i64>,
    pub market_id: String,
    pub condition_id: String,
    pub asset_id: Option<String>,
    pub event_type: String,
    pub bids: Vec<Level>,
    pub asks: Vec<Level>,
    pub price_changes: Vec<Change>,
    pub price: Option<String>,
    pub size: Option<String>,
    pub side: Option<String>,
    pub hash: Option<String>,
    pub best_bid: Option<String>,
    pub best_ask: Option<String>,
    pub extra: Option<String>,
}
#[derive(Debug, Default)]
pub struct Frame {
    pub connection_id: u32,
    pub connection_epoch: u64,
    pub receive_sequence: u64,
    pub received_timestamp_ns: i64,
    pub raw: Option<Vec<u8>>,
    pub events: Vec<Event>,
    pub wire_bytes: usize,
    pub errors: usize,
    pub permit: Option<tokio::sync::OwnedSemaphorePermit>,
}
#[derive(Debug)]
pub enum Notice {
    Frame(Frame),
    // asset_ids empty means all assets on connection
    Gap {
        connection_id: u32,
        asset_ids: Vec<String>,
        reason: String,
        at_ns: i64,
    },
    Subscribed {
        connection_id: u32,
        asset_ids: Vec<String>,
        at_ns: i64,
    },
    Error(String),
    Refresh,
}
