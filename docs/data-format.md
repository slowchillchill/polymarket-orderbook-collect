# Data format v1

Each dataset contains a collection of Parquet files compressed with Zstandard. Use
the fields below to join records. A slug is a directory lookup key. The market
ID identifies the market and each outcome has its own asset ID. An event may
contain many markets, with or without an associated series.

## Order book rows

Files under `orderbook/date=YYYY-MM-DD/hour=HH/` use UTC **local receipt time**.
One row represents one accepted exchange event. One incoming message can carry
multiple events. A price change with multiple entries remains a single row.

| Column | Arrow type | Meaning |
| --- | --- | --- |
| `received_timestamp_ns` | Int64 | Local UTC time when the complete WebSocket message arrived, in Unix nanoseconds |
| `exchange_timestamp_ms` | Int64 | Exchange timestamp in Unix milliseconds, if supplied |
| `connection_id` | UInt32 | Subscription worker |
| `connection_epoch` | UInt64 | Connection lifetime identifier |
| `receive_sequence` | UInt64 | Local message number in that connection lifetime |
| `message_index` | UInt32 | Original zero-based position in the incoming array, or zero for one object |
| `market_id` | UTF-8 | Gamma market ID |
| `condition_id` | UTF-8 | CLOB condition identifier |
| `asset_id` | UTF-8 | Outcome asset for single-asset events |
| `event_type` | UTF-8 | Public channel message type |
| `bids`, `asks` | List of structs | Full snapshot levels with text fields `price`, `size` |
| `price_changes` | List of structs | Ordered updates with the original entry index and asset ID |
| `price`, `size`, `side` | UTF-8 | Trade fields when present |
| `hash`, `best_bid`, `best_ask` | UTF-8 | Exchange hash and quote fields when present |
| `extra` | UTF-8 | JSON text for additional event-level fields, such as tick changes and resolution details |

A price-change entry carries `index` (UInt32) and UTF-8 `asset_id`, `price`, `size`,
`side`, `hash`, `best_bid` and `best_ask`. Unavailable fields are null. Lists that
do not apply to an event are null. An empty list on a snapshot represents an
empty side. Preserve price, quantity and large asset ID text during import.
Use exact decimals when arithmetic is needed.

Order rows within one connection lifetime by `(receive_sequence, message_index)`.
Use `price_changes[].index` for changes within a row. Missing indices can reflect
filtering or parse errors. Independent connections have no guaranteed common
exchange ordering. The two timestamp columns can have different clock offsets.
Do not interpret their difference as pure network delay.

## Replaying a book

1. Select a market and outcome. Read the relevant gap records, then load
   a `book` snapshot from a clean message for that asset.
2. Replace both sides whenever a new full snapshot arrives. Apply subsequent
   `price_change` entries for this asset in order. `BUY` updates bids, `SELL`
   updates asks. Set the level to the reported size and remove a zero-size level.
3. Use `tick_size_change`, `best_bid_ask`, `last_trade_price`, `new_market` and
   `market_resolved` as separate observations. A trade does not independently
   decrement the stored depth.
4. When a gap has `error_type` set to `book_decode`, skip **all** snapshots
   and price changes for the affected assets in that message, regardless of
   `message_index`. Match on `connection_id`, `connection_epoch` and
   `receive_sequence`. The message may have no order book rows at all.
   Even when timestamps tie, a higher sequence in the same connection
   lifetime identifies a later message.
5. After a gap, wait for each asset's next clean snapshot. A snapshot starts
   a new continuous interval. Intermediate events cannot be recovered from it.

## Directory and quality records

Auxiliary Parquet files contain `observed_at_ms` (Int64), `market_id`, `slug`,
`asset_id` and `payload` (UTF-8). Unused identifier fields can be empty.
Parse `payload` as JSON.

| Directory | Record |
| --- | --- |
| `metadata/markets` | Market version including scheduling state, metadata and outcome bindings |
| `metadata/series`, `metadata/events` | Links from a market version to each known series or event ID |
| `metadata/assets` | Versioned outcome index, label, asset ID and kind |
| `quality/date=YYYY-MM-DD/coverage-*.parquet` | Per-asset observations including subscription, first book, counters and stop reason |
| `quality/date=YYYY-MM-DD/gaps-*.parquet` | Known incidents and affected assets, or a recovery warning for an unconfirmed tail |

For point-in-time research use the latest version observed at or before the
decision. Coverage rows are cumulative snapshots within a tracking period.
Summing consecutive coverage snapshots double counts messages. One gap can
affect many assets. An asset can be quiet and still have a working subscription.

Coverage `snapshot_count` and stream `snapshots` count observed books, including
decodable books from damaged messages. A null `first_snapshot_ns` means no
usable snapshot has arrived during this tracking period. `ready` describes
current continuity. Replay reports the depth of the last usable book and
does not apply updates while the asset is waiting for a new snapshot.

A gap with `continuation: true` locates another damaged book inside an existing
outage. Include it in replay checks and exclude it from `known_gaps` counts.
An older decode gap without a frame position uses `at_ns`. Treat a snapshot
at that exact timestamp as ambiguous and wait for a later snapshot. Readers
that only understand time-based gaps cannot reliably replay newly recorded
damaged messages. The Parquet columns are unchanged.

## Optional original messages

With raw recording enabled, `raw/date=YYYY-MM-DD/hour=HH/*.jsonl.zst` contains
one JSON line for each retained application message. Decode `raw` as a JSON
string to recover the original UTF-8 text, including whitespace. Join it to
the projected rows using `connection_id`, `connection_epoch` and
`receive_sequence`. A message with no accepted event can have zero matching
rows. TLS records and WebSocket transport framing are outside this format.
