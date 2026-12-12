# Local validation · 2026-12-12

**Offline throughput passed. Live coverage was partial.** All 1,663,245 events
accepted during the 30-minute run were read back from Parquet. Four interruptions
were recorded. Two connections were still waiting for a fresh baseline when
the timer expired. Do not treat this recording as a continuous 30-minute book.

## Build and regression checks

The test host ran Linux x86_64 with Rust 1.95. The release binary used for the
live run had SHA-256
`6628f056011ba03e663e72417699f04ac12420d058b3e10835ef7944ba8fa03a`.
The commands below use a populated Cargo cache.

```sh
cargo fmt --all -- --check
cargo clippy --workspace --all-targets --locked --offline -- -D warnings
cargo test --workspace --locked --offline
cargo build --release --locked --offline
```

A release build from the staged source in a clean directory finished in 45.87 s.
That executable listed the built-in types and reproduced both full deep reads.

All 34 tests passed. They cover exact and overlapping scopes, rolling windows,
pagination failures, sports scheduling, proxy refusal, remote DNS, retries,
heartbeats, missing snapshots, queue saturation, optional raw capture, writer
drain, interrupted publication, recovery, scoped replay and export. Protocol
faults use loopback servers. Publication was tested on a filesystem supporting
advisory locks, hard links and directory sync.

## Offline workload

The [paced benchmark](performance.md) delivered 3,000,000 structured events
in 600 seconds plus 31 ms of final drain. A separate deep read returned
3,000,000 rows, 60,000 snapshots, 3,360,000 price-change entries and zero
unmapped entries. The test measures decoding, queueing and storage. It does
not establish exchange-wide throughput.

## Live selection and route

The live process ran with a required Hong Kong SOCKS5h proxy. A separate
host-side process guard restricted TCP connections to the local proxy listener.
Target DNS was delegated to the proxy. The guard recorded no denied connections
during the main run. The same route was used for the restart check. Exit
location was checked before the run and again after the restart. These local
controls and addresses are outside the source distribution.

The selection combined BTC and ETH five-minute series, the January 2027 Fed
decision event, one exact child of that event and the NBA moneyline preset.
An overlapping child retained both source labels. Preview found 112 matching
markets, 102 scheduled for later and 10 eligible, including one NBA game.
The asset cap was 100, with up to 12 assets per connection. The live job
used two connections and 20 concurrent assets. The two rolling series each
produced eight distinct market slugs across the hour boundary. Raw capture
was disabled.

| Metric | 03:58:01–04:28:01 UTC |
|---|---:|
| Recording timer / total process wall time | 1,800.04 s / 1,809.16 s |
| HTTP requests / HTTP retries / WebSocket connection attempts | 98 / 0 / 8 |
| Application messages / input bytes | 1,663,195 / 1,021,995,313 |
| Structured events / read-back rows | 1,663,245 / 1,663,245 |
| Full snapshots / price-change entries | 17,998 / 3,176,462 |
| Distinct assets with at least one snapshot | 44 |
| Parse errors / unmapped entries / changes before baseline | 0 / 0 / 0 |
| Known interruptions / ready assets at stop | 4 / 0 of 20 |
| Arrow batches / single-row batches / row groups | 1,744 / 2 / 46 |
| Order book files / order book bytes | 29 / 106,421,203 |
| All Parquet files / bytes / pending publications | 88 / 106,723,416 / 0 |
| Receipt to queue p50 / p95 / p99 upper bounds | 7 / 31 / 127 µs |
| Peak reserved queue bytes | 11,679,724 |
| User + system CPU seconds including process guard | 18.80 + 3.43 |
| Peak RSS measured by the process timer | 76,624 KiB |

## Interpreting the gaps

Around 04:24:52 UTC one connection closed. That connection later experienced
a heartbeat timeout. Both interruptions recovered, with 20 of 20 assets ready
again at 04:26:01 and 04:27:01. In the final minute both connections timed out.
Subsequent handshake timeouts extended the two open gaps. The observations
do not identify which component caused the failures. A heartbeat timeout
marks detection time. Missing updates may start earlier.

`state=duration` reports why the process stopped. Check `stream.known_gaps`,
`stream.ready` and the per-asset coverage records separately. A successful
exit and matching row counts establish that the writer drained its accepted
events. Neither proves continuous source delivery.

An independent 20-second BTC restart used an existing smoke-test directory
and the same proxy. After one HTTP retry all four assets obtained a baseline,
13,925 new rows were recorded and no new gap was observed. The main archive
was left intact. This check cannot fill earlier gaps.

## Read-back procedure

```sh
pm-collect verify ./data --deep
pm-collect verify ./data --deep --market btc-updown-5m-1797049200
pm-collect export market btc-updown-5m-1797049200 --data ./data --output ./sample
```

The scoped read of that BTC market contained 265,748 events, 3,990 snapshots,
508,434 applied updates across two outcome books and one known interruption.
Use a slug in your own recording when repeating the check. The project uses
a [new archive format](data-format.md). It does not require or modify older
training datasets. Whole-site collection and long-term uptime remain unverified.
