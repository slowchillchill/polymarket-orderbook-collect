# Performance and cost

These measurements are for a local Linux x86_64 release build. They do not
establish whole-exchange capacity. No GPU is used. For public feeds, message
size, market activity, connection quality and compression all affect resource
use. Repeated synthetic data compresses especially well.

## Reproduce the offline test

Use an empty, previously nonexistent output path for each run.

```sh
cargo build --release --locked --example benchmark --example costs
/usr/bin/time -v target/release/examples/benchmark /tmp/pm-bench-01 600
target/release/pm-collect verify /tmp/pm-bench-01 --deep
target/release/examples/costs
```

The generator uses a deterministic 100-event cycle every 20 milliseconds.
It includes 75 grouped price changes, 15 quote updates, 7 trades, 2 full
books in one array and 1 tick change. Every full book has 48 levels per
side. A group is one event, regardless of the number of changed assets.
The generator supplies application message text to the same decoder and
blocking writer queue as the library. It bypasses live network I/O, the
WebSocket receive loop, catalog refreshes and runtime coverage counters.

| Measurement | Offline run |
|---|---:|
| Pacing | 5,000 events/s for 600 s |
| JSON messages | 2,970,000 |
| Input bytes | 860,820,000 |
| Events / verified rows | 3,000,000 / 3,000,000 |
| Snapshot rows / change entries | 60,000 / 3,360,000 |
| Arrow batches / single-row batches | 597 / 0 |
| Mean events per batch | 5,025 |
| Row groups / order book files | 68 / 10 |
| Order book file bytes | 30,180,801 |
| Parquet bytes including metadata | 30,184,949 |
| Enqueue latency p50 / p95 / p99, histogram upper bounds | 3 / 7 / 63 µs |
| Batch latency p50 / p95 / p99, histogram upper bounds | 8,191 / 16,383 / 32,767 µs |
| Largest schedule lag | 4 ms |
| End-of-input drain | 30.8 ms |
| Process CPU seconds, user + system | 17.64 + 1.59 |
| Peak RSS | 40,644 KiB |

The decode-to-queue latency starts immediately before JSON decoding and ends
after queue handoff. It excludes transport, file writing and generator sleep.
Real capture uses complete-message receipt to writer-queue handoff. Timings
use power-of-two histogram buckets. The offline dataset has no live asset
coverage reports. Deep inspection found no missing mappings or updates before
initial books. The CPU average was about 3.2% of one logical CPU at the
specified rate, which is a paced test, not a saturation result.

## Isolated comparisons

Two runs used identical 10,000-event inputs, output settings and pacing.
The third benchmark argument adjusts the batch row limit.

```sh
target/release/examples/benchmark /tmp/pm-small-01 2 1
target/release/examples/benchmark /tmp/pm-batch-01 2 8192
```

| Batch limit | Arrow calls | Single-row batches | Output bytes | CPU seconds |
|---:|---:|---:|---:|---:|
| 1 | 9,900 | 9,800 | 91,631 | 0.21 |
| 8,192 | 2 | 0 | 91,631 | 0.08 |

A message array stays together even at a limit of one. This short comparison
shows the effect of batching within this implementation. It does not measure
another collector. Wall time was almost identical because input was paced.

For the standalone operation benchmark, median nanoseconds per lookup were
132 for string conversion and a sorted map versus 10 for a native asset key
and a hash map. Decimal text round-tripping measured 36 ns and formatting an
hour prefix measured 168 ns. The typed and cached reference operations were
below the integer nanosecond reporting resolution. These illustrative numbers
depend on the compiler, machine and chosen inputs.

See [validation](acceptance.md) for the live run and the limits of these tests.

## Cost of rereading published files

A separate SHA-256 pass over the ten offline order book files read 30,180,801
bytes. The median of five warm-cache passes after one warm-up was 19.34 ms
using Python's file digest helper. This illustrates the additional read volume
for this small dataset. Timings depend on cache state and implementation.
Normal publication and restart skip that historical digest pass. The tradeoff
is that previously published corruption may go unnoticed until a later read.
