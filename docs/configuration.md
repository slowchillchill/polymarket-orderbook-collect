# Configuration reference

Start with `examples/crypto.toml` or `examples/multi-market.toml`.
The loader reads local settings and then overlays the file passed via
`--config`. Tables merge by key. Arrays in the job replace local arrays.
Explicit CLI flags override matching job fields. If `local.toml` sets
`require_proxy = true`, the job file cannot override the local
[network settings](network-and-proxy.md).

```toml
[storage]
directory = "./data"
compression = "zstd"
compression_level = 1
save_raw = false
file_size_mib = 128
seal_interval_seconds = 60

[runtime]
max_connections = 8
max_assets_per_connection = 250
http_concurrency = 4
queue_memory_mib = 128
batch_rows = 8192
batch_memory_mib = 8
flush_interval_ms = 1000
status_interval_seconds = 10
log_level = "info"

[discovery]
refresh_seconds = 60
metadata_cache_seconds = 300

[[collectors]]
name = "rolling BTC"
selector = "series"
value = "btc-updown-5m"
```

- `max_assets` is optional under runtime except for all-market recording.
  It limits whole markets after deduplication. A market must fit within a
  single connection. Remaining capacity may be too small for a full market.
- `queue_memory_mib` controls an estimated frame budget. Decoder buffers,
  HTTP responses, in-flight Parquet row groups and the directory cache
  also consume memory. It is not a process RSS limit.
- The first row, byte or flush threshold triggers a batch. Whole wire
  messages stay together. A batch may exceed a target by one message.
- File targets and batch targets are independent. Regular flush does not
  imply durable publication. Storage must support directory sync, locks and
  hard links. Start only one writer per dataset.
- `status_interval_seconds` sets the reporting interval, capped at 60 seconds.
  Use `--json` to emit compact result JSON. Progress goes to stderr.
- `--duration 30`, `--duration 30s`, `--duration 10m` and `--duration 1h`
  limit the recording time after discovery. A live start in the past begins
  at the first available subscription. There is no retrospective backfill.
- `--output DIR` sets a recording or export destination. Use `--data DIR`
  for an existing dataset. `--raw` adds application-level WebSocket payloads.
- `--start-before SECONDS` adjusts scheduling. Use comma-separated
  `--market-type` values to limit child markets.
- `--from` and `--to` accept UTC dates or RFC3339 timestamps. Ranges are
  half open. Use the following UTC date as the end of an entire day.
- `status` reads the latest saved sample, including its timestamp. A
  stopped process may have left an old running sample after a crash.
