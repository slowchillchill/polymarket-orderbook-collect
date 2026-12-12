# Polymarket Orderbook Collect

Record public Polymarket order books from a slug or a recurring selection. One Rust process discovers markets, subscribes to outcome assets, and publishes Zstandard-compressed Parquet. No wallet, account, GPU, Python runtime, or external database is needed.

## Build

Use a current stable Rust toolchain on Linux, a C/C++ build toolchain, CMake, pkg-config, and the system CA certificates. SQLite is bundled. This project has been built on x86_64 Linux with Rust 1.95.

```sh
cargo build --release --locked
export PATH="$PWD/target/release:$PATH"
pm-collect --help
```

## First recording

```sh
pm-collect preview series btc-updown-5m
pm-collect series btc-updown-5m --duration 10m --output ./data
pm-collect status ./data
pm-collect verify ./data
```

Use Ctrl+C or SIGTERM to finish the current files. Published files can be read during collection. Temporary files are incomplete. A closed market lookup can show local history but cannot download the entire past order book from Gamma or the current book endpoint.

## Choose a scope

```sh
pm-collect list types
pm-collect search Bitcoin
pm-collect market MARKET_SLUG
pm-collect event EVENT_SLUG --market-type moneyline,spreads,totals
pm-collect type nba-moneyline
pm-collect tag weather
pm-collect preview run --config examples/multi-market.toml
pm-collect run --config examples/crypto.toml --output ./data
```

A market slug identifies one question. An event may contain hundreds of markets. A preset follows a rule over time. Use preview to inspect actual scopes and excluded markets. For broad capture, explicitly provide an asset limit, e.g. `pm-collect all --max-assets 1000`. This limits subscriptions, not directory pagination.

## Read your data

```sh
pm-collect verify ./data --deep --market MARKET_SLUG
pm-collect export market MARKET_SLUG --data ./data --output ./sample
```

Use `--jsonl` for JSON Lines. UTC filters use an inclusive `--from` and exclusive `--to`. Market events are grouped by receipt hour. Recordings include snapshots, grouped changes, coverage and known gaps. A fresh snapshot restores a baseline, but does not retroactively fill a gap.

The CLI uses explicit transport settings. Configure a required SOCKS5h proxy **before** connecting if direct access is inappropriate. The public default without a network configuration is direct. See [network settings](docs/network-and-proxy.md).

## Guides

- [中文说明](README.zh-CN.md)
- [Selection rules](docs/market-discovery.md) and [configuration](docs/configuration.md)
- [Architecture](docs/architecture.md) and [migration decisions](docs/migration-decisions.md)
- [Parquet schema](docs/data-format.md), [storage](docs/storage.md), [recovery](docs/recovery.md)
- [Performance](docs/performance.md) and [validation](docs/acceptance.md)
- [Contributing](CONTRIBUTING.md)

Local release candidate. No license has been selected. Public distribution is pending review.
