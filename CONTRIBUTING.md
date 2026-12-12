# Contributing

Start with a small preset or a saved public protocol example. Never attach
credentials, personal proxy settings, private logs or large market recordings.
Use invented IDs and loopback servers in integration tests.

To add a recurring alias, confirm the official series slug and numeric ID
and edit `presets/crypto.toml`. Add a boundary example to the discovery tests.
To add a league selection, use a valid sport and market type in
`presets/sports.toml`. For a private rule use a named `[[selectors]]` entry
in a job file. You do not have to change the WebSocket parser.

Run these checks after dependencies are available.

```sh
cargo fmt --all -- --check
cargo clippy --all-targets --offline --locked -- -D warnings
cargo test --workspace --offline --locked
cargo build --release --offline --locked
```

Tests use fixtures or loopback. Live smoke tests require explicit network
configuration and a separate output directory. Report the number of assets,
duration, observed gaps, host resources and output size. Public release and
external contributions are pending a license decision.
