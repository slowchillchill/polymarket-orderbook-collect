# Network settings

The CLI connects directly by default and ignores HTTP proxy environment
variables. Discovery, WebSocket subscriptions, retries and reconnects all
use the same network settings.

## Optional SOCKS5h proxy

Add the following section to your job file or to
`$XDG_CONFIG_HOME/polymarket-orderbook-collect/local.toml` for all jobs.
The default configuration directory is `~/.config`.

```toml
[network]
proxy = "socks5h://127.0.0.1:1080"
```

Replace the example address and port with those of your proxy. The collector
supports unauthenticated SOCKS5h with a numeric IP address. The proxy resolves
target hostnames. HTTPS and WSS still validate the target certificate.

If the proxy fails, the collector never falls back to a direct connection.
Leave `allow_direct_fallback` unset or set it to `false`. To require a proxy
and prevent job files from overriding `[network]`, set `require_proxy = true`
in `local.toml`. Rust library callers supply their own `NetworkConfig`.

## Timeouts and retries

The HTTP pool permits four concurrent requests by default. Total timeouts
are 15 seconds per request and connection timeouts are 5 seconds. Transient
failures get up to three attempts within a request, including the first.
A 429 response sets a shared delay. Long waits defer work to the next
scheduler cycle. Credentials and redirects are unnecessary for public feeds.
A failed directory page does not replace an existing complete page set.

The market channel uses text heartbeats every ten seconds. Each connection
owns its retry timer and sends its latest desired subscription after reconnecting.
The delay doubles from one second up to 30 seconds with jitter. A stable
connection of at least 60 seconds resets the delay.

Network tests use mock servers on loopback. They confirm that requests for
dummy names are tunneled with SOCKS domain addressing, TLS handshakes occur
inside the tunnel, and proxy refusal does not dial a reachable target.
