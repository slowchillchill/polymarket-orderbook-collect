# Network settings

Set the network policy before the first online command. The local file is
`$XDG_CONFIG_HOME/polymarket-orderbook-collect/local.toml`, with
`~/.config` as the default config root. These settings are shared by the
directory client, market subscriptions, retries and redials.

```toml
[network]
proxy = "socks5h://127.0.0.1:1080"
require_proxy = true
allow_direct_fallback = false
```

Replace the example port with your own SOCKS5 listener. Only numeric
proxy addresses and unauthenticated SOCKS5h are supported. Target host names
are passed to the proxy. HTTPS and WSS still validate the target certificate.
If the local configuration requires a proxy, a per-job configuration cannot
override its network section. Direct fallback is never allowed.

Without a configured proxy the public CLI uses direct connections. It ignores
ambient HTTP proxy variables. The Rust library caller supplies its own
NetworkConfig. Deleting the local config, starting under another user or
changing the configuration root can change the effective policy. Use OS-level
egress controls as well when running on a restricted host. CLI settings do
not configure Cargo or any other process.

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
