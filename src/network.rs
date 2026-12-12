//! Explicit split between transport and protocol. No implicit OS/environment proxy.
use anyhow::{Context, Result, bail, ensure};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    net::SocketAddr,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering::Relaxed},
    },
    time::Duration,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
    sync::{Mutex, Semaphore},
    time::{Instant, sleep_until, timeout},
};
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream, client_async_tls};
use url::Url;

pub type Socket = WebSocketStream<MaybeTlsStream<TcpStream>>;
#[derive(Default, Clone, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct NetworkConfig {
    pub proxy: Option<String>,
    pub require_proxy: bool,
    pub allow_direct_fallback: bool,
}
#[derive(Debug)]
pub struct HttpStatus(pub u16);
impl std::fmt::Display for HttpStatus {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "HTTP {}", self.0)
    }
}
impl std::error::Error for HttpStatus {}
struct Shared {
    client: reqwest::Client,
    proxy: Option<SocketAddr>,
    limit: Semaphore,
    http_resume: Mutex<Instant>,
    proxy_resume: Mutex<Instant>,
    requests: AtomicU64,
    retries: AtomicU64,
    ws_attempts: AtomicU64,
}
#[derive(Clone)]
pub struct NetworkTransport {
    shared: Arc<Shared>,
    ws_url: String,
}
impl NetworkTransport {
    pub fn new(config: &NetworkConfig) -> Result<Self> {
        Self::with_limit(config, 4)
    }
    pub fn with_limit(config: &NetworkConfig, limit: usize) -> Result<Self> {
        ensure!(
            (1..=1024).contains(&limit),
            "http_concurrency must be 1..1024"
        );
        ensure!(
            !config.allow_direct_fallback,
            "proxy fallback is not supported"
        );
        ensure!(
            !config.require_proxy || config.proxy.is_some(),
            "a proxy is required"
        );
        let mut client = reqwest::Client::builder()
            .no_proxy()
            .retry(reqwest::retry::never())
            .redirect(reqwest::redirect::Policy::none())
            .connect_timeout(Duration::from_secs(5))
            .timeout(Duration::from_secs(15))
            .user_agent(concat!("pm-collect/", env!("CARGO_PKG_VERSION")));
        let proxy = if let Some(s) = config.proxy.as_deref() {
            let addr = s
                .strip_prefix("socks5h://")
                .context("expected socks5h://IP:port")?
                .parse::<SocketAddr>()
                .context("proxy must have a numeric address and port")?;
            ensure!(addr.port() != 0, "invalid SOCKS port");
            client = client.proxy(reqwest::Proxy::all(s)?);
            Some(addr)
        } else {
            None
        };
        Ok(Self {
            shared: Arc::new(Shared {
                client: client.build()?,
                proxy,
                limit: Semaphore::new(limit),
                http_resume: Mutex::new(Instant::now()),
                proxy_resume: Mutex::new(Instant::now()),
                requests: 0.into(),
                retries: 0.into(),
                ws_attempts: 0.into(),
            }),
            ws_url: "wss://ws-subscriptions-clob.polymarket.com/ws/market".into(),
        })
    }
    pub fn with_ws_url(mut self, s: &str) -> Self {
        self.ws_url = s.to_owned();
        self
    }
    pub fn metrics(&self) -> Value {
        let s = &self.shared;
        json!({"http_requests":s.requests.load(Relaxed),"http_retries":s.retries.load(Relaxed),"ws_attempts":s.ws_attempts.load(Relaxed),"proxied":s.proxy.is_some()})
    }
    async fn proxy_wait(&self) {
        let until = *self.shared.proxy_resume.lock().await;
        if until > Instant::now() {
            sleep_until(until).await;
        }
    }
    async fn proxy_failed(&self) {
        if self.shared.proxy.is_some() {
            *self.shared.proxy_resume.lock().await = Instant::now() + Duration::from_secs(3);
        }
    }
    pub async fn get(&self, url: &str, params: &[(String, String)]) -> Result<Value> {
        let s = &self.shared;
        for attempt in 0..3 {
            // A 429 can arrive while another request is queued on the semaphore.
            let permit = loop {
                let slot = s.limit.acquire().await?;
                let after = (*s.http_resume.lock().await).max(*s.proxy_resume.lock().await);
                if after <= Instant::now() {
                    break slot;
                }
                drop(slot);
                if after > Instant::now() + Duration::from_secs(15) {
                    return Err(HttpStatus(429).into());
                }
                sleep_until(after).await;
            };
            if attempt > 0 {
                s.retries.fetch_add(1, Relaxed);
            }
            s.requests.fetch_add(1, Relaxed);
            let result = s.client.get(url).query(params).send().await;
            let error = match result {
                Ok(r) if r.status().is_success() => match r.bytes().await {
                    Ok(b) => return serde_json::from_slice(&b).context("invalid directory JSON"),
                    Err(e) => e.into(),
                },
                Ok(r) => {
                    let code = r.status().as_u16();
                    if code == 429 {
                        let d = r
                            .headers()
                            .get("retry-after")
                            .and_then(|v| v.to_str().ok())
                            .and_then(|v| {
                                v.parse::<u64>().ok().or_else(|| {
                                    chrono::DateTime::parse_from_rfc2822(v).ok().map(|d| {
                                        (d.timestamp() - chrono::Utc::now().timestamp()).max(0)
                                            as u64
                                    })
                                })
                            })
                            .unwrap_or(2);
                        let mut gate = s.http_resume.lock().await;
                        *gate = (*gate).max(Instant::now() + Duration::from_secs(d.min(86400)));
                    }
                    if !matches!(code, 408 | 429 | 500..=599) {
                        return Err(HttpStatus(code).into());
                    }
                    HttpStatus(code).into()
                }
                Err(e) => {
                    if e.is_builder() {
                        return Err(e.into());
                    }
                    if e.is_connect() {
                        self.proxy_failed().await;
                    }
                    e.into()
                }
            };
            drop(permit);
            if attempt == 2 {
                return Err(error);
            }
            tokio::time::sleep(Duration::from_millis(fastrand::u64(800..=1200) << attempt)).await;
        }
        unreachable!()
    }
    pub async fn websocket(&self) -> Result<Socket> {
        self.proxy_wait().await;
        self.shared.ws_attempts.fetch_add(1, Relaxed);
        let url = Url::parse(&self.ws_url)?;
        let host = url.host_str().context("missing market host")?;
        let port = url.port_or_known_default().context("missing market port")?;
        let stream = timeout(Duration::from_secs(5), async {
            if let Some(addr) = self.shared.proxy {
                let mut stream = match TcpStream::connect(addr).await {
                    Ok(t) => t,
                    Err(e) => {
                        self.proxy_failed().await;
                        return Err(e).context("SOCKS proxy unavailable");
                    }
                };
                socks_tunnel(&mut stream, host, port).await?;
                Ok::<_, anyhow::Error>(stream)
            } else {
                Ok(TcpStream::connect((host, port)).await?)
            }
        })
        .await
        .context("WebSocket tunnel timeout")??;
        stream.set_nodelay(true)?;
        let (ws, _) = timeout(
            Duration::from_secs(15),
            client_async_tls(self.ws_url.as_str(), stream),
        )
        .await
        .context("WebSocket handshake timeout")??;
        Ok(ws)
    }
}
// SOCKS v5, no auth, ATYP=DOMAIN. Never resolve the destination on the client.
async fn socks_tunnel(s: &mut TcpStream, host: &str, port: u16) -> Result<()> {
    let len = u8::try_from(host.len())?;
    s.write_all(&[5, 1, 0]).await?;
    ensure!(s.read_u16().await? == 0x0500, "SOCKS authentication failed");
    let mut request = vec![5, 1, 0, 3, len];
    request.extend_from_slice(host.as_bytes());
    request.extend_from_slice(&port.to_be_bytes());
    s.write_all(&request).await?;
    let mut response = [0; 4];
    s.read_exact(&mut response).await?;
    ensure!(
        response[..3] == [5, 0, 0],
        "SOCKS connect failed: {}",
        response[1]
    );
    let n = match response[3] {
        1 => 4,
        4 => 16,
        3 => s.read_u8().await? as usize,
        _ => bail!("bad SOCKS address"),
    };
    let mut skip = [0; 257];
    s.read_exact(&mut skip[..n + 2]).await?;
    Ok(())
}
