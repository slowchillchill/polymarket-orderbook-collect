//! The mock tunnel terminates on loopback. It never resolves or dials its destination.
use futures_util::{SinkExt, StreamExt};
use polymarket_orderbook_collect::network::{HttpStatus, NetworkConfig, NetworkTransport};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::time::{Instant, timeout};
use tokio_tungstenite::{accept_async, tungstenite::Message};

async fn listener() -> TcpListener {
    TcpListener::bind("127.0.0.1:0").await.unwrap()
}
fn proxied(proxy: &TcpListener) -> NetworkTransport {
    NetworkTransport::new(&NetworkConfig {
        require_proxy: true,
        proxy: Some(format!("socks5h://{}", proxy.local_addr().unwrap())),
        ..Default::default()
    })
    .unwrap()
}
async fn socks(proxy: &TcpListener, host: &str, port: u16) -> TcpStream {
    let (mut s, peer) = timeout(Duration::from_secs(5), proxy.accept())
        .await
        .unwrap()
        .unwrap();
    assert!(peer.ip().is_loopback());
    assert_eq!(s.read_u8().await.unwrap(), 5);
    let n = s.read_u8().await.unwrap();
    let mut methods = vec![0; n as usize];
    s.read_exact(&mut methods).await.unwrap();
    assert!(methods.contains(&0));
    s.write_all(&[5, 0]).await.unwrap();
    let mut request = [0; 4];
    s.read_exact(&mut request).await.unwrap();
    assert_eq!(
        request,
        [5, 1, 0, 3],
        "expected SOCKS CONNECT with remote DNS"
    );
    let n = s.read_u8().await.unwrap();
    let mut address = vec![0; n as usize];
    s.read_exact(&mut address).await.unwrap();
    assert_eq!(address, host.as_bytes());
    assert_eq!(s.read_u16().await.unwrap(), port);
    s.write_all(&[5, 0, 0, 1, 127, 0, 0, 1, 0, 0])
        .await
        .unwrap();
    s
}
async fn reply(mut s: TcpStream, code: u16, headers: &str, body: &str) {
    let mut request = Vec::new();
    while !request.ends_with(b"\r\n\r\n") {
        assert!(request.len() < 8192);
        request.push(s.read_u8().await.unwrap());
    }
    assert!(request.starts_with(b"GET "));
    let response = format!(
        "HTTP/1.1 {code} Test\r\nConnection: close\r\nContent-Length: {}\r\n{headers}\r\n{body}",
        body.len()
    );
    s.write_all(response.as_bytes()).await.unwrap();
}

#[test]
fn proxy_requirements_fail_closed() {
    for addr in [
        None,
        Some("socks5://127.0.0.1:12345"),
        Some("socks5h://host.invalid:12345"),
        Some("socks5h://127.0.0.1:0"),
    ] {
        assert!(
            NetworkTransport::new(&NetworkConfig {
                proxy: addr.map(str::to_string),
                require_proxy: true,
                ..Default::default()
            })
            .is_err()
        );
    }
    assert!(
        NetworkTransport::new(&NetworkConfig {
            allow_direct_fallback: true,
            ..Default::default()
        })
        .is_err()
    );
}

#[tokio::test]
async fn ws_uses_socks_domain_and_reconnects_through_same_proxy() {
    let proxy = listener().await;
    let client = proxied(&proxy).with_ws_url("ws://feed.invalid:8999/ws/market");
    let server = tokio::spawn(async move {
        for _ in 0..2 {
            let s = socks(&proxy, "feed.invalid", 8999).await;
            let mut peer = accept_async(s).await.unwrap();
            peer.send(Message::text("PONG")).await.unwrap();
        }
    });
    for _ in 0..2 {
        let mut ws = client.websocket().await.unwrap();
        assert_eq!(ws.next().await.unwrap().unwrap().to_text().unwrap(), "PONG");
    }
    server.await.unwrap();
    assert_eq!(client.metrics()["ws_attempts"], 2);
}

#[tokio::test]
async fn wss_starts_tls_inside_proxy_and_rejects_plain_http() {
    let proxy = listener().await;
    let client = proxied(&proxy).with_ws_url("wss://feed.invalid/ws/market");
    let server = tokio::spawn(async move {
        let mut s = socks(&proxy, "feed.invalid", 443).await;
        // TLS handshake record and major version.
        assert_eq!(s.read_u16().await.unwrap(), 0x1603);
        s.write_all(b"HTTP/1.1 101 Switching Protocols\r\n\r\n")
            .await
            .unwrap();
    });
    assert!(client.websocket().await.is_err());
    server.await.unwrap();
}

#[tokio::test]
async fn ws_proxy_refusal_never_dials_a_reachable_target() {
    let proxy = listener().await;
    let direct = listener().await;
    let client = proxied(&proxy).with_ws_url(&format!("ws://{}/", direct.local_addr().unwrap()));
    let server = tokio::spawn(async move {
        let (mut s, _) = proxy.accept().await.unwrap();
        assert_eq!(s.read_u8().await.unwrap(), 5);
        s.write_all(&[5, 255]).await.unwrap();
    });
    tokio::select! {
        biased;
        _=direct.accept()=>panic!("unexpected direct connection"),
        result=client.websocket()=>assert!(result.is_err()),
    }
    server.await.unwrap();
}

#[tokio::test]
async fn http_retries_429_and_500_through_proxy_with_remote_dns() {
    let proxy = listener().await;
    let client = proxied(&proxy);
    let server = tokio::spawn(async move {
        let s = socks(&proxy, "gamma.invalid", 80).await;
        let start = Instant::now();
        reply(s, 429, "Retry-After: 2\r\n", "{}").await;
        let s = socks(&proxy, "gamma.invalid", 80).await;
        assert!(start.elapsed() >= Duration::from_secs(2));
        reply(s, 500, "", "{}").await;
        reply(socks(&proxy, "gamma.invalid", 80).await, 200, "", "[1]").await;
    });
    let data = client
        .get("http://gamma.invalid/events", &[])
        .await
        .unwrap();
    assert_eq!(data[0], 1);
    server.await.unwrap();
    let stats = client.metrics();
    assert_eq!(stats["http_requests"], 3);
    assert_eq!(stats["http_retries"], 2);
}

#[tokio::test]
async fn http_permanent_and_malformed_responses_are_not_retried() {
    let proxy = listener().await;
    let client = proxied(&proxy);
    let server = tokio::spawn(async move {
        for code in [400, 401, 403, 404, 200] {
            reply(
                socks(&proxy, "gamma.invalid", 80).await,
                code,
                "",
                "not-json",
            )
            .await;
        }
    });
    for code in [400, 401, 403, 404] {
        let err = client
            .get("http://gamma.invalid/markets", &[])
            .await
            .unwrap_err();
        assert_eq!(err.downcast_ref::<HttpStatus>().unwrap().0, code);
    }
    assert!(
        client
            .get("http://gamma.invalid/markets", &[])
            .await
            .is_err()
    );
    server.await.unwrap();
    assert_eq!(client.metrics()["http_retries"], 0);
}

#[tokio::test]
async fn http_does_not_bypass_an_unavailable_proxy() {
    let proxy = listener().await;
    let direct = listener().await;
    let client = proxied(&proxy);
    let target = format!("http://{}/", direct.local_addr().unwrap());
    let server = tokio::spawn(async move {
        for _ in 0..3 {
            let (mut s, _) = timeout(Duration::from_secs(7), proxy.accept())
                .await
                .unwrap()
                .unwrap();
            assert_eq!(s.read_u8().await.unwrap(), 5);
            s.write_all(&[5, 255]).await.unwrap();
        }
    });
    tokio::select! {
        biased;
        _=direct.accept()=>panic!("unexpected direct HTTP connection"),
        result=client.get(&target,&[])=>assert!(result.is_err()),
    }
    server.await.unwrap();
    assert_eq!(client.metrics()["http_requests"], 3);
}
