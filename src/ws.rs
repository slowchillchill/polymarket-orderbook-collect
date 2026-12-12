//! One independent WebSocket session per connection. Discovery sends desired
//! markets via watch so reconnects cannot replay stale subscription commands.
mod decode;
pub use decode::{Routes, decode};

use anyhow::{Context, Result, bail, ensure};
use futures_util::{SinkExt, StreamExt};
use polymarket_client_sdk_v2::{clob::ws::SubscriptionRequest, types::U256};
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{Semaphore, mpsc, watch};
use tokio::time::{Instant, MissedTickBehavior, interval_at, sleep, timeout};
use tokio_tungstenite::tungstenite::Message;

use crate::model::{Frame, Market, Notice};
use crate::network::{NetworkTransport, Socket};

const PING: Duration = Duration::from_secs(10);
const PONG_TIMEOUT: Duration = Duration::from_secs(20);
const FIRST_BOOK: Duration = Duration::from_secs(30);
const WRITE_TIMEOUT: Duration = Duration::from_secs(5);
const QUEUE_WAIT: Duration = Duration::from_secs(2);
const MAX_FRAME: usize = 16 * 1024 * 1024;

fn now_ns() -> i64 {
    chrono::Utc::now()
        .timestamp_nanos_opt()
        .expect("UTC outside nanosecond range")
}

async fn send(socket: &mut Socket, msg: Message) -> Result<()> {
    timeout(WRITE_TIMEOUT, socket.send(msg))
        .await
        .context("socket write timeout")??;
    Ok(())
}

async fn request(socket: &mut Socket, req: SubscriptionRequest) -> Result<()> {
    send(socket, Message::text(serde_json::to_string(&req)?)).await
}

// The collector receives the decode verdict atomically with the frame, even
// under queue pressure. Keep the public worker's Notice stream compatible.
pub(crate) struct Delivery {
    pub notice: Notice,
    pub damaged: Option<Arc<Routes>>,
}

pub(crate) enum Output {
    Collector(mpsc::Sender<Delivery>),
    Notices(mpsc::Sender<Notice>),
}

impl Output {
    fn is_closed(&self) -> bool {
        match self {
            Self::Collector(tx) => tx.is_closed(),
            Self::Notices(tx) => tx.is_closed(),
        }
    }

    async fn send(&self, notice: Notice, damaged: Option<Arc<Routes>>) -> Result<()> {
        match self {
            Self::Collector(tx) => tx
                .send(Delivery { notice, damaged })
                .await
                .map_err(|_| anyhow::anyhow!("collector stopped")),
            Self::Notices(tx) => {
                if damaged.is_some()
                    && let Notice::Frame(f) = &notice
                {
                    tx.send(Notice::Gap {
                        connection_id: f.connection_id,
                        asset_ids: Vec::new(),
                        reason: "undecodable book update".into(),
                        at_ns: f.received_timestamp_ns,
                    })
                    .await
                    .map_err(|_| anyhow::anyhow!("collector stopped"))?;
                }
                tx.send(notice)
                    .await
                    .map_err(|_| anyhow::anyhow!("collector stopped"))
            }
        }
    }
}

struct Worker {
    id: u32,
    output: Output,
    targets: watch::Receiver<Vec<Market>>,
    save_raw: bool,
    budget: Arc<Semaphore>,
    next_hint: Instant,
    next_log: Instant,
}

#[derive(Default)]
struct Session {
    routes: Arc<Routes>,
    waiting: HashMap<String, Instant>,
    sequence: u64,
    epoch: u64,
}

impl Worker {
    async fn notify(&self, notice: Notice) -> Result<()> {
        self.output.send(notice, None).await
    }

    async fn gap(&self, assets: Vec<String>, reason: String, at_ns: i64) -> Result<()> {
        self.notify(Notice::Gap {
            connection_id: self.id,
            asset_ids: assets,
            reason,
            at_ns,
        })
        .await
    }

    async fn sync(&mut self, socket: &mut Socket, session: &mut Session) -> Result<bool> {
        let next = Routes::new(&self.targets.borrow_and_update())?;
        if next.assets.is_empty() {
            return Ok(false);
        }
        let mut add = Vec::new();
        let mut remove = Vec::new();
        for (&token, condition) in &next.assets {
            match session.routes.assets.get(&token) {
                None => add.push(token),
                Some(old) => ensure!(old == condition, "active asset {token} changed market"),
            }
        }
        for token in session.routes.assets.keys() {
            if !next.assets.contains_key(token) {
                remove.push(*token)
            }
        }
        if !add.is_empty() {
            add.sort_unstable();
            let ids: Vec<String> = add.iter().map(U256::to_string).collect();
            let mut sub = SubscriptionRequest::market(add).with_custom_features(true);
            if session.routes.assets.is_empty() {
                sub.operation = None;
            }
            request(socket, sub).await?;
            let at_ns = now_ns();
            let now = Instant::now();
            for id in &ids {
                session.waiting.insert(id.clone(), now);
            }
            self.notify(Notice::Subscribed {
                connection_id: self.id,
                asset_ids: ids,
                at_ns,
            })
            .await?;
        }
        if !remove.is_empty() {
            for token in &remove {
                session.waiting.remove(&token.to_string());
            }
            request(socket, SubscriptionRequest::market_unsubscribe(remove)).await?;
        }
        session.routes = Arc::new(next);
        Ok(true)
    }

    async fn on_message(
        &mut self,
        session: &mut Session,
        text: tokio_tungstenite::tungstenite::Utf8Bytes,
        received_ns: i64,
    ) -> Result<()> {
        let n = text.len();
        ensure!(n <= MAX_FRAME, "oversized market frame ({n} bytes)");
        session.sequence += 1;
        let mut frame = Frame {
            wire_bytes: text.len(),
            connection_id: self.id,
            connection_epoch: session.epoch,
            receive_sequence: session.sequence,
            received_timestamp_ns: received_ns,
            ..Frame::default()
        };
        let diagnostics = match decode::decode_into(&text, &session.routes, &mut frame) {
            Ok(details) => details,
            Err(error) => {
                frame.errors = 1;
                decode::Diagnostics {
                    gap: true,
                    first_error: Some(error.to_string()),
                    refresh: false,
                }
            }
        };
        if self.save_raw {
            let data: bytes::Bytes = text.into();
            frame.raw = Some(data.into());
        }
        let now = Instant::now();
        if diagnostics.refresh && now >= self.next_hint {
            self.next_hint = now + Duration::from_secs(10);
            self.notify(Notice::Refresh).await?;
        }
        if let Some(reason) = diagnostics.first_error
            && now >= self.next_log
        {
            self.next_log = now + Duration::from_secs(10);
            self.notify(Notice::Error(format!(
                "connection {} decode: {reason}",
                self.id
            )))
            .await?;
        }
        if !diagnostics.gap && !session.waiting.is_empty() {
            for event in &frame.events {
                if event.event_type == "book"
                    && let Some(id) = &event.asset_id
                {
                    session.waiting.remove(id);
                }
            }
        }
        if frame.events.is_empty() && frame.errors == 0 && frame.raw.is_none() {
            return Ok(());
        }
        // One reservation per received frame, including all members of a JSON array.
        // The charge includes owned strings, level arrays and optional raw bytes.
        let bytes = u32::try_from(n * 4 + 512 * frame.events.len() + 128)?;
        timeout(QUEUE_WAIT, async {
            frame.permit = Some(self.budget.clone().acquire_many_owned(bytes).await?);
            // The desired catalog may change before the collector drains this
            // message. Retain its original routes only on a decode gap.
            let damaged = diagnostics.gap.then(|| Arc::clone(&session.routes));
            self.output.send(Notice::Frame(frame), damaged).await
        })
        .await
        .context("event queue saturated")??;
        Ok(())
    }

    async fn connected(&mut self, socket: &mut Socket, session: &mut Session) -> Result<()> {
        if !self.sync(socket, session).await? {
            return Ok(());
        }
        let start = Instant::now();
        let mut last_pong = start;
        let mut heartbeat = interval_at(start + PING, PING);
        heartbeat.set_missed_tick_behavior(MissedTickBehavior::Delay);
        loop {
            tokio::select! {
                biased;
                change=self.targets.changed()=>{
                    if change.is_err() || !self.sync(socket,session).await? {return Ok(())}
                }
                _=heartbeat.tick()=>{
                    ensure!(last_pong.elapsed()<PONG_TIMEOUT,"market heartbeat expired");
                    send(socket,Message::text("PING")).await?;
                    let mut overdue=Vec::new();
                    session.waiting.retain(|id,subscribed|{
                        if subscribed.elapsed()>=FIRST_BOOK {overdue.push(id.clone());false} else {true}
                    });
                    if !overdue.is_empty() {
                        self.gap(overdue,"no initial book after 30 seconds".into(),now_ns()).await?;
                    }
                }
                msg=socket.next()=>{
                    let received_ns=now_ns();
                    match msg.context("market channel ended")?? {
                        Message::Text(text) if text=="PONG"=>last_pong=Instant::now(),
                        Message::Text(text) if text=="PING"=>send(socket,Message::text("PONG")).await?,
                        Message::Text(text)=>self.on_message(session,text,received_ns).await?,
                        Message::Ping(payload)=>send(socket,Message::Pong(payload)).await?,
                        Message::Pong(_)=>last_pong=Instant::now(),
                        Message::Close(_)=>bail!("market channel closed"),
                        Message::Binary(_)|Message::Frame(_)=>bail!("unexpected non-text market frame"),
                    }
                }
            }
        }
    }

    async fn run(mut self, transport: NetworkTransport) -> Result<()> {
        let mut delay = 1_u64;
        let mut epoch = 0;
        loop {
            if self.output.is_closed() || self.targets.has_changed().is_err() {
                return Ok(());
            }
            if self.targets.borrow_and_update().is_empty() {
                if self.targets.changed().await.is_err() {
                    return Ok(());
                }
                continue;
            }
            // Dropping the final watch sender cancels an in-flight dial too.
            let dial = transport.websocket();
            tokio::pin!(dial);
            let socket = loop {
                tokio::select! {
                    changed=self.targets.changed()=>{
                        if changed.is_err(){return Ok(())}
                        if self.targets.borrow().is_empty(){break None}
                    }
                    result=&mut dial=>break Some(result),
                }
            };
            let Some(socket) = socket else { continue };
            let error = match socket {
                Err(error) => error,
                Ok(mut socket) => {
                    let started = Instant::now();
                    epoch = (now_ns() as u64).max(epoch + 1);
                    let mut session = Session {
                        epoch,
                        ..Session::default()
                    };
                    let result = self.connected(&mut socket, &mut session).await;
                    match result {
                        Ok(()) => {
                            let _ = timeout(Duration::from_secs(1), socket.close(None)).await;
                            delay = 1;
                            continue;
                        }
                        Err(error) => {
                            if started.elapsed() >= Duration::from_secs(60) {
                                delay = 1
                            }
                            error
                        }
                    }
                }
            };
            if self.output.is_closed() {
                return Ok(());
            }
            self.gap(Vec::new(), format!("{error:#}"), now_ns()).await?;
            let wait = Duration::from_millis((delay * fastrand::u64(800..=1200)).min(30_000));
            delay = (delay * 2).min(30);
            let pause = sleep(wait);
            tokio::pin!(pause);
            loop {
                tokio::select! {
                    _=&mut pause=>break,
                    changed=self.targets.changed()=>{
                        if changed.is_err() {return Ok(())}
                        if self.targets.borrow().is_empty(){break}
                    }
                }
            }
        }
    }
}

/// Run one WebSocket worker until all senders of the target set are dropped.
/// An empty target set pauses this worker without consuming a connection.
pub async fn worker(
    id: u32,
    transport: NetworkTransport,
    targets: watch::Receiver<Vec<Market>>,
    output: mpsc::Sender<Notice>,
    save_raw: bool,
    budget: Arc<Semaphore>,
) -> Result<()> {
    run_worker(
        id,
        transport,
        targets,
        Output::Notices(output),
        save_raw,
        budget,
    )
    .await
}

pub(crate) async fn run_worker(
    id: u32,
    transport: NetworkTransport,
    targets: watch::Receiver<Vec<Market>>,
    output: Output,
    save_raw: bool,
    budget: Arc<Semaphore>,
) -> Result<()> {
    Worker {
        id,
        targets,
        output,
        save_raw,
        budget,
        next_hint: Instant::now(),
        next_log: Instant::now(),
    }
    .run(transport)
    .await
}
