//! Transport framing and the generic per-connection session loop.

use futures_util::{future, Sink, SinkExt, Stream, StreamExt};
use tokio::{
    io::{AsyncRead, AsyncWrite},
    sync::{broadcast, mpsc, OwnedSemaphorePermit, Semaphore},
    time::{sleep, sleep_until, timeout, Instant},
};
use tokio_tungstenite::{
    tungstenite::{Error as WsError, Message},
    WebSocketStream,
};
use tokio_util::codec::{FramedRead, FramedWrite, LinesCodec, LinesCodecError};

use std::{future::Future, net::SocketAddr, pin::Pin, sync::Arc, time::Duration};

use super::{limits::IpKey, Handler, Shared};

/// Why a request stream failed (`reason` is used as a metric label).
#[derive(Debug)]
pub(crate) struct ReadError {
    pub(crate) reason: &'static str,
    pub(crate) detail: String,
}

pub(crate) type RequestStream = Pin<Box<dyn Stream<Item = Result<String, ReadError>> + Send>>;
pub(crate) type ResponseSink = Pin<Box<dyn Sink<String, Error = anyhow::Error> + Send>>;

/// Newline-delimited JSON (TCP and SSL transports).
pub(crate) fn lines<S>(stream: S, max_request_bytes: usize) -> (RequestStream, ResponseSink)
where
    S: AsyncRead + AsyncWrite + Send + 'static,
{
    let (r, w) = tokio::io::split(stream);
    let reader = FramedRead::new(r, LinesCodec::new_with_max_length(max_request_bytes)).map(|r| {
        r.map_err(|e| match e {
            LinesCodecError::MaxLineLengthExceeded => ReadError {
                reason: "oversize",
                detail: e.to_string(),
            },
            LinesCodecError::Io(e) if e.kind() == std::io::ErrorKind::InvalidData => ReadError {
                reason: "invalid_utf8",
                detail: e.to_string(),
            },
            LinesCodecError::Io(e) => ReadError {
                reason: "read_error",
                detail: e.to_string(),
            },
        })
    });
    let writer = SinkExt::<String>::sink_map_err(
        FramedWrite::new(w, LinesCodec::new()),
        anyhow::Error::from,
    );
    (Box::pin(reader), Box::pin(writer))
}

/// One JSON request per WebSocket message (WS and WSS transports).
pub(crate) fn websocket<S>(ws: WebSocketStream<S>) -> (RequestStream, ResponseSink)
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let (sink, stream) = ws.split();
    let reader = stream.filter_map(|msg| {
        future::ready(match msg {
            Ok(Message::Text(text)) => Some(Ok(text.as_str().to_owned())),
            Ok(Message::Binary(data)) => {
                Some(String::from_utf8(data.to_vec()).map_err(|e| ReadError {
                    reason: "invalid_utf8",
                    detail: e.to_string(),
                }))
            }
            // pings are answered by tungstenite
            Ok(Message::Ping(_) | Message::Pong(_) | Message::Frame(_)) => None,
            Ok(Message::Close(_)) => Some(Err(ReadError {
                reason: "eof",
                detail: "WebSocket closed by client".to_owned(),
            })),
            Err(e) => Some(Err(ReadError {
                reason: match e {
                    WsError::Capacity(_) => "oversize",
                    WsError::Utf8(_) => "invalid_utf8",
                    _ => "read_error",
                },
                detail: e.to_string(),
            })),
        })
    });
    let writer = sink
        .with(|s: String| future::ready(Ok::<_, WsError>(Message::text(s))))
        .sink_map_err(anyhow::Error::from);
    (Box::pin(reader), Box::pin(writer))
}

/// Run `fut` with a timeout, unless `limit` is zero (disabled).
async fn with_timeout<F: Future>(limit: Duration, fut: F) -> Option<F::Output> {
    if limit.is_zero() {
        Some(fut.await)
    } else {
        timeout(limit, fut).await.ok()
    }
}

const MAX_WRITE_BATCH: usize = 64;

/// A message waiting to be written, holding its share of the client's send budget
/// (in bytes) until it has been flushed to the socket.
pub(crate) struct Queued {
    msg: String,
    budget: OwnedSemaphorePermit,
}

/// Per-client outgoing queue, bounded both in messages (the channel) and in bytes
/// (the semaphore), so a client that stops reading cannot make the server hold
/// more than `client_send_queue_bytes` of its responses.
struct SendQueue {
    tx: mpsc::Sender<Queued>,
    budget: Arc<Semaphore>,
    max_bytes: usize,
}

impl SendQueue {
    fn new(limits: &crate::config::Limits) -> (Self, mpsc::Receiver<Queued>) {
        let (tx, rx) = mpsc::channel(limits.client_send_queue.max(1));
        // Semaphore permits are capped, and acquiring more than u32::MAX at once is impossible.
        let max_bytes = limits
            .client_send_queue_bytes
            .clamp(1, (u32::MAX as usize).min(Semaphore::MAX_PERMITS));
        let budget = Arc::new(Semaphore::new(max_bytes));
        (
            Self {
                tx,
                budget,
                max_bytes,
            },
            rx,
        )
    }

    /// Bytes charged for `msg`: a message larger than the whole budget waits for
    /// the queue to drain and is then sent on its own.
    fn cost(&self, msg: &str) -> u32 {
        msg.len().clamp(1, self.max_bytes) as u32
    }

    /// Queue a response, waiting for room (bounded by the caller's write timeout).
    async fn send(&self, msg: String) -> Result<(), &'static str> {
        let budget = Arc::clone(&self.budget)
            .acquire_many_owned(self.cost(&msg))
            .await
            .map_err(|_| "write_error")?;
        self.tx
            .send(Queued { msg, budget })
            .await
            .map_err(|_| "write_error")
    }

    /// Queue a notification without waiting: a client too far behind is dropped.
    fn try_send(&self, msg: String) -> Result<(), &'static str> {
        let budget = Arc::clone(&self.budget)
            .try_acquire_many_owned(self.cost(&msg))
            .map_err(|_| "slow_client")?;
        self.tx
            .try_send(Queued { msg, budget })
            .map_err(|e| match e {
                mpsc::error::TrySendError::Full(_) => "slow_client",
                mpsc::error::TrySendError::Closed(_) => "write_error",
            })
    }
}

/// Writes queued messages, batching whatever is already queued into one flush.
/// Returns why it stopped.
async fn write_loop(
    mut sink: ResponseSink,
    mut rx: mpsc::Receiver<Queued>,
    write_timeout: Duration,
) -> &'static str {
    let mut in_flight = Vec::with_capacity(MAX_WRITE_BATCH);
    while let Some(first) = rx.recv().await {
        let batch = async {
            // Budget is released only after the flush, once the bytes left our buffers.
            in_flight.push(first.budget);
            sink.feed(first.msg).await?;
            for _ in 1..MAX_WRITE_BATCH {
                match rx.try_recv() {
                    Ok(queued) => {
                        in_flight.push(queued.budget);
                        sink.feed(queued.msg).await?
                    }
                    Err(_) => break,
                }
            }
            let result = sink.flush().await;
            in_flight.clear();
            result
        };
        match with_timeout(write_timeout, batch).await {
            Some(Ok(())) => (),
            Some(Err(e)) => {
                debug!("write failed: {:#}", e);
                return "write_error";
            }
            None => return "write_timeout",
        }
    }
    // the session ended: close the connection gracefully
    let _ = with_timeout(write_timeout, sink.close()).await;
    "closed"
}

pub(crate) struct Peer {
    pub(crate) addr: SocketAddr,
    pub(crate) key: IpKey,
}

enum Event<U> {
    Request(Option<Result<String, ReadError>>),
    Update(Result<Arc<U>, broadcast::error::RecvError>),
}

/// Serve one client until it disconnects, misbehaves or the server shuts down.
/// Returns the disconnect reason.
pub(crate) async fn run_session<H: Handler>(
    shared: Arc<Shared<H>>,
    peer: Peer,
    mut requests: RequestStream,
    responses: ResponseSink,
) -> &'static str {
    let limits = &shared.limits;
    let (tx, rx) = SendQueue::new(limits);
    let mut writer = tokio::spawn(write_loop(responses, rx, limits.client_write_timeout));
    let mut updates = shared.updates.subscribe();
    let mut session = Some(shared.handler.new_session());
    let idle_timeout = limits.client_idle_timeout;
    let mut idle_deadline = Instant::now() + idle_timeout;
    let mut writer_done = false;

    let reason = loop {
        let event = tokio::select! {
            biased;
            _ = shared.cancel.cancelled() => break "shutdown",
            r = &mut writer => { writer_done = true; break r.unwrap_or("write_error") },
            _ = sleep_until(idle_deadline), if !idle_timeout.is_zero() => break "idle",
            req = requests.next() => Event::Request(req),
            upd = updates.recv() => Event::Update(upd),
        };
        let step = async {
            match event {
                Event::Request(None) => Err("eof"),
                Event::Request(Some(Err(e))) => {
                    debug!("{}: {} ({})", peer.addr, e.reason, e.detail);
                    Err(e.reason)
                }
                Event::Request(Some(Ok(request))) => {
                    idle_deadline = Instant::now() + idle_timeout;
                    on_request(&shared, &peer, &mut session, &tx, request).await
                }
                Event::Update(Ok(update)) => {
                    on_update(&shared, &peer, &mut session, &tx, Some(update)).await
                }
                Event::Update(Err(broadcast::error::RecvError::Lagged(n))) => {
                    debug!("{}: missed {} updates", peer.addr, n);
                    on_update(&shared, &peer, &mut session, &tx, None).await
                }
                Event::Update(Err(broadcast::error::RecvError::Closed)) => Err("shutdown"),
            }
        };
        let result = tokio::select! {
            biased;
            _ = shared.cancel.cancelled() => Err("shutdown"),
            r = &mut writer => { writer_done = true; Err(r.unwrap_or("write_error")) },
            r = step => r,
        };
        if let Err(reason) = result {
            break reason;
        }
    };

    drop(tx); // lets the writer flush pending messages and close the connection
    if !writer_done {
        if matches!(reason, "shutdown" | "slow_client") {
            writer.abort(); // pending messages may never be read
        } else {
            let limit = limits.client_write_timeout + Duration::from_secs(1);
            if timeout(limit, &mut writer).await.is_err() {
                writer.abort();
            }
        }
    }
    debug!("{}: disconnected ({})", peer.addr, reason);
    reason
}

/// Wait until the client's IP has worker-time budget again.
async fn throttle<H: Handler>(shared: &Shared<H>, peer: &Peer, kind: &str) {
    let mut total = Duration::ZERO;
    loop {
        let delay = shared.costs.delay(peer.key, std::time::Instant::now());
        if delay.is_zero() {
            break;
        }
        total += delay;
        sleep(delay).await;
    }
    if !total.is_zero() {
        debug!("{}: throttled for {:?}", peer.addr, total);
        shared
            .metrics
            .throttle_delay
            .observe(kind, total.as_secs_f64());
    }
}

async fn on_request<H: Handler>(
    shared: &Shared<H>,
    peer: &Peer,
    session: &mut Option<H::Session>,
    tx: &SendQueue,
    request: String,
) -> Result<(), &'static str> {
    throttle(shared, peer, "request").await;
    let mut state = session.take().expect("session state missing");
    let handler = Arc::clone(&shared.handler);
    let (state, responses) = shared
        .execute(peer.key, "request", move || {
            let responses = handler.handle(&mut state, request);
            (state, responses)
        })
        .await
        .ok_or("panic")?;
    *session = Some(state);

    let send_all = async {
        for msg in responses {
            tx.send(msg).await?;
        }
        Ok(())
    };
    with_timeout(shared.limits.client_write_timeout, send_all)
        .await
        .unwrap_or(Err("write_timeout"))
}

async fn on_update<H: Handler>(
    shared: &Shared<H>,
    peer: &Peer,
    session: &mut Option<H::Session>,
    tx: &SendQueue,
    update: Option<Arc<H::Update>>,
) -> Result<(), &'static str> {
    let mut state = session.take().expect("session state missing");
    let handler = Arc::clone(&shared.handler);
    let (state, notifications) = shared
        .execute(peer.key, "notify", move || {
            let notifications = handler.notify(&mut state, update.as_deref());
            (state, notifications)
        })
        .await
        .ok_or("panic")?;
    *session = Some(state);

    for msg in notifications {
        tx.try_send(msg)?;
    }
    Ok(())
}
