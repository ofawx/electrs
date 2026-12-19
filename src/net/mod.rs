//! Network layer: listeners, transports, limits and sessions. See doc/public-server-phase1.md.
//!
//! Connections are served by a multi-threaded tokio runtime (network I/O only), while the
//! protocol work (`Handler::handle` / `Handler::notify`) runs on a dedicated rayon pool.
//! Each session executes its requests strictly one at a time, so one connection occupies
//! at most one worker, and writes through a bounded queue to a separate writer task, so a
//! client that does not read cannot block anybody else.

mod limits;
mod session;
mod stats;
mod tls;

#[cfg(test)]
mod tests;

use anyhow::{Context, Result};
use tokio::{
    net::{TcpListener, TcpStream},
    sync::{broadcast, oneshot},
    time::timeout,
};
use tokio_tungstenite::tungstenite::protocol::WebSocketConfig;
use tokio_util::sync::CancellationToken;

use std::{
    net::SocketAddr,
    path::PathBuf,
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    },
    time::{Duration, Instant},
};

use crate::{config::Limits, metrics::Metrics};

use self::{
    limits::{ConnGuard, ConnLimiter, CostLimiter, IpKey},
    session::{Peer, RequestStream, ResponseSink},
    stats::NetMetrics,
    tls::TlsState,
};

/// Electrum protocol implementation, driven by the network layer.
pub trait Handler: Send + Sync + 'static {
    /// Per-connection protocol state (subscriptions etc.).
    type Session: Send + 'static;
    /// Broadcast to every session after each index/mempool sync.
    type Update: Send + Sync + 'static;

    fn new_session(&self) -> Self::Session;
    /// One request (a JSON line or WebSocket text message: single call or batch).
    /// Returns response messages, without trailing newline. Blocking: runs on the worker pool.
    fn handle(&self, session: &mut Self::Session, request: String) -> Vec<String>;
    /// Notifications owed to this session. `update == None` means updates were
    /// missed (lagged), so check everything. Blocking: runs on the worker pool.
    fn notify(&self, session: &mut Self::Session, update: Option<&Self::Update>) -> Vec<String>;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Transport {
    Tcp = 0,
    Ssl = 1,
    Ws = 2,
    Wss = 3,
}

impl Transport {
    pub fn label(self) -> &'static str {
        match self {
            Transport::Tcp => "tcp",
            Transport::Ssl => "ssl",
            Transport::Ws => "ws",
            Transport::Wss => "wss",
        }
    }

    fn uses_tls(self) -> bool {
        matches!(self, Transport::Ssl | Transport::Wss)
    }
}

pub struct NetConfig {
    pub listeners: Vec<(SocketAddr, Transport)>,
    pub tls_cert_file: Option<PathBuf>,
    pub tls_key_file: Option<PathBuf>,
    pub limits: Limits,
}

const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);
const UPDATES_CAPACITY: usize = 16;
const PRUNE_INTERVAL: Duration = Duration::from_secs(60);
const SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(5);

/// State shared by the listeners and all sessions.
pub(crate) struct Shared<H: Handler> {
    handler: Arc<H>,
    pool: rayon::ThreadPool,
    inflight: Arc<AtomicUsize>,
    limits: Limits,
    conns: Arc<ConnLimiter>,
    costs: CostLimiter,
    metrics: NetMetrics,
    updates: broadcast::Sender<Arc<H::Update>>,
    tls: Option<TlsState>,
    cancel: CancellationToken,
}

struct InflightGuard(Arc<AtomicUsize>);

impl Drop for InflightGuard {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

impl<H: Handler> Shared<H> {
    /// Run blocking `job` on the worker pool and charge its execution time to `key`.
    /// Returns `None` if the job panicked.
    async fn execute<T, F>(&self, key: IpKey, kind: &'static str, job: F) -> Option<T>
    where
        T: Send + 'static,
        F: FnOnce() -> T + Send + 'static,
    {
        let (tx, rx) = oneshot::channel();
        let submitted = Instant::now();
        self.inflight.fetch_add(1, Ordering::SeqCst);
        let inflight = InflightGuard(Arc::clone(&self.inflight));
        let metrics = self.metrics.clone();
        self.pool.spawn(move || {
            let _inflight = inflight; // released even if `job` panics
            let start = Instant::now();
            metrics
                .queue_wait
                .observe(kind, (start - submitted).as_secs_f64());
            let result = job();
            let _ = tx.send((result, start.elapsed()));
        });
        let (result, elapsed) = rx.await.ok()?;
        self.metrics.exec_time.observe(kind, elapsed.as_secs_f64());
        self.costs.charge(key, elapsed, Instant::now());
        Some(result)
    }
}

/// Network server: owns the tokio runtime and the worker pool.
pub struct Server<H: Handler> {
    shared: Arc<Shared<H>>,
    runtime: Option<tokio::runtime::Runtime>,
    local_addrs: Vec<(SocketAddr, Transport)>,
}

impl<H: Handler> Server<H> {
    /// Binds every listener (error if any bind fails) and starts serving.
    pub fn start(handler: Arc<H>, config: NetConfig, metrics: &Metrics) -> Result<Self> {
        let limits = config.limits;
        let tls = if config.listeners.iter().any(|(_, t)| t.uses_tls()) {
            let cert = config
                .tls_cert_file
                .context("a TLS certificate file is required for SSL/WSS listeners")?;
            let key = config
                .tls_key_file
                .context("a TLS private key file is required for SSL/WSS listeners")?;
            Some(TlsState::new(cert, key)?)
        } else {
            None
        };

        let pool = rayon::ThreadPoolBuilder::new()
            .num_threads(limits.rpc_threads.max(1))
            .thread_name(|i| format!("rpc-worker-{}", i))
            .panic_handler(|payload| {
                let msg = payload
                    .downcast_ref::<&str>()
                    .map(|s| s.to_string())
                    .or_else(|| payload.downcast_ref::<String>().cloned())
                    .unwrap_or_default();
                error!("RPC worker panicked (client disconnected): {}", msg);
            })
            .build()
            .context("failed to create RPC worker pool")?;

        let runtime = tokio::runtime::Builder::new_multi_thread()
            .thread_name("electrs-net")
            .enable_all()
            .build()
            .context("failed to create network runtime")?;

        let listeners = runtime.block_on(async {
            let mut listeners = Vec::with_capacity(config.listeners.len());
            for &(addr, transport) in &config.listeners {
                let listener = TcpListener::bind(addr).await.with_context(|| {
                    format!("failed to bind {} listener on {}", transport.label(), addr)
                })?;
                listeners.push((listener, transport));
            }
            anyhow::Ok(listeners)
        })?;

        let (updates, _) = broadcast::channel(UPDATES_CAPACITY);
        let shared = Arc::new(Shared {
            handler,
            pool,
            inflight: Arc::default(),
            conns: ConnLimiter::new(limits.max_clients, limits.max_clients_per_ip),
            costs: CostLimiter::new(limits.rpc_cost_rate, limits.rpc_cost_burst),
            limits,
            metrics: NetMetrics::new(metrics),
            updates,
            tls,
            cancel: CancellationToken::new(),
        });

        let mut local_addrs = Vec::with_capacity(listeners.len());
        for (listener, transport) in listeners {
            let addr = listener.local_addr()?;
            info!("serving Electrum RPC ({}) on {}", transport.label(), addr);
            local_addrs.push((addr, transport));
            runtime.spawn(accept_loop(Arc::clone(&shared), listener, transport));
        }
        runtime.spawn(prune_loop(Arc::clone(&shared)));

        Ok(Self {
            shared,
            runtime: Some(runtime),
            local_addrs,
        })
    }

    /// Actual listening addresses (useful when binding port 0).
    pub fn local_addrs(&self) -> &[(SocketAddr, Transport)] {
        &self.local_addrs
    }

    /// Broadcast an update to all sessions (called from the sync thread).
    pub fn publish(&self, update: H::Update) {
        let _ = self.shared.updates.send(Arc::new(update)); // fails only without sessions
    }

    /// Stop accepting, close sessions, stop worker threads (bounded wait).
    pub fn shutdown(mut self) {
        self.shared.cancel.cancel();
        if let Some(runtime) = self.runtime.take() {
            runtime.shutdown_timeout(SHUTDOWN_TIMEOUT);
        }
        // rayon cannot join its threads: wait for running jobs to finish instead
        let deadline = Instant::now() + SHUTDOWN_TIMEOUT;
        while self.shared.inflight.load(Ordering::SeqCst) > 0 {
            if Instant::now() >= deadline {
                warn!(
                    "{} RPC requests still running at shutdown",
                    self.shared.inflight.load(Ordering::SeqCst)
                );
                break;
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        info!("network server stopped");
    }
}

impl<H: Handler> Drop for Server<H> {
    fn drop(&mut self) {
        self.shared.cancel.cancel();
        if let Some(runtime) = self.runtime.take() {
            runtime.shutdown_background();
        }
    }
}

async fn prune_loop<H: Handler>(shared: Arc<Shared<H>>) {
    let mut interval = tokio::time::interval(PRUNE_INTERVAL);
    loop {
        tokio::select! {
            _ = shared.cancel.cancelled() => return,
            _ = interval.tick() => shared.costs.prune(Instant::now()),
        }
    }
}

async fn accept_loop<H: Handler>(
    shared: Arc<Shared<H>>,
    listener: TcpListener,
    transport: Transport,
) {
    loop {
        let accepted = tokio::select! {
            _ = shared.cancel.cancelled() => return,
            r = listener.accept() => r,
        };
        let (stream, addr) = match accepted {
            Ok(conn) => conn,
            Err(e) => {
                // e.g. out of file descriptors: back off instead of spinning
                warn!("failed to accept {} connection: {}", transport.label(), e);
                tokio::time::sleep(Duration::from_millis(100)).await;
                continue;
            }
        };
        let key = IpKey::new(addr.ip());
        let guard = match shared.conns.try_acquire(key) {
            Ok(guard) => guard,
            Err(reject) => {
                debug!("{}: rejected ({})", addr, reject.label());
                shared.metrics.rejected.inc(reject.label());
                continue; // dropping the stream closes it
            }
        };
        if let Err(e) = stream.set_nodelay(true) {
            warn!("{}: failed to set TCP_NODELAY: {}", addr, e);
        }
        shared.metrics.accepted.inc(transport.label());
        tokio::spawn(handle_connection(
            Arc::clone(&shared),
            stream,
            Peer { addr, key },
            transport,
            guard,
        ));
    }
}

async fn handle_connection<H: Handler>(
    shared: Arc<Shared<H>>,
    stream: TcpStream,
    peer: Peer,
    transport: Transport,
    _guard: ConnGuard,
) {
    shared.metrics.add_client(transport, 1);
    let reason = match open_transport(&shared, stream, transport).await {
        Ok((requests, responses)) => {
            debug!("{}: connected via {}", peer.addr, transport.label());
            session::run_session(Arc::clone(&shared), peer, requests, responses).await
        }
        Err((reason, e)) => {
            debug!("{}: {} failed: {:#}", peer.addr, reason, e);
            reason
        }
    };
    shared.metrics.disconnects.inc(reason);
    shared.metrics.add_client(transport, -1);
}

type OpenResult = Result<(RequestStream, ResponseSink), (&'static str, anyhow::Error)>;

async fn open_transport<H: Handler>(
    shared: &Shared<H>,
    stream: TcpStream,
    transport: Transport,
) -> OpenResult {
    let max = shared.limits.max_request_bytes;
    Ok(match transport {
        Transport::Tcp => session::lines(stream, max),
        Transport::Ssl => session::lines(tls_handshake(shared, stream).await?, max),
        Transport::Ws => session::websocket(ws_handshake(stream, max).await?),
        Transport::Wss => {
            let tls = tls_handshake(shared, stream).await?;
            session::websocket(ws_handshake(tls, max).await?)
        }
    })
}

async fn tls_handshake<H: Handler>(
    shared: &Shared<H>,
    stream: TcpStream,
) -> Result<tokio_rustls::server::TlsStream<TcpStream>, (&'static str, anyhow::Error)> {
    let acceptor = shared.tls.as_ref().expect("TLS not configured").acceptor();
    match timeout(HANDSHAKE_TIMEOUT, acceptor.accept(stream)).await {
        Ok(Ok(stream)) => Ok(stream),
        Ok(Err(e)) => Err(("tls_handshake", e.into())),
        Err(_) => Err(("tls_handshake", anyhow!("timed out"))),
    }
}

async fn ws_handshake<S>(
    stream: S,
    max_request_bytes: usize,
) -> Result<tokio_tungstenite::WebSocketStream<S>, (&'static str, anyhow::Error)>
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
{
    let config = WebSocketConfig::default()
        .max_message_size(Some(max_request_bytes))
        .max_frame_size(Some(max_request_bytes));
    let handshake = tokio_tungstenite::accept_async_with_config(stream, Some(config));
    match timeout(HANDSHAKE_TIMEOUT, handshake).await {
        Ok(Ok(ws)) => Ok(ws),
        Ok(Err(e)) => Err(("ws_handshake", e.into())),
        Err(_) => Err(("ws_handshake", anyhow!("timed out"))),
    }
}
