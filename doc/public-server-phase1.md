# Phase 1: public-serving server — work split and interfaces

Goal: replace the single-threaded, blocking `server.rs` with a server fit for
public use (TLS, WebSocket, limits, no head-of-line blocking), while keeping
on-disk and config compatibility with upstream electrs.

## Compatibility rules (all phases)

* Never change the bindex RocksDB (schema, column families, format marker).
  Upstream electrs must be able to open the same `db_dir` after running this fork.
* Extra on-disk data (phase 2) goes in a sibling directory that upstream ignores.
* Existing config keys, `ELECTRS_*` env vars and default ports keep their meaning;
  new options are additive with defaults.

## Work split (one branch / worktree each, no file overlap)

| Area | Owns | Branch |
|---|---|---|
| core | `src/electrum.rs`, `src/status.rs`, `src/tracker.rs`, `src/mempool.rs`, `src/subscriptions.rs`, `src/types.rs` | `phase1-core` |
| net | `src/net/**`, `Cargo.toml` deps | `phase1-net` |
| harness | `tools/electrum-bench/**`, `tests/e2e/**` | `phase1-harness` |
| integration (lead) | `src/server.rs`, `src/lib.rs`, `src/config.rs`, docs | `public-server` |

## Interface: net layer (`src/net/mod.rs`)

The network layer is generic over a protocol handler so it can be built and tested
without bitcoind:

```rust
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

pub enum Transport { Tcp, Ssl, Ws, Wss }

pub struct NetConfig {
    pub listeners: Vec<(std::net::SocketAddr, Transport)>,
    pub tls_cert_file: Option<std::path::PathBuf>,
    pub tls_key_file: Option<std::path::PathBuf>,
    pub limits: crate::config::Limits,
}

pub struct Server<H: Handler> { /* owns tokio runtime + rayon worker pool */ }
impl<H: Handler> Server<H> {
    /// Binds every listener (error if any bind fails) and starts serving.
    pub fn start(handler: std::sync::Arc<H>, config: NetConfig, metrics: &crate::metrics::Metrics) -> anyhow::Result<Self>;
    /// Broadcast an update to all sessions (called from the sync thread).
    pub fn publish(&self, update: H::Update);
    /// Stop accepting, close sessions, stop worker threads (bounded wait).
    pub fn shutdown(self);
}
```

## Interface: core (`src/electrum.rs`)

```rust
pub struct Client;            // Default + Send
pub struct Update;            // Send + Sync; produced once per sync pass
impl Rpc {                    // Rpc: Send + Sync
    pub fn new(config: &Config, metrics: Metrics) -> Result<Self>;
    pub fn signal(&self) -> &Signal;
    pub fn sync(&self) -> Result<SyncResult>;            // SyncResult { done, changed }
    pub fn refresh_subscriptions(&self) -> Update;       // re-sync every subscribed scripthash once
    pub fn handle_requests(&self, client: &mut Client, lines: &[String]) -> Vec<String>;
    pub fn notifications(&self, client: &mut Client, update: Option<&Update>) -> Vec<String>;
}
```

The lead wires these together in `server.rs`: `impl net::Handler for Rpc`, a sync
loop on the main thread that calls `rpc.sync()`, and on `changed` calls
`server.publish(rpc.refresh_subscriptions())`.
