use crate::bitcoin::{
    block::Header,
    consensus::{deserialize, encode::serialize_hex},
    constants::genesis_block,
    hashes::hex::FromHex,
    hex::DisplayHex,
    BlockHash, Transaction, Txid,
};
use anyhow::{bail, Context, Result};
use bindex::{IndexedChain, ScriptHash};
use rayon::prelude::*;
use serde_derive::Deserialize;
use serde_json::{self, json, Value};

use std::collections::{HashMap, HashSet};
use std::fmt;
use std::iter::FromIterator;
use std::net::SocketAddr;
use std::str::FromStr;
use std::sync::{
    atomic::{AtomicU64, Ordering},
    Arc, RwLockReadGuard,
};

use crate::{
    config::{Config, ELECTRS_VERSION},
    daemon::{extract_bitcoind_error, Daemon},
    mempool::Mempool,
    merkle::Proof,
    metrics::{self, Histogram, Metrics},
    signals::Signal,
    status::ScriptHashStatus,
    subscriptions::{self, Hub, LimitError, Shared, Subscriptions},
    tracker::{SyncResult, Tracker},
};

const PROTOCOL_VERSION: &str = "1.4";
const UNKNOWN_FEE: isize = -1; // (allowed by Electrum protocol)

const UNSUBSCRIBED_QUERY_MESSAGE: &str = "your wallet uses less efficient method of querying electrs, consider contacting the developer of your wallet. Reason:";

/// Per-client Electrum protocol state
#[derive(Default)]
pub struct Client {
    tip: Option<BlockHash>, // set by `blockchain.headers.subscribe`
    subscriptions: Subscriptions<ScriptHashStatus>,
}

/// What changed in one sync pass, produced by [`Rpc::refresh_subscriptions`] and
/// broadcast to every client (see [`Rpc::notifications`]).
#[derive(Debug, Default)]
pub struct Update {
    /// Subscribed scripthashes whose status may have changed.
    pub changed: HashSet<ScriptHash>,
    /// Chain tip after the sync pass.
    pub tip: Option<BlockHash>,
}

/// The index is being written by the initial sync: retry later.
#[derive(Debug)]
struct IndexBusy;

impl fmt::Display for IndexBusy {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "index is busy")
    }
}

impl std::error::Error for IndexBusy {}

#[derive(Deserialize)]
struct Request {
    id: Value,
    method: String,

    #[serde(default)]
    params: Value,
}

#[derive(Deserialize)]
#[serde(untagged)]
enum Requests {
    Single(Request),
    Batch(Vec<Request>),
}

#[derive(Deserialize, Debug, PartialEq, Eq)]
#[serde(untagged)]
enum VersionRequest {
    Single(String),
    MinMax(String, String),
}

#[derive(Deserialize)]
#[serde(untagged)]
enum TxGetArgs {
    Txid((Txid,)),
    TxidVerbose(Txid, bool),
}

impl From<&TxGetArgs> for (Txid, bool) {
    fn from(args: &TxGetArgs) -> Self {
        match args {
            TxGetArgs::Txid((txid,)) => (*txid, false),
            TxGetArgs::TxidVerbose(txid, verbose) => (*txid, *verbose),
        }
    }
}

#[derive(Deserialize)]
#[serde(untagged)]
enum TxFromPosArgs {
    HeightPos((usize, usize)),
    HeightPosMerkle((usize, usize, bool)),
}

impl From<&TxFromPosArgs> for (usize, usize, bool) {
    fn from(args: &TxFromPosArgs) -> Self {
        match args {
            TxFromPosArgs::HeightPos((height, tx_pos)) => (*height, *tx_pos, false),
            TxFromPosArgs::HeightPosMerkle(args) => *args,
        }
    }
}

#[derive(Deserialize)]
#[serde(untagged)]
enum BroadcastArgs {
    Package((Vec<String>,)),
    PackageVerbose((Vec<String>, bool)),
}

impl BroadcastArgs {
    fn txs(&self) -> &[String] {
        match self {
            BroadcastArgs::Package((txs,)) => txs,
            BroadcastArgs::PackageVerbose((txs, _)) => txs,
        }
    }

    fn verbose(&self) -> bool {
        match self {
            BroadcastArgs::Package(_) => false,
            BroadcastArgs::PackageVerbose((_, verbose)) => *verbose,
        }
    }
}

enum StandardError {
    ParseError,
    InvalidRequest,
    MethodNotFound,
    InvalidParams,
}

enum RpcError {
    // JSON-RPC spec errors
    Standard(StandardError),
    // Electrum-specific errors
    BadRequest(anyhow::Error),
    DaemonError(jsonrpc::error::RpcError),
    UnavailableIndex,
    Limit(LimitError),
}

impl RpcError {
    fn to_value(&self) -> Value {
        match self {
            RpcError::Standard(err) => match err {
                StandardError::ParseError => json!({"code": -32700, "message": "parse error"}),
                StandardError::InvalidRequest => {
                    json!({"code": -32600, "message": "invalid request"})
                }
                StandardError::MethodNotFound => {
                    json!({"code": -32601, "message": "method not found"})
                }
                StandardError::InvalidParams => {
                    json!({"code": -32602, "message": "invalid params"})
                }
            },
            RpcError::BadRequest(err) => json!({"code": 1, "message": err.to_string()}),
            RpcError::DaemonError(err) => json!({"code": 2, "message": err.message}),
            RpcError::UnavailableIndex => {
                // Internal JSON-RPC error (https://www.jsonrpc.org/specification#error_object)
                json!({"code": -32603, "message": "unavailable index"})
            }
            // Same codes as ElectrumX (EXCESSIVE_RESOURCE_USAGE and SERVER_BUSY)
            RpcError::Limit(err @ LimitError::PerClient { .. }) => {
                json!({"code": -101, "message": err.to_string()})
            }
            RpcError::Limit(err @ LimitError::Global { .. }) => {
                json!({"code": -102, "message": err.to_string()})
            }
        }
    }
}

/// Electrum RPC handler, shared by all connections.
///
/// # Locking
///
/// Lock order is `index` -> `mempool` -> scripthash status entry -> subscription hub,
/// never reversed (see [`crate::subscriptions`]). Request handlers only take read
/// locks on the index and mempool, and never hold a status entry or the hub lock
/// while calling bitcoind.
pub struct Rpc {
    tracker: Tracker,
    hub: Hub<ScriptHashStatus>,
    /// Incremented by every [`Rpc::refresh_subscriptions`] (see [`Rpc::subscribe_new`]).
    refresh_epoch: AtomicU64,
    max_subscriptions_per_client: usize,
    rpc_duration: Histogram,
    daemon: Daemon,
    signal: Signal,
    banner: String,
    genesis_hash: BlockHash,
    hosts: Value,
}

// Shared between the sync thread and request workers.
const _: () = {
    const fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<Rpc>();
    assert_send_sync::<Update>();
    const fn assert_send<T: Send>() {}
    assert_send::<Client>();
};

impl subscriptions::Status for ScriptHashStatus {
    fn statushash(&self) -> Option<crate::types::StatusHash> {
        ScriptHashStatus::statushash(self)
    }
}

/// `hosts` entry of `server.features`: every enabled listener's port, keyed by
/// the public hostname (or else the TCP listen address' IP).
fn features_hosts(config: &Config) -> Value {
    let host = config
        .public_hostname
        .clone()
        .unwrap_or_else(|| config.electrum_rpc_addr.ip().to_string());
    let tcp_addr = (!config.disable_electrum_rpc).then_some(config.electrum_rpc_addr);
    hosts_value(
        host,
        &[
            ("tcp_port", tcp_addr),
            ("ssl_port", config.electrum_ssl_addr),
            ("ws_port", config.electrum_ws_addr),
            ("wss_port", config.electrum_wss_addr),
        ],
    )
}

fn hosts_value(host: String, listeners: &[(&str, Option<SocketAddr>)]) -> Value {
    let ports: serde_json::Map<String, Value> = listeners
        .iter()
        .filter_map(|(key, addr)| Some((key.to_string(), json!(addr.as_ref()?.port()))))
        .collect();
    json!({ host: ports })
}

impl Rpc {
    /// Open the index and connect to bitcoind (index sync is done by [`Rpc::sync`]).
    pub fn new(config: &Config, metrics: Metrics) -> Result<Self> {
        let rpc_duration = metrics.histogram_vec(
            "rpc_duration",
            "RPC duration (in seconds)",
            "method",
            metrics::default_duration_buckets(),
        );
        let subscriptions_gauge = metrics.gauge(
            "subscriptions",
            "# of distinct subscribed scripthashes",
            "type",
        );

        let tracker = Tracker::new(config, metrics)?;
        let signal = Signal::new();
        let daemon = Daemon::connect(config, signal.exit_flag())?;
        Ok(Self {
            tracker,
            hub: Hub::new(config.limits.max_subscriptions, subscriptions_gauge),
            refresh_epoch: AtomicU64::new(0),
            max_subscriptions_per_client: config.limits.max_subscriptions_per_client,
            rpc_duration,
            daemon,
            signal,
            banner: config.server_banner.clone(),
            genesis_hash: genesis_block(config.network).block_hash(),
            hosts: features_hosts(config),
        })
    }

    pub fn signal(&self) -> &Signal {
        &self.signal
    }

    /// Index a batch of new blocks (or, once at the tip, update the mempool).
    pub fn sync(&self) -> Result<SyncResult> {
        self.tracker.sync(&self.daemon, self.signal.exit_flag())
    }

    /// Re-sync every subscribed scripthash once, after [`Rpc::sync`] reported a change.
    /// Errors are logged and leave the affected status unchanged.
    pub fn refresh_subscriptions(&self) -> Update {
        // Must happen-before the snapshot below (see `subscribe_new`).
        self.refresh_epoch.fetch_add(1, Ordering::SeqCst);
        let snapshot = self.hub.live();
        self.tracker.with_state(|index, mempool| {
            let mut changed: HashSet<ScriptHash> = snapshot
                .entries
                .par_iter()
                .filter_map(|(scripthash, status)| {
                    let mut status = subscriptions::lock(status);
                    let prev = status.statushash();
                    match status.sync(index, mempool) {
                        Ok(()) => (prev != status.statushash()).then_some(*scripthash),
                        Err(e) => {
                            warn!("failed to sync scripthash {}: {:#}", scripthash, e);
                            None
                        }
                    }
                })
                .collect();
            changed.extend(snapshot.fresh);
            let tip = index.headers().tip().map(|header| header.hash());
            Update { changed, tip }
        })
    }

    /// Notifications owed to `client` after `update` (or, if `None`, after missed updates).
    /// Each status change is notified at most once per client.
    pub fn notifications(&self, client: &mut Client, update: Option<&Update>) -> Vec<String> {
        let changed = update.map(|update| &update.changed);
        let mut notifications: Vec<String> = client
            .subscriptions
            .pending(changed)
            .into_iter()
            .map(|(scripthash, statushash)| {
                notification(
                    "blockchain.scripthash.subscribe",
                    &[json!(scripthash), json!(statushash)],
                )
                .to_string()
            })
            .collect();

        if let Some(old_tip) = client.tip {
            let unchanged = update.is_some_and(|update| update.tip == Some(old_tip));
            if !unchanged {
                if let Some((height, hash, header)) = self.query_tip() {
                    if hash != old_tip {
                        client.tip = Some(hash);
                        notifications.push(
                            notification(
                                "blockchain.headers.subscribe",
                                &[json!({"hex": serialize_hex(&header), "height": height})],
                            )
                            .to_string(),
                        );
                    }
                }
            }
        }
        notifications
    }

    /// The index for queries: during initial sync, the sync thread holds the write
    /// lock for long periods, so fail fast instead of waiting for it.
    fn query_index(&self) -> Result<RwLockReadGuard<'_, IndexedChain>> {
        if self.tracker.is_synced() {
            return Ok(self.tracker.index());
        }
        self.tracker.try_index().ok_or_else(|| IndexBusy.into())
    }

    /// Height, hash and header of the chain tip (`None` if the index is busy or empty).
    fn query_tip(&self) -> Option<(usize, BlockHash, Header)> {
        let index = self.query_index().ok()?;
        let headers = index.headers();
        let tip = headers.tip()?;
        Some((headers.tip_height()?, tip.hash(), *tip.header()))
    }

    fn headers_subscribe(&self, client: &mut Client) -> Result<Value> {
        let index = self.query_index()?;
        let headers = index.headers();
        let (height, tip) = headers
            .tip_height()
            .zip(headers.tip())
            .context("no headers")?;
        let header = tip.header();
        client.tip = Some(tip.hash());
        Ok(json!({"hex": serialize_hex(&header), "height": height}))
    }

    fn block_header(&self, (height,): (usize,)) -> Result<Value> {
        let index = self.query_index()?;
        let header = match index.headers().iter_headers().nth(height) {
            None => bail!("no header at {}", height),
            Some(header) => header,
        };
        Ok(json!(serialize_hex(header.header())))
    }

    fn block_headers(&self, (start_height, count): (usize, usize)) -> Result<Value> {
        let index = self.query_index()?;
        let headers = index.headers();
        let max_count = 2016usize;
        // return only the available block headers
        let end_height = std::cmp::min(
            headers.tip_height().map_or(0, |h| h + 1),
            start_height + std::cmp::min(count, max_count),
        );
        let heights = start_height..end_height;
        let count = heights.len();
        let hex_headers = headers
            .iter_headers()
            .skip(start_height)
            .take(count)
            .map(|h| serialize_hex(h.header()));

        Ok(json!({"count": count, "hex": String::from_iter(hex_headers), "max": max_count}))
    }

    fn estimate_fee(&self, (nblocks,): (u16,)) -> Result<Value> {
        Ok(self
            .daemon
            .estimate_fee(nblocks)?
            .map(|fee_rate| json!(fee_rate.to_btc()))
            .unwrap_or_else(|| json!(UNKNOWN_FEE)))
    }

    fn relayfee(&self) -> Result<Value> {
        Ok(json!(self.daemon.get_relay_fee()?.to_btc())) // [BTC/kB]
    }

    /// Run `f` on the status of `scripthash`: the client's own subscription, else a
    /// status shared by other clients, else a freshly computed one.
    fn with_status<T>(
        &self,
        client: &Client,
        scripthash: ScriptHash,
        method: &str,
        f: impl FnOnce(&ScriptHashStatus) -> T,
    ) -> Result<T> {
        if let Some(status) = client.subscriptions.get(&scripthash) {
            return Ok(f(&subscriptions::lock(status)));
        }
        info!(
            "{} {} called for unsubscribed scripthash",
            UNSUBSCRIBED_QUERY_MESSAGE, method
        );
        if let Some(status) = self.hub.get(&scripthash) {
            return Ok(f(&subscriptions::lock(&status)));
        }
        Ok(f(&self.new_status(scripthash)?))
    }

    fn scripthash_get_balance(
        &self,
        client: &Client,
        (scripthash,): &(ScriptHash,),
    ) -> Result<Value> {
        self.with_status(
            client,
            *scripthash,
            "blockchain.scripthash.get_balance",
            |status| json!(status.get_balance()),
        )
    }

    fn scripthash_get_history(
        &self,
        client: &Client,
        (scripthash,): &(ScriptHash,),
    ) -> Result<Value> {
        self.with_status(
            client,
            *scripthash,
            "blockchain.scripthash.get_history",
            |status| json!(status.get_history()),
        )
    }

    fn scripthash_list_unspent(
        &self,
        client: &Client,
        (scripthash,): &(ScriptHash,),
    ) -> Result<Value> {
        self.with_status(
            client,
            *scripthash,
            "blockchain.scripthash.listunspent",
            |status| json!(status.get_unspent()),
        )
    }

    fn scripthash_subscribe(
        &self,
        client: &mut Client,
        (scripthash,): &(ScriptHash,),
    ) -> Result<Value> {
        self.scripthashes_subscribe(client, &[*scripthash])
            .pop()
            .context("missing subscription result")?
    }

    fn scripthash_unsubscribe(
        &self,
        client: &mut Client,
        (scripthash,): &(ScriptHash,),
    ) -> Result<Value> {
        let removed = match client.subscriptions.remove(scripthash) {
            Some(status) => {
                self.hub.release(*scripthash, status);
                true
            }
            None => false,
        };
        Ok(json!(removed))
    }

    /// Subscribe `client` to `scripthashes`, returning one result per scripthash (in order).
    fn scripthashes_subscribe(
        &self,
        client: &mut Client,
        scripthashes: &[ScriptHash],
    ) -> Vec<Result<Value>> {
        // New distinct scripthashes, up to the per-client limit (the rest are refused below).
        let room = self
            .max_subscriptions_per_client
            .saturating_sub(client.subscriptions.len());
        let mut new_scripthashes = HashSet::new();
        for scripthash in scripthashes {
            if new_scripthashes.len() == room {
                break;
            }
            if !client.subscriptions.contains(scripthash) {
                new_scripthashes.insert(*scripthash);
            }
        }
        let mut results = self.subscribe_new(new_scripthashes);

        scripthashes
            .iter()
            .map(|scripthash| {
                if let Some(statushash) = client.subscriptions.resubscribe(scripthash) {
                    return Ok(json!(statushash));
                }
                match results.remove(scripthash) {
                    Some(Ok(status)) => {
                        Ok(json!(client.subscriptions.subscribe(*scripthash, status)))
                    }
                    Some(Err(e)) => Err(e),
                    None => Err(LimitError::PerClient {
                        limit: self.max_subscriptions_per_client,
                    }
                    .into()),
                }
            })
            .collect()
    }

    /// Get or create the shared statuses of `scripthashes`.
    fn subscribe_new(
        &self,
        scripthashes: HashSet<ScriptHash>,
    ) -> HashMap<ScriptHash, Result<Shared<ScriptHashStatus>>> {
        let epoch = self.refresh_epoch.load(Ordering::SeqCst);
        let mut results = HashMap::with_capacity(scripthashes.len());
        let mut missing = Vec::new();
        for scripthash in scripthashes {
            match self.hub.get(&scripthash) {
                Some(status) => {
                    results.insert(scripthash, Ok(status));
                }
                None => missing.push(scripthash),
            }
        }
        if missing.is_empty() {
            return results;
        }
        // Computed without holding the hub lock: if another client inserts the same
        // scripthash meanwhile, `Hub::insert` returns its status instead.
        let computed: Vec<(ScriptHash, Result<ScriptHashStatus>)> =
            self.tracker.with_state(|index, mempool| {
                missing
                    .into_par_iter()
                    .map(|scripthash| (scripthash, compute_status(scripthash, index, mempool)))
                    .collect()
            });
        let mut inserted = Vec::new();
        for (scripthash, status) in computed {
            let result = status.and_then(|status| Ok(self.hub.insert(scripthash, status)?));
            if let Ok(status) = &result {
                inserted.push((scripthash, Arc::clone(status)));
            }
            results.insert(scripthash, result);
        }
        // A refresh that started after `epoch` was read may have taken its snapshot
        // before the insertions above, while these statuses were computed from an
        // older index/mempool: bring them up to date before replying. (Other clients
        // that read them meanwhile are covered by `Snapshot::fresh` on the next refresh.)
        if self.refresh_epoch.load(Ordering::SeqCst) != epoch {
            self.tracker.with_state(|index, mempool| {
                inserted.par_iter().for_each(|(scripthash, status)| {
                    if let Err(e) = subscriptions::lock(status).sync(index, mempool) {
                        warn!("failed to sync scripthash {}: {:#}", scripthash, e);
                    }
                })
            });
        }
        results
    }

    fn new_status(&self, scripthash: ScriptHash) -> Result<ScriptHashStatus> {
        self.tracker
            .with_state(|index, mempool| compute_status(scripthash, index, mempool))
    }

    fn transaction_broadcast(&self, (tx_hex,): &(String,)) -> Result<Value> {
        let txid = self.daemon.broadcast(&tx_from_hex(tx_hex)?)?;
        Ok(json!(txid))
    }

    fn transaction_broadcast_package(&self, args: &BroadcastArgs) -> Result<Value> {
        let txs: Vec<Transaction> = args
            .txs()
            .iter()
            .map(|s| tx_from_hex(s))
            .collect::<Result<_>>()?;
        let response = self.daemon.submitpackage(&txs)?;
        if args.verbose() {
            return Ok(response);
        }
        let build_result = || -> Option<Value> {
            let success = response.get("package_msg")? == &json!("success");

            let mut errors = vec![];
            for tx in response.get("tx-results")?.as_object()?.values() {
                let tx_obj = tx.as_object()?;
                if let Some(error) = tx_obj.get("error") {
                    let txid = tx_obj.get("txid");
                    errors.push(json!({"error": error, "txid": txid}));
                }
            }
            Some(if errors.is_empty() {
                json!({"success": success})
            } else {
                json!({"success": success, "errors": errors})
            })
        };
        build_result().ok_or(anyhow!("Unexpected `submitpackage` response"))
    }

    fn transaction_get(&self, args: &TxGetArgs) -> Result<Value> {
        let (txid, verbose) = args.into();
        if verbose {
            let blockhash = self
                .tracker
                .lookup_transaction(txid)?
                .map(|(blockhash, _tx)| blockhash);
            return self.daemon.get_transaction(&txid, blockhash, verbose);
        }
        // use internal index to load confirmed transaction
        if let Some(tx_hex) = self
            .tracker
            .lookup_transaction(txid)?
            .map(|(_blockhash, tx)| tx.to_lower_hex_string())
        {
            return Ok(json!(tx_hex));
        }
        // load unconfirmed transaction via RPC
        Ok(json!(self.daemon.get_transaction(&txid, None, verbose)?))
    }

    fn transaction_get_merkle(&self, (txid, height): &(Txid, usize)) -> Result<Value> {
        let blockhash = match self.tracker.index().headers().iter_headers().nth(*height) {
            None => bail!("missing block at {}", height),
            Some(header) => header.hash(),
        };
        let txids = self.daemon.get_block_txids(blockhash)?;
        match txids.iter().position(|current_txid| *current_txid == *txid) {
            None => bail!("missing txid {} in block {}", txid, blockhash),
            Some(position) => {
                let proof = Proof::create(&txids, position);
                Ok(json!({
                    "block_height": height,
                    "pos": proof.position(),
                    "merkle": proof.to_hex(),
                }))
            }
        }
    }

    fn transaction_from_pos(&self, args: &TxFromPosArgs) -> Result<Value> {
        let (height, tx_pos, merkle) = args.into();
        let blockhash = match self.tracker.index().headers().iter_headers().nth(height) {
            None => bail!("missing block at {}", height),
            Some(header) => header.hash(),
        };
        let txids = self.daemon.get_block_txids(blockhash)?;
        if tx_pos >= txids.len() {
            bail!("invalid tx_pos {} in block at height {}", tx_pos, height);
        }
        let txid: Txid = txids[tx_pos];
        if merkle {
            let proof = Proof::create(&txids, tx_pos);
            Ok(json!({"tx_hash": txid, "merkle": proof.to_hex()}))
        } else {
            // The protocol specifies a bare transaction hash when `merkle` is false.
            Ok(json!(txid))
        }
    }

    fn get_fee_histogram(&self) -> Result<Value> {
        Ok(json!(self.tracker.mempool().fees_histogram()))
    }

    fn server_id(&self) -> String {
        format!("electrs/{}", ELECTRS_VERSION)
    }

    fn version(&self, (client_id, client_version): &(String, VersionRequest)) -> Result<Value> {
        match client_version {
            VersionRequest::Single(exact) => check_between(PROTOCOL_VERSION, exact, exact),
            VersionRequest::MinMax(min, max) => check_between(PROTOCOL_VERSION, min, max),
        }
        .with_context(|| format!("unsupported request {:?} by {}", client_version, client_id))?;
        Ok(json!([self.server_id(), PROTOCOL_VERSION]))
    }

    fn features(&self) -> Result<Value> {
        Ok(json!({
            "genesis_hash": self.genesis_hash,
            "hosts": self.hosts,
            "protocol_max": PROTOCOL_VERSION,
            "protocol_min": PROTOCOL_VERSION,
            "pruning": null,
            "server_version": self.server_id(),
            "hash_function": "sha256"
        }))
    }

    pub fn handle_requests(&self, client: &mut Client, lines: &[String]) -> Vec<String> {
        lines
            .iter()
            .map(|line| {
                parse_requests(line)
                    .map(Calls::parse)
                    .map_err(error_msg_no_id)
            })
            .map(|calls| self.handle_calls(client, calls).to_string())
            .collect()
    }

    fn handle_calls(&self, client: &mut Client, calls: Result<Calls, Value>) -> Value {
        let calls: Calls = match calls {
            Ok(calls) => calls,
            Err(response) => return response, // JSON parsing failed - the response does not contain request id
        };

        match calls {
            Calls::Batch(batch) => {
                if let Some(result) = self.try_multi_call(client, &batch) {
                    return json!(result);
                }
                json!(batch
                    .into_iter()
                    .map(|result| self.single_call(client, result))
                    .collect::<Vec<Value>>())
            }
            Calls::Single(result) => self.single_call(client, result),
        }
    }

    fn try_multi_call(
        &self,
        client: &mut Client,
        calls: &[Result<Call, Value>],
    ) -> Option<Vec<Value>> {
        if !self.tracker.is_synced() {
            return None; // refused call by call (see `single_call`)
        }
        // exit if any call failed to parse
        let valid_calls = calls
            .iter()
            .map(|result| result.as_ref().ok())
            .collect::<Option<Vec<&Call>>>()?;

        // only "blockchain.scripthashes.subscribe" are supported
        let scripthashes: Vec<ScriptHash> = valid_calls
            .iter()
            .map(|call| match &call.params {
                Params::ScriptHashSubscribe((scripthash,)) => Some(*scripthash),
                _ => None, // exit if any of the calls is not supported
            })
            .collect::<Option<Vec<ScriptHash>>>()?;

        Some(
            self.rpc_duration
                .observe_duration("blockchain.scripthash.subscribe:multi", || {
                    self.scripthashes_subscribe(client, &scripthashes)
                        .into_iter()
                        .zip(valid_calls)
                        .map(|(result, call)| call.response(result))
                        .collect::<Vec<Value>>()
                }),
        )
    }

    fn single_call(&self, client: &mut Client, call: Result<Call, Value>) -> Value {
        let call = match call {
            Ok(call) => call,
            Err(response) => return response, // params parsing may fail - the response contains request id
        };
        self.rpc_duration.observe_duration(&call.method, || {
            if !self.tracker.is_synced() {
                // Allow only a few RPC (for sync status notification) not requiring index DB being compacted.
                // Header queries fail with `UnavailableIndex` while the index is being written.
                match &call.params {
                    Params::BlockHeader(_)
                    | Params::BlockHeaders(_)
                    | Params::HeadersSubscribe
                    | Params::Version(_)
                    | Params::Ping
                    | Params::Banner
                    | Params::Donation
                    | Params::Features
                    | Params::PeersSubscribe => (),
                    _ => return error_msg(&call.id, RpcError::UnavailableIndex),
                };
            }
            let result = match &call.params {
                Params::Banner => Ok(json!(self.banner)),
                Params::BlockHeader(args) => self.block_header(*args),
                Params::BlockHeaders(args) => self.block_headers(*args),
                Params::Donation => Ok(Value::Null),
                Params::EstimateFee(args) => self.estimate_fee(*args),
                Params::Features => self.features(),
                Params::HeadersSubscribe => self.headers_subscribe(client),
                Params::MempoolFeeHistogram => self.get_fee_histogram(),
                Params::PeersSubscribe => Ok(json!([])),
                Params::Ping => Ok(Value::Null),
                Params::RelayFee => self.relayfee(),
                Params::ScriptHashGetBalance(args) => self.scripthash_get_balance(client, args),
                Params::ScriptHashGetHistory(args) => self.scripthash_get_history(client, args),
                Params::ScriptHashListUnspent(args) => self.scripthash_list_unspent(client, args),
                Params::ScriptHashSubscribe(args) => self.scripthash_subscribe(client, args),
                Params::ScriptHashUnsubscribe(args) => self.scripthash_unsubscribe(client, args),
                Params::TransactionBroadcast(args) => self.transaction_broadcast(args),
                Params::TransactionBroadcastPackage(args) => {
                    self.transaction_broadcast_package(args)
                }
                Params::TransactionGet(args) => self.transaction_get(args),
                Params::TransactionGetMerkle(args) => self.transaction_get_merkle(args),
                Params::TransactionFromPosition(args) => self.transaction_from_pos(args),
                Params::Version(args) => self.version(args),
            };
            call.response(result)
        })
    }
}

#[derive(Deserialize)]
enum Params {
    Banner,
    BlockHeader((usize,)),
    BlockHeaders((usize, usize)),
    TransactionBroadcast((String,)),
    TransactionBroadcastPackage(BroadcastArgs),
    Donation,
    EstimateFee((u16,)),
    Features,
    HeadersSubscribe,
    MempoolFeeHistogram,
    PeersSubscribe,
    Ping,
    RelayFee,
    ScriptHashGetBalance((ScriptHash,)),
    ScriptHashGetHistory((ScriptHash,)),
    ScriptHashListUnspent((ScriptHash,)),
    ScriptHashSubscribe((ScriptHash,)),
    ScriptHashUnsubscribe((ScriptHash,)),
    TransactionGet(TxGetArgs),
    TransactionGetMerkle((Txid, usize)),
    TransactionFromPosition(TxFromPosArgs),
    Version((String, VersionRequest)),
}

impl Params {
    fn parse(method: &str, params: Value) -> std::result::Result<Params, StandardError> {
        Ok(match method {
            "blockchain.block.header" => Params::BlockHeader(convert(params)?),
            "blockchain.block.headers" => Params::BlockHeaders(convert(params)?),
            "blockchain.estimatefee" => Params::EstimateFee(convert(params)?),
            "blockchain.headers.subscribe" => Params::HeadersSubscribe,
            "blockchain.relayfee" => Params::RelayFee,
            "blockchain.scripthash.get_balance" => Params::ScriptHashGetBalance(convert(params)?),
            "blockchain.scripthash.get_history" => Params::ScriptHashGetHistory(convert(params)?),
            "blockchain.scripthash.listunspent" => Params::ScriptHashListUnspent(convert(params)?),
            "blockchain.scripthash.subscribe" => Params::ScriptHashSubscribe(convert(params)?),
            "blockchain.scripthash.unsubscribe" => Params::ScriptHashUnsubscribe(convert(params)?),
            "blockchain.transaction.broadcast" => Params::TransactionBroadcast(convert(params)?),
            "blockchain.transaction.broadcast_package" => {
                Params::TransactionBroadcastPackage(convert(params)?)
            }
            "blockchain.transaction.get" => Params::TransactionGet(convert(params)?),
            "blockchain.transaction.get_merkle" => Params::TransactionGetMerkle(convert(params)?),
            "blockchain.transaction.id_from_pos" => {
                Params::TransactionFromPosition(convert(params)?)
            }
            "mempool.get_fee_histogram" => Params::MempoolFeeHistogram,
            "server.banner" => Params::Banner,
            "server.donation_address" => Params::Donation,
            "server.features" => Params::Features,
            "server.peers.subscribe" => Params::PeersSubscribe,
            "server.ping" => Params::Ping,
            "server.version" => Params::Version(convert(params)?),
            _ => {
                warn!("unknown method {}", method);
                return Err(StandardError::MethodNotFound);
            }
        })
    }
}

struct Call {
    id: Value,
    method: String,
    params: Params,
}

impl Call {
    fn parse(request: Request) -> Result<Call, Value> {
        match Params::parse(&request.method, request.params) {
            Ok(params) => Ok(Call {
                id: request.id,
                method: request.method,
                params,
            }),
            Err(e) => Err(error_msg(&request.id, RpcError::Standard(e))),
        }
    }

    fn response(&self, result: Result<Value>) -> Value {
        match result {
            Ok(value) => result_msg(&self.id, value),
            Err(err) => {
                if let Some(limit) = err.downcast_ref::<LimitError>() {
                    debug!("RPC {} refused: {}", self.method, limit);
                    return error_msg(&self.id, RpcError::Limit(*limit));
                }
                if err.downcast_ref::<IndexBusy>().is_some() {
                    return error_msg(&self.id, RpcError::UnavailableIndex);
                }
                warn!("RPC {} failed: {:#}", self.method, err);
                match err
                    .downcast_ref::<jsonrpc::Error>()
                    .and_then(extract_bitcoind_error)
                {
                    Some(e) => error_msg(&self.id, RpcError::DaemonError(e.clone())),
                    None => error_msg(&self.id, RpcError::BadRequest(err)),
                }
            }
        }
    }
}

enum Calls {
    Batch(Vec<Result<Call, Value>>),
    Single(Result<Call, Value>),
}

impl Calls {
    fn parse(requests: Requests) -> Calls {
        match requests {
            Requests::Single(request) => Calls::Single(Call::parse(request)),
            Requests::Batch(batch) => {
                Calls::Batch(batch.into_iter().map(Call::parse).collect::<Vec<_>>())
            }
        }
    }
}

fn convert<T>(params: Value) -> std::result::Result<T, StandardError>
where
    T: serde::de::DeserializeOwned,
{
    let params_str = params.to_string();
    serde_json::from_value(params).map_err(|err| {
        warn!("invalid params {}: {}", params_str, err);
        StandardError::InvalidParams
    })
}

fn notification(method: &str, params: &[Value]) -> Value {
    json!({"jsonrpc": "2.0", "method": method, "params": params})
}

fn result_msg(id: &Value, result: Value) -> Value {
    json!({"jsonrpc": "2.0", "id": id, "result": result})
}

fn error_msg(id: &Value, error: RpcError) -> Value {
    json!({"jsonrpc": "2.0", "id": id, "error": error.to_value()})
}

fn error_msg_no_id(err: StandardError) -> Value {
    error_msg(&Value::Null, RpcError::Standard(err))
}

fn parse_requests(line: &str) -> Result<Requests, StandardError> {
    match serde_json::from_str(line) {
        // parse JSON from str
        Ok(value) => match serde_json::from_value(value) {
            // parse RPC from JSON
            Ok(requests) => Ok(requests),
            Err(err) => {
                warn!("invalid RPC request ({:?}): {}", line, err);
                Err(StandardError::InvalidRequest)
            }
        },
        Err(err) => {
            warn!("invalid JSON ({:?}): {}", line, err);
            Err(StandardError::ParseError)
        }
    }
}

fn parse_version(version: &str) -> Result<Version> {
    let result = version
        .split('.')
        .map(|part| usize::from_str(part).with_context(|| format!("invalid version {}", version)))
        .collect::<Result<Vec<usize>>>()?;
    Ok(Version(result))
}

#[derive(PartialOrd, PartialEq, Debug)]
struct Version(Vec<usize>);

impl fmt::Display for Version {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        for (i, v) in self.0.iter().enumerate() {
            if i > 0 {
                write!(f, ".")?;
            }
            write!(f, "{}", v)?;
        }
        Ok(())
    }
}

fn check_between(version_str: &str, min_str: &str, max_str: &str) -> Result<()> {
    let version = parse_version(version_str)?;
    let min = parse_version(min_str)?;
    if version < min {
        bail!("version {} < {}", version, min);
    }
    let max = parse_version(max_str)?;
    if version > max {
        bail!("version {} > {}", version, max);
    }
    Ok(())
}

fn compute_status(
    scripthash: ScriptHash,
    index: &IndexedChain,
    mempool: &Mempool,
) -> Result<ScriptHashStatus> {
    let mut status = ScriptHashStatus::new(scripthash);
    status.sync(index, mempool)?;
    Ok(status)
}

fn tx_from_hex(tx_hex: &str) -> Result<Transaction> {
    let tx_bytes = Vec::from_hex(tx_hex).context("non-hex transaction")?;
    let tx = deserialize(&tx_bytes).context("invalid transaction")?;
    Ok(tx)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_version() {
        assert_eq!(parse_version("1").unwrap(), Version(vec![1]));
        assert_eq!(parse_version("1.2").unwrap(), Version(vec![1, 2]));
        assert_eq!(parse_version("1.2.345").unwrap(), Version(vec![1, 2, 345]));

        assert!(parse_version("1.2").unwrap() < parse_version("1.100").unwrap());
    }

    #[test]
    fn test_between() {
        assert!(check_between("1.4", "1.4", "1.4").is_ok());
        assert!(check_between("1.4", "1.4", "1.5").is_ok());
        assert!(check_between("1.4", "1.3", "1.4").is_ok());
        assert!(check_between("1.4", "1.3", "1.5").is_ok());

        assert!(check_between("1.4", "1.5", "1.5").is_err());
        assert!(check_between("1.4", "1.3", "1.3").is_err());
        assert!(check_between("1.4", "1.4.1", "1.5").is_err());
        assert!(check_between("1.4", "1", "1").is_err());
    }

    #[test]
    fn test_tx_from_pos_args() {
        // `merkle` is optional per the protocol, defaulting to false.
        let args: TxFromPosArgs = serde_json::from_str("[630000,68]").unwrap();
        assert_eq!(<(usize, usize, bool)>::from(&args), (630000, 68, false));

        let args: TxFromPosArgs = serde_json::from_str("[630000,68,false]").unwrap();
        assert_eq!(<(usize, usize, bool)>::from(&args), (630000, 68, false));

        let args: TxFromPosArgs = serde_json::from_str("[630000,68,true]").unwrap();
        assert_eq!(<(usize, usize, bool)>::from(&args), (630000, 68, true));

        // Malformed params are still rejected.
        assert!(serde_json::from_str::<TxFromPosArgs>("[630000]").is_err());
        assert!(serde_json::from_str::<TxFromPosArgs>("[]").is_err());
        assert!(serde_json::from_str::<TxFromPosArgs>("[630000,68,1]").is_err());
        assert!(serde_json::from_str::<TxFromPosArgs>("[630000,68,true,1]").is_err());
    }

    #[test]
    fn test_params_id_from_pos() {
        // Both arities are accepted by the method dispatcher.
        for params in ["[630000,68]", "[630000,68,true]"] {
            let parsed = Params::parse(
                "blockchain.transaction.id_from_pos",
                serde_json::from_str(params).unwrap(),
            );
            assert!(
                matches!(parsed, Ok(Params::TransactionFromPosition(_))),
                "failed to parse {params}"
            );
        }
    }

    #[test]
    fn test_requests() {
        assert!(matches!(
            parse_requests("foo"),
            Err(StandardError::ParseError)
        ));
        assert!(matches!(
            parse_requests(r"{}"),
            Err(StandardError::InvalidRequest)
        ));
        assert!(parse_requests(r#"{"id":1,"method":"name","params":[]}"#).is_ok());
        assert!(parse_requests(r#"{"id":1,"method":"name","params":[],"unrelated":42}"#).is_ok());
        assert!(parse_requests(r#" { "id" : 1 , "method" : "name" , "params" : [ ] } "#).is_ok());
    }
    #[test]
    fn test_features_hosts() {
        let addr = |s: &str| Some(s.parse::<SocketAddr>().unwrap());
        assert_eq!(
            hosts_value(
                "electrum.example.com".into(),
                &[
                    ("tcp_port", addr("0.0.0.0:50001")),
                    ("ssl_port", addr("0.0.0.0:50002")),
                    ("ws_port", None),
                    ("wss_port", addr("[::]:50004")),
                ]
            ),
            json!({"electrum.example.com": {"tcp_port": 50001, "ssl_port": 50002, "wss_port": 50004}})
        );
        assert_eq!(
            hosts_value(
                "127.0.0.1".into(),
                &[("tcp_port", None), ("ssl_port", None)]
            ),
            json!({"127.0.0.1": {}})
        );
    }

    #[test]
    fn test_error_responses() {
        let call = Call {
            id: json!(7),
            method: "blockchain.scripthash.subscribe".into(),
            params: Params::Ping,
        };
        let response = call.response(Err(LimitError::PerClient { limit: 3 }.into()));
        assert_eq!(response["id"], json!(7));
        assert_eq!(response["error"]["code"], json!(-101));
        let response = call.response(Err(LimitError::Global { limit: 3 }.into()));
        assert_eq!(response["error"]["code"], json!(-102));
        let response = call.response(Err(IndexBusy.into()));
        assert_eq!(
            response["error"],
            json!({"code": -32603, "message": "unavailable index"})
        );
        let response = call.response(Err(anyhow!("oops")));
        assert_eq!(response["error"], json!({"code": 1, "message": "oops"}));
    }
}
