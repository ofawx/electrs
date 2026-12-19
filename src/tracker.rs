use crate::bitcoin::{BlockHash, Txid};
use crate::bitcoin_slices::{bsl, EmptyVisitor, Visit};
use anyhow::{Context, Result};
use bindex::IndexedChain;

use std::sync::{
    atomic::{AtomicBool, Ordering},
    RwLock, RwLockReadGuard, TryLockError,
};

use crate::{
    config::Config, daemon::Daemon, mempool::Mempool, metrics::Metrics, signals::ExitFlag,
};

/// Outcome of one [`Tracker::sync`] pass.
pub struct SyncResult {
    /// No more blocks left to index (the index is at bitcoind's tip).
    pub done: bool,
    /// The chain tip or the mempool may have changed, so subscriptions should be re-checked.
    pub changed: bool,
}

/// Index and mempool, shared by the sync thread (the only writer) and every
/// request worker (readers).
///
/// Lock order is always `index` before `mempool` (and both before any scripthash
/// status entry and the subscription hub, see `crate::subscriptions`). The writer takes one lock at a
/// time and holds it only while applying changes: slow work (fetching blocks or
/// mempool transactions from bitcoind) is done before taking the write lock
/// wherever the underlying API allows it.
pub struct Tracker {
    index: RwLock<IndexedChain>,
    mempool: RwLock<Mempool>,
    ignore_mempool: bool,
    synced: AtomicBool,
}

impl Tracker {
    pub fn new(config: &Config, metrics: Metrics) -> Result<Self> {
        let url = format!("http://{}", config.daemon_rpc_addr);
        let index = IndexedChain::open(&config.db_dir, config.network, Some(url))
            .context("failed to open index")?;
        Ok(Self {
            index: RwLock::new(index),
            mempool: RwLock::new(Mempool::new(&metrics)),
            ignore_mempool: config.ignore_mempool,
            synced: AtomicBool::new(false),
        })
    }

    pub(crate) fn index(&self) -> RwLockReadGuard<'_, IndexedChain> {
        self.index.read().expect("index lock poisoned")
    }

    /// The index, unless the sync thread is currently writing to it.
    pub(crate) fn try_index(&self) -> Option<RwLockReadGuard<'_, IndexedChain>> {
        match self.index.try_read() {
            Ok(guard) => Some(guard),
            Err(TryLockError::WouldBlock) => None,
            Err(TryLockError::Poisoned(_)) => panic!("index lock poisoned"),
        }
    }

    /// Run `f` on a consistent view of the index and the mempool.
    pub(crate) fn with_state<T>(&self, f: impl FnOnce(&IndexedChain, &Mempool) -> T) -> T {
        let index = self.index();
        let mempool = self.mempool();
        f(&index, &mempool)
    }

    pub(crate) fn mempool(&self) -> RwLockReadGuard<'_, Mempool> {
        self.mempool.read().expect("mempool lock poisoned")
    }

    /// Whether the initial index sync has completed.
    pub(crate) fn is_synced(&self) -> bool {
        self.synced.load(Ordering::Acquire)
    }

    pub(crate) fn sync(&self, daemon: &Daemon, exit_flag: &ExitFlag) -> Result<SyncResult> {
        exit_flag.poll()?;
        // During initial sync this indexes up to 1000 blocks under the write lock;
        // queries are refused until `synced` is set, so nobody is kept waiting.
        let indexed_blocks = {
            let mut index = self.index.write().expect("index lock poisoned");
            index.sync(1000)?.indexed_blocks
        };
        let done = indexed_blocks == 0;
        let mut changed = indexed_blocks > 0;
        if done {
            if !self.ignore_mempool {
                // Poll bitcoind while only holding a read lock, then apply quickly.
                let update = self.mempool().poll_update(daemon, exit_flag);
                if let Some(update) = update {
                    if !update.is_empty() {
                        changed = true;
                        let mut mempool = self.mempool.write().expect("mempool lock poisoned");
                        mempool.apply_sync_update(update);
                    }
                }
            }
            if !self.synced.swap(true, Ordering::AcqRel) {
                info!("initial sync done, serving all requests");
                changed = true;
            }
        }
        Ok(SyncResult { done, changed })
    }

    pub(crate) fn lookup_transaction(&self, txid: Txid) -> Result<Option<(BlockHash, Box<[u8]>)>> {
        let index = self.index();
        // Note: there are two blocks with coinbase transactions having same txid (see BIP-30)
        for loc in index.locations_by_txid(&txid)? {
            let tx_bytes = index.get_tx_bytes(&loc)?;
            if txid == compute_txid(&tx_bytes)? {
                return Ok(Some((loc.block_hash(), tx_bytes.into_boxed_slice())));
            }
        }
        Ok(None)
    }
}

fn compute_txid(tx_bytes: &[u8]) -> Result<Txid> {
    let mut visit = EmptyVisitor {};
    let res = bsl::Transaction::visit(tx_bytes, &mut visit)
        .map_err(|err| anyhow!("invalid transaction: {:?}", err))?;
    ensure!(res.remaining().is_empty(), "non-empty remaining bytes");
    Ok(Txid::from_raw_hash(res.parsed().txid()))
}
