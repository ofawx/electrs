//! Simulated wallets doing a full initial sync.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::Result;
use clap::Args;
use serde_json::{json, Value};

use super::{handshake, take_wrapping};
use crate::client::Client;
use crate::inputs::{random_scripthash, InputArgs};
use crate::stats::Stats;
use crate::Common;

#[derive(Args, Clone, Debug)]
pub struct WalletArgs {
    #[command(flatten)]
    pub common: Common,
    #[command(flatten)]
    pub inputs: InputArgs,
    /// Number of concurrent wallets.
    #[arg(short = 'n', long, default_value_t = 100)]
    pub wallets: usize,
    /// Scripthashes per wallet (taken from the input pool, wrapping; random if no input given).
    #[arg(short = 'K', long, default_value_t = 20)]
    pub per_wallet: usize,
    /// Spread wallet start times over this many seconds.
    #[arg(long, default_value_t = 0.0)]
    pub ramp_up: f64,
    /// Max history transactions per wallet to fetch with transaction.get.
    #[arg(long, default_value_t = 50)]
    pub max_txs: usize,
    /// Max confirmed history transactions per wallet to fetch get_merkle for.
    #[arg(long, default_value_t = 50)]
    pub max_merkle: usize,
    /// Calls per batch.
    #[arg(long, default_value_t = 50)]
    pub batch_size: usize,
    /// Pipeline individual requests instead of JSON-RPC batch arrays.
    #[arg(long)]
    pub no_json_batch: bool,
    /// Sync rounds per wallet (each round reconnects).
    #[arg(long, default_value_t = 1)]
    pub rounds: usize,
    /// Keep each connection open this many seconds after syncing (idle, receiving notifications).
    #[arg(long, default_value_t = 0.0)]
    pub hold: f64,
}

#[derive(Default)]
struct Counters {
    ok: AtomicU64,
    failed: AtomicU64,
    connect_errors: AtomicU64,
    funded: AtomicU64,
    txs: AtomicU64,
    notifications: AtomicU64,
}

pub async fn run(args: WalletArgs) -> Result<()> {
    let ep = args.common.endpoint()?;
    let pool = if args.inputs.is_empty() {
        (0..args.wallets * args.per_wallet)
            .map(|_| random_scripthash())
            .collect()
    } else {
        args.inputs.load_nonempty()?
    };
    let pool = Arc::new(pool);
    let stats = Stats::new();
    let counters = Arc::new(Counters::default());
    let args = Arc::new(args);

    let mut tasks = Vec::with_capacity(args.wallets);
    for i in 0..args.wallets {
        let (ep, pool, stats, counters, args) = (
            ep.clone(),
            pool.clone(),
            stats.clone(),
            counters.clone(),
            args.clone(),
        );
        tasks.push(tokio::spawn(async move {
            if args.ramp_up > 0.0 && args.wallets > 1 {
                let delay = args.ramp_up * i as f64 / (args.wallets - 1) as f64;
                tokio::time::sleep(Duration::from_secs_f64(delay)).await;
            }
            let hashes = take_wrapping(&pool, i * args.per_wallet, args.per_wallet);
            for _ in 0..args.rounds {
                let Ok(client) =
                    Client::connect(&ep, Some(stats.clone()), args.common.timeout()).await
                else {
                    counters.connect_errors.fetch_add(1, Ordering::Relaxed);
                    counters.failed.fetch_add(1, Ordering::Relaxed);
                    continue;
                };
                let start = Instant::now();
                match sync(&client, &hashes, &args, &counters).await {
                    Ok(()) => {
                        stats.record("wallet:sync", start.elapsed(), true);
                        counters.ok.fetch_add(1, Ordering::Relaxed);
                    }
                    Err(_) => {
                        stats.fail("wallet:sync");
                        counters.failed.fetch_add(1, Ordering::Relaxed);
                    }
                }
                if args.hold > 0.0 {
                    let until = Instant::now() + Duration::from_secs_f64(args.hold);
                    while let Some(left) = until.checked_duration_since(Instant::now()) {
                        if client.next_notification(left).await.is_some() {
                            counters.notifications.fetch_add(1, Ordering::Relaxed);
                        } else {
                            break;
                        }
                    }
                }
            }
        }));
    }
    for t in tasks {
        t.await?;
    }

    let c = &counters;
    let extra = json!({
        "wallet_syncs_ok": c.ok.load(Ordering::Relaxed),
        "wallet_syncs_failed": c.failed.load(Ordering::Relaxed),
        "connect_errors": c.connect_errors.load(Ordering::Relaxed),
        "funded_scripthashes": c.funded.load(Ordering::Relaxed),
        "txs_fetched": c.txs.load(Ordering::Relaxed),
        "notifications": c.notifications.load(Ordering::Relaxed),
    });
    let params = json!({
        "wallets": args.wallets, "per_wallet": args.per_wallet, "ramp_up": args.ramp_up,
        "max_txs": args.max_txs, "max_merkle": args.max_merkle, "batch_size": args.batch_size,
        "json_batch": !args.no_json_batch, "rounds": args.rounds, "hold": args.hold,
        "pool_size": pool.len(),
    });
    let report = stats.report("wallet", &ep.url, args.common.label.clone(), params, extra);
    args.common.finish(report)
}

async fn batched(
    client: &Client,
    method: &str,
    params: Vec<Value>,
    args: &WalletArgs,
) -> Result<Vec<Value>> {
    let mut out = Vec::with_capacity(params.len());
    for chunk in params.chunks(args.batch_size.max(1)) {
        let calls: Vec<(&str, Value)> = chunk.iter().map(|p| (method, p.clone())).collect();
        for r in client.batch(&calls, !args.no_json_batch).await {
            out.push(r?);
        }
    }
    Ok(out)
}

async fn sync(
    client: &Client,
    hashes: &[String],
    args: &WalletArgs,
    counters: &Counters,
) -> Result<()> {
    handshake(client).await?;
    client
        .call("blockchain.headers.subscribe", json!([]))
        .await?;

    let statuses = batched(
        client,
        "blockchain.scripthash.subscribe",
        hashes.iter().map(|h| json!([h])).collect(),
        args,
    )
    .await?;
    let funded: Vec<&String> = hashes
        .iter()
        .zip(&statuses)
        .filter(|(_, s)| !s.is_null())
        .map(|(h, _)| h)
        .collect();
    counters
        .funded
        .fetch_add(funded.len() as u64, Ordering::Relaxed);

    let histories = batched(
        client,
        "blockchain.scripthash.get_history",
        funded.iter().map(|h| json!([h])).collect(),
        args,
    )
    .await?;
    let mut txs: Vec<(String, i64)> = Vec::new();
    for entry in histories.iter().filter_map(Value::as_array).flatten() {
        if let (Some(txid), Some(height)) = (entry["tx_hash"].as_str(), entry["height"].as_i64()) {
            if !txs.iter().any(|(t, _)| t == txid) {
                txs.push((txid.to_owned(), height));
            }
        }
    }

    let tx_params = txs
        .iter()
        .take(args.max_txs)
        .map(|(t, _)| json!([t]))
        .collect();
    let fetched = batched(client, "blockchain.transaction.get", tx_params, args).await?;
    counters
        .txs
        .fetch_add(fetched.len() as u64, Ordering::Relaxed);

    let merkle_params = txs
        .iter()
        .filter(|(_, h)| *h > 0)
        .take(args.max_merkle)
        .map(|(t, h)| json!([t, h]))
        .collect();
    batched(
        client,
        "blockchain.transaction.get_merkle",
        merkle_params,
        args,
    )
    .await?;
    Ok(())
}
