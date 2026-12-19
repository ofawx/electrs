//! Many connections each subscribing to many scripthashes.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::Result;
use clap::Args;
use serde_json::{json, Value};

use super::{handshake, summary_ms, take_wrapping};
use crate::client::Client;
use crate::inputs::{random_scripthash, InputArgs};
use crate::stats::Stats;
use crate::Common;

#[derive(Args, Clone, Debug)]
pub struct StormArgs {
    #[command(flatten)]
    pub common: Common,
    #[command(flatten)]
    pub inputs: InputArgs,
    /// Number of connections (M).
    #[arg(short = 'm', long, default_value_t = 100)]
    pub connections: usize,
    /// Subscriptions per connection (K).
    #[arg(short = 'K', long, default_value_t = 1000)]
    pub subs: usize,
    /// Subscriptions per batch.
    #[arg(long, default_value_t = 100)]
    pub batch_size: usize,
    /// Pipeline individual requests instead of JSON-RPC batch arrays.
    #[arg(long)]
    pub no_json_batch: bool,
    /// Keep all connections open this many seconds after subscribing.
    #[arg(long, default_value_t = 0.0)]
    pub hold: f64,
}

pub async fn run(args: StormArgs) -> Result<()> {
    let ep = args.common.endpoint()?;
    let pool = if args.inputs.is_empty() {
        (0..args.connections * args.subs)
            .map(|_| random_scripthash())
            .collect()
    } else {
        args.inputs.load_nonempty()?
    };
    let pool = Arc::new(pool);
    let stats = Stats::new();
    let failed = Arc::new(AtomicU64::new(0));
    let args = Arc::new(args);
    let start = Instant::now();
    let mut tasks = Vec::new();
    for i in 0..args.connections {
        let (ep, pool, stats, failed, args) = (
            ep.clone(),
            pool.clone(),
            stats.clone(),
            failed.clone(),
            args.clone(),
        );
        tasks.push(tokio::spawn(async move {
            let hashes = take_wrapping(&pool, i * args.subs, args.subs);
            let res: Result<(Client, f64)> = async {
                let client =
                    Client::connect(&ep, Some(stats.clone()), args.common.timeout()).await?;
                handshake(&client).await?;
                for chunk in hashes.chunks(args.batch_size.max(1)) {
                    let calls: Vec<(&str, Value)> = chunk
                        .iter()
                        .map(|h| ("blockchain.scripthash.subscribe", json!([h])))
                        .collect();
                    for r in client.batch(&calls, !args.no_json_batch).await {
                        r?;
                    }
                }
                let t = start.elapsed();
                stats.record("conn:subscribed", t, true);
                Ok((client, t.as_secs_f64() * 1000.0))
            }
            .await;
            match res {
                Ok((client, ms)) => Some((client, ms)),
                Err(_) => {
                    stats.fail("conn:subscribed");
                    failed.fetch_add(1, Ordering::Relaxed);
                    None
                }
            }
        }));
    }
    let mut clients = Vec::new();
    let mut done_ms = Vec::new();
    for t in tasks {
        if let Some((c, ms)) = t.await? {
            clients.push(c);
            done_ms.push(ms);
        }
    }
    let total = start.elapsed();
    let subscribed = clients.len() * args.subs;
    if args.hold > 0.0 {
        tokio::time::sleep(Duration::from_secs_f64(args.hold)).await;
    }
    let still_open = clients.iter().filter(|c| !c.is_closed()).count();
    let extra = json!({
        "connections_ok": clients.len(),
        "connections_failed": failed.load(Ordering::Relaxed),
        "subscriptions_ok": subscribed,
        "time_to_fully_subscribed_secs": total.as_secs_f64(),
        "subscriptions_per_sec": subscribed as f64 / total.as_secs_f64().max(1e-9),
        "per_connection_done": summary_ms(done_ms),
        "still_open_after_hold": still_open,
    });
    let params = json!({
        "connections": args.connections, "subs": args.subs, "batch_size": args.batch_size,
        "json_batch": !args.no_json_batch, "hold": args.hold, "pool_size": pool.len(),
    });
    let report = stats.report(
        "subscribe-storm",
        &ep.url,
        args.common.label.clone(),
        params,
        extra,
    );
    args.common.finish(report)
}
