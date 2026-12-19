//! Repeated history/balance/utxo queries on (typically large) scripthashes.

use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{bail, Result};
use clap::Args;
use serde_json::json;

use super::handshake;
use crate::client::Client;
use crate::inputs::InputArgs;
use crate::stats::Stats;
use crate::Common;

#[derive(Args, Clone, Debug)]
pub struct BigAddressArgs {
    #[command(flatten)]
    pub common: Common,
    #[command(flatten)]
    pub inputs: InputArgs,
    /// Concurrent workers, each with its own connection.
    #[arg(short = 'c', long, default_value_t = 10)]
    pub concurrency: usize,
    /// Total requests (ignored if --duration is set).
    #[arg(short = 'r', long, default_value_t = 1000)]
    pub requests: usize,
    /// Run for this many seconds instead of a fixed request count.
    #[arg(long)]
    pub duration: Option<f64>,
    /// Comma-separated methods: get_history, get_balance, listunspent, get_mempool.
    #[arg(
        long,
        default_value = "get_history,get_balance,listunspent",
        value_delimiter = ','
    )]
    pub methods: Vec<String>,
}

pub async fn run(args: BigAddressArgs) -> Result<()> {
    let ep = args.common.endpoint()?;
    let pool = Arc::new(args.inputs.load_nonempty()?);
    let methods: Vec<String> = args
        .methods
        .iter()
        .map(|m| {
            let m = m.trim();
            if m.starts_with("blockchain.") {
                m.to_owned()
            } else {
                format!("blockchain.scripthash.{m}")
            }
        })
        .collect();
    if methods.is_empty() {
        bail!("no methods");
    }
    let methods = Arc::new(methods);
    let stats = Stats::new();
    let next = Arc::new(AtomicUsize::new(0));
    let conn_errors = Arc::new(AtomicU64::new(0));
    let deadline = args
        .duration
        .map(|d| Instant::now() + Duration::from_secs_f64(d));
    let args = Arc::new(args);

    let mut tasks = Vec::new();
    for _ in 0..args.concurrency.max(1) {
        let (ep, pool, methods, stats, next, conn_errors, args) = (
            ep.clone(),
            pool.clone(),
            methods.clone(),
            stats.clone(),
            next.clone(),
            conn_errors.clone(),
            args.clone(),
        );
        tasks.push(tokio::spawn(async move {
            let mut client: Option<Client> = None;
            loop {
                let i = next.fetch_add(1, Ordering::Relaxed);
                match deadline {
                    Some(d) if Instant::now() >= d => break,
                    None if i >= args.requests => break,
                    _ => {}
                }
                if client.as_ref().is_none_or(Client::is_closed) {
                    match Client::connect(&ep, Some(stats.clone()), args.common.timeout()).await {
                        Ok(c) if handshake(&c).await.is_ok() => client = Some(c),
                        _ => {
                            conn_errors.fetch_add(1, Ordering::Relaxed);
                            tokio::time::sleep(Duration::from_millis(100)).await;
                            continue;
                        }
                    }
                }
                let c = client.as_ref().unwrap();
                let method = &methods[i % methods.len()];
                let sh = &pool[(i / methods.len()) % pool.len()];
                // Latency and errors are recorded by the client.
                let _ = c.call(method, json!([sh])).await;
            }
        }));
    }
    for t in tasks {
        t.await?;
    }
    let extra = json!({
        "connect_errors": conn_errors.load(Ordering::Relaxed),
        "scripthashes": pool.len(),
    });
    let params = json!({
        "concurrency": args.concurrency, "requests": args.requests, "duration": args.duration,
        "methods": *methods,
    });
    let report = stats.report(
        "big-address",
        &ep.url,
        args.common.label.clone(),
        params,
        extra,
    );
    args.common.finish(report)
}
