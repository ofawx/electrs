//! Open as many idle connections as possible, up to a target.

use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::Result;
use clap::Args;
use serde_json::json;
use tokio::sync::Semaphore;

use super::handshake;
use crate::client::{CallError, Client};
use crate::stats::Stats;
use crate::Common;

#[derive(Args, Clone, Debug)]
pub struct ConnectionsArgs {
    #[command(flatten)]
    pub common: Common,
    /// Number of connections to attempt.
    #[arg(short = 't', long, default_value_t = 1000)]
    pub target: usize,
    /// Connection attempts in flight at once.
    #[arg(short = 'p', long, default_value_t = 100)]
    pub parallel: usize,
    /// Seconds to hold the connections open before checking they are still alive.
    #[arg(long, default_value_t = 5.0)]
    pub hold: f64,
}

enum Outcome {
    Accepted(Client),
    ConnectFailed,
    Rejected, // connected, but closed or errored on server.version
    Timeout,
}

pub async fn run(args: ConnectionsArgs) -> Result<()> {
    let ep = args.common.endpoint()?;
    let stats = Stats::new();
    let sem = Arc::new(Semaphore::new(args.parallel.max(1)));
    let start = Instant::now();
    let mut tasks = Vec::with_capacity(args.target);
    for _ in 0..args.target {
        let (ep, stats, sem, timeout) = (
            ep.clone(),
            stats.clone(),
            sem.clone(),
            args.common.timeout(),
        );
        tasks.push(tokio::spawn(async move {
            let _permit = sem.acquire_owned().await.unwrap();
            let t = Instant::now();
            let Ok(c) = Client::connect(&ep, None, timeout).await else {
                stats.fail("conn:accepted");
                return Outcome::ConnectFailed;
            };
            match handshake(&c).await {
                Ok(_) => {
                    stats.record("conn:accepted", t.elapsed(), true);
                    Outcome::Accepted(c)
                }
                Err(CallError::Timeout) => {
                    stats.fail("conn:accepted");
                    Outcome::Timeout
                }
                Err(_) => {
                    stats.fail("conn:accepted");
                    Outcome::Rejected
                }
            }
        }));
    }
    let (mut clients, mut connect_failed, mut rejected, mut timeouts) = (Vec::new(), 0, 0, 0);
    for t in tasks {
        match t.await? {
            Outcome::Accepted(c) => clients.push(c),
            Outcome::ConnectFailed => connect_failed += 1,
            Outcome::Rejected => rejected += 1,
            Outcome::Timeout => timeouts += 1,
        }
    }
    let open_time = start.elapsed().as_secs_f64();
    tokio::time::sleep(Duration::from_secs_f64(args.hold)).await;

    // Check which connections survived the hold.
    let pings = clients
        .iter()
        .map(|c| c.call_timeout("server.ping", json!([]), args.common.timeout()));
    let alive = futures_util::future::join_all(pings)
        .await
        .iter()
        .filter(|r| r.is_ok())
        .count();
    let extra = json!({
        "target": args.target,
        "accepted": clients.len(),
        "connect_failed": connect_failed,
        "rejected_after_connect": rejected,
        "handshake_timeouts": timeouts,
        "time_to_open_secs": open_time,
        "alive_after_hold": alive,
    });
    let params = json!({"target": args.target, "parallel": args.parallel, "hold": args.hold});
    let report = stats.report(
        "connections",
        &ep.url,
        args.common.label.clone(),
        params,
        extra,
    );
    args.common.finish(report)
}
