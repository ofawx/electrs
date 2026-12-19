pub mod big_address;
pub mod check;
pub mod connections;
pub mod slow_reader;
pub mod storm;
pub mod wallet;

use serde_json::{json, Value};

use crate::client::{CallResult, Client};

pub const CLIENT_NAME: &str = concat!("electrum-bench/", env!("CARGO_PKG_VERSION"));
pub const PROTOCOL: &str = "1.4";

/// `server.version` handshake; most servers require it to be the first call.
pub async fn handshake(c: &Client) -> CallResult {
    c.call("server.version", json!([CLIENT_NAME, PROTOCOL]))
        .await
}

/// `k` items of `pool` starting at `start`, wrapping around.
pub fn take_wrapping(pool: &[String], start: usize, k: usize) -> Vec<String> {
    if pool.is_empty() {
        return vec![];
    }
    (0..k)
        .map(|j| pool[(start + j) % pool.len()].clone())
        .collect()
}

pub fn percentile(sorted: &[f64], p: f64) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    let idx = ((sorted.len() as f64 - 1.0) * p).round() as usize;
    sorted[idx.min(sorted.len() - 1)]
}

/// p50/p90/p99/max of a sample, as a JSON object (milliseconds).
pub fn summary_ms(mut v: Vec<f64>) -> Value {
    v.sort_by(|a, b| a.partial_cmp(b).unwrap());
    json!({
        "n": v.len(),
        "p50_ms": percentile(&v, 0.5),
        "p90_ms": percentile(&v, 0.9),
        "p99_ms": percentile(&v, 0.99),
        "max_ms": v.last().copied().unwrap_or(0.0),
    })
}
