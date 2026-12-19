//! Latency histograms per method and the JSON report format.

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result};
use hdrhistogram::Histogram;
use serde::{Deserialize, Serialize};
use serde_json::Value;

struct Entry {
    hist: Histogram<u64>, // microseconds
    errors: u64,
}

impl Entry {
    fn new() -> Self {
        Self {
            hist: Histogram::new_with_bounds(1, 3_600_000_000, 3).expect("histogram bounds"),
            errors: 0,
        }
    }
}

/// Shared, cloneable latency collector.
#[derive(Clone)]
pub struct Stats {
    inner: Arc<Mutex<BTreeMap<String, Entry>>>,
    start: Instant,
}

impl Default for Stats {
    fn default() -> Self {
        Self::new()
    }
}

impl Stats {
    pub fn new() -> Self {
        Self {
            inner: Arc::new(Mutex::new(BTreeMap::new())),
            start: Instant::now(),
        }
    }

    /// Record a completed call (`ok == false` for an error response).
    pub fn record(&self, method: &str, latency: Duration, ok: bool) {
        let us = (latency.as_micros() as u64).clamp(1, 3_600_000_000);
        let mut map = self.inner.lock().unwrap();
        let e = map.entry(method.to_owned()).or_insert_with(Entry::new);
        e.hist.saturating_record(us);
        if !ok {
            e.errors += 1;
        }
    }

    /// Record a call that never completed (timeout, connection closed).
    pub fn fail(&self, method: &str) {
        let mut map = self.inner.lock().unwrap();
        map.entry(method.to_owned())
            .or_insert_with(Entry::new)
            .errors += 1;
    }

    pub fn elapsed(&self) -> Duration {
        self.start.elapsed()
    }

    pub fn methods(&self, wall: Duration) -> BTreeMap<String, MethodReport> {
        let secs = wall.as_secs_f64().max(1e-9);
        let map = self.inner.lock().unwrap();
        map.iter()
            .map(|(name, e)| {
                let h = &e.hist;
                let ms = |us: u64| us as f64 / 1000.0;
                let count = h.len();
                let empty = count == 0;
                let q = |p: f64| {
                    if empty {
                        0.0
                    } else {
                        ms(h.value_at_quantile(p))
                    }
                };
                (
                    name.clone(),
                    MethodReport {
                        count,
                        errors: e.errors,
                        mean_ms: if empty { 0.0 } else { h.mean() / 1000.0 },
                        p50_ms: q(0.50),
                        p90_ms: q(0.90),
                        p99_ms: q(0.99),
                        max_ms: if empty { 0.0 } else { ms(h.max()) },
                        rps: count as f64 / secs,
                    },
                )
            })
            .collect()
    }

    pub fn report(
        &self,
        scenario: &str,
        server: &str,
        label: Option<String>,
        params: Value,
        extra: Value,
    ) -> Report {
        let wall = self.elapsed();
        Report {
            scenario: scenario.to_owned(),
            label,
            server: server.to_owned(),
            started_at_unix: SystemTime::now()
                .checked_sub(wall)
                .unwrap_or(UNIX_EPOCH)
                .duration_since(UNIX_EPOCH)
                .map(|d| d.as_secs())
                .unwrap_or(0),
            wall_secs: wall.as_secs_f64(),
            params,
            methods: self.methods(wall),
            extra,
        }
    }
}

#[derive(Serialize, Deserialize, Clone, Debug)]
pub struct MethodReport {
    /// Completed calls (including error responses).
    pub count: u64,
    /// Error responses plus calls that timed out or lost their connection.
    pub errors: u64,
    pub mean_ms: f64,
    pub p50_ms: f64,
    pub p90_ms: f64,
    pub p99_ms: f64,
    pub max_ms: f64,
    /// Completed calls per second of scenario wall time.
    pub rps: f64,
}

#[derive(Serialize, Deserialize, Clone, Debug)]
pub struct Report {
    pub scenario: String,
    pub label: Option<String>,
    pub server: String,
    pub started_at_unix: u64,
    pub wall_secs: f64,
    pub params: Value,
    pub methods: BTreeMap<String, MethodReport>,
    pub extra: Value,
}

impl Report {
    pub fn print(&self) {
        println!();
        println!(
            "scenario: {}  server: {}{}  wall: {:.2}s",
            self.scenario,
            self.server,
            self.label
                .as_ref()
                .map(|l| format!("  label: {l}"))
                .unwrap_or_default(),
            self.wall_secs
        );
        print_table(&self.methods);
        if let Value::Object(m) = &self.extra {
            if !m.is_empty() {
                println!();
                for (k, v) in m {
                    println!("  {k:<32} {}", compact(v));
                }
            }
        }
    }

    pub fn write_json(&self, path: &Path) -> Result<()> {
        let s = serde_json::to_string_pretty(self)?;
        std::fs::write(path, s + "\n").with_context(|| format!("writing {path:?}"))?;
        println!("\nwrote {}", path.display());
        Ok(())
    }

    pub fn load(path: &Path) -> Result<Self> {
        let data = std::fs::read(path).with_context(|| format!("reading {path:?}"))?;
        serde_json::from_slice(&data).with_context(|| format!("parsing {path:?}"))
    }
}

fn compact(v: &Value) -> String {
    match v {
        Value::Number(n) => match n.as_f64() {
            Some(f) if n.is_f64() => format!("{f:.3}"),
            _ => n.to_string(),
        },
        other => other.to_string(),
    }
}

pub fn print_table(methods: &BTreeMap<String, MethodReport>) {
    println!(
        "{:<38} {:>9} {:>7} {:>9} {:>9} {:>9} {:>9} {:>10}",
        "method", "count", "errors", "p50 ms", "p90 ms", "p99 ms", "max ms", "req/s"
    );
    for (name, m) in methods {
        println!(
            "{:<38} {:>9} {:>7} {:>9.2} {:>9.2} {:>9.2} {:>9.2} {:>10.1}",
            name, m.count, m.errors, m.p50_ms, m.p90_ms, m.p99_ms, m.max_ms, m.rps
        );
    }
}
