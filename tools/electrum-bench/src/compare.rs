//! Side-by-side comparison of two JSON results.

use std::path::PathBuf;

use anyhow::Result;
use clap::Args;
use serde_json::Value;

use crate::stats::{MethodReport, Report};

#[derive(Args, Clone, Debug)]
pub struct CompareArgs {
    /// Baseline result (A).
    pub a: PathBuf,
    /// Candidate result (B); deltas are (B - A) / A.
    pub b: PathBuf,
}

fn delta(a: f64, b: f64) -> String {
    if a == 0.0 {
        if b == 0.0 {
            "0%".into()
        } else {
            "new".into()
        }
    } else {
        format!("{:+.1}%", (b - a) / a * 100.0)
    }
}

fn name(r: &Report) -> String {
    r.label.clone().unwrap_or_else(|| r.server.clone())
}

pub fn run(args: CompareArgs) -> Result<()> {
    let a = Report::load(&args.a)?;
    let b = Report::load(&args.b)?;
    if a.scenario != b.scenario {
        println!(
            "warning: comparing different scenarios ({} vs {})",
            a.scenario, b.scenario
        );
    }
    println!(
        "A: {} ({}, {:.2}s)",
        name(&a),
        args.a.display(),
        a.wall_secs
    );
    println!(
        "B: {} ({}, {:.2}s)",
        name(&b),
        args.b.display(),
        b.wall_secs
    );
    println!(
        "wall time: {:.2}s -> {:.2}s ({})",
        a.wall_secs,
        b.wall_secs,
        delta(a.wall_secs, b.wall_secs)
    );
    println!();
    println!(
        "{:<38} {:<6} {:>12} {:>12} {:>9}",
        "method", "metric", "A", "B", "delta"
    );
    let empty = MethodReport {
        count: 0,
        errors: 0,
        mean_ms: 0.0,
        p50_ms: 0.0,
        p90_ms: 0.0,
        p99_ms: 0.0,
        max_ms: 0.0,
        rps: 0.0,
    };
    let mut names: Vec<&String> = a.methods.keys().chain(b.methods.keys()).collect();
    names.sort();
    names.dedup();
    for n in names {
        let ma = a.methods.get(n).unwrap_or(&empty);
        let mb = b.methods.get(n).unwrap_or(&empty);
        let rows: [(&str, f64, f64); 7] = [
            ("count", ma.count as f64, mb.count as f64),
            ("errors", ma.errors as f64, mb.errors as f64),
            ("p50", ma.p50_ms, mb.p50_ms),
            ("p90", ma.p90_ms, mb.p90_ms),
            ("p99", ma.p99_ms, mb.p99_ms),
            ("max", ma.max_ms, mb.max_ms),
            ("req/s", ma.rps, mb.rps),
        ];
        for (i, (metric, x, y)) in rows.iter().enumerate() {
            println!(
                "{:<38} {:<6} {:>12.2} {:>12.2} {:>9}",
                if i == 0 { n.as_str() } else { "" },
                metric,
                x,
                y,
                delta(*x, *y)
            );
        }
    }
    // Scenario-specific numeric extras.
    if let (Value::Object(ea), Value::Object(eb)) = (&a.extra, &b.extra) {
        let mut printed = false;
        for (k, va) in ea {
            let Some(vb) = eb.get(k) else { continue };
            let pairs: Vec<(String, f64, f64)> = match (va, vb) {
                (Value::Number(x), Value::Number(y)) => {
                    vec![(
                        k.clone(),
                        x.as_f64().unwrap_or(0.0),
                        y.as_f64().unwrap_or(0.0),
                    )]
                }
                (Value::Object(oa), Value::Object(ob)) => oa
                    .iter()
                    .filter_map(|(sk, x)| {
                        Some((format!("{k}.{sk}"), x.as_f64()?, ob.get(sk)?.as_f64()?))
                    })
                    .collect(),
                _ => vec![],
            };
            for (label, x, y) in pairs {
                if !printed {
                    println!("\n{:<45} {:>12} {:>12} {:>9}", "extra", "A", "B", "delta");
                    printed = true;
                }
                println!("{:<45} {:>12.2} {:>12.2} {:>9}", label, x, y, delta(x, y));
            }
        }
    }
    Ok(())
}
