//! electrum-bench: server-agnostic Electrum protocol load generator and checker.

mod client;
mod compare;
mod inputs;
mod scenarios;
mod stats;
mod transport;

use std::path::PathBuf;
use std::time::Duration;

use anyhow::Result;
use clap::{Args, Parser, Subcommand};

use crate::stats::Report;
use crate::transport::Endpoint;

#[derive(Parser)]
#[command(name = "electrum-bench", version, about)]
struct Cli {
    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Subcommand)]
enum Cmd {
    /// Simulated wallets: version, headers.subscribe, subscribe, history, tx + merkle.
    Wallet(scenarios::wallet::WalletArgs),
    /// M connections x K scripthash subscriptions; time to fully subscribe.
    SubscribeStorm(scenarios::storm::StormArgs),
    /// Repeated get_history / get_balance / listunspent on given scripthashes.
    BigAddress(scenarios::big_address::BigAddressArgs),
    /// Connections that pipeline requests and never read, plus a latency probe.
    SlowReader(scenarios::slow_reader::SlowReaderArgs),
    /// Open as many idle connections as possible, up to a target.
    Connections(scenarios::connections::ConnectionsArgs),
    /// Functional end-to-end check (PASS/FAIL lines, non-zero exit on failure).
    Check(scenarios::check::CheckArgs),
    /// Compare two --json results side by side.
    Compare(compare::CompareArgs),
    /// Print the Electrum scripthash of each address argument.
    Scripthash {
        #[arg(long, default_value = "bitcoin", value_parser = inputs::parse_network)]
        network: bitcoin::Network,
        addresses: Vec<String>,
    },
}

/// Options shared by every scenario that talks to a server.
#[derive(Args, Clone, Debug)]
pub struct Common {
    /// Server URL: tcp://host:port, ssl://host:port, ws://host:port[/path], wss://host:port[/path].
    #[arg(short, long, value_name = "URL")]
    pub server: String,
    /// Accept any TLS certificate (self-signed servers).
    #[arg(short = 'k', long)]
    pub insecure: bool,
    /// Extra PEM CA certificate(s) to trust.
    #[arg(long, value_name = "FILE")]
    pub ca_file: Option<PathBuf>,
    /// Per-request timeout in seconds.
    #[arg(long, default_value_t = 30.0)]
    pub timeout: f64,
    /// Connect (TCP + TLS + WS handshake) timeout in seconds.
    #[arg(long, default_value_t = 10.0)]
    pub connect_timeout: f64,
    /// Write the result as JSON to this file (for `compare`).
    #[arg(long, value_name = "FILE")]
    pub json: Option<PathBuf>,
    /// Free-form label stored in the JSON result (e.g. "electrs-abc123").
    #[arg(long)]
    pub label: Option<String>,
}

impl Common {
    pub fn endpoint(&self) -> Result<Endpoint> {
        Endpoint::parse(
            &self.server,
            self.insecure,
            self.ca_file.as_deref(),
            Duration::from_secs_f64(self.connect_timeout),
        )
    }

    pub fn timeout(&self) -> Duration {
        Duration::from_secs_f64(self.timeout)
    }

    pub fn finish(&self, report: Report) -> Result<()> {
        report.print();
        if let Some(path) = &self.json {
            report.write_json(path)?;
        }
        Ok(())
    }
}

fn raise_fd_limit() {
    if let Ok(n) = rlimit::increase_nofile_limit(u64::MAX) {
        if n < 4096 {
            eprintln!("note: open file limit is {n}; many-connection scenarios will be capped");
        }
    }
}

#[tokio::main]
async fn main() {
    let cli = Cli::parse();
    raise_fd_limit();
    let res = match cli.cmd {
        Cmd::Wallet(a) => scenarios::wallet::run(a).await,
        Cmd::SubscribeStorm(a) => scenarios::storm::run(a).await,
        Cmd::BigAddress(a) => scenarios::big_address::run(a).await,
        Cmd::SlowReader(a) => scenarios::slow_reader::run(a).await,
        Cmd::Connections(a) => scenarios::connections::run(a).await,
        Cmd::Check(a) => match scenarios::check::run(a).await {
            Ok(true) => Ok(()),
            Ok(false) => std::process::exit(1),
            Err(e) => Err(e),
        },
        Cmd::Compare(a) => compare::run(a),
        Cmd::Scripthash { network, addresses } => (|| {
            for a in addresses {
                println!("{}", inputs::address_to_scripthash(&a, network)?);
            }
            Ok(())
        })(),
    };
    if let Err(e) = res {
        eprintln!("error: {e:#}");
        std::process::exit(2);
    }
}
