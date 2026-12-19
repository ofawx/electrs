//! Process entry point: runs the index sync loop on the main thread and serves
//! Electrum clients through the network layer in [`crate::net`].

use anyhow::{Context, Result};
use crossbeam_channel::select;

use std::sync::Arc;

use crate::{
    config::Config,
    electrum::{Client, Rpc, Update},
    metrics::{self, Metrics},
    net::{self, NetConfig, Transport},
    signals::ExitError,
};

impl net::Handler for Rpc {
    type Session = Client;
    type Update = Update;

    fn new_session(&self) -> Client {
        Client::default()
    }

    fn handle(&self, client: &mut Client, request: String) -> Vec<String> {
        self.handle_requests(client, &[request])
    }

    fn notify(&self, client: &mut Client, update: Option<&Update>) -> Vec<String> {
        self.notifications(client, update)
    }
}

pub fn run() -> Result<()> {
    let result = serve();
    if let Err(e) = &result {
        for cause in e.chain() {
            if cause.downcast_ref::<ExitError>().is_some() {
                info!("electrs stopped: {:?}", e);
                return Ok(());
            }
        }
    }
    result.context("electrs failed")
}

fn net_config(config: &Config) -> NetConfig {
    let mut listeners = vec![];
    if !config.disable_electrum_rpc {
        listeners.push((config.electrum_rpc_addr, Transport::Tcp));
    }
    let optional = [
        (config.electrum_ssl_addr, Transport::Ssl),
        (config.electrum_ws_addr, Transport::Ws),
        (config.electrum_wss_addr, Transport::Wss),
    ];
    listeners.extend(
        optional
            .into_iter()
            .filter_map(|(addr, transport)| addr.map(|addr| (addr, transport))),
    );
    NetConfig {
        listeners,
        tls_cert_file: config.tls_cert_file.clone(),
        tls_key_file: config.tls_key_file.clone(),
        limits: config.limits.clone(),
    }
}

fn serve() -> Result<()> {
    let config = Config::from_args();
    let metrics = Metrics::new(config.monitoring_addr)?;
    let duration = metrics.histogram_vec(
        "server_loop_duration",
        "server loop duration",
        "step",
        metrics::default_duration_buckets(),
    );

    let rpc = Arc::new(Rpc::new(&config, metrics.clone())?);

    // Listen right away: until the initial sync completes, clients get an
    // "unavailable index" error instead of a refused connection.
    let net_config = net_config(&config);
    let server = if net_config.listeners.is_empty() {
        None
    } else {
        let server = net::Server::start(Arc::clone(&rpc), net_config, &metrics)
            .context("failed to start Electrum server")?;
        for (addr, transport) in server.local_addrs() {
            info!("serving Electrum {} on {}", transport.label(), addr);
        }
        Some(server)
    };

    let result = sync_loop(&config, &rpc, server.as_ref(), &duration);
    if let Some(server) = server {
        server.shutdown();
    }
    result
}

/// Index new blocks and mempool changes, and tell clients about them.
/// Runs until the exit signal (returned as an [`ExitError`]) or a sync failure.
fn sync_loop(
    config: &Config,
    rpc: &Rpc,
    server: Option<&net::Server<Rpc>>,
    duration: &metrics::Histogram,
) -> Result<()> {
    loop {
        // Initial sync and compaction may take a few hours; serve in between batches.
        loop {
            let result = duration.observe_duration("sync", || rpc.sync().context("sync failed"))?;
            if result.changed {
                if let Some(server) = server {
                    let update =
                        duration.observe_duration("refresh", || rpc.refresh_subscriptions());
                    server.publish(update);
                }
            }
            if result.done {
                break;
            }
        }
        if config.sync_once {
            return Ok(()); // exit after initial sync is done
        }
        select! {
            recv(rpc.signal().receiver()) -> result => {
                result.context("signal channel disconnected")?;
                rpc.signal().exit_flag().poll().context("RPC server interrupted")?;
            },
            default(config.wait_duration) => (), // sync and update
        };
    }
}
