//! Prometheus metrics of the network layer.

use std::sync::{
    atomic::{AtomicI64, Ordering},
    Arc,
};

use super::Transport;
use crate::metrics::{self, Counter, Gauge, Histogram, Metrics};

#[derive(Clone)]
pub(crate) struct NetMetrics {
    clients: Gauge,
    client_counts: Arc<[AtomicI64; 4]>,
    pub(crate) accepted: Counter,
    pub(crate) rejected: Counter,
    pub(crate) disconnects: Counter,
    /// Worker execution time, by kind ("request" / "notify").
    pub(crate) exec_time: Histogram,
    /// Time a job waited for a free worker, by kind.
    pub(crate) queue_wait: Histogram,
    /// Delay imposed on over-budget clients, by kind.
    pub(crate) throttle_delay: Histogram,
}

impl NetMetrics {
    pub(crate) fn new(metrics: &Metrics) -> Self {
        Self {
            clients: metrics.gauge(
                "net_clients",
                "# of connected clients, by transport",
                "transport",
            ),
            client_counts: Arc::default(),
            accepted: metrics.counter(
                "net_accepted",
                "# of accepted connections, by transport",
                "transport",
            ),
            rejected: metrics.counter(
                "net_rejected",
                "# of connections closed at accept due to limits, by reason",
                "reason",
            ),
            disconnects: metrics.counter(
                "net_disconnects",
                "# of client sessions ended, by reason",
                "reason",
            ),
            exec_time: metrics.histogram_vec(
                "net_exec_duration",
                "Worker execution time of client requests and notifications (seconds)",
                "kind",
                metrics::default_duration_buckets(),
            ),
            queue_wait: metrics.histogram_vec(
                "net_queue_wait_duration",
                "Time spent waiting for a free worker (seconds)",
                "kind",
                metrics::default_duration_buckets(),
            ),
            throttle_delay: metrics.histogram_vec(
                "net_throttle_delay",
                "Delay imposed on clients exceeding their worker time budget (seconds)",
                "kind",
                metrics::default_duration_buckets(),
            ),
        }
    }

    pub(crate) fn add_client(&self, transport: Transport, delta: i64) {
        let count = &self.client_counts[transport as usize];
        let value = count.fetch_add(delta, Ordering::Relaxed) + delta;
        self.clients.set(transport.label(), value as f64);
    }
}
