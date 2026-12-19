//! A pipelining Electrum JSON-RPC client.
//!
//! Requests are written by a writer task and responses are routed back by id by a
//! reader task, so any number of calls can be in flight on one connection.
//! Latency of every response is recorded into [`Stats`] by the reader.

use std::collections::HashMap;
use std::fmt;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use anyhow::Result;
use serde_json::{json, Value};
use tokio::sync::{mpsc, oneshot};

use crate::stats::Stats;
use crate::transport::Endpoint;

#[derive(Debug, Clone)]
pub enum CallError {
    /// The server answered with a JSON-RPC error object.
    Rpc(Value),
    Timeout,
    Closed,
}

impl fmt::Display for CallError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            CallError::Rpc(v) => write!(f, "RPC error: {v}"),
            CallError::Timeout => f.write_str("timeout"),
            CallError::Closed => f.write_str("connection closed"),
        }
    }
}

impl std::error::Error for CallError {}

pub type CallResult = std::result::Result<Value, CallError>;

struct Pending {
    method: String,
    start: Instant,
    tx: oneshot::Sender<CallResult>,
}

type PendingMap = Arc<Mutex<HashMap<u64, Pending>>>;

enum Outgoing {
    One(String),
    Many(Vec<String>),
}

pub struct Client {
    tx: mpsc::UnboundedSender<Outgoing>,
    pending: PendingMap,
    next_id: AtomicU64,
    notifications: tokio::sync::Mutex<mpsc::UnboundedReceiver<Value>>,
    stats: Option<Stats>,
    timeout: Duration,
    closed: Arc<AtomicBool>,
    tasks: Vec<tokio::task::JoinHandle<()>>,
}

impl Drop for Client {
    fn drop(&mut self) {
        for t in &self.tasks {
            t.abort();
        }
    }
}

fn drain(pending: &PendingMap, closed: &AtomicBool) {
    closed.store(true, Ordering::SeqCst);
    // Dropping the senders wakes every waiter with `Closed`.
    pending.lock().unwrap().clear();
}

impl Client {
    pub async fn connect(ep: &Endpoint, stats: Option<Stats>, timeout: Duration) -> Result<Self> {
        let (mut writer, mut reader) = ep.connect().await?;
        let pending: PendingMap = Arc::new(Mutex::new(HashMap::new()));
        let (tx, mut out_rx) = mpsc::unbounded_channel::<Outgoing>();
        let (notif_tx, notif_rx) = mpsc::unbounded_channel();
        let closed = Arc::new(AtomicBool::new(false));

        let writer_pending = pending.clone();
        let writer_closed = closed.clone();
        let writer_task = tokio::spawn(async move {
            while let Some(msg) = out_rx.recv().await {
                let res = match msg {
                    Outgoing::One(m) => writer.send(m).await,
                    Outgoing::Many(v) => writer.send_many(v).await,
                };
                if res.is_err() {
                    break;
                }
            }
            drain(&writer_pending, &writer_closed);
            writer.close().await;
        });

        let reader_pending = pending.clone();
        let reader_stats = stats.clone();
        let reader_closed = closed.clone();
        let reader_task = tokio::spawn(async move {
            while let Ok(Some(msg)) = reader.recv().await {
                let Ok(value) = serde_json::from_str::<Value>(&msg) else {
                    continue;
                };
                let items = match value {
                    Value::Array(items) => items,
                    other => vec![other],
                };
                for item in items {
                    dispatch(item, &reader_pending, reader_stats.as_ref(), &notif_tx);
                }
            }
            drain(&reader_pending, &reader_closed);
        });

        Ok(Self {
            tx,
            pending,
            next_id: AtomicU64::new(1),
            notifications: tokio::sync::Mutex::new(notif_rx),
            stats,
            timeout,
            closed,
            tasks: vec![writer_task, reader_task],
        })
    }

    fn register(
        &self,
        method: &str,
        params: &Value,
    ) -> (u64, String, oneshot::Receiver<CallResult>) {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let (tx, rx) = oneshot::channel();
        let msg =
            json!({"jsonrpc": "2.0", "id": id, "method": method, "params": params}).to_string();
        self.pending.lock().unwrap().insert(
            id,
            Pending {
                method: method.to_owned(),
                start: Instant::now(),
                tx,
            },
        );
        (id, msg, rx)
    }

    async fn wait(
        &self,
        id: u64,
        method: &str,
        rx: oneshot::Receiver<CallResult>,
        deadline: tokio::time::Instant,
    ) -> CallResult {
        let res = match tokio::time::timeout_at(deadline, rx).await {
            Ok(Ok(res)) => return res,
            Ok(Err(_)) => CallError::Closed,
            Err(_) => {
                self.pending.lock().unwrap().remove(&id);
                CallError::Timeout
            }
        };
        if let Some(s) = &self.stats {
            s.fail(method);
        }
        Err(res)
    }

    pub async fn call(&self, method: &str, params: Value) -> CallResult {
        self.call_timeout(method, params, self.timeout).await
    }

    pub async fn call_timeout(&self, method: &str, params: Value, timeout: Duration) -> CallResult {
        let (id, msg, rx) = self.register(method, &params);
        let deadline = tokio::time::Instant::now() + timeout;
        if self.closed.load(Ordering::SeqCst) || self.tx.send(Outgoing::One(msg)).is_err() {
            self.pending.lock().unwrap().remove(&id);
            if let Some(s) = &self.stats {
                s.fail(method);
            }
            return Err(CallError::Closed);
        }
        self.wait(id, method, rx, deadline).await
    }

    /// Send several calls at once: as one JSON-RPC batch array if `json_batch`,
    /// otherwise as individually pipelined messages. Results are in call order.
    pub async fn batch(&self, calls: &[(&str, Value)], json_batch: bool) -> Vec<CallResult> {
        if calls.is_empty() {
            return vec![];
        }
        let deadline = tokio::time::Instant::now() + self.timeout;
        let mut waiters = Vec::with_capacity(calls.len());
        let mut msgs = Vec::with_capacity(calls.len());
        for (method, params) in calls {
            let (id, msg, rx) = self.register(method, params);
            waiters.push((id, *method, rx));
            msgs.push(msg);
        }
        let out = if json_batch {
            Outgoing::One(format!("[{}]", msgs.join(",")))
        } else {
            Outgoing::Many(msgs)
        };
        let sent = !self.closed.load(Ordering::SeqCst) && self.tx.send(out).is_ok();
        let mut results = Vec::with_capacity(waiters.len());
        for (id, method, rx) in waiters {
            if !sent {
                self.pending.lock().unwrap().remove(&id);
                if let Some(s) = &self.stats {
                    s.fail(method);
                }
                results.push(Err(CallError::Closed));
                continue;
            }
            results.push(self.wait(id, method, rx, deadline).await);
        }
        results
    }

    /// Wait for the next server notification (`{"method":..,"params":..}`).
    pub async fn next_notification(&self, timeout: Duration) -> Option<Value> {
        let mut rx = self.notifications.lock().await;
        tokio::time::timeout(timeout, rx.recv())
            .await
            .ok()
            .flatten()
    }

    pub fn is_closed(&self) -> bool {
        self.closed.load(Ordering::SeqCst)
    }
}

fn dispatch(
    item: Value,
    pending: &PendingMap,
    stats: Option<&Stats>,
    notif: &mpsc::UnboundedSender<Value>,
) {
    let id = item.get("id").and_then(Value::as_u64);
    match id {
        Some(id) => {
            let Some(p) = pending.lock().unwrap().remove(&id) else {
                return;
            };
            let res = match item.get("error") {
                Some(e) if !e.is_null() => Err(CallError::Rpc(e.clone())),
                _ => Ok(item.get("result").cloned().unwrap_or(Value::Null)),
            };
            if let Some(s) = stats {
                s.record(&p.method, p.start.elapsed(), res.is_ok());
            }
            let _ = p.tx.send(res);
        }
        None if item.get("method").is_some() => {
            let _ = notif.send(item);
        }
        None => {
            // Error response without an id (e.g. parse error): fail the oldest call.
            if let Some(err) = item.get("error") {
                let mut map = pending.lock().unwrap();
                if let Some(&oldest) = map.keys().min() {
                    let p = map.remove(&oldest).unwrap();
                    if let Some(s) = stats {
                        s.record(&p.method, p.start.elapsed(), false);
                    }
                    let _ = p.tx.send(Err(CallError::Rpc(err.clone())));
                }
            }
        }
    }
}
