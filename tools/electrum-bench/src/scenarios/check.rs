//! Functional end-to-end check against a live server (used by tests/e2e/run.sh).
//!
//! Prints one `PASS`/`FAIL` line per check. Notification checks run external
//! commands (`--send-cmd`, `--mine-cmd`) after subscribing, so the trigger
//! happens while this client is listening.

use std::str::FromStr;
use std::time::{Duration, Instant};

use anyhow::{anyhow, bail, ensure, Context, Result};
use bitcoin::block::Header;
use bitcoin::consensus::encode::deserialize_hex;
use bitcoin::hashes::{sha256, sha256d, Hash};
use bitcoin::{Network, Transaction, TxMerkleNode, Txid};
use clap::Args;
use serde_json::{json, Value};

use super::{handshake, PROTOCOL};
use crate::client::Client;
use crate::inputs::{address_to_scripthash, parse_network};
use crate::Common;

#[derive(Args, Clone, Debug)]
pub struct CheckArgs {
    #[command(flatten)]
    pub common: Common,
    #[arg(long, default_value = "regtest", value_parser = parse_network)]
    pub network: Network,
    /// Address with confirmed history (e.g. the mining address).
    #[arg(long)]
    pub address: String,
    /// Unused address that --send-cmd pays to (enables notification checks).
    #[arg(long)]
    pub watch_address: Option<String>,
    /// Shell command that broadcasts a tx paying $WATCH_ADDRESS and prints its txid.
    #[arg(long)]
    pub send_cmd: Option<String>,
    /// Shell command that mines one block.
    #[arg(long)]
    pub mine_cmd: Option<String>,
    /// Seconds to wait for each notification.
    #[arg(long, default_value_t = 60.0)]
    pub notify_timeout: f64,
    /// Prefix for output lines (default: the URL scheme).
    #[arg(long)]
    pub tag: Option<String>,
}

struct Checker {
    tag: String,
    passed: usize,
}

impl Checker {
    fn ok<T>(&mut self, name: &str, res: Result<T>) -> Result<T> {
        match res {
            Ok(v) => {
                println!("PASS [{}] {name}", self.tag);
                self.passed += 1;
                Ok(v)
            }
            Err(e) => {
                println!("FAIL [{}] {name}: {e:#}", self.tag);
                Err(anyhow!("{name} failed"))
            }
        }
    }
}

/// Buffers notifications so waiting for one kind does not lose another.
struct Notifications {
    buf: Vec<Value>,
}

impl Notifications {
    async fn wait(
        &mut self,
        client: &Client,
        timeout: Duration,
        pred: impl Fn(&Value) -> bool,
    ) -> Result<Value> {
        let deadline = Instant::now() + timeout;
        loop {
            if let Some(pos) = self.buf.iter().position(&pred) {
                return Ok(self.buf.remove(pos));
            }
            let left = deadline
                .checked_duration_since(Instant::now())
                .ok_or_else(|| anyhow!("no matching notification within {timeout:?}"))?;
            match client.next_notification(left).await {
                Some(n) => self.buf.push(n),
                None if client.is_closed() => bail!("connection closed"),
                None => {}
            }
        }
    }
}

async fn call(c: &Client, method: &str, params: Value) -> Result<Value> {
    c.call(method, params)
        .await
        .map_err(|e| anyhow!("{method}: {e}"))
}

fn electrum_status(history: &[Value]) -> Result<Option<String>> {
    if history.is_empty() {
        return Ok(None);
    }
    let mut s = String::new();
    for h in history {
        let txid = h["tx_hash"].as_str().context("tx_hash")?;
        let height = h["height"].as_i64().context("height")?;
        s.push_str(&format!("{txid}:{height}:"));
    }
    Ok(Some(sha256::Hash::hash(s.as_bytes()).to_string()))
}

async fn header_at(c: &Client, height: i64) -> Result<Header> {
    let hex = call(c, "blockchain.block.header", json!([height])).await?;
    let hex = hex.as_str().context("header is not a string")?;
    ensure!(hex.len() == 160, "header hex has length {}", hex.len());
    deserialize_hex(hex).context("decoding header")
}

async fn verify_merkle(c: &Client, txid: &str, height: i64) -> Result<String> {
    let m = call(
        c,
        "blockchain.transaction.get_merkle",
        json!([txid, height]),
    )
    .await?;
    ensure!(
        m["block_height"].as_i64() == Some(height),
        "block_height mismatch: {m}"
    );
    let mut pos = m["pos"].as_u64().context("pos")?;
    let mut acc = Txid::from_str(txid)?.to_byte_array();
    let branch = m["merkle"].as_array().context("merkle")?;
    for node in branch {
        let node = TxMerkleNode::from_str(node.as_str().context("merkle node")?)?.to_byte_array();
        let mut buf = [0u8; 64];
        if pos & 1 == 1 {
            buf[..32].copy_from_slice(&node);
            buf[32..].copy_from_slice(&acc);
        } else {
            buf[..32].copy_from_slice(&acc);
            buf[32..].copy_from_slice(&node);
        }
        acc = sha256d::Hash::hash(&buf).to_byte_array();
        pos >>= 1;
    }
    let header = header_at(c, height).await?;
    ensure!(
        header.merkle_root.to_byte_array() == acc,
        "merkle root mismatch (branch of {} nodes)",
        branch.len()
    );
    Ok(format!("{} nodes", branch.len()))
}

async fn verify_tx(c: &Client, txid: &str) -> Result<()> {
    let hex = call(c, "blockchain.transaction.get", json!([txid])).await?;
    let tx: Transaction = deserialize_hex(hex.as_str().context("tx is not a string")?)?;
    ensure!(tx.compute_txid().to_string() == txid, "txid mismatch");
    Ok(())
}

fn find_tx<'a>(history: &'a Value, txid: &str) -> Option<&'a Value> {
    history.as_array()?.iter().find(|h| h["tx_hash"] == txid)
}

async fn run_cmd(cmd: &str, watch: Option<&str>) -> Result<String> {
    let mut c = tokio::process::Command::new("sh");
    c.arg("-c").arg(cmd);
    if let Some(w) = watch {
        c.env("WATCH_ADDRESS", w);
    }
    let out = c
        .output()
        .await
        .with_context(|| format!("running {cmd:?}"))?;
    ensure!(
        out.status.success(),
        "{cmd:?} failed: {}",
        String::from_utf8_lossy(&out.stderr).trim()
    );
    Ok(String::from_utf8_lossy(&out.stdout)
        .lines()
        .rfind(|l| !l.trim().is_empty())
        .unwrap_or("")
        .trim()
        .to_owned())
}

pub async fn run(args: CheckArgs) -> Result<bool> {
    let ep = args.common.endpoint()?;
    let mut ck = Checker {
        tag: args.tag.clone().unwrap_or_else(|| ep.transport.to_string()),
        passed: 0,
    };
    let res = checks(&args, &ep, &mut ck).await;
    match res {
        Ok(()) => {
            println!("[{}] all {} checks passed", ck.tag, ck.passed);
            Ok(true)
        }
        Err(e) => {
            println!(
                "[{}] {e:#}; {} passed before failure, remaining checks skipped",
                ck.tag, ck.passed
            );
            Ok(false)
        }
    }
}

fn is_header_notif(n: &Value, above: i64) -> bool {
    n["method"] == "blockchain.headers.subscribe"
        && n["params"][0]["height"].as_i64().is_some_and(|h| h > above)
}

fn is_sh_notif(n: &Value, sh: &str, not_status: &Value) -> bool {
    n["method"] == "blockchain.scripthash.subscribe"
        && n["params"][0] == sh
        && n["params"][1] != *not_status
}

async fn checks(args: &CheckArgs, ep: &crate::transport::Endpoint, ck: &mut Checker) -> Result<()> {
    let c = ck.ok(
        "connect",
        Client::connect(ep, None, args.common.timeout()).await,
    )?;
    let notify_timeout = Duration::from_secs_f64(args.notify_timeout);
    let mut notifs = Notifications { buf: vec![] };

    ck.ok(
        "server.version",
        async {
            let v = handshake(&c).await?;
            let a = v.as_array().context("not an array")?;
            ensure!(
                a.len() == 2 && a[1].as_str().is_some(),
                "unexpected result {v}"
            );
            ensure!(
                a[1].as_str()
                    .unwrap()
                    .starts_with(PROTOCOL.split('.').next().unwrap()),
                "protocol {v}"
            );
            Ok(())
        }
        .await,
    )?;

    let tip = ck.ok(
        "blockchain.headers.subscribe",
        async {
            let v = call(&c, "blockchain.headers.subscribe", json!([])).await?;
            let height = v["height"].as_i64().context("height")?;
            let hex = v["hex"].as_str().context("hex")?.to_owned();
            ensure!(hex.len() == 160, "hex length {}", hex.len());
            Ok((height, hex))
        }
        .await,
    )?;

    ck.ok(
        "blockchain.block.header",
        async {
            let v = call(&c, "blockchain.block.header", json!([tip.0])).await?;
            ensure!(
                v.as_str() == Some(tip.1.as_str()),
                "tip header differs from headers.subscribe"
            );
            header_at(&c, 0).await?;
            let r = c
                .call("blockchain.block.header", json!([tip.0 + 1000]))
                .await;
            ensure!(r.is_err(), "header above tip did not fail");
            Ok(())
        }
        .await,
    )?;

    ck.ok(
        "blockchain.block.headers",
        async {
            let v = call(&c, "blockchain.block.headers", json!([0, 10])).await?;
            let count = v["count"].as_u64().context("count")?;
            let hex = v["hex"].as_str().context("hex")?;
            ensure!(
                count == 10.min(tip.0 as u64 + 1) && hex.len() == 160 * count as usize,
                "count {count}, hex {}",
                hex.len()
            );
            Ok(())
        }
        .await,
    )?;

    let sh = address_to_scripthash(&args.address, args.network)?;
    let history = ck.ok(
        "blockchain.scripthash.get_history",
        async {
            let h = call(&c, "blockchain.scripthash.get_history", json!([sh])).await?;
            let a = h.as_array().context("not an array")?;
            ensure!(!a.is_empty(), "empty history for {}", args.address);
            Ok(a.clone())
        }
        .await,
    )?;

    ck.ok(
        "blockchain.scripthash.subscribe",
        async {
            let status = call(&c, "blockchain.scripthash.subscribe", json!([sh])).await?;
            let expected = electrum_status(&history)?;
            ensure!(
                status.as_str() == expected.as_deref(),
                "status {status} != expected {expected:?}"
            );
            Ok(())
        }
        .await,
    )?;

    ck.ok(
        "blockchain.scripthash.get_balance",
        async {
            let b = call(&c, "blockchain.scripthash.get_balance", json!([sh])).await?;
            ensure!(
                b["confirmed"].as_i64().is_some_and(|v| v > 0),
                "unexpected balance {b}"
            );
            Ok(())
        }
        .await,
    )?;

    ck.ok(
        "blockchain.scripthash.listunspent",
        async {
            let u = call(&c, "blockchain.scripthash.listunspent", json!([sh])).await?;
            let a = u.as_array().context("not an array")?;
            ensure!(!a.is_empty(), "no unspent outputs");
            ensure!(
                a[0]["tx_hash"].is_string() && a[0]["value"].is_u64() && a[0]["tx_pos"].is_u64(),
                "bad entry {}",
                a[0]
            );
            Ok(())
        }
        .await,
    )?;

    let confirmed = history
        .iter()
        .find(|h| h["height"].as_i64().is_some_and(|x| x > 0))
        .context("no confirmed history")?;
    let txid = confirmed["tx_hash"].as_str().context("tx_hash")?.to_owned();
    let height = confirmed["height"].as_i64().unwrap();
    ck.ok("blockchain.transaction.get", verify_tx(&c, &txid).await)?;
    ck.ok(
        "blockchain.transaction.get_merkle",
        verify_merkle(&c, &txid, height).await,
    )?;
    ck.ok("server.ping", call(&c, "server.ping", json!([])).await)?;

    let (Some(watch), Some(send_cmd), Some(mine_cmd)) =
        (&args.watch_address, &args.send_cmd, &args.mine_cmd)
    else {
        println!(
            "NOTE [{}] notification checks skipped (need --watch-address, --send-cmd, --mine-cmd)",
            ck.tag
        );
        return Ok(());
    };
    let wsh = address_to_scripthash(watch, args.network)?;
    let status0 = ck.ok(
        "subscribe watch address (unused)",
        async {
            let s = call(&c, "blockchain.scripthash.subscribe", json!([wsh])).await?;
            ensure!(s.is_null(), "watch address already has status {s}");
            Ok(s)
        }
        .await,
    )?;

    let sent_txid = ck.ok(
        "broadcast tx paying watch address",
        run_cmd(send_cmd, Some(watch)).await.and_then(|t| {
            ensure!(
                Txid::from_str(&t).is_ok(),
                "send command printed {t:?}, not a txid"
            );
            Ok(t)
        }),
    )?;

    let status1 = ck.ok(
        "scripthash notification (mempool)",
        async {
            let n = notifs
                .wait(&c, notify_timeout, |n| is_sh_notif(n, &wsh, &status0))
                .await?;
            Ok(n["params"][1].clone())
        }
        .await,
    )?;

    ck.ok(
        "mempool tx in get_history / get_balance / transaction.get",
        async {
            let h = call(&c, "blockchain.scripthash.get_history", json!([wsh])).await?;
            let e = find_tx(&h, &sent_txid).context("tx not in history")?;
            ensure!(
                e["height"].as_i64().is_some_and(|x| x <= 0),
                "unexpected height {e}"
            );
            ensure!(
                electrum_status(h.as_array().unwrap())?.as_deref() == status1.as_str(),
                "status does not match history"
            );
            let b = call(&c, "blockchain.scripthash.get_balance", json!([wsh])).await?;
            ensure!(
                b["unconfirmed"].as_i64().is_some_and(|v| v > 0),
                "unexpected balance {b}"
            );
            verify_tx(&c, &sent_txid).await
        }
        .await,
    )?;

    ck.ok("mine block", run_cmd(mine_cmd, None).await)?;

    ck.ok(
        "header notification",
        async {
            let n = notifs
                .wait(&c, notify_timeout, |n| is_header_notif(n, tip.0))
                .await?;
            let h = n["params"][0]["height"].as_i64().unwrap();
            let hex = n["params"][0]["hex"].as_str().context("hex")?;
            let v = call(&c, "blockchain.block.header", json!([h])).await?;
            ensure!(
                v.as_str() == Some(hex),
                "notified header differs from blockchain.block.header"
            );
            Ok(())
        }
        .await,
    )?;

    ck.ok(
        "scripthash notification (confirmed)",
        notifs
            .wait(&c, notify_timeout, |n| is_sh_notif(n, &wsh, &status1))
            .await,
    )?;

    ck.ok(
        "confirmed tx in get_history / listunspent / get_merkle",
        async {
            let h = call(&c, "blockchain.scripthash.get_history", json!([wsh])).await?;
            let e = find_tx(&h, &sent_txid).context("tx not in history")?;
            let height = e["height"]
                .as_i64()
                .filter(|x| *x > tip.0)
                .context(format!("unexpected height {e}"))?;
            let u = call(&c, "blockchain.scripthash.listunspent", json!([wsh])).await?;
            ensure!(
                find_tx(&u, &sent_txid).is_some(),
                "tx not in listunspent: {u}"
            );
            let b = call(&c, "blockchain.scripthash.get_balance", json!([wsh])).await?;
            ensure!(
                b["confirmed"].as_i64().is_some_and(|v| v > 0),
                "unexpected balance {b}"
            );
            verify_merkle(&c, &sent_txid, height).await
        }
        .await,
    )?;
    Ok(())
}
