# electrum-bench

Server-agnostic load generator and functional checker for Electrum protocol servers.
It speaks only the Electrum JSON-RPC protocol, so it works against electrs, Fulcrum,
ElectrumX and esplora-electrs alike.

It is a standalone crate (not part of the electrs workspace):

```sh
cd tools/electrum-bench
cargo build --release
./target/release/electrum-bench --help
```

## Server URLs

`--server` takes `tcp://host:port`, `ssl://host:port`, `ws://host:port[/path]` or
`wss://host:port[/path]` (a bare `host:port` means tcp). Use `--insecure` (`-k`) to accept
self-signed certificates, or `--ca-file ca.pem` to trust a private CA (a self-signed
leaf certificate is rejected as a CA by rustls; use `-k` for those).

Default ports: electrs 50001 (tcp); Fulcrum 50001 tcp / 50002 ssl / 50003 ws / 50004 wss;
esplora-electrs 50001 (mainnet electrum RPC).

## Inputs

Scenarios that need scripthashes accept any combination of:

* `--scripthashes FILE`: one Electrum scripthash (hex) per line
* `--addresses FILE` / `--address ADDR`: converted with `--network` (bitcoin, testnet, signet, regtest)
* `--random K`: K random, unused scripthashes

`electrum-bench scripthash --network bitcoin ADDR...` prints scripthashes for addresses.

## Scenarios

| subcommand | what it does |
|---|---|
| `wallet` | N concurrent wallets: `server.version`, `headers.subscribe`, subscribe K scripthashes, `get_history` for funded ones, `transaction.get` + `get_merkle` for history txs (`--max-txs`, `--max-merkle`), optional `--ramp-up`, `--rounds`, `--hold` |
| `subscribe-storm` | M connections x K subscriptions in batches; reports time until fully subscribed |
| `big-address` | `get_history` / `get_balance` / `listunspent` on the given scripthashes with concurrency C |
| `slow-reader` | S connections pipeline large requests and never read; a probe connection calls `server.ping` and `blockchain.block.header` every 100 ms. Reports probe latency (baseline vs under load) and whether the server dropped the slow connections |
| `connections` | opens idle connections up to `--target`; reports accepted / refused / alive after `--hold` |
| `check` | functional PASS/FAIL checks, incl. notifications (used by `tests/e2e/run.sh`) |
| `compare A.json B.json` | side-by-side table with % deltas |

All load scenarios print a table (count, errors, p50/p90/p99/max latency, req/s per
method; pseudo-methods such as `wallet:sync` and `conn:subscribed` measure whole flows)
and write it as JSON with `--json FILE`. Add `--label` to name the run.

## Examples

```sh
B=./target/release/electrum-bench

# electrs (TCP) vs Fulcrum (SSL) — the same wallet workload
$B wallet -s tcp://127.0.0.1:50001 --addresses addrs.txt --random 4000 -n 200 -K 20 \
   --ramp-up 10 --json electrs-wallet.json --label electrs
$B wallet -s ssl://127.0.0.1:50002 -k --addresses addrs.txt --random 4000 -n 200 -K 20 \
   --ramp-up 10 --json fulcrum-wallet.json --label fulcrum
$B compare electrs-wallet.json fulcrum-wallet.json

# A few huge addresses, 32 concurrent connections, 60 seconds
$B big-address -s tcp://127.0.0.1:50001 --address 1BoatSLRHtKNngkdXEeobR76b53LETtpyT \
   -c 32 --duration 60 --json big.json

# 500 connections x 1000 subscriptions, JSON batches of 100
$B subscribe-storm -s tcp://127.0.0.1:50001 --random 20000 -m 500 -K 1000 --batch-size 100

# Head-of-line blocking: 20 non-reading clients for 30 s (each sends 20 req/s, at most
# 16 MiB; `--rate 0 --max-bytes 0` floods instead, which can make a server that queues
# input without bound run out of memory)
$B slow-reader -s tcp://127.0.0.1:50001 -S 20 -d 30 --json slow.json
$B slow-reader -s wss://electrum.example.com:50004 -S 20 -d 30

# How many idle connections does the server accept?
$B connections -s tcp://127.0.0.1:50001 --target 20000 --parallel 500 --hold 10
```

End-to-end checks of an electrs binary on regtest: `ELECTRS=path/to/electrs tests/e2e/run.sh`
(add `ELECTRS_PUBLIC=1` to also test ssl/ws/wss); see the header of that script.

Many-connection runs need a high open-file limit on both ends (`ulimit -n`); the tool
raises its own soft limit to the hard limit at startup. Notes:

* Wallet-like batching uses JSON-RPC batch arrays by default; `--no-json-batch` pipelines
  individual requests instead (as wallets that do not batch do). ElectrumX and Fulcrum both
  accept batches; check the server's batch-size limits when using large `--batch-size`.
* Results from different servers are only comparable on identical hardware, chain state
  and inputs; latencies are measured client-side and include the network.
