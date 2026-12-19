# Running electrs as a public server

This fork of electrs adds what a public Electrum server needs: TLS and WebSocket
listeners, many clients served in parallel, and limits that keep one client from
slowing down or exhausting the server for everyone else. It reads and writes the
same index as upstream electrs (see [Compatibility](#compatibility-with-upstream-electrs)).

## What changes compared to upstream electrs

| | Upstream electrs | This fork |
|---|---|---|
| Transports | plain TCP | TCP, TLS, WebSocket, WebSocket over TLS |
| Request handling | one request at a time for all clients | a worker pool; each connection runs one request at a time |
| Client that stops reading | blocks the whole server | its queue is bounded; it is dropped when the queue is full or the write times out |
| Request flood | read into an unbounded queue | reading pauses (TCP backpressure) |
| Subscriptions | each client recomputes its own copy | one status per scripthash, shared by all its subscribers |
| Connection limits | none | global and per-IP caps, per-IP worker-time budget |

## Quick start

`electrs.toml` (or `~/.electrs/config.toml`, or `/etc/electrs/config.toml`):

```toml
network = "bitcoin"
db_dir = "/var/lib/electrs/db"
daemon_rpc_addr = "127.0.0.1:8332"
daemon_dir = "/var/lib/bitcoind"

electrum_rpc_addr = "0.0.0.0:50001"   # TCP
electrum_ssl_addr = "0.0.0.0:50002"   # TLS
electrum_ws_addr  = "0.0.0.0:50003"   # WebSocket
electrum_wss_addr = "0.0.0.0:50004"   # WebSocket over TLS

tls_cert_file = "/etc/letsencrypt/live/electrum.example.com/fullchain.pem"
tls_key_file  = "/etc/letsencrypt/live/electrum.example.com/privkey.pem"
public_hostname = "electrum.example.com"
```

Every option can also be given as a command-line flag (`--electrum-ssl-addr`) or an
environment variable (`ELECTRS_ELECTRUM_SSL_ADDR`). Run `electrs --help` for the full list.

Omit any listener you do not want. Set `disable_electrum_rpc = true` to turn off
plain TCP (it is on by default, as upstream).

## TLS

* `tls_cert_file`: PEM certificate chain, leaf certificate first (Let's Encrypt's
  `fullchain.pem`).
* `tls_key_file`: PEM private key: PKCS#8, PKCS#1 (RSA) or SEC1 (EC).
* electrs refuses to start if a TLS or WSS listener is configured without both files,
  or if they cannot be loaded.
* **Renewals need no restart.** electrs checks the files' modification times at most
  once a minute and reloads them when they change. If a reload fails (for example a
  half-written file), it keeps serving the previous certificate and logs a warning.
* electrs must be able to read the key: with certbot, either grant its user access to
  `/etc/letsencrypt/live` and `/etc/letsencrypt/archive`, or copy the files elsewhere in
  a deploy hook.
* WebSocket clients connect to `ws://host:port/` or `wss://host:port/`. Each text
  message carries one JSON-RPC request or batch; each response is one text message.

## Limits

All limits apply per server process. The defaults suit a public server on modest
hardware.

| Option | Default | What it does |
|---|---|---|
| `max_clients` | 10000 | Simultaneous connections, all transports combined (0 = unlimited) |
| `max_clients_per_ip` | 12 | Simultaneous connections per IP (0 = unlimited). IPv6 addresses are grouped by /64. |
| `rpc_cost_rate` | 1.0 | Worker seconds per second one IP may use on average (0 = unlimited) |
| `rpc_cost_burst` | 30.0 | Worker seconds one IP may use in a burst before `rpc_cost_rate` applies |
| `max_request_bytes` | 4194304 | Largest request line or WebSocket message; larger ones disconnect the client |
| `max_subscriptions_per_client` | 100000 | Scripthash subscriptions per connection (error code -101 beyond it) |
| `max_subscriptions` | 10000000 | Distinct subscribed scripthashes, all clients (error code -102 beyond it) |
| `client_idle_timeout_secs` | 600 | Disconnect clients that send nothing for this long (0 = never) |
| `client_write_timeout_secs` | 30 | Disconnect clients that do not accept data for this long (0 = never) |
| `client_send_queue` | 1024 | Messages queued for one client |
| `client_send_queue_bytes` | 8388608 | Bytes queued for one client; a single larger response is still sent alone |
| `rpc_threads` | 0 | Worker threads (0 = 4 x CPU cores) |

Notes:

* **Clients over their worker-time budget are slowed down, not disconnected.** Their next
  request waits until the IP's budget recovers. The budget is kept after the last
  connection closes, so reconnecting does not reset it.
* **Notifications never wait.** If a client's queue cannot take a notification, the
  client is disconnected as too slow.
* **Behind a reverse proxy** (nginx, HAProxy, Cloudflare), every client appears to come
  from the proxy's address, so per-IP limits would apply to all clients together. Set
  `max_clients_per_ip = 0` and `rpc_cost_rate = 0`, and enforce limits in the proxy. The
  PROXY protocol is not supported yet.

### Memory sizing

Beyond the index's own memory, the largest per-client cost is its send queue. Upper
bound: `max_clients x client_send_queue_bytes` (default: 10000 x 8 MiB). In practice
almost every client's queue is empty; only clients that stop reading fill theirs, and
those are disconnected after `client_write_timeout_secs`. Lower `max_clients` or
`client_send_queue_bytes` if memory is tight.

## bitcoind settings

```ini
rest=1          # required: electrs reads transactions through the REST interface
server=1
rpcthreads=16   # >= the number of requests you expect to run at once
rpcworkqueue=256
```

Every worker thread can be waiting on bitcoind at the same time, so bitcoind's RPC
threads and work queue should be sized for `rpc_threads` (default 4 x CPU cores). If
bitcoind's queue is full, electrs requests fail with a "work queue depth exceeded"
error. Bitcoin Core 31 or newer is required.

## Metrics

Prometheus metrics are served on `monitoring_addr` (default `127.0.0.1:4224` on mainnet).
Network-layer metrics, all prefixed `electrs_`:

| Metric | Type | Labels |
|---|---|---|
| `net_clients` | gauge | `transport` |
| `net_accepted` | counter | `transport` |
| `net_rejected` | counter | `reason` (`max_clients`, `max_clients_per_ip`) |
| `net_disconnects` | counter | `reason` (`eof`, `idle`, `slow_client`, `write_timeout`, ...) |
| `net_exec_duration` | histogram | `kind` (`request`, `notify`) |
| `net_queue_wait_duration` | histogram | `kind` |
| `net_throttle_delay` | histogram | `kind` |
| `subscriptions` | gauge | `type="scripthashes"`: distinct subscribed scripthashes |

The upstream metrics (`rpc_duration`, `server_loop_duration`, mempool gauges) are
unchanged.

## Compatibility with upstream electrs

* **Index:** this fork never changes the index database. You can point it at an existing
  upstream electrs `db_dir` without reindexing, and switch back to upstream at any time.
  Any extra data added in future versions will live in a separate directory next to the
  index, which upstream ignores and which can be deleted safely.
* **Configuration:** all upstream options, environment variables and default ports keep
  their meaning. The new options are additive.
* **From esplora-electrs (Blockstream):** its database format is unrelated, so this fork
  builds a new index on first start. The index is much smaller than esplora-electrs'.
  This fork does not provide the Esplora REST API.

## Testing and benchmarking

* `tests/e2e/run.sh`: end-to-end regtest test against a real bitcoind. Set
  `ELECTRS_PUBLIC=1` to cover TLS, WebSocket and WSS as well as TCP.
* `tools/electrum-bench`: load generator that speaks only the Electrum protocol, so it
  can compare this server with upstream electrs, Fulcrum or ElectrumX. See its README.
