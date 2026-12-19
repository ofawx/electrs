#!/usr/bin/env bash
# End-to-end regtest test of an electrs binary, using tools/electrum-bench `check`.
#
# Environment:
#   ELECTRS          path to the electrs binary (required)
#   BITCOIND         bitcoind binary (default: see below); must support -rest
#   BITCOIN_CLI      bitcoin-cli binary
#   ELECTRS_PUBLIC=1 also test ssl, ws and wss listeners (self-signed TLS cert)
#   ELECTRUM_BENCH   electrum-bench binary (default: build tools/electrum-bench)
#   ELECTRS_ARGS     extra electrs arguments (word-split)
#   KEEP_TMP=1       keep the temp dir (it is always kept on failure)
#
# bitcoind does not need wallet support: coins are mined to an address derived from
# a fixed private key and spent with createrawtransaction/signrawtransactionwithkey.
set -euo pipefail

SCRATCH_BIN=/tmp/claude-0/s/226345211482/scratchpad/bitcoin-src/build/bin
: "${ELECTRS:?set ELECTRS to the path of the electrs binary}"
BITCOIND=${BITCOIND:-$SCRATCH_BIN/bitcoind}
BITCOIN_CLI=${BITCOIN_CLI:-$SCRATCH_BIN/bitcoin-cli}
ELECTRS_PUBLIC=${ELECTRS_PUBLIC:-0}
KEEP_TMP=${KEEP_TMP:-0}
REPO=$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)

# Regtest key for sha256("electrs-e2e-test-key"); never use outside regtest.
WIF=cUV9vN3kyHsjsFtwbeTi8fUpYQ53z2M8XfMLfFYcXoqEdnfAV4E8

for tool in jq python3 openssl; do
    command -v "$tool" >/dev/null || { echo "missing required tool: $tool" >&2; exit 2; }
done
for bin in "$ELECTRS" "$BITCOIND" "$BITCOIN_CLI"; do
    [[ -x $bin ]] || { echo "not executable: $bin" >&2; exit 2; }
done

if [[ -z ${ELECTRUM_BENCH:-} ]]; then
    echo "building electrum-bench..."
    cargo build --release --quiet --manifest-path "$REPO/tools/electrum-bench/Cargo.toml"
    ELECTRUM_BENCH=$REPO/tools/electrum-bench/target/release/electrum-bench
fi

WORK=$(mktemp -d "${TMPDIR:-/tmp}/electrs-e2e.XXXXXX")
BITCOIND_PID=
ELECTRS_PID=
FAILED=1

# shellcheck disable=SC2329  # invoked via trap
cleanup() {
    local status=$?
    set +e
    if [[ -n $ELECTRS_PID ]]; then
        kill "$ELECTRS_PID" 2>/dev/null
        wait "$ELECTRS_PID" 2>/dev/null
    fi
    if [[ -n $BITCOIND_PID ]]; then
        cli stop >/dev/null 2>&1 || kill "$BITCOIND_PID" 2>/dev/null
        wait "$BITCOIND_PID" 2>/dev/null
    fi
    if [[ $FAILED == 0 && $KEEP_TMP != 1 ]]; then
        rm -rf "$WORK"
    else
        echo "logs kept in $WORK (electrs.log, bitcoin/regtest/debug.log)"
    fi
    exit "$status"
}
trap cleanup EXIT
trap 'exit 130' INT TERM

free_port() {
    python3 -c 'import socket; s=socket.socket(); s.bind(("127.0.0.1", 0)); print(s.getsockname()[1])'
}

RPC_PORT=$(free_port)
P2P_PORT=$(free_port)
TCP_PORT=$(free_port)
MON_PORT=$(free_port)
SSL_PORT=$(free_port)
WS_PORT=$(free_port)
WSS_PORT=$(free_port)

cli() {
    "$BITCOIN_CLI" -regtest -datadir="$WORK/bitcoin" -rpcport="$RPC_PORT" "$@"
}

log() { echo "== $*"; }

# --- bitcoind -------------------------------------------------------------------
mkdir -p "$WORK/bitcoin" "$WORK/db"
log "starting $("$BITCOIND" -version | head -n1)"
"$BITCOIND" -regtest -datadir="$WORK/bitcoin" -rest -server -listen=1 -bind=127.0.0.1:"$P2P_PORT" \
    -port="$P2P_PORT" -rpcport="$RPC_PORT" -rpcbind=127.0.0.1 -rpcallowip=127.0.0.1 \
    -dnsseed=0 -fixedseeds=0 -discover=0 -listenonion=0 -printtoconsole=0 \
    -disablewallet=1 &
BITCOIND_PID=$!
cli -rpcwait -rpcwaittimeout=60 getblockcount >/dev/null

DESC=$(cli getdescriptorinfo "wpkh($WIF)" | jq -r .descriptor)
MINING_ADDR=$(cli deriveaddresses "$DESC" | jq -r '.[0]')
cli generatetoaddress 110 "$MINING_ADDR" >/dev/null
log "mined $(cli getblockcount) blocks to $MINING_ADDR"

# Helper commands run by `electrum-bench check` after it has subscribed.
echo 1 >"$WORK/next_coinbase"
CLI_CMD=$(printf '%q ' "$BITCOIN_CLI" -regtest -datadir="$WORK/bitcoin" -rpcport="$RPC_PORT")
cat >"$WORK/mine.sh" <<EOF
#!/usr/bin/env bash
set -euo pipefail
$CLI_CMD generatetoaddress 1 $(printf '%q' "$MINING_ADDR") >/dev/null
EOF
cat >"$WORK/send.sh" <<EOF
#!/usr/bin/env bash
# Spend the next mature coinbase output to \$WATCH_ADDRESS; prints the txid.
set -euo pipefail
cli() { $CLI_CMD "\$@"; }
counter=$(printf '%q' "$WORK/next_coinbase")
k=\$(cat "\$counter")
echo \$((k + 1)) >"\$counter"
blk=\$(cli getblock "\$(cli getblockhash "\$k")" 2)
txid=\$(jq -r '.tx[0].txid' <<<"\$blk")
value=\$(jq -r '.tx[0].vout[0].value' <<<"\$blk")
spk=\$(jq -r '.tx[0].vout[0].scriptPubKey.hex' <<<"\$blk")
amount=\$(awk -v v="\$value" 'BEGIN { printf "%.8f", v - 0.001 }')
raw=\$(cli createrawtransaction "[{\"txid\":\"\$txid\",\"vout\":0}]" "{\"\$WATCH_ADDRESS\":\$amount}")
signed=\$(cli signrawtransactionwithkey "\$raw" '["$WIF"]' \
    "[{\"txid\":\"\$txid\",\"vout\":0,\"scriptPubKey\":\"\$spk\",\"amount\":\$value}]")
[[ \$(jq -r .complete <<<"\$signed") == true ]] || { echo "signing failed: \$signed" >&2; exit 1; }
cli sendrawtransaction "\$(jq -r .hex <<<"\$signed")"
EOF
chmod +x "$WORK/mine.sh" "$WORK/send.sh"

new_address() {
    # Random P2WPKH witness program; never funded before.
    cli decodescript "0014$(openssl rand -hex 20)" | jq -r .address
}

# --- electrs --------------------------------------------------------------------
TRANSPORTS=("tcp://127.0.0.1:$TCP_PORT")
ELECTRS_CMD=("$ELECTRS" --network regtest
    --daemon-rpc-addr "127.0.0.1:$RPC_PORT"
    --daemon-dir "$WORK/bitcoin"
    --db-dir "$WORK/db"
    --electrum-rpc-addr "127.0.0.1:$TCP_PORT"
    --monitoring-addr "127.0.0.1:$MON_PORT"
    --wait-duration-secs "${ELECTRS_WAIT_SECS:-1}")
if [[ $ELECTRS_PUBLIC == 1 ]]; then
    openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes -days 7 \
        -subj /CN=localhost -addext "subjectAltName=DNS:localhost,IP:127.0.0.1" \
        -keyout "$WORK/key.pem" -out "$WORK/cert.pem" 2>/dev/null
    ELECTRS_CMD+=(--electrum-ssl-addr "127.0.0.1:$SSL_PORT"
        --electrum-ws-addr "127.0.0.1:$WS_PORT"
        --electrum-wss-addr "127.0.0.1:$WSS_PORT"
        --tls-cert-file "$WORK/cert.pem"
        --tls-key-file "$WORK/key.pem")
    TRANSPORTS+=("ssl://127.0.0.1:$SSL_PORT" "ws://127.0.0.1:$WS_PORT" "wss://127.0.0.1:$WSS_PORT")
fi
if [[ -n ${ELECTRS_ARGS:-} ]]; then
    read -r -a extra <<<"$ELECTRS_ARGS"
    ELECTRS_CMD+=("${extra[@]}")
fi

log "starting electrs: ${ELECTRS_CMD[*]}"
"${ELECTRS_CMD[@]}" >"$WORK/electrs.log" 2>&1 &
ELECTRS_PID=$!

# Ready when headers.subscribe reports bitcoind's tip.
electrum_height() {
    python3 - "$TCP_PORT" <<'EOF' 2>/dev/null
import json, socket, sys
s = socket.create_connection(("127.0.0.1", int(sys.argv[1])), timeout=2)
s.sendall(b'{"id":1,"method":"server.version","params":["e2e","1.4"]}\n'
          b'{"id":2,"method":"blockchain.headers.subscribe","params":[]}\n')
f = s.makefile()
for line in f:
    msg = json.loads(line)
    if msg.get("id") == 2:
        print(msg["result"]["height"])
        break
EOF
}

TIP=$(cli getblockcount)
for _ in $(seq 120); do
    if ! kill -0 "$ELECTRS_PID" 2>/dev/null; then
        echo "electrs exited early:" >&2
        tail -n 30 "$WORK/electrs.log" >&2
        exit 1
    fi
    [[ $(electrum_height || true) == "$TIP" ]] && break
    sleep 1
done
[[ $(electrum_height || true) == "$TIP" ]] || { echo "electrs did not sync to $TIP" >&2; tail -n 30 "$WORK/electrs.log" >&2; exit 1; }
log "electrs synced to height $TIP"

# --- checks ---------------------------------------------------------------------
declare -A RESULT
OVERALL=0
for url in "${TRANSPORTS[@]}"; do
    scheme=${url%%://*}
    log "checking $url"
    if "$ELECTRUM_BENCH" check --server "$url" --insecure --network regtest \
        --address "$MINING_ADDR" --watch-address "$(new_address)" \
        --send-cmd "$WORK/send.sh" --mine-cmd "$WORK/mine.sh" \
        --timeout 30 --notify-timeout "${NOTIFY_TIMEOUT:-60}"; then
        RESULT[$scheme]=PASS
    else
        RESULT[$scheme]=FAIL
        OVERALL=1
    fi
done

echo
echo "== e2e summary ($(basename "$ELECTRS"), public=$ELECTRS_PUBLIC)"
for url in "${TRANSPORTS[@]}"; do
    scheme=${url%%://*}
    printf '%-4s %s\n' "${RESULT[$scheme]}" "$url"
done
if ! kill -0 "$ELECTRS_PID" 2>/dev/null; then
    echo "FAIL electrs is no longer running"
    OVERALL=1
fi
if [[ $OVERALL == 0 ]]; then
    echo "PASS all transports"
    FAILED=0
else
    echo "FAIL"
fi
exit "$OVERALL"
