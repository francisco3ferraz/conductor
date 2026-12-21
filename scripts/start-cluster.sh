#!/bin/bash
# Start a local cluster of 3 masters and 2 workers with the staging profile:
# mTLS on every gRPC and Raft link, verified against a CA generated here, and
# JWT auth on the masters with a random secret. Runs until Ctrl+C, then stops
# the processes it started. Everything lives in .cluster/.
set -euo pipefail

cd "$(dirname "$0")/.."
STATE=.cluster
CERTS=$STATE/certs
BIN=$STATE/bin

log() { echo "[$(date +%H:%M:%S)] $*"; }

PIDS=()
cleanup() {
    if [ ${#PIDS[@]} -gt 0 ]; then
        log "Stopping ${#PIDS[@]} processes"
        kill "${PIDS[@]}" 2>/dev/null || true
        wait "${PIDS[@]}" 2>/dev/null || true
    fi
}
trap cleanup EXIT

# cert NAME: a key and certificate for NAME, signed by the local CA, valid
# for localhost as both server and client.
cert() {
    openssl genpkey -algorithm EC -pkeyopt ec_paramgen_curve:P-256 -out "$CERTS/$1.key" 2>/dev/null
    openssl req -new -key "$CERTS/$1.key" -subj "/CN=$1" -out "$CERTS/$1.csr"
    openssl x509 -req -in "$CERTS/$1.csr" -CA "$CERTS/ca.crt" -CAkey "$CERTS/ca.key" -CAcreateserial \
        -days 30 -out "$CERTS/$1.crt" 2>/dev/null \
        -extfile <(printf 'subjectAltName=DNS:localhost,IP:127.0.0.1\nkeyUsage=critical,digitalSignature\nextendedKeyUsage=serverAuth,clientAuth\n')
    rm "$CERTS/$1.csr"
}

# wait_ready NAME URL: wait until URL answers 200, or fail with NAME's log.
wait_ready() {
    for _ in $(seq 1 60); do
        if curl -sf "$2" >/dev/null; then
            return
        fi
        sleep 0.5
    done
    echo "$1 did not become ready; last lines of $STATE/logs/$1.log:" >&2
    tail -n 20 "$STATE/logs/$1.log" >&2
    exit 1
}

# use_cert NAME: make processes started from here on use NAME's certificate.
use_cert() {
    export SECURITY_TLS_CERT_FILE="$CERTS/$1.crt" SECURITY_TLS_KEY_FILE="$CERTS/$1.key"
    export SECURITY_RAFT_TLS_CERT_FILE="$CERTS/$1.crt" SECURITY_RAFT_TLS_KEY_FILE="$CERTS/$1.key"
}

rm -rf "$STATE"
mkdir -p "$CERTS" "$BIN" "$STATE/logs" "$STATE/data"

log "Building binaries"
for cmd in master worker client gen_token; do
    go build -o "$BIN/$cmd" "./cmd/$cmd"
done

log "Generating a CA and certificates in $CERTS"
openssl genpkey -algorithm EC -pkeyopt ec_paramgen_curve:P-256 -out "$CERTS/ca.key" 2>/dev/null
openssl req -x509 -new -key "$CERTS/ca.key" -subj "/CN=conductor local CA" -days 30 -out "$CERTS/ca.crt" \
    -addext "basicConstraints=critical,CA:TRUE" -addext "keyUsage=critical,keyCertSign"
for name in master-1 master-2 master-3 worker-1 worker-2 client; do
    cert "$name"
done

export CONDUCTOR_PROFILE=staging
JWT_SECRET_KEY=$(openssl rand -hex 32)
export JWT_SECRET_KEY
export LOG_OUTPUT=stdout
export SECURITY_TLS_CA_FILE="$CERTS/ca.crt" SECURITY_RAFT_TLS_CA_FILE="$CERTS/ca.crt"
export SECURITY_TLS_SERVER_NAME=localhost

MASTERS="localhost:9101,localhost:9102,localhost:9103"
for i in 1 2 3; do
    name=master-$i
    log "Starting $name"
    (
        use_cert "$name"
        export NODE_ID=$name BIND_ADDR=localhost:710$i GRPC_MASTER_PORT=910$i HTTP_PORT=810$i METRICS_PORT=211$i
        export RAFT_DIR="$STATE/data/$name/raft" DATA_DIR="$STATE/data/$name/data"
        # The first master starts the cluster; the others join it.
        if [ "$i" -eq 1 ]; then
            export BOOTSTRAP=true JOIN_ADDR=
        else
            export BOOTSTRAP=false JOIN_ADDR=localhost:9101
        fi
        exec "$BIN/master"
    ) >"$STATE/logs/$name.log" 2>&1 &
    PIDS+=($!)
    wait_ready "$name" "http://localhost:810$i/ready"
done

for i in 1 2; do
    name=worker-$i
    log "Starting $name"
    (
        use_cert "$name"
        export WORKER_ID=$name MASTER_ADDRS=$MASTERS GRPC_WORKER_PORT=920$i WORKER_HTTP_PORT=820$i
        exec "$BIN/worker"
    ) >"$STATE/logs/$name.log" 2>&1 &
    PIDS+=($!)
    wait_ready "$name" "http://localhost:820$i/ready"
done

TOKEN=$("$BIN/gen_token" -user "${USER:-local}")
CLIENT="$BIN/client -addr localhost:9102 -ca-cert $CERTS/ca.crt -cert $CERTS/client.crt -key $CERTS/client.key -token $TOKEN"
echo "$CLIENT" >"$STATE/client"

log "Cluster is up: masters on $MASTERS, workers on localhost:9201,9202. Logs in $STATE/logs."
log "Submit a job through master-2, which forwards it to the leader while it follows:"
echo "  \$(cat $STATE/client) -action submit -type image_processing"
log "Press Ctrl+C to stop."
wait
