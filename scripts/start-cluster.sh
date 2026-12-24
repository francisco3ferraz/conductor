#!/bin/bash
# Start a local cluster of 3 masters and 2 workers with the production profile,
# and a receiver to send webhooks to: mTLS on every gRPC and Raft link, verified
# against a CA generated here, JWT auth on the masters and signed webhooks, both
# with random secrets. Runs until Ctrl+C, then stops the processes it started.
# Everything lives in .cluster/, where the nodes run with a config of their own.
set -euo pipefail

cd "$(dirname "$0")/.."
STATE=.cluster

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
    openssl genpkey -algorithm EC -pkeyopt ec_paramgen_curve:P-256 -out "certs/$1.key" 2>/dev/null
    openssl req -new -key "certs/$1.key" -subj "/CN=$1" -out "certs/$1.csr"
    openssl x509 -req -in "certs/$1.csr" -CA certs/ca.crt -CAkey certs/ca.key -CAcreateserial \
        -days 30 -out "certs/$1.crt" 2>/dev/null \
        -extfile <(printf 'subjectAltName=DNS:localhost,IP:127.0.0.1\nkeyUsage=critical,digitalSignature\nextendedKeyUsage=serverAuth,clientAuth\n')
    rm "certs/$1.csr"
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
    tail -n 20 "logs/$1.log" >&2
    exit 1
}

# use_cert NAME: make processes started from here on use NAME's certificate.
use_cert() {
    export SECURITY_TLS_CERT_FILE="certs/$1.crt" SECURITY_TLS_KEY_FILE="certs/$1.key"
    export SECURITY_RAFT_TLS_CERT_FILE="certs/$1.crt" SECURITY_RAFT_TLS_KEY_FILE="certs/$1.key"
}

rm -rf "$STATE"
mkdir -p "$STATE"/{bin,certs,config,data,logs}

log "Building binaries"
for cmd in master worker client gentoken receiver; do
    go build -o "$STATE/bin/$cmd" "./cmd/$cmd"
done

cd "$STATE"
cat >config/prod.yaml <<EOF
worker:
  max_concurrent_jobs: 20
log:
  level: info
security:
  tls:
    server_name: localhost
  jwt:
    issuer: conductor-local
webhook:
  receivers:
    - host: localhost:8000
      secret_env: WEBHOOK_SECRET
EOF

log "Generating a CA and certificates in $STATE/certs"
openssl genpkey -algorithm EC -pkeyopt ec_paramgen_curve:P-256 -out certs/ca.key 2>/dev/null
openssl req -x509 -new -key certs/ca.key -subj "/CN=conductor local CA" -days 30 -out certs/ca.crt \
    -addext "basicConstraints=critical,CA:TRUE" -addext "keyUsage=critical,keyCertSign"
for name in master-1 master-2 master-3 worker-1 worker-2 client; do
    cert "$name"
done

log "Starting receiver"
WEBHOOK_SECRET=whsec_$(openssl rand -base64 32)
export WEBHOOK_SECRET
bin/receiver >logs/receiver.log 2>&1 &
PIDS+=($!)
wait_ready receiver http://localhost:8000/ready

export CONDUCTOR_PROFILE=production
JWT_SECRET_KEY=$(openssl rand -hex 32)
export JWT_SECRET_KEY
export SECURITY_TLS_CA_FILE=certs/ca.crt SECURITY_RAFT_TLS_CA_FILE=certs/ca.crt

MASTERS="localhost:9101,localhost:9102,localhost:9103"
for i in 1 2 3; do
    name=master-$i
    log "Starting $name"
    (
        use_cert "$name"
        export NODE_ID=$name BIND_ADDR=localhost:710$i GRPC_MASTER_PORT=910$i HTTP_PORT=810$i METRICS_PORT=211$i
        export RAFT_DIR="data/$name"
        if [ "$i" -eq 1 ]; then
            export BOOTSTRAP=true
        else
            export JOIN_ADDR=localhost:9101
        fi
        exec bin/master
    ) >"logs/$name.log" 2>&1 &
    PIDS+=($!)
    echo $! >"data/$name.pid"
    wait_ready "$name" "http://localhost:810$i/ready"
done

for i in 1 2; do
    name=worker-$i
    log "Starting $name"
    (
        use_cert "$name"
        export WORKER_ID=$name WORKER_ADVERTISE_HOST=localhost MASTER_ADDRS=$MASTERS GRPC_WORKER_PORT=920$i WORKER_HTTP_PORT=820$i
        exec bin/worker
    ) >"logs/$name.log" 2>&1 &
    PIDS+=($!)
    echo $! >"data/$name.pid"
    wait_ready "$name" "http://localhost:820$i/ready"
done

TOKEN=$(bin/gentoken -user "${USER:-local}")
CERTS=$STATE/certs
echo "$STATE/bin/client -addr localhost:9102 -ca-cert $CERTS/ca.crt -cert $CERTS/client.crt -key $CERTS/client.key -token $TOKEN" >client

log "Cluster is up: masters on $MASTERS, workers on localhost:9201,9202, receiver on localhost:8000. Logs in $STATE/logs."
log "Submit a webhook through master-2, which forwards it to the leader while it follows:"
echo "  \$(cat $STATE/client) -url http://localhost:8000/hook -body '{\"hello\":\"world\"}'"
log "Webhooks the receiver gets are in $STATE/logs/receiver.log. Press Ctrl+C to stop."
wait 2>/dev/null # bash would report each node someone kills
