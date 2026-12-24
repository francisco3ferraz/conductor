#!/bin/bash
# Usage: load-test.sh RATE...
# Submit webhooks with k6 at each RATE per second for DURATION seconds, and print
# how long submissions and deliveries took. Each rate gets a new local cluster,
# and a receiver that answers at once.
set -euo pipefail

cd "$(dirname "$0")/.."
STATE=.cluster
DURATION=${DURATION:-30}

cleanup() {
    kill "$CLUSTER" 2>/dev/null || true
    wait 2>/dev/null || true
}

# deliveries: when each webhook first arrived and how long after it was sent,
# both in milliseconds.
deliveries() {
    awk '$3 == 200 && !seen[$4]++ {
        split($2, second, ".")
        time = $1 " " second[1]
        gsub("[/:]", " ", time)
        arrived = mktime(time) * 1000 + second[2] / 1000
        sent = $0
        sub(/.*"sent":/, "", sent)
        printf "%.0f %.0f\n", arrived, arrived - int(sent)
    }' "$STATE/logs/receiver.log"
}

# percentile P: the Pth percentile of the delivery times.
percentile() {
    cut -d' ' -f2 "$STATE/deliveries" | sort -n | awk -v p="$1" '{ t[NR] = $1 } END { print t[int((NR * p + 99) / 100)] }'
}

printf '%7s %9s %8s %9s %11s %11s %10s %12s %12s\n' \
    'sent/s' accepted refused 'not sent' 'accept p50' 'accept p99' 'deliv./s' 'deliver p50' 'deliver p99'
for rate in "$@"; do
    rm -f "$STATE/client"
    ./scripts/start-cluster.sh >/dev/null &
    CLUSTER=$!
    trap cleanup EXIT
    until [ -s "$STATE/client" ]; do
        kill -0 "$CLUSTER" 2>/dev/null || { echo "The cluster did not start" >&2; exit 1; }
        sleep 0.2
    done
    client=$(cat "$STATE/client")

    k6 run --quiet -e RATE="$rate" -e DURATION="${DURATION}s" -e TOKEN="${client##* }" \
        scripts/load-test.js >"$STATE/summary" 2>"$STATE/logs/k6.log" ||
        { echo "k6 failed; see $STATE/logs/k6.log" >&2; exit 1; }
    read -r accepted refused not_sent accept50 accept99 <"$STATE/summary"

    # Not with the client: a list of this many jobs does not fit in a gRPC message.
    until metrics=$(curl -sf localhost:2111/metrics) &&
        grep -qx 'conductor_job_queue_size 0' <<<"$metrics" && grep -qx 'conductor_jobs_assigned 0' <<<"$metrics"; do
        sleep 1
    done
    cleanup

    deliveries >"$STATE/deliveries"
    delivered=$(wc -l <"$STATE/deliveries")
    [ "$delivered" -ge "$accepted" ] || { echo "Accepted $accepted webhooks, delivered $delivered" >&2; exit 1; }
    per_second=$(awk 'NR == 1 { first = $1 } { last = $1 } END { printf "%.0f", (NR - 1) * 1000 / (last - first) }' "$STATE/deliveries")
    printf '%7s %9s %8s %9s %8s ms %8s ms %10s %9s ms %9s ms\n' \
        "$rate" "$accepted" "$refused" "$not_sent" "$accept50" "$accept99" "$per_second" "$(percentile 50)" "$(percentile 99)"
done
