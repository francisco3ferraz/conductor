#!/bin/bash
# Send 300 webhooks through a local cluster, kill the leader and a worker on the
# way, and compare the job IDs the cluster accepted with those the receiver
# answered with a 200. Fails if an accepted webhook was never delivered, and one
# in the dead-letter queue counts as not delivered.
set -euo pipefail

cd "$(dirname "$0")/.."
STATE=.cluster
WEBHOOKS=300
TIME_LIMIT=120

log() { echo "[$(date +%H:%M:%S)] $*"; }

cleanup() {
    log "Stopping the cluster"
    kill "$CLUSTER" 2>/dev/null || true
    wait 2>/dev/null || true
}

# pause SECONDS: sleep, or give up once the demo has run for too long.
pause() {
    if [ "$SECONDS" -gt "$TIME_LIMIT" ]; then
        log "Gave up after $TIME_LIMIT s; see $STATE/logs" >&2
        exit 1
    fi
    sleep "$1"
}

MASTER=1 # the one the client calls
client() { $CLIENT -addr "localhost:910$MASTER" "$@" 2>>"$STATE/logs/client.log"; }

# submit URL BODY: submit until a master returns a job ID, trying the next master
# after each failure. If only the reply was lost, this makes a second job.
submit() {
    local reply
    until reply=$(client -url "$1" -body "$2"); do
        FAILED_SUBMISSIONS=$((FAILED_SUBMISSIONS + 1))
        MASTER=$((MASTER % 3 + 1))
        pause 0.2
    done
    JOB=${reply#Job submitted: }
    echo "$JOB" >>"$STATE/accepted"
}

kill_leader() {
    local i
    for i in 1 2 3; do
        if curl -sf "localhost:810$i/cluster/status" | grep -q '"state":"Leader"'; then
            log "kill -9 master-$i, the leader"
            kill -9 "$(cat "$STATE/data/master-$i.pid")"
            return
        fi
    done
    log "No leader to kill" >&2
    return 1
}

# kill_worker_of JOB: kill the worker that is sending JOB, a slow webhook.
kill_worker_of() {
    local worker
    until worker=$(client -action status -job "$1" | sed -n 's/^Assigned to: //p') && [ -n "$worker" ]; do
        pause 0.1
    done
    sleep 0.2 # the assignment is recorded just before the worker gets the job
    log "kill -9 $worker, which is waiting for the receiver's answer"
    kill -9 "$(cat "$STATE/data/$worker.pid")"
}

# answers OUTCOME: the IDs of the requests that ended so at the receiver.
answers() { awk -v outcome="$1" '$3 == outcome { print $4 }' "$STATE/logs/receiver.log" | sort; }

rm -f "$STATE/client"
log "Starting 3 masters, 2 workers and a receiver"
SCHEDULER_FIRST_RETRY_WAIT=1s ./scripts/start-cluster.sh >/dev/null &
CLUSTER=$!
trap cleanup EXIT
until [ -s "$STATE/client" ]; do
    kill -0 "$CLUSTER" 2>/dev/null || { log "The cluster did not start" >&2; exit 1; }
    pause 0.2
done
CLIENT=$(cat "$STATE/client")

log "Submitting $WEBHOOKS webhooks; the receiver fails 3 in 10 at first and takes 2 s for 1 in 10"
FAILED_SUBMISSIONS=0
for n in $(seq "$WEBHOOKS"); do
    case $((n % 10)) in
        1 | 2) path=fail ;;
        3) path=drop ;;
        4) path=slow ;;
        *) path=hook ;;
    esac
    submit "http://localhost:8000/$path" "{\"n\":$n}"
    case $n in
        100)
            kill_leader & # while the next webhooks are submitted
            KILLER=$!
            ;;
        204) kill_worker_of "$JOB" ;;
    esac
done
wait "$KILLER"

log "All submitted; waiting for the cluster to finish"
until jobs=$(client -action list -limit 1000) && ! grep -Eq ' (pending|assigned) ' <<<"$jobs"; do
    pause 0.5
done
dead=$(client -action list-dlq | sed -n 's/^Showing .* of \([0-9]*\) dead-lettered.*/\1/p')

sort "$STATE/accepted" >"$STATE/accepted.sorted"
answers 200 >"$STATE/delivered"
missing=$(comm -23 "$STATE/accepted.sorted" <(uniq "$STATE/delivered") | wc -l)

cat <<EOF

Accepted                 $(wc -l <"$STATE/accepted")
Delivered at least once  $(comm -12 "$STATE/accepted.sorted" <(uniq "$STATE/delivered") | wc -l)
Delivered more than once $(uniq -d "$STATE/delivered" | wc -l)
Dead-lettered            $dead
Missing                  $missing

The receiver answered $(answers 200 | wc -l) requests with a 200 and $(answers 503 | wc -l) with a 503, dropped $(answers dropped | wc -l),
and $(answers cut-off | wc -l) were cut off when the worker died.
$FAILED_SUBMISSIONS submissions failed and were tried again. Webhooks that arrived under a second ID because
only the reply was lost: $(comm -13 "$STATE/accepted.sorted" <(uniq "$STATE/delivered") | wc -l).

EOF
[ "$missing" -eq 0 ]
