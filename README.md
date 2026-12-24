# Conductor

Conductor is a webhook delivery service in Go: once it has accepted a webhook, it keeps sending it until the receiver answers with a 2xx or the attempts run out, even if the machine sending it dies.

The demo starts 3 masters and 2 workers, sends 300 webhooks to a receiver that fails 3 in 10 of them at first, and runs `kill -9` on the leading master and then on a worker that is waiting for the receiver:

```
$ make demo
[02:51:55] Starting 3 masters, 2 workers and a receiver
[02:52:01] Submitting 300 webhooks; the receiver fails 3 in 10 at first and takes 2 s for 1 in 10
[02:52:03] kill -9 master-1, the leader
[02:52:06] kill -9 worker-2, which is waiting for the receiver's answer
[02:52:08] All submitted; waiting for the cluster to finish

Accepted                 300
Delivered at least once  300
Delivered more than once 0
Dead-lettered            0
Missing                  0

The receiver answered 300 requests with a 200 and 120 with a 503, dropped 30,
and 5 were cut off when the worker died.
10 submissions failed and were tried again. Webhooks that arrived under a second ID because
only the reply was lost: 0.
```

It needs Go 1.25.6 or later, openssl and curl, and took 23 to 27 seconds here once the Go build cache was filled. It compares the IDs the cluster returned with the IDs the receiver answered with a 200, and fails if any is missing. A webhook in the dead-letter queue counts as missing.

## How it works

```mermaid
flowchart LR
    client -->|submit| masters
    subgraph masters["3 masters"]
        leader <-->|Raft| f1[follower]
        leader <-->|Raft| f2[follower]
    end
    leader -->|push| w1[worker]
    leader -->|push| w2[worker]
    w1 -->|signed POST| receiver
    w2 -->|signed POST| receiver
```

A webhook to deliver is called a job. A client can submit it to any master, and gets an ID back once a majority of the masters have stored it. The leader pushes each job to the worker with the fewest, and the worker makes one POST of at most 10 s. A 2xx completes the job. After any other answer, or none, the job waits 5 s, then twice as long after each failure, up to 1 h, plus up to a fifth at random. After 8 failed attempts, about 10 minutes, it moves to a dead-letter queue until someone retries it.

- **If the leader dies,** the other two masters elect a new one, which has every accepted job in its copy of the log. Submissions fail until then, about 2 to 4 seconds in the demo.
- **If a worker dies,** the leader misses its heartbeats for 10 s, removes it and gives its jobs to the others. Each of those jobs loses one attempt.
- **If a job crashes the leader's scheduler,** the leader first moves that job to the dead-letter queue, so that the next leader does not crash on it too.

### What a receiver must do

- **Drop duplicates.** Delivery is at least once: if a worker dies after the receiver answered but before the result is recorded, the webhook is sent again. The `webhook-id` header is the same in every attempt, so store the IDs you have handled and answer a repeated one with a 2xx.
- **Expect a second ID after a lost reply.** If a client's submission fails, the job may exist anyway, and submitting again makes another one with its own ID. If that matters, put an ID of your own in the body.
- **Check the signature.** Requests are signed as [Standard Webhooks](https://github.com/standard-webhooks/standard-webhooks) specifies, so its libraries work. By hand: `webhook-signature` must be `v1,` plus the base64 HMAC-SHA256 of `<webhook-id>.<webhook-timestamp>.<body>`, keyed with the base64-decoded part of the secret after `whsec_`. [`cmd/receiver`](cmd/receiver/main.go) does this. Refuse old timestamps too if a replayed request could do harm.

## Run it

`make cluster` starts the demo's cluster and keeps it running until Ctrl+C, with mTLS on every link between nodes and random secrets. In another terminal:

```sh
$(cat .cluster/client) -url http://localhost:8000/hook -body '{"hello":"world"}'
$(cat .cluster/client) -action status -job <job-id>
$(cat .cluster/client) -action list-dlq
$(cat .cluster/client) -action retry-dlq -job <job-id>
```

`.cluster/logs/receiver.log` shows what arrived. Post to `/fail`, `/drop` or `/slow` instead of `/hook` to see retries. The other actions are `list` and `cancel`, and `-priority` sends a webhook before others that are due.

For one master and one worker without TLS or token checks:

```sh
export JWT_SECRET_KEY=dev-secret WEBHOOK_SECRET=whsec_Y29uZHVjdG9yLWRldmVsb3BtZW50LXNlY3JldA==   # in terminals 1 to 3
go run ./cmd/receiver     # terminal 1
make run-master           # terminal 2
make run-worker           # terminal 3
./bin/client -url http://localhost:8000/hook -body '{"hello":"world"}'    # terminal 4
```

## Configure it

`CONDUCTOR_PROFILE` is `development` (the default) or `production`. Environment variables override `config/dev.yaml` or `config/prod.yaml`, which override the defaults in [`internal/config/config.go`](internal/config/config.go), where every setting is listed. Run the binaries from the repository root, because they look for `config/` in the working directory.

Webhooks are accepted only for the receivers listed in the file, which must be the same on every node:

```yaml
webhook:
  receivers:
    - host: hooks.example.com:8443         # as in the URL, with its port if it names one
      secret_env: HOOKS_EXAMPLE_SECRET     # the variable each worker reads the secret from
```

`echo whsec_$(openssl rand -base64 32)` makes a secret. To run across machines, replace the placeholder hosts in `prod.yaml` and set:

| Node | Variables |
| --- | --- |
| Every node | `CONDUCTOR_PROFILE=production`, and `JWT_SECRET_KEY`, the same everywhere |
| Master | `NODE_ID`, `ADVERTISE_HOST` (where other nodes reach it), and `JOIN_ADDR` (the leader's gRPC address, port 9000 by default) or, on the first master of a new cluster, `BOOTSTRAP=true` |
| Worker | `WORKER_ID`, `WORKER_ADVERTISE_HOST`, `MASTER_ADDRS` (every master, comma-separated) and the `secret_env` of every receiver |

Certificates are read from `/etc/conductor/certs`. Every node's gRPC certificate must be valid for `SECURITY_TLS_SERVER_NAME`, and a master's Raft certificate for its `ADVERTISE_HOST`. The Raft port accepts any certificate from the CA in `SECURITY_RAFT_TLS_CA_FILE`, so give clients theirs from another one.

Clients of a production cluster need a token, which `go run ./cmd/gentoken` prints when run with the masters' environment and config. Masters serve `/health` and `/ready` on port 8080 and Prometheus metrics on port 9090. Workers serve `/health` and `/ready` on port 8081. A node does not start if one of its ports is taken; `HTTP_PORT`, `METRICS_PORT` and `WORKER_HTTP_PORT` choose others.

## Test it

- `make test` runs everything with the race detector, `make test-short` leaves out the end-to-end tests, and `make check` runs gofmt, go vet and staticcheck. CI runs `check`, `test-short` and `test-e2e`.
- The end-to-end tests in [`test/`](test) run the real binaries as separate processes. They kill the leader, a worker, and every master at once; suspend a worker; stop one in the middle of a request; make every scheduler panic on one job; and check mTLS and retries.

## Load test

`make load-test` needs [k6](https://k6.io). For each rate it starts a new cluster of 3 masters and 2 workers, submits small webhooks at that rate for 30 s whether or not Conductor keeps up, and times them until the leader accepts them and until they reach a receiver that answers at once. It fails if an accepted webhook does not arrive. With everything on one laptop (Ryzen 5 5600H, NVMe disk, ext4, plugged in, `balanced` power profile):

| Sent per second | Refused | Accepted in, p50 / p99 | Delivered per second | Delivered in, p50 / p99 |
| --- | --- | --- | --- | --- |
| 100 | 0 | 3 / 8 ms | 100 | 7 / 14 ms |
| 200 | 0 | 8 / 63 ms | 200 | 19 / 146 ms |
| 400 | 0 | 13 / 108 ms | 400 | 35 / 286 ms |
| 800 | 8,000 of 24,001 | 14 / 131 ms | 502 | 0.9 / 13.0 s |

It kept up with 400 per second. At 800, webhooks waited in the queue, and once 2,500 did, new ones were refused.

- **The disk was the first limit.** When the leader assigned one job at a time and waited for the disk each time, the same test stopped at about 180 per second. Now up to 16 assignments [share a disk write](docs/adr/0018-assign-jobs-in-groups.md).
- **The number of jobs kept is the next one.** At 800, deliveries fell from about 800 per second to 140 during the 30 s, and recovered as soon as the submissions stopped. The leader copies its list of all jobs for every submission and every pass, and finished ones stay on it for 24 h. So expect less than these figures from a cluster that has run for long.

## Design decisions

The records in [`docs/adr`](docs/adr) are a few sentences each. The ones to start with:

- [Every assignment of a job has a number](docs/adr/0004-number-every-assignment.md), so a late result cannot end a newer attempt.
- [Write to Raft before telling the worker](docs/adr/0005-write-to-raft-before-telling-the-worker.md), so the next leader knows which worker may have a job.
- [Every log entry is deterministic and complete](docs/adr/0007-keep-log-entries-deterministic-and-complete.md), so the leader can die after any of them.
- [A panic crashes the master and sets the job aside](docs/adr/0015-crash-when-the-scheduler-panics.md), instead of leaving a leader that looks healthy and does nothing.

## Limitations

- Webhooks can arrive twice and in any order.
- The cluster survives the loss of one master out of three. With two down it accepts and sends nothing new until one is back, and nothing in Conductor restarts a node.
- The demo kills processes on one machine. It does not test lost disks or network partitions.
- Every master keeps every job in memory, so 10,000 pending webhooks at the 256 KB limit take about 2.5 GB on each. Completed and cancelled jobs lose their body at once and are deleted after 24 h. Dead-lettered ones keep it and are never deleted.
- With 10,000 jobs pending, waiting retries included, or with no worker registered, submissions are refused. So are those for a receiver that has 2,500 pending, which keeps one that is down from blocking the others.
- One leader assigns all jobs, and gets slower the more jobs it keeps, finished ones included. The [load test](#load-test) kept up with 400 per second for 30 s.
- A worker that hangs instead of dying can hold up all assignments until the leader gives up on one push: 5 s in development, 10 s in production.
- Low-priority webhooks can wait forever while higher-priority ones fill the workers.
- All nodes share one JWT secret, so any of them can act as any other. A client can read and cancel every job.

## Layout

| Folder | What |
| --- | --- |
| `cmd/` | `master`, `worker`, the CLI `client`, `gentoken`, and `receiver` to try Conductor out with |
| `internal/consensus` | Raft node, state machine and snapshots |
| `internal/scheduler` | Assignment, retries, worker removal and leadership takeover |
| `internal/master`, `internal/worker` | The gRPC servers of the two kinds of node, and the code that signs and sends webhooks |
| `internal/` (rest) | Job states, configuration, TLS and tokens, metrics, connection pool and the Go client |
| `api/proto` | The gRPC API |
| `config/`, `scripts/` | The two profiles, and the demo, load test and local cluster scripts |
| `test/`, `docs/adr/` | End-to-end tests and design decisions |
