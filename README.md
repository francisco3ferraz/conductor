# Conductor

A webhook delivery service in Go. You submit a URL and a JSON body, and Conductor posts the body to the URL, trying again if that fails. Three masters replicate every webhook with Raft, and the leader pushes each one to a worker, which sends it. Unless it is cancelled, an accepted webhook is delivered at least once or ends up in a dead-letter queue, even if the leader or the worker sending it dies. Inside Conductor, a webhook to deliver is called a job.

- **Delivery.** An attempt is one POST of at most 10 s. A 2xx answer completes the job. Anything else fails the attempt, redirects included, and so does no answer. The job keeps the answer's status code but not its body.
- **Receivers.** Masters accept webhooks only for the hosts listed in `webhook.receivers`, with a JSON body of at most 256 KB, and refuse any other at submission. Each request is signed as [Standard Webhooks](https://github.com/standard-webhooks/standard-webhooks) specifies, with that receiver's own secret, and carries the job ID as `webhook-id`. The ID is the same in every attempt, so a receiver can drop duplicates.
- **Leader failover.** Masters replicate jobs and workers through hashicorp/raft: the log is kept in BoltDB, and the state machine is in memory with snapshots on disk. Any master accepts a client's job request (submit, status, list, cancel and the dead-letter calls) and forwards it to the leader, so reads are never stale; with no leader the call fails as `Unavailable`. A new leader catches up on the log, takes over the replicated worker list, and announces its gRPC address, so followers and workers find it. If a job makes the leader's scheduler panic, the leader moves it to the dead-letter queue and crashes, so the next leader does not panic on it too.
- **Worker failover.** Workers send a heartbeat every 3 s. The leader drops a worker it hasn't heard from in 10 s and gives its jobs to other workers, which costs each job one attempt.
- **A job lifecycle that holds under failure.** A job moves from pending to assigned, then to completed, failed or cancelled. A cancelled or completed job is never reopened, and a failed one only on request. Each assignment gets a new attempt number, and the state machine refuses a result from any attempt but the current one. A worker never runs two attempts of a job at once, and the reply to its heartbeat names the attempts that are over, which it stops.
- **Retries.** After a failed attempt a job waits 5 s, and twice as long after each further one, up to 1 h (`scheduler.first_retry_wait` and `scheduler.max_retry_wait`). It may fail 8 times in all (`scheduler.max_attempts`), which takes about 10 minutes, unless its submission sets another number. Then it moves to a dead-letter queue, where it stays until someone [retries it](#retry-failed-webhooks). A job lost with its worker is due again at once, and so is one retried from the dead-letter queue, which gets all its attempts back.
- **Scheduling.** The leader assigns the jobs that are due, highest priority first and then the one due longest, each to the worker that holds the fewest jobs. It does so when a webhook is submitted and when a result frees a worker, and every 2 s for the retries that have become due.
- **Security.** With TLS on, as it is by default in production, every gRPC and Raft link uses mTLS, verified against the cluster's CA. Master APIs require a JWT (HS256) except in the development profile. A client token, which `gentoken` prints, cannot join a master, register a worker or report a result: those calls need a node token, which each node signs for itself, a new one for every call. Every profile refuses to start without `JWT_SECRET_KEY`.
- **Metrics.** Each master serves Prometheus metrics on `:9090/metrics`; workers have none. The job gauges read the replicated state, so every master reports the same ones. The counters and histograms start at zero in each process. The job ones count the log entries that process applied, so they can differ on a master that restarted, and the scheduling ones only move on the leader.

## Run it

This needs Go 1.25.6 or later, openssl and curl. A local cluster of 3 masters and 2 workers, with verified mTLS on every link and JWT auth with a random secret:

```sh
./scripts/start-cluster.sh
```

It writes a CA, certificates, data and logs to `.cluster/`, and prints a client command with the certificates and a token filled in. Ctrl+C stops it. To submit a job through a follower, which forwards it to the leader:

```sh
$(cat .cluster/client) -url http://localhost:8000/hook -body '{"hello":"world"}'
$(cat .cluster/client) -action status -job <job-id>
```

The script also starts `cmd/receiver`, which answers every request on `localhost:8000` with a 200 and prints it to `.cluster/logs/receiver.log`.

For one master and one worker in the development profile (no TLS, tokens not checked):

```sh
make build
go run ./cmd/receiver                                       # terminal 1

JWT_SECRET_KEY=dev-secret make run-master                   # terminal 2

export WEBHOOK_SECRET=whsec_$(openssl rand -base64 32)      # terminal 3
JWT_SECRET_KEY=dev-secret make run-worker

./bin/client -url http://localhost:8000/hook -body '{"hello":"world"}'    # terminal 4
```

## Retry failed webhooks

A webhook that failed all its attempts waits in the dead-letter queue. List the queue to see each job's last error and when it failed, and retry a job once its receiver is fixed:

```sh
$(cat .cluster/client) -action list-dlq
$(cat .cluster/client) -action retry-dlq -job <job-id>
```

With the development profile, use `./bin/client` instead of `$(cat .cluster/client)`. The list shows the 10 oldest jobs and says how many there are in all; `-limit 50` shows up to 50. `-action list` does the same for jobs in any status.

A job whose last error starts with `the scheduler panicked` crashed a master, whose log has the stack trace. Fix the bug before you retry it, or it will crash the leader again.

## Configure it

`CONDUCTOR_PROFILE` picks `development` (the default) or `production`. Environment variables override the profile's file (`config/dev.yaml` or `config/prod.yaml`), which overrides the defaults in `internal/config/config.go`. The file is looked up from the working directory, so run the binaries from the repository root. A node refuses to start when the file or a setting it needs is missing.

The receivers can only be set in the file, the same on every node:

```yaml
webhook:
  receivers:
    - host: hooks.example.com:8443         # as in the URL, with its port if it names one
      secret_env: HOOKS_EXAMPLE_SECRET     # the variable each worker reads the secret from
```

A secret is `whsec_` followed by 24 to 64 random bytes in base64; `echo whsec_$(openssl rand -base64 32)` makes one. The receiver needs it to check the signatures.

To run across machines, set these on each node. The host names in `prod.yaml` are placeholders.

| Node | Variables |
| --- | --- |
| Every node | `JWT_SECRET_KEY`, the same everywhere |
| Master | `NODE_ID`, `ADVERTISE_HOST` and `JOIN_ADDR` |
| Worker | `WORKER_ID`, `WORKER_ADVERTISE_HOST`, `MASTER_ADDRS` (every master, comma-separated) and the `secret_env` of every receiver |

- `ADVERTISE_HOST` and `WORKER_ADVERTISE_HOST` are the host other nodes reach this one at; the ports come from the existing port settings. A master can leave it out if `BIND_ADDR` names a specific host. With Raft TLS on, the master's Raft certificate must be valid for this host.
- With gRPC TLS on, every node's certificate must be valid for `SECURITY_TLS_SERVER_NAME`, the one name all nodes check each other against.
- `JOIN_ADDR` is the gRPC address (port 9000 by default) of the current leader. The first master of a new cluster sets `BOOTSTRAP=true` instead. A master that has already joined ignores it on restart.

## Test it

- `make test` runs everything with the race detector. `make test-short` skips the end-to-end tests, and `make test-e2e` runs only those.
- `make check` checks the formatting and runs go vet and staticcheck.
- `.github/workflows/ci.yml` runs `check`, `test-short` and `test-e2e` on every push and pull request.
- The end-to-end tests in `test/` build the real binaries and run them as separate processes, sending to a receiver in the test that checks every signature:
  - `TestLeaderFailover` kills the leader of a 3-master cluster. The webhook submitted just before the kill, and new ones submitted to either survivor, must all arrive.
  - `TestSchedulerPanicFailover` submits a webhook that makes every master's scheduler panic. Only the leader may crash. The webhook must end up in the dead-letter queue, and new ones submitted to either survivor must arrive.
  - `TestWorkerFailover` kills a worker while the receiver holds its request. The webhook must arrive again, with the same ID, from the other worker.
  - `TestFailedWebhookIsSentAgain` has the receiver fail a webhook twice. It must arrive exactly three times, with the same ID.
  - `TestDeadLetteredWebhookIsRetried` has the receiver fail every attempt. The webhook must be listed in the dead-letter queue with its last error, and arrive with the same ID once it is retried.
  - `TestStoppingWorkerDeliversItsResult` asks a worker to stop while the receiver holds its request. The job must complete there in its first attempt, and a webhook submitted meanwhile must go to the other worker.
  - `TestPausedWorkerGetsWorkAgain` suspends the only worker until the leader drops it. Once resumed, it must register again by itself and complete a new job.
  - `TestClusterRestart` kills every master and restarts them. A master that had joined must come back even though the node it joined through is down.
  - `TestClusterAcrossHosts` gives every node its own loopback address and has it listen on all interfaces. Jobs submitted to a follower must complete before and after the leader is killed.
  - `TestClusterWithMutualTLS` runs the cluster with mTLS on gRPC and Raft. A job submitted to a follower must complete, and masters, workers and the Raft port must refuse a caller without a CA-signed certificate.

## Limitations

- **Webhooks can arrive twice and in any order.** If a worker dies after the receiver got a request, or the answer is lost, the webhook is sent again.
- **A receiver that is down for more than about 10 minutes** exhausts the default attempts, and its webhooks stay in the dead-letter queue until someone retries them.
- **One shared JWT secret.** Nodes sign their own tokens with it, so any node holding it can act as any user or node. A client may read and cancel every job, not only its own.
- **The masters keep all job state in memory,** bodies included, so 10,000 pending webhooks of 256 KB take 2.5 GB on each. Completed and cancelled jobs are deleted after `scheduler.job_retention` (24 h by default), but dead-lettered jobs stay until someone retries them.
- **Low-priority webhooks can wait indefinitely** while enough higher-priority ones keep coming to fill the workers.
- **Submissions need a worker.** With no worker registered, or with 10,000 jobs pending, the cluster refuses new jobs. Jobs waiting for a retry count as pending, so one receiver that is down can use up the limit for all.

## Layout

| Folder | What |
| --- | --- |
| `cmd/master`, `cmd/worker` | The two node binaries, with their `/health` and `/ready` endpoints |
| `cmd/client`, `cmd/gentoken` | The CLI client, and a tool that prints a client token |
| `cmd/receiver` | A receiver that prints the webhooks it gets, to try Conductor out with |
| `internal/consensus` | Raft node, state machine, snapshots and the commands it applies |
| `internal/scheduler` | Assignment loop, worker health, leadership takeover |
| `internal/master` | The master's gRPC server, and forwarding to the leader |
| `internal/worker` | The worker's gRPC server, job queue, the executor that signs and sends webhooks, and its client for the masters |
| `internal/rpc` | Connection pool and interceptors that masters and workers share |
| `internal/job` | A job and the status changes it allows |
| `internal/security` | TLS certificates and JWT auth |
| `internal/config`, `internal/metrics` | Settings with their defaults and validation, and the Prometheus metrics |
| `api/proto`, `internal/client` | The gRPC API, and the Go client the CLI uses |
| `config/` | The development and production profiles |
| `test/` | End-to-end tests |
| `docs/adr/` | Design decisions and the reasons for them |
