# Conductor

A distributed job scheduler in Go. Three masters replicate every job and worker with Raft, so the cluster keeps scheduling when the leader dies. Workers run the jobs the leader pushes to them over gRPC and report the results back. A job survives losing the leader, or the worker running it.

- **Leader failover.** Masters replicate jobs and workers through hashicorp/raft: the log is kept in BoltDB, and the state machine is in memory with snapshots on disk. Any master accepts a client's job request (submit, status, list, cancel and the dead-letter calls) and forwards it to the leader, so reads are never stale; with no leader the call fails as `Unavailable`. A new leader catches up on the log, takes over the replicated worker list, and announces its gRPC address, so followers and workers find it.
- **Worker failover.** Workers send a heartbeat every 3 s. The leader drops a worker it hasn't heard from in 10 s and retries that worker's jobs on another worker.
- **A job lifecycle that holds under failure.** A job moves from pending to assigned, then running, then completed, failed or cancelled. Cancelled and finished jobs are never reopened. Jobs run at least once, so each assignment gets a new attempt number, and the state machine refuses a result from any attempt but the current one. A worker never runs two attempts of a job at once, and the reply to its heartbeat names the attempts that are over, which it stops. A job retries up to `scheduler.max_retries` times, and one that runs out of retries moves to a dead-letter queue (the `ListDLQ` and `RetryFromDLQ` RPCs). A job with a timeout is failed when it overruns.
- **Scheduling.** Pending jobs are assigned by priority, to the least-loaded worker by default (`round-robin` is the alternative). A worker's load counts the jobs it holds.
- **Security.** With TLS on, every gRPC and Raft link uses mTLS, verified against the cluster's CA. Master APIs require a JWT (HS256) except in the development profile, and every profile refuses to start without `JWT_SECRET_KEY`.
- **Metrics.** Prometheus on `:9090/metrics`. Job counts and gauges are derived from the replicated state, so every master reports the same numbers.

## Run it

Go 1.25+ and openssl. A local cluster of 3 masters and 2 workers, with verified mTLS on every link and JWT auth with a random secret:

```sh
./scripts/start-cluster.sh
```

It writes a CA, certificates, data and logs to `.cluster/`, and prints a client command with the certificates and a token filled in. Ctrl+C stops it. To submit a job through a follower, which forwards it to the leader:

```sh
$(cat .cluster/client) -action submit -type image_processing -payload cat.jpg
$(cat .cluster/client) -action status -job <job-id>
```

For one master and one worker in the development profile (no TLS, tokens not checked):

```sh
make build
export JWT_SECRET_KEY=dev-secret
make run-master    # terminal 1
make run-worker    # terminal 2
./bin/client -addr localhost:9000 -type image_processing -payload cat.jpg
```

## Configure it

`CONDUCTOR_PROFILE` picks `development` (the default), `staging` or `production`. Environment variables override `config/<profile>.yaml`, which overrides the defaults in `internal/config/config.go`. A node refuses to start when a setting it needs is missing.

To run across machines, set on each node:

| Node | Variables |
| --- | --- |
| Every node | `JWT_SECRET_KEY`, the same everywhere |
| Master | `NODE_ID`, `ADVERTISE_HOST` and `JOIN_ADDR` |
| Worker | `WORKER_ID`, `WORKER_ADVERTISE_HOST` and `MASTER_ADDRS` (every master, comma-separated) |

- `ADVERTISE_HOST` and `WORKER_ADVERTISE_HOST` are the host other nodes reach this one at; the ports come from the existing port settings. A master can leave it out if `BIND_ADDR` names a specific host. With Raft TLS on, the master's Raft certificate must be valid for this host.
- `JOIN_ADDR` is the gRPC address (port 9000) of the current leader. The first master of a new cluster sets `BOOTSTRAP=true` instead. A master that has already joined ignores it on restart.

## Test it

- `make test` runs everything with the race detector. `make test-short` skips the end-to-end tests.
- `make check` runs gofmt, go vet and staticcheck.
- The end-to-end tests in `test/` build the real binaries and run them as separate processes:
  - `TestLeaderFailover` kills the leader of a 3-master cluster. The job submitted just before the kill, and new jobs submitted to either survivor, must all complete.
  - `TestWorkerFailover` kills the worker running a job. The job must complete on the other worker.
  - `TestPausedWorkerGetsWorkAgain` suspends the only worker until the leader drops it. Once resumed, it must register again by itself and complete a new job.
  - `TestClusterRestart` kills every master and restarts them. A master that had joined must come back even though the node it joined through is down.
  - `TestClusterAcrossHosts` gives every node its own loopback address and has it listen on all interfaces. Jobs submitted to a follower must complete before and after the leader is killed.
  - `TestClusterWithMutualTLS` runs the cluster with mTLS on gRPC and Raft. A job submitted to a follower must complete, and masters, workers and the Raft port must refuse a caller without a CA-signed certificate.

## Limitations

- **The jobs are simulated.** `image_processing` and `data_analysis` sleep for a few seconds and echo their payload. `web_scraping` also fails 10% of the time at random. `test_sleep` sleeps 30 s. No job does real work yet.
- **One shared JWT secret.** Workers mint their own tokens with the masters' secret, so any node holding it can act as any user.
- **The masters keep all job state in memory.** Snapshots bound the log, but the jobs a cluster can hold are limited by a master's memory.

## Layout

| Folder | What |
| --- | --- |
| `cmd/master`, `cmd/worker` | The two node binaries, with their `/health` and `/ready` endpoints |
| `cmd/client`, `cmd/gen_token` | The CLI client, and a tool that prints a token the masters accept |
| `internal/consensus` | Raft node, state machine, snapshots and the commands it applies |
| `internal/scheduler` | Assignment loop, policies, job timeouts, worker health, leadership takeover |
| `internal/rpc` | gRPC servers, the worker's client, forwarding to the leader, interceptors |
| `internal/worker` | Job queue, executor and heartbeats on the worker |
| `internal/security` | TLS certificates and JWT auth |
| `config/` | The development, staging and production profiles |
| `test/` | End-to-end tests |
