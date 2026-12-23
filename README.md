# Conductor

A distributed job scheduler in Go. Three masters replicate every job and worker with Raft, so the cluster keeps scheduling when the leader dies. Workers run the jobs the leader pushes to them over gRPC and report the results back. A job survives losing the leader, or the worker running it.

- **Leader failover.** Masters replicate jobs and workers through hashicorp/raft: the log is kept in BoltDB, and the state machine is in memory with snapshots on disk. Any master accepts a client's job request (submit, status, list, cancel and the dead-letter calls) and forwards it to the leader, so reads are never stale; with no leader the call fails as `Unavailable`. A new leader catches up on the log, takes over the replicated worker list, and announces its gRPC address, so followers and workers find it.
- **Worker failover.** Workers send a heartbeat every 3 s. The leader drops a worker it hasn't heard from in 10 s and gives its jobs to other workers, which costs each job one attempt.
- **A job lifecycle that holds under failure.** A job moves from pending to assigned, then running, then completed, failed or cancelled. A cancelled or completed job is never reopened, and a failed one only on request. Jobs run at least once, so each assignment gets a new attempt number, and the state machine refuses a result from any attempt but the current one. A worker never runs two attempts of a job at once, and the reply to its heartbeat names the attempts that are over, which it stops. A job may fail `scheduler.max_attempts` times in all (3 by default, 5 in production) unless its submission sets another number, then it moves to a dead-letter queue (the `ListDLQ` and `RetryFromDLQ` RPCs, which the CLI does not offer). If a job has a timeout, an attempt that overruns it is stopped and counts as failed.
- **Scheduling.** Every 2 s the leader assigns the pending jobs, highest priority first, to the least-loaded worker by default (`round-robin` is the alternative). A worker's load counts the jobs it holds.
- **Security.** With TLS on, as it is by default in staging and production, every gRPC and Raft link uses mTLS, verified against the cluster's CA. Master APIs require a JWT (HS256) except in the development profile. A client token, which `gentoken` prints, cannot join a master, register a worker or report a result: those calls need a node token, which each node signs for itself, a new one for every call. Every profile refuses to start without `JWT_SECRET_KEY`.
- **Metrics.** Each master serves Prometheus metrics on `:9090/metrics`; workers have none. The job gauges read the replicated state, so every master reports the same ones. The counters and histograms start at zero in each process. The job ones count the log entries that process applied, so they can differ on a master that restarted, and the scheduling ones only move on the leader.

## Run it

This needs Go 1.25.6 or later, openssl and curl. A local cluster of 3 masters and 2 workers, with verified mTLS on every link and JWT auth with a random secret:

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

`CONDUCTOR_PROFILE` picks `development` (the default), `staging` or `production`. Environment variables override the profile's file (`config/dev.yaml`, `staging.yaml` or `prod.yaml`), which overrides the defaults in `internal/config/config.go`. The file is looked up from the working directory, so run the binaries from the repository root. A node refuses to start when the file or a setting it needs is missing.

To run across machines, set these on each node. The host names in `staging.yaml` and `prod.yaml` are placeholders.

| Node | Variables |
| --- | --- |
| Every node | `JWT_SECRET_KEY`, the same everywhere |
| Master | `NODE_ID`, `ADVERTISE_HOST` and `JOIN_ADDR` |
| Worker | `WORKER_ID`, `WORKER_ADVERTISE_HOST` and `MASTER_ADDRS` (every master, comma-separated) |

- `ADVERTISE_HOST` and `WORKER_ADVERTISE_HOST` are the host other nodes reach this one at; the ports come from the existing port settings. A master can leave it out if `BIND_ADDR` names a specific host. With Raft TLS on, the master's Raft certificate must be valid for this host.
- With gRPC TLS on, every node's certificate must be valid for `SECURITY_TLS_SERVER_NAME`, the one name all nodes check each other against.
- `JOIN_ADDR` is the gRPC address (port 9000 by default) of the current leader. The first master of a new cluster sets `BOOTSTRAP=true` instead. A master that has already joined ignores it on restart.

## Test it

- `make test` runs everything with the race detector. `make test-short` skips the end-to-end tests, and `make test-e2e` runs only those.
- `make check` checks the formatting and runs go vet and staticcheck.
- `.github/workflows/ci.yml` runs `check`, `test-short` and `test-e2e` on every push and pull request.
- The end-to-end tests in `test/` build the real binaries and run them as separate processes:
  - `TestLeaderFailover` kills the leader of a 3-master cluster. The job submitted just before the kill, and new jobs submitted to either survivor, must all complete.
  - `TestWorkerFailover` kills the worker running a job. The job must complete on the other worker.
  - `TestStoppingWorkerDeliversItsResult` asks the worker running a job to stop. The job must complete there in its first attempt, and a job submitted meanwhile must go to the other worker.
  - `TestPausedWorkerGetsWorkAgain` suspends the only worker until the leader drops it. Once resumed, it must register again by itself and complete a new job.
  - `TestClusterRestart` kills every master and restarts them. A master that had joined must come back even though the node it joined through is down.
  - `TestClusterAcrossHosts` gives every node its own loopback address and has it listen on all interfaces. Jobs submitted to a follower must complete before and after the leader is killed.
  - `TestClusterWithMutualTLS` runs the cluster with mTLS on gRPC and Raft. A job submitted to a follower must complete, and masters, workers and the Raft port must refuse a caller without a CA-signed certificate.

## Limitations

- **The jobs are simulated.** `image_processing` and `data_analysis` sleep for a few seconds and echo their payload. `web_scraping` also fails 10% of the time at random. `test_sleep` sleeps 30 s. No job does real work yet.
- **One shared JWT secret.** Nodes sign their own tokens with it, so any node holding it can act as any user or node. A client may read and cancel every job, not only its own.
- **The masters keep all job state in memory.** Completed and cancelled jobs are deleted after `scheduler.job_retention` (24 h by default), but dead-lettered jobs stay until someone retries them.
- **A stopping worker cancels long jobs.** It takes no new ones and gives those it holds 20 s (`worker.shutdown_delay`) to finish and report. Any left are cancelled and retried, which costs each one an attempt.
- **Timeouts are approximate.** The clock starts when a heartbeat tells the leader that the job started, up to 3 s late, and is checked every 2 s.
- **Submissions need a worker.** With no worker registered, or with 10,000 jobs pending, the cluster refuses new jobs.

## Layout

| Folder | What |
| --- | --- |
| `cmd/master`, `cmd/worker` | The two node binaries, with their `/health` and `/ready` endpoints |
| `cmd/client`, `cmd/gentoken` | The CLI client, and a tool that prints a client token |
| `internal/consensus` | Raft node, state machine, snapshots and the commands it applies |
| `internal/scheduler` | Assignment loop, policies, job timeouts, worker health, leadership takeover |
| `internal/master` | The master's gRPC server, and forwarding to the leader |
| `internal/worker` | The worker's gRPC server, job queue, executor, and its client for the masters |
| `internal/rpc` | Connection pool and interceptors that masters and workers share |
| `internal/job` | A job and the status changes it allows |
| `internal/security` | TLS certificates and JWT auth |
| `internal/config`, `internal/metrics` | Settings with their defaults and validation, and the Prometheus metrics |
| `api/proto`, `internal/client` | The gRPC API, and the Go client the CLI uses |
| `config/` | The development, staging and production profiles |
| `test/` | End-to-end tests |
| `docs/adr/` | Design decisions and the reasons for them |
