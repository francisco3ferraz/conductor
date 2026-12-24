# A stopping worker finishes the jobs it holds

A worker told to stop takes no new jobs, but keeps sending heartbeats for up to `worker.shutdown_delay` while it finishes the ones it holds, or the leader would give them to another worker. The default of 20 s, plus 5 s to report jobs it had to cancel, stays under the 30 s Kubernetes waits before it kills a process.

## Consequences

The worker does not deregister. The leader removes it after the heartbeat timeout, as if it had crashed.
