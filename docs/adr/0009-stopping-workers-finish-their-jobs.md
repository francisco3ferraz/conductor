# A stopping worker finishes the jobs it holds

A worker told to stop takes no new jobs and gets `worker.shutdown_delay` to finish the ones it holds. It goes on sending heartbeats meanwhile, or the leader would remove it and give those jobs away.

The default is 20 s. With the 5 s then allowed for reporting jobs that had to be cancelled, that stays under the 30 s Kubernetes waits before it kills a process.

The worker does not deregister. The leader removes it once it has been silent for the heartbeat timeout, the same path as for a worker that crashed.
