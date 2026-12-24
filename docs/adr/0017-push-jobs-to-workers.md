# The leader pushes jobs to workers

Workers could ask the leader for jobs instead. That would not save a Raft write, because the leader must record who has a job before a worker starts it (see 0005), and it would still need heartbeats to notice that a worker died with a job. A push starts a due job at once, where a worker that asks either waits until it asks again or keeps a call open. The leader also needs a way to reach a worker to stop a cancelled job at once.

## Consequences

- The leader has to know how many jobs each worker has. Heartbeats correct its count, which can be wrong for a moment, so a worker queues a job it has no free slot for.
- The leader can push to a worker that is down or hangs, which 0014 limits. A worker that asks for jobs would just stop asking, and would hold up nobody.
- The masters must be able to connect to every worker, not only the workers to the masters.
