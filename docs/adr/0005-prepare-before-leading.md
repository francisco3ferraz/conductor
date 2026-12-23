# A new leader prepares before it schedules

Which workers exist, and where, is replicated. Their load and last heartbeat are only in the leader's memory, because workers only report to the leader. A master that has just won an election therefore has no usable heartbeat times.

Before it schedules, it catches up with the Raft log, discards the loads it had, so that every worker gets a full heartbeat timeout to reach it, and announces its gRPC address. It retries until that succeeds or it loses leadership, because until then nothing can be scheduled.

It remembers the Raft term it prepared in, not just that it prepared. A master can lose leadership and win it back, and must not remove workers by the heartbeats of its earlier term.
