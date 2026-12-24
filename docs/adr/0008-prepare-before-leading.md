# A new leader prepares before it schedules

Workers report their load and heartbeats only to the leader, so a new leader knows neither. Before it schedules, it catches up with the Raft log, gives every worker a full heartbeat timeout to reach it, and announces its gRPC address. It remembers the term it prepared in, because a master that loses leadership and wins it back must not judge workers by its earlier heartbeats.
