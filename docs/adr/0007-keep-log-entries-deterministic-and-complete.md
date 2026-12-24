# Every Raft log entry is deterministic and complete

The leader puts every time in the command, because replicas that read their own clocks would differ. Changes that must not be seen apart share one entry, because the leader can die after any entry: removing a worker also fails its jobs, and a job's last failure also dead-letters it.

## Consequences

Assigning a job to a worker that is no longer registered is refused. The entry that removed the worker has already failed its jobs, so nothing would ever free this one.
