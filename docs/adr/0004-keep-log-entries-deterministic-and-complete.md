# Keep every Raft log entry deterministic and complete

Every master applies the same log, and the leader can die after any entry.

- **Deterministic:** the leader sets every time and puts it in the command. A replica that read its own clock would store a different one.
- **Complete:** changes that must not be seen apart are made by one entry. Removing a worker also fails the jobs it held, so a leader that dies there cannot leave them assigned to a worker nobody lists. A job that fails its last attempt enters the dead-letter queue in the same entry, so no replica sees it failed but not dead-lettered.

## Consequences

- Assigning a job is refused if the worker is no longer registered. Its removal has already failed its jobs, so nothing would ever free this one.
- Replicas visit a removed worker's jobs in different orders. That is safe only while no job's outcome depends on another's.
