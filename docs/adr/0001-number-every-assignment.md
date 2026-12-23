# Number every assignment of a job

Jobs run at least once, so one job can be on two workers, or twice on the same worker. A push can time out at the leader and still reach the worker, which may already be running the job. Every assignment therefore gets a new attempt number, and commands and calls about an assignment carry it.

- The state machine checks the attempt while applying a command, not before proposing it, because the job can change in between.
- When the leader rolls back an assignment after a failed push, the state machine refuses if the worker has already started that attempt. The attempt then goes on.
- Assigning a job returns a copy of the job as that command left it, so the leader pushes the attempt it created even if the job has changed since.
- Pushes can arrive out of order. A worker refuses an attempt older than the one it holds, and a newer one cancels the older.

## Consequences

A leader that has just been deposed can hear of a job it does not know, or of an attempt newer than any it knows, because its successor made them. It does not treat either as over: stopping an attempt the new leader made would lose work, while running a deleted job's attempt only wastes some, because its result is refused.
