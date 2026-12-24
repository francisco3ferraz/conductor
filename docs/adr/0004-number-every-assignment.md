# Every assignment of a job has a number

A push can time out at the leader and still reach the worker, so one job can be on two workers, or twice on one. Each assignment therefore gets a new attempt number, and the state machine refuses a result from any attempt but the current one, checking while it applies the command because the job can change before that.

## Consequences

- Pushes can arrive out of order. A worker refuses an attempt older than the one it holds, and a newer one cancels the older.
- A deposed leader can hear of a job it does not know, or an attempt newer than any it knows, because its successor made them. It leaves both alone: stopping them would lose work.
