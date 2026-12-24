# A panic in the scheduler crashes the master, and sets aside the job that caused it

The scheduling loop does not survive a panic, so another master takes over. A leader that carried on could panic on every pass, and would stay leader and look healthy while scheduling nothing. If the panic comes while the leader handles a job, it first moves that job to the dead-letter queue through Raft, or each new leader would crash on it in turn until too few masters are left to elect one.

## Consequences

- One bad job costs one crash, and one more each time someone retries it. Nothing in Conductor restarts the crashed master.
- If the Raft write fails or takes longer than `raft.apply_timeout`, the master crashes anyway, and the next leader may panic on the same job.
- A panic that no job caused is not covered: every leader can crash on it. If it comes while a job is handled, each crash sets aside a job that did nothing wrong.
- A panic while applying a Raft command is not covered either: every master applies the same command, so all of them crash.
- If the panic comes after the push, the worker may already have sent the webhook.
