# The leader assigns jobs in groups of up to 16

The leader sends Raft the assignments of a group at the same time, waits for all of them, and then pushes the jobs one after another. Raft stores what it gets together in one disk write, and waiting for the disk once per job was what limited throughput. The log entries stay one per job, so nothing else has to know about groups.

## Consequences

- If the leader dies before it has pushed a group, each job left costs an attempt and is sent some 15 to 25 s late (see 0006). A larger group would be faster and put more jobs at risk.
- Once a push fails, the leader takes back the jobs of the group that were meant for the same worker, without trying them, and assigns them again in the same pass.
- A job waits for the pushes before it in the group. If two workers of one group hang, that can outlast the time after which a missing attempt fails (see 0006), and cost the job an attempt.
