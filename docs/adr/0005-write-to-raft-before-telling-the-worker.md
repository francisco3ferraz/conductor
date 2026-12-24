# Write to Raft before telling the worker

The leader records an assignment, a cancel or a timeout in Raft before it calls the worker. If it dies in between, the next leader knows which worker may have the job. A worker told to stop reports a failure, which would retry the job if the cancel were not recorded yet.

## Consequences

- A failed call to the worker does not undo a cancel: the worker stops the job at its next heartbeat (see 0006).
- A job can be cancelled between its assignment and its push, so the leader checks again after each push.
