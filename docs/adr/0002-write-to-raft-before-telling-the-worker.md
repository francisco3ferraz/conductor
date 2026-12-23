# Write to Raft before telling the worker

The leader records an assignment, a cancel or a timeout in Raft first, and only then calls the worker.

- **Assign:** if the leader dies between the two steps, the new leader knows which worker may be running the job.
- **Cancel:** a worker told to stop reports the job as failed. If the cancel were not recorded yet, that report would retry the job.
- **Timeout:** a stopped worker reports "context canceled", which would be recorded instead of the timeout.

## Consequences

- The call to the worker may fail without undoing the change. A cancelled job stays cancelled, and the worker stops it at its next heartbeat (see 0003).
- A job can be cancelled between its assignment and its push. That cancel finds nothing to stop on the worker, so the leader checks again after each push and stops the attempt if it is over.
