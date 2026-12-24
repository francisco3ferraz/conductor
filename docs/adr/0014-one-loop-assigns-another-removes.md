# One loop assigns jobs, another removes silent workers

Only the scheduling loop assigns jobs, so two passes never run at once. A submission or a freed slot only wakes it, and any number of wake-ups during a pass lead to one more pass. Silent workers are removed by a separate goroutine, because the scheduling loop can block for seconds pushing a job to the very worker that must go.

## Consequences

- A worker can be removed in the middle of a pass, so the pass reads the available workers again for each job.
- A worker that fails a push gets no more jobs until its next heartbeat. It can look like the least loaded one until it is removed, and would otherwise be tried for every due job.
- A worker that hangs still blocks the loop for one push, up to `scheduler.assignment_timeout`, and again after each heartbeat it manages to send.
