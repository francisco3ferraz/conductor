# One loop assigns jobs, another removes silent workers

Only the scheduling loop assigns jobs, so two scheduling passes never run at once.

Silent workers are removed by a separate goroutine. The scheduling loop can block for seconds pushing a job to the very worker that must be removed.

## Consequences

A worker can be removed in the middle of a scheduling pass, so the pass reads the available workers again for each job.
