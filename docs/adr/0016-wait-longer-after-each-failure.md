# A job waits longer after each failed attempt

A receiver that is down needs time, so the wait before a retry starts at 5 s and doubles with each failed attempt, up to 1 h. Up to a fifth more is added at random, or the webhooks that failed together in an outage would all come back at the same moment. The leader works out when the job is due and puts that time in the Raft entry that fails the attempt, so a new leader keeps to it.

## Consequences

- The default of 8 attempts spreads over about 10 minutes. A longer outage sends jobs to the dead-letter queue.
- A job lost with its worker is due again at once, because its receiver may be fine. It still loses an attempt, or a job that kills its workers would be retried for ever.
- A waiting job counts towards `scheduler.max_pending_jobs`, because its body takes up memory like any other. So that one receiver that is down cannot use up that limit for all, each may have at most a quarter of it waiting, set by `scheduler.max_pending_per_receiver`.
- A new leader compares the due time with its own clock, so a clock that is off shifts the retry by as much.
