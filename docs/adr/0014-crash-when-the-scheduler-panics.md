# A panic in the scheduler crashes the master

The scheduling loop does not recover from panics, so a panic ends the process and another master takes over. A leader that recovered could panic again on every pass: it would schedule nothing, but stay leader and look healthy.

## Consequences

If the replicated state causes the panic, such as one bad job, each new leader crashes in turn, until too few masters are left to elect one. This is accepted.
