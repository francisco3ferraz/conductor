# A panic in the scheduler crashes the master

The scheduling loop does not recover from panics, so another master takes over. A leader that recovered could panic on every pass, and would stay leader and look healthy while scheduling nothing.

## Consequences

If a job causes the panic, each new leader crashes in turn, until too few masters are left to elect one.
