# A restarted master uses its stored membership

A master keeps the same settings across restarts, including `BOOTSTRAP` or `JOIN_ADDR`, but Raft has already stored its cluster membership.

- A node that is already a member does not join again. The node at the join address may be down or no longer the leader, and the join would fail.
- A node set to bootstrap ignores Raft's error that it already has state.
- Finding no leader within 30 s of starting is logged and is not fatal. After a full restart, a majority may need a node that is not up yet.
