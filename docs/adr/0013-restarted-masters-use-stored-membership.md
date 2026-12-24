# A restarted master uses its stored membership

A master keeps its `BOOTSTRAP` or `JOIN_ADDR` setting across restarts and ignores it once Raft has stored its membership, because the node at the join address may be down or no longer lead. Finding no leader within 30 s of starting is logged and not fatal: after a full restart, a majority may need a node that is not up yet.
