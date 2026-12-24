# Followers forward client calls to the leader

A client can call any master and never reads stale state, because followers forward reads too, and the leader first applies every earlier write. The follower passes on the caller's own token, so the leader authenticates the caller and not the follower.

## Consequences

- Raft only knows the masters' Raft addresses, so each new leader writes its gRPC address to the log.
- A call is forwarded once. Right after an election two masters can each believe the other leads, and would pass it back and forth.
- `GetClusterHealth` and `ListWorkers` are not forwarded: they show the cluster as the called master sees it.
