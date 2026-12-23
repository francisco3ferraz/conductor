# Followers forward client calls to the leader

A client can call any master. A follower forwards the call to the leader, reads included, so clients need not know who leads and never read stale state.

- Raft only knows each node's Raft address, so each new leader writes its gRPC address to the log.
- The follower passes on the caller's own token, so the leader authenticates the original caller and not the follower.
- A call is forwarded once only. Right after an election two masters can each believe the other leads, and would otherwise pass it back and forth.
- Before a read, the leader waits until it has applied every earlier write, so a client that reads after writing sees its write. This fails on a leader that has lost its majority, whose state may be out of date.

`GetClusterHealth` is the exception: each master describes the cluster as it sees it, so it is not forwarded.
