# Heartbeats reconcile the leader and its workers

Pushes, cancels and whole leaders can be lost, so each heartbeat lists the attempts the worker holds, and the reply names those that are over. An attempt the leader assigned but the worker does not hold counts as failed, because a job that kills its worker, which then restarts before it is removed, would otherwise be retried for ever.

## Consequences

- An attempt must be missing for the assignment timeout plus two heartbeat intervals before it fails, to allow for a push still in flight.
- An attempt is also charged if its push never arrived because the leader died before sending it. Telling that apart would mean replicating what each worker received, and a leader assigns at most 16 jobs before it pushes them, so its death costs at most 16 jobs one attempt (see 0018).
- A push that fails while the leader lives is taken back at once and costs nothing, or a worker that is down would use up the attempts of every job until it is removed. If the push did arrive, the webhook can be sent twice.
- An unregistered worker's heartbeat is refused, which makes the worker register again.
