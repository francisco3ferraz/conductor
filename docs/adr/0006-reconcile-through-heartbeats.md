# Heartbeats reconcile the leader and its workers

Pushes, cancels and whole leaders can be lost, so each heartbeat lists the attempts the worker holds and has started, and the reply names those that are over. A job the worker never received is re-queued without counting a failure, and one it had started and lost counts as failed.

## Consequences

- A job must be missing for the assignment timeout plus two heartbeat intervals before it is re-queued, to allow for a push still in flight.
- A job's start time is when the leader heard of it. A job shorter than a heartbeat can complete without one, and then has no duration in the metrics.
- An unregistered worker's heartbeat is refused, which makes the worker register again.
