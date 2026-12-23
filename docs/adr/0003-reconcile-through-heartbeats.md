# Reconcile the leader and its workers through heartbeats

Pushes, cancels and whole leaders can be lost, so the leader's view of a worker drifts from what the worker is doing. Each heartbeat lists the attempts the worker holds and the ones it has started, and the reply names the attempts that are over. No separate repair protocol is needed.

- **Assigned but not held:** the worker never received the job, for example because a leader died before pushing it. It is re-queued without counting a failure.
- **Running but not held:** the worker lost the job, for example in a restart. The attempt counts as failed.
- **Held but over:** the worker was removed while paused, or a cancel did not reach it. It stops the attempt.
- **Heartbeat from a worker that is not registered:** refused with `NotFound`, because an acknowledged heartbeat tells a worker it can be given jobs. The worker registers again.

A job must be missing for the assignment timeout plus two heartbeat intervals before it is re-queued. That covers a push still in flight, and a heartbeat built just before the push arrived.

## Consequences

- A job's start time is when the leader heard of it, up to one heartbeat after the worker began. Timeouts are late by as much.
- A job shorter than a heartbeat can finish before its start is recorded, so a job may complete straight from assigned, and then has no duration in the metrics.
