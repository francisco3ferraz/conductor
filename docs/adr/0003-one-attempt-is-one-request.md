# One attempt is one request of at most 10 seconds

A redirect fails the attempt, because following it could lead to a host that is not in `webhook.receivers`. The 10 s limit is fixed and shorter than the 20 s a stopping worker waits, so a request in flight can always finish. The response body is ignored, because Raft would have to replicate it.
