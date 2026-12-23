# Nodes sign their own tokens with one shared secret

All tokens are signed with one HMAC secret that every master and worker has. A node signs its own token, a new one for each call, so nothing has to issue or renew node tokens. A token only has to outlast one call and the difference between two nodes' clocks, hence its 5 minutes.

Every profile requires the secret, development included: with an empty key, tokens are signed and checked with no secret at all.

A worker's gRPC server checks no token. With mTLS, only a node holding a certificate from the cluster CA can push or cancel jobs there.

Raft TLS sets no server name, unlike gRPC TLS: each peer's certificate is checked against the host that was dialled.

## Consequences

- Any node holding the secret can act as any user or node.
- Without TLS, anyone who can reach a worker's port can push jobs to it.
