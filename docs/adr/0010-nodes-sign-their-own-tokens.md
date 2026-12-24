# Nodes sign their own tokens with one shared secret

A node signs a new token for each call, so nothing has to issue or renew node tokens. Development requires the secret too, because an empty key would sign and check tokens with no secret at all.

## Consequences

- Any node holding the secret can act as any user or node.
- A worker's gRPC server checks no token and relies on mTLS. Without TLS, anyone who can reach its port can push webhooks to it.
