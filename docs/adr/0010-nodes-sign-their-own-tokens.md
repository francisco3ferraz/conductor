# Nodes sign their own tokens with one shared secret

A node signs a new token for each call, so nothing has to issue or renew node tokens. Workers check it as masters do, because clients hold certificates of the same CA, and with mTLS alone could push webhooks past the masters' checks. Development requires the secret too, because an empty key would sign and check tokens with no secret at all.

## Consequences

- Any node holding the secret can act as any user or node.
- In development neither masters nor workers refuse a call for its token, so anyone who can reach their ports can use them.
- The Raft port checks no token, only that the certificate comes from `security.raft_tls.ca_file`. If clients' certificates come from the same CA, as by default, a client can reach it.
