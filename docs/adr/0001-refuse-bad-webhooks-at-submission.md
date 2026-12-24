# Masters refuse a bad webhook when it is submitted

A master refuses a webhook whose host is not in `webhook.receivers`, whose body is not JSON or whose body is over 256 KB, so the client learns at once instead of finding a dead-lettered job later. The list also keeps clients from reaching internal services through the workers. The limit is low because every master keeps every body in memory.

## Consequences

- Adding a receiver means changing the config of every node and restarting it.
- The host is compared as text, port included: `example.com` does not cover `example.com:443`.
- Only names are checked. A listed host whose DNS record points at an internal address is still called.
