# Override two gRPC connection defaults

- **Service config lookup is off** on every connection, including those of the Go client and the end-to-end tests. gRPC looks up a DNS record for settings Conductor does not publish, and a slow DNS server stalls the first call for seconds.
- **The redial delay is capped at 2 s** in the connection pool that masters use. Calls fail while gRPC waits to redial, and by default that wait grows to two minutes: too long to ignore a master or worker that has restarted.
