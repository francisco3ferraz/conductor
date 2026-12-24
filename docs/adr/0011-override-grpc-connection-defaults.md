# Two gRPC connection defaults are overridden

The service config lookup is off, because it is a DNS query that can stall the first call for seconds and Conductor publishes no such config. Masters redial a node after at most 2 s, because gRPC's own two minutes is too long to ignore one that has restarted.
