# Staging and production have no defaults for per-node settings

In staging and production, settings that differ per node or per deployment, such as the node ID and advertised host, have no default. Forgetting one fails validation and the node does not start. A default would let a node start with an ID or address that another node also has.
