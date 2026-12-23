# Compute gauges when Prometheus scrapes

The job and leadership gauges read the node's state at each scrape. A gauge updated by hand on every transition would drift with each one it missed.
