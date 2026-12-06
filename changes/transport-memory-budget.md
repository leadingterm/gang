### Fixed

- Bound the HTTP/2 receive windows of the controller's listeners by `[server.http2] transport_memory_budget` (default `1GiB`). Each connection is granted its window when it is accepted, from a budget shared by the public and worker listeners, and returns it when it closes; few connections get the 16 MiB `receive_window` cap and windows shrink only as connections accumulate. Each stream's send buffer is 16 KiB, which bounds what a peer that stops reading can make the controller queue per stream; hyper's keepalive does not close such a peer (see the TCP user timeout change). Refusals are counted with `reason="limit"`, and `gang.http2.receive_window`, `gang.http2.transport.granted` and `gang.http2.transport.budget` report the grants.

### Upgrade notes

- The controller refuses to start when the budget cannot fund 65535 bytes for every connection it can hold: `http2_max_connections` public connections plus six worker connections per instance (each fleet's `max_instances` plus one cordon per fleet). The default `1GiB` funds 16384 connections, so with the default 4096 public connections it funds 2048 worker instances. Raise `http2_transport_memory_budget` in the deployment module together with `http2_max_connections` or the fleets' `max_instances`; the module rejects an unfunded budget at plan time.
