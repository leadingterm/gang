### Fixed

- A controller that does not hold leadership, such as the old leader while it hands over, now issues bearer tokens (`POST /v1/session:authenticate`). A cold `gang get` that met the load balancer's health window (about 10 s) used to wait out the client's retry schedule, long enough for Bazel to kill the helper. Every other route keeps the not-started refusal, and election, the lease and the durable schema are unchanged (ADR-72).

### Upgrade notes

- Upgrading from a release before ADR-72 (v0.4.10 and earlier) still refuses token requests while the old controller yields, so a cold `gang get` that lands in that handover can still wait up to the health window. Upgrades from this release on are free of it.
