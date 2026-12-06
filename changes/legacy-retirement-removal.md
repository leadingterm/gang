### Removed

- Remove the v0.4.10 legacy worker retirement path. Only a worker that negotiated irreversible retirement is retired; a session that did not (a v0.4.9 worker) can still serve but the controller never removes it and counts it in `gang.control.worker.retirement_unsupported`. The `gang.control.worker.retirements` metric now carries only `reason=ack`.
- Remove `[server.worker_lifecycle] legacy_settle`; it is now rejected as an unknown key.

### Upgrade notes

- Upgrade v0.4.9 to v0.4.10 first and let every worker restart on it before moving to this release. Workers that never negotiated retirement can no longer be replaced or scaled in by the controller.
- Remove `legacy_settle` from `[server.worker_lifecycle]` in `gang.toml` before upgrading. Retirements v0.4.10 already committed under the legacy path still run to completion.
