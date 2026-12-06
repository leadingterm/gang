### Removed

- Remove the v0.4.10 legacy worker retirement path. A managed controller now refuses at admission any worker that did not negotiate irreversible retirement (a v0.4.9 worker), with `FAILED_PRECONDITION` and a count in `gang.control.worker.retirement_unsupported`. `gang.control.worker.retirements` now only carries `reason=ack`.
- Remove `[server.worker_lifecycle] legacy_settle`; it is now rejected as an unknown key.
- The controller no longer serves the NativeLink `WorkerApi` bridge, so v0.3.x workers cannot connect.

### Upgrade notes

- The supported upgrade floor is v0.4.10. Upgrade a deployment on v0.4.9 or older (including v0.3.x) through v0.4.10 and let every worker restart on it before moving to this release; older workers can no longer join a managed fleet.
- Remove `legacy_settle` from `[server.worker_lifecycle]` in `gang.toml` before upgrading. Retirements v0.4.10 already committed under the legacy path still run to completion.
