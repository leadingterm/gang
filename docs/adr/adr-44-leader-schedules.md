# ADR-44: One leader schedules and autoscales

Status: Accepted, as amended by ADR-59. The AWS fleet mutation fence is partly superseded by [ADR-65](adr-65-fleet-retirement.md): the local lease fences dispatch, not AWS commit.

## Context
- The scheduler and worker registry are process-local. Multiple control loops would compete to change fleet capacity.
- Controllers should continue scheduling through a transient database outage without allowing an unfenced controller to change fleet capacity indefinitely.

## Decision
- Elect one leader using a database lease with an epoch and a skew allowance. Only the leader admits fresh services and runs the control loop; admitted streams may drain on the old controller.
- A leader that cannot renew keeps scheduling, but a monotonic lease-validity fence stops its provisioner changes once validity lapses. On retirement or a confirmed lost lease it hands off and exits.

## Consequences
- Scheduling and worker streams remain on their original controller during planned handoff. A leader failure can require in-flight work to be retried.
- During a database partition, a retried action can run on both an isolated old leader and a new leader. The lease fences fleet dispatch; ADR-65 defines how AWS writes remain safe after dispatch.

## Rejected alternatives
- **Multiple independent schedulers:** split worker fleets and competing control loops.
- **Shared scheduler state now:** requires additional coordination and per-action storage; revisit if measurements justify it.
- **Fence scheduling on database unavailability:** a prolonged database failover would also stop builds.
