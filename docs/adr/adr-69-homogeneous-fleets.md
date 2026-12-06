# ADR-69: Homogeneous fleets

## Status

Accepted.

## Context

Production fleets mixed 64 GiB and 128 GiB instance types of 16 vCPUs. An action fitted at about 62 GiB could land on any worker of such a fleet, and its learned history could outgrow the smaller type, so it was placed to be OOM-killed. Per-instance capacity is a fleet property in fitting, eligibility and scaling (ADR-14), but a mixed fleet has no single size. GKE node pools are homogeneous for the same reason: one machine shape per pool keeps scheduling a per-pool decision.

## Decision

- Fleets are homogeneous: every instance type a fleet declares has the same vCPU count and the same nominal memory. The deployment module's plan fails otherwise, naming the fleet and each type's size. Gang has no instance-type catalog, so the controller flags, but does not refuse, workers whose observed vCPU count differs within a fleet (`gang.scheduler.fleet.capacity_mismatch`).
- A fleet is sized by the per-dimension minimum over the capacity its declared types last advertised (`gang_types::InstanceCapacities`): usable memory still differs slightly between types of one nominal size, and the minimum is the honest size. An unseen declared type is sized like the observed ones.
- An action whose measured memory demand exceeds the usable memory of every candidate fleet is refused at admission with `FAILED_PRECONDITION`, naming the action family, its demand, the largest usable capacity and the fix. It is never clamped onto a worker it is known not to fit.

## Consequences

Production declares, per ISA, at least three 16-vCPU 128 GiB `.4xlarge` types with local NVMe, for Spot capacity diversity at one size. A larger shape is a separate fleet, preferred or pinned by the existing fleet rules. Headroom overshoot of a demand that fits is still clamped to the fleet's capacity with its whole CPU, and memory kills still escalate and terminate as before (SPECIFICATION §3.2).

## Rejected alternatives

- Per-type routing: placement would need per-worker capacity, scaling would need to buy a specific type, and Auto Scaling groups with Spot allocation do not let the controller choose the type launched.
- Mixed fleets sized by their minimum: honest, but the larger types' memory is paid for and never schedulable, and every unseen type pins sizing at the estimate.
