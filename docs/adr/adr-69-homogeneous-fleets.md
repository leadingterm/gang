# ADR-69: Homogeneous fleets

## Status

Accepted.

## Context

Production fleets mixed 64 GiB and 128 GiB instance types of 16 vCPUs. An action fitted at about 62 GiB could land on any worker of such a fleet, and its learned history could outgrow the smaller type, so it was placed to be OOM-killed. Per-instance capacity is a fleet property in fitting, eligibility and scaling (ADR-14), but a mixed fleet has no single size. GKE node pools are homogeneous for the same reason: one machine shape per pool keeps scheduling a per-pool decision.

## Decision

- Fleets are homogeneous: every instance type a fleet declares has the same vCPU count and the same nominal memory.
- The deployment module's plan fails otherwise, naming the fleet and each type's size. Gang has no instance-type catalog, so the controller flags, but does not refuse, a fleet whose observed types differ in vCPU count or spread in usable memory beyond `[scaling] capacity_mismatch_percent` (`gang.scheduler.fleet.capacity_mismatch`).

## Consequences

- A fleet is sized by the per-dimension minimum over the capacity its observed types last advertised, including connected workers of undeclared types or of no reported type (`gang_types::InstanceCapacities`). Usable memory still differs by about 1% between types of one nominal size, so the minimum is the honest size, and an unseen declared type is sized like the observed ones.
- A larger shape is a separate fleet, preferred or pinned by the existing fleet rules. Capacity diversity for Spot comes from several types of one size.
- How learned memory that no fleet holds is fitted is a separate decision (ADR-70).

## Rejected alternatives

- Per-type routing: placement would need per-worker capacity, scaling would need to buy a specific type, and Auto Scaling groups with Spot allocation do not let the controller choose the type launched.
- Mixed fleets sized by their minimum: honest, but the larger types' memory is paid for and never schedulable, and every unseen type pins sizing at the estimate.
