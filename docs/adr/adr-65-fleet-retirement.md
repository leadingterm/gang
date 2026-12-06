# ADR-65: Authorize AWS worker removal before detaching

## Status

Accepted. Partly supersedes ADR-44's fleet mutation fence for AWS.

## Context

Auto Scaling accepts requests without a lease epoch or an expected desired capacity. A client timeout or handoff does not cancel a dispatched request. An ordinary scale-in, health replacement, or zone rebalance can select a worker that is still running an attempt.

## Decision

- Enforce scale-in protection on launch and restore it on takeover. Suspend `Terminate` independently, suspend `AZRebalance`, and disable `CapacityRebalance`. Keep launch and health observation active; do not configure worker instance refresh.
- Worker-authorized removal requires the certificate's signed EC2 instance attribute, the registered instance, and provider membership to agree. The principal remains the STS role; revoking it still revokes the whole fleet. Role-only certificates can serve until rotation, but cannot authorize removal.
- A capable worker must irrevocably acknowledge on its authenticated stream, bound to its incarnation and active epoch. The fenced expiring-record store owns each exact provider incarnation's lifecycle: conditional writes move absent to Serving or Retiring, Serving to Retiring, and Retiring to Removed. Admission commits Serving before dispatch; Removed leaves a bounded tombstone. The lease epoch and record sequence fence delayed writes even after tombstone expiry.
- Involuntary replacement needs sustained stream loss and provider health evidence, or a healthy, never-admitted incarnation beyond the full registration grace (including after takeover). Conditional admission and bootstrap recovery cannot both win. A misclaimed role-only registration can only make omission-based recovery more conservative.
- Only committed Retiring authorizes an AWS write. Record its epoch, mode, and reason before issuing an IAM-marker tag, detaching, and terminating the detached instance. A successor resumes from the record and fresh EC2/ASG observations, not a tag. Reject incarnation mismatches. Replacement preserves desired capacity; scale-in decrements it.
- Bound API calls separately from lease calls. Treat timeout as unknown, then reconcile observed state after a best-effort grace. The grace is not a commit fence.

## Consequences

Desired capacity can fall below actual while workers remain protected. A fresh observed live-count floor limits withdrawals of pending capacity but cannot fence a concurrent AWS launch. Protection and `Terminate` suspension are the independent provider-enforced controls. Drift pauses fleet mutations, not serving, on the next reconcile observation; operator removal outside Gang is outside this contract.

During a v0.4.9 ↔ v0.4.10 handoff, v0.4.9 can send an unacknowledged direct termination. If it succeeds, in-flight attempts retry through the ordinary worker-loss path; if it fails under suspension, the new controller reconciles the surplus. Rollback reverts the entire `gang-bump` deployment revision to restore matching pins, not `release_tag` alone.

See [ADR-67](adr-67-n1-retirement.md) for retirement negotiation: a managed controller admits only workers that can acknowledge irreversible retirement.

## Rejected alternatives

- Enumerating automated processes: suspending `Terminate` closes the shared in-service removal path.
- Protection alone: health replacement and explicit termination bypass it.
- Direct Auto Scaling termination under suspension: AWS documents detachment under suspension, not this operation.
- A second IAM identity: complicates rollback and prevents v0.4.9 from managing capacity without eliminating unavoidable worker loss.
- Self-asserted instance ID: does not prove membership identity. EC2 identity documents would require a new wire exchange; the signed STS claim already reaches enrollment.
- Instance as principal: breaks fleet-wide revocation of the role ARN across versions.
- EC2 tags as journal: reads are eventually consistent and writes are unconditional, so a delayed tag can race with admission across terms.
- Requiring an acknowledgment for bootstrap recovery: a broken boot can never acknowledge and strands desired capacity.
