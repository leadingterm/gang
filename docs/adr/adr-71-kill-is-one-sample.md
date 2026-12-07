# ADR-71: A kill is one sample of its operation

## Status

Accepted.

## Context

A killed attempt proves only that its demand exceeded the peak it reached, and an escalation chain kills one operation several times. Kill floors held that peak beside the p95 histogram. Held for the history window, one outlier pinned a busy key: a 127 GiB TestRunner kill reserved 145.7 GiB on a mnemonic whose p95 is about 2 GiB. Released by the first natural exit that reserved it, a lower exit of another operation forgot the kill, and the floor still pinned every admission of the key until the chain ended. The Kubernetes VPA recommender records an OOM as one more peak sample, which a larger peak in the same aggregation interval replaces and which decays with the rest. Its `RecordOOM` takes the larger of the container's request and its usage peak in the current interval, `memoryUsed := ResourceAmountMax(requestedMemory, container.memoryPeak)`, bumps that, and adds it as the interval's peak (kubernetes/autoscaler@5472047, `vertical-pod-autoscaler/pkg/recommender/model/container.go:206-231`, the max at line 218, one peak per interval at lines 162-201). Autopilot's published treatment of OOMs was not verified.

## Decision

- An operation contributes one memory sample and one disk sample to its history key, like VPA's one peak per interval with the operation as the interval. CPU stays one sample per attempt, and only an attempt that exited on its own teaches it: a kill teaches CPU nothing.
- A kill is judged against the reservation its attempt was assigned, not the ledger's, which grows with the working set the attempt reports: against the ledger, a kill at the plateau it reported would teach nothing. A kill whose measured peak exceeded the assigned reservation records that peak plus 1 KiB: the attempt needed more than it got, so usable memory equal to that peak never holds it. A kill with no measured peak records the assigned reservation plus 1 KiB, and teaches nothing when the resource was not reserved. A kill at a peak within the assigned reservation records nothing, like a stop: it shows the pool ran short, not that this action needed more, and its truncated peak could only lower the estimate. A later attempt of the operation raises the sample to its own larger peak and never lowers it.
- A contribution belongs to the entry it went to: each entry carries a transient identity, so a retry after the key was evicted and recreated contributes afresh rather than touching another operation's sample.
- The sample enters the p95 histogram and ages out with its half-window. There are no kill floors, releases or learning ceilings.
- The reservation headroom applied to every sample is the only margin; no second bump.
- Pressure kills follow the same rule. The worker kills the attempt furthest over its reservation, which then teaches its peak; but when none is over it kills the largest user, and a pool OOM can hit any attempt, so a victim may have stayed within its reservation, and such a kill teaches nothing. This is deliberately stricter than VPA, whose eviction path records the evicted container's usage (`pkg/recommender/input/oom/observer.go:88-95` at the same commit) and whose `OOMKilled` path records its request (`observer.go:191-193`), both raised to at least the interval's usage peak by `RecordOOM` (`container.go:218`), so VPA learns from a victim that stayed within its request. Recording the reservation instead would ratchet: each victim's sample would be the last reservation, and the next adds headroom to it.

## Consequences

- On a key with few samples in the window a kill sets its p95 until it ages out; on a busy key it is one sample among many and cannot pin the key.
- In a deterministic model of the sketch's rules this never kills more than release-on-success, and it avoids the pinning of a held floor or of a sample per killed attempt. PR #217 has the table.
- Snapshot entries drop the kill floor fields (snapshot format v5).

## Rejected alternatives

- Releasing the floor on one honoured natural exit: a lower exit forgets the kill, and the floor pins concurrent admissions of a busy key for the whole escalation chain.
- Keeping the floor for the history window: one outlier overrides a busy key's p95.
- A sample per killed attempt: an escalation chain counts several times and pins a busy key.
- Bumping the sample by the headroom as well: more slack in every scenario, with fewer kills only for one-off outliers.
