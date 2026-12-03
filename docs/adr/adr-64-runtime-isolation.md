# ADR-64: Separate control scheduling from public cache transport

## Status

Accepted. Amends ADR-51's single-runtime health clause and ADR-05's host boundary;
adds role-specific service composition to ADR-09.

## Context

Public cache requests can occupy executor threads and fan out metadata I/O without
consuming blob-byte permits. A controller lease and worker acknowledgements must
remain schedulable while this happens. Cache frontends also need no scheduler state.

## Decision

- Dedicated Tokio runtimes own control work and public transport respectively;
  public TLS acceptors and HTTP connection tasks start on the data runtime.
- Shared backend transports also have explicit runtime owners: DynamoDB sockets and
  pooled drivers belong to control, while S3 has separate public/data and worker/control
  pools. Constructing and polling each Smithy connector enters its pool's owner runtime;
  the request future stays owned by its caller for cancellation.
- Public cache admission bounds metadata and streaming work through response completion,
  independently of byte, socket and HTTP/2 stream budgets. The specification owns the
  admission policy.
- Server roles select combined services, scheduler/execution with private worker
  cache access, or a stateless cache frontend with process-readiness admission.
- Authentication verification has its own host contract; credential issuance retains
  the database-owning host. Stateless token verification uses the issuer and signer,
  without principal revocation lookup or credential issuance.

## Consequences

Health and leadership stay schedulable under data-runtime contention. A data-plane
failure can coexist with healthy control scheduling; public end-to-end checks remain
necessary. Cache proxies require routing, issuer and signing-key consistency.
Role behavior and settings are specified in SPECIFICATION section 6.3.

## Rejected alternatives

- One executor with task priorities: cannot preempt CPU-bound or blocking tasks.
- Reusing controller admission for a proxy: requires an irrelevant lease and database.
- Blob-byte budgets alone: do not bound metadata requests or action-cache fanout.
