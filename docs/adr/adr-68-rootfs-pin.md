# ADR-68: Pin the worker rootfs in the action key

## Status

Accepted for v0.4.11. Supersedes the request-identity part of [ADR-61](adr-61-action-rootfs.md) and the legacy-label sentence of [ADR-57](adr-57-requestable-capabilities.md).

## Context

Actions run `/bin/bash`, tar, gzip and the other tools of the worker rootfs, but nothing in the REAPI action key named that rootfs. A release that changed a tool still served results produced by the old one. Since v0.3.4 only the server-owned `[actions] environment` version separated the cache, and a person had to remember to bump it. Google's remote build pins the container image digest in the platform properties, which is part of every action.

## Decision

- The rootfs content digest is the optional platform property `gang_action_environment`. Clients pin it; being in the `Command`, it is in the action digest and every cache key.
- A fleet *serves* the identity it is configured with plus every identity reported by a connected worker that can take a slot (not draining, cordoned or standby). Admission accepts a pin a candidate fleet serves and refuses any other with `FAILED_PRECONDITION`, an `ErrorInfo` and a `gang setup` hint. Queued or requeued work whose identity no candidate fleet serves any more fails the same way: at once when the worker serving it was retired, otherwise after one `worker_timeout`; the scheduler re-examines only identities whose serving count crossed zero, held by one timer per identity. Dispatch matches the pin against each worker's reported identity.
- The reconciler counts only matching workers as supply for work pinned to the fleet's identity: it scales out below the cap and swaps idle old workers at the cap, without a surge slot.
- The server is the only owner of the pin a client uses (`GET /v1/server`, rendered by `gang setup`). The repository stores no copy; Nix proves the digest deterministic.
- Requests without the pin stay valid, so the previous release's clients keep working. The v0.4.10 monorepo label `identity-roots-v1` is treated as no pin in v0.4.11 only.
- A client may not write the result of a pinned action, and an action and command that disagree on the pin are refused.

## Consequences

- A rootfs change, security patches included, changes the digest and so every pinned action key. Pinned clients pay one cold cache per rootfs change, the cost [ADR-61](adr-61-action-rootfs.md) rejected; nothing else invalidates it, and no manual `[actions] environment` bump is needed for them.
- Old-generation workers keep serving unpinned work and pins on their own identity through a rollout; pinned work for the new identity waits for new-generation workers.
- Unpinned clients are not protected; `gang doctor` flags them. The pin becomes mandatory, and the legacy label is removed, in v0.4.12 ([#196](https://github.com/leadingterm/gang/issues/196)), gated on `gang doctor` showing it adopted.

## Rejected alternatives

- Match the pin against the configured identity only: during a rollout it refuses pins that connected old workers can serve.
- Namespace the action cache by the controller's digest: during a rollout a worker on the old rootfs would store its results under the new namespace.
- Make the pin mandatory now: the upgrade qualification requires the previous release's clients to keep working.
- Make workers on another rootfs incompatible: they could no longer serve the unpinned clients of the mixed-version window.
- A repository-stored lock as the client pin: a source change would pin a digest the deployed server does not serve yet.
- Keep the manual `[actions] environment` bump as the only separation: it is what failed.
