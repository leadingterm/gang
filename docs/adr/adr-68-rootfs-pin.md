# ADR-68: Pin the worker rootfs in the action key

## Status

Accepted for v0.4.11; made mandatory in v0.4.12 ([#196](https://github.com/leadingterm/gang/issues/196)). Supersedes [ADR-61](adr-61-action-rootfs.md)'s request-identity and `[actions] environment` cache-namespace fallback, and the legacy-label sentence of [ADR-57](adr-57-requestable-capabilities.md).

## Context

Actions run `/bin/bash`, tar, gzip and the other tools of the worker rootfs, but nothing in the REAPI action key named that rootfs. A release that changed a tool still served results produced by the old one. Since v0.3.4 only the server-owned `[actions] environment` version separated the cache, and a person had to remember to bump it. Google's remote build pins the container image digest in the platform properties, which is part of every action.

## Decision

- The rootfs content digest is the mandatory platform property `gang_action_environment`. Every client pins it; being in the `Command`, it is in the action digest and every cache key.
- A fleet *serves* the identity it is configured with plus every identity reported by a connected worker that is not being retired. Admission requires the property (`INVALID_ARGUMENT` with a `gang setup` hint when absent or malformed, including the retired v0.4.10 label `identity-roots-v1`), accepts a pin a candidate fleet serves, and refuses any other with `FAILED_PRECONDITION`, an `ErrorInfo` and a `gang setup` hint. Every admission refusal is counted in `gang.scheduler.admission.refusals` by typed `reason`. Queued or requeued work whose identity no candidate fleet serves any more fails the same way: at once when the worker serving it was retired, otherwise after one `worker_timeout`. Dispatch matches the pin against each worker's reported identity.
- The reconciler counts only matching workers as supply for work pinned to the fleet's identity: it scales out below the cap and swaps idle old workers at the cap, without a surge slot.
- The server is the only owner of the pin a client uses (`GET /v1/server`, rendered by `gang setup`). The repository stores no copy; Nix proves the digest deterministic.
- A client may never write an `ActionCache` result (missing or malformed pins return `INVALID_ARGUMENT`, valid pins return `PERMISSION_DENIED`), and an action and command that disagree on the pin are refused.
- Because every action is pinned, the manual `[actions] environment` cache namespace fallback is removed.

## Consequences

- A rootfs change, security patches included, changes the digest and so every action key. Clients pay one cold cache per rootfs change, the cost [ADR-61](adr-61-action-rootfs.md) rejected; nothing else invalidates it, and no manual `[actions] environment` bump exists.
- Old-generation workers keep serving pins on their own identity through a rollout; work pinned to the new identity waits for new-generation workers.
- Unpinned clients are refused at admission with a `gang setup` hint and counted under `gang.scheduler.admission.refusals{reason="unpinned"}`.

## Rejected alternatives

- Match the pin against the configured identity only: during a rollout it refuses pins that connected old workers can serve.
- Namespace the action cache by the controller's digest: during a rollout a worker on the old rootfs would store its results under the new namespace.
- Make the pin mandatory now: the upgrade qualification requires the previous release's clients to keep working.
- Make workers on another rootfs incompatible: they could no longer serve the unpinned clients of the mixed-version window.
- A repository-stored lock as the client pin: a source change would pin a digest the deployed server does not serve yet.
- Keep the manual `[actions] environment` bump as the only separation: it is what failed.
