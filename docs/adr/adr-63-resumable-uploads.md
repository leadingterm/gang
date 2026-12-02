# ADR-63: Keep resumable upload prefixes in the shared cache backend

## Status

Accepted. Extends ADR-62's cache contract and ADR-59's controller handoff.

## Context

Graceful HTTP/2 drain preserves an accepted Write stream, but a later Write or
QueryWriteStatus can reach a different controller. A process-local upload registry
cannot preserve that resource or its acknowledged offset across replacement.

## Decision

- CacheStorePort opens UploadSessionStore alongside its verified ContentStore.
  ControllerStores shares this handle between both ByteStream listeners.
- Stage decoded bytes before publishing their committed offset. Atomic offset
  comparisons serialize competing appends. Each compressed RPC starts a fresh decoder
  at its decoded offset, following REAPI's mixed subsequent wire offsets. Verify the
  complete staged prefix against the target digest before publishing CAS content.
- S3 uses immutable bounded chunk trees and an ETag-conditional head;
  filesystem staging uses a shared capacity lock, durable reservations and atomic offset heads.
  Sessions expire one day after creation. Connection loss and controller shutdown
  retain staging. Local staging is capped by the configured content-store byte budget,
  including per-session allocation overhead; expiry and interrupted reservations are
  reclaimed before capacity rejection. Rejection cleanup compares the writer's offset.
- Publish verified CAS content before deleting staging. QueryWriteStatus rechecks
  CAS after missing staging so a concurrent commit cannot make both appear absent.
  A well-formed upload absent from both returns committed size zero and incomplete;
  malformed and non-upload names return INVALID_ARGUMENT. Bazel queries after a
  retryable first-write failure and does not retry a NOT_FOUND status.

## Consequences

Uploads pay for durable staging and its cleanup as well as the final CAS write.
Streaming retains bounded buffers; final publication re-verifies the complete prefix.
S3's bucket lifecycle also removes unpublished chunks and objects left by failed cleanup.
The existing graceful drain remains responsible for completing live streams.

## Rejected alternatives

- Returning NOT_FOUND for an absent upload prevents Bazel from restarting a first write that never created staging.
- Waiting for open HTTP streams misses paused uploads between RPCs.
- Controller affinity cannot survive task removal or a client reconnect.
- Upload records in ActionCache conflate distinct resource lifecycles.
