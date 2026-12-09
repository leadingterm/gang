### Changed

- Every remote execution request must now pin the worker rootfs with `gang_action_environment`. Requests without the pin are refused with `INVALID_ARGUMENT` and a `gang setup` fix hint, and every admission refusal is counted in `gang.scheduler.admission.refusals` by typed `reason`.

### Removed

- The v0.4.10 legacy label `identity-roots-v1` is no longer accepted as an unpinned action and is now refused as a malformed rootfs pin.
- The unpinned dispatch and ActionCache client-write paths, together with the manual `[actions] environment` cache namespace fallback, are removed.
