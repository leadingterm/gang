### Changed

- `gang get`, Bazel's credential helper, no longer waits for a token refresh while the stored bearer token is usable. It answers from the stored file at once, without network and without waiting for the client lock, while more than `token_expiry_margin` (default 30s) of the token's life remains. Below `token_refresh_margin` (default 2m, at most 20% of the token's life) it also starts a detached background refresh. A token inside its expiry margin makes `gang get` wait for that refresh for at most `token_refresh_deadline` (default 8s), then fail with `TokenRefreshTimedOut` while the refresh goes on, so Bazel's retry finds the new token. The reply's `expires` is now the instant the token leaves its current zone rather than its own expiry, so Bazel asks again while a token is still answerable at once.
- `client.toml` gains `token_expiry_margin` and `token_refresh_deadline`. The deadline must stay below Bazel's default 10s `--credential_helper_timeout`.

### Upgrade notes

- Move clients to this release (the `gang` on developer machines and CI, including a pinned devshell `gang`) only after every controller of the deployment runs it. A v0.4.10 controller that is handing over refuses token requests until the handover ends (ADR-72 applies from this release on), so a cold `gang get` from this release that meets it fails after 8s with `TokenRefreshTimedOut` instead of waiting out the health window; Bazel's retry succeeds once the handover completes.
