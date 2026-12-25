### Changed

- The credential helper renews a bearer token at half of its life: `token_refresh_margin` now defaults to `5m` (2 minutes in v0.4.16) and `token_refresh_cap` to `50` (20 in v0.4.16), so a ten-minute token has five minutes to be renewed instead of two.
- The background renewal (`gang __refresh`), which nobody waits for, keeps trying until the stored token stops being usable, instead of giving up after the 10 s attempt and 35 s budget of an interactive command, so a slow link no longer ends a login whose token is still good.
- `gang login` and `gang doctor` no longer wait for a renewal in progress. A command that needs a token (`gang setup` among them) waits for it within `api_retry_budget` and says what the renewal is doing.
- `gang get` names what a renewal is stuck on when `the bearer token was not renewed within 8s` (looking up the server's name, connecting, setting up TLS, waiting for the server's answer, signing in with the identity provider), and, once an attempt has failed and been made again, how the latest one failed.

### Upgrade notes

- The client directory holds `renewal.json` and `renewal-lock` in v0.4.17. `refresh-failure.json` is no longer read or written: an existing one is ignored and may be deleted, and `gang doctor` reports a failure from `renewal.json`. After a rollback to v0.4.16 the client reads `refresh-failure.json` again, so delete a stale one.
- Clients of v0.4.16 and v0.4.17 can share a login directory. A v0.4.16 client takes the client lock for its whole exchange and knows nothing of the renewal lock, so if both renew at the same moment, an identity provider that refuses a refresh token it has already rotated could end the login.
- `token_refresh_margin`, `token_refresh_cap`, `http_timeout` and `api_retry_budget` in `client.toml` stay valid and a value you set still applies; settings that worked around a slow link can be dropped.
- `LoginPort::renew` takes a third argument, the `Patience` of a renewal that nobody waits for: implementors of the port outside this repository pass it on or ignore it. No server setting or wire message changes.
