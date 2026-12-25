### Changed

- The credential helper survives a slow link. A bearer token is now renewed at half of its life (`token_refresh_margin` defaults to `5m` and `token_refresh_cap` to `50`; a token of an hour is renewed five minutes before its end), so a ten-minute token has five minutes to be renewed instead of two. The background renewal (`gang __refresh`), which nobody waits for, is no longer held to the 10 s attempt and 35 s budget of an interactive command: it may take until the stored token leaves its stale zone. A connection (name, TCP, TLS) that has not come up within half of the time left, but at least `http_timeout`, is begun again on a new connection; once the request is sent the renewal waits for the answer. The identity-provider call that precedes it when the ID token has lapsed gets the same time. Interactive commands keep the short limits, and a renewal of an expiring or absent token takes the `api_retry_budget` (35s) as its window.
- A renewal that queued behind another one's failed exchange ends with that failure instead of making an exchange of its own.
- `gang get` names what the renewal is stuck on when `the bearer token was not renewed within 8s` (looking up the server's name, connecting, setting up TLS, waiting for the server's answer, signing in with the identity provider), from the new `refresh-progress.json` in the client directory.

### Upgrade notes

- `LoginPort::renew` takes a third argument, the time a renewal that nobody waits for may take; implementors of the port outside this repository pass it on or ignore it.
- Settings that worked around a slow link (`token_refresh_margin`, `token_refresh_cap`, `http_timeout`, `api_retry_budget` in `client.toml`) stay valid; drop them once this release is in use.
