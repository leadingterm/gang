### Fixed

- On Linux, set `TCP_USER_TIMEOUT` on every connection the controller accepts on its public, worker and health listeners, to the new `[server.http2] keepalive_timeout` (default `20s`, the timeout hyper already used for keepalive pings). hyper's HTTP/2 keepalive could not close a peer that stopped reading its socket, because its GOAWAY waits behind the bytes the peer never reads, so such a connection held the responses queued for it until the peer's TCP connection ended; the kernel now aborts it after `keepalive_timeout` of stalled data. Other platforms have no such option and keep the old behaviour.

### Upgrade notes

- `[server.http2] keepalive_timeout` is new. Its default is hyper's former built-in value, so existing configurations keep their keepalive behaviour.
