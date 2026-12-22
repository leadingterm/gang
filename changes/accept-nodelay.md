### Fixed

- The controller's listeners (public, worker and health) now accept connections with `TCP_NODELAY`, as the dialer's connections already had. A server that answers in several small writes can be held by Nagle's algorithm until the peer's delayed acknowledgement; on loopback that added about 40 ms to every unary gRPC response (a single-blob `BatchReadBlobs`, `FindMissingBlobs`, `GetActionResult`) whatever the handler took. It has not been measured against production traffic.
