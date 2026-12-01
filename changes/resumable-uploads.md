### Fixed

- Preserve resumable ByteStream uploads across controller replacement using shared durable staging; active uploads continue through graceful handoff, committed blobs remain discoverable, and unknown uploads still return `NOT_FOUND`.
