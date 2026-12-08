### Fixed

- A worker opening its fast cache directory waits up to five seconds for an earlier holder of the directory lock to let go instead of failing at once with `Resource temporarily unavailable`. A restarted worker generation can find the lock still held by a copy of the descriptor that a just-forked child has not yet closed by exec. A second live worker on the same directory is still refused, now with `cache directory is locked by another holder`.
