### Fixed

- Reserve worker fast CAS space before downloading so concurrent fetches cannot force eager callers to download the same object again after losing cache admission.
