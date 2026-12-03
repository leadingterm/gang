### Fixed

- A worker saturated by background CPU no longer blocks gate or interactive admission solely for that lower-priority usage. Same-tier pressure and physical memory and disk admission still apply.
- New Bazel targets use measured CPU history from their package and mnemonic before falling back to the cold-start estimate.
