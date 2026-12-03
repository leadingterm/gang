### Added
- Look up recent operation attempts by name, including measured queue, input, execution, and upload phases, redacted outcomes, and staging counts.

### Changed
- `WaitExecution` and operation attribution share terminal retention. By default completed operations are available for up to one hour, subject to a 384 MiB budget that evicts the oldest completions first.
