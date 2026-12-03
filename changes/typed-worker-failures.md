### Fixed

- Preserve worker failure codes and details in remote execution responses. Retry transient
  `UNAVAILABLE` completions, but surface corrupt inputs and capacity failures without re-execution.
