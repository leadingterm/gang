### Fixed

- Preserve worker failure codes and details in remote execution responses. Retry transient
  failures from current and older workers, retry capacity failures on available workers, and
  surface corruption and other permanent failures without another attempt.
