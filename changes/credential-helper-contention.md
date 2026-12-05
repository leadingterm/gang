### Fixed

- Keep concurrent Bazel credential helpers from waiting behind a Gang token refresh while an
  unexpired bearer for the active login is available.
