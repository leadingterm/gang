### Fixed

- A cache promotion that `main` has overtaken now ends as superseded, with a notice and a summary line, instead of failing
  the workflow run. It still retires and publishes nothing.
