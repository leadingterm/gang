### Fixed

- A blocked action that needs a drained worker now holds the worker that learned attempt
  durations project to free its resources first, instead of the least loaded one. On a
  saturated fleet it starts when the first suitable worker drains.
