### Added

- `gang.runtime.delay`, a histogram in seconds labeled by `kind` = `control` | `data`: how late each runtime woke a timer that was due every 10 ms. Its **Maximum** over a collection is the longest time one task held a thread of that runtime without awaiting, to within 10 ms, so a stall shows up in CloudWatch instead of only as a gap in the logs.
