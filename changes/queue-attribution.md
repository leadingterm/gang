### Added

- Log every queue wait and attempt of an action with the client's Bazel invocation id, target, mnemonic, operation, attempt and worker (`gang::scheduler::operation`), so a slow or cancelled action can be traced from a client's invocation id to its queue time and attempts.
- `gang.scheduler.pending.oldest_age` (seconds, by tier and reason) reports the longest any queued action has waited.

### Fixed

- Report queue time for actions that are cancelled or fail while queued. A build whose actions waited and were then cancelled showed `queued: 0s`, because queue time was only added when an action completed. Queue time now accrues when each wait ends, in `actionTime.queued` and the timeline.
- Reach placeable actions behind a long run of blocked ones. A dispatch scan stopped after `dispatch_scan_limit` blocked entries and restarted from the head every time, so actions beyond that point stayed `beyond_scan_limit` while workers had room. Every second scan now resumes where the previous one stopped.
