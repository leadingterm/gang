### Fixed
- Roll AWS workers to the current launch generation under sustained load.
  Surge workers wait for a dispatch slot, replacements use fenced retirement,
  and deploy verification tracks rollout progress separately from controller readiness.
- Finish an already-drained stale worker's replacement without reopening admission.
  Keep desired capacity at cap when a backfill is needed, or spend the existing surge.
- Stop recording scale events when the provider did not change desired capacity.
