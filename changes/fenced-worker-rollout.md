### Fixed
- Roll AWS workers to the current launch generation under sustained load.
  Surge workers wait for a dispatch slot, replacements use fenced retirement,
  and deploy verification tracks rollout progress separately from controller readiness.
- Stop recording scale events when the provider did not change desired capacity.
