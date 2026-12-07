### Fixed

- Learned memory history keeps measured peaks and kill samples; the current fleet capacity bounds them only when an action is fitted.
  A controller restart, a fleet losing its last worker or a smaller worker joining no longer lowers them permanently, which refitted large actions too small and got them OOM-killed.
