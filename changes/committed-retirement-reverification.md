### Fixed

- A controller on AWS no longer verifies a worker's retirement approval against the provider's live membership again once the retirement is committed. Removal takes the instance out of its Auto Scaling group before terminating it, so every scale-in and replacement logged `worker fleet identity rejected`, counted `gang.control.worker.identity_mismatches{reason="provider"}` and failed one control step. The instance was still terminated; only the false failure and the alarm are gone.
