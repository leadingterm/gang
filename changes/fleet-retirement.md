### Fixed

- AWS fleet writes use an independent deadline and reconcile ambiguous results from provider state. Leader renewals retry DynamoDB transaction conflicts within the renewal budget.
- Gang protects AWS workers from automatic scale-in and completes retirement from a fenced lifecycle record after a worker drain or provider proof.

The deployment applies the worker group safeguards before starting the new controller. If the controller starts first or a safeguard drifts, serving continues; fleet mutations pause and resume automatically after the next compliant observation.

Before rolling AWS deployments back to v0.4.9, follow the [AWS fleet rollback procedure](docs/SPECIFICATION.md#aws-fleet-rollback-to-v049) to finish detached-instance cleanup and replace irreversibly drained workers. Roll back the Terraform module, configuration, controller image and worker AMIs together.
