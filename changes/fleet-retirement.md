### Fixed

- AWS fleet writes use an independent deadline and reconcile ambiguous results from provider state. Leader renewals retry DynamoDB transaction conflicts within the renewal budget.
- Gang protects AWS workers from automatic scale-in and completes retirement from a fenced lifecycle record after a worker drain or provider proof.
  The deployment applies the safeguards before starting the new controller. If the controller starts first or a safeguard drifts, serving continues; fleet mutations pause and resume automatically after the next compliant observation.
  To roll back to v0.4.9, revert the whole `gang-bump` deployment revision, not just `release_tag`, and follow the [AWS fleet rollback procedure](docs/SPECIFICATION.md#aws-fleet-rollback-to-v049).
