//! The names of the metrics the deployment module alarms on. `metrics.json` in the module is the
//! other owner Terraform reads; the test below keeps the two equal, so renaming an instrument
//! cannot silently leave its alarm watching nothing.

/// Per fleet, whether a rollout is stalled, by reason.
pub(crate) const ROLLOUT_STALLED: &str = "gang.control.worker.rollout_stalled";
/// Per fleet, whether the target launch generation was known on the latest pass.
pub(crate) const ROLLOUT_GENERATION_KNOWN: &str = "gang.control.worker.rollout_generation_known";
/// Instances removed without a worker ever registering, by fleet and instance type.
pub(crate) const START_FAILURES: &str = "gang.control.fleet.start_failures";
/// Consecutive failed attempts to start a worker, by fleet.
pub(crate) const STARTUP_STRIKES: &str = "gang.control.fleet.startup_strikes";

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use super::{ROLLOUT_GENERATION_KNOWN, ROLLOUT_STALLED, START_FAILURES, STARTUP_STRIKES};

    #[test]
    fn the_deployment_module_alarms_on_the_names_the_controller_exports()
    -> Result<(), serde_json::Error> {
        let pinned: BTreeMap<String, String> = serde_json::from_str(include_str!(
            "../../../infra/terraform/modules/deployment/metrics.json"
        ))?;
        let exported: BTreeMap<String, String> = [
            ("rollout_stalled", ROLLOUT_STALLED),
            ("rollout_generation_known", ROLLOUT_GENERATION_KNOWN),
            ("start_failures", START_FAILURES),
            ("startup_strikes", STARTUP_STRIKES),
        ]
        .into_iter()
        .map(|(key, name)| (key.to_owned(), name.to_owned()))
        .collect();
        assert_eq!(
            pinned, exported,
            "metrics.json must name what the controller exports"
        );
        Ok(())
    }
}
