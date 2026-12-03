use gang_spi::InstanceGeneration;

use crate::TestResult;

/// Evidence available for an instance's launch generation.
#[derive(Debug, Clone, Copy)]
pub enum GenerationCase {
    /// The instance has no generation evidence.
    Missing,
    /// The instance uses the current generation.
    Current,
    /// The instance uses a previous generation.
    Previous,
}

/// Checks how a provisioner classifies instance generation evidence.
///
/// # Errors
/// Returns an error from the provider observation.
///
/// # Panics
/// Panics when an observation does not match the generation contract.
pub fn assert_generation_contract(
    mut observe: impl FnMut(GenerationCase) -> TestResult<InstanceGeneration>,
) -> TestResult {
    for (case, expected) in [
        (GenerationCase::Current, InstanceGeneration::Current),
        (GenerationCase::Previous, InstanceGeneration::Stale),
        (GenerationCase::Missing, InstanceGeneration::Unknown),
    ] {
        assert_eq!(observe(case)?, expected, "generation case: {case:?}");
    }
    Ok(())
}
