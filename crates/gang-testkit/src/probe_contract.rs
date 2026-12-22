//! The contract of a [`CapabilityProbe`], written once for the host and for the scripted probe
//! that tests drive instead of hardware.
//!
//! A probe answers every capability, answers the same way each time it is asked, and names the
//! probed capability and an operating-system cause in every refusal.

use gang_spi::CapabilityProbe;
use gang_types::Capability;

/// How many times each capability is probed, enough to expose a probe that leaks a descriptor.
const REPEATS: usize = 2048;

/// Checks that `probe` is repeatable and that its refusals name the capability and carry an
/// operating-system error.
///
/// # Panics
///
/// Panics when a probe changes its answer, names a different capability in a refusal, or
/// refuses without an operating-system cause.
pub fn probe_contract<P: CapabilityProbe>(probe: &P) {
    for capability in Capability::ALL {
        let first = outcome(probe, capability);
        for attempt in 1..REPEATS {
            assert_eq!(
                outcome(probe, capability),
                first,
                "probing `{capability}` changed its answer on attempt {attempt}"
            );
        }
    }
}

/// The probe's answer: `None` when the capability is provided, else the refusal's errno.
fn outcome<P: CapabilityProbe>(probe: &P, capability: Capability) -> Option<i32> {
    let failure = probe.probe(capability).err()?;
    assert_eq!(
        failure.capability, capability,
        "a refusal names the capability it was asked about"
    );
    let errno = failure.cause.raw_os_error();
    assert!(
        errno.is_some(),
        "a refusal of `{capability}` carries an operating-system error, got {:?}",
        failure.cause
    );
    errno
}
