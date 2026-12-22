//! The host probe and the scripted probe honor one contract.

use gang_os::CounterError;
use gang_spi::{CapabilityProbe, HostProbe};
use gang_testkit::probe_contract::probe_contract;
use gang_testkit::{Refusal, ScriptedProbe};
use gang_types::Capability;

/// `ENOENT` on Linux; the scripted probe carries any errno.
const NO_SUCH_DEVICE: i32 = 2;

#[test]
fn the_host_probe_honors_the_contract() {
    probe_contract(&HostProbe);
}

#[test]
fn the_scripted_probe_honors_the_contract() {
    probe_contract(&ScriptedProbe::default());
    for refusal in [Refusal::Open(NO_SUCH_DEVICE), Refusal::CountsNothing] {
        probe_contract(&ScriptedProbe::default().failing(Capability::PerfCounters, refusal));
    }
}

#[test]
fn the_host_always_provides_network() {
    assert!(HostProbe.probe(Capability::Network).is_ok());
}

#[test]
fn a_scripted_refusal_names_its_capability_and_reason() {
    let opening =
        ScriptedProbe::default().failing(Capability::PerfCounters, Refusal::Open(NO_SUCH_DEVICE));
    let failure = opening
        .probe(Capability::PerfCounters)
        .expect_err("scripted to fail");
    assert_eq!(failure.capability, Capability::PerfCounters);
    assert!(
        matches!(&failure.cause, CounterError::Open(source) if source.raw_os_error() == Some(NO_SUCH_DEVICE)),
        "{:?}",
        failure.cause
    );
    assert!(opening.probe(Capability::Network).is_ok());

    let zero = ScriptedProbe::default().failing(Capability::PerfCounters, Refusal::CountsNothing);
    let failure = zero
        .probe(Capability::PerfCounters)
        .expect_err("scripted to fail");
    assert!(matches!(failure.cause, CounterError::CountsNothing));
}
