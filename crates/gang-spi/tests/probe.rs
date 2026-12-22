//! The host probe and the scripted probe honor one contract.

use gang_spi::{CapabilityProbe, HostProbe};
use gang_testkit::ScriptedProbe;
use gang_testkit::probe_contract::probe_contract;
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
    probe_contract(&ScriptedProbe::default().failing(Capability::PerfCounters, NO_SUCH_DEVICE));
}

#[test]
fn the_host_always_provides_network() {
    assert!(HostProbe.probe(Capability::Network).is_ok());
}

#[test]
fn a_scripted_refusal_names_its_capability_and_errno() {
    let probe = ScriptedProbe::default().failing(Capability::PerfCounters, NO_SUCH_DEVICE);
    let failure = probe
        .probe(Capability::PerfCounters)
        .expect_err("scripted to fail");
    assert_eq!(failure.capability, Capability::PerfCounters);
    assert_eq!(failure.cause.raw_os_error(), Some(NO_SUCH_DEVICE));
    assert!(probe.probe(Capability::Network).is_ok());
}
