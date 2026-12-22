//! Whether a node provides a capability its fleet grants to actions.

use gang_os::CounterError;
use gang_types::Capability;

/// A capability the node cannot provide, and the operating system's reason.
#[derive(Debug, thiserror::Error)]
#[error("the node cannot provide capability `{capability}`")]
pub struct ProbeFailure {
    /// The capability that was probed.
    pub capability: Capability,
    /// Why the hardware counter cannot be relied on.
    #[source]
    pub cause: CounterError,
}

/// Proves, on the node itself, a capability a fleet declares.
///
/// A fleet grants a capability to every action it runs; the probe lets each of its workers verify
/// that grant once at startup, so a declaration the hardware does not back stops the worker
/// before it registers instead of failing actions later. Probing is repeatable: the same node
/// answers the same way.
pub trait CapabilityProbe: Send + Sync {
    /// Checks that this node provides `capability`.
    ///
    /// # Errors
    ///
    /// [`ProbeFailure`] naming the capability and the operating system's refusal.
    fn probe(&self, capability: Capability) -> Result<(), ProbeFailure>;
}

/// The probe of the machine the process runs on.
///
/// Each capability is answered once here: [`Capability::Network`] depends on configuration
/// alone, which the sandbox file checks when it loads, so the host always provides it, and
/// [`Capability::PerfCounters`] needs an unprivileged user-space hardware instruction counter.
#[derive(Debug, Clone, Copy, Default)]
pub struct HostProbe;

impl CapabilityProbe for HostProbe {
    fn probe(&self, capability: Capability) -> Result<(), ProbeFailure> {
        match capability {
            Capability::Network => Ok(()),
            Capability::PerfCounters => gang_os::probe_instruction_counter()
                .map_err(|cause| ProbeFailure { capability, cause }),
        }
    }
}
