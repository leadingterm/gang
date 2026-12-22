//! A capability probe that answers from a script instead of hardware.

use std::collections::BTreeMap;
use std::io;

use gang_os::CounterError;
use gang_spi::{CapabilityProbe, ProbeFailure};
use gang_types::Capability;

/// How a scripted capability fails.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Refusal {
    /// The kernel refuses to open the counter with this errno.
    Open(i32),
    /// The counter opens but counts nothing.
    CountsNothing,
}

/// A [`CapabilityProbe`] that provides every capability except those scripted to fail, so tests
/// choose the node a worker believes it runs on.
#[derive(Debug, Clone, Default)]
pub struct ScriptedProbe {
    refused: BTreeMap<Capability, Refusal>,
}

impl ScriptedProbe {
    /// Scripts `capability` to be refused as `refusal`.
    #[must_use]
    pub fn failing(mut self, capability: Capability, refusal: Refusal) -> Self {
        self.refused.insert(capability, refusal);
        self
    }
}

impl CapabilityProbe for ScriptedProbe {
    fn probe(&self, capability: Capability) -> Result<(), ProbeFailure> {
        let Some(&refusal) = self.refused.get(&capability) else {
            return Ok(());
        };
        let cause = match refusal {
            Refusal::Open(errno) => CounterError::Open(io::Error::from_raw_os_error(errno)),
            Refusal::CountsNothing => CounterError::CountsNothing,
        };
        Err(ProbeFailure { capability, cause })
    }
}
