//! A capability probe that answers from a script instead of hardware.

use std::collections::BTreeMap;
use std::io;

use gang_spi::{CapabilityProbe, ProbeFailure};
use gang_types::Capability;

/// A [`CapabilityProbe`] that provides every capability except those scripted to fail with an
/// errno, so tests choose the node a worker believes it runs on.
#[derive(Debug, Clone, Default)]
pub struct ScriptedProbe {
    refused: BTreeMap<Capability, i32>,
}

impl ScriptedProbe {
    /// Scripts `capability` to be refused with `errno`.
    #[must_use]
    pub fn failing(mut self, capability: Capability, errno: i32) -> Self {
        self.refused.insert(capability, errno);
        self
    }
}

impl CapabilityProbe for ScriptedProbe {
    fn probe(&self, capability: Capability) -> Result<(), ProbeFailure> {
        match self.refused.get(&capability) {
            None => Ok(()),
            Some(&errno) => Err(ProbeFailure {
                capability,
                cause: io::Error::from_raw_os_error(errno),
            }),
        }
    }
}
