//! Deterministic fixtures for virtual filesystem tests.

mod clock;
mod kernel;
mod quota;
mod source;

pub use clock::ManualClock;
pub use kernel::{KernelReply, RequestReply, ScriptedKernel};
pub use quota::{Charge, QuotaLedger};
pub use source::{Gate, Reply, ScriptedBody, ScriptedSource};
