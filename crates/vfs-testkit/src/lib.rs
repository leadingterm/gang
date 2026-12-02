//! Deterministic fixtures for virtual filesystem tests.

mod clock;
mod quota;
mod source;

pub use clock::ManualClock;
pub use quota::{Charge, QuotaLedger};
pub use source::{Gate, Reply, ScriptedBody, ScriptedSource};
