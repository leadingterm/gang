//! Ordinary Linux FUSE dispatch for an immutable, authorized lower tree.

#[cfg(any(target_os = "linux", test))]
mod dispatch;
#[cfg(any(target_os = "linux", test))]
mod inodes;
#[cfg(any(target_os = "linux", test))]
mod session;
#[cfg(any(target_os = "linux", test))]
mod wire;

#[cfg(any(target_os = "linux", test))]
pub use dispatch::HandleBudget;
#[cfg(any(target_os = "linux", test))]
pub use session::{Failure, Limits, Owner, Session};
