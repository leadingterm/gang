//! The memory a plugin's configuration budgets inside the controller process.

use crate::Bytes;

/// Configuration facts the host reads to prove the controller's declared memory fits its limit.
/// `#[settings]` records the methods, so a composed configuration enum delegates every one of them
/// to the selected plugin's settings.
#[gang_macros::settings]
pub trait MemorySettings {
    /// Bytes of controller memory this plugin's configuration reserves for in-process caches and
    /// buffers; zero when it keeps none.
    fn declared_memory(&self) -> Bytes;
}
