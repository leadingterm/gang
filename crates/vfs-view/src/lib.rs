//! Immutable namespace primitives for an authorized virtual filesystem root.

mod directory;
mod errors;
mod index;
mod node;

pub use directory::{Attributes, Directory, DirectoryCookie, DirectoryPage, Entry, EntryKind};
pub use errors::{InvalidCookie, InvalidDirectory, InvalidName, NodeIdsExhausted};
pub use index::DirectoryIndex;
pub use node::{MountGeneration, NodeId, NodeIds};
