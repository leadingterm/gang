use crate::errors::NodeIdsExhausted;

/// Namespace of one immutable root on one mount.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct MountGeneration {
    mount: u64,
    generation: u64,
}

impl MountGeneration {
    /// Creates a namespace. The caller must not reuse this pair for a different root.
    #[must_use]
    pub const fn new(mount: u64, generation: u64) -> Self {
        Self { mount, generation }
    }
}

/// Identity of one path entry, independent of its content or directory object identity.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct NodeId {
    generation: MountGeneration,
    number: u64,
}

impl NodeId {
    /// Returns the immutable root namespace that owns this node.
    #[must_use]
    pub const fn generation(self) -> MountGeneration {
        self.generation
    }
}

/// Allocates node identities without recycling them within a generation.
///
/// The caller indexes these by parent and entry, retaining each mapping while referenced.
#[derive(Debug)]
pub struct NodeIds {
    generation: MountGeneration,
    last: u64,
}

impl NodeIds {
    /// Creates the sole allocator for this mount generation.
    #[must_use]
    pub const fn new(generation: MountGeneration) -> Self {
        Self {
            generation,
            last: 0,
        }
    }

    /// Returns the identity reserved for the root node.
    #[must_use]
    pub const fn root(&self) -> NodeId {
        NodeId {
            generation: self.generation,
            number: 0,
        }
    }

    /// Assigns a fresh identity to an entry not retained in the caller's inode index.
    ///
    /// # Errors
    ///
    /// Returns [`NodeIdsExhausted`] instead of reusing a node number on overflow.
    pub fn allocate(&mut self) -> Result<NodeId, NodeIdsExhausted> {
        self.last = self.last.checked_add(1).ok_or(NodeIdsExhausted)?;
        Ok(NodeId {
            generation: self.generation,
            number: self.last,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::{MountGeneration, NodeIds, NodeIdsExhausted};

    #[test]
    fn identities_distinguish_entries_mounts_and_generations() {
        let mut nodes = NodeIds::new(MountGeneration::new(1, 1));
        assert_ne!(nodes.allocate().unwrap(), nodes.allocate().unwrap());
        assert_ne!(
            nodes.root(),
            NodeIds::new(MountGeneration::new(1, 2)).root()
        );
        assert_ne!(
            nodes.root(),
            NodeIds::new(MountGeneration::new(2, 1)).root()
        );
    }

    #[test]
    fn exhaustion_does_not_reuse_an_id() {
        let mut nodes = NodeIds::new(MountGeneration::new(1, 1));
        nodes.last = u64::MAX - 1;
        assert!(nodes.allocate().is_ok());
        assert_eq!(nodes.allocate(), Err(NodeIdsExhausted));
        assert_eq!(nodes.allocate(), Err(NodeIdsExhausted));
    }
}
