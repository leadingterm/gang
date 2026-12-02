use std::fmt;

/// An entry name is not a single filesystem component.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct InvalidName;

impl fmt::Display for InvalidName {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("invalid directory entry name")
    }
}

impl std::error::Error for InvalidName {}

/// A directory's entries are not in strictly increasing byte order.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct InvalidDirectory;

impl fmt::Display for InvalidDirectory {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("directory entries are not strictly ordered")
    }
}

impl std::error::Error for InvalidDirectory {}

/// A directory cursor is foreign to the requested directory or generation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct InvalidCookie;

impl fmt::Display for InvalidCookie {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("invalid directory cookie")
    }
}

impl std::error::Error for InvalidCookie {}

/// The generation has no unused logical node numbers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NodeIdsExhausted;

impl fmt::Display for NodeIdsExhausted {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("mount generation exhausted its node IDs")
    }
}

impl std::error::Error for NodeIdsExhausted {}
