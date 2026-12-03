use std::error::Error;
use std::fmt;

/// Categorizes failures without exposing backing identities to the filesystem client.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ViewError<Failure> {
    /// The name does not occur in its verified parent directory (`ENOENT`).
    Absent,
    /// Access was denied before examining the backing object (`EACCES`).
    Denied,
    /// The request was interrupted; this is not a backing failure.
    Interrupted,
    /// A terminal backing failure (`EIO`). Preserve the typed cause outside the filesystem.
    Backing(Failure),
}

impl<Failure> fmt::Display for ViewError<Failure> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::Absent => "name absent from directory",
            Self::Denied => "access denied",
            Self::Interrupted => "request interrupted",
            Self::Backing(_) => "virtual filesystem backing failed",
        })
    }
}

impl<Failure: Error + 'static> Error for ViewError<Failure> {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Backing(failure) => Some(failure),
            _ => None,
        }
    }
}
