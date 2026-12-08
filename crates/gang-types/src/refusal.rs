//! Explanations for requests that no fleet accepts.

use std::borrow::Cow;
use std::fmt::{self, Display, Formatter};

use crate::Fix;

/// Operator guidance for a rootfs pin that is missing, that no fleet serves or that is malformed.
const ENVIRONMENT_FIX: &str =
    "run `gang setup` to pin the current rootfs, or update the pin your workspace carries";

/// Why no fleet accepts a request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Refusal {
    /// An undeclared request property.
    Unknown {
        /// The unrecognized property name.
        key: String,
    },
    /// A capability value is malformed.
    InvalidCapability {
        /// The requested property.
        key: &'static str,
        /// The malformed value.
        requested: String,
        /// The closed-enum parser error.
        error: crate::UnknownVariantError,
    },
    /// A property is incompatible with the baseline-eligible fleets.
    Incompatible {
        /// The requested property.
        key: &'static str,
        /// The requested value.
        requested: String,
        /// Fleets eligible before applying this property, in preference order.
        fleets: Vec<String>,
    },
    /// A minimum key asks for more than the largest fleet offers.
    Minimum {
        /// The requested property.
        key: &'static str,
        /// The requested value.
        requested: String,
        /// The largest limit offered by a fleet.
        largest: u64,
    },
    /// A minimum key has a value that is not a non-negative integer.
    InvalidMinimum {
        /// The requested property.
        key: &'static str,
        /// The requested value.
        requested: String,
    },
    /// An exact key asks for a value no fleet declares.
    Exact {
        /// The requested property.
        key: &'static str,
        /// The requested value.
        requested: String,
        /// Distinct fleet values, sorted in ascending order.
        offered: Vec<String>,
    },
    /// A request does not pin a worker rootfs: its workspace was not set up for this server.
    Unpinned,
    /// A request pins a worker rootfs that no eligible fleet runs: the client's pin is stale or
    /// not Gang's.
    Environment {
        /// The pinned identity.
        requested: String,
        /// The distinct identities the fleets serve now, sorted in ascending order.
        offered: Vec<String>,
    },
    /// A request pins something other than a rootfs identity.
    InvalidEnvironment {
        /// The pinned value.
        requested: String,
    },
    /// Every key holds on some fleet, but no single fleet holds them all.
    Combination,
}

impl Refusal {
    /// The bounded, typed reason a refusal is counted under.
    #[must_use]
    pub const fn reason(&self) -> &'static str {
        match self {
            Self::Unknown { .. } => "unknown_property",
            Self::InvalidCapability { .. } => "invalid_capability",
            Self::Incompatible { .. } => "incompatible",
            Self::Minimum { .. } => "minimum",
            Self::InvalidMinimum { .. } => "invalid_minimum",
            Self::Exact { .. } => "exact",
            Self::Unpinned => "unpinned",
            Self::Environment { .. } => "unknown_identity",
            Self::InvalidEnvironment { .. } => "invalid_identity",
            Self::Combination => "combination",
        }
    }
}

impl Display for Refusal {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        match self {
            Self::Unknown { key } => write!(f, "unknown property {key}"),
            Self::InvalidCapability { key, error, .. } => write!(f, "{key}: {error}"),
            Self::Incompatible {
                key,
                requested,
                fleets,
            } => write!(
                f,
                "{key} {requested} matches no eligible fleet (eligible fleets: {})",
                fleets.join(", ")
            ),
            Self::Minimum {
                key,
                requested,
                largest,
            } => {
                write!(
                    f,
                    "{key} {requested} is above the largest fleet's {largest}"
                )
            }
            Self::InvalidMinimum { key, requested } => {
                write!(f, "{key} {requested} is not a non-negative integer")
            }
            Self::Exact {
                key,
                requested,
                offered,
            } if offered.is_empty() => {
                write!(
                    f,
                    "{key} {requested} matches no fleet (no fleet declares {key})"
                )
            }
            Self::Exact {
                key,
                requested,
                offered,
            } => {
                write!(f, "{key} {requested} matches no fleet (fleets offer ")?;
                for (index, value) in offered.iter().enumerate() {
                    if index != 0 {
                        f.write_str(", ")?;
                    }
                    f.write_str(value)?;
                }
                f.write_str(")")
            }
            Self::Unpinned => write!(
                f,
                "{} is required: every action pins the worker rootfs it runs on",
                crate::property::ACTION_ENVIRONMENT,
            ),
            Self::Environment { requested, offered } => write!(
                f,
                "{} {requested} matches no fleet that serves it (serving {})",
                crate::property::ACTION_ENVIRONMENT,
                offered.join(", ")
            ),
            Self::InvalidEnvironment { requested } => write!(
                f,
                "{} {requested} is not a rootfs identity: expected 64 lowercase hexadecimal digits or host:<name>",
                crate::property::ACTION_ENVIRONMENT,
            ),
            Self::Combination => f.write_str("no single fleet accepts every requested property"),
        }
    }
}

impl Fix for Refusal {
    fn fix(&self) -> Option<Cow<'static, str>> {
        match self {
            Self::Unpinned | Self::Environment { .. } | Self::InvalidEnvironment { .. } => {
                Some(Cow::Borrowed(ENVIRONMENT_FIX))
            }
            Self::Unknown { .. }
            | Self::InvalidCapability { .. }
            | Self::Incompatible { .. }
            | Self::Minimum { .. }
            | Self::InvalidMinimum { .. }
            | Self::Exact { .. }
            | Self::Combination => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn environment_names_the_identities_fleets_serve() {
        let refusal = Refusal::Environment {
            requested: "host:old".to_owned(),
            offered: vec!["host:a".to_owned(), "host:b".to_owned()],
        };
        assert_eq!(
            refusal.to_string(),
            "gang_action_environment host:old matches no fleet that serves it (serving host:a, host:b)"
        );
    }

    #[test]
    fn unpinned_names_the_property_and_the_fix() {
        assert_eq!(
            Refusal::Unpinned.to_string(),
            "gang_action_environment is required: every action pins the worker rootfs it runs on"
        );
        assert_eq!(Refusal::Unpinned.fix().as_deref(), Some(ENVIRONMENT_FIX));
        assert_eq!(Refusal::Unpinned.reason(), "unpinned");
    }

    #[test]
    fn invalid_environment_names_the_expected_form() {
        let refusal = Refusal::InvalidEnvironment {
            requested: "identity-roots-v1".to_owned(),
        };
        assert_eq!(
            refusal.to_string(),
            "gang_action_environment identity-roots-v1 is not a rootfs identity: expected 64 lowercase hexadecimal digits or host:<name>"
        );
    }

    #[test]
    fn environment_refusals_suggest_pinning_the_current_rootfs() {
        let environment = Refusal::Environment {
            requested: "host:old".to_owned(),
            offered: Vec::new(),
        };
        let invalid = Refusal::InvalidEnvironment {
            requested: "x".to_owned(),
        };
        for refusal in [environment, invalid] {
            assert_eq!(refusal.fix().as_deref(), Some(ENVIRONMENT_FIX));
        }
    }

    #[test]
    fn other_refusals_have_no_fix() {
        assert_eq!(Refusal::Combination.fix(), None);
        let unknown = Refusal::Unknown {
            key: "colour".to_owned(),
        };
        assert_eq!(unknown.fix(), None);
    }
}
