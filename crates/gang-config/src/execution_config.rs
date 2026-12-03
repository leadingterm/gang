//! The `[execution]` section: how `gang exec` prepares an action's inputs.

use serde::{Deserialize, Serialize};

/// The `[execution]` section: how `gang exec` prepares an action before it runs.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExecutionConfig {
    /// Deprecated no-op retained to protect v0.4.9 workers during a rollout; remove in #173.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    input_links: Option<LegacyInputLinks>,
    /// How read-only input trees are staged into an action directory. Defaults to `bind`.
    #[serde(default)]
    pub input_trees: InputTrees,
    /// Public egress policy, required by fleets that grant network access.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub egress: Option<gang_types::PublicEgressPolicy>,
}

impl ExecutionConfig {
    /// Whether the validated configuration explicitly uses the deprecated `input_links` key.
    #[must_use]
    pub fn has_legacy_input_links(&self) -> bool {
        self.input_links.is_some()
    }

    pub(crate) fn validate_input_links(&self) -> Result<(), InputLinksError> {
        if self.input_links == Some(LegacyInputLinks::Keep) {
            return Err(InputLinksError::Keep);
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
enum LegacyInputLinks {
    Break,
    Keep,
}

/// An unsafe value for the deprecated `execution.input_links` option.
#[derive(Debug, thiserror::Error, gang_types::Fix)]
pub enum InputLinksError {
    /// Previous-version workers can share writable CAS inodes when `keep` is set.
    #[error("execution.input_links = \"keep\" is unsafe for previous-version workers")]
    #[fix("set [execution] input_links = \"break\" throughout the v0.4.10 rollout")]
    Keep,
}

/// How read-only input trees are staged into an action directory.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum InputTrees {
    /// Read-only input trees are bind-mounted when the sandbox supports read-only binds.
    #[default]
    Bind,
    /// Stage private action files without binding cached input trees.
    Link,
    /// Input trees are mounted lazily as files are accessed.
    Lazy,
}

#[cfg(test)]
mod tests {
    use super::{ExecutionConfig, InputTrees};

    #[test]
    fn input_trees_defaults_to_bind_and_round_trips() -> Result<(), Box<dyn std::error::Error>> {
        let default: ExecutionConfig = toml::from_str("")?;
        assert_eq!(default.input_trees, InputTrees::Bind);

        let linked: ExecutionConfig = toml::from_str("input_trees = \"link\"")?;
        assert_eq!(linked.input_trees, InputTrees::Link);
        let rendered = toml::to_string(&linked)?;
        assert!(rendered.contains("input_trees = \"link\""), "{rendered}");
        assert_eq!(toml::from_str::<ExecutionConfig>(&rendered)?, linked);

        let lazy: ExecutionConfig = toml::from_str("input_trees = \"lazy\"")?;
        assert_eq!(lazy.input_trees, InputTrees::Lazy);
        assert_eq!(
            toml::from_str::<ExecutionConfig>(&toml::to_string(&lazy)?)?,
            lazy
        );

        assert!(toml::from_str::<ExecutionConfig>("input_trees = \"copy\"").is_err());
        Ok(())
    }
}
