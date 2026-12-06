//! The `[execution]` section: how `gang exec` prepares an action's inputs.

use gang_types::WorkerReads;
use serde::{Deserialize, Serialize};

/// The `[execution]` section: how `gang exec` prepares an action before it runs.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, WorkerReads)]
#[serde(deny_unknown_fields)]
pub struct ExecutionConfig {
    /// How read-only input trees are staged into an action directory. Defaults to `bind`.
    #[serde(default)]
    #[worker_reads(worker)]
    pub input_trees: InputTrees,
    /// Public egress policy, required by fleets that grant network access.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[worker_reads(nested, presence)]
    pub egress: Option<gang_types::PublicEgressPolicy>,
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
    use gang_types::{WorkerReads, worker_paths, worker_present_paths};

    use super::{ExecutionConfig, InputTrees};

    #[test]
    fn worker_reads_pin_the_execution_classification() {
        let mut paths = Vec::new();
        worker_paths("execution", ExecutionConfig::FIELDS, &mut paths);
        paths.sort();
        assert_eq!(
            paths,
            [
                "execution.egress.dns_servers",
                "execution.egress.protected_networks",
                "execution.egress.setup_timeout",
                "execution.input_trees",
            ]
        );
    }

    #[test]
    fn an_egress_table_is_read_by_its_presence() {
        let mut present = Vec::new();
        worker_present_paths("execution", ExecutionConfig::FIELDS, &mut present);
        assert_eq!(present, ["execution.egress"]);
    }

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
