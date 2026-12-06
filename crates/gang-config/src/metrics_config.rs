//! The `[metrics]` section shared by server and worker processes.

use gang_types::{BoundedDuration, NANOS_PER_SECOND, WorkerReads};
use serde::{Deserialize, Deserializer, Serialize};

/// The metric export interval, in whole seconds from 1 second to 1 hour.
pub type MetricsInterval = BoundedDuration<NANOS_PER_SECOND, 1, 3600>;

const DEFAULT_INTERVAL: MetricsInterval = MetricsInterval::from_units(10);
const DEFAULT_NAMESPACE: &str = "Gang";

/// A `CloudWatch` metric namespace, distinct from the log group and dimensions.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(transparent)]
pub struct MetricsNamespace(String);

impl MetricsNamespace {
    /// Returns the namespace to use in metric directives.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl<'de> Deserialize<'de> for MetricsNamespace {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let name = String::deserialize(deserializer)?;
        if name.trim().is_empty()
            || name.len() > 255
            || name.starts_with(':')
            || name.starts_with("AWS/")
            || !name
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || b".-_/#: ".contains(&byte))
        {
            return Err(serde::de::Error::custom(
                "invalid CloudWatch metric namespace",
            ));
        }
        Ok(Self(name))
    }
}

/// Settings of periodic metric export. The section may be omitted.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, WorkerReads)]
#[serde(deny_unknown_fields, default)]
pub struct MetricsConfig {
    /// How often to collect and export metrics. Defaults to ten seconds.
    #[worker_reads(worker)]
    pub interval: MetricsInterval,
    /// `CloudWatch` namespace. Managed deployments use `Gang/<deployment>`.
    #[worker_reads(worker)]
    pub namespace: MetricsNamespace,
}

impl Default for MetricsConfig {
    fn default() -> Self {
        Self {
            interval: DEFAULT_INTERVAL,
            namespace: MetricsNamespace(DEFAULT_NAMESPACE.into()),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use gang_types::{WorkerReads, worker_paths};
    use super::MetricsConfig;

    #[test]
    fn worker_reads_pin_the_metrics_classification() {
        let mut paths = Vec::new();
        worker_paths("metrics", MetricsConfig::FIELDS, &mut paths);
        paths.sort();
        assert_eq!(
            paths,
            ["metrics.interval", "metrics.namespace"]
        );
    }

    #[test]
    fn interval_is_bounded_in_whole_seconds() {
        for (input, seconds) in [("", 10), ("interval = '1s'", 1), ("interval = '1h'", 3600)] {
            let config: MetricsConfig = toml::from_str(input).expect("valid metrics config");
            assert_eq!(config.interval.get(), Duration::from_secs(seconds));
        }
        for interval in ["0s", "1500ms", "3601s"] {
            assert!(toml::from_str::<MetricsConfig>(&format!("interval = '{interval}'")).is_err());
        }
    }

    #[test]
    fn namespace_validates_cloudwatch_names() {
        let config: MetricsConfig = toml::from_str("namespace = 'Gang/build-prod'").unwrap();
        assert_eq!(config.namespace.as_str(), "Gang/build-prod");
        for namespace in ["", "  ", ":gang", "AWS/Gang", "Gang/β", "Gang/a@b"] {
            assert!(
                toml::from_str::<MetricsConfig>(&format!("namespace = '{namespace}'")).is_err()
            );
        }
        assert!(
            toml::from_str::<MetricsConfig>(&format!("namespace = '{}'", "a".repeat(256))).is_err()
        );
    }
}
