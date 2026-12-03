//! The `[metrics]` section shared by server and worker processes.

use gang_types::{BoundedDuration, NANOS_PER_SECOND};
use serde::{Deserialize, Serialize};

/// The metric export interval, in whole seconds from 1 second to 1 hour.
pub type MetricsInterval = BoundedDuration<NANOS_PER_SECOND, 1, 3600>;

/// Settings of periodic metric export. The section may be omitted.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct MetricsConfig {
    /// How often to collect and export metrics. Defaults to ten seconds.
    pub interval: MetricsInterval,
}

impl MetricsConfig {
    pub(crate) fn is_default(&self) -> bool {
        *self == Self::default()
    }
}

impl Default for MetricsConfig {
    fn default() -> Self {
        Self {
            interval: MetricsInterval::from_units(10),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::MetricsConfig;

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
}
