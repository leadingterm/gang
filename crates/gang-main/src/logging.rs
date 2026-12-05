//! Process-wide tracing subscriber that writes to stderr.

use std::ffi::OsStr;
use std::io::{self, Write};

use gang_aws::EmfExporter;
use gang_config::MetricsConfig;
use opentelemetry::{KeyValue, global};
use opentelemetry_sdk::metrics::{PeriodicReader, SdkMeterProvider};

use tracing_subscriber::EnvFilter;
use tracing_subscriber::fmt::MakeWriter;
use tracing_subscriber::util::SubscriberInitExt;

use crate::errors::{MainError, Result};

/// Environment variable holding the log filter directive.
pub(crate) const LOG_ENV: &str = "GANG_LOG";
/// Filter directive used when `LOG_ENV` is unset or invalid.
const DEFAULT_DIRECTIVE: &str = "info";
pub(crate) const METRICS_READER_TASKS: usize = 1;

#[derive(Clone, Copy)]
pub(crate) enum MetricsRole {
    Server,
    Worker,
}

pub(crate) fn with_metrics<T>(
    role: MetricsRole,
    config: &MetricsConfig,
    run: impl FnOnce() -> T,
) -> T {
    run_with_metrics(role, config, io::stderr(), run)
}

fn run_with_metrics<T>(
    role: MetricsRole,
    config: &MetricsConfig,
    writer: impl Write + Send + 'static,
    run: impl FnOnce() -> T,
) -> T {
    let reader = PeriodicReader::builder(EmfExporter::new(config.namespace.as_str(), writer))
        .with_interval(config.interval.get())
        .build();
    let provider = SdkMeterProvider::builder().with_reader(reader).build();
    global::set_meter_provider(provider.clone());
    let starts = global::meter("gang.process")
        .u64_counter("gang.process.starts")
        .with_description("Gang processes started with a valid configuration")
        .build();
    let role = match role {
        MetricsRole::Server => "server",
        MetricsRole::Worker => "worker",
    };
    starts.add(1, &[KeyValue::new("role", role)]);
    let result = run();
    if let Err(error) = provider.shutdown() {
        tracing::warn!(%error, "final metrics export failed");
    }
    result
}

/// Installs the global subscriber; fails if one is already set.
///
/// `ansi` is the color decision of stderr, where the logs go: when it is false the logs never
/// hold escape codes.
pub(crate) fn init(ansi: bool) -> Result<()> {
    subscriber(
        ansi,
        filter(std::env::var_os(LOG_ENV).as_deref()),
        std::io::stderr,
    )
    .try_init()
    .map_err(|error| MainError::Logging(Box::new(error)))
}

/// Builds the filter from the value of `LOG_ENV`.
///
/// A valid directive is used as given; an absent, non-UTF-8, or invalid one falls back to
/// `DEFAULT_DIRECTIVE`.
fn filter(directive: Option<&OsStr>) -> EnvFilter {
    directive
        .and_then(OsStr::to_str)
        .and_then(|directive| EnvFilter::try_new(directive).ok())
        .unwrap_or_else(|| EnvFilter::new(DEFAULT_DIRECTIVE))
}

/// Builds a formatting subscriber that writes events to `writer`.
///
/// `ansi` controls whether the output carries escape codes.
fn subscriber<W>(ansi: bool, filter: EnvFilter, writer: W) -> impl tracing::Subscriber + Send + Sync
where
    W: for<'a> MakeWriter<'a> + Send + Sync + 'static,
{
    tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_ansi(ansi)
        .with_writer(writer)
        .finish()
}

#[cfg(test)]
mod tests {
    use std::ffi::OsStr;
    use std::io;
    use std::os::unix::ffi::OsStrExt;
    use std::sync::Arc;

    use opentelemetry::metrics::noop::NoopMeterProvider;
    use parking_lot::Mutex;
    use tracing_subscriber::fmt::MakeWriter;

    use super::{MetricsRole, filter, run_with_metrics, subscriber};

    /// In-memory sink shared between the subscriber and the test body.
    #[derive(Clone, Default)]
    struct SharedBuffer(Arc<Mutex<Vec<u8>>>);

    impl SharedBuffer {
        fn contents(&self) -> String {
            String::from_utf8_lossy(&self.0.lock()).into_owned()
        }
    }

    impl io::Write for SharedBuffer {
        fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
            self.0.lock().extend_from_slice(buf);
            Ok(buf.len())
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    impl<'a> MakeWriter<'a> for SharedBuffer {
        type Writer = SharedBuffer;

        fn make_writer(&'a self) -> Self::Writer {
            self.clone()
        }
    }

    #[test]
    fn global_meter_is_live_and_each_process_flushes_its_own_counts_on_exit() {
        let config = toml::from_str("interval = '1h'\nnamespace = 'Gang/startup-test'").unwrap();
        for (role, expected_role) in [
            (MetricsRole::Server, "server"),
            (MetricsRole::Worker, "worker"),
        ] {
            let sink = SharedBuffer::default();
            run_with_metrics(role, &config, sink.clone(), || {
                let counter = opentelemetry::global::meter("gang.startup_test")
                    .u64_counter("gang.startup_test.events")
                    .build();
                counter.add(2, &[]);
                assert!(
                    sink.contents().is_empty(),
                    "periodic export has not run yet"
                );
            });
            let output = sink.contents();
            let records: Vec<serde_json::Value> = output
                .lines()
                .map(|line| serde_json::from_str(line).expect("EMF JSON line"))
                .collect();
            assert_eq!(records.len(), 2);
            let start = records
                .iter()
                .find(|record| record["role"] == expected_role)
                .expect("process start");
            let timestamp = start["_aws"]["Timestamp"].as_u64().expect("timestamp");
            assert_eq!(
                *start,
                serde_json::json!({
                    "_aws": {"Timestamp": timestamp, "CloudWatchMetrics": [{
                        "Namespace": "Gang/startup-test", "Dimensions": [["role"]], "Metrics": [
                            {"Name": "gang.process.starts", "Unit": "Count", "StorageResolution": 1}
                        ]
                    }]},
                    "aggregation": "counter",
                    "role": expected_role,
                    "gang.process.starts": 1,
                })
            );
            assert!(
                records
                    .iter()
                    .any(|record| record["gang.startup_test.events"] == 2)
            );
        }
        opentelemetry::global::set_meter_provider(NoopMeterProvider::new());
    }

    #[test]
    fn plain_output_has_no_escape_codes() {
        let buffer = SharedBuffer::default();
        let sub = subscriber(false, filter(None), buffer.clone());
        gang_testkit::with_subscriber(sub, || {
            tracing::info!("plain message marker");
        });
        let output = buffer.contents();
        assert!(output.contains("plain message marker"), "{output:?}");
        assert!(!output.contains('\u{1b}'), "{output:?}");
    }

    #[test]
    fn ansi_output_has_escape_codes() {
        let buffer = SharedBuffer::default();
        let sub = subscriber(true, filter(None), buffer.clone());
        gang_testkit::with_subscriber(sub, || {
            tracing::info!("ansi message marker");
        });
        let output = buffer.contents();
        assert!(output.contains("ansi message marker"), "{output:?}");
        assert!(output.contains("\u{1b}["), "{output:?}");
    }

    #[test]
    fn warn_directive_drops_info_and_keeps_warn() {
        let buffer = SharedBuffer::default();
        let sub = subscriber(false, filter(Some(OsStr::new("warn"))), buffer.clone());
        gang_testkit::with_subscriber(sub, || {
            tracing::info!("dropped info marker");
            tracing::warn!("kept warn marker");
        });
        let output = buffer.contents();
        assert!(!output.contains("dropped info marker"), "{output:?}");
        assert!(output.contains("kept warn marker"), "{output:?}");
    }

    #[test]
    fn deprecated_input_links_warn_once_at_startup() -> crate::errors::Result<()> {
        use crate::config_file::{LoadedConfig, tests::VALID_LOCAL_CONFIG};

        let directory = tempfile::tempdir().expect("temporary directory");
        let path = directory.path().join("gang.toml");
        let buffer = SharedBuffer::default();
        let sub = subscriber(false, filter(Some(OsStr::new("warn"))), buffer.clone());
        gang_testkit::with_subscriber(sub, || {
            std::fs::write(&path, VALID_LOCAL_CONFIG).expect("configuration without input_links");
            LoadedConfig::load_for_startup(&path)?;
            assert!(buffer.contents().is_empty());
            let config = format!("{VALID_LOCAL_CONFIG}\n[execution]\ninput_links = \"break\"\n");
            std::fs::write(&path, config).expect("configuration with input_links");
            LoadedConfig::load(&path)?;
            assert!(buffer.contents().is_empty());
            LoadedConfig::load_for_startup(&path)?;
            let output = buffer.contents();
            assert_eq!(output.lines().count(), 1, "{output}");
            assert!(output.contains("execution.input_links"), "{output}");
            Ok(())
        })
    }

    #[test]
    fn invalid_directive_falls_back_to_info() {
        let buffer = SharedBuffer::default();
        let sub = subscriber(
            false,
            filter(Some(OsStr::new("not a [valid directive"))),
            buffer.clone(),
        );
        gang_testkit::with_subscriber(sub, || {
            tracing::info!("fallback info marker");
        });
        let output = buffer.contents();
        assert!(output.contains("fallback info marker"), "{output:?}");
    }

    #[test]
    fn non_utf8_directive_falls_back_to_info() {
        let buffer = SharedBuffer::default();
        let sub = subscriber(
            false,
            filter(Some(OsStr::from_bytes(b"\xff"))),
            buffer.clone(),
        );
        gang_testkit::with_subscriber(sub, || {
            tracing::info!("non-utf8 fallback marker");
        });
        let output = buffer.contents();
        assert!(output.contains("non-utf8 fallback marker"), "{output:?}");
    }
}
