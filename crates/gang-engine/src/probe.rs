//! An in-memory OpenTelemetry reader for tests, exporting with the delta temporality the
//! production exporter uses, so that a test sees what a delta-exporting backend would.

use std::collections::BTreeMap;
use std::future::{self, Future};
use std::sync::Arc;
use std::time::Duration;

use opentelemetry::KeyValue;
use opentelemetry::metrics::{Meter, MeterProvider as _};
use opentelemetry_sdk::error::OTelSdkResult;
use opentelemetry_sdk::metrics::data::{AggregatedMetrics, MetricData, ResourceMetrics};
use opentelemetry_sdk::metrics::exporter::PushMetricExporter;
use opentelemetry_sdk::metrics::{PeriodicReader, SdkMeterProvider, Temporality};
use parking_lot::Mutex;

/// What the exporter has received so far.
#[derive(Default)]
struct Collected {
    /// The value of each gauge exported in the latest interval, by name.
    gauges: BTreeMap<String, u64>,
    /// The sum of every counter delta, by name and attributes.
    counters: BTreeMap<(String, Vec<(String, String)>), u64>,
    /// The sum of every histogram's recorded count, by name and attributes.
    histograms: BTreeMap<(String, Vec<(String, String)>), u64>,
}

fn labels<'a>(attributes: impl Iterator<Item = &'a KeyValue>) -> Vec<(String, String)> {
    let mut labels: Vec<_> = attributes
        .map(|attribute| (attribute.key.to_string(), attribute.value.to_string()))
        .collect();
    labels.sort();
    labels
}

fn expected(attributes: &[(&str, &str)]) -> Vec<(String, String)> {
    let mut labels: Vec<_> = attributes
        .iter()
        .map(|(key, value)| ((*key).to_owned(), (*value).to_owned()))
        .collect();
    labels.sort();
    labels
}

#[derive(Clone, Default)]
struct Exporter(Arc<Mutex<Collected>>);

impl PushMetricExporter for Exporter {
    fn export(&self, metrics: &ResourceMetrics) -> impl Future<Output = OTelSdkResult> + Send {
        let mut collected = self.0.lock();
        for scope in metrics.scope_metrics() {
            for metric in scope.metrics() {
                let name = metric.name().to_owned();
                match metric.data() {
                    AggregatedMetrics::U64(MetricData::Gauge(gauge)) => {
                        for point in gauge.data_points() {
                            collected.gauges.insert(name.clone(), point.value());
                        }
                    }
                    AggregatedMetrics::U64(MetricData::Sum(sum)) => {
                        for point in sum.data_points() {
                            let key = (name.clone(), labels(point.attributes()));
                            *collected.counters.entry(key).or_default() += point.value();
                        }
                    }
                    AggregatedMetrics::U64(MetricData::Histogram(histogram)) => {
                        for point in histogram.data_points() {
                            let key = (name.clone(), labels(point.attributes()));
                            *collected.histograms.entry(key).or_default() += point.count();
                        }
                    }
                    _ => {}
                }
            }
        }
        future::ready(Ok(()))
    }

    fn force_flush(&self) -> OTelSdkResult {
        Ok(())
    }

    fn shutdown_with_timeout(&self, _: Duration) -> OTelSdkResult {
        Ok(())
    }

    fn temporality(&self) -> Temporality {
        Temporality::Delta
    }
}

/// A meter provider whose exports a test reads after calling [`Probe::collect`].
pub(crate) struct Probe {
    collected: Arc<Mutex<Collected>>,
    provider: SdkMeterProvider,
}

impl Probe {
    pub(crate) fn new() -> Self {
        let exporter = Exporter::default();
        let collected = Arc::clone(&exporter.0);
        let provider = SdkMeterProvider::builder()
            .with_reader(
                PeriodicReader::builder(exporter)
                    .with_interval(Duration::from_hours(1))
                    .build(),
            )
            .build();
        Self {
            collected,
            provider,
        }
    }

    /// The meter whose instruments this probe collects.
    pub(crate) fn meter(&self) -> Meter {
        self.provider.meter("gang.test")
    }

    /// Exports every instrument once, as one delta interval. A gauge is readable afterwards only
    /// if this interval exported it, which is what a delta backend would see.
    pub(crate) fn collect(&self) {
        self.collected.lock().gauges.clear();
        self.provider.force_flush().expect("collect metrics");
    }

    /// The gauge's value if the latest interval exported it.
    pub(crate) fn gauge(&self, name: &str) -> Option<u64> {
        self.collected.lock().gauges.get(name).copied()
    }

    /// The sum of the counter's deltas with exactly these attributes.
    pub(crate) fn counter(&self, name: &str, attributes: &[(&str, &str)]) -> u64 {
        let key = (name.to_owned(), expected(attributes));
        self.collected
            .lock()
            .counters
            .get(&key)
            .copied()
            .unwrap_or(0)
    }

    /// How many values the histogram recorded with exactly these attributes.
    pub(crate) fn histogram_count(&self, name: &str, attributes: &[(&str, &str)]) -> u64 {
        let key = (name.to_owned(), expected(attributes));
        self.collected
            .lock()
            .histograms
            .get(&key)
            .copied()
            .unwrap_or(0)
    }
}
