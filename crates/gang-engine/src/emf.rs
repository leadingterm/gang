//! What the exporter that feeds `CloudWatch` writes, for tests of what a metric exports.

use std::io;
use std::sync::Arc;
use std::time::Duration;

use gang_aws::EmfExporter;
use opentelemetry::metrics::{Meter, MeterProvider as _};
use opentelemetry_sdk::metrics::{PeriodicReader, SdkMeterProvider};
use parking_lot::Mutex;

/// One exported series: the `result` attribute (empty without one), the `aggregation` the record
/// declares (`counter`, `gauge`) and the value.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct Series {
    pub(crate) result: String,
    pub(crate) aggregation: String,
    pub(crate) value: u64,
}

impl Series {
    pub(crate) fn new(result: &str, aggregation: &str, value: u64) -> Self {
        Self {
            result: result.to_owned(),
            aggregation: aggregation.to_owned(),
            value,
        }
    }
}

/// A meter provider whose exports are the records of [`EmfExporter`], one JSON line each.
pub(crate) struct Exported {
    provider: SdkMeterProvider,
    lines: Arc<Mutex<Vec<u8>>>,
}

struct Lines(Arc<Mutex<Vec<u8>>>);

impl io::Write for Lines {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.0.lock().write(bytes)
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl Exported {
    pub(crate) fn new() -> Self {
        let lines = Arc::new(Mutex::new(Vec::new()));
        let provider = SdkMeterProvider::builder()
            .with_reader(
                PeriodicReader::builder(EmfExporter::new("gang.test", Lines(Arc::clone(&lines))))
                    .with_interval(Duration::from_hours(1))
                    .build(),
            )
            .build();
        Self { provider, lines }
    }

    pub(crate) fn meter(&self, name: &'static str) -> Meter {
        self.provider.meter(name)
    }

    /// Exports what was recorded since the last call.
    pub(crate) fn flush(&self) -> Records {
        self.provider.force_flush().expect("the export succeeds");
        let bytes = std::mem::take(&mut *self.lines.lock());
        Records(
            std::str::from_utf8(&bytes)
                .expect("UTF-8 records")
                .lines()
                .map(|line| {
                    serde_json::from_str::<serde_json::Value>(line).expect("one JSON record")
                })
                .collect(),
        )
    }

    /// Exports what was recorded since the last call, and returns the series of `metric`, sorted.
    pub(crate) fn series(&self, metric: &str) -> Vec<Series> {
        self.flush().series(metric)
    }
}

/// The records of one export.
pub(crate) struct Records(Vec<serde_json::Value>);

impl Records {
    /// The series of the counter or gauge `metric`, sorted.
    pub(crate) fn series(&self, metric: &str) -> Vec<Series> {
        let mut series: Vec<Series> = self
            .0
            .iter()
            .filter_map(|record| {
                Some(Series::new(
                    record["result"].as_str().unwrap_or_default(),
                    record["aggregation"].as_str()?,
                    record[metric].as_u64()?,
                ))
            })
            .collect();
        series.sort();
        series
    }

    /// The histogram `metric` by `result`: observations and the sum of what was observed, sorted
    /// by `result`.
    pub(crate) fn histogram(&self, metric: &str) -> Vec<(String, u64, f64)> {
        let mut histograms: Vec<(String, u64, f64)> = self
            .0
            .iter()
            .filter_map(|record| {
                let histogram = &record[metric];
                Some((
                    record["result"].as_str().unwrap_or_default().to_owned(),
                    histogram["Count"].as_u64()?,
                    histogram["Sum"].as_f64()?,
                ))
            })
            .collect();
        histograms.sort_by(|a, b| a.0.cmp(&b.0));
        histograms
    }
}
