//! CloudWatch Embedded Metric Format over a newline-delimited log sink.

use std::collections::BTreeMap;
use std::io::{self, Write};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use opentelemetry::{KeyValue, Value};
use opentelemetry_sdk::error::{OTelSdkError, OTelSdkResult};
use opentelemetry_sdk::metrics::Temporality;
use opentelemetry_sdk::metrics::data::{AggregatedMetrics, Metric, MetricData, ResourceMetrics};
use opentelemetry_sdk::metrics::exporter::PushMetricExporter;
use parking_lot::Mutex;
use serde::Serialize;
use serde_json::Number;

const NAMESPACE: &str = "Gang";
const DIMENSIONS: &[&str] = &["class", "fleet", "reason", "result", "role", "tier"];

/// Exports Gang metrics as raw EMF log records without making AWS API calls.
pub struct EmfExporter<W> {
    writer: Mutex<Option<W>>,
}

impl<W: Write + Send + 'static> EmfExporter<W> {
    /// Writes one complete JSON line per time series or histogram to `writer`.
    pub fn new(writer: W) -> Self {
        Self {
            writer: Mutex::new(Some(writer)),
        }
    }
}

impl<W: Write + Send + 'static> PushMetricExporter for EmfExporter<W> {
    async fn export(&self, metrics: &ResourceMetrics) -> OTelSdkResult {
        let mut writer = self.writer.lock();
        let writer = writer.as_mut().ok_or(OTelSdkError::AlreadyShutdown)?;
        let mut line = Vec::new();
        for scope in metrics.scope_metrics() {
            for metric in scope.metrics() {
                let result = match metric.data() {
                    AggregatedMetrics::F64(data) => write_metric(writer, &mut line, metric, data),
                    AggregatedMetrics::U64(data) => write_metric(writer, &mut line, metric, data),
                    AggregatedMetrics::I64(data) => write_metric(writer, &mut line, metric, data),
                };
                result.map_err(sdk_error)?;
            }
        }
        writer.flush().map_err(sdk_error)
    }

    fn force_flush(&self) -> OTelSdkResult {
        self.writer
            .lock()
            .as_mut()
            .ok_or(OTelSdkError::AlreadyShutdown)?
            .flush()
            .map_err(sdk_error)
    }

    fn shutdown_with_timeout(&self, _timeout: Duration) -> OTelSdkResult {
        self.writer
            .lock()
            .take()
            .ok_or(OTelSdkError::AlreadyShutdown)?
            .flush()
            .map_err(sdk_error)
    }

    fn temporality(&self) -> Temporality {
        Temporality::Delta
    }
}

fn sdk_error(error: io::Error) -> OTelSdkError {
    OTelSdkError::InternalFailure(error.to_string())
}

#[derive(Serialize)]
struct Record<'a> {
    #[serde(rename = "_aws")]
    aws: Metadata<'a>,
    #[serde(flatten)]
    dimensions: BTreeMap<&'a str, &'a str>,
    #[serde(flatten)]
    values: BTreeMap<&'a str, &'a Number>,
    #[serde(skip_serializing_if = "Option::is_none")]
    histogram: Option<Buckets>,
}

#[derive(Serialize)]
#[serde(rename_all = "PascalCase")]
struct Metadata<'a> {
    timestamp: u128,
    cloud_watch_metrics: [Directive<'a>; 1],
}

#[derive(Serialize)]
#[serde(rename_all = "PascalCase")]
struct Directive<'a> {
    namespace: &'static str,
    dimensions: [Vec<&'a str>; 1],
    metrics: Vec<Definition<'a>>,
}

#[derive(Serialize)]
#[serde(rename_all = "PascalCase")]
struct Definition<'a> {
    name: &'a str,
    unit: &'static str,
    storage_resolution: u8,
}

#[derive(Serialize)]
struct Buckets {
    upper_bounds: Vec<f64>,
    counts: Vec<u64>,
}

fn write_metric<T: Copy + Serialize>(
    writer: &mut impl Write,
    line: &mut Vec<u8>,
    metric: &Metric,
    data: &MetricData<T>,
) -> io::Result<()> {
    let name = metric.name();
    let unit = cloudwatch_unit(metric.unit());
    match data {
        MetricData::Gauge(data) => {
            for point in data.data_points() {
                write_record(
                    writer,
                    line,
                    data.time(),
                    point.attributes(),
                    [(name, unit, number(point.value()))],
                    None,
                )?;
            }
        }
        MetricData::Sum(data) => {
            for point in data.data_points() {
                write_record(
                    writer,
                    line,
                    data.time(),
                    point.attributes(),
                    [(name, unit, number(point.value()))],
                    None,
                )?;
            }
        }
        MetricData::Histogram(data) => {
            let count = format!("{name}.count");
            let sum = format!("{name}.sum");
            let min = format!("{name}.min");
            let max = format!("{name}.max");
            for point in data.data_points() {
                write_record(
                    writer,
                    line,
                    data.time(),
                    point.attributes(),
                    [
                        (count.as_str(), "Count", Some(Number::from(point.count()))),
                        (sum.as_str(), unit, number(point.sum())),
                        (min.as_str(), unit, point.min().and_then(number)),
                        (max.as_str(), unit, point.max().and_then(number)),
                    ],
                    Some(Buckets {
                        upper_bounds: point.bounds().collect(),
                        counts: point.bucket_counts().collect(),
                    }),
                )?;
            }
        }
        MetricData::ExponentialHistogram(_) => {
            tracing::warn!(metric = name, "EMF cannot export an exponential histogram");
        }
    }
    Ok(())
}

fn number(value: impl Serialize) -> Option<Number> {
    let serde_json::Value::Number(number) = serde_json::to_value(value).ok()? else {
        return None;
    };
    number
        .as_f64()
        .filter(|value| value.abs() <= 2_f64.powi(360))?;
    Some(number)
}

fn cloudwatch_unit(unit: &str) -> &'static str {
    match unit {
        "By" => "Bytes",
        "ms" => "Milliseconds",
        "s" => "Seconds",
        "" => "Count",
        _ => "None",
    }
}

fn write_record<'a, const N: usize>(
    writer: &mut impl Write,
    line: &mut Vec<u8>,
    time: SystemTime,
    attributes: impl Iterator<Item = &'a KeyValue>,
    samples: [(&str, &'static str, Option<Number>); N],
    histogram: Option<Buckets>,
) -> io::Result<()> {
    let mut dimensions = BTreeMap::new();
    for attr in attributes {
        let key = attr.key.as_str();
        if let Value::String(value) = &attr.value
            && DIMENSIONS.contains(&key)
            && !value.as_str().is_empty()
            && value.as_str().len() <= 1024
        {
            dimensions.insert(key, value.as_str());
        } else {
            return Ok(());
        }
    }
    let mut metrics = Vec::with_capacity(N);
    let mut values = BTreeMap::new();
    for (name, unit, value) in &samples {
        if let Some(value) = value {
            metrics.push(Definition {
                name,
                unit,
                storage_resolution: 1,
            });
            values.insert(*name, value);
        }
    }
    if metrics.is_empty() {
        return Ok(());
    }
    let record = Record {
        aws: Metadata {
            timestamp: time
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_millis(),
            cloud_watch_metrics: [Directive {
                namespace: NAMESPACE,
                dimensions: [dimensions.keys().copied().collect()],
                metrics,
            }],
        },
        dimensions,
        values,
        histogram,
    };
    line.clear();
    serde_json::to_writer(&mut *line, &record)?;
    line.push(b'\n');
    writer.write_all(line)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use opentelemetry::metrics::MeterProvider as _;
    use opentelemetry_sdk::metrics::{PeriodicReader, SdkMeterProvider};
    use serde_json::json;

    use super::*;

    #[derive(Clone, Default)]
    struct Lines(Arc<Mutex<Vec<u8>>>);

    impl Write for Lines {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            self.0.lock().write(bytes)
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    #[test]
    fn sdk_counter_gauge_and_histogram_have_exact_emf_fields() {
        let lines = Lines::default();
        let provider = SdkMeterProvider::builder()
            .with_reader(
                PeriodicReader::builder(EmfExporter::new(lines.clone()))
                    .with_interval(Duration::from_secs(3600))
                    .build(),
            )
            .build();
        let meter = provider.meter("gang.test");
        let counter = meter.u64_counter("gang.test.counter").build();
        counter.add(7, &[KeyValue::new("reason", "budget")]);
        counter.add(12, &[KeyValue::new("worker_id", "not-a-dimension")]);
        meter
            .f64_gauge("gang.test.gauge")
            .with_unit("s")
            .build()
            .record(1.25, &[]);
        let hist = meter
            .f64_histogram("gang.test.hist")
            .with_unit("ms")
            .with_boundaries(vec![1.0, 10.0])
            .build();
        hist.record(0.5, &[KeyValue::new("class", "unary")]);
        hist.record(12.0, &[KeyValue::new("class", "unary")]);
        provider.force_flush().expect("initial export");
        provider.shutdown().expect("final export");

        let bytes = lines.0.lock();
        let mut records: Vec<serde_json::Value> = serde_json::Deserializer::from_slice(&bytes)
            .into_iter()
            .collect::<Result<_, _>>()
            .expect("JSON EMF records");
        assert!(bytes.ends_with(b"\n"));
        assert_eq!(bytes.iter().filter(|&&byte| byte == b'\n').count(), 3);
        records.sort_by_key(|record| {
            record["_aws"]["CloudWatchMetrics"][0]["Metrics"][0]["Name"]
                .as_str()
                .expect("metric name")
                .to_owned()
        });
        for record in &mut records {
            assert!(
                record["_aws"]["Timestamp"]
                    .as_u64()
                    .is_some_and(|time| time > 0)
            );
            record["_aws"]["Timestamp"] = json!(0);
        }
        assert_eq!(
            records,
            [
                json!({"_aws": {"Timestamp": 0, "CloudWatchMetrics": [{
                "Namespace": "Gang", "Dimensions": [["reason"]], "Metrics": [
                    {"Name": "gang.test.counter", "Unit": "Count", "StorageResolution": 1}
                ]
            }]}, "reason": "budget", "gang.test.counter": 7}),
                json!({"_aws": {"Timestamp": 0, "CloudWatchMetrics": [{
                "Namespace": "Gang", "Dimensions": [[]], "Metrics": [
                    {"Name": "gang.test.gauge", "Unit": "Seconds", "StorageResolution": 1}
                ]
            }]}, "gang.test.gauge": 1.25}),
                json!({"_aws": {"Timestamp": 0, "CloudWatchMetrics": [{
                "Namespace": "Gang", "Dimensions": [["class"]], "Metrics": [
                    {"Name": "gang.test.hist.count", "Unit": "Count", "StorageResolution": 1},
                    {"Name": "gang.test.hist.sum", "Unit": "Milliseconds", "StorageResolution": 1},
                    {"Name": "gang.test.hist.min", "Unit": "Milliseconds", "StorageResolution": 1},
                    {"Name": "gang.test.hist.max", "Unit": "Milliseconds", "StorageResolution": 1}
                ]
            }]}, "class": "unary", "gang.test.hist.count": 2, "gang.test.hist.sum": 12.5,
                "gang.test.hist.min": 0.5, "gang.test.hist.max": 12.0,
                "histogram": {"upper_bounds": [1.0, 10.0], "counts": [1, 0, 1]}}),
            ]
        );
    }
}
