//! `CloudWatch` Embedded Metric Format over a newline-delimited log sink.

use std::collections::{BTreeMap, HashSet};
use std::io::{self, Write};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use opentelemetry::{KeyValue, Value};
use opentelemetry_sdk::error::{OTelSdkError, OTelSdkResult};
use opentelemetry_sdk::metrics::Temporality;
use opentelemetry_sdk::metrics::data::{
    AggregatedMetrics, HistogramDataPoint, Metric, MetricData, ResourceMetrics,
};
use opentelemetry_sdk::metrics::exporter::PushMetricExporter;
use parking_lot::Mutex;
use serde::Serialize;
use serde_json::Number;

const DIMENSIONS: &[&str] = &[
    "class", "fleet", "reason", "resource", "result", "role", "tier",
];
const PROPERTIES: &[&str] = &["instance"];
const MAX_BUCKETS: usize = 100;

/// Exports Gang metrics as raw EMF log records without making AWS API calls.
pub struct EmfExporter<W> {
    namespace: String,
    output: Mutex<Output<W>>,
}

struct Output<W> {
    writer: Option<W>,
    warned: HashSet<String>,
}

impl<W: Write + Send + 'static> EmfExporter<W> {
    /// Writes one complete JSON line per time series or histogram to `writer`.
    pub fn new(namespace: &str, writer: W) -> Self {
        Self {
            namespace: namespace.into(),
            output: Mutex::new(Output {
                writer: Some(writer),
                warned: HashSet::new(),
            }),
        }
    }
}

impl<W: Write + Send + 'static> PushMetricExporter for EmfExporter<W> {
    async fn export(&self, metrics: &ResourceMetrics) -> OTelSdkResult {
        let mut output = self.output.lock();
        let Output { writer, warned } = &mut *output;
        let mut batch = Batch {
            namespace: &self.namespace,
            writer: writer.as_mut().ok_or(OTelSdkError::AlreadyShutdown)?,
            warned,
            line: Vec::new(),
            dropped: BTreeMap::new(),
        };
        for scope in metrics.scope_metrics() {
            for metric in scope.metrics() {
                let result = match metric.data() {
                    AggregatedMetrics::F64(data) => batch.metric(metric, data),
                    AggregatedMetrics::U64(data) => batch.metric(metric, data),
                    AggregatedMetrics::I64(data) => batch.metric(metric, data),
                };
                sdk_result(result)?;
            }
        }
        sdk_result(batch.finish())
    }

    fn force_flush(&self) -> OTelSdkResult {
        sdk_result(
            self.output
                .lock()
                .writer
                .as_mut()
                .ok_or(OTelSdkError::AlreadyShutdown)?
                .flush(),
        )
    }

    fn shutdown_with_timeout(&self, _timeout: Duration) -> OTelSdkResult {
        sdk_result(
            self.output
                .lock()
                .writer
                .take()
                .ok_or(OTelSdkError::AlreadyShutdown)?
                .flush(),
        )
    }

    fn temporality(&self) -> Temporality {
        Temporality::Delta
    }
}

fn sdk_result(result: io::Result<()>) -> OTelSdkResult {
    result.map_err(|error| OTelSdkError::InternalFailure(error.to_string()))
}

#[derive(Serialize)]
struct Record<'a> {
    #[serde(rename = "_aws")]
    aws: Metadata<'a>,
    aggregation: Aggregation,
    #[serde(flatten)]
    dimensions: BTreeMap<&'a str, &'a str>,
    #[serde(flatten)]
    properties: BTreeMap<&'a str, &'a str>,
    #[serde(flatten)]
    value: BTreeMap<&'a str, Sample>,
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
    namespace: &'a str,
    dimensions: [Vec<&'a str>; 1],
    metrics: [Definition<'a>; 1],
}

#[derive(Serialize)]
#[serde(rename_all = "PascalCase")]
struct Definition<'a> {
    name: &'a str,
    unit: &'static str,
    storage_resolution: u8,
}

#[derive(Serialize)]
#[serde(rename_all = "snake_case")]
enum Aggregation {
    Counter,
    Gauge,
    Histogram,
}

#[derive(Serialize)]
#[serde(untagged)]
enum Sample {
    Number(Number),
    Histogram(Buckets),
}

#[derive(Serialize)]
#[serde(rename_all = "PascalCase")]
struct Buckets {
    values: Vec<Number>,
    counts: Vec<u64>,
    min: Number,
    max: Number,
    sum: Number,
    count: u64,
}

impl Buckets {
    fn from_point<T: Copy + Serialize>(point: &HistogramDataPoint<T>) -> Option<Self> {
        let min = number(point.min()?)?;
        let max = number(point.max()?)?;
        let lower = min.as_f64()?;
        let upper = max.as_f64()?;
        let sum = number(point.sum())?;
        let mut bounds = point.bounds();
        let mut values = Vec::new();
        let mut counts = Vec::new();
        for count in point.bucket_counts() {
            let bound = bounds.next();
            if count == 0 {
                continue;
            }
            if values.len() == MAX_BUCKETS {
                return None;
            }
            values.push(match bound {
                Some(bound) if bound.is_nan() => return None,
                Some(bound) if bound <= lower => min.clone(),
                Some(bound) if bound < upper => number(bound)?,
                _ => max.clone(),
            });
            counts.push(count);
        }
        Some(Self {
            values,
            counts,
            min,
            max,
            sum,
            count: point.count(),
        })
    }
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum DropReason {
    InvalidDimensions,
    InvalidValue,
    UnsupportedAggregation,
}

impl DropReason {
    fn label(self) -> &'static str {
        match self {
            Self::InvalidDimensions => "invalid_dimensions",
            Self::InvalidValue => "invalid_value",
            Self::UnsupportedAggregation => "unsupported_aggregation",
        }
    }
}

struct Batch<'a, W> {
    namespace: &'a str,
    writer: &'a mut W,
    warned: &'a mut HashSet<String>,
    line: Vec<u8>,
    dropped: BTreeMap<DropReason, u64>,
}

impl<W: Write> Batch<'_, W> {
    fn metric<T: Copy + Serialize>(
        &mut self,
        metric: &Metric,
        data: &MetricData<T>,
    ) -> io::Result<()> {
        match data {
            MetricData::Gauge(data) => {
                for point in data.data_points() {
                    self.series(
                        metric,
                        data.time(),
                        point.attributes(),
                        Aggregation::Gauge,
                        number(point.value()).map(Sample::Number),
                    )?;
                }
            }
            MetricData::Sum(data) => {
                for point in data.data_points() {
                    let aggregation =
                        if data.is_monotonic() && data.temporality() == Temporality::Delta {
                            Aggregation::Counter
                        } else {
                            Aggregation::Gauge
                        };
                    self.series(
                        metric,
                        data.time(),
                        point.attributes(),
                        aggregation,
                        number(point.value()).map(Sample::Number),
                    )?;
                }
            }
            MetricData::Histogram(data) => {
                for point in data.data_points() {
                    self.series(
                        metric,
                        data.time(),
                        point.attributes(),
                        Aggregation::Histogram,
                        Buckets::from_point(point).map(Sample::Histogram),
                    )?;
                }
            }
            MetricData::ExponentialHistogram(data) => {
                for _ in data.data_points() {
                    self.drop_series(metric.name(), DropReason::UnsupportedAggregation);
                }
            }
        }
        Ok(())
    }

    fn drop_series(&mut self, name: &str, reason: DropReason) {
        *self.dropped.entry(reason).or_default() += 1;
        if !self.warned.contains(name) {
            self.warned.insert(name.into());
            tracing::warn!(
                metric = name,
                reason = reason.label(),
                "EMF rejected metric series"
            );
        }
    }

    fn series<'a>(
        &mut self,
        metric: &Metric,
        time: SystemTime,
        attributes: impl Iterator<Item = &'a KeyValue>,
        aggregation: Aggregation,
        value: Option<Sample>,
    ) -> io::Result<()> {
        let Some(identity) = series_identity(attributes) else {
            self.drop_series(metric.name(), DropReason::InvalidDimensions);
            return Ok(());
        };
        let Some(value) = value else {
            self.drop_series(metric.name(), DropReason::InvalidValue);
            return Ok(());
        };
        self.record(
            time,
            metric.name(),
            cloudwatch_unit(metric.unit()),
            identity,
            aggregation,
            value,
        )
    }

    fn record(
        &mut self,
        time: SystemTime,
        name: &str,
        unit: &'static str,
        identity: SeriesIdentity<'_>,
        aggregation: Aggregation,
        value: Sample,
    ) -> io::Result<()> {
        let record = Record {
            aws: Metadata {
                timestamp: time
                    .duration_since(UNIX_EPOCH)
                    .unwrap_or_default()
                    .as_millis(),
                cloud_watch_metrics: [Directive {
                    namespace: self.namespace,
                    dimensions: [identity.dimensions.keys().copied().collect()],
                    metrics: [Definition {
                        name,
                        unit,
                        storage_resolution: 1,
                    }],
                }],
            },
            aggregation,
            dimensions: identity.dimensions,
            properties: identity.properties,
            value: BTreeMap::from([(name, value)]),
        };
        self.line.clear();
        serde_json::to_writer(&mut self.line, &record)?;
        self.line.push(b'\n');
        self.writer.write_all(&self.line)
    }

    fn finish(mut self) -> io::Result<()> {
        let time = SystemTime::now();
        for (reason, count) in std::mem::take(&mut self.dropped) {
            self.record(
                time,
                "gang.metrics.export.dropped",
                "Count",
                SeriesIdentity {
                    dimensions: BTreeMap::from([("reason", reason.label())]),
                    properties: BTreeMap::new(),
                },
                Aggregation::Counter,
                Sample::Number(count.into()),
            )?;
        }
        self.writer.flush()
    }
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

struct SeriesIdentity<'a> {
    dimensions: BTreeMap<&'a str, &'a str>,
    properties: BTreeMap<&'a str, &'a str>,
}

fn series_identity<'a>(
    attributes: impl Iterator<Item = &'a KeyValue>,
) -> Option<SeriesIdentity<'a>> {
    let mut identity = SeriesIdentity {
        dimensions: BTreeMap::new(),
        properties: BTreeMap::new(),
    };
    for attr in attributes {
        let key = attr.key.as_str();
        match &attr.value {
            Value::Bool(true) if key == "otel.metric.overflow" => {
                identity.dimensions.insert("overflow", "true");
            }
            Value::String(value)
                if PROPERTIES.contains(&key)
                    && !value.as_str().trim().is_empty()
                    && value.as_str().len() <= 1024 =>
            {
                identity.properties.insert(key, value.as_str());
            }
            Value::String(value)
                if DIMENSIONS.contains(&key)
                    && !value.as_str().trim().is_empty()
                    && value.as_str().len() <= 1024 =>
            {
                identity.dimensions.insert(key, value.as_str());
            }
            _ => return None,
        }
    }
    Some(identity)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use opentelemetry::metrics::MeterProvider as _;
    use opentelemetry_sdk::metrics::{PeriodicReader, SdkMeterProvider};
    use serde_json::json;

    use super::*;

    const NAMESPACE: &str = "Gang/contract";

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

    fn provider(lines: &Lines) -> SdkMeterProvider {
        SdkMeterProvider::builder()
            .with_reader(
                PeriodicReader::builder(EmfExporter::new(NAMESPACE, lines.clone()))
                    .with_interval(Duration::from_hours(1))
                    .build(),
            )
            .build()
    }

    fn read_records(lines: &Lines) -> Vec<serde_json::Value> {
        let bytes = lines.0.lock();
        assert!(bytes.ends_with(b"\n"));
        std::str::from_utf8(&bytes)
            .expect("UTF-8 EMF records")
            .lines()
            .map(serde_json::from_str)
            .collect::<Result<_, _>>()
            .expect("one JSON EMF record per line")
    }

    #[test]
    fn allowlisted_instance_is_a_log_property_independent_of_metric_name() {
        let lines = Lines::default();
        let provider = provider(&lines);
        provider
            .meter("gang.control")
            .u64_gauge("gang.test.instance_status")
            .build()
            .record(
                1,
                &[
                    KeyValue::new("fleet", "workers"),
                    KeyValue::new("reason", "drain_stalled"),
                    KeyValue::new("instance", "i-stalled"),
                ],
            );
        provider.force_flush().expect("exported");
        let records = read_records(&lines);
        assert_eq!(
            records[0]["_aws"]["CloudWatchMetrics"][0]["Dimensions"],
            json!([["fleet", "reason"]])
        );
        assert_eq!(records[0]["instance"], "i-stalled");
        assert_eq!(records[0]["gang.test.instance_status"], 1);
    }

    #[test]
    fn sdk_counter_gauge_and_histogram_have_exact_emf_fields() {
        let lines = Lines::default();
        let provider = provider(&lines);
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
        let attributes = [
            KeyValue::new("class", "unary"),
            KeyValue::new("resource", "bytes"),
        ];
        hist.record(0.5, &attributes);
        hist.record(0.75, &attributes);
        hist.record(12.0, &attributes);
        provider.force_flush().expect("initial export");
        provider.shutdown().expect("final export");

        let mut records = read_records(&lines);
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
                "Namespace": NAMESPACE, "Dimensions": [["reason"]], "Metrics": [
                    {"Name": "gang.metrics.export.dropped", "Unit": "Count", "StorageResolution": 1}
                ]
            }]}, "aggregation": "counter", "reason": "invalid_dimensions", "gang.metrics.export.dropped": 1}),
                json!({"_aws": {"Timestamp": 0, "CloudWatchMetrics": [{
                "Namespace": NAMESPACE, "Dimensions": [["reason"]], "Metrics": [
                    {"Name": "gang.test.counter", "Unit": "Count", "StorageResolution": 1}
                ]
            }]}, "aggregation": "counter", "reason": "budget", "gang.test.counter": 7}),
                json!({"_aws": {"Timestamp": 0, "CloudWatchMetrics": [{
                "Namespace": NAMESPACE, "Dimensions": [[]], "Metrics": [
                    {"Name": "gang.test.gauge", "Unit": "Seconds", "StorageResolution": 1}
                ]
            }]}, "aggregation": "gauge", "gang.test.gauge": 1.25}),
                json!({"_aws": {"Timestamp": 0, "CloudWatchMetrics": [{
                    "Namespace": NAMESPACE, "Dimensions": [["class", "resource"]], "Metrics": [
                            {"Name": "gang.test.hist", "Unit": "Milliseconds", "StorageResolution": 1}
                        ]
                }]}, "aggregation": "histogram", "class": "unary", "resource": "bytes", "gang.test.hist": {
                        "Values": [1.0, 12.0], "Counts": [2, 1], "Min": 0.5, "Max": 12.0,
                        "Sum": 13.25, "Count": 3
                    }}),
            ]
        );
    }

    #[test]
    fn histogram_bucket_representative_stays_within_observed_range() {
        let lines = Lines::default();
        let provider = provider(&lines);
        let histogram = provider
            .meter("gang.test")
            .f64_histogram("gang.test.hist")
            .with_unit("ms")
            .with_boundaries(vec![10.0, 25.0])
            .build();
        histogram.record(12.0, &[]);
        histogram.record(12.0, &[]);
        provider.shutdown().unwrap();

        let records = read_records(&lines);
        assert_eq!(records.len(), 1);
        assert_eq!(
            records[0]["gang.test.hist"],
            json!({
                "Values": [12.0], "Counts": [2], "Min": 12.0, "Max": 12.0,
                "Sum": 24.0, "Count": 2
            })
        );
    }

    #[test]
    fn scheduler_queue_and_cpu_series_are_valid_fleet_and_tier_emf() {
        let lines = Lines::default();
        let provider = provider(&lines);
        let meter = provider.meter("gang.scheduler");
        let labels = [
            KeyValue::new("fleet", "small"),
            KeyValue::new("tier", "gate"),
        ];
        meter
            .u64_gauge("gang.scheduler.queue.depth")
            .build()
            .record(0, &labels);
        meter
            .u64_gauge("gang.scheduler.cpu.capacity")
            .build()
            .record(16_000, &labels[..1]);
        let wait = meter
            .f64_histogram("gang.scheduler.queue.wait")
            .with_unit("s")
            .with_boundaries(vec![0.1, 0.5, 1., 2., 5., 10., 30., 60., 120., 300.])
            .build();
        wait.record(0.25, &labels);
        wait.record(15.0, &labels);
        wait.record(20.0, &labels);
        provider.shutdown().expect("exported");

        let mut records = read_records(&lines);
        records.sort_by_key(|record| record["aggregation"].as_str().map(str::to_owned));
        let metric = |record: &serde_json::Value| record["_aws"]["CloudWatchMetrics"][0].clone();
        let find = |name: &str| {
            records
                .iter()
                .find(|record| record.get(name).is_some())
                .unwrap_or_else(|| panic!("no EMF record for {name}"))
        };

        let depth = find("gang.scheduler.queue.depth");
        assert_eq!(depth["aggregation"], "gauge");
        assert_eq!(depth["gang.scheduler.queue.depth"], 0, "zero is exported");
        assert_eq!(metric(depth)["Dimensions"], json!([["fleet", "tier"]]));
        assert_eq!(metric(depth)["Metrics"][0]["Unit"], "Count");

        let capacity = find("gang.scheduler.cpu.capacity");
        assert_eq!(metric(capacity)["Dimensions"], json!([["fleet"]]));
        assert_eq!(capacity["gang.scheduler.cpu.capacity"], 16_000);

        let wait = find("gang.scheduler.queue.wait");
        assert_eq!(wait["aggregation"], "histogram");
        assert_eq!(metric(wait)["Dimensions"], json!([["fleet", "tier"]]));
        assert_eq!(metric(wait)["Metrics"][0]["Unit"], "Seconds");
        assert_eq!(
            wait["gang.scheduler.queue.wait"],
            json!({
                "Values": [0.5, 20.0], "Counts": [1, 2],
                "Min": 0.25, "Max": 20.0, "Sum": 35.25, "Count": 3
            })
        );
        assert!(
            records
                .iter()
                .all(|record| record.get("gang.metrics.export.dropped").is_none())
        );
    }

    #[test]
    fn up_down_counter_reports_absolute_gauge_values() {
        let lines = Lines::default();
        let provider = provider(&lines);
        let counter = provider
            .meter("gang.test")
            .i64_up_down_counter("gang.test.queued")
            .build();
        counter.add(7, &[]);
        provider.force_flush().unwrap();
        counter.add(-3, &[]);
        provider.shutdown().unwrap();
        let records = read_records(&lines);
        assert_eq!(records.len(), 2);
        for (record, count) in records.iter().zip([7, 4]) {
            assert_eq!(record["aggregation"], "gauge");
            assert_eq!(record["gang.test.queued"], count);
        }
    }

    #[test]
    fn sdk_cardinality_overflow_keeps_one_fixed_series() {
        let lines = Lines::default();
        let provider = provider(&lines);
        let counter = provider
            .meter("gang.test")
            .u64_counter("gang.test.series")
            .build();
        for index in 0..2100 {
            counter.add(1, &[KeyValue::new("fleet", format!("test-{index}"))]);
        }
        provider.shutdown().unwrap();
        let records = read_records(&lines);
        let mut overflow = records.iter().filter(|record| record["overflow"] == "true");
        let record = overflow.next().expect("SDK overflow series");
        assert!(overflow.next().is_none());
        assert_eq!(
            record["_aws"]["CloudWatchMetrics"][0]["Dimensions"],
            json!([["overflow"]])
        );
        assert!(record["gang.test.series"].as_u64().unwrap() > 1);
        assert!(
            records
                .iter()
                .all(|record| record.get("gang.metrics.export.dropped").is_none())
        );
    }
}
