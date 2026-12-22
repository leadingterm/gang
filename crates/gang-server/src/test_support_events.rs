//! Captures the INFO events a block of test code emits, to assert what an operator would read.

use std::collections::BTreeMap;
use std::sync::Arc;

use parking_lot::Mutex;
use tracing::field::{Field, Visit};
use tracing::{Event, Subscriber};
use tracing_subscriber::layer::{Context, SubscriberExt};
use tracing_subscriber::{Layer, Registry};

/// A field recorder for the events emitted by a single request.
#[derive(Default)]
struct EventFields(BTreeMap<String, String>);

impl Visit for EventFields {
    fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
        self.0.insert(field.name().to_owned(), format!("{value:?}"));
    }

    fn record_str(&mut self, field: &Field, value: &str) {
        self.0.insert(field.name().to_owned(), value.to_owned());
    }
}

/// Collects INFO events without changing the request's tracing context.
#[derive(Clone, Default)]
pub struct Events(Arc<Mutex<Vec<BTreeMap<String, String>>>>);

impl<S: Subscriber> Layer<S> for Events {
    fn on_event(&self, event: &Event<'_>, _: Context<'_, S>) {
        if *event.metadata().level() == tracing::Level::INFO {
            let mut fields = EventFields::default();
            event.record(&mut fields);
            self.0.lock().push(fields.0);
        }
    }
}

impl Events {
    /// The fields of every captured event whose message is exactly `message`.
    pub fn matching(&self, message: &str) -> Vec<BTreeMap<String, String>> {
        self.0
            .lock()
            .iter()
            .filter(|fields| fields.get("message").is_some_and(|value| value == message))
            .cloned()
            .collect()
    }
}

/// Runs `f` on a current-thread runtime under a subscriber that records into the `Events` it is
/// given, so everything `f` runs on that runtime is captured.
pub fn recorded(f: impl FnOnce(&tokio::runtime::Runtime, &Events)) {
    let events = Events::default();
    let subscriber = Registry::default().with(events.clone());
    gang_testkit::with_subscriber(subscriber, || {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("test runtime");
        f(&runtime, &events);
    });
}
