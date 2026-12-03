use std::fmt;

use tokio::sync::mpsc;
use tracing::Event;
use tracing::field::{Field, Visit};
use tracing_subscriber::Layer;
use tracing_subscriber::layer::Context;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct Resources {
    pub(crate) leases_outstanding: u64,
    pub(crate) resident_pins: u64,
    pub(crate) attempt_promised_bytes: u64,
    pub(crate) attempt_owned_bytes: u64,
    pub(crate) store_promised_bytes: u64,
    pub(crate) store_owned_bytes: u64,
}

impl Resources {
    pub(crate) fn assert_released(self, baseline: Self) {
        assert_eq!(self, baseline, "VFS resources did not return to baseline");
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Snapshot {
    pub(crate) resources: Resources,
    pub(crate) descriptors: usize,
}

pub(crate) fn descriptor_count(pid: u32) -> std::io::Result<usize> {
    std::fs::read_dir(format!("/proc/{pid}/fd"))?
        .try_fold(0, |count, entry| entry.map(|_| count + 1))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Phase {
    Start,
    Settled,
}

type ResourceRecord = (Phase, std::io::Result<Snapshot>);

pub(crate) type ResourceEvents = mpsc::UnboundedReceiver<ResourceRecord>;

pub(crate) async fn next(
    events: &mut ResourceEvents,
    expected: Phase,
) -> std::io::Result<Resources> {
    let (phase, snapshot) = events.recv().await.ok_or_else(|| {
        std::io::Error::new(
            std::io::ErrorKind::UnexpectedEof,
            "missing VFS resource snapshot",
        )
    })?;
    assert_eq!(phase, expected, "unexpected VFS resource snapshot phase");
    Ok(snapshot?.resources)
}

pub(crate) async fn after_overlap(
    events: &mut ResourceEvents,
    startup: Resources,
) -> std::io::Result<Resources> {
    let samples = [
        next(events, Phase::Settled).await?,
        next(events, Phase::Settled).await?,
    ];
    samples
        .into_iter()
        .find(|sample| {
            *sample
                == Resources {
                    store_owned_bytes: sample.store_owned_bytes,
                    ..startup
                }
        })
        .ok_or_else(|| {
            std::io::Error::other(format!("overlapping attempts did not drain: {samples:?}"))
        })
}

pub(crate) struct ResourceProof<'a> {
    pub(crate) events: &'a mut ResourceEvents,
    pub(crate) baseline: Resources,
}

impl ResourceProof<'_> {
    pub(crate) async fn settled(&mut self) -> std::io::Result<()> {
        next(self.events, Phase::Settled)
            .await?
            .assert_released(self.baseline);
        Ok(())
    }
}

#[derive(Default)]
struct ResourceEvent {
    phase: Option<Phase>,
    leases_outstanding: Option<u64>,
    resident_pins: Option<u64>,
    attempt_promised_bytes: Option<u64>,
    attempt_owned_bytes: Option<u64>,
    store_promised_bytes: Option<u64>,
    store_owned_bytes: Option<u64>,
}

impl ResourceEvent {
    fn into_record(self) -> Option<(Phase, Resources)> {
        Some((
            self.phase?,
            Resources {
                leases_outstanding: self.leases_outstanding?,
                resident_pins: self.resident_pins?,
                attempt_promised_bytes: self.attempt_promised_bytes?,
                attempt_owned_bytes: self.attempt_owned_bytes?,
                store_promised_bytes: self.store_promised_bytes?,
                store_owned_bytes: self.store_owned_bytes?,
            },
        ))
    }
}

impl Visit for ResourceEvent {
    fn record_debug(&mut self, _field: &Field, _value: &dyn fmt::Debug) {}

    fn record_str(&mut self, field: &Field, value: &str) {
        if field.name() == "phase" {
            self.phase = match value {
                "start" => Some(Phase::Start),
                "settled" => Some(Phase::Settled),
                _ => None,
            };
        }
    }

    fn record_u64(&mut self, field: &Field, value: u64) {
        match field.name() {
            "leases_outstanding" => self.leases_outstanding = Some(value),
            "resident_pins" => self.resident_pins = Some(value),
            "attempt_promised_bytes" => self.attempt_promised_bytes = Some(value),
            "attempt_owned_bytes" => self.attempt_owned_bytes = Some(value),
            "store_promised_bytes" => self.store_promised_bytes = Some(value),
            "store_owned_bytes" => self.store_owned_bytes = Some(value),
            _ => {}
        }
    }
}

struct ResourceLayer(mpsc::UnboundedSender<ResourceRecord>);

impl<S: tracing::Subscriber> Layer<S> for ResourceLayer {
    fn on_event(&self, event: &Event<'_>, _context: Context<'_, S>) {
        if event.metadata().target() != "gang_engine::vfs_resources" {
            return;
        }
        let mut resource_event = ResourceEvent::default();
        event.record(&mut resource_event);
        if let Some((phase, resources)) = resource_event.into_record() {
            let snapshot = descriptor_count(std::process::id()).map(|descriptors| Snapshot {
                resources,
                descriptors,
            });
            let _ = self.0.send((phase, snapshot));
        }
    }
}

pub(crate) fn capture() -> (
    impl Layer<tracing_subscriber::Registry> + Send + Sync,
    ResourceEvents,
) {
    let (sender, receiver) = mpsc::unbounded_channel();
    (ResourceLayer(sender), receiver)
}
