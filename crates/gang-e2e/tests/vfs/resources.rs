use std::collections::BTreeSet;
use std::fmt;
use std::fs;
use std::io;
use std::os::fd::AsRawFd as _;
use std::path::PathBuf;

use rustix::fs::{Dir, Mode, OFlags};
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

pub(crate) struct DescriptorSnapshot(BTreeSet<(i32, PathBuf)>);

impl DescriptorSnapshot {
    pub(crate) fn capture() -> io::Result<Self> {
        let directory = rustix::fs::open(
            "/proc/self/fd",
            OFlags::RDONLY | OFlags::CLOEXEC,
            Mode::empty(),
        )?;
        let mut entries = Dir::new(directory)?;
        let observer = entries.fd()?.as_raw_fd();
        let mut descriptors = BTreeSet::new();
        for entry in &mut entries {
            let entry = entry?;
            let Ok(name) = entry.file_name().to_str() else {
                continue;
            };
            let Ok(number) = name.parse::<i32>() else {
                continue;
            };
            if number == observer {
                continue;
            }
            match fs::read_link(format!("/proc/self/fd/{number}")) {
                Ok(target) => {
                    descriptors.insert((number, target));
                }
                Err(error) if error.kind() == io::ErrorKind::NotFound => {}
                Err(error) => return Err(error),
            }
        }
        Ok(Self(descriptors))
    }

    pub(crate) fn assert_no_new(&self, baseline: &Self) {
        let unexpected: Vec<_> = self.0.difference(&baseline.0).collect();
        assert!(
            unexpected.is_empty(),
            "worker retained new descriptors: {unexpected:?}"
        );
    }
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
) -> std::io::Result<()> {
    let samples = [
        next(events, Phase::Settled).await?,
        next(events, Phase::Settled).await?,
    ];
    if samples.contains(&startup) {
        Ok(())
    } else {
        Err(std::io::Error::other(format!(
            "overlapping attempts did not return to {startup:?}: {samples:?}"
        )))
    }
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
