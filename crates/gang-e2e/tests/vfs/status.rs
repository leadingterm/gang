use std::fmt;

use tokio::sync::mpsc;
use tonic::Code;
use tracing::Event;
use tracing::field::{Field, Visit};
use tracing::subscriber::SetGlobalDefaultError;
use tracing_subscriber::Layer;
use tracing_subscriber::filter::filter_fn;
use tracing_subscriber::layer::Context;
use tracing_subscriber::layer::SubscriberExt as _;

struct Completions(mpsc::Sender<Receipt>);

#[derive(Default, Debug)]
pub(crate) struct Receipt {
    pub(crate) code: Option<i32>,
    executed_exit_code: Option<i32>,
}

impl Visit for Receipt {
    fn record_debug(&mut self, _field: &Field, _value: &dyn fmt::Debug) {}

    fn record_i64(&mut self, field: &Field, value: i64) {
        match field.name() {
            "completion_code" => self.code = i32::try_from(value).ok(),
            "executed_exit_code" => self.executed_exit_code = i32::try_from(value).ok(),
            _ => {}
        }
    }
}

impl<S: tracing::Subscriber> Layer<S> for Completions {
    fn on_event(&self, event: &Event<'_>, _context: Context<'_, S>) {
        if event.metadata().target() != "gang_engine::worker_service" {
            return;
        }
        let mut receipt = Receipt::default();
        event.record(&mut receipt);
        if receipt.code.is_some_and(|code| code != Code::Ok as i32) {
            let _ = self.0.try_send(receipt);
        }
    }
}

pub(crate) fn subscribe()
-> Result<(mpsc::Receiver<Receipt>, super::resources::ResourceEvents), SetGlobalDefaultError> {
    let (sender, receiver) = mpsc::channel(32);
    let (resources, resource_events) = super::resources::capture();
    tracing::subscriber::set_global_default(
        tracing_subscriber::registry()
            .with(resources)
            .with(Completions(sender))
            .with(
                tracing_subscriber::fmt::layer()
                    .without_time()
                    .with_ansi(false)
                    .with_writer(std::io::stderr)
                    .with_filter(filter_fn(|metadata| {
                        matches!(
                            metadata.target(),
                            "gang_engine::vfs_diagnostics"
                                | "gang_engine::vfs_resources"
                                | "gang_engine::graveyard"
                                | "gang_engine::worker_service"
                        )
                    })),
            ),
    )?;
    Ok((receiver, resource_events))
}

pub(crate) fn assert_codes(
    receipts: &mut mpsc::Receiver<Receipt>,
    expected: Code,
    count: u32,
    exit: Option<i32>,
) -> gang_testkit::TestResult {
    for _ in 0..count {
        let receipt = receipts.try_recv()?;
        assert_eq!(
            receipt.code,
            Some(expected as i32),
            "worker completion: {receipt:?}"
        );
        if let Some(exit) = exit {
            assert_eq!(
                receipt.executed_exit_code,
                Some(exit),
                "observed action exit: {receipt:?}"
            );
        }
    }
    assert!(receipts.is_empty(), "unexpected extra worker completion");
    Ok(())
}
