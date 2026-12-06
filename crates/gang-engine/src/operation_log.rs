//! The structured lines of an operation's lifecycle, under the target
//! `gang::scheduler::operation`.
//!
//! Every line carries the same subject: the `event`, the client's `invocation`, the `operation`,
//! the action `digest` that joins it with client logs, and the `target` and `mnemonic`. A line is
//! written once per transition, from effects the scheduler emits, so an operation can be traced
//! after the fact from admission to its terminal outcome. `docs/SPECIFICATION.md` lists the
//! events and their fields.

use std::fmt;

use gang_spi::{OperationAttribution, Origin};
use gang_types::{FleetProperties, FleetSet};

/// What every line of an operation names.
#[derive(Clone, Copy)]
pub(crate) struct Subject<'a> {
    pub(crate) invocation: &'a str,
    pub(crate) attribution: &'a OperationAttribution,
}

impl<'a> Subject<'a> {
    pub(crate) fn new(origin: Option<&'a Origin>, attribution: &'a OperationAttribution) -> Self {
        Self {
            invocation: invocation(origin),
            attribution,
        }
    }
}

/// The Bazel invocation id of `origin`, or the empty string for work with no client origin.
pub(crate) fn invocation(origin: Option<&Origin>) -> &str {
    origin.map_or("", |origin| origin.build.invocation.as_str())
}

/// Writes one line of an operation's lifecycle with its [`Subject`] and `fields`.
macro_rules! operation_line {
    ($subject:expr, $event:literal, $message:literal $(, $($field:tt)+)?) => {{
        let subject: &$crate::operation_log::Subject<'_> = &$subject;
        tracing::info!(
            target: "gang::scheduler::operation",
            event = $event,
            invocation = subject.invocation,
            operation = %subject.attribution.name,
            digest = %subject.attribution.action_digest,
            target = subject.attribution.target.as_ref().map_or("", |target| target.as_str()),
            mnemonic = subject.attribution.mnemonic.as_ref().map_or("", |mnemonic| mnemonic.as_str()),
            $($($field)+,)?
            $message
        )
    }};
}
pub(crate) use operation_line;

/// The names of the fleets of a candidate set, comma separated, for a log field.
pub(crate) struct FleetNames<'a> {
    pub(crate) fleets: FleetSet,
    pub(crate) catalog: &'a [FleetProperties],
}

impl fmt::Display for FleetNames<'_> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        for (position, fleet) in self.fleets.into_iter().enumerate() {
            if position > 0 {
                formatter.write_str(",")?;
            }
            match self.catalog.get(fleet) {
                Some(properties) => formatter.write_str(properties.name())?,
                None => write!(formatter, "#{fleet}")?,
            }
        }
        Ok(())
    }
}
