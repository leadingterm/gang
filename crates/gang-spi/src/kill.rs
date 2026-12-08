//! Controller-to-worker kill directive and acknowledgement contract.

/// Reason a controller directs a worker to stop an attempt.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum KillReason {
    /// Worker failed to acknowledge `Assign` before `dispatch_ack_timeout`.
    AckTimeout,
    /// Attempt execution or post-`Executed` completion deadline expired.
    DeadlineExceeded,
    /// Operation was cancelled explicitly or via client-less expiry.
    Cancelled,
}

/// How a conforming worker reports a killed execution stopped.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum KillTermination {
    /// Worker stopped the attempt because it was cancelled or timed out its ack.
    Cancelled,
    /// Worker stopped the attempt because its deadline expired.
    DeadlineExceeded,
}

/// What a conforming worker reports for an attempt it was told to kill: an `Executed` carrying
/// the termination (when the action process ran), then a `Completed` carrying a failure status of
/// the code.
///
/// The worker owns the reply; this contract owns the single statement of it, so the real worker
/// and every stand-in for it are held to the same truth.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct KillAcknowledgement {
    /// How the worker reports the killed execution ended.
    pub termination: KillTermination,
    /// The canonical status code (`google.rpc.Code`) of the failure `Completed` reports.
    pub status_code: i32,
}

impl KillReason {
    /// Every reason the controller can kill an attempt for.
    pub const ALL: [Self; 3] = [Self::AckTimeout, Self::DeadlineExceeded, Self::Cancelled];

    /// The reply a conforming worker gives when it kills a running attempt for this reason.
    ///
    /// `AckTimeout` is sent to the worker as `Cancelled`: the wire has no separate reason.
    #[must_use]
    pub const fn acknowledgement(self) -> KillAcknowledgement {
        match self {
            Self::AckTimeout | Self::Cancelled => KillAcknowledgement {
                termination: KillTermination::Cancelled,
                status_code: 1,
            },
            Self::DeadlineExceeded => KillAcknowledgement {
                termination: KillTermination::DeadlineExceeded,
                status_code: 4,
            },
        }
    }
}
