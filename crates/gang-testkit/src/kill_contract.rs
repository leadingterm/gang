//! The contract of a worker told to kill an attempt, written once for every worker there is: the
//! real worker in `gang-engine` and the fake the scheduler simulation drives.
//!
//! A worker that kills a running attempt reports `Executed` with the termination of the kill's
//! reason, then `Completed` failed with its status code ([`KillReason::acknowledgement`]). If the
//! kill catches an attempt during handover before its action starts, it reports `Accepted` and
//! `Completed` failed with the reason's status code (with `Executed` in between only if the action
//! started before the kill took effect). It acts on the first kill of an attempt only, and says
//! nothing for an attempt that already ended or that it never had.

use std::future::Future;

use gang_spi::{KillReason, KillTermination};
use gang_types::AttemptId;

/// How an action process stopped in an `Executed` report.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExecutionStop {
    /// The action process exited on its own.
    Exited,
    /// The worker stopped the action process for a kill reason.
    Killed(KillTermination),
}

/// How a `Completed` report ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Outcome {
    /// The attempt succeeded.
    Succeeded,
    /// The attempt failed with this canonical status code.
    Failed(i32),
}

/// One thing a worker reports about an attempt, in the order it reports it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Report {
    /// The worker accepted the assignment.
    Accepted,
    /// The action's process ended, for this reason.
    Executed(ExecutionStop),
    /// The attempt is retired.
    Completed(Outcome),
}

/// A worker under the contract, driven through the boundary the scheduler sees.
pub trait KillTarget {
    /// Hands the worker an attempt, which it accepts, and returns once the action runs.
    fn start(&mut self) -> impl Future<Output = AttemptId>;

    /// Hands the worker an attempt and returns without waiting for the worker to accept it.
    fn assign(&mut self) -> impl Future<Output = AttemptId>;

    /// Tells the worker to kill `attempt`, whether or not it has it.
    fn kill(&mut self, attempt: &AttemptId, reason: KillReason) -> impl Future<Output = ()>;

    /// Lets the action of `attempt` end on its own.
    fn exit(&mut self, attempt: &AttemptId) -> impl Future<Output = ()>;

    /// An id of an attempt the worker never had.
    fn stranger(&mut self) -> AttemptId;

    /// Everything the worker reported about `attempt` since the last call, once it has nothing
    /// more to say.
    fn reports(&mut self, attempt: &AttemptId) -> impl Future<Output = Vec<Report>>;
}

/// What a worker reports for an attempt it killed for `reason`.
fn killed(reason: KillReason) -> [Report; 2] {
    let acknowledgement = reason.acknowledgement();
    [
        Report::Executed(ExecutionStop::Killed(acknowledgement.termination)),
        Report::Completed(Outcome::Failed(acknowledgement.status_code)),
    ]
}

/// Checks `target` against the kill contract.
///
/// # Panics
///
/// Panics, naming the case, when the worker reports anything else than the contract says.
pub async fn kill_contract<T: KillTarget>(target: &mut T) {
    for reason in KillReason::ALL {
        let attempt = target.start().await;
        target.kill(&attempt, reason).await;
        assert_eq!(
            target.reports(&attempt).await,
            killed(reason),
            "a running attempt killed for {reason:?}"
        );
    }

    let attempt = target.assign().await;
    target.kill(&attempt, KillReason::Cancelled).await;
    let [executed, completed] = killed(KillReason::Cancelled);
    let handover = target.reports(&attempt).await;
    assert!(
        handover == [Report::Accepted, completed]
            || handover == [Report::Accepted, executed, completed],
        "an attempt killed as it is handed over: got {handover:?}, expected \
         [{:?}, {:?}] or [{:?}, {:?}, {:?}]",
        Report::Accepted,
        completed,
        Report::Accepted,
        executed,
        completed,
    );

    let attempt = target.start().await;
    target.exit(&attempt).await;
    assert_eq!(
        target.reports(&attempt).await,
        [
            Report::Executed(ExecutionStop::Exited),
            Report::Completed(Outcome::Succeeded)
        ],
        "an attempt that ends on its own"
    );
    target.kill(&attempt, KillReason::Cancelled).await;
    assert_eq!(
        target.reports(&attempt).await,
        [],
        "a kill after the attempt ended"
    );

    let attempt = target.start().await;
    target.kill(&attempt, KillReason::Cancelled).await;
    target.kill(&attempt, KillReason::DeadlineExceeded).await;
    assert_eq!(
        target.reports(&attempt).await,
        killed(KillReason::Cancelled),
        "an attempt killed twice reports the first kill only"
    );

    let stranger = target.stranger();
    target.kill(&stranger, KillReason::Cancelled).await;
    assert_eq!(
        target.reports(&stranger).await,
        [],
        "a kill of an attempt the worker never had"
    );
}
