//! The startup-hold scenario: a fleet whose new instances never start a worker is held at a
//! falling pace and reports why, and it recovers on its own once a worker registers.

use std::time::Duration;

use gang_wire::{Cause, Event, EventChange, StartupCause, StartupHold, State};

use crate::check::Check;
use crate::control::{Control, latest_holds};
use crate::errors::{E2eError, Result};
use crate::names::startup_hold as names;

/// The fleet's `boot_grace`, as [`ControlKnobs::STARTUP_HOLD`](crate::ControlKnobs::STARTUP_HOLD)
/// sets it.
pub const BOOT_GRACE: Duration = Duration::from_secs(8);

/// Failed attempts the scenario waits for: enough for the hold to double once.
const ATTEMPTS: usize = 4;

/// The time between passes: a wait measured from event to event may fall short of the rule by one.
const PASS: Duration = Duration::from_secs(1);

/// Runs the startup-hold scenario against a deployment whose one standing instance never starts
/// a worker: its launches are held (see
/// [`ControlKnobs::STARTUP_HOLD`](crate::ControlKnobs::STARTUP_HOLD)), so each instance is in
/// service without a worker until it is orphaned. After the fourth orphan the scenario releases
/// the launches and waits for the fleet to recover.
///
/// # Errors
///
/// When the deployment cannot be started or observed.
pub fn startup_hold<S: Control>(system: &S) -> Result<Vec<Check>> {
    system.hold_launches()?;
    system.start_server()?;
    let held = system.await_history(&mut |events| orphans(events).len() >= ATTEMPTS);
    let history = match held {
        Ok(history) => history,
        Err(error @ E2eError::Timeout { .. }) => {
            let mut checks = vec![Check::failed(
                names::HELD_WITH_REASON,
                format!(
                    "the fleet was not orphaned {ATTEMPTS} times: {}",
                    gang_types::error_chain(&error)
                ),
            )];
            checks.extend(Check::skipped_all(
                [names::PACE_FALLS, names::RECOVERS],
                "the fleet was not orphaned enough",
            ));
            system.release_launches()?;
            return Ok(checks);
        }
        Err(error) => return Err(error),
    };
    let state = system.live_state()?;
    let mut checks = vec![
        reason_check(&state, &history),
        pace_check(&purchases(&history)),
    ];
    system.release_launches()?;
    checks.push(recovery_check(system));
    Ok(checks)
}

/// The orphan terminations of `history`, oldest first.
fn orphans(history: &[Event]) -> Vec<&Event> {
    history
        .iter()
        .filter(|event| {
            event.cause == Some(Cause::Orphan)
                && matches!(event.change, EventChange::Terminated { .. })
        })
        .collect()
}

/// The purchases of `history`, oldest first.
fn purchases(history: &[Event]) -> Vec<&Event> {
    history
        .iter()
        .filter(|event| matches!(event.change, EventChange::ScaledOut { .. }))
        .collect()
}

fn hold_of(state: &State) -> Option<&StartupHold> {
    state
        .fleets
        .first()
        .and_then(|fleet| fleet.startup_hold.as_ref())
}

/// The fleet's published hold names the cause, the strikes and an instance that was orphaned.
fn reason_check(state: &State, history: &[Event]) -> Check {
    let Some(hold) = hold_of(state) else {
        return Check::failed(
            names::HELD_WITH_REASON,
            format!("after {ATTEMPTS} orphans the fleet has no startupHold"),
        );
    };
    let named = orphans(history).iter().any(
        |event| matches!(&event.change, EventChange::Terminated { instance } if *instance == hold.instance),
    );
    Check::expect(
        names::HELD_WITH_REASON,
        hold.cause == StartupCause::Orphan && hold.strikes >= 3 && named,
        || {
            format!(
                "the fleet's startupHold is {hold:?}, which does not name an orphaned instance with at least three strikes"
            )
        },
    )
}

/// The waits between purchases grow with the strikes. A purchase follows a failed attempt at once
/// while one strike holds nothing, so the second comes about one `boot_grace` after the first, the
/// time its instance needs to be orphaned. The second strike holds the fleet for `boot_grace`
/// before its probe, which then needs a `boot_grace` to be orphaned, so the third purchase comes
/// about two after the second; the third strike holds it for twice that, and the fourth purchase
/// comes about three after the third. The hold gates purchases and counts from the pass that found
/// the orphan, so purchases are what the rule times. The orphan's terminated event is recorded by
/// the pass that applies the termination, which is a later pass when the termination is retried, so
/// the waits between those events are not the rule's. A wait is measured between two passes, so it
/// may fall one `PASS` short of the rule.
fn pace_check(purchases: &[&Event]) -> Check {
    let gaps: Vec<Duration> = purchases
        .windows(2)
        .map(|pair| {
            pair[1]
                .create_time
                .saturating_duration_since(pair[0].create_time)
        })
        .collect();
    let [first, second, third, ..] = gaps.as_slice() else {
        return Check::failed(
            names::PACE_FALLS,
            format!("only {} purchases were recorded", purchases.len()),
        );
    };
    let floor = |times: u32| (BOOT_GRACE * times).saturating_sub(PASS);
    Check::expect(
        names::PACE_FALLS,
        *first < floor(2) && *second >= floor(2) && *third >= floor(3),
        || {
            format!(
                "the waits between purchases were {gaps:?}; expected under {:?}, then at least {:?} and {:?}",
                floor(2),
                floor(2),
                floor(3)
            )
        },
    )
}

/// After the launches are released a worker registers and the hold is gone.
fn recovery_check<S: Control>(system: &S) -> Check {
    let recovered = system.await_stream(&mut |frames| {
        latest_holds(frames, |state| {
            !state.workers.is_empty() && hold_of(state).is_none()
        })
    });
    match recovered {
        Ok(_) => Check::passed(names::RECOVERS),
        Err(error @ E2eError::Timeout { .. }) => Check::failed(
            names::RECOVERS,
            format!(
                "no worker registered with the hold cleared: {}",
                gang_types::error_chain(&error)
            ),
        ),
        Err(error) => Check::failed(names::RECOVERS, gang_types::error_chain(&error).to_string()),
    }
}
