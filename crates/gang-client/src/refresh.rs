//! When a stored bearer token is used as it is, when it is replaced behind the caller, and when
//! the caller waits for its replacement, plus the record of a replacement that failed.
//!
//! A token passes through three zones as it ages, split by two margins before its expiry:
//! the refresh margin (`token_refresh_margin`) and the smaller expiry margin
//! (`token_expiry_margin`). This is the shape of `google-auth-library-java`'s `OAuth2Credentials`:
//! a *stale* token is served while a single-flight refresh replaces it, and only an *expiring*
//! one makes the caller wait, and the caller's deadline never cancels the shared refresh.

use std::borrow::Cow;
use std::error::Error;
use std::fmt;

use std::sync::{Arc, OnceLock};

use gang_clock::{Clock, Timestamp};
use gang_tls::{Progress, Stage};
use gang_types::{Fix, error_chain};
use serde::{Deserialize, Serialize};

use crate::errors::ClientError;
use crate::home::ClientHome;
use crate::options::ClientOptions;
use crate::session::LoginGeneration;
use crate::stored::StoredToken;

/// Starts the replacement of the stored bearer token in a process of its own, as `gang get`
/// needs it. The process runs [`Client::refresh`](crate::Client::refresh) and outlives its
/// starter.
pub trait RefreshStarter {
    /// Starts a replacement now. The returned future completes when the replacement has ended,
    /// however it ended. Dropping it leaves the replacement running; reporting a replacement
    /// that could not be started is the starter's own business, and such a replacement has
    /// ended at once.
    fn start(&self) -> impl Future<Output = ()>;
}

/// How far a stored token has aged. Ordered from the best to the worst state.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Zone {
    /// More than the refresh margin remains: use it as it is.
    Fresh,
    /// Between the expiry and refresh margins: use it, and have it replaced in the background.
    Stale,
    /// Less than the expiry margin remains, or none: replace it before answering.
    Expiring,
}

/// A stored token's [`Zone`] at one instant, and how long a caller may keep what it is handed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Freshness {
    pub zone: Zone,
    /// When the caller must ask again: the moment this token leaves its current zone. A caller
    /// that caches the token until then asks again while the token can still be served at once
    /// (from its replacement, or from itself and a refresh under way), and never presents a
    /// token inside the expiry margin, which covers clock skew and server-side expiry.
    pub reuse_until: Timestamp,
}

impl Freshness {
    /// The freshness of `stored` at `now`. The refresh margin is capped by the configured
    /// percentage of the token's lifetime, and the expiry margin by half the refresh margin.
    pub(crate) fn of(stored: &StoredToken, now: Timestamp, options: &ClientOptions) -> Self {
        let lifetime = stored
            .expires_at
            .saturating_duration_since(stored.issued_at);
        let cap = options.token_refresh_cap.of_duration(lifetime);
        let refresh = options.token_refresh_margin.min(cap);
        // At least half the refresh margin stays between the zones, so that a token that lives
        // for less than `token_expiry_margin` over `token_refresh_cap` still has a stale zone.
        let expiry = options.token_expiry_margin.min(refresh / 2);
        let remaining = stored.expires_at.saturating_duration_since(now);
        let (zone, reuse_until) = if remaining <= expiry {
            (Zone::Expiring, stored.expires_at)
        } else if remaining <= refresh {
            (Zone::Stale, stored.expires_at - expiry)
        } else {
            (Zone::Fresh, stored.expires_at - refresh)
        };
        Self { zone, reuse_until }
    }
}

/// What a refresh found and did.
#[must_use]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Refresh {
    /// The stored token is fresh; nothing was done.
    Current,
    /// Another renewal is under way and the stored token is still usable; nothing was done.
    Running,
    /// A new token was minted and stored.
    Minted,
}

/// A failed renewal, as `gang doctor` reports it: kept in the client directory until the next
/// renewal begins.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RefreshFailure {
    /// The login the failed renewal belonged to; a record of another login is ignored.
    pub(crate) generation: LoginGeneration,
    /// When the renewal failed. It is shown, never compared: no decision depends on a reading
    /// of a wall clock that may have been set.
    pub at: Timestamp,
    /// The failure, as the process that met it reports it.
    pub failure: RecordedFailure,
}

/// Names one exchange: each begins by writing a record with a new one, so that whoever waited
/// for the lock can tell the exchange it waited for from an earlier one, by the record's
/// identity and not by the reading of a clock.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct ExchangeId([u8; 16]);

impl ExchangeId {
    pub(crate) fn generate() -> Result<Self, ClientError> {
        let mut bytes = [0; 16];
        getrandom::fill(&mut bytes).map_err(ClientError::LoginEntropy)?;
        Ok(Self(bytes))
    }
}

/// The record of the renewal of the stored login's bearer token, kept in the client directory by
/// whoever holds the renewal lock. An exchange begins by overwriting it, as the first thing it
/// does with the lock, so it describes the latest exchange and no earlier one; it is absent after
/// one that succeeded.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case")]
pub(crate) enum RenewalRecord {
    /// An exchange holds the lock and has not yet read the stored login.
    Starting {
        /// The exchange.
        id: ExchangeId,
        /// When it took the lock.
        since: Timestamp,
    },
    /// An exchange is under way, or its holder died: only the renewal lock tells which.
    Renewing {
        /// The exchange.
        id: ExchangeId,
        /// The login the exchange belongs to.
        generation: LoginGeneration,
        /// When the exchange began what it is doing now.
        since: Timestamp,
        /// What it is doing, as the end of "the renewal has been ...".
        doing: String,
        /// How the latest attempt that failed and was made again failed, if one did.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        last_failure: Option<String>,
    },
    /// The exchange failed.
    Failed {
        /// The exchange.
        id: ExchangeId,
        /// The failure and the login it belongs to.
        failure: RefreshFailure,
    },
}

impl RenewalRecord {
    /// The exchange that wrote the record.
    pub(crate) fn id(&self) -> ExchangeId {
        match self {
            Self::Starting { id, .. } | Self::Renewing { id, .. } | Self::Failed { id, .. } => *id,
        }
    }
}

/// What the renewal a caller gave up on is stuck on: the cause of a
/// [`ClientError::TokenRefreshTimedOut`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RenewalStall {
    /// What the renewal has been doing, as the end of "the renewal has been ...".
    pub doing: String,
    /// For how long.
    pub for_how_long: std::time::Duration,
    /// How the latest attempt that failed and was made again failed: whether the server refuses,
    /// the name does not resolve or the network is gone is the first thing a person needs.
    pub last_failure: Option<String>,
}

impl fmt::Display for RenewalStall {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "the renewal has been {} for {}",
            self.doing,
            gang_types::duration::display(self.for_how_long)
        )?;
        match &self.last_failure {
            Some(failure) => write!(formatter, "; the last attempt failed: {failure}"),
            None => Ok(()),
        }
    }
}

impl Error for RenewalStall {}

/// The writer of the [`RenewalRecord`] of one exchange. It is told each stage the exchange's
/// connections reach and writes it down.
pub(crate) struct RenewalNotes {
    home: ClientHome,
    clock: Arc<dyn Clock>,
    id: ExchangeId,
    /// The login the exchange belongs to, once it has read it.
    generation: OnceLock<LoginGeneration>,
}

impl RenewalNotes {
    /// Begins the record of a new exchange, overwriting the one of the exchange before it. A
    /// directory that cannot be written is the one the exchange cannot use either, and its own
    /// error is the better report.
    pub(crate) fn begin(home: ClientHome, clock: Arc<dyn Clock>) -> Result<Self, ClientError> {
        let notes = Self {
            home,
            clock,
            id: ExchangeId::generate()?,
            generation: OnceLock::new(),
        };
        let _ = notes.home.write_renewal(&RenewalRecord::Starting {
            id: notes.id,
            since: notes.clock.wall(),
        });
        Ok(notes)
    }

    /// Says which login the exchange belongs to, and what it does first.
    pub(crate) fn login(&self, generation: LoginGeneration, doing: impl Into<String>) {
        let _ = self.generation.set(generation);
        self.doing(doing);
    }

    /// Records that the exchange has begun `doing`, keeping how its latest repeated attempt
    /// failed, if one did: the record is the one state there is.
    pub(crate) fn doing(&self, doing: impl Into<String>) {
        let last_failure = self.renewing().and_then(|(_, _, failure)| failure);
        self.put(self.clock.wall(), doing.into(), last_failure);
    }

    /// Records how the latest attempt that is made again failed, beside what the exchange is
    /// doing. Only the latest is kept, and none until an attempt has failed.
    fn attempt_failed(&self, error: &(dyn Error + 'static)) {
        if let Some((since, doing, _)) = self.renewing() {
            self.put(since, doing, Some(error_chain(error).to_string()));
        }
    }

    /// What the record of this exchange says now.
    fn renewing(&self) -> Option<(Timestamp, String, Option<String>)> {
        match self.home.read_renewal().ok().flatten()? {
            RenewalRecord::Renewing {
                id,
                since,
                doing,
                last_failure,
                ..
            } if id == self.id => Some((since, doing, last_failure)),
            _ => None,
        }
    }

    fn put(&self, since: Timestamp, doing: String, last_failure: Option<String>) {
        let Some(generation) = self.generation.get() else {
            return;
        };
        let _ = self.home.write_renewal(&RenewalRecord::Renewing {
            id: self.id,
            generation: *generation,
            since,
            doing,
            last_failure,
        });
    }

    /// Records how the exchange ended: nothing after a success, or when it never read a login to
    /// fail for; the failure after a failure. Best effort, for the reason of
    /// [`RenewalNotes::begin`].
    pub(crate) fn ended(&self, outcome: Result<(), &ClientError>) {
        let _ = match (outcome, self.generation.get()) {
            (Err(error), Some(generation)) => {
                self.home.write_renewal(&RenewalRecord::Failed {
                    id: self.id,
                    failure: RefreshFailure {
                        generation: *generation,
                        at: self.clock.wall(),
                        failure: RecordedFailure::capture(error),
                    },
                })
            }
            _ => self.home.clear_renewal(),
        };
    }
}

impl Progress for RenewalNotes {
    fn reached(&self, stage: Stage) {
        self.doing(stage.to_string());
    }

    fn failed(&self, error: &(dyn Error + 'static)) {
        self.attempt_failed(error);
    }
}

/// A [`ClientError`] captured where it happened: its message, the remedy it names, and its
/// causes, so that another process reports it exactly as the process that met it would have.
///
/// The sources of a client error (an I/O error, an HTTP error, a provider's refusal) cannot be
/// stored, and nothing acts on them but the report, so the report is what is kept: taken from the
/// error itself ([`Fix`] and the source chain), never from text printed earlier.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RecordedFailure {
    summary: String,
    fix: Option<String>,
    cause: Option<Box<RecordedCause>>,
}

/// One cause of a [`RecordedFailure`], and the cause behind it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct RecordedCause {
    text: String,
    cause: Option<Box<RecordedCause>>,
}

impl RecordedFailure {
    /// Captures `error`: its message, its fix and the causes of its source chain.
    pub(crate) fn capture(error: &ClientError) -> Self {
        let chain = error_chain(error);
        let cause = chain.causes().iter().rev().fold(None, |next, text| {
            Some(Box::new(RecordedCause {
                text: text.clone(),
                cause: next,
            }))
        });
        Self {
            summary: chain.summary().to_owned(),
            fix: error.fix().map(Cow::into_owned),
            cause,
        }
    }

    /// A failure with `summary` and the remedy `fix`, and no causes.
    pub(crate) fn new(summary: impl Into<String>, fix: impl Into<String>) -> Self {
        Self {
            summary: summary.into(),
            fix: Some(fix.into()),
            cause: None,
        }
    }

    /// The remedy the original error named.
    #[must_use]
    pub fn fix(&self) -> Option<&str> {
        self.fix.as_deref()
    }
}

impl fmt::Display for RecordedFailure {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.summary)
    }
}

impl Error for RecordedFailure {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        self.cause
            .as_deref()
            .map(|cause| cause as &(dyn Error + 'static))
    }
}

impl fmt::Display for RecordedCause {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.text)
    }
}

impl Error for RecordedCause {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        self.cause
            .as_deref()
            .map(|cause| cause as &(dyn Error + 'static))
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use gang_clock::Timestamp;
    use gang_types::{AccessToken, Percent};

    use super::{Freshness, Zone};
    use crate::options::ClientOptions;
    use crate::stored::StoredToken;

    fn stored(issued_at: Timestamp, lifetime: Duration) -> StoredToken {
        StoredToken {
            generation: None,
            token: AccessToken::new("bearer"),
            issued_at,
            expires_at: issued_at + lifetime,
        }
    }

    fn zone(stored: &StoredToken, now: Timestamp, options: &ClientOptions) -> Zone {
        Freshness::of(stored, now, options).zone
    }

    fn issued() -> Timestamp {
        Timestamp::from_unix_millis(1_000_000)
    }

    #[test]
    fn default_margins_split_a_ten_minute_token_at_half_of_its_life_and_thirty_seconds() {
        let token = stored(issued(), Duration::from_mins(10));
        let options = ClientOptions::default();
        let expires = token.expires_at;
        let ms = Duration::from_millis(1);

        let cases = [
            (Duration::from_mins(5) + ms, Zone::Fresh),
            (Duration::from_mins(5), Zone::Stale),
            (Duration::from_secs(30) + ms, Zone::Stale),
            (Duration::from_secs(30), Zone::Expiring),
            (Duration::ZERO, Zone::Expiring),
        ];
        for (remaining, expected) in cases {
            assert_eq!(
                zone(&token, expires - remaining, &options),
                expected,
                "with {remaining:?} left"
            );
        }
    }

    #[test]
    fn reuse_until_is_where_the_token_leaves_its_zone() {
        let token = stored(issued(), Duration::from_mins(10));
        let options = ClientOptions::default();
        let expires = token.expires_at;

        let fresh = Freshness::of(&token, issued(), &options);
        let stale = Freshness::of(&token, expires - Duration::from_mins(1), &options);
        let expiring = Freshness::of(&token, expires - Duration::from_secs(5), &options);

        assert_eq!(fresh.reuse_until, expires - Duration::from_mins(5));
        assert_eq!(stale.reuse_until, expires - Duration::from_secs(30));
        assert_eq!(expiring.reuse_until, expires);
    }

    #[test]
    fn short_lived_token_uses_the_configured_refresh_cap() {
        let token = stored(issued(), Duration::from_secs(20));
        let options = ClientOptions {
            token_refresh_cap: Percent::from_percent(50),
            token_expiry_margin: Duration::from_secs(2),
            ..ClientOptions::default()
        };
        let threshold = Duration::from_secs(10);

        assert_eq!(
            zone(
                &token,
                token.expires_at - threshold - Duration::from_millis(1),
                &options
            ),
            Zone::Fresh
        );
        assert_eq!(
            zone(&token, token.expires_at - threshold, &options),
            Zone::Stale
        );
    }

    #[test]
    fn expiry_margin_never_exceeds_half_the_refresh_margin() {
        let token = stored(issued(), Duration::from_mins(10));
        let options = ClientOptions {
            token_refresh_margin: Duration::from_secs(10),
            token_expiry_margin: Duration::from_secs(10),
            ..ClientOptions::default()
        };
        let ms = Duration::from_millis(1);

        let cases = [
            (Duration::from_secs(10) + ms, Zone::Fresh),
            (Duration::from_secs(10), Zone::Stale),
            (Duration::from_secs(5) + ms, Zone::Stale),
            (Duration::from_secs(5), Zone::Expiring),
        ];
        for (remaining, expected) in cases {
            assert_eq!(
                zone(&token, token.expires_at - remaining, &options),
                expected,
                "with {remaining:?} left"
            );
        }
    }

    /// With the default options, a token that lives as long as the shortest the server issues
    /// (20 seconds) or one minute is renewed at half of its life and still has a stale zone that
    /// a helper can answer from.
    #[test]
    fn short_lived_tokens_keep_a_stale_zone_under_the_default_options() {
        let options = ClientOptions::default();
        let ms = Duration::from_millis(1);

        // (lifetime, remaining, zone): the refresh margin is half of the lifetime, the expiry
        // margin half of that.
        let cases = [
            (
                Duration::from_secs(20),
                Duration::from_secs(10) + ms,
                Zone::Fresh,
            ),
            (
                Duration::from_secs(20),
                Duration::from_secs(10),
                Zone::Stale,
            ),
            (
                Duration::from_secs(20),
                Duration::from_secs(5) + ms,
                Zone::Stale,
            ),
            (
                Duration::from_secs(20),
                Duration::from_secs(5),
                Zone::Expiring,
            ),
            (
                Duration::from_mins(1),
                Duration::from_secs(30) + ms,
                Zone::Fresh,
            ),
            (Duration::from_mins(1), Duration::from_secs(30), Zone::Stale),
            (
                Duration::from_mins(1),
                Duration::from_secs(15) + ms,
                Zone::Stale,
            ),
            (
                Duration::from_mins(1),
                Duration::from_secs(15),
                Zone::Expiring,
            ),
        ];
        for (lifetime, remaining, expected) in cases {
            let token = stored(issued(), lifetime);
            assert_eq!(
                zone(&token, token.expires_at - remaining, &options),
                expected,
                "a {lifetime:?} token with {remaining:?} left"
            );
        }
    }

    /// A long token is renewed when five minutes of it are left, not at half of its life: more
    /// patience than that buys nothing, and a renewal every half hour is wasted.
    #[test]
    fn a_long_token_is_renewed_five_minutes_before_its_end() {
        let token = stored(issued(), Duration::from_hours(1));
        let ms = Duration::from_millis(1);

        assert_eq!(
            zone(
                &token,
                token.expires_at - Duration::from_mins(5) - ms,
                &ClientOptions::default()
            ),
            Zone::Fresh
        );
        assert_eq!(
            zone(
                &token,
                token.expires_at - Duration::from_mins(5),
                &ClientOptions::default()
            ),
            Zone::Stale
        );
    }

    #[test]
    fn expired_token_is_expiring_under_any_margins() {
        let token = stored(issued(), Duration::from_mins(10));
        let zero = ClientOptions {
            token_refresh_margin: Duration::ZERO,
            token_expiry_margin: Duration::ZERO,
            ..ClientOptions::default()
        };

        assert_eq!(zone(&token, token.expires_at, &zero), Zone::Expiring);
        assert_eq!(
            zone(&token, token.expires_at - Duration::from_millis(1), &zero),
            Zone::Fresh
        );
    }

    #[test]
    fn token_with_zero_lifetime_is_expiring() {
        let token = stored(issued(), Duration::ZERO);

        assert_eq!(
            zone(&token, issued(), &ClientOptions::default()),
            Zone::Expiring
        );
    }
}
