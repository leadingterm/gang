//! The wire format of Bazel's credential helper protocol: the request Bazel writes to the helper's
//! standard input, and the reply the helper writes to its standard output.

use gang_clock::Timestamp;
use gang_types::Url;
use serde::Deserialize;

use crate::client::BearerToken;

/// The request Bazel sends to a credential helper, read from its standard input.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct CredentialRequest {
    /// The URI of the remote cache or executor the credential is for.
    pub uri: Url,
}

/// The helper's answer to one request.
#[must_use]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HelperReply {
    /// The JSON Bazel reads from standard output.
    pub reply: String,
    /// Whether the token in `reply` is stale, so a replacement is due now. The process that
    /// prints the reply starts it (see [`crate::Client::refresh`]).
    pub refresh_due: bool,
}

/// The helper's reply for `token`: the authorization header and the time Bazel should ask again,
/// `expires`. Bazel caches the reply until then (`CredentialCacheExpiry`), so `expires` is chosen
/// by the caller: before the token's own expiry, while it can still be answered from quickly.
/// Bazel expects exactly this shape on standard output.
#[must_use]
pub fn credential_reply(token: &BearerToken, expires: Timestamp) -> String {
    serde_json::json!({
        "headers": {"authorization": [format!("Bearer {}", token.value.expose())]},
        "expires": round_up_to_second(expires).to_rfc3339_seconds(),
    })
    .to_string()
}

/// `instant` rounded up to a whole second, the precision of `expires`. Rounding down would have
/// Bazel ask again just before `instant`, still inside the zone it is meant to leave.
fn round_up_to_second(instant: Timestamp) -> Timestamp {
    Timestamp::from_unix_millis(instant.as_unix_millis().div_ceil(1_000) * 1_000)
}

#[cfg(test)]
mod tests {
    use gang_clock::Timestamp;
    use gang_types::{AccessToken, Url};

    use super::{CredentialRequest, credential_reply};
    use crate::client::BearerToken;

    #[test]
    fn parses_bazel_request() {
        let request: CredentialRequest =
            serde_json::from_str(r#"{"uri":"https://cache.example.com/"}"#)
                .expect("request parses");

        assert_eq!(
            request,
            CredentialRequest {
                uri: Url::parse("https://cache.example.com/").expect("url is valid"),
            }
        );
    }

    #[test]
    fn rejects_non_json_request() {
        let result = serde_json::from_str::<CredentialRequest>("uri=https://cache.example.com/");

        assert!(result.is_err());
    }

    #[test]
    fn reply_has_bazel_shape() {
        let token = BearerToken {
            value: AccessToken::new("gang-token"),
            expires_at: Timestamp::from_unix_millis(1_793_966_400_000),
        };

        let reply = credential_reply(&token, token.expires_at);

        let parsed: serde_json::Value = serde_json::from_str(&reply).expect("reply is JSON");

        assert_eq!(
            parsed,
            serde_json::json!({
                "headers": {"authorization": ["Bearer gang-token"]},
                "expires": "2026-11-06T12:00:00Z",
            })
        );
    }

    #[test]
    fn reply_is_valid_json() {
        let token = BearerToken {
            value: AccessToken::new("a\"b"),
            expires_at: Timestamp::UNIX_EPOCH,
        };

        let parsed: serde_json::Value =
            serde_json::from_str(&credential_reply(&token, token.expires_at))
                .expect("reply is JSON");

        assert_eq!(parsed["headers"]["authorization"][0], "Bearer a\"b");
    }

    #[test]
    fn reply_expiry_is_the_given_instant_rounded_up_to_whole_seconds() {
        let token = BearerToken {
            value: AccessToken::new("gang-token"),
            expires_at: Timestamp::from_unix_millis(1_800_000_000_000),
        };

        for (millis, expected) in [
            (1_700_000_000_000, "2023-11-14T22:13:20Z"),
            (1_700_000_000_001, "2023-11-14T22:13:21Z"),
            (1_700_000_000_999, "2023-11-14T22:13:21Z"),
        ] {
            let reply = credential_reply(&token, Timestamp::from_unix_millis(millis));
            let parsed: serde_json::Value = serde_json::from_str(&reply).expect("reply is JSON");

            assert_eq!(parsed["expires"], expected, "for {millis}");
        }
    }
}
