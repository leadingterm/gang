//! AIP-193 error envelope: the `{"error": …}` body of every non-2xx answer on `/v1/**`.
//!
//! Responses never reject unknown fields, so a client built against an older schema still reads
//! errors from a newer server: unknown detail types round-trip as [`Detail::Unrecognized`], and
//! unknown reasons and status codes are kept as text.

use std::collections::BTreeMap;
use std::fmt;
use std::sync::LazyLock;
use std::time::Duration;

use serde::de::{self, DeserializeOwned};
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use serde_json::{Map, Value};

/// Domain stamped on every [`ErrorInfo`] Gang emits.
pub const ERROR_DOMAIN: &str = "gang";

/// The type URL domain and protobuf package of every detail this crate models.
const DETAIL_DOMAIN: &str = "type.googleapis.com";
const DETAIL_PACKAGE: &str = "google.rpc";

/// A modelled `google.rpc` detail and its protobuf message name, the one fact its type URL derives
/// from. `gang-reapi` generates the protobuf side of the same messages (`prost::Name`); this
/// crate sits in a lower ring and cannot depend on it.
trait DetailType {
    /// Message name within [`DETAIL_PACKAGE`].
    const NAME: &'static str;

    /// The `@type` of the detail: `{domain}/{package}.{name}`.
    fn type_url() -> String {
        format!("{DETAIL_DOMAIN}/{DETAIL_PACKAGE}.{}", Self::NAME)
    }

    /// Whether `type_url` is exactly [`Self::type_url`], without allocating.
    fn is_type_url(type_url: &str) -> bool {
        type_url
            .strip_prefix(DETAIL_DOMAIN)
            .and_then(|rest| rest.strip_prefix('/'))
            .and_then(|rest| rest.strip_prefix(DETAIL_PACKAGE))
            .and_then(|rest| rest.strip_prefix('.'))
            == Some(Self::NAME)
    }
}

wire_enum! {
    /// `google.rpc.Code` names that Gang answers with.
    pub enum Code {
        /// The request is malformed; HTTP 400.
        InvalidArgument = "INVALID_ARGUMENT",
        /// The operation cannot proceed in the resource's current state; HTTP 400.
        FailedPrecondition = "FAILED_PRECONDITION",
        /// The request carries no valid credentials; HTTP 401.
        Unauthenticated = "UNAUTHENTICATED",
        /// The credentials may not perform the request; HTTP 403.
        PermissionDenied = "PERMISSION_DENIED",
        /// The named resource does not exist; HTTP 404.
        NotFound = "NOT_FOUND",
        /// The caller sent too many requests; HTTP 429.
        ResourceExhausted = "RESOURCE_EXHAUSTED",
        /// The server cannot serve the request now; HTTP 503.
        Unavailable = "UNAVAILABLE",
        /// The server did not answer in time; HTTP 504.
        DeadlineExceeded = "DEADLINE_EXCEEDED",
        /// The server failed unexpectedly; HTTP 500.
        Internal = "INTERNAL",
    }
}

impl Code {
    /// The HTTP status code the code is answered with; a code this version does not know
    /// answers as 500.
    #[must_use]
    pub const fn http(&self) -> u16 {
        match self {
            Self::InvalidArgument | Self::FailedPrecondition => 400,
            Self::Unauthenticated => 401,
            Self::PermissionDenied => 403,
            Self::NotFound => 404,
            Self::ResourceExhausted => 429,
            Self::Unavailable => 503,
            Self::DeadlineExceeded => 504,
            Self::Internal | Self::Unrecognized(_) => 500,
        }
    }
}

/// Declares [`ErrorReason`] and its catalog from one row per reason: the variant with its doc,
/// its wire name, its generic message, the `google.rpc.Code` it is answered with, and the keys
/// of its metadata. Rows are listed in catalog order.
macro_rules! reasons {
    (@unit $variant:ident) => {
        ()
    };
    (
        $(#[$enum_meta:meta])*
        pub enum ErrorReason {
            $(
                $(#[$variant_meta:meta])*
                $variant:ident = $name:literal, $message:literal, $code:ident, [$($key:literal),* $(,)?];
            )*
        }
    ) => {
        $(#[$enum_meta])*
        #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
        pub enum ErrorReason {
            $(
                $(#[$variant_meta])*
                $variant,
            )*
        }

        impl ErrorReason {
            /// Every reason, in catalog order.
            pub const ALL: [Self; <[()]>::len(&[$(reasons!(@unit $variant)),*])] = [
                $(Self::$variant,)*
            ];

            /// Wire spelling of the reason, `UPPER_SNAKE`.
            #[must_use]
            pub const fn as_str(self) -> &'static str {
                match self {
                    $(Self::$variant => $name,)*
                }
            }

            /// Generic, caller-facing message for the reason. Carries no detail about the
            /// request or the server, so it is safe to return to any caller.
            #[must_use]
            pub const fn message(self) -> &'static str {
                match self {
                    $(Self::$variant => $message,)*
                }
            }

            /// `google.rpc.Code` that the reason is answered with.
            #[must_use]
            pub const fn status(self) -> Code {
                match self {
                    $(Self::$variant => Code::$code,)*
                }
            }

            /// Keys of the [`ErrorInfo::metadata`] the reason carries, `lowerCamelCase`.
            #[must_use]
            pub const fn metadata_keys(self) -> &'static [&'static str] {
                match self {
                    $(Self::$variant => &[$($key),*],)*
                }
            }
        }

        impl std::str::FromStr for ErrorReason {
            type Err = UnknownErrorReason;

            fn from_str(name: &str) -> Result<Self, Self::Err> {
                match name {
                    $($name => Ok(Self::$variant),)*
                    _ => Err(UnknownErrorReason),
                }
            }
        }
    };
}

reasons! {
    /// Stable machine-readable cause of an error, carried in [`ErrorInfo::reason`].
    pub enum ErrorReason {
        /// The body or parameters are malformed, incomplete or of the wrong type.
        MalformedRequest = "MALFORMED_REQUEST", "invalid request", InvalidArgument, [];
        /// The request body exceeds the size limit.
        RequestTooLarge = "REQUEST_TOO_LARGE", "request body too large", InvalidArgument, [];
        /// The page token is not one the server issued.
        InvalidPageToken = "INVALID_PAGE_TOKEN", "invalid page token", InvalidArgument, [];
        /// The request names an identity provider the server does not configure.
        UnknownProvider = "UNKNOWN_PROVIDER", "unknown identity provider", InvalidArgument, ["provider"];
        /// A device authorization is still waiting for browser approval.
        AuthorizationPending = "AUTHORIZATION_PENDING", "the device authorization is not approved yet", FailedPrecondition, [];
        /// The identity provider rejected the submitted proof of identity.
        ProofRejected = "PROOF_REJECTED", "proof rejected", Unauthenticated, [];
        /// The request presents no credentials.
        CredentialsMissing = "CREDENTIALS_MISSING", "authentication required", Unauthenticated, [];
        /// The request presents credentials that are expired, malformed or for another audience.
        CredentialsInvalid = "CREDENTIALS_INVALID", "invalid credentials", Unauthenticated, [];
        /// The issuance policy refuses the request.
        PolicyDenied = "POLICY_DENIED", "policy denied", PermissionDenied, [];
        /// The caller's principal is revoked.
        PrincipalRevoked = "PRINCIPAL_REVOKED", "principal revoked", PermissionDenied, [];
        /// The caller lacks a permission the operation requires.
        MissingPermission = "MISSING_PERMISSION", "missing permission", PermissionDenied, ["permission"];
        /// No route matches the method and path.
        RouteNotFound = "ROUTE_NOT_FOUND", "no such route", NotFound, ["method", "path"];
        /// No device authorization with the requested code exists.
        DeviceAuthorizationNotFound = "DEVICE_AUTHORIZATION_NOT_FOUND", "no such device authorization", NotFound, ["deviceAuthorization"];
        /// No certificate with the requested serial exists.
        CertificateNotFound = "CERTIFICATE_NOT_FOUND", "certificate not found", NotFound, ["certificate"];
        /// No principal with the requested name exists.
        PrincipalNotFound = "PRINCIPAL_NOT_FOUND", "principal not found", NotFound, ["principal"];
        /// No live build with the requested name exists.
        BuildNotFound = "BUILD_NOT_FOUND", "build not found", NotFound, ["build"];
        /// The requested operation was never observed or is no longer retained.
        OperationAttributionNotFound = "OPERATION_ATTRIBUTION_NOT_FOUND", "operation attribution not found", NotFound, ["operationAttribution"];
        /// The caller sent too many requests to a route that is open to anyone.
        RateLimited = "RATE_LIMITED", "too many requests", ResourceExhausted, [];
        /// A backing dependency (ledger, identity provider or signer) is unavailable.
        DependencyUnavailable = "DEPENDENCY_UNAVAILABLE", "service unavailable", Unavailable, [];
        /// The request did not finish within the server's deadline.
        RequestTimedOut = "REQUEST_TIMED_OUT", "request timed out", DeadlineExceeded, [];
        /// The server failed unexpectedly; the cause is in its logs.
        InternalError = "INTERNAL_ERROR", "internal error", Internal, [];
    }
}

/// An error reason not recognized by this version.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("unknown error reason")]
pub struct UnknownErrorReason;

impl ErrorReason {
    /// HTTP status code the reason is answered with.
    #[must_use]
    pub fn http(self) -> u16 {
        self.status().http()
    }
}

impl fmt::Display for ErrorReason {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// The `google.rpc.ErrorInfo` detail: why the request failed.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ErrorInfo {
    /// `UPPER_SNAKE` reason. Kept as text so a reason from a newer server still parses.
    pub reason: String,
    /// Domain of the reason; always [`ERROR_DOMAIN`] for Gang.
    pub domain: String,
    /// Dynamic values behind the reason, keyed `lowerCamelCase`.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub metadata: BTreeMap<String, String>,
}

impl DetailType for ErrorInfo {
    const NAME: &'static str = "ErrorInfo";
}

impl crate::Known for ErrorInfo {
    fn is_known(&self) -> bool {
        self.reason.parse::<ErrorReason>().is_ok() && crate::Known::is_known(&self.metadata)
    }
}

/// One field-level problem in a [`BadRequest`].
#[derive(gang_macros::Known, Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FieldViolation {
    /// Name of the offending field, `lowerCamelCase`.
    pub field: String,
    /// Generic explanation of what is wrong with the field.
    pub description: String,
}

/// The `google.rpc.BadRequest` detail: the request fields that failed validation.
#[derive(gang_macros::Known, Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BadRequest {
    /// Every field that failed validation, in the order they were found.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub field_violations: Vec<FieldViolation>,
}

impl DetailType for BadRequest {
    const NAME: &'static str = "BadRequest";
}

/// The `google.rpc.RetryInfo` detail: how long the caller should wait before it retries.
#[derive(gang_macros::Known, Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RetryInfo {
    /// Delay before the retry, as a Google `Duration` string such as `3s`.
    #[serde(with = "crate::duration")]
    pub retry_delay: Duration,
}

impl DetailType for RetryInfo {
    const NAME: &'static str = "RetryInfo";
}

/// One entry of [`Status::details`].
///
/// Serialized as an object whose `@type` names the detail type. Types Gang does not model are
/// kept as the raw JSON value, so they round-trip unchanged.
#[derive(gang_macros::Known, Debug, Clone, PartialEq, Eq)]
pub enum Detail {
    /// The `google.rpc.ErrorInfo` detail.
    ErrorInfo(ErrorInfo),
    /// The `google.rpc.BadRequest` detail.
    BadRequest(BadRequest),
    /// The `google.rpc.RetryInfo` detail.
    RetryInfo(RetryInfo),
    /// A detail of a type this crate does not model, kept verbatim.
    Unrecognized(Value),
}

/// A modelled detail with its `@type` written first.
#[derive(Serialize)]
struct Tagged<'a, T: Serialize> {
    #[serde(rename = "@type")]
    type_url: String,
    #[serde(flatten)]
    detail: &'a T,
}

impl<'a, T: DetailType + Serialize> Tagged<'a, T> {
    fn new(detail: &'a T) -> Self {
        Self {
            type_url: T::type_url(),
            detail,
        }
    }
}

impl Serialize for Detail {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self {
            Self::ErrorInfo(info) => Tagged::new(info).serialize(serializer),
            Self::BadRequest(bad_request) => Tagged::new(bad_request).serialize(serializer),
            Self::RetryInfo(retry_info) => Tagged::new(retry_info).serialize(serializer),
            Self::Unrecognized(value) => value.serialize(serializer),
        }
    }
}

impl<'de> Deserialize<'de> for Detail {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let value = Value::deserialize(deserializer)?;
        let Value::Object(map) = value else {
            return Ok(Self::Unrecognized(value));
        };
        let detail_type = map
            .get("@type")
            .and_then(Value::as_str)
            .map(str::to_owned)
            .unwrap_or_default();
        if ErrorInfo::is_type_url(&detail_type) {
            typed_detail(map, Self::ErrorInfo)
        } else if BadRequest::is_type_url(&detail_type) {
            typed_detail(map, Self::BadRequest)
        } else if RetryInfo::is_type_url(&detail_type) {
            typed_detail(map, Self::RetryInfo)
        } else {
            Ok(Self::Unrecognized(Value::Object(map)))
        }
    }
}

/// Builds a modelled detail from the object `map` with its `@type` key removed.
fn typed_detail<T: DeserializeOwned, E: de::Error>(
    mut map: Map<String, Value>,
    wrap: fn(T) -> Detail,
) -> Result<Detail, E> {
    map.remove("@type");
    serde_json::from_value(Value::Object(map))
        .map(wrap)
        .map_err(E::custom)
}

/// The `google.rpc.Status` object: the body of the error envelope.
#[derive(gang_macros::Known, Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Status {
    /// HTTP status code of the answer.
    pub code: u16,
    /// Generic, human-readable message. Never carries secrets or internal causes.
    pub message: String,
    /// `google.rpc.Code` name that corresponds to [`code`](Self::code).
    pub status: Code,
    /// Structured details; [`Detail::ErrorInfo`] appears exactly once for Gang errors.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub details: Vec<Detail>,
}

/// The `{"error": …}` envelope of every non-2xx answer on `/v1/**`.
#[derive(gang_macros::Known, Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ErrorResponse {
    /// The error itself.
    pub error: Status,
}

impl Status {
    /// Status for `reason`, with `message` and one [`ErrorInfo`] carrying `metadata`.
    ///
    /// The HTTP code and `google.rpc.Code` follow from the reason.
    #[must_use]
    pub fn new(
        reason: ErrorReason,
        message: impl Into<String>,
        metadata: impl IntoIterator<Item = (&'static str, String)>,
    ) -> Self {
        let metadata = metadata
            .into_iter()
            .map(|(key, value)| (key.to_owned(), value))
            .collect();
        Self {
            code: reason.http(),
            message: message.into(),
            status: reason.status(),
            details: vec![Detail::ErrorInfo(ErrorInfo {
                reason: reason.as_str().to_owned(),
                domain: ERROR_DOMAIN.to_owned(),
                metadata,
            })],
        }
    }

    /// Adds a field-level problem to the [`BadRequest`] detail, creating it on first use.
    #[must_use]
    pub fn with_field_violation(
        mut self,
        field: impl Into<String>,
        description: impl Into<String>,
    ) -> Self {
        let violation = FieldViolation {
            field: field.into(),
            description: description.into(),
        };
        if let Some(bad_request) = self.details.iter_mut().find_map(|detail| match detail {
            Detail::BadRequest(bad_request) => Some(bad_request),
            _ => None,
        }) {
            bad_request.field_violations.push(violation);
        } else {
            self.details.push(Detail::BadRequest(BadRequest {
                field_violations: vec![violation],
            }));
        }
        self
    }

    /// The first [`ErrorInfo`] detail, if any.
    #[must_use]
    pub fn error_info(&self) -> Option<&ErrorInfo> {
        self.details.iter().find_map(|detail| match detail {
            Detail::ErrorInfo(info) => Some(info),
            _ => None,
        })
    }

    /// The reason named by [`error_info`](Self::error_info), when this crate knows it.
    #[must_use]
    pub fn reason(&self) -> Option<ErrorReason> {
        self.error_info().and_then(|info| info.reason.parse().ok())
    }

    /// Adds a retry hint: a [`RetryInfo`] detail appended after the existing details.
    #[must_use]
    pub fn with_retry_delay(mut self, delay: Duration) -> Self {
        self.details
            .push(Detail::RetryInfo(RetryInfo { retry_delay: delay }));
        self
    }

    /// The delay of the first [`RetryInfo`] detail, if any.
    #[must_use]
    pub fn retry_delay(&self) -> Option<Duration> {
        self.details.iter().find_map(|detail| match detail {
            Detail::RetryInfo(info) => Some(info.retry_delay),
            _ => None,
        })
    }
}

impl From<Status> for ErrorResponse {
    fn from(error: Status) -> Self {
        Self { error }
    }
}

impl From<ErrorReason> for Status {
    /// A status for a reason that carries no metadata: its generic message and one `ErrorInfo`
    /// without metadata. Reasons that carry metadata keys are built with `Status::new`.
    fn from(reason: ErrorReason) -> Self {
        Self::new(reason, reason.message(), [])
    }
}

/// Exact body served when an internal error occurs and no other body can be built.
///
/// It is the serialized form of `ErrorResponse::from(Status::new(InternalError, "internal
/// error", []))`, assembled from the same typed parts and formatted rather than serialized, so it
/// cannot fail; a test pins the two together.
#[must_use]
pub fn internal_error_body() -> &'static str {
    static BODY: LazyLock<String> = LazyLock::new(|| {
        let reason = ErrorReason::InternalError;
        format!(
            r#"{{"error":{{"code":{},"message":"{}","status":"{}","details":[{{"@type":"{}","reason":"{}","domain":"{ERROR_DOMAIN}"}}]}}}}"#,
            reason.http(),
            reason.message(),
            reason.status().as_str(),
            ErrorInfo::type_url(),
            reason.as_str(),
        )
    });
    &BODY
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn unknown_detail_and_reason_are_not_known() {
        use crate::Known;

        let base = json!({"error": {"code": 400, "message": "invalid request", "status": "INVALID_ARGUMENT",
            "details": [{"@type": "type.googleapis.com/google.rpc.ErrorInfo",
                "reason": "MALFORMED_REQUEST", "domain": "gang"}]}});
        let known: ErrorResponse =
            serde_json::from_value(base.clone()).expect("known error parses");
        assert!(known.is_known());
        let mut unknown_detail = base.clone();
        unknown_detail["error"]["details"][0]["@type"] = json!("type.example/Unknown");
        let unknown_detail: ErrorResponse =
            serde_json::from_value(unknown_detail).expect("unknown detail parses");
        assert!(!unknown_detail.is_known());
        let mut unknown_reason = base;
        unknown_reason["error"]["details"][0]["reason"] = json!("TYPO");
        let unknown_reason: ErrorResponse =
            serde_json::from_value(unknown_reason).expect("unknown reason parses");
        assert!(!unknown_reason.is_known());
    }

    #[test]
    fn all_reasons_are_distinct_upper_snake_and_round_trip_by_name() {
        let names: std::collections::BTreeSet<&str> = ErrorReason::ALL
            .iter()
            .map(|reason| reason.as_str())
            .collect();
        assert_eq!(names.len(), ErrorReason::ALL.len());
        for reason in ErrorReason::ALL {
            let name = reason.as_str();
            assert!(
                name.chars().all(|c| c.is_ascii_uppercase() || c == '_'),
                "{name} is not UPPER_SNAKE"
            );
            assert_eq!(name.parse::<ErrorReason>(), Ok(reason));
            assert_eq!(reason.to_string(), name);
        }
        assert!("NO_SUCH_REASON".parse::<ErrorReason>().is_err());
    }

    #[test]
    fn messages_are_distinct() {
        let messages: std::collections::BTreeSet<&str> = ErrorReason::ALL
            .iter()
            .map(|reason| reason.message())
            .collect();
        assert_eq!(messages.len(), ErrorReason::ALL.len());
    }

    #[test]
    fn http_and_status_follow_the_catalog() {
        let table = [
            (ErrorReason::MalformedRequest, 400, Code::InvalidArgument),
            (ErrorReason::RequestTooLarge, 400, Code::InvalidArgument),
            (ErrorReason::InvalidPageToken, 400, Code::InvalidArgument),
            (ErrorReason::UnknownProvider, 400, Code::InvalidArgument),
            (
                ErrorReason::AuthorizationPending,
                400,
                Code::FailedPrecondition,
            ),
            (ErrorReason::ProofRejected, 401, Code::Unauthenticated),
            (ErrorReason::CredentialsMissing, 401, Code::Unauthenticated),
            (ErrorReason::CredentialsInvalid, 401, Code::Unauthenticated),
            (ErrorReason::PolicyDenied, 403, Code::PermissionDenied),
            (ErrorReason::PrincipalRevoked, 403, Code::PermissionDenied),
            (ErrorReason::MissingPermission, 403, Code::PermissionDenied),
            (ErrorReason::RouteNotFound, 404, Code::NotFound),
            (
                ErrorReason::DeviceAuthorizationNotFound,
                404,
                Code::NotFound,
            ),
            (ErrorReason::CertificateNotFound, 404, Code::NotFound),
            (ErrorReason::PrincipalNotFound, 404, Code::NotFound),
            (ErrorReason::BuildNotFound, 404, Code::NotFound),
            (
                ErrorReason::OperationAttributionNotFound,
                404,
                Code::NotFound,
            ),
            (ErrorReason::RateLimited, 429, Code::ResourceExhausted),
            (ErrorReason::DependencyUnavailable, 503, Code::Unavailable),
            (ErrorReason::RequestTimedOut, 504, Code::DeadlineExceeded),
            (ErrorReason::InternalError, 500, Code::Internal),
        ];
        assert_eq!(table.len(), ErrorReason::ALL.len());
        for (reason, http, status) in table {
            assert_eq!(reason.http(), http, "{reason}");
            assert_eq!(reason.status(), status, "{reason}");
        }
    }

    #[test]
    fn metadata_keys_follow_the_catalog() {
        let table: &[(ErrorReason, &[&str])] = &[
            (ErrorReason::MalformedRequest, &[]),
            (ErrorReason::RequestTooLarge, &[]),
            (ErrorReason::InvalidPageToken, &[]),
            (ErrorReason::UnknownProvider, &["provider"]),
            (ErrorReason::AuthorizationPending, &[]),
            (ErrorReason::ProofRejected, &[]),
            (ErrorReason::CredentialsMissing, &[]),
            (ErrorReason::CredentialsInvalid, &[]),
            (ErrorReason::PolicyDenied, &[]),
            (ErrorReason::PrincipalRevoked, &[]),
            (ErrorReason::MissingPermission, &["permission"]),
            (ErrorReason::RouteNotFound, &["method", "path"]),
            (
                ErrorReason::DeviceAuthorizationNotFound,
                &["deviceAuthorization"],
            ),
            (ErrorReason::CertificateNotFound, &["certificate"]),
            (ErrorReason::PrincipalNotFound, &["principal"]),
            (ErrorReason::BuildNotFound, &["build"]),
            (
                ErrorReason::OperationAttributionNotFound,
                &["operationAttribution"],
            ),
            (ErrorReason::RateLimited, &[]),
            (ErrorReason::DependencyUnavailable, &[]),
            (ErrorReason::RequestTimedOut, &[]),
            (ErrorReason::InternalError, &[]),
        ];
        for (reason, keys) in table {
            assert_eq!(reason.metadata_keys(), *keys, "{reason}");
        }
    }

    #[test]
    fn adr_example_parses_and_matches_the_typed_constructor() {
        let value = json!({
            "error": {
                "code": 403,
                "message": "Missing permission events.read.",
                "status": "PERMISSION_DENIED",
                "details": [{
                    "@type": "type.googleapis.com/google.rpc.ErrorInfo",
                    "reason": "MISSING_PERMISSION",
                    "domain": "gang",
                    "metadata": {"permission": "events.read"}
                }]
            }
        });
        let response: ErrorResponse =
            serde_json::from_value(value.clone()).expect("example parses");
        assert_eq!(
            serde_json::to_value(&response).expect("example serializes"),
            value
        );
        let expected = ErrorResponse::from(Status::new(
            ErrorReason::MissingPermission,
            "Missing permission events.read.",
            [("permission", "events.read".to_owned())],
        ));
        assert_eq!(response, expected);
        assert_eq!(
            response.error.reason(),
            Some(ErrorReason::MissingPermission)
        );
    }

    #[test]
    fn unknown_fields_status_detail_type_and_reason_are_tolerated() {
        let value = json!({
            "error": {
                "code": 400,
                "message": "bad",
                "status": "SOMETHING_NEW",
                "futureField": 1,
                "details": [
                    {
                        "@type": "type.googleapis.com/google.rpc.ErrorInfo",
                        "reason": "FUTURE_REASON",
                        "domain": "gang",
                        "extra": true
                    },
                    {
                        "@type": "type.googleapis.com/google.rpc.Help",
                        "links": []
                    }
                ]
            },
            "topLevel": true
        });
        let response: ErrorResponse =
            serde_json::from_value(value.clone()).expect("tolerant read succeeds");
        assert_eq!(
            response.error.status,
            Code::Unrecognized("SOMETHING_NEW".to_owned())
        );
        assert_eq!(response.error.reason(), None);
        assert_eq!(
            response.error.error_info().map(|info| info.reason.as_str()),
            Some("FUTURE_REASON")
        );
        assert_eq!(
            response.error.details[1],
            Detail::Unrecognized(value["error"]["details"][1].clone())
        );
        let detail_json = serde_json::to_value(&response.error.details[1]).expect("serializes");
        assert_eq!(detail_json, value["error"]["details"][1]);
    }

    #[test]
    fn with_field_violation_builds_one_bad_request_after_error_info() {
        let status = Status::new(
            ErrorReason::MalformedRequest,
            "invalid request",
            std::iter::empty(),
        )
        .with_field_violation("pageSize", "must not be negative")
        .with_field_violation("filter", "is malformed");
        assert_eq!(status.details.len(), 2);
        assert!(matches!(status.details[0], Detail::ErrorInfo(_)));
        let Detail::BadRequest(bad_request) = &status.details[1] else {
            panic!("second detail is not a BadRequest");
        };
        assert_eq!(
            bad_request.field_violations,
            vec![
                FieldViolation {
                    field: "pageSize".to_owned(),
                    description: "must not be negative".to_owned(),
                },
                FieldViolation {
                    field: "filter".to_owned(),
                    description: "is malformed".to_owned(),
                },
            ]
        );
        let value = serde_json::to_value(&status).expect("status serializes");
        assert_eq!(
            value["details"][1]["@type"],
            "type.googleapis.com/google.rpc.BadRequest"
        );
    }

    #[test]
    fn internal_error_body_is_pinned_to_the_typed_value() {
        let typed = ErrorResponse::from(Status::new(
            ErrorReason::InternalError,
            "internal error",
            std::iter::empty(),
        ));
        assert_eq!(
            internal_error_body(),
            serde_json::to_string(&typed).expect("envelope serializes")
        );
        let parsed: ErrorResponse =
            serde_json::from_str(internal_error_body()).expect("body parses");
        assert_eq!(parsed, typed);
    }

    #[test]
    fn details_are_omitted_when_empty_and_metadata_when_empty() {
        let status = Status {
            code: 500,
            message: "internal error".to_owned(),
            status: Code::Internal,
            details: Vec::new(),
        };
        let value = serde_json::to_value(&status).expect("status serializes");
        assert_eq!(
            value,
            json!({"code": 500, "message": "internal error", "status": "INTERNAL"})
        );
        let info = ErrorInfo {
            reason: "INTERNAL_ERROR".to_owned(),
            domain: ERROR_DOMAIN.to_owned(),
            metadata: BTreeMap::new(),
        };
        let value = serde_json::to_value(&info).expect("info serializes");
        assert_eq!(value, json!({"reason": "INTERNAL_ERROR", "domain": "gang"}));
    }

    #[test]
    fn only_the_exact_google_type_url_is_a_modelled_detail() {
        for foreign in [
            "example.test/google.rpc.ErrorInfo",
            "/google.rpc.ErrorInfo",
            "google.rpc.ErrorInfo",
            "type.googleapis.com/google.rpc.ErrorInfoX",
            "type.googleapis.com/google.rpc.",
            "type.googleapis.com/google.rpc",
            "",
        ] {
            let value = json!({"@type": foreign, "reason": "INTERNAL_ERROR", "domain": "gang"});
            let detail: Detail = serde_json::from_value(value.clone()).expect("detail parses");
            assert_eq!(detail, Detail::Unrecognized(value), "{foreign:?}");
        }
        let exact = json!({
            "@type": "type.googleapis.com/google.rpc.ErrorInfo",
            "reason": "INTERNAL_ERROR",
            "domain": "gang"
        });
        let detail: Detail = serde_json::from_value(exact).expect("detail parses");
        assert!(matches!(detail, Detail::ErrorInfo(_)));
    }

    #[test]
    fn detail_type_is_the_first_key_on_the_wire() {
        let detail = Detail::ErrorInfo(ErrorInfo {
            reason: "INTERNAL_ERROR".to_owned(),
            domain: ERROR_DOMAIN.to_owned(),
            metadata: BTreeMap::new(),
        });
        let text = serde_json::to_string(&detail).expect("detail serializes");
        assert!(
            text.starts_with(r#"{"@type":"type.googleapis.com/google.rpc.ErrorInfo","#),
            "{text}"
        );
    }

    #[test]
    fn retry_delay_serializes_as_retry_info_and_reads_back() {
        let status = Status::new(
            ErrorReason::RateLimited,
            "too many requests",
            std::iter::empty(),
        )
        .with_retry_delay(Duration::from_secs(3));
        let value = serde_json::to_value(&status).expect("status serializes");
        assert_eq!(
            value,
            json!({
                "code": 429,
                "message": "too many requests",
                "status": "RESOURCE_EXHAUSTED",
                "details": [
                    {
                        "@type": "type.googleapis.com/google.rpc.ErrorInfo",
                        "reason": "RATE_LIMITED",
                        "domain": "gang"
                    },
                    {
                        "@type": "type.googleapis.com/google.rpc.RetryInfo",
                        "retryDelay": "3s"
                    }
                ]
            })
        );
        let parsed: Status = serde_json::from_value(value).expect("status parses");
        assert_eq!(parsed, status);
        assert_eq!(parsed.retry_delay(), Some(Duration::from_secs(3)));
    }

    #[test]
    fn status_http_matches_http_for_every_reason() {
        for reason in ErrorReason::ALL {
            assert_eq!(reason.status().http(), reason.http(), "{reason}");
        }
    }

    #[test]
    fn code_http_maps_each_code_and_answers_unknown_as_500() {
        let table = [
            (Code::InvalidArgument, 400),
            (Code::FailedPrecondition, 400),
            (Code::Unauthenticated, 401),
            (Code::PermissionDenied, 403),
            (Code::NotFound, 404),
            (Code::ResourceExhausted, 429),
            (Code::Unavailable, 503),
            (Code::DeadlineExceeded, 504),
            (Code::Internal, 500),
            (Code::Unrecognized("FUTURE_CODE".to_owned()), 500),
        ];
        for (code, http) in table {
            assert_eq!(code.http(), http, "{code}");
        }
    }

    #[test]
    fn from_reason_builds_a_status_with_one_metadata_free_error_info() {
        let status = Status::from(ErrorReason::RateLimited);
        assert_eq!(status.code, 429);
        assert_eq!(status.status, Code::ResourceExhausted);
        assert_eq!(status.message, "too many requests");
        assert_eq!(
            status.details,
            vec![Detail::ErrorInfo(ErrorInfo {
                reason: "RATE_LIMITED".to_owned(),
                domain: ERROR_DOMAIN.to_owned(),
                metadata: BTreeMap::new(),
            })]
        );
    }
}
