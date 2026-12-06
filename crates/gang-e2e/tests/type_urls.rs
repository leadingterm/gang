//! The JSON `@type` of an AIP-193 detail is the protobuf type URL of the same message.
//!
//! `gang-wire` models the details as JSON and sits in a lower ring than `gang-reapi`, which
//! generates their protobuf messages, so only a crate above both can pin the two together.

use gang_reapi::google::rpc::{BadRequest, ErrorInfo, RetryInfo};
use gang_wire::{ErrorReason, Status, internal_error_body};
use prost::Name;
use serde_json::Value;

fn detail_types(status: &Status) -> Result<Vec<String>, Box<dyn std::error::Error>> {
    let value = serde_json::to_value(status)?;
    let details = value["details"].as_array().ok_or("no details")?;
    Ok(details
        .iter()
        .filter_map(|detail| detail["@type"].as_str().map(str::to_owned))
        .collect())
}

#[test]
fn wire_detail_types_match_generated_type_urls() -> Result<(), Box<dyn std::error::Error>> {
    let status = Status::new(ErrorReason::RateLimited, "too many requests", [])
        .with_field_violation("filter", "is malformed")
        .with_retry_delay(std::time::Duration::from_secs(3));
    assert_eq!(
        detail_types(&status)?,
        [
            ErrorInfo::type_url(),
            BadRequest::type_url(),
            RetryInfo::type_url()
        ]
    );
    Ok(())
}

#[test]
fn internal_error_body_names_generated_error_info() -> Result<(), Box<dyn std::error::Error>> {
    let body: Value = serde_json::from_str(internal_error_body())?;
    assert_eq!(
        body["error"]["details"][0]["@type"],
        ErrorInfo::type_url().as_str()
    );
    Ok(())
}
