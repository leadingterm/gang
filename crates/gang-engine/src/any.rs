//! Protobuf `Any` packing and matching by message type.
//!
//! Every generated message implements [`prost::Name`], which owns its type URL, so no site spells
//! one by hand.

use prost::{Message, Name};
use prost_types::Any;

/// Packs `message` as an `Any` carrying its own type URL.
pub(crate) fn pack<M: Message + Name>(message: &M) -> Any {
    Any {
        type_url: M::type_url(),
        value: message.encode_to_vec(),
    }
}

/// Whether `any` carries an `M`: its type URL is exactly `M`'s, domain included.
pub(crate) fn is<M: Name>(any: &Any) -> bool {
    any.type_url == M::type_url()
}

/// Whether `any` names `M` under any domain: its type URL ends in `/` and `M`'s full name.
pub(crate) fn names<M: Name>(any: &Any) -> bool {
    any.type_url
        .strip_suffix(M::full_name().as_str())
        .is_some_and(|domain| domain.ends_with('/'))
}

#[cfg(test)]
mod tests {
    use gang_reapi::google::rpc::{DebugInfo, ErrorInfo, RetryInfo};
    use prost::Message as _;
    use prost_types::Any;

    use super::{is, names, pack};

    #[test]
    fn pack_carries_the_message_type_url_and_encoding() {
        let retry = RetryInfo {
            retry_delay: Some(prost_types::Duration {
                seconds: 2,
                nanos: 0,
            }),
        };
        let any = pack(&retry);
        assert_eq!(any.type_url, "type.googleapis.com/google.rpc.RetryInfo");
        assert_eq!(any.value, retry.encode_to_vec());
    }

    #[test]
    fn is_requires_the_exact_type_url_domain_included() {
        let info = pack(&ErrorInfo::default());
        assert!(is::<ErrorInfo>(&info));
        assert!(!is::<RetryInfo>(&info));
        assert!(!is::<DebugInfo>(&info));
        for foreign in [
            "example.test/google.rpc.ErrorInfo",
            "/google.rpc.ErrorInfo",
            "google.rpc.ErrorInfo",
            "ErrorInfo",
            "type.googleapis.com/google.rpc.ErrorInfoX",
            "type.googleapis.com/google.rpc.ErrorInf",
        ] {
            let any = Any {
                type_url: foreign.to_owned(),
                value: Vec::new(),
            };
            assert!(!is::<ErrorInfo>(&any), "{foreign}");
        }
    }

    #[test]
    fn names_ignores_the_domain_but_not_the_message() {
        for domain in ["type.googleapis.com", "example.test", "a/b", ""] {
            let any = Any {
                type_url: format!("{domain}/google.rpc.ErrorInfo"),
                value: Vec::new(),
            };
            assert!(names::<ErrorInfo>(&any), "{domain}");
            assert!(!names::<RetryInfo>(&any), "{domain}");
        }
        for bare in [
            "google.rpc.ErrorInfo",
            "ErrorInfo",
            "type.googleapis.com/google.rpc.ErrorInfoX",
        ] {
            let any = Any {
                type_url: bare.to_owned(),
                value: Vec::new(),
            };
            assert!(!names::<ErrorInfo>(&any), "{bare}");
        }
    }
}
