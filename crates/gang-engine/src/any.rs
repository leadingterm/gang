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

/// Whether `any` carries an `M`, whatever domain prefixes its type URL.
pub(crate) fn is<M: Name>(any: &Any) -> bool {
    any.type_url
        .rsplit_once('/')
        .is_some_and(|(_, full_name)| full_name == M::full_name())
}

#[cfg(test)]
mod tests {
    use gang_reapi::google::rpc::{DebugInfo, ErrorInfo, RetryInfo};
    use prost::Message as _;

    use super::{is, pack};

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
    fn is_distinguishes_message_types_and_ignores_the_domain() {
        let info = pack(&ErrorInfo::default());
        assert!(is::<ErrorInfo>(&info));
        assert!(!is::<RetryInfo>(&info));
        let mut elsewhere = info;
        elsewhere.type_url = "example.test/google.rpc.ErrorInfo".to_owned();
        assert!(is::<ErrorInfo>(&elsewhere));
        elsewhere.type_url = "ErrorInfo".to_owned();
        assert!(!is::<ErrorInfo>(&elsewhere), "a bare name has no package");
        assert!(!is::<DebugInfo>(&pack(&ErrorInfo::default())));
    }
}
