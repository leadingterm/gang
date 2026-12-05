//! The identity a credential is issued to: the provider that vouched for it and the principal
//! that provider names.

use std::fmt;
use std::str::FromStr;

use serde::{Deserialize, Serialize};

use crate::{IdentityError, InstanceId, Principal, ProviderName};

/// An EC2 instance ARN with a strictly validated instance identity.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Ec2InstanceArn {
    original: String,
    instance: InstanceId,
    account: String,
    region: String,
}

/// An invalid EC2 instance ARN.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("invalid EC2 instance ARN")]
pub struct Ec2InstanceArnError;

impl TryFrom<&str> for Ec2InstanceArn {
    type Error = Ec2InstanceArnError;

    fn try_from(value: &str) -> Result<Self, Self::Error> {
        let mut parts = value.split(':');
        let (
            Some("arn"),
            Some(partition),
            Some("ec2"),
            Some(region),
            Some(account),
            Some(resource),
            None,
        ) = (
            parts.next(),
            parts.next(),
            parts.next(),
            parts.next(),
            parts.next(),
            parts.next(),
            parts.next(),
        )
        else {
            return Err(Ec2InstanceArnError);
        };
        let valid_segment = |s: &str| !s.is_empty() && s.bytes().all(|b| b.is_ascii_lowercase());
        let valid_partition = partition == "aws"
            || partition
                .strip_prefix("aws-")
                .is_some_and(|s| s.split('-').all(valid_segment));
        let Some((region_prefix, region_number)) = region.rsplit_once('-') else {
            return Err(Ec2InstanceArnError);
        };
        let valid_region = region_prefix.contains('-')
            && region_prefix.split('-').all(valid_segment)
            && !region_number.is_empty()
            && region_number.bytes().all(|b| b.is_ascii_digit());
        let Some(instance_text) = resource.strip_prefix("instance/") else {
            return Err(Ec2InstanceArnError);
        };
        let Some(id) = instance_text.strip_prefix("i-") else {
            return Err(Ec2InstanceArnError);
        };
        if !valid_partition
            || !valid_region
            || account.len() != 12
            || !account.bytes().all(|b| b.is_ascii_digit())
            || !matches!(id.len(), 8 | 17)
            || !id
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        {
            return Err(Ec2InstanceArnError);
        }
        let instance = InstanceId::try_new(instance_text).map_err(|_| Ec2InstanceArnError)?;
        Ok(Self {
            original: value.to_owned(),
            instance,
            account: account.to_owned(),
            region: region.to_owned(),
        })
    }
}

impl Ec2InstanceArn {
    /// The validated original ARN.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.original
    }
    /// The EC2 instance identifier.
    #[must_use]
    pub fn instance(&self) -> &InstanceId {
        &self.instance
    }
    /// The twelve-digit AWS account.
    #[must_use]
    pub fn account(&self) -> &str {
        &self.account
    }
    /// The AWS region.
    #[must_use]
    pub fn region(&self) -> &str {
        &self.region
    }
}

/// A principal scoped to the identity provider that names it.
///
/// Renders as `provider:principal`. The provider is a slug and never contains `:`, so parsing
/// splits at the first `:`; a principal may contain `:` itself, as in
/// `repo:org/name:ref:refs/heads/main`.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Identity {
    /// The identity provider that names the principal.
    pub provider: ProviderName,
    /// The principal, as the provider names it.
    pub principal: Principal,
}

impl Identity {
    /// Pairs a provider with the principal it names.
    #[must_use]
    pub fn new(provider: ProviderName, principal: Principal) -> Self {
        Self {
            provider,
            principal,
        }
    }
}

impl fmt::Display for Identity {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}:{}", self.provider, self.principal)
    }
}

impl FromStr for Identity {
    type Err = IdentityError;

    /// Parses `provider:principal`, splitting at the first `:`.
    ///
    /// # Errors
    ///
    /// Returns [`IdentityError::MissingSeparator`] when there is no `:`,
    /// [`IdentityError::Provider`] when the text before the first `:` is not a valid provider
    /// name, or [`IdentityError::Principal`] when the text after it is not a valid principal.
    fn from_str(value: &str) -> Result<Self, Self::Err> {
        let Some((provider, principal)) = value.split_once(':') else {
            return Err(IdentityError::MissingSeparator {
                input: value.to_owned(),
            });
        };
        Ok(Self::new(
            ProviderName::try_new(provider).map_err(IdentityError::Provider)?,
            Principal::try_new(principal).map_err(IdentityError::Principal)?,
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::NameError;

    #[test]
    fn ec2_instance_arn_validates_all_parts() {
        for value in [
            "arn:aws:ec2:us-east-1:123456789012:instance/i-1234abcd",
            "arn:aws-us-gov:ec2:us-gov-west-1:123456789012:instance/i-0123456789abcdef0",
        ] {
            let arn = Ec2InstanceArn::try_from(value).unwrap();
            assert_eq!(arn.account(), "123456789012");
            assert!(arn.instance().as_str().starts_with("i-"));
        }
        for value in [
            "arn:aws:iam::123456789012:role/worker",
            "arn:aws:ec2::123456789012:instance/i-1234abcd",
            "arn:aws:ec2:us-east-1:12345678901a:instance/i-1234abcd",
            "arn:aws:ec2:us-east-1:123456789012:instance/i-1234abcd/extra",
            "arn:aws:ec2:us-east-1:123456789012:instance/i-1234ABCd",
            "arn:aws:ec2:us-east-1:123456789012:instance/i-123",
            " arn:aws:ec2:us-east-1:123456789012:instance/i-1234abcd",
            "arn:aws:ec2:us-east-1:123456789012:instance/i-1234abcd:extra",
        ] {
            assert!(Ec2InstanceArn::try_from(value).is_err(), "accepted {value}");
        }
    }

    fn identity(provider: &str, principal: &str) -> Identity {
        Identity::new(
            ProviderName::try_new(provider).expect("test provider is a valid name"),
            Principal::try_new(principal).expect("test principal is a valid name"),
        )
    }

    #[test]
    fn display_and_parse_round_trip() {
        let original = identity("aws-workers", "dev@example.com");
        let text = original.to_string();
        assert_eq!(text, "aws-workers:dev@example.com");
        assert_eq!(text.parse::<Identity>(), Ok(original));
    }

    #[test]
    fn parse_splits_at_first_colon_so_principal_may_contain_colons() {
        let parsed: Identity = "github-actions:repo:org/name:ref:refs/heads/main"
            .parse()
            .expect("text with a valid provider and colons in the principal parses");
        assert_eq!(parsed.provider.as_str(), "github-actions");
        assert_eq!(
            parsed.principal.as_str(),
            "repo:org/name:ref:refs/heads/main"
        );
        assert_eq!(
            parsed.to_string(),
            "github-actions:repo:org/name:ref:refs/heads/main"
        );
    }

    #[test]
    fn parse_rejects_text_without_separator() {
        assert_eq!(
            "aws-workers".parse::<Identity>(),
            Err(IdentityError::MissingSeparator {
                input: "aws-workers".to_owned(),
            })
        );
    }

    #[test]
    fn parse_rejects_invalid_provider() {
        assert_eq!(
            "AWS:dev".parse::<Identity>(),
            Err(IdentityError::Provider(NameError::InvalidCharacter {
                kind: "provider name",
                character: 'A',
            }))
        );
        assert_eq!(
            ":dev".parse::<Identity>(),
            Err(IdentityError::Provider(NameError::Empty {
                kind: "provider name",
            }))
        );
    }

    #[test]
    fn parse_rejects_empty_principal() {
        assert_eq!(
            "aws-workers:".parse::<Identity>(),
            Err(IdentityError::Principal(NameError::Empty {
                kind: "principal",
            }))
        );
    }

    #[test]
    fn serializes_as_provider_and_principal_fields() {
        let json = serde_json::to_string(&identity("aws-workers", "dev@example.com"))
            .expect("identity serializes to JSON");
        assert_eq!(
            json,
            r#"{"provider":"aws-workers","principal":"dev@example.com"}"#
        );
    }

    #[test]
    fn deserializes_from_provider_and_principal_fields() {
        let parsed: Identity =
            serde_json::from_str(r#"{"provider":"aws-workers","principal":"dev@example.com"}"#)
                .expect("well-formed identity JSON deserializes");
        assert_eq!(parsed, identity("aws-workers", "dev@example.com"));
    }

    #[test]
    fn deserialize_rejects_unknown_and_invalid_fields() {
        assert!(
            serde_json::from_str::<Identity>(
                r#"{"provider":"aws-workers","principal":"dev","extra":1}"#
            )
            .is_err()
        );
        assert!(
            serde_json::from_str::<Identity>(r#"{"provider":"AWS","principal":"dev"}"#).is_err()
        );
        assert!(serde_json::from_str::<Identity>(r#"{"provider":"aws-workers"}"#).is_err());
    }

    #[test]
    fn orders_by_provider_then_principal() {
        let early = identity("aws-workers", "zed");
        let late = identity("github-actions", "alice");
        assert!(early < late);
        assert!(identity("aws-workers", "alice") < identity("aws-workers", "bob"));
    }
}
