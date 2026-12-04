//! SPIFFE identifiers for client certificates.

use der::Decode;
use gang_types::{Ec2InstanceArn, Principal, ProviderName, TrustDomain};
use percent_encoding::{AsciiSet, NON_ALPHANUMERIC, utf8_percent_encode};
use x509_cert::Certificate;
use x509_cert::ext::pkix::SubjectAltName;
use x509_cert::ext::pkix::name::GeneralName;

/// Extracts the unique EC2 instance ARN from a verified leaf certificate's URI SANs.
/// Returns none for malformed certificates or ambiguous instance identities.
#[must_use]
pub fn ec2_instance(certificate_der: &[u8]) -> Option<Ec2InstanceArn> {
    let cert = Certificate::from_der(certificate_der).ok()?;
    let (_, san) = cert
        .tbs_certificate()
        .get_extension::<SubjectAltName>()
        .ok()??;
    let mut found = None;
    for name in san.0 {
        if let GeneralName::UniformResourceIdentifier(uri) = name {
            let text = uri.as_str();
            if text.starts_with("arn:") {
                let instance = Ec2InstanceArn::try_from(text).ok()?;
                if found.replace(instance).is_some() {
                    return None;
                }
            }
        }
    }
    found
}

/// Every byte except the RFC 3986 unreserved characters, so a principal is always one path segment.
const PRINCIPAL_SEGMENT: &AsciiSet = &NON_ALPHANUMERIC
    .remove(b'-')
    .remove(b'.')
    .remove(b'_')
    .remove(b'~');

/// Builds the SPIFFE identifier `spiffe://{trust_domain}/{provider}/{principal}`.
///
/// The principal is percent-encoded as a single path segment, so a principal containing `/`
/// or `@` cannot add path segments or change the trust domain.
#[must_use]
pub fn spiffe_id(
    trust_domain: &TrustDomain,
    provider: &ProviderName,
    principal: &Principal,
) -> String {
    format!(
        "spiffe://{trust_domain}/{provider}/{}",
        utf8_percent_encode(principal.as_str(), PRINCIPAL_SEGMENT)
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    use const_oid::AssociatedOid as _;
    use der::Encode as _;
    use der::asn1::{Ia5String, OctetString};
    use gang_spi::CertificateSignerPort as _;
    use gang_testkit::TestSigner;
    use spki::SubjectPublicKeyInfoOwned;
    use x509_cert::ext::Extension;
    use x509_cert::serial_number::SerialNumber;
    use x509_cert::time::Validity;

    use crate::{certificate, time};

    async fn certificate_with_uris(uris: &[&str]) -> Vec<u8> {
        let signer = TestSigner::authority().unwrap();
        let public_key =
            SubjectPublicKeyInfoOwned::from_der(&signer.public_key().await.unwrap()).unwrap();
        let subject = certificate::common_name("worker").unwrap();
        let names = uris
            .iter()
            .map(|uri| GeneralName::UniformResourceIdentifier(Ia5String::new(*uri).unwrap()))
            .collect();
        let san = Extension {
            extn_id: SubjectAltName::OID,
            critical: false,
            extn_value: OctetString::new(SubjectAltName(names).to_der().unwrap()).unwrap(),
        };
        let tbs = certificate::tbs_certificate(
            &SerialNumber::from(1u32),
            &subject,
            &subject,
            &Validity::new(time::epoch().unwrap(), time::never_expires().unwrap()),
            &public_key,
            &[san],
        )
        .unwrap();
        let pem = certificate::sign_certificate(&signer, &signer.verifying_key(), &tbs)
            .await
            .unwrap();
        der::pem::decode_vec(pem.as_str().as_bytes()).unwrap().1
    }

    #[tokio::test]
    async fn instance_binding_rejects_ambiguous_arns() {
        let role = "spiffe://gang.example/alpha/worker";
        let first = "arn:aws:ec2:us-east-1:123456789012:instance/i-1234abcd";
        let second = "arn:aws:ec2:us-east-1:123456789012:instance/i-8765abcd";
        assert_eq!(
            ec2_instance(&certificate_with_uris(&[role, first]).await),
            Some(Ec2InstanceArn::try_from(first).unwrap())
        );
        assert_eq!(
            ec2_instance(&certificate_with_uris(&[role, first, second]).await),
            None
        );
        assert_eq!(
            ec2_instance(&certificate_with_uris(&[role, first, first]).await),
            None
        );
    }

    fn domain() -> TrustDomain {
        TrustDomain::try_new("gang.example").expect("valid trust domain")
    }

    fn provider() -> ProviderName {
        ProviderName::try_new("alpha").expect("valid provider name")
    }

    fn id_for(principal: &str) -> String {
        let principal = Principal::try_new(principal).expect("valid principal");
        spiffe_id(&domain(), &provider(), &principal)
    }

    #[test]
    fn email_principal_encodes_at_sign() {
        assert_eq!(
            id_for("dev@example.test"),
            "spiffe://gang.example/alpha/dev%40example.test"
        );
    }

    #[test]
    fn unreserved_characters_pass_through() {
        assert_eq!(
            id_for("a-b.c_d~E9"),
            "spiffe://gang.example/alpha/a-b.c_d~E9"
        );
    }

    #[test]
    fn slash_cannot_add_a_path_segment() {
        let id = id_for("team/dev");

        assert_eq!(id, "spiffe://gang.example/alpha/team%2Fdev");
        assert_eq!(id.split('/').count(), 5);
    }

    #[test]
    fn colon_is_encoded() {
        assert_eq!(
            id_for("repo:org/name:ref:refs/heads/main"),
            "spiffe://gang.example/alpha/repo%3Aorg%2Fname%3Aref%3Arefs%2Fheads%2Fmain"
        );
    }

    #[test]
    fn unicode_is_encoded_as_utf8_bytes() {
        assert_eq!(id_for("dév"), "spiffe://gang.example/alpha/d%C3%A9v");
    }

    #[test]
    fn empty_segment_injection_stays_one_segment() {
        let id = id_for("x/../../y");

        assert_eq!(id, "spiffe://gang.example/alpha/x%2F..%2F..%2Fy");
        assert_eq!(id.split('/').count(), 5);
        assert!(!id["spiffe://".len()..].contains("//"));
    }
}
