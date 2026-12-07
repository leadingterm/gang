//! Token issuance on a controller that does not hold leadership, such as the old leader after it
//! yields or a passive one: the gate and the API serve `POST /v1/session:authenticate` there, the
//! principal registry decides revocation. The routes that stay refused are the gate's
//! (`gate_tests`).

use std::sync::Arc;

use gang_clock::Clock;
use gang_spi::{
    Admitted, ApiService, GateDecision, Peer, RequestGate, RequestScope, StateRepositoryPort,
};
use gang_tls::RevocationSet;
use gang_types::PermissionSet;
use gang_wire::routes::AUTHENTICATE_SESSION;
use gang_wire::{AuthenticateRequest, AuthenticateResponse, Credential, ErrorReason};
use http::StatusCode;
use serde_json::json;

use crate::api::{Api, ApiParts};
use crate::authorizer::Authorizer;
use crate::deployment::Stack;
use crate::gate::Caller;
use crate::health::Readiness;
use crate::rate_limit::RateLimiter;
use crate::revocation::Revocations;
use crate::test_support::{
    Harness, HarnessOptions, api_request, identity, read, role_for, tls_settings,
};
use crate::test_support_deployment::TlsDeployment;

const ALICE: &str = "alice";
const ALICE_PROOF: &str = "alice-proof";

/// A controller of the token deployment that has never held leadership: its gate and its API share
/// a readiness that is not admitting.
struct Passive {
    harness: Harness<TlsDeployment>,
    gate: crate::gate::Gate<TlsDeployment, <TlsDeployment as Stack>::Clients>,
    api: Api<TlsDeployment>,
}

impl Passive {
    fn start() -> Self {
        let harness = Harness::token(HarnessOptions::default());
        let readiness = Readiness::default();
        let core = harness.core.clone();
        let settings = tls_settings();
        let info = serde_json::from_value(json!({
            "name": "server",
            "remoteExecutor": "grpcs://gang.example.com:443",
            "remoteCache": "grpcs://gang.example.com:443",
            "defaultIsa": "x86-64",
            "authentication": {"none": {}},
        }))
        .expect("server info is valid");
        let api = Api::new(ApiParts {
            readiness: readiness.clone(),
            core: core.clone(),
            revocations: Revocations::new(
                core.clone(),
                RevocationSet::from_serials(Vec::new()),
                readiness.clone(),
            ),
            info,
            authorizer: Authorizer::new(vec![role_for(
                "administrator",
                PermissionSet::all(),
                ALICE,
            )]),
            limits: settings.limits,
            dashboard: None,
            builds: crate::builds::BuildsCell::new(&gang_config::BuildsConfig::default()),
            operations: crate::operation::empty_lookup(),
            limiter: Arc::new(RateLimiter::new(
                &settings.rate_limit,
                core.host.clock.clone(),
            )),
            login_provider: None,
            device: None,
        });
        let gate = harness.gate.clone().with_readiness(readiness);
        Self { harness, gate, api }
    }

    /// Sends `request` through the gate, then the API, as the listener does.
    async fn send(
        &self,
        request: http::Request<gang_spi::ApiRequestBody>,
    ) -> crate::test_support::ApiReply {
        let (mut parts, body) = request.into_parts();
        let decision = self
            .gate
            .admit(RequestScope::Controller, &Peer::default(), &mut parts)
            .await;
        match decision {
            Ok(GateDecision::NotLeading) => {
                panic!("the gate refused a request it should serve: {}", parts.uri)
            }
            Ok(GateDecision::Admit(Admitted::Anonymous)) | Err(_) => {}
            Ok(GateDecision::Admit(Admitted::Authenticated(authenticated))) => {
                parts
                    .extensions
                    .insert(Caller::Authenticated(authenticated));
            }
        }
        read(self.api.call(http::Request::from_parts(parts, body)).await).await
    }

    fn authenticate(proof: &str) -> http::Request<gang_spi::ApiRequestBody> {
        let body = AuthenticateRequest {
            provider: gang_types::ProviderName::try_new("example-idp").expect("provider name"),
            credential: Credential::Proof(gang_types::Proof::new(proof)),
        };
        api_request(
            "POST",
            AUTHENTICATE_SESSION.template,
            None,
            Some(serde_json::to_value(&body).expect("authenticate request serializes")),
        )
    }
}

#[tokio::test]
async fn a_controller_without_leadership_issues_a_token() {
    let passive = Passive::start();

    let reply = passive.send(Passive::authenticate(ALICE_PROOF)).await;

    assert_eq!(reply.status, StatusCode::OK, "{}", reply.text());
    assert!(!reply.leader_unavailable, "issuance is shared work");
    assert!(
        reply
            .headers
            .get(gang_types::handover::REQUEST_NOT_STARTED_HEADER)
            .is_none(),
        "a served request carries no refusal marker"
    );
    let response: AuthenticateResponse = reply.json();
    assert!(!response.token.expose().is_empty());
}

/// Revocation is read from the registry on every issuance, so a principal revoked by the leader
/// is refused here at once, though this controller's in-memory set never heard of it, and it is
/// served again the moment it is restored.
#[tokio::test]
async fn a_controller_without_leadership_refuses_a_principal_revoked_in_the_registry() {
    let passive = Passive::start();
    let repository = &passive.harness.core.host.repository;
    let alice = identity(ALICE);
    repository
        .observe_principal(&alice, passive.harness.clock.wall())
        .await
        .expect("alice is registered");
    repository
        .revoke_principal(&alice, passive.harness.clock.wall())
        .await
        .expect("the leader revokes alice");
    assert!(
        !passive
            .harness
            .core
            .host
            .revoked_principals
            .contains(&alice),
        "this controller's live set has not heard of the revocation"
    );

    let refused = passive.send(Passive::authenticate(ALICE_PROOF)).await;

    assert!(
        !refused.leader_unavailable,
        "a revocation is not a handover refusal"
    );
    assert!(
        refused
            .headers
            .get(gang_types::handover::REQUEST_NOT_STARTED_HEADER)
            .is_none()
    );
    refused.refused(ErrorReason::PrincipalRevoked);
    repository
        .restore_principal(&alice)
        .await
        .expect("the leader restores alice");

    let served = passive.send(Passive::authenticate(ALICE_PROOF)).await;

    assert_eq!(served.status, StatusCode::OK, "{}", served.text());
}
