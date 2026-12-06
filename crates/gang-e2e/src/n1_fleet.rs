//! Scripted provider for the mixed-version worker retirement qualification.

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::net::SocketAddr;
use std::os::fd::OwnedFd;
use std::sync::Arc;
use std::time::Duration;

use axum::extract::{Form, State};
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post, put};
use gang_clock::{Clock, SystemClock};
use parking_lot::Mutex;
use rustix::process::{Pid, PidfdFlags, Signal, pidfd_open, pidfd_send_signal};
use tokio::sync::Notify;

use crate::errors::{E2eError, Result};
use crate::issuer::{TestIssuer, TokenSpec};

pub(crate) const RETIRING: &str = "i-00000000000000001";
pub(crate) const KEPT: &str = "i-00000000000000002";
const ACCOUNT: &str = "000000000000";
const SECRET: &str = "qualification-instance-secret";
const CONTROLLER: &str = "i-00000000000000003";
const IMDS_TOKEN: &str = "qualification-controller-metadata";
const IMDS_TOKEN_HEADER: &str = "x-aws-ec2-metadata-token";
const IMDS_TTL_HEADER: &str = "x-aws-ec2-metadata-token-ttl-seconds";
const ASG: &str = "http://autoscaling.amazonaws.com/doc/2011-01-01/";
const EC2: &str = "http://ec2.amazonaws.com/doc/2016-11-15/";

#[derive(Clone, Copy, Debug)]
pub(crate) enum Mode {
    ScaleIn,
    Replace,
}

impl Mode {
    pub(crate) const fn minimum(self) -> u32 {
        match self {
            Self::ScaleIn => 0,
            Self::Replace => 1,
        }
    }
}

struct Member {
    token: String,
    process: Option<OwnedFd>,
    version: u8,
    membership: Membership,
    marked: bool,
    protected: bool,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Membership {
    Attached,
    Detached,
    Terminated,
}

struct Inventory {
    name: String,
    isa: String,
    launch: String,
    mode: Mode,
    desired: u32,
    maximum: u32,
    safe: bool,
    unsafe_writes: u32,
    protection_batches: Vec<Vec<String>>,
    members: BTreeMap<&'static str, Member>,
    mutations: Vec<&'static str>,
}

#[derive(Clone)]
struct Cloud {
    inventory: Arc<Mutex<Inventory>>,
    retired: Arc<Notify>,
}

pub(crate) struct Fleet {
    cloud: Cloud,
    address: SocketAddr,
    runtime: tokio::runtime::Runtime,
}

impl Fleet {
    pub(crate) fn start(
        name: String,
        isa: String,
        mode: Mode,
        issuer: &TestIssuer,
    ) -> Result<Self> {
        let mut members = BTreeMap::new();
        let version = if matches!(mode, Mode::Replace) { 1 } else { 2 };
        members.insert(RETIRING, member(issuer, RETIRING, version)?);
        if matches!(mode, Mode::Replace) {
            members.insert(KEPT, member(issuer, KEPT, 2)?);
            for member in members.values_mut() {
                member.protected = false;
            }
        }
        let cloud = Cloud {
            inventory: Arc::new(Mutex::new(Inventory {
                name,
                isa,
                launch: SystemClock::new().wall().to_rfc3339(),
                mode,
                desired: 1,
                maximum: 2,
                safe: matches!(mode, Mode::Replace),
                unsafe_writes: 0,
                protection_batches: Vec::new(),
                members,
                mutations: Vec::new(),
            })),
            retired: Arc::new(Notify::new()),
        };
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .map_err(E2eError::io("starting the retirement fixture"))?;
        let address = runtime
            .block_on(async {
                let socket = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
                let address = socket.local_addr()?;
                let router = axum::Router::new()
                    .route("/", post(query))
                    .route("/latest/api/token", put(imds_token))
                    .route("/latest/dynamic/instance-identity/document", get(identity))
                    .route("/latest/meta-data/gang/workload-token", get(token))
                    .with_state(cloud.clone());
                tokio::spawn(async move {
                    let _ = axum::serve(socket, router).await;
                });
                Ok::<_, std::io::Error>(address)
            })
            .map_err(E2eError::io("opening the retirement fixture"))?;
        Ok(Self {
            cloud,
            address,
            runtime,
        })
    }

    pub(crate) const fn address(&self) -> SocketAddr {
        self.address
    }

    pub(crate) fn worker(&self, instance: &str, pid: u32) -> Result<()> {
        let pid = i32::try_from(pid)
            .ok()
            .and_then(Pid::from_raw)
            .ok_or_else(|| E2eError::system("invalid retirement worker PID"))?;
        let process = pidfd_open(pid, PidfdFlags::empty()).map_err(E2eError::system_from(
            "opening the retirement worker handle",
        ))?;
        self.cloud
            .inventory
            .lock()
            .members
            .get_mut(instance)
            .ok_or_else(|| E2eError::system("unknown retirement fixture worker"))?
            .process = Some(process);
        Ok(())
    }

    pub(crate) fn await_retirement(&self, timeout: Duration) -> Result<()> {
        self.runtime
            .block_on(async { tokio::time::timeout(timeout, self.cloud.retired.notified()).await })
            .map_err(|_| E2eError::timeout("the provider to terminate the old worker", timeout))?;
        let inventory = self.cloud.inventory.lock();
        let expected = inventory.mode.minimum();
        if inventory.desired != expected
            || inventory.unsafe_writes != 0
            || inventory.mutations != ["mark", "detach", "mark", "terminate"]
            || inventory.members.get(KEPT).is_some_and(|member| {
                member.membership != Membership::Attached || !member.protected
            })
        {
            return Err(E2eError::system(format!(
                "retirement {:?}: expected desired {expected} and exactly one tagged detach/terminate; observed desired {} and {:?}",
                inventory.mode, inventory.desired, inventory.mutations
            )));
        }
        if matches!(inventory.mode, Mode::Replace)
            && inventory.protection_batches != [vec![RETIRING.to_owned(), KEPT.to_owned()]]
        {
            return Err(E2eError::system(format!(
                "expected one batch re-protecting both existing workers, got {:?}",
                inventory.protection_batches,
            )));
        }
        Ok(())
    }

    pub(crate) fn converge_safety(&self) -> Result<()> {
        let mut inventory = self.cloud.inventory.lock();
        if inventory.unsafe_writes != 0 || !inventory.mutations.is_empty() {
            return Err(E2eError::system(
                "fleet mutated before its safety settings converged",
            ));
        }
        inventory.safe = true;
        Ok(())
    }
}

pub(crate) const fn worker_secret() -> &'static str {
    SECRET
}

fn member(issuer: &TestIssuer, id: &str, version: u8) -> Result<Member> {
    Ok(Member {
        token: issuer.mint_instance(
            &TokenSpec::admitted(format!("arn:aws:iam::{ACCOUNT}:role/qualification-worker")),
            &format!("arn:aws:ec2:us-east-1:{ACCOUNT}:instance/{id}"),
        )?,
        process: None,
        version,
        membership: Membership::Attached,
        marked: false,
        protected: true,
    })
}

async fn identity(State(cloud): State<Cloud>, headers: HeaderMap) -> Response {
    let inventory = cloud.inventory.lock();
    if let Some(token) = headers.get(IMDS_TOKEN_HEADER) {
        if token != IMDS_TOKEN {
            return StatusCode::UNAUTHORIZED.into_response();
        }
        return axum::Json(serde_json::json!({
            "instanceId": CONTROLLER, "pendingTime": inventory.launch,
        }))
        .into_response();
    }
    let Some(id) = identified(&headers, &inventory) else {
        return StatusCode::UNAUTHORIZED.into_response();
    };
    axum::Json(serde_json::json!({
        "instanceId": id, "fleet": inventory.name, "architecture": inventory.isa,
    }))
    .into_response()
}

async fn imds_token(headers: HeaderMap) -> Response {
    let Some(ttl) = headers.get(IMDS_TTL_HEADER) else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    ([(IMDS_TTL_HEADER, ttl.clone())], IMDS_TOKEN).into_response()
}

async fn token(State(cloud): State<Cloud>, headers: HeaderMap) -> Response {
    let inventory = cloud.inventory.lock();
    identified(&headers, &inventory)
        .and_then(|id| inventory.members.get(id))
        .map_or_else(
            || StatusCode::UNAUTHORIZED.into_response(),
            |member| member.token.clone().into_response(),
        )
}

fn identified<'a>(headers: &'a HeaderMap, inventory: &Inventory) -> Option<&'a str> {
    let id = headers.get("x-gang-instance")?.to_str().ok()?;
    let supplied = headers
        .get(header::AUTHORIZATION)?
        .to_str()
        .ok()?
        .strip_prefix("Bearer ")?;
    (supplied == SECRET && inventory.members.contains_key(id)).then_some(id)
}

async fn query(
    State(cloud): State<Cloud>,
    Form(parameters): Form<BTreeMap<String, String>>,
) -> Response {
    let Some(action) = parameters.get("Action").map(String::as_str) else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    let mut inventory = cloud.inventory.lock();
    match inventory.query(action, &parameters) {
        Ok(body) => {
            if action == "TerminateInstances" {
                cloud.retired.notify_one();
            }
            ([(header::CONTENT_TYPE, "text/xml")], body).into_response()
        }
        Err(reason) => (StatusCode::BAD_REQUEST, reason).into_response(),
    }
}

impl Inventory {
    fn query(
        &mut self,
        action: &str,
        parameters: &BTreeMap<String, String>,
    ) -> Result<String, &'static str> {
        if !self.safe && !action.starts_with("Describe") {
            self.unsafe_writes += 1;
            return Err("mutation attempted before the group converged");
        }
        let group = self.name.as_str();
        let value = |key: &str| parameters.get(key).map(String::as_str);
        let asg_body = match action {
            "DescribeAutoScalingGroups" => self.groups(),
            "DescribeScalingActivities" => "<Activities/>".into(),
            "DescribeAutoScalingInstances" => self.membership(value("InstanceIds.member.1")),
            "DescribeInstances" => return Ok(self.instances(value("InstanceId.1"))),
            "SetInstanceProtection"
                if value("AutoScalingGroupName") == Some(group)
                    && value("ProtectedFromScaleIn") == Some("true") =>
            {
                self.protect(parameters)?;
                String::new()
            }
            "UpdateAutoScalingGroup" if value("AutoScalingGroupName") == Some(group) => {
                self.maximum = value("MaxSize")
                    .and_then(|size| size.parse().ok())
                    .ok_or("invalid maximum")?;
                String::new()
            }
            "SetDesiredCapacity"
                if value("AutoScalingGroupName") == Some(group)
                    && value("DesiredCapacity").and_then(|size| size.parse().ok())
                        == Some(self.desired) =>
            {
                String::new()
            }
            "CreateTags"
                if value("ResourceId.1") == Some(RETIRING)
                    && value("Tag.1.Key") == Some("gang-retirement")
                    && value("Tag.1.Value") == Some("authorized") =>
            {
                self.members
                    .get_mut(RETIRING)
                    .ok_or("unknown retiring worker")?
                    .marked = true;
                self.mutations.push("mark");
                return Ok(format!(
                    "<CreateTagsResponse xmlns=\"{EC2}\"><return>true</return></CreateTagsResponse>"
                ));
            }
            "DetachInstances"
                if value("AutoScalingGroupName") == Some(group)
                    && value("InstanceIds.member.1") == Some(RETIRING) =>
            {
                self.detach(value("ShouldDecrementDesiredCapacity"))?;
                "<Activities/>".into()
            }
            "TerminateInstances" if value("InstanceId.1") == Some(RETIRING) => {
                self.terminate()?;
                return Ok(format!(
                    "<TerminateInstancesResponse xmlns=\"{EC2}\"><instancesSet><item><instanceId>{RETIRING}</instanceId><currentState><code>48</code><name>terminated</name></currentState></item></instancesSet></TerminateInstancesResponse>"
                ));
            }
            _ => return Err("unexpected provider operation or parameters"),
        };
        Ok(format!(
            "<{action}Response xmlns=\"{ASG}\"><{action}Result>{asg_body}</{action}Result></{action}Response>"
        ))
    }

    fn protect(&mut self, parameters: &BTreeMap<String, String>) -> Result<(), &'static str> {
        let mut batch = Vec::new();
        for (key, id) in parameters {
            if key.starts_with("InstanceIds.member.") {
                self.members
                    .get_mut(id.as_str())
                    .ok_or("unknown protected worker")?
                    .protected = true;
                batch.push(id.clone());
            }
        }
        batch.sort_unstable();
        self.protection_batches.push(batch);
        Ok(())
    }

    fn detach(&mut self, decrement_parameter: Option<&str>) -> Result<(), &'static str> {
        let decrement = matches!(self.mode, Mode::ScaleIn);
        if decrement_parameter != Some(if decrement { "true" } else { "false" }) {
            return Err("wrong decrement for retirement mode");
        }
        let member = self
            .members
            .get_mut(RETIRING)
            .ok_or("unknown retiring worker")?;
        if member.membership != Membership::Attached || !member.marked || !member.protected {
            return Err("expected protected, marked, attached retiring worker");
        }
        member.membership = Membership::Detached;
        self.desired -= u32::from(decrement);
        self.mutations.push("detach");
        Ok(())
    }

    fn terminate(&mut self) -> Result<(), &'static str> {
        let member = self
            .members
            .get_mut(RETIRING)
            .ok_or("unknown retiring worker")?;
        if member.membership != Membership::Detached || !member.marked {
            return Err("retiring worker is not eligible for EC2 termination");
        }
        pidfd_send_signal(
            member
                .process
                .as_ref()
                .ok_or("retiring process not recorded")?,
            Signal::TERM,
        )
        .map_err(|_| "cannot terminate the retiring process")?;
        member.membership = Membership::Terminated;
        self.mutations.push("terminate");
        Ok(())
    }

    fn groups(&self) -> String {
        let mut members = String::new();
        for (id, member) in &self.members {
            if member.membership == Membership::Attached {
                let _ = write!(
                    members,
                    "<member><InstanceId>{id}</InstanceId><LifecycleState>InService</LifecycleState><HealthStatus>Healthy</HealthStatus><ProtectedFromScaleIn>{}</ProtectedFromScaleIn>{}</member>",
                    member.protected,
                    template(member.version)
                );
            }
        }
        let terminate = if self.safe {
            "<member><ProcessName>Terminate</ProcessName></member>"
        } else {
            ""
        };
        format!(
            "<AutoScalingGroups><member><AutoScalingGroupName>{}</AutoScalingGroupName><DesiredCapacity>{}</DesiredCapacity><MinSize>0</MinSize><MaxSize>{}</MaxSize><NewInstancesProtectedFromScaleIn>true</NewInstancesProtectedFromScaleIn><CapacityRebalance>false</CapacityRebalance><SuspendedProcesses>{terminate}<member><ProcessName>AZRebalance</ProcessName></member></SuspendedProcesses>{}<Instances>{members}</Instances></member></AutoScalingGroups>",
            self.name,
            self.desired,
            self.maximum,
            template(2)
        )
    }

    fn membership(&self, instance: Option<&str>) -> String {
        let group = &self.name;
        let mut members = String::new();
        for (&id, member) in &self.members {
            if member.membership == Membership::Attached
                && instance.is_none_or(|wanted| wanted == id)
            {
                let _ = write!(
                    members,
                    "<member><InstanceId>{id}</InstanceId><AutoScalingGroupName>{group}</AutoScalingGroupName><LifecycleState>InService</LifecycleState></member>"
                );
            }
        }
        format!("<AutoScalingInstances>{members}</AutoScalingInstances>")
    }

    fn instances(&self, instance: Option<&str>) -> String {
        let group = &self.name;
        let launch = &self.launch;
        let mut instances = String::new();
        for (&id, member) in &self.members {
            let requested = instance.map_or(member.membership == Membership::Attached, |wanted| {
                wanted == id
            });
            if member.membership != Membership::Terminated && requested {
                let _ = write!(
                    instances,
                    "<item><instanceId>{id}</instanceId><instanceState><code>16</code><name>running</name></instanceState><launchTime>{launch}</launchTime><tagSet><item><key>aws:autoscaling:groupName</key><value>{group}</value></item></tagSet></item>"
                );
            }
        }
        format!(
            "<DescribeInstancesResponse xmlns=\"{EC2}\"><reservationSet><item><reservationId>r-qualification</reservationId><ownerId>{ACCOUNT}</ownerId><instancesSet>{instances}</instancesSet></item></reservationSet></DescribeInstancesResponse>"
        )
    }
}

fn template(version: u8) -> String {
    format!(
        "<LaunchTemplate><LaunchTemplateId>lt-qualification</LaunchTemplateId><Version>{version}</Version></LaunchTemplate>"
    )
}
