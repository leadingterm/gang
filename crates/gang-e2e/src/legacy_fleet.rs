//! Scripted provider for the published-worker retirement qualification.

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::os::fd::OwnedFd;
use std::sync::Arc;
use std::time::Duration;

use axum::extract::{Form, State};
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use gang_clock::{Clock, SystemClock};
use parking_lot::Mutex;
use rustix::process::{Pid, PidfdFlags, Signal, pidfd_open, pidfd_send_signal};
use tokio::sync::Notify;

use crate::errors::{E2eError, Result};
use crate::issuer::{TestIssuer, TokenSpec};

pub(crate) const LEGACY: &str = "i-00000000000000001";
pub(crate) const CURRENT: &str = "i-00000000000000002";
const ACCOUNT: &str = "000000000000";
const SECRET: &str = "qualification-instance-secret";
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
    attached: bool,
    marked: bool,
    protected: bool,
    terminated: bool,
}

struct Inventory {
    name: String,
    isa: String,
    launch: String,
    mode: Mode,
    desired: u32,
    maximum: u32,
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
        members.insert(LEGACY, member(issuer, LEGACY, version)?);
        if matches!(mode, Mode::Replace) {
            members.insert(CURRENT, member(issuer, CURRENT, 2)?);
        }
        let cloud = Cloud {
            inventory: Arc::new(Mutex::new(Inventory {
                name,
                isa,
                launch: SystemClock::new().wall().to_rfc3339(),
                mode,
                desired: 1,
                maximum: 2,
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
            || inventory.mutations != ["mark", "detach", "mark", "terminate"]
            || inventory
                .members
                .get(CURRENT)
                .is_some_and(|member| !member.attached || !member.protected || member.terminated)
        {
            return Err(E2eError::system(format!(
                "retirement {:?}: expected desired {expected} and exactly one tagged detach/terminate; observed desired {} and {:?}",
                inventory.mode, inventory.desired, inventory.mutations
            )));
        }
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
        attached: true,
        marked: false,
        protected: true,
        terminated: false,
    })
}

async fn identity(State(cloud): State<Cloud>, headers: HeaderMap) -> Response {
    let inventory = cloud.inventory.lock();
    let Some(id) = identified(&headers, &inventory) else {
        return StatusCode::UNAUTHORIZED.into_response();
    };
    axum::Json(serde_json::json!({
        "instanceId": id, "fleet": inventory.name, "architecture": inventory.isa,
    }))
    .into_response()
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
                for (key, id) in parameters {
                    if key.starts_with("InstanceIds.member.") {
                        self.members
                            .get_mut(id.as_str())
                            .ok_or("unknown protected worker")?
                            .protected = true;
                    }
                }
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
                if value("ResourceId.1") == Some(LEGACY)
                    && value("Tag.1.Key") == Some("gang-retirement")
                    && value("Tag.1.Value") == Some("authorized") =>
            {
                self.members
                    .get_mut(LEGACY)
                    .ok_or("unknown legacy worker")?
                    .marked = true;
                self.mutations.push("mark");
                return Ok(format!(
                    "<CreateTagsResponse xmlns=\"{EC2}\"><return>true</return></CreateTagsResponse>"
                ));
            }
            "DetachInstances"
                if value("AutoScalingGroupName") == Some(group)
                    && value("InstanceIds.member.1") == Some(LEGACY) =>
            {
                let decrement = matches!(self.mode, Mode::ScaleIn);
                if value("ShouldDecrementDesiredCapacity")
                    != Some(if decrement { "true" } else { "false" })
                {
                    return Err("wrong decrement for retirement mode");
                }
                let member = self
                    .members
                    .get_mut(LEGACY)
                    .ok_or("unknown legacy worker")?;
                if !member.attached || !member.marked || !member.protected {
                    return Err("expected protected, marked, attached legacy worker");
                }
                member.attached = false;
                self.desired -= u32::from(decrement);
                self.mutations.push("detach");
                "<Activities/>".into()
            }
            "TerminateInstances" if value("InstanceId.1") == Some(LEGACY) => {
                let member = self
                    .members
                    .get_mut(LEGACY)
                    .ok_or("unknown legacy worker")?;
                if member.attached || !member.marked || member.terminated {
                    return Err("legacy worker is not eligible for EC2 termination");
                }
                pidfd_send_signal(
                    member
                        .process
                        .as_ref()
                        .ok_or("legacy process not recorded")?,
                    Signal::TERM,
                )
                .map_err(|_| "cannot terminate the legacy process")?;
                member.terminated = true;
                self.mutations.push("terminate");
                return Ok(format!(
                    "<TerminateInstancesResponse xmlns=\"{EC2}\"><instancesSet><item><instanceId>{LEGACY}</instanceId><currentState><code>48</code><name>terminated</name></currentState></item></instancesSet></TerminateInstancesResponse>"
                ));
            }
            _ => return Err("unexpected provider operation or parameters"),
        };
        Ok(format!(
            "<{action}Response xmlns=\"{ASG}\"><{action}Result>{asg_body}</{action}Result></{action}Response>"
        ))
    }

    fn groups(&self) -> String {
        let members: String = self.members.iter().filter(|(_, member)| member.attached)
            .map(|(id, member)| format!("<member><InstanceId>{id}</InstanceId><LifecycleState>InService</LifecycleState><HealthStatus>Healthy</HealthStatus><ProtectedFromScaleIn>{}</ProtectedFromScaleIn>{}</member>", member.protected, template(member.version)))
            .collect();
        format!(
            "<AutoScalingGroups><member><AutoScalingGroupName>{}</AutoScalingGroupName><DesiredCapacity>{}</DesiredCapacity><MinSize>0</MinSize><MaxSize>{}</MaxSize><NewInstancesProtectedFromScaleIn>true</NewInstancesProtectedFromScaleIn><CapacityRebalance>false</CapacityRebalance><SuspendedProcesses><member><ProcessName>Terminate</ProcessName></member><member><ProcessName>AZRebalance</ProcessName></member></SuspendedProcesses>{}<Instances>{members}</Instances></member></AutoScalingGroups>",
            self.name,
            self.desired,
            self.maximum,
            template(2)
        )
    }

    fn membership(&self, instance: Option<&str>) -> String {
        let group = &self.name;
        let members: String = self.members.iter().filter(|(id, member)| member.attached && instance.is_none_or(|wanted| wanted == **id))
            .map(|(id, _)| format!("<member><InstanceId>{id}</InstanceId><AutoScalingGroupName>{group}</AutoScalingGroupName><LifecycleState>InService</LifecycleState></member>"))
            .collect();
        format!("<AutoScalingInstances>{members}</AutoScalingInstances>")
    }

    fn instances(&self, instance: Option<&str>) -> String {
        let group = &self.name;
        let launch = &self.launch;
        let instances: String = self.members.iter().filter(|(id, member)| !member.terminated && instance.map_or(member.attached, |wanted| wanted == **id))
            .map(|(id, _)| format!("<item><instanceId>{id}</instanceId><instanceState><code>16</code><name>running</name></instanceState><launchTime>{launch}</launchTime><tagSet><item><key>aws:autoscaling:groupName</key><value>{group}</value></item></tagSet></item>"))
            .collect();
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
