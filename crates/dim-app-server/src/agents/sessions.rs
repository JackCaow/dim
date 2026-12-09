use super::{AgentHost, AgentIndex, Session};
use crate::protocol::{Empty, PROTOCOL_VERSION, SessionOrigin, session_cwd};
use dim_agent_capabilities::{
    host::ModelPortError, permission::PermissionState, provider_service::ResolveRequest,
    timeline_tree::TimelineTree,
};
use dim_agent_runtime::AgentError;
use dim_agent_types::{AgentEvent, ModelId, ModelSelection, PermissionPolicy};
use rutis::Ctx;
use rutis::host::BoxFuture;
use rutis_bridge::session::caller_row;
use serde::{Deserialize, Serialize};
use std::{
    collections::HashMap,
    future::Future,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
};

#[derive(Debug, Clone)]
struct CallerRowToken(Option<tokio_util::sync::CancellationToken>);

impl Default for CallerRowToken {
    fn default() -> Self {
        Self(caller_row().map(|caller| rutis::host::CtxHost::cancellation_token(caller.ctx())))
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct CallRequest {
    pub session_id: String,
    #[serde(default)]
    pub line_id: Option<String>,
    pub service: String,
    pub method: String,
    #[serde(default)]
    pub args: Vec<serde_json::Value>,
    #[serde(skip)]
    caller: CallerRowToken,
}

impl CallRequest {
    pub fn session(
        session_id: impl Into<String>,
        service: impl Into<String>,
        method: impl Into<String>,
        args: Vec<serde_json::Value>,
    ) -> Self {
        Self {
            session_id: session_id.into(),
            line_id: None,
            service: service.into(),
            method: method.into(),
            args,
            caller: CallerRowToken(None),
        }
    }

    pub fn line(
        session_id: impl Into<String>,
        line_id: impl Into<String>,
        service: impl Into<String>,
        method: impl Into<String>,
        args: Vec<serde_json::Value>,
    ) -> Self {
        Self {
            session_id: session_id.into(),
            line_id: Some(line_id.into()),
            service: service.into(),
            method: method.into(),
            args,
            caller: CallerRowToken(None),
        }
    }

    pub fn with_caller(mut self, token: tokio_util::sync::CancellationToken) -> Self {
        self.caller = CallerRowToken(Some(token));
        self
    }
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SessionRef {
    pub session_id: String,
    pub branch_id: String,
}

pub struct SessionPermissions(Ctx);
impl SessionPermissions {
    pub(crate) fn new(ctx: Ctx) -> Self {
        Self(ctx)
    }
}
#[rutis::service]
impl SessionPermissions {
    pub async fn permission(
        &self,
        request: SessionRef,
    ) -> std::result::Result<PermissionState, SessionsError> {
        let index = self
            .0
            .get::<AgentIndex>()
            .ok_or_else(|| SessionsError::reloading("the Agents index"))?;
        index
            .until_unloaded(async {
                let lease = index.acquire(&request.session_id).await?;
                lease
                    .session
                    .line(&request.branch_id)
                    .map(|owner| owner.get::<PermissionState>())?
                    .ok_or_else(|| SessionsError::reloading("Permission"))
            })
            .await
    }
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct LaunchRequest {
    #[serde(default)]
    pub launch_id: Option<String>,
    #[serde(default)]
    pub agent: Option<String>,
    pub cwd: String,
    #[serde(default)]
    pub model: Option<ModelId>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "dim_agent_types::optional_non_null"
    )]
    pub reasoning_effort: Option<String>,
    #[serde(default)]
    pub policy: Option<PermissionPolicy>,
    #[serde(default)]
    pub starter: Option<SessionRef>,
    #[serde(default)]
    pub origin: Option<LaunchOrigin>,
    #[serde(default)]
    pub title: Option<String>,
    #[serde(default)]
    pub tools: Option<Vec<String>>,
    #[serde(default)]
    pub skills: Option<Vec<String>>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "crate::protocol::optional_worktree"
    )]
    pub worktree: Option<crate::protocol::CreateWorktree>,
}
#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct LaunchModelRequest {
    pub cwd: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<ModelId>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "dim_agent_types::optional_non_null"
    )]
    pub reasoning_effort: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum LaunchOrigin {
    Automation,
}
impl LaunchOrigin {
    pub const fn session_origin(self) -> SessionOrigin {
        match self {
            Self::Automation => SessionOrigin::Automation,
        }
    }
}
#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct LaunchReply {
    pub session_id: String,
    pub policy: PermissionPolicy,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub worktree: Option<crate::worktrees::CreatedWorktreeReply>,
}

fn launch_error(error: super::CreateSessionError) -> SessionsError {
    match error {
        super::CreateSessionError::Agent(error @ AgentError::Reloading(_)) => error.into(),
        super::CreateSessionError::Agent(error) => SessionsError::Failed {
            message: error.to_string(),
        },
        super::CreateSessionError::Worktree(error) => SessionsError::Failed {
            message: format!("{}: {}", error.code(), error.message()),
        },
        super::CreateSessionError::Rpc(error) => SessionsError::Failed {
            message: error.message,
        },
    }
}

static NEXT_FLIGHT: AtomicU64 = AtomicU64::new(1);

struct LaunchFlight {
    launch_id: Option<String>,
    token: u64,
    flights: Arc<Mutex<HashMap<String, u64>>>,
}

impl LaunchFlight {
    fn try_new(
        flights: Arc<Mutex<HashMap<String, u64>>>,
        launch_id: Option<String>,
    ) -> Option<Self> {
        let token = NEXT_FLIGHT.fetch_add(1, Ordering::AcqRel);
        if let Some(launch_id) = &launch_id {
            let mut flights = flights.lock().expect("launch flights");
            if flights.contains_key(launch_id) {
                return None;
            }
            flights.insert(launch_id.clone(), token);
        }
        Some(Self {
            launch_id,
            token,
            flights,
        })
    }

    fn token(&self) -> Option<u64> {
        self.launch_id.as_ref().map(|_| self.token)
    }

    fn is_other(&self, launch_id: &str, own: Option<u64>) -> bool {
        self.flights
            .lock()
            .expect("launch flights")
            .get(launch_id)
            .is_some_and(|token| Some(*token) != own)
    }
}

impl Drop for LaunchFlight {
    fn drop(&mut self) {
        if let Some(launch_id) = &self.launch_id {
            let mut flights = self.flights.lock().expect("launch flights");
            if flights.get(launch_id) == Some(&self.token) {
                flights.remove(launch_id);
            }
        }
    }
}

#[derive(Serialize)]
struct LaunchFingerprint<'a> {
    agent: &'a Option<String>,
    cwd: &'a str,
    model: &'a Option<ModelId>,
    #[serde(skip_serializing_if = "Option::is_none")]
    reasoning_effort: &'a Option<String>,
    policy: &'a Option<PermissionPolicy>,
    starter: &'a Option<SessionRef>,
    origin: &'a Option<LaunchOrigin>,
    title: &'a Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    tools: &'a Option<Vec<String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    skills: &'a Option<Vec<String>>,
    worktree: &'a Option<crate::protocol::CreateWorktree>,
}

fn launch_fingerprint(request: &LaunchRequest) -> Result<String, SessionsError> {
    let fingerprint = LaunchFingerprint {
        agent: &request.agent,
        cwd: &request.cwd,
        model: &request.model,
        reasoning_effort: &request.reasoning_effort,
        policy: &request.policy,
        starter: &request.starter,
        origin: &request.origin,
        title: &request.title,
        tools: &request.tools,
        skills: &request.skills,
        worktree: &request.worktree,
    };
    serde_json::to_string(&fingerprint)
        .map_err(|error| SessionsError::rejected(format!("launchId fingerprint: {error}")))
}

fn distinct_names(names: &Option<Vec<String>>, field: &str) -> Result<(), SessionsError> {
    let Some(names) = names else {
        return Ok(());
    };
    let mut seen = std::collections::BTreeSet::new();
    for name in names {
        if name.trim().is_empty() {
            return Err(SessionsError::rejected(format!(
                "{field} names must not be empty"
            )));
        }
        if !seen.insert(name) {
            return Err(SessionsError::rejected(format!(
                "{field} {name} is listed twice"
            )));
        }
    }
    Ok(())
}

fn unknown_tools(
    session: &crate::agents::Session,
    tools: Option<&[String]>,
) -> Option<Vec<String>> {
    let tools = tools?;
    let registry = session
        .session_service::<dim_agent_capabilities::tool_registry::ToolRegistry>()
        .ok()?;
    let declared: std::collections::BTreeSet<String> = registry
        .declarations()
        .tools
        .into_iter()
        .map(|definition| definition.name)
        .collect();
    Some(
        tools
            .iter()
            .filter(|name| !declared.contains(*name))
            .cloned()
            .collect(),
    )
}

fn unix_millis() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|elapsed| elapsed.as_millis().min(i64::MAX as u128) as i64)
        .unwrap_or(0)
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SessionRequest {
    pub session_id: String,
}
#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ExistsReply {
    pub exists: bool,
}
#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct DefaultBranchReply {
    pub default_branch_id: String,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct HistoryRequest {
    pub session_id: String,
    pub branch_id: String,
    #[serde(default)]
    pub after: Option<u64>,
    #[serde(default)]
    pub through: Option<u64>,
    #[serde(default)]
    pub at_least: Option<u64>,
    #[serde(default)]
    pub limit: Option<usize>,
}
const HISTORY_PAGE_LIMIT: usize = 256;
#[derive(Debug, Serialize)]
pub struct HistoryPage {
    pub through: u64,
    pub events: Vec<Arc<AgentEvent>>,
}

#[derive(Debug, Clone, Serialize, thiserror::Error)]
#[serde(tag = "code", rename_all = "snake_case")]
pub enum SessionsError {
    #[error("{message}")]
    Rejected { message: String },
    #[error("{message}")]
    NoSession { message: String },
    #[error("{message}")]
    SessionClosing { message: String },
    #[error("{message}")]
    SessionReloading { message: String },
    #[error("{message}")]
    SessionUnavailable { message: String, reason: String },
    #[error("{message}")]
    NoLine { message: String, line: String },
    #[error("{message}")]
    NoService { message: String, service: String },
    #[error("{message}")]
    NotDataFace { message: String, service: String },
    #[error("{message}")]
    MethodNotRoutable {
        message: String,
        service: String,
        method: String,
    },
    #[error("{message}")]
    WrongScope {
        message: String,
        service: String,
        group: String,
    },
    #[error("{message}")]
    Routed {
        name: String,
        owner_code: Option<String>,
        message: String,
        data: Option<Box<serde_json::Value>>,
        retryable: bool,
    },
    #[error("{message}")]
    AgentUnknown { message: String },
    #[error("{message}")]
    SessionClosed { message: String },
    #[error("{message}")]
    BranchMissing { message: String },
    #[error("{message}")]
    BranchEnded { message: String },
    #[error("{message}")]
    Reloading { message: String },
    #[error("{message}")]
    FutureSequence { message: String },
    #[error("{message}")]
    Ambiguous { message: String },
    #[error("{message}")]
    PublicationUnknown { message: String },
    #[error("{message}")]
    Failed { message: String },
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SessionsErrorKind {
    SessionClosed,
    BranchMissing,
    BranchEnded,
    Reloading,
    Rejected,
    AgentUnknown,
    Ambiguous,
    PublicationUnknown,
    SessionUnavailable,
    Transport,
    Failed,
}

impl SessionsErrorKind {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::SessionClosed => "session_closed",
            Self::BranchMissing => "branch_missing",
            Self::BranchEnded => "branch_ended",
            Self::Reloading => "reloading",
            Self::Rejected => "rejected",
            Self::AgentUnknown => "agent_unknown",
            Self::Ambiguous => "ambiguous",
            Self::PublicationUnknown => "publication_unknown",
            Self::SessionUnavailable => "session_unavailable",
            Self::Transport => "transport",
            Self::Failed => "failed",
        }
    }

    pub const fn target_gone(self) -> bool {
        matches!(
            self,
            Self::SessionClosed | Self::BranchMissing | Self::BranchEnded
        )
    }
}

impl SessionsError {
    fn rejected(message: impl Into<String>) -> Self {
        Self::Rejected {
            message: message.into(),
        }
    }
    fn reloading(what: &str) -> Self {
        Self::Reloading {
            message: format!("{what} is reloading"),
        }
    }
    pub fn retryable(&self) -> bool {
        matches!(
            self,
            Self::Reloading { .. }
                | Self::PublicationUnknown { .. }
                | Self::SessionReloading { .. }
                | Self::Routed {
                    retryable: true,
                    ..
                }
        )
    }

    pub fn kind(&self) -> SessionsErrorKind {
        match self {
            Self::NoSession { .. } | Self::SessionClosed { .. } => SessionsErrorKind::SessionClosed,
            Self::NoLine { .. } | Self::BranchMissing { .. } => SessionsErrorKind::BranchMissing,
            Self::BranchEnded { .. } => SessionsErrorKind::BranchEnded,
            Self::SessionReloading { .. }
            | Self::SessionClosing { .. }
            | Self::Reloading { .. } => SessionsErrorKind::Reloading,
            Self::Rejected { .. } => SessionsErrorKind::Rejected,
            Self::AgentUnknown { .. } => SessionsErrorKind::AgentUnknown,
            Self::Ambiguous { .. } => SessionsErrorKind::Ambiguous,
            Self::PublicationUnknown { .. } => SessionsErrorKind::PublicationUnknown,
            Self::SessionUnavailable { .. } => SessionsErrorKind::SessionUnavailable,
            Self::Routed {
                name,
                owner_code,
                retryable,
                ..
            } => match owner_code.as_deref() {
                Some("session_closed" | "no_session" | "Closed" | "closed") => {
                    SessionsErrorKind::SessionClosed
                }
                Some("branch_missing" | "no_line" | "UnknownBranch") => {
                    SessionsErrorKind::BranchMissing
                }
                Some("branch_ended" | "BranchEnded") => SessionsErrorKind::BranchEnded,
                Some("reloading" | "session_reloading" | "session_closing" | "Reloading") => {
                    SessionsErrorKind::Reloading
                }
                Some("rejected" | "InvalidInput") => SessionsErrorKind::Rejected,
                Some("ambiguous" | "AmbiguousSubmission") => SessionsErrorKind::Ambiguous,
                Some("publication_unknown" | "PublicationUnknown") => {
                    SessionsErrorKind::PublicationUnknown
                }
                Some("transport") => SessionsErrorKind::Transport,
                None if name == "BridgeError" => SessionsErrorKind::Transport,
                _ if *retryable => SessionsErrorKind::Reloading,
                _ => SessionsErrorKind::Failed,
            },
            Self::NoService { .. }
            | Self::NotDataFace { .. }
            | Self::MethodNotRoutable { .. }
            | Self::WrongScope { .. }
            | Self::FutureSequence { .. }
            | Self::Failed { .. } => SessionsErrorKind::Failed,
        }
    }

    pub fn target_gone(&self) -> bool {
        self.kind().target_gone()
    }

    pub fn uncertain(&self) -> bool {
        self.retryable()
            || matches!(
                self.kind(),
                SessionsErrorKind::SessionUnavailable
                    | SessionsErrorKind::PublicationUnknown
                    | SessionsErrorKind::Ambiguous
                    | SessionsErrorKind::Transport
            )
    }
}
impl From<AgentError> for SessionsError {
    fn from(error: AgentError) -> Self {
        let message = error.to_string();
        match error {
            AgentError::Closed(_) => Self::SessionClosed { message },
            AgentError::UnknownBranch(_) => Self::BranchMissing { message },
            AgentError::BranchEnded(_) => Self::BranchEnded { message },
            AgentError::Reloading(_) => Self::Reloading { message },
            AgentError::PublicationUnknown(_) => Self::PublicationUnknown { message },
            AgentError::InvalidInput(_) => Self::Rejected { message },
            AgentError::AmbiguousSubmission(_) => Self::Ambiguous { message },
            _ => Self::Failed { message },
        }
    }
}

impl AgentIndex {
    async fn until_unloaded<T>(
        &self,
        call: impl Future<Output = Result<T, SessionsError>>,
    ) -> Result<T, SessionsError> {
        tokio::select! {
            biased;
            _ = self.stopping.cancelled() => Err(SessionsError::reloading("the Agents index")),
            result = call => result,
        }
    }

    async fn launch_location(
        &self,
        agent: Option<&str>,
        cwd: &str,
    ) -> Result<(Arc<AgentHost>, String), SessionsError> {
        let host = self.host(agent).ok_or_else(|| {
            let id = agent.unwrap_or(self.default_agent_id());
            match self.unavailable_agent(id) {
                Some(reason) => SessionsError::Failed { message: reason },
                None => SessionsError::AgentUnknown {
                    message: format!("unknown agent: {id}"),
                },
            }
        })?;
        let cwd = session_cwd(cwd)
            .await
            .map_err(|error| SessionsError::rejected(error.message))?;
        Ok((host, cwd))
    }

    async fn resolve_launch_model(
        &self,
        host: &AgentHost,
        request: ResolveRequest,
        validating: bool,
    ) -> Result<ModelSelection, SessionsError> {
        let selection = self
            .provider_service()
            .ok_or_else(|| SessionsError::reloading("model selection"))?;
        let typed_errors = validating || request.reasoning_effort.is_some();
        let request = ResolveRequest {
            explicit: request.explicit.or_else(|| host.profile.model.clone()),
            ..request
        };
        selection
            .resolve(request)
            .await
            .map_err(|error| match error {
                ModelPortError::InvalidRequest { message }
                | ModelPortError::ModelUnavailable { message }
                    if typed_errors =>
                {
                    SessionsError::rejected(message)
                }
                ModelPortError::Cancelled { .. } | ModelPortError::OwnerClosed { .. }
                    if typed_errors =>
                {
                    SessionsError::reloading("model selection")
                }
                error => SessionsError::Failed {
                    message: format!("model resolution: {error}"),
                },
            })
    }

    async fn validate_launch_model(
        &self,
        request: LaunchModelRequest,
    ) -> Result<(), SessionsError> {
        self.until_unloaded(async {
            if !self.selects_models {
                return Err(SessionsError::rejected(
                    "Launch model overrides require a model catalog",
                ));
            }
            let (host, cwd) = self
                .launch_location(request.agent.as_deref(), &request.cwd)
                .await?;
            self.resolve_launch_model(
                &host,
                ResolveRequest {
                    explicit: request.model,
                    cwd: Some(cwd),
                    reasoning_effort: request.reasoning_effort,
                },
                true,
            )
            .await?;
            Ok(())
        })
        .await
    }

    pub async fn launch(
        self: &Arc<Self>,
        request: LaunchRequest,
    ) -> Result<LaunchReply, SessionsError> {
        let mut reserved = false;
        let mut reserved_at = None;
        let mut flight = None;
        let launch = match &request.launch_id {
            Some(launch_id) => {
                if launch_id.is_empty() || launch_id.len() > 256 {
                    return Err(SessionsError::rejected(
                        "launchId must be 1 to 256 UTF-8 bytes",
                    ));
                }
                let fingerprint = launch_fingerprint(&request)?;
                let Some(flights) = self.launch_flights() else {
                    return Err(SessionsError::rejected(
                        "launchId requires the native store",
                    ));
                };
                let Some(claimed) = LaunchFlight::try_new(flights, Some(launch_id.clone())) else {
                    return Err(SessionsError::reloading("launch reservation"));
                };
                flight = Some(claimed);
                if let Some(record) = self.launch_key(launch_id.clone()).await? {
                    if record.fingerprint != fingerprint {
                        return Err(SessionsError::rejected(
                            "launchId was already used with a different request",
                        ));
                    }
                    if record.session_id.is_some() {
                        return self
                            .launch_from_key(
                                record,
                                &fingerprint,
                                flight.as_ref().and_then(LaunchFlight::token),
                            )
                            .await;
                    }
                    if flight
                        .as_ref()
                        .is_some_and(|flight| flight.is_other(launch_id, flight.token()))
                    {
                        return Err(SessionsError::reloading("launch reservation"));
                    }
                    let now = unix_millis();
                    if let Some(record) = self
                        .reclaim_launch_key(
                            launch_id.clone(),
                            fingerprint.clone(),
                            record.created_at_ms,
                            now,
                            0,
                        )
                        .await?
                    {
                        return self
                            .launch_from_key(
                                record,
                                &fingerprint,
                                flight.as_ref().and_then(LaunchFlight::token),
                            )
                            .await;
                    }
                    reserved = true;
                    reserved_at = Some(now);
                }
                Some((launch_id.clone(), fingerprint))
            }
            None => None,
        };
        crate::ProcessActivity::keep_typed(&self.activity, self.admission_ctx(), || async {
            let (host, config, policy) = self
                .until_unloaded(async {
                    if request.policy.as_ref().is_some_and(|policy| {
                        policy
                            .allowed_tools
                            .iter()
                            .chain(&policy.disallowed_tools)
                            .any(|name| name.trim().is_empty())
                    }) {
                        return Err(SessionsError::rejected("Tool names must not be empty"));
                    }
                    distinct_names(&request.tools, "tool")?;
                    distinct_names(&request.skills, "Skill")?;
                    let (host, cwd) = self
                        .launch_location(request.agent.as_deref(), &request.cwd)
                        .await?;
                    let bound = match &request.starter {
                        Some(starter) => {
                            let lease = self.acquire(&starter.session_id).await?;
                            lease
                                .session
                                .line(&starter.branch_id)
                                .map(|owner| owner.get::<PermissionState>())?
                                .ok_or_else(|| {
                                    SessionsError::reloading("the starter's Permission")
                                })?
                                .policy
                        }
                        None => self.session_defaults.permission_policy.clone(),
                    };
                    let requested = match request.policy {
                        Some(policy) => policy,
                        None if request.starter.is_some() => bound.clone(),
                        None => PermissionPolicy::default(),
                    };
                    let policy = requested.cap(&bound);
                    if let Some(name) = request
                        .tools
                        .iter()
                        .flatten()
                        .find(|name| policy.disallowed_tools.contains(name))
                    {
                        return Err(SessionsError::rejected(format!(
                            "tool {name} is disallowed by the Session's policy"
                        )));
                    }
                    let mut config = super::session_config(&host.profile, &self.session_defaults);
                    config.cwd = cwd;
                    config.permission_policy = policy.clone();
                    config.interactive = false;
                    config.initial_title = request.title.clone();
                    if let Some(tools) = request.tools.clone() {
                        config.tools = Some(tools);
                    }
                    config.skills = request.skills.clone();
                    if self.selects_models {
                        config.model = self
                            .resolve_launch_model(
                                &host,
                                ResolveRequest {
                                    explicit: request.model,
                                    cwd: Some(config.cwd.clone()),
                                    reasoning_effort: request.reasoning_effort,
                                },
                                false,
                            )
                            .await?;
                    } else if request.reasoning_effort.is_some() {
                        return Err(SessionsError::rejected(
                            "Reasoning effort requires a model catalog",
                        ));
                    } else if let Some(model) = request.model {
                        config.model = ModelSelection {
                            provider_id: model.provider_id,
                            model_id: model.model_id,
                            capability_snapshot: None,
                            config: None,
                            metadata: None,
                        };
                    }
                    Ok((host, config, policy))
                })
                .await?;
            if !reserved && let Some((launch_id, fingerprint)) = &launch {
                let now = unix_millis();
                match self
                    .reserve_launch_key(launch_id.clone(), fingerprint.clone(), now)
                    .await
                {
                    Ok(Some(record)) => {
                        return self
                            .launch_from_key(
                                record,
                                fingerprint,
                                flight.as_ref().and_then(LaunchFlight::token),
                            )
                            .await;
                    }
                    Ok(None) => {
                        reserved_at = Some(now);
                    }
                    Err(error) => {
                        return Err(error.into());
                    }
                }
            }
            let origin = request.origin.map(LaunchOrigin::session_origin);
            let policy_text =
                serde_json::to_string(&policy).map_err(|error| SessionsError::Failed {
                    message: format!("the effective launch policy: {error}"),
                })?;
            let launch_key =
                launch
                    .as_ref()
                    .map(|(launch_id, fingerprint)| crate::storage::LaunchKeyInput {
                        launch_id: launch_id.clone(),
                        fingerprint: fingerprint.clone(),
                        policy: policy_text.clone(),
                        worktree: None,
                        reserved_at_ms: reserved_at.unwrap_or_default(),
                    });
            let index = self.clone();
            let requested = request.tools.clone();
            let created = tokio::spawn(async move {
                let _flight = flight;
                let finish_index = index.clone();
                let finish = move |session: Session| -> BoxFuture<
                'static,
                Result<(), super::CreateSessionError>,
            > {
                let index = finish_index.clone();
                Box::pin(async move {
                    index.admit_tools(&session, requested.as_deref()).await
                })
            };
                crate::ProcessActivity::keep_typed(
                    &index.activity,
                    index.admission_ctx(),
                    || async {
                        let created = index
                            .create_with_worktree(
                                &host,
                                config,
                                PROTOCOL_VERSION,
                                origin.unwrap_or(SessionOrigin::Internal),
                                request.worktree,
                                launch_key.clone(),
                                finish,
                            )
                            .await;
                        let created = match created {
                            Ok(created) => created,
                            Err(error) => {
                                if let Some(launch_key) = &launch_key
                                    && !matches!(
                                        error,
                                        super::CreateSessionError::Agent(AgentError::Reloading(_))
                                    )
                                {
                                    let _ = index
                                        .release_launch_key(
                                            launch_key.launch_id.clone(),
                                            launch_key.reserved_at_ms,
                                        )
                                        .await;
                                }
                                return Err(error);
                            }
                        };
                        index.retain_versions();
                        if let Some(launch_key) = &launch_key {
                            index
                                .set_launch_published(
                                    launch_key.launch_id.clone(),
                                    created.0.id().to_owned(),
                                )
                                .await
                                .map_err(super::CreateSessionError::Agent)?;
                        }
                        Ok::<_, super::CreateSessionError>(created)
                    },
                )
                .await
                .map_err(|_| {
                    super::CreateSessionError::Agent(AgentError::Reloading(
                        "process admission".into(),
                    ))
                })?
            })
            .await;
            let created = match created {
                Ok(created) => created,
                Err(error) => {
                    return Err(SessionsError::Failed {
                        message: error.to_string(),
                    });
                }
            };
            let (session, worktree) = match created {
                Ok(created) => created,
                Err(error) => return Err(launch_error(error)),
            };
            Ok(LaunchReply {
                session_id: session.id().to_owned(),
                policy,
                worktree,
            })
        })
        .await
        .map_err(|_| SessionsError::reloading("process admission"))?
    }

    async fn admit_tools(
        &self,
        session: &Session,
        requested: Option<&[String]>,
    ) -> Result<(), super::CreateSessionError> {
        let missing = unknown_tools(session, requested).unwrap_or_default();
        if missing.is_empty() {
            return Ok(());
        }
        Err(super::CreateSessionError::Agent(AgentError::InvalidInput(
            format!("unknown tool: {}", missing.join(", ")),
        )))
    }

    async fn launch_from_key(
        self: &Arc<Self>,
        record: crate::storage::LaunchKeyRecord,
        fingerprint: &str,
        own_token: Option<u64>,
    ) -> Result<LaunchReply, SessionsError> {
        if record.fingerprint != fingerprint {
            return Err(SessionsError::rejected(
                "launchId was already used with a different request",
            ));
        }
        let Some(session_id) = record.session_id else {
            return Err(SessionsError::reloading("launch reservation"));
        };
        let exists = self
            .exists(SessionRequest {
                session_id: session_id.clone(),
            })
            .await?
            .exists;
        if !record.published {
            if self.launch_flights().is_some_and(|flights| {
                flights
                    .lock()
                    .expect("launch flights")
                    .get(&record.launch_id)
                    .is_some_and(|token| Some(*token) != own_token)
            }) {
                return Err(SessionsError::reloading("launch creation"));
            }
            if !exists {
                self.delete_launch_key(
                    record.launch_id.clone(),
                    session_id.clone(),
                    record.created_at_ms,
                )
                .await?;
                return Err(SessionsError::reloading("launch creation"));
            }
            self.set_launch_published(record.launch_id.clone(), session_id.clone())
                .await?;
        } else if !exists {
            return Err(SessionsError::SessionClosed {
                message: format!("Session {session_id} is closed"),
            });
        }
        let policy = record
            .policy
            .as_deref()
            .ok_or_else(|| SessionsError::Failed {
                message: "the stored launch policy is missing".into(),
            })
            .and_then(|text| {
                serde_json::from_str(text).map_err(|error| SessionsError::Failed {
                    message: format!("the stored launch policy is invalid: {error}"),
                })
            })?;
        let worktree = record
            .worktree
            .as_deref()
            .map(serde_json::from_str)
            .transpose()
            .map_err(|error| SessionsError::Failed {
                message: format!("the stored launch worktree is invalid: {error}"),
            })?;
        Ok(LaunchReply {
            session_id,
            policy,
            worktree,
        })
    }

    pub async fn exists(&self, request: SessionRequest) -> Result<ExistsReply, SessionsError> {
        self.until_unloaded(async {
            let id = &request.session_id;
            let (deleted, owned) = {
                let inner = self.directory.inner.lock().expect("agent index");
                (
                    inner
                        .sessions
                        .get(id)
                        .is_some_and(|slot| slot.deleted.load(Ordering::Acquire)),
                    inner.owner(id).is_some(),
                )
            };
            if deleted {
                return Ok(ExistsReply { exists: false });
            }
            if owned {
                return Ok(ExistsReply { exists: true });
            }
            let exists = match &self.session_store {
                Some(store) => store.has_records(id).await?,
                None => false,
            };
            Ok(ExistsReply { exists })
        })
        .await
    }

    pub async fn default_branch_id(
        &self,
        request: SessionRequest,
    ) -> Result<DefaultBranchReply, SessionsError> {
        self.until_unloaded(async {
            let lease = self.acquire(&request.session_id).await?;
            let tree = lease.session.session_service::<TimelineTree>()?;
            Ok(DefaultBranchReply {
                default_branch_id: tree.directory().default,
            })
        })
        .await
    }

    pub async fn history(&self, request: HistoryRequest) -> Result<HistoryPage, SessionsError> {
        self.until_unloaded(async {
            let limit = request.limit.unwrap_or(HISTORY_PAGE_LIMIT);
            if !(1..=HISTORY_PAGE_LIMIT).contains(&limit) {
                return Err(SessionsError::rejected(format!(
                    "limit must be between 1 and {HISTORY_PAGE_LIMIT}; read more pages by passing the last sequence as after"
                )));
            }
            if request.at_least.is_some() && request.through.is_some() {
                return Err(SessionsError::rejected(
                    "atLeast and through are mutually exclusive",
                ));
            }
            self.acquire(&request.session_id).await?;
            let head = match self.line(&request.session_id, &request.branch_id) {
                Ok(line) => line.sequence(),
                Err(error) => {
                    let (_, session) = self
                        .session(&request.session_id)
                        .ok_or_else(|| SessionsError::from(error.clone()))?;
                    session
                        .session_service::<TimelineTree>()
                        .ok()
                        .and_then(|tree| tree.line(request.branch_id.clone()).ok())
                        .map(|entry| entry.head)
                        .ok_or_else(|| SessionsError::from(error))?
                }
            };
            let through = match (request.at_least, request.through) {
                (Some(bound), _) | (_, Some(bound)) if bound > head => {
                    return Err(SessionsError::FutureSequence {
                        message: format!("sequence {bound} is beyond the published head {head}"),
                    });
                }
                (None, Some(through)) => through,
                _ => head,
            };
            let after = request.after.unwrap_or(0);
            if after > through {
                return Err(SessionsError::rejected("after exceeds through"));
            }
            let events = self
                .history_page(
                    &request.session_id,
                    &request.branch_id,
                    after,
                    limit,
                    through,
                )
                .await?;
            Ok(HistoryPage { through, events })
        })
        .await
    }
}

#[cfg(feature = "testing")]
pub trait SessionsTestBackend: Send + Sync {
    fn exists(&self, request: SessionRequest) -> BoxFuture<'_, SessionsReply<ExistsReply>>;
    fn default_branch_id(
        &self,
        request: SessionRequest,
    ) -> BoxFuture<'_, SessionsReply<DefaultBranchReply>>;
    fn call(&self, request: CallRequest) -> BoxFuture<'_, SessionsReply<serde_json::Value>>;
}

enum SessionsBackend {
    Live(Ctx),
    #[cfg(feature = "testing")]
    Mock(Arc<dyn SessionsTestBackend>),
}

pub struct Sessions {
    backend: SessionsBackend,
}
impl Sessions {
    pub(crate) fn new(ctx: Ctx) -> Self {
        Self {
            backend: SessionsBackend::Live(ctx),
        }
    }

    #[cfg(feature = "testing")]
    pub fn from_test_backend(backend: Arc<dyn SessionsTestBackend>) -> Self {
        Self {
            backend: SessionsBackend::Mock(backend),
        }
    }

    fn live_ctx(&self) -> Result<&Ctx, SessionsError> {
        match &self.backend {
            SessionsBackend::Live(ctx) => Ok(ctx),
            #[cfg(feature = "testing")]
            SessionsBackend::Mock(_) => Err(SessionsError::Failed {
                message: "sessions test backend does not implement this operation".into(),
            }),
        }
    }

    fn index(&self) -> Result<Arc<AgentIndex>, SessionsError> {
        self.live_ctx()?
            .get::<AgentIndex>()
            .ok_or_else(|| SessionsError::reloading("the Agents index"))
    }
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionsReply<T> {
    ok: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    value: Option<T>,
    #[serde(skip_serializing_if = "Option::is_none")]
    error: Option<SessionsFailure>,
}
impl<T> SessionsReply<T> {
    pub fn value(value: T) -> Self {
        Self {
            ok: true,
            value: Some(value),
            error: None,
        }
    }
    pub fn done() -> Self {
        Self {
            ok: true,
            value: None,
            error: None,
        }
    }
    pub fn err(error: SessionsError) -> Self {
        Self {
            ok: false,
            value: None,
            error: Some(SessionsFailure::new(error)),
        }
    }
    pub fn result(result: Result<T, SessionsError>) -> Self {
        match result {
            Ok(value) => Self::value(value),
            Err(error) => Self::err(error),
        }
    }

    pub fn into_option(self) -> Result<Option<T>, SessionsError> {
        match (self.ok, self.value, self.error) {
            (true, value, _) => Ok(value),
            (false, _, Some(failure)) => Err(failure.error),
            (false, _, None) => Err(SessionsError::Failed {
                message: "sessions call failed without an error payload".into(),
            }),
        }
    }

    pub fn into_result(self) -> Result<T, SessionsError> {
        self.into_option()?.ok_or_else(|| SessionsError::Failed {
            message: "sessions call succeeded without a reply value".into(),
        })
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct SessionsFailure {
    pub retryable: bool,
    #[serde(flatten)]
    pub error: SessionsError,
}
impl SessionsFailure {
    fn new(error: SessionsError) -> Self {
        Self {
            retryable: error.retryable(),
            error,
        }
    }
}

#[rutis::service(name = "sessions")]
impl Sessions {
    pub async fn launch(&self, request: LaunchRequest) -> SessionsReply<LaunchReply> {
        SessionsReply::result(match self.index() {
            Ok(index) => index.launch(request).await,
            Err(error) => Err(error),
        })
    }

    pub async fn validate_launch_model(&self, request: LaunchModelRequest) -> SessionsReply<()> {
        SessionsReply::result(match self.index() {
            Ok(index) => index.validate_launch_model(request).await,
            Err(error) => Err(error),
        })
    }

    pub async fn exists(&self, request: SessionRequest) -> SessionsReply<ExistsReply> {
        #[cfg(feature = "testing")]
        if let SessionsBackend::Mock(backend) = &self.backend {
            return backend.exists(request).await;
        }
        SessionsReply::result(match self.index() {
            Ok(index) => index.exists(request).await,
            Err(error) => Err(error),
        })
    }

    pub async fn delete(&self, request: SessionRequest) -> SessionsReply<Empty> {
        SessionsReply::result(match self.index() {
            Ok(index) => index
                .delete(&request.session_id)
                .await
                .map(|_| Empty {})
                .map_err(SessionsError::from),
            Err(error) => Err(error),
        })
    }

    pub async fn permission_defaults(&self, _request: Empty) -> SessionsReply<PermissionPolicy> {
        SessionsReply::result(match self.index() {
            Ok(index) => {
                index
                    .until_unloaded(async { Ok(index.session_defaults.permission_policy.clone()) })
                    .await
            }
            Err(error) => Err(error),
        })
    }

    pub async fn default_branch_id(
        &self,
        request: SessionRequest,
    ) -> SessionsReply<DefaultBranchReply> {
        #[cfg(feature = "testing")]
        if let SessionsBackend::Mock(backend) = &self.backend {
            return backend.default_branch_id(request).await;
        }
        SessionsReply::result(match self.index() {
            Ok(index) => index.default_branch_id(request).await,
            Err(error) => Err(error),
        })
    }

    pub async fn history(&self, request: HistoryRequest) -> SessionsReply<HistoryPage> {
        SessionsReply::result(match self.index() {
            Ok(index) => index.history(request).await,
            Err(error) => Err(error),
        })
    }

    pub async fn call(&self, request: CallRequest) -> SessionsReply<serde_json::Value> {
        #[cfg(feature = "testing")]
        if let SessionsBackend::Mock(backend) = &self.backend {
            return backend.call(request).await;
        }
        let row = request.caller.0.clone();
        let result = match self.index() {
            Ok(index) => {
                let migrated = request.service == "inputQueue";
                let operation = async {
                    index
                        .call(request, row.as_ref())
                        .await
                        .map_err(routed_error)
                };
                if migrated {
                    index.until_unloaded(operation).await
                } else {
                    operation.await
                }
            }
            Err(_) => match self.live_ctx() {
                Ok(ctx) => held_read(&ctx.get::<crate::agents::AgentDirectory>(), request).await,
                Err(error) => Err(error),
            },
        };
        match result {
            Ok(Some(value)) => SessionsReply::value(value),
            Ok(None) => SessionsReply::done(),
            Err(error) => SessionsReply::err(error),
        }
    }
}

async fn held_read(
    directory: &Option<Arc<crate::agents::AgentDirectory>>,
    request: CallRequest,
) -> Result<Option<serde_json::Value>, SessionsError> {
    let routed = directory
        .as_ref()
        .filter(|_| crate::agents::changes_nothing(&request))
        .and_then(|directory| directory.routed_session(&request.session_id));
    let Some(routed) = routed else {
        return Err(index_reloading());
    };
    crate::agents::route_call(routed.scope(), request)
        .await
        .map_err(routed_error)
}

fn index_reloading() -> SessionsError {
    SessionsError::SessionReloading {
        message: "the Agents index is reloading".into(),
    }
}

fn routed_error(error: dim_agent_runtime::RouteError) -> SessionsError {
    use dim_agent_runtime::RouteError;
    let message = error.to_string();
    match error {
        RouteError::NoSession(_) => SessionsError::NoSession { message },
        RouteError::SessionClosing(_) => SessionsError::SessionClosing { message },
        RouteError::SessionReloading(_) => SessionsError::SessionReloading { message },
        RouteError::SessionUnavailable { reason, .. } => {
            SessionsError::SessionUnavailable { message, reason }
        }
        RouteError::NoLine { line, .. } | RouteError::LineEnded { line, .. } => {
            SessionsError::NoLine { message, line }
        }
        RouteError::NoService { service } => SessionsError::NoService { message, service },
        RouteError::Owner {
            name,
            code,
            data,
            reloading,
            ..
        } => SessionsError::Routed {
            name,
            owner_code: code,
            message,
            data,
            retryable: reloading,
        },
        RouteError::NotDataFace { service } => SessionsError::NotDataFace { message, service },
        RouteError::MethodNotRoutable { service, method } => SessionsError::MethodNotRoutable {
            message,
            service,
            method,
        },
        RouteError::WrongScope { service, group } => SessionsError::WrongScope {
            message,
            service,
            group,
        },
    }
}

#[cfg(test)]
mod tests;
