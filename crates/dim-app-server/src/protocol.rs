use dim_agent_capabilities::methods::{RpcError, params};
use dim_agent_runtime::{ModelId, PermissionPolicy};
use dim_agent_types::{AgentEvent, InputMode, JS_MAX_SAFE_INTEGER, JsonObject, UserInput, v1};
pub use dim_agent_types::{ClearPreference, ModelPreferenceUpdate, PreferenceUpdate};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::sync::Arc;

pub const PROTOCOL_VERSION: u32 = 4;
pub const SERVER_VERSION: &str = env!("CARGO_PKG_VERSION");

pub(crate) async fn canonical_cwd(cwd: &str) -> Result<std::path::PathBuf, RpcError> {
    if !std::path::Path::new(cwd).is_absolute() {
        return Err(RpcError::invalid("cwd must be an absolute directory"));
    }
    let path = tokio::fs::canonicalize(cwd)
        .await
        .map_err(|_| RpcError::invalid("cwd is not accessible"))?;
    if !tokio::fs::metadata(&path)
        .await
        .map_err(|_| RpcError::invalid("cwd is not accessible"))?
        .is_dir()
    {
        return Err(RpcError::invalid("cwd must be a directory"));
    }
    Ok(path)
}

/// The working directory of a new Session: an accessible absolute directory,
/// canonicalized and UTF-8. `session.create` and `sessions.launch` share it.
pub(crate) async fn session_cwd(cwd: &str) -> Result<String, RpcError> {
    canonical_cwd(cwd)
        .await?
        .into_os_string()
        .into_string()
        .map_err(|_| RpcError::invalid("cwd must be UTF-8"))
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize)]
#[serde(untagged)]
pub enum RequestId {
    Number(serde_json::Number),
    String(String),
}
impl<'de> Deserialize<'de> for RequestId {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        match Value::deserialize(deserializer)? {
            Value::String(value) => Ok(Self::String(value)),
            Value::Number(number) => {
                let value = number.as_f64().expect("finite JSON number");
                Ok(Self::Number(
                    if value.fract() == 0.0 && value >= 0.0 && value < u64::MAX as f64 {
                        serde_json::Number::from(value as u64)
                    } else if value.fract() == 0.0 && value < 0.0 && value >= i64::MIN as f64 {
                        serde_json::Number::from(value as i64)
                    } else {
                        serde_json::Number::from_f64(value).expect("finite JSON number")
                    },
                ))
            }
            _ => Err(serde::de::Error::custom(
                "Expected a numeric or string request identity",
            )),
        }
    }
}

/// The error of an unknown or closed Agent.
pub(crate) fn agent_unknown() -> RpcError {
    RpcError::app(-32000, "agent_unknown", "Agent is closed or does not exist")
}
impl From<crate::agents::AgentOpError> for RpcError {
    fn from(error: crate::agents::AgentOpError) -> Self {
        match error {
            crate::agents::AgentOpError::Unknown(_) => agent_unknown(),
            crate::agents::AgentOpError::Build(_) => {
                Self::app(-32000, "agent_build_failed", "Agent initialization failed")
            }
            crate::agents::AgentOpError::Unload(_) => Self::wire(-32000, "Agent unload failed"),
            crate::agents::AgentOpError::Settle(_) => Self::wire(-32000, "Agent settlement failed"),
        }
    }
}

#[derive(Debug)]
pub struct Request {
    pub id: RequestId,
    pub call: Call,
}
#[derive(Debug)]
pub enum Call {
    Hello(Hello),
    /// A method no built-in decodes: a management or Session method, routed
    /// by Rpc with its raw params.
    Contributed {
        method: String,
        params: Value,
    },
    Ping,
    Shutdown(Shutdown),
    Create(Box<Create>),
    ModelPreview(ModelPreview),
    AccountExpiration(AccountExpirationRequest),
    Summaries(Summaries),
    ActiveSessions,
    AttentionWatch,
    AttentionList(AttentionList),
    Catalog(Catalog),
    CatalogCancel(CatalogCancel),
    WorkspaceSummaries(WorkspaceSummaries),
    Attach(Attach),
    Detach(SessionId),
    Submit(Submit, Option<dim_agent_types::IosExecutionPolicy>),
    InputLookup(InputLookup),
    History(History),
    HistoryDisplay(History, bool, bool, bool),
    HistoryDetail(HistoryDetail),
    Keys(Keys),
    Stop(Stop),
    Idle(Idle),
    Close(SessionId),
    Delete(Delete),
    Fork(Fork),
    ForkPoint(ForkPoint),
    ApprovalRespond(ApprovalRespond),
    BranchCreate(BranchCreate),
    BranchEnd(BranchEnd),
    BranchSetDefault(BranchSetDefault),
    Branches(Branches),
    BranchGet(BranchRequest),
    AgentCreate(AgentCreate),
    AgentList,
    AgentClose(AgentClose),
    PermissionGet(BranchRequest),
    PermissionUpdate(UpdatePermission),
    ExecStop(StopExec),
    SessionSkills(BranchRequest),
    ModelGet(GetModel),
    ModelUpdate(UpdateModel),
    PromptRefresh(PromptRefresh),
    SessionMcp(SessionId),
    McpRefresh(SessionId),
    McpAppWidget(McpAppWidget),
    McpAppCall(McpAppCall),
    SessionMethods(SessionId),
    WebOpen(WebOpen),
    WebToggle(WebOpen),
    WebDisable,
    WebStatus,
    UiOpen(UiOpen),
    UiClose(UiClose),
    UiAttach(UiAttach),
    UiStatus,
    UiShutdown(UiShutdown),
    UiReplace(UiReplace),
}

impl Call {
    pub(crate) fn is_execution_session(&self) -> bool {
        matches!(
            self,
            Self::PermissionGet(_)
                | Self::PermissionUpdate(_)
                | Self::ExecStop(_)
                | Self::SessionSkills(_)
                | Self::ModelUpdate(_)
                | Self::PromptRefresh(_)
                | Self::SessionMcp(_)
                | Self::McpRefresh(_)
                | Self::McpAppWidget(_)
                | Self::McpAppCall(_)
        )
    }
    /// Methods that open and report the local web entry; local transport only.
    pub(crate) fn is_web_entry(&self) -> bool {
        matches!(
            self,
            Self::WebOpen(_) | Self::WebToggle(_) | Self::WebDisable | Self::WebStatus
        )
    }
    /// Methods that act on the line the Session's conversation is on when the
    /// caller names none (design §9, §15).
    pub(crate) fn defaults_to_the_default_branch(&self) -> bool {
        matches!(self, Self::Submit(..) | Self::Stop(_) | Self::Idle(_))
    }
    /// Methods of the UI registry (Tui design §3.6); local transport only.
    pub(crate) fn is_ui_host(&self) -> bool {
        matches!(
            self,
            Self::UiOpen(_)
                | Self::UiClose(_)
                | Self::UiAttach(_)
                | Self::UiStatus
                | Self::UiShutdown(_)
                | Self::UiReplace(_)
        )
    }
}

pub const WEB_ENTRY_METHODS: [&str; 4] = ["web.open", "web.toggle", "web.disable", "web.status"];
pub const UI_HOST_METHODS: [&str; 6] = [
    "ui.open",
    "ui.close",
    "ui.attach",
    "ui.status",
    "ui.shutdown",
    "ui.replace",
];

/// Management methods available to authenticated loopback Web clients.
/// Replies contain account metadata and credential presence, never credentials.
pub const WEB_MANAGEMENT_METHODS: &[&str] = &[
    "report.prepare",
    "report.plan",
    "report.generate",
    "report.cancel",
    "ui.extensions.list",
    "provider.management",
    "provider.models.query",
    "provider.management.list",
    "provider.create",
    "provider.update",
    "provider.probe",
    "provider.models.create",
    "provider.models.delete",
    "provider.preferences.update",
    "provider.list",
    "provider.catalog",
    "provider.refresh",
    "provider.model.set_enabled",
    "provider.models.set_enabled",
    "provider.models.edit",
    "provider.models.reset",
    "provider.selection",
    "provider.select",
    "provider.delete",
    "account.providers",
    "account.status",
    "account.recover",
    "account.login.begin",
    "account.login.browser.begin",
    "account.login.browser.complete",
    "account.login.status",
    "account.login.cancel",
    "account.logout",
    "account.usage",
    "account.referral",
    "account.reset_batches",
    "account.apply_reset",
    "account.codex.status",
    "account.codex.recover",
    "account.codex.login.browser.begin",
    "account.codex.login.browser.complete",
    "account.codex.login.status",
    "account.codex.login.cancel",
    "account.codex.logout",
    "account.grok.status",
    "account.grok.recover",
    "account.grok.login.begin",
    "account.grok.login.status",
    "account.grok.login.cancel",
    "account.grok.logout",
    "settings.read",
    "settings.update",
    "skills.catalog",
    "skills.set_enabled",
    "skills.refresh",
    "skills.preview",
    "skills.install",
    "skills.update",
    "skills.remove",
    "skills.installations",
    "permission.rules",
    "permission.set_rules",
    "collaboration.model_policy",
    "collaboration.set_model_policy",
    "modality.capabilities",
    "modality.configure",
    "modality.task.status",
    "modality.task.list",
    "modality.task.wait",
    "modality.task.cancel",
    "modality.task.result",
    "host.exec_shell.get",
    "host.exec_shell.update",
    "host.execution.backend",
    "mcp.catalog",
    "mcp.configuration",
    "mcp.inspect",
    "mcp.test",
    "mcp.update",
    "mcp.temporary.capabilities",
    "mcp.save",
    "mcp.remove",
    "mcp.set_enabled",
    "mcp.move",
    "mcp.import.sources",
    "mcp.import.preview",
    "mcp.import.apply",
    "mcp.disconnect",
    "mcp.auth.start",
    "mcp.auth.complete",
    "mcp.auth.cancel",
    "mcp.auth.logout",
    "plugin.list",
    "plugin.install",
    "plugin.enable",
    "plugin.disable",
    "plugin.reload",
    "plugin.update",
    "plugin.remove",
    "schedule.list",
    "schedule.save",
    "schedule.delete",
    "schedule.set_enabled",
    "schedule.run_now",
    "schedule.history",
];

pub const WEB_SETTINGS_SOURCES: &[&str] = &["model-log", "execution"];

pub const LOCAL_EXECUTION_METHODS: [&str; 10] = [
    "session.permission.get",
    "session.permission.update",
    "session.exec.stop",
    "session.skills",
    "session.model.update",
    "session.prompt.refresh",
    "session.mcp",
    "session.mcp.refresh",
    "session.mcp.app.widget",
    "session.mcp.app.call",
];

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct McpStateResult {
    pub session_id: String,
    pub servers: Vec<McpServerStatus>,
    pub catalog_error: Option<String>,
    pub closed: bool,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct McpServerStatus {
    pub id: String,
    pub state: &'static str,
    pub version: Option<String>,
    pub message: Option<String>,
    pub adopted_version: Option<String>,
    pub rejection: Option<McpRejection>,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct McpRejection {
    pub version: String,
    pub reason: String,
}

/// `session.mcp.app.widget`: the mount read starts from the published tool
/// name a `tool/call` fact carries (MCP Apps D4).
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct McpAppWidget {
    pub session_id: String,
    pub tool: String,
}
/// `session.mcp.app.call`: the server's own tool name in the entry the view
/// was mounted from (MCP Apps §4.2).
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct McpAppCall {
    pub session_id: String,
    pub server: String,
    pub tool: String,
    pub arguments: JsonObject,
}
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct BranchRequest {
    pub session_id: String,
    pub branch_id: String,
}
/// `session.model.get`: one line's adopted configuration at that line's own
/// cutoff. `through` fixes an earlier committed cutoff; absent reads the head.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct GetModel {
    pub session_id: String,
    pub branch_id: String,
    #[serde(default, deserialize_with = "optional_non_null")]
    pub through: Option<u64>,
}
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct UpdatePermission {
    pub session_id: String,
    pub branch_id: String,
    #[serde(deserialize_with = "cursor")]
    pub expected_version: u64,
    pub policy: PermissionPolicy,
}
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct StopExec {
    pub session_id: String,
    pub branch_id: String,
    pub task_id: String,
}
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct UpdateModel {
    pub session_id: String,
    /// The line the update acts on; the default branch when omitted.
    #[serde(default, deserialize_with = "optional_non_null")]
    pub branch_id: Option<String>,
    #[serde(default, deserialize_with = "optional_non_null")]
    pub provider_id: Option<String>,
    #[serde(default, deserialize_with = "optional_non_null")]
    pub model_id: Option<String>,
    #[serde(default)]
    pub model_preferences: ModelPreferenceUpdate,
    #[serde(default, deserialize_with = "optional_non_null")]
    pub startup: Option<crate::provider::StartupInput>,
    #[serde(default)]
    pub require_expired_route: bool,
}

#[derive(Debug, Serialize)]
pub struct PermissionResult {
    pub version: u64,
    pub policy: PermissionPolicy,
}
#[derive(Debug, Serialize)]
pub struct ConfigurationResult {
    pub outcome: &'static str,
}
#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ModelUpdateResult {
    pub model: ModelId,
    pub outcome: &'static str,
    /// The shaping floor's raise of the startup's auto-compaction window,
    /// when this update applied one (#2235).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub auto_compact_window_elevation: Option<crate::provider::AutoCompactWindowElevation>,
}
/// One line's adopted configuration as `session.model.get` answers it: the
/// same values its `context/configured` event carries, at the requested
/// line's own cutoff.
#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ModelGetResult {
    pub branch_id: String,
    /// The requested line's own cutoff, never an ancestor's sequence: the
    /// configuration is the one reading at this cutoff answers.
    pub through: u64,
    pub configuration: Option<ModelConfigurationView>,
}
#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ModelConfigurationView {
    pub model: ModelId,
    /// The catalog Provider the adopted model was selected from, when a
    /// temporary route is its execution identity: clients match the adopted
    /// model against their catalog by this id.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub catalog_provider_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub capability_snapshot: Option<Box<dim_agent_types::ModelCapabilitySnapshot>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub model_preferences: Option<dim_agent_types::ModelPreferences>,
    /// The adopted startup compaction window in tokens, when one carries
    /// over the configuration (#2235 PR 1b): clients resolve the effective
    /// window of the session they read without re-deriving the startup
    /// exemption.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub auto_compact_window: Option<u64>,
    /// The window was adopted from an explicit `auto` (#2235 PR 1b): it
    /// holds no value, yet it is a deliberate choice a persisted setting
    /// may not override. Absent when false, since a token or percentage
    /// window already carries its own explicitness.
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub auto_compact_window_explicit: bool,
}
/// The `session.methods` reply: the declared methods of the namespaces the
/// Session lists whose providers are active, each `{name, mutating}`.
#[derive(Debug, Serialize)]
pub struct SessionMethodsResult {
    pub methods: Vec<dim_agent_capabilities::methods::MethodDecl>,
}
#[derive(Debug, Serialize)]
pub struct SessionSkillsResult {
    pub skills: Vec<dim_agent_capabilities::skills::SkillSummary>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Hello {
    #[serde(deserialize_with = "protocol_version")]
    pub protocol_version: u32,
    pub client_kind: ClientKind,
    #[serde(default, deserialize_with = "optional_non_null")]
    pub client_name: Option<String>,
}
#[derive(Debug, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ClientKind {
    Cli,
    Web,
    Other,
}
#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Shutdown {
    #[serde(default)]
    pub force: bool,
    /// Refuse (`daemon_busy`) instead of stopping while another client
    /// connection is open or a Session has an attached client, accepted
    /// branch work or a runtime activity hold. Advertised as
    /// `daemon.shutdown.ifIdle`.
    #[serde(default)]
    pub if_idle: bool,
}
#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ModelSelection {
    #[serde(default, deserialize_with = "optional_non_null")]
    pub provider: Option<String>,
    #[serde(default, deserialize_with = "optional_non_null")]
    pub model_id: Option<String>,
}
/// The optional managed-worktree request for `session.create` and `sessions.launch`:
/// `cwd` is the source workspace, and the reply names the worktree and the Session's
/// starting directory. Sent only when `hello.features` carries the entry's
/// `session.create.worktree` or `sessions.launch.worktree` feature.
#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct CreateWorktree {
    #[serde(default, deserialize_with = "optional_non_null")]
    pub base: Option<String>,
    /// Create-only: an existing branch is refused, never attached.
    #[serde(default, deserialize_with = "optional_non_null")]
    pub branch: Option<String>,
}
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ModelPreview {
    pub cwd: String,
    #[serde(default, deserialize_with = "optional_non_null")]
    pub model: Option<ModelSelection>,
    #[serde(default, deserialize_with = "optional_non_null")]
    pub model_preferences: Option<crate::provider::ModelPreferences>,
    #[serde(default, deserialize_with = "optional_non_null")]
    pub startup: Option<crate::provider::StartupInput>,
    #[serde(default, deserialize_with = "optional_non_null")]
    pub agent_id: Option<String>,
}
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Create {
    pub cwd: String,
    #[serde(default, deserialize_with = "optional_non_null")]
    pub model: Option<ModelSelection>,
    #[serde(default, deserialize_with = "optional_non_null")]
    pub model_from_session: Option<String>,
    #[serde(default, deserialize_with = "optional_non_null")]
    pub model_preferences: Option<ModelPreferenceUpdate>,
    #[serde(default, deserialize_with = "optional_non_null")]
    pub startup: Option<crate::provider::StartupInput>,
    #[serde(default, deserialize_with = "optional_non_null")]
    pub system_prompt: Option<String>,
    #[serde(default, deserialize_with = "optional_non_null")]
    pub append_system_prompt: Option<String>,
    #[serde(default, deserialize_with = "optional_non_null")]
    pub tools: Option<Vec<String>>,
    #[serde(default, deserialize_with = "optional_non_null")]
    pub permission_policy: Option<PermissionPolicy>,
    #[serde(default, deserialize_with = "optional_non_null")]
    pub agent_id: Option<String>,
    /// Absent keeps the Agent's Session config value, interactive by default;
    /// clients send it only when `false` because older daemons reject
    /// unknown fields.
    #[serde(default, deserialize_with = "optional_non_null")]
    pub interactive: Option<bool>,
    /// The creation origin the client declares: `client` when absent, or
    /// `acp` from an editor (#557). Any other value is refused at the boundary.
    #[serde(default, deserialize_with = "optional_non_null")]
    pub origin: Option<SessionOrigin>,
    /// The operator's reply language for this Session. Absent means none was
    /// selected and the base rule stands; clients send it only when the
    /// daemon's `hello.features` names `session.language`, because older
    /// daemons reject unknown fields.
    #[serde(default, deserialize_with = "optional_non_null")]
    pub language: Option<dim_agent_runtime::ReplyLanguage>,
    /// The tool surface this Session runs (agent tool modes §5). Absent keeps
    /// `normal`; clients send it only when `hello.features` names
    /// `session.create.toolMode`, because older daemons reject unknown fields.
    #[serde(default, deserialize_with = "optional_non_null")]
    pub tool_mode: Option<dim_agent_runtime::ToolMode>,
    /// The managed worktree to create with the Session; absent keeps `cwd`.
    #[serde(default, deserialize_with = "optional_worktree")]
    pub worktree: Option<CreateWorktree>,
}
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct AgentCreate {
    #[serde(default, deserialize_with = "optional_non_null")]
    pub profile: Option<crate::agents::AgentProfile>,
}
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct AgentClose {
    pub agent_id: String,
}
#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Summaries {
    #[serde(default, deserialize_with = "optional_non_null")]
    pub agent_id: Option<String>,
    /// Whether the catalog also lists Sessions this daemon closed, which
    /// keep their stored rows.
    #[serde(default)]
    pub include_closed: bool,
}
#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Catalog {
    #[serde(default, deserialize_with = "optional_non_null")]
    pub limit: Option<usize>,
    #[serde(default, deserialize_with = "optional_non_null")]
    pub cursor: Option<String>,
    #[serde(default, deserialize_with = "optional_non_null")]
    pub query: Option<String>,
    #[serde(default, deserialize_with = "optional_non_null")]
    pub cwd: Option<Workspaces>,
    /// The Sessions this read selects, as a set of ids (#2246). The set is
    /// part of the cursor's filter set.
    #[serde(default, deserialize_with = "optional_non_null")]
    pub session_ids: Option<SessionIds>,
    #[serde(default)]
    pub with_preview: bool,
    /// Whether Sessions whose origin is `internal` are listed (#557).
    #[serde(default)]
    pub with_internal: bool,
    /// Whether Sessions whose origin is `acp` are listed (#557).
    #[serde(default)]
    pub with_acp_sessions: bool,
    /// Whether listed ACP Sessions bypass the preview and closed filters.
    #[serde(default)]
    pub with_acp_history: bool,
    /// Whether Sessions whose origin is `automation` are listed: work a saved
    /// configuration launched with no person present (#1421). Independent of
    /// both other class filters.
    #[serde(default)]
    pub with_automation_sessions: bool,
    /// Whether the catalog also lists Sessions this daemon closed, which
    /// keep their stored rows. The flag is part of the cursor's filter set.
    #[serde(default)]
    pub include_closed: bool,
}

/// The Sessions a catalog read selects (#2246): the non-empty set of ids it
/// filters by, with the number of entries the request submitted. The set is the
/// filter and the cursor value, so a list, the same list reordered and the same
/// list with a repeated id are one filter; the submitted count is what the read
/// bounds.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SessionIds {
    ids: std::collections::BTreeSet<String>,
    submitted: usize,
}

/// The largest id array one catalog read accepts, the maximum `limit` the method
/// already allows. A longer array is refused, not clamped.
pub const CATALOG_SESSION_IDS_MAX: usize = 200;

impl SessionIds {
    /// The entries the request submitted, before deduplication.
    pub fn submitted(&self) -> usize {
        self.submitted
    }
}

impl Serialize for SessionIds {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        self.ids.serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for SessionIds {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let Value::Array(items) = Value::deserialize(deserializer)? else {
            return Err(serde::de::Error::custom(
                "sessionIds must be a list of Session ids",
            ));
        };
        let submitted = items.len();
        let mut ids = std::collections::BTreeSet::new();
        for item in items {
            match item {
                Value::String(session) => {
                    ids.insert(session);
                }
                _ => return Err(serde::de::Error::custom("sessionIds must hold Session ids")),
            }
        }
        if ids.is_empty() {
            return Err(serde::de::Error::custom(
                "sessionIds must name at least one Session",
            ));
        }
        Ok(Self { ids, submitted })
    }
}

/// The workspaces a catalog read selects: one workspace, or any of a set.
/// Its serialized form is the deduplicated set in path order, so a single
/// workspace, a one-element list and a reordered list are one filter.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Workspaces(std::collections::BTreeSet<String>);

impl<'de> Deserialize<'de> for Workspaces {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        match Value::deserialize(deserializer)? {
            Value::String(workspace) => Ok(Self([workspace].into())),
            Value::Array(items) => {
                let mut workspaces = std::collections::BTreeSet::new();
                for item in items {
                    match item {
                        Value::String(workspace) => {
                            workspaces.insert(workspace);
                        }
                        _ => {
                            return Err(serde::de::Error::custom("cwd must hold workspace paths"));
                        }
                    }
                }
                if workspaces.is_empty() {
                    return Err(serde::de::Error::custom(
                        "cwd must name at least one workspace",
                    ));
                }
                Ok(Self(workspaces))
            }
            _ => Err(serde::de::Error::custom(
                "cwd must be a workspace or a list of workspaces",
            )),
        }
    }
}
#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct CatalogResult {
    pub sessions: Vec<SessionSummary>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub next_cursor: Option<String>,
}
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct CatalogCancel {
    pub request_id: RequestId,
}
/// `session.workspace.summaries`: the workspace aggregate a project list
/// reads (session catalog §3.7).
#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct WorkspaceSummaries {
    #[serde(default, deserialize_with = "optional_non_null")]
    pub cwds: Option<Workspaces>,
    #[serde(default, deserialize_with = "optional_non_null")]
    pub limit: Option<usize>,
    #[serde(default, deserialize_with = "optional_non_null")]
    pub cursor: Option<String>,
}
#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkspaceSummariesResult {
    pub workspaces: Vec<WorkspaceSummary>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub next_cursor: Option<String>,
}
#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkspaceSummary {
    pub cwd: String,
    pub session_count: u64,
    pub non_acp_session_count: u64,
    pub created_at: u64,
    pub latest_updated_at: u64,
}
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SessionId {
    pub session_id: String,
}

/// `session.delete`: with `requireInactive`, a Session in use refuses the
/// delete with `session_active` instead of being closed and removed.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Delete {
    pub session_id: String,
    #[serde(default)]
    pub require_inactive: bool,
}
/// `session.fork`: `at` is the last `main` sequence the fork inherits.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Fork {
    pub session_id: String,
    #[serde(deserialize_with = "cursor")]
    pub at: u64,
    #[serde(default, deserialize_with = "optional_non_null")]
    pub expected_config: Option<dim_agent_types::SessionConfigExpectation>,
}
/// `session.fork.resolve`: resolve a displayed root message to a checked fork cut.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ForkPoint {
    pub session_id: String,
    pub branch_id: String,
    #[serde(default, deserialize_with = "optional_non_null")]
    pub anchor: Option<ForkAnchor>,
}

#[derive(Debug, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum ForkAnchor {
    User { id: String },
    Assistant { id: String },
    Result { id: String },
}
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Attach {
    pub session_id: String,
    #[serde(default)]
    pub mobile: bool,
    #[serde(default)]
    pub display: bool,
    #[serde(default, deserialize_with = "optional_non_null")]
    pub expected_cwd: Option<String>,
    #[serde(default, deserialize_with = "optional_non_null")]
    pub expected_config: Option<dim_agent_types::SessionConfigExpectation>,
}
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Submit {
    pub session_id: String,
    #[serde(default, deserialize_with = "optional_submission_id")]
    pub submission_id: Option<String>,
    #[serde(default, deserialize_with = "optional_non_null")]
    pub branch_id: Option<String>,
    #[serde(default, deserialize_with = "optional_non_null")]
    pub text: Option<String>,
    #[serde(default, deserialize_with = "optional_non_null")]
    pub user: Option<UserInput>,
    #[serde(default, deserialize_with = "optional_non_null")]
    pub mode: Option<InputMode>,
}
pub(crate) const IOS_SUBMIT_METHOD: &str = "session.submit.ios";

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct SubmitIos {
    session_id: String,
    branch_id: String,
    #[serde(deserialize_with = "submission_id")]
    submission_id: String,
    text: String,
    policy: dim_agent_types::IosExecutionPolicy,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct InputLookup {
    pub session_id: String,
    #[serde(default, deserialize_with = "optional_non_null")]
    pub branch_id: Option<String>,
    #[serde(deserialize_with = "submission_id")]
    pub submission_id: String,
}
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct History {
    pub session_id: String,
    #[serde(default, deserialize_with = "optional_non_null")]
    pub branch_id: Option<String>,
    #[serde(default, deserialize_with = "optional_cursor")]
    pub after: Option<u64>,
    #[serde(default, deserialize_with = "optional_page_limit")]
    pub limit: Option<usize>,
    #[serde(default, deserialize_with = "optional_cursor")]
    pub through: Option<u64>,
    /// The newest turn at or below `through`, newest page first
    /// (session-history-window §4.2).
    #[serde(default)]
    pub latest_turn: bool,
    /// Exclusive upper cursor of a backward page.
    #[serde(default, deserialize_with = "optional_cursor")]
    pub before: Option<u64>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct HistoryDetail {
    pub session_id: String,
    #[serde(default, deserialize_with = "optional_non_null")]
    pub branch_id: Option<String>,
    pub event_id: String,
    #[serde(deserialize_with = "cursor")]
    pub sequence: u64,
}
/// `session.keys`: the live keyed blocks of one branch segment at a fixed
/// position (keyed-blocks §2.1).
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Keys {
    pub session_id: String,
    #[serde(default, deserialize_with = "optional_non_null")]
    pub branch_id: Option<String>,
    #[serde(default, deserialize_with = "optional_cursor")]
    pub through: Option<u64>,
}
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Stop {
    pub session_id: String,
    #[serde(default, deserialize_with = "optional_non_null")]
    pub branch_id: Option<String>,
    #[serde(default, deserialize_with = "optional_non_null")]
    pub reason: Option<String>,
}
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Idle {
    pub session_id: String,
    #[serde(default, deserialize_with = "optional_non_null")]
    pub branch_id: Option<String>,
}
pub use dim_agent_types::ApprovalDecision;
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ApprovalRespond {
    pub session_id: String,
    #[serde(default, deserialize_with = "optional_non_null")]
    pub branch_id: Option<String>,
    pub request_id: String,
    pub decision: ApprovalDecision,
}

/// `session.branch_end`: the line the user ends (design §10).
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct BranchEnd {
    pub session_id: String,
    pub branch_id: String,
}

/// `session.branch_set_default`: the line the user continues on (design §14).
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct BranchSetDefault {
    pub session_id: String,
    pub branch_id: String,
}

/// `session.prompt.refresh`: the line whose prompt sources are re-read; the
/// default branch when omitted.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct PromptRefresh {
    pub session_id: String,
    #[serde(default, deserialize_with = "optional_non_null")]
    pub branch_id: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Branches {
    pub session_id: String,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct BranchCreate {
    pub session_id: String,
    pub parent_branch_id: String,
    #[serde(deserialize_with = "cursor")]
    pub at: u64,
    pub prompt: String,
}

/// Methods still decoded by the built-in protocol cannot be shadowed by
/// runtime contributions. Session-looking names not listed here remain valid
/// contributed names (for example `session.shell`).
const BUILTIN_METHODS: [&str; 50] = [
    "hello",
    "daemon.ping",
    "daemon.shutdown",
    "web.open",
    "web.toggle",
    "web.disable",
    "web.status",
    "ui.open",
    "ui.close",
    "ui.attach",
    "ui.status",
    "ui.shutdown",
    "ui.replace",
    "session.create",
    "session.model.preview",
    "account.plan.expiration",
    "session.model.get",
    "session.summaries",
    "session.active",
    "session.attention.watch",
    "session.attention.list",
    "session.catalog",
    "session.catalog.cancel",
    "session.workspace.summaries",
    "session.attach",
    "session.detach",
    "session.submit",
    IOS_SUBMIT_METHOD,
    "session.input_lookup",
    "session.history",
    "session.history.display",
    "session.history.mobile",
    "session.history.detail",
    "session.keys",
    "session.stop",
    "session.idle",
    "session.close",
    "session.delete",
    "session.fork",
    "session.fork.resolve",
    "approval.respond",
    "session.branch_create",
    "session.branch_end",
    "session.branch_set_default",
    "session.branches",
    "session.branch.get",
    "agent.create",
    "agent.list",
    "agent.close",
    "session.methods",
];

/// Every exact built-in method name.
pub(crate) fn builtin_methods() -> impl Iterator<Item = &'static str> {
    BUILTIN_METHODS.into_iter().chain(LOCAL_EXECUTION_METHODS)
}

pub(crate) fn is_builtin_method(method: &str) -> bool {
    builtin_methods().any(|builtin| builtin == method)
}

/// Whether `name` is one of [`Notification`]'s wire names, the built-ins a
/// contributed notification may not take (methods contract A.1, "Reserved
/// names"): a provider cannot impersonate a notification its connection
/// already reads.
pub(crate) fn is_builtin_notification(name: &str) -> bool {
    BUILTIN_NOTIFICATIONS.contains(&name)
}

/// Validates the envelope and built-in calls. Runtime contributions retain raw
/// params until the owning adapter validates its concrete request type.
pub fn decode(bytes: &[u8]) -> Result<Request, (Option<RequestId>, RpcError)> {
    let value: Value = serde_json::from_slice(bytes)
        .map_err(|_| (None, RpcError::wire(-32700, "Invalid JSON")))?;
    let Value::Object(mut obj) = value else {
        return Err((None, RpcError::wire(-32600, "Expected a JSON-RPC request")));
    };
    let id = obj
        .remove("id")
        .and_then(|id| serde_json::from_value::<RequestId>(id).ok());
    if obj.get("jsonrpc").and_then(Value::as_str) != Some("2.0") || id.is_none() {
        return Err((id, RpcError::wire(-32600, "Invalid JSON-RPC envelope")));
    }
    let id = id.expect("checked request identity");
    let method = obj
        .remove("method")
        .and_then(|value| match value {
            Value::String(method) => Some(method),
            _ => None,
        })
        .ok_or_else(|| (Some(id.clone()), RpcError::wire(-32600, "Expected method")))?;
    let raw_params = obj
        .remove("params")
        .unwrap_or_else(|| Value::Object(Default::default()));
    let result = (|| -> Result<Call, RpcError> {
        Ok(match method.as_str() {
            "hello" => Call::Hello(params(raw_params)?),
            "daemon.ping" => {
                let _: Empty = params(raw_params)?;
                Call::Ping
            }
            "daemon.shutdown" => Call::Shutdown(params(raw_params)?),
            "session.create" => Call::Create(Box::new(params(raw_params)?)),
            "session.model.preview" => Call::ModelPreview(params(raw_params)?),
            "account.plan.expiration" => Call::AccountExpiration(params(raw_params)?),
            "session.model.get" => Call::ModelGet(params(raw_params)?),
            "session.summaries" => Call::Summaries(params(raw_params)?),
            "session.attention.list" => Call::AttentionList(params(raw_params)?),
            "session.attention.watch" => {
                let _: Empty = params(raw_params)?;
                Call::AttentionWatch
            }
            "session.active" => {
                let _: Empty = params(raw_params)?;
                Call::ActiveSessions
            }
            "session.catalog" => Call::Catalog(params(raw_params)?),
            "session.catalog.cancel" => Call::CatalogCancel(params(raw_params)?),
            "session.workspace.summaries" => Call::WorkspaceSummaries(params(raw_params)?),
            "session.attach" => Call::Attach(params(raw_params)?),
            "session.detach" => Call::Detach(params(raw_params)?),
            "session.submit" => Call::Submit(params(raw_params)?, None),
            IOS_SUBMIT_METHOD => {
                let input: SubmitIos = params(raw_params)?;
                Call::Submit(
                    Submit {
                        session_id: input.session_id,
                        submission_id: Some(input.submission_id),
                        branch_id: Some(input.branch_id),
                        text: Some(input.text),
                        user: None,
                        mode: Some(InputMode::Queue),
                    },
                    Some(input.policy),
                )
            }
            "session.input_lookup" => Call::InputLookup(params(raw_params)?),
            "session.history" => Call::History(params(raw_params)?),
            "session.history.display" => {
                let mut value = raw_params;
                let tail = value
                    .as_object_mut()
                    .and_then(|object| object.remove("tail"))
                    .map(params::<bool>)
                    .transpose()?
                    .unwrap_or(false);
                let transcript = value
                    .as_object_mut()
                    .and_then(|object| object.remove("transcript"))
                    .map(params::<bool>)
                    .transpose()?
                    .unwrap_or(false);
                Call::HistoryDisplay(params(value)?, tail, transcript, false)
            }
            "session.history.mobile" => Call::HistoryDisplay(params(raw_params)?, true, true, true),
            "session.history.detail" => Call::HistoryDetail(params(raw_params)?),
            "session.keys" => Call::Keys(params(raw_params)?),
            "session.stop" => Call::Stop(params(raw_params)?),
            "session.idle" => Call::Idle(params(raw_params)?),
            "session.close" => Call::Close(params(raw_params)?),
            "session.delete" => Call::Delete(params(raw_params)?),
            "session.fork" => Call::Fork(params(raw_params)?),
            "session.fork.resolve" => Call::ForkPoint(params(raw_params)?),
            "approval.respond" => Call::ApprovalRespond(params(raw_params)?),
            "session.branch_create" => Call::BranchCreate(params(raw_params)?),
            "session.branch_end" => Call::BranchEnd(params(raw_params)?),
            "session.branch_set_default" => Call::BranchSetDefault(params(raw_params)?),
            "session.branches" => Call::Branches(params(raw_params)?),
            "session.branch.get" => Call::BranchGet(params(raw_params)?),
            "agent.create" => Call::AgentCreate(params(raw_params)?),
            "agent.list" => {
                let _: Empty = params(raw_params)?;
                Call::AgentList
            }
            "agent.close" => Call::AgentClose(params(raw_params)?),
            "session.permission.get" => Call::PermissionGet(params(raw_params)?),
            "session.permission.update" => Call::PermissionUpdate(params(raw_params)?),
            "session.exec.stop" => Call::ExecStop(params(raw_params)?),
            "session.skills" => Call::SessionSkills(params(raw_params)?),
            "session.model.update" => Call::ModelUpdate(params(raw_params)?),
            "session.prompt.refresh" => Call::PromptRefresh(params(raw_params)?),
            "session.mcp" => Call::SessionMcp(params(raw_params)?),
            "session.mcp.refresh" => Call::McpRefresh(params(raw_params)?),
            "session.mcp.app.widget" => Call::McpAppWidget(params(raw_params)?),
            "session.mcp.app.call" => Call::McpAppCall(params(raw_params)?),
            "session.methods" => Call::SessionMethods(params(raw_params)?),
            "web.open" => Call::WebOpen(params(raw_params)?),
            "web.toggle" => Call::WebToggle(params(raw_params)?),
            "web.disable" => {
                let _: Empty = params(raw_params)?;
                Call::WebDisable
            }
            "web.status" => {
                let _: Empty = params(raw_params)?;
                Call::WebStatus
            }
            "ui.open" => Call::UiOpen(params(raw_params)?),
            "ui.close" => Call::UiClose(params(raw_params)?),
            "ui.attach" => Call::UiAttach(params(raw_params)?),
            "ui.status" => {
                let _: Empty = params(raw_params)?;
                Call::UiStatus
            }
            "ui.shutdown" => Call::UiShutdown(params(raw_params)?),
            "ui.replace" => Call::UiReplace(params(raw_params)?),
            _ => Call::Contributed {
                method,
                params: raw_params,
            },
        })
    })();
    result
        .map(|call| Request {
            id: id.clone(),
            call,
        })
        .map_err(|error| (Some(id), error))
}

#[derive(Debug, Default, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Empty {}

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct WebOpen {
    #[serde(default, deserialize_with = "optional_non_null")]
    pub port: Option<u16>,
}
#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct WebOpened {
    /// Carries the bootstrap token in its fragment; never logged.
    pub url: String,
    pub address: std::net::SocketAddr,
}
#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct WebStatus {
    pub enabled: bool,
    pub open: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub address: Option<std::net::SocketAddr>,
    pub connections: usize,
}
#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct WebToggled {
    pub enabled: bool,
    pub open: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub url: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub address: Option<std::net::SocketAddr>,
}
/// `ui.attach`: the calling connection as one interface of a Session it is
/// attached to (Tui design §3.6).
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct UiAttach {
    pub session_id: String,
    pub kind: String,
    /// Present for a UI leaf: its id and the attach token from `ui.open`'s
    /// reply.
    #[serde(default, deserialize_with = "optional_non_null")]
    pub ui_id: Option<String>,
    #[serde(default, deserialize_with = "optional_non_null")]
    pub token: Option<String>,
}
#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct UiAttached {
    pub ui_id: String,
    pub generation: u64,
}
/// `ui.open`: open a session with a UI leaf, which runs its own `Tui`
/// (Tui design §3.6).
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct UiOpen {
    pub session_id: String,
    pub kind: String,
    /// The leaf's node id; it becomes the `uiId`.
    pub peer: String,
    /// Where the leaf waits for the daemon's link.
    pub address: String,
    /// An interface of the same Session to close once this leaf attaches.
    #[serde(default, deserialize_with = "optional_non_null")]
    pub replace: Option<String>,
    /// The generation `replace` must still have.
    #[serde(default, deserialize_with = "optional_non_null")]
    pub expected_generation: Option<u64>,
}
#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct UiOpened {
    pub ui_id: String,
    pub generation: u64,
    /// The one-time token the leaf's `Tui` passes to `ui.attach`.
    pub token: String,
}
/// `ui.close`: remove a registration; a leaf's session is closed.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct UiClose {
    pub ui_id: String,
    #[serde(default, deserialize_with = "optional_non_null")]
    pub reason: Option<String>,
}
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct UiLeave {
    pub ui_id: String,
    pub token: String,
    pub exit_code: i32,
}
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct UiShutdown {
    pub ui_id: String,
    #[serde(default, deserialize_with = "optional_non_null")]
    pub reason: Option<String>,
}
/// `ui.replace`: the caller registers on `session_id` and the old `ui_id`
/// is asked to leave.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct UiReplace {
    pub ui_id: String,
    pub session_id: String,
    pub kind: String,
    /// The old generation the caller observed. A replacement that lost a
    /// race is refused rather than closing a newer interface.
    #[serde(default, deserialize_with = "optional_non_null")]
    pub generation: Option<u64>,
}
#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct UiInstance {
    pub ui_id: String,
    pub session_id: String,
    pub kind: String,
    pub since_ms: u64,
    pub generation: u64,
    /// `online` for a connection registration; a leaf's `starting`,
    /// `online` or `replacing` otherwise.
    pub state: &'static str,
}
#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct UiStatusResult {
    pub instances: Vec<UiInstance>,
    /// Browser connections on the web entry: counted, not registered.
    pub web_connections: usize,
}
/// `ui.shutdown`, sent on the interface's own connection.
#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct UiShutdownNotice {
    pub ui_id: String,
    pub reason: String,
}
#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct HelloResult {
    pub instance_id: String,
    pub server_version: &'static str,
    /// The stamp of the artifact this daemon runs, absent for unstamped builds.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub build_id: Option<String>,
    pub protocol_version: u32,
    pub daemon_profile: DaemonProfile,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub features: Option<Vec<String>>,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "lowercase", deny_unknown_fields)]
pub enum DaemonProfile {
    Product,
    Configured {
        #[serde(rename = "modelConfigSha256")]
        model_config_sha256: String,
    },
    Mock,
}
#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PingResult {
    pub sessions: usize,
    pub connections: usize,
    pub server_version: &'static str,
}
#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ModelPreviewResult {
    pub model: ModelId,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub model_preferences: Option<dim_agent_types::ModelPreferences>,
    /// The shaping floor's raise of the startup's auto-compaction window,
    /// when the previewed startup would apply one (#2235).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub auto_compact_window_elevation: Option<crate::provider::AutoCompactWindowElevation>,
}
#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct AccountExpiration {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub expiration: Option<crate::managed_provider::SubscriptionExpiration>,
}
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct AccountExpirationRequest {
    pub provider_id: String,
    pub deadline_unix_ms: u64,
}
#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct CreateResult {
    pub session_id: String,
    pub model: ModelId,
    /// The preferences the Session's adopted configuration sends, derived from
    /// it; only on this reply, not on `session.summaries` items, and absent
    /// when it carries none.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub model_preferences: Option<dim_agent_types::ModelPreferences>,
    pub sequence: u64,
    /// The managed worktree this creation made, when the request asked for one.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub worktree: Option<crate::worktrees::CreatedWorktreeReply>,
    /// The shaping floor's raise of the startup's auto-compaction window,
    /// when this creation's startup applied one (#2235).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub auto_compact_window_elevation: Option<crate::provider::AutoCompactWindowElevation>,
}
/// The fork's id and its `main` head once it is published.
#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ForkResult {
    pub session_id: String,
    pub sequence: u64,
}

#[derive(Debug, Serialize)]
pub struct ForkPointResult {
    pub at: u64,
}
/// The `session.delete` reply (S5c §3.1): `deleted` is true when this call
/// removed the Session's stored rows, or, in a daemon without a native
/// store, a loaded Session.
#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct DeleteResult {
    pub deleted: bool,
}
/// Who created a Session and why it exists (`session-classification.md` §3.1).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum SessionOrigin {
    Client,
    Acp,
    Internal,
    Unknown,
    /// A Session `sessions.launch` created because its caller declared that a
    /// saved configuration runs the work, with no person present (#1421).
    Automation,
}
impl SessionOrigin {
    /// The value the stored Session record holds for this origin.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Client => "client",
            Self::Acp => "acp",
            Self::Internal => "internal",
            Self::Unknown => "unknown",
            Self::Automation => "automation",
        }
    }
    /// The origin a stored value names; `None` for a value this build does not
    /// know, which the column's `CHECK` and the store's format gate keep out.
    pub fn from_stored(value: &str) -> Option<Self> {
        match value {
            "client" => Some(Self::Client),
            "acp" => Some(Self::Acp),
            "internal" => Some(Self::Internal),
            "unknown" => Some(Self::Unknown),
            "automation" => Some(Self::Automation),
            _ => None,
        }
    }
}
#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionInfo {
    pub session_id: String,
    pub cwd: String,
    pub model: ModelId,
    pub created_at: u64,
    pub running: bool,
    pub sequence: u64,
    pub attached_clients: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub agent_id: Option<String>,
    /// The Session's creation origin; protocol v3 with a native store (#557).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub origin: Option<SessionOrigin>,
    /// The stored parent Session; absent when the store records none (#557).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub parent_session_id: Option<String>,
    /// `title`, `titleSource` and `titleRevision` from SessionStore (S5b);
    /// protocol v3 only.
    #[serde(flatten)]
    pub title: Option<crate::storage::TitleFields>,
}
/// The line the Session's conversation is on, with that line's sequence: the
/// branch-qualified cursor beside [`SessionInfo::sequence`], which keeps the
/// root's meaning (design §14, §15).
#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct BranchCursor {
    pub branch_id: String,
    pub sequence: u64,
}
/// One Session's record as `session.attach` answers it: the summary fields
/// plus the branch-qualified cursor beside the root's `sequence`.
#[derive(Debug)]
pub struct SessionRecord {
    pub info: SessionInfo,
    pub default_branch: BranchCursor,
}
/// The `session.attach` reply: the attached Session's directory record, as
/// `session.summaries` gives it, plus the preferences its adopted
/// configuration sends. Summaries do not include these preferences.
#[derive(Debug, Serialize)]
pub struct AttachResult {
    #[serde(flatten)]
    pub session: SessionInfo,
    /// The line the configured conversation is on and its sequence. New
    /// clients resume the shown line from it; `sequence` above stays the
    /// root's, the cutoff every client built before this field existed reads
    /// (design §14, §15).
    #[serde(rename = "defaultBranch")]
    pub default_branch: BranchCursor,
    #[serde(rename = "catalogProviderId", skip_serializing_if = "Option::is_none")]
    pub catalog_provider_id: Option<String>,
    #[serde(rename = "capabilitySnapshot", skip_serializing_if = "Option::is_none")]
    pub capability_snapshot: Option<Box<dim_agent_types::ModelCapabilitySnapshot>>,
    #[serde(rename = "modelPreferences", skip_serializing_if = "Option::is_none")]
    pub model_preferences: Option<dim_agent_types::ModelPreferences>,
    /// The adopted startup compaction window in tokens, when the Session
    /// carries one (#2235 PR 1b); `autoCompactWindowExplicit` marks the
    /// explicit `auto` adoption that holds no value. Both absent when the
    /// adopted configuration has no startup compaction choice.
    #[serde(rename = "autoCompactWindow", skip_serializing_if = "Option::is_none")]
    pub auto_compact_window: Option<u64>,
    #[serde(
        rename = "autoCompactWindowExplicit",
        skip_serializing_if = "std::ops::Not::not"
    )]
    pub auto_compact_window_explicit: bool,
}
#[derive(Debug, Default, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionAttention {
    pub pending_approval_count: usize,
    pub pending_question_count: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_attention_at: Option<u64>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct AttentionList {
    #[serde(default, deserialize_with = "optional_non_null")]
    pub limit: Option<usize>,
    #[serde(default, deserialize_with = "optional_non_null")]
    pub cursor: Option<AttentionCursor>,
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct AttentionCursor {
    pub session_id: String,
    pub branch_id: String,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct BranchAttention {
    #[serde(flatten)]
    pub key: AttentionCursor,
    #[serde(flatten)]
    pub attention: SessionAttention,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct AttentionPage {
    pub branches: Vec<BranchAttention>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub next_cursor: Option<AttentionCursor>,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct AttentionNotice {
    pub session_id: String,
    #[serde(flatten)]
    pub attention: SessionAttention,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionSummary {
    #[serde(flatten)]
    pub attention: Option<SessionAttention>,
    #[serde(flatten)]
    pub session: SessionInfo,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub preview: Option<String>,
    pub updated_at: u64,
    /// Whether this daemon closed the Session; its rows stay stored, and
    /// only a read that asked for closed Sessions lists it.
    pub closed: bool,
    /// The canonical source workspace of the managed worktree this Session
    /// was created in; absent when it was created outside one, or when the
    /// stored repository does not name a working tree, as the association
    /// records it. See [managed worktrees §4.1](../../../docs/design/worktree-management.md#41-来源工作区sourcecwd).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub source_cwd: Option<String>,
}
#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ActiveSession {
    pub session_id: String,
    pub cwd: String,
    pub title: Option<String>,
    pub running: bool,
    /// The Session's last activity from the catalog projection, when this
    /// daemon has a native store and the Session has a projection row. The
    /// picker sorts it with the recent Sessions; `running` above describes
    /// the active state.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub updated_at: Option<u64>,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct AgentCreated {
    pub agent_id: String,
}
#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct AgentInfo {
    pub agent_id: String,
    pub default: bool,
    pub name: String,
    pub description: String,
    pub sessions: usize,
}
#[derive(Debug, Serialize)]
pub struct SubmitResult {
    pub event: Arc<AgentEvent>,
    /// Work the submit checks did not do, for the caller to show: each warning
    /// names the check that raised it (Hooks A.6.2). Absent when empty, and
    /// never filled for protocol v1 or v2.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub warnings: Vec<dim_agent_types::SubmitWarning>,
}
#[derive(Debug, Serialize)]
#[serde(tag = "status", rename_all = "lowercase")]
pub enum InputLookupResult {
    Accepted {
        event: Arc<AgentEvent>,
        #[serde(
            rename = "executionAuthorized",
            skip_serializing_if = "std::ops::Not::not"
        )]
        execution_authorized: bool,
        #[serde(rename = "executionRejection", skip_serializing_if = "Option::is_none")]
        execution_rejection: Option<dim_agent_types::InputDeletionReason>,
    },
    Unknown,
}
#[derive(Debug, Serialize)]
#[serde(untagged)]
pub enum Reply {
    Hello(HelloResult),
    Contributed(Value),
    Ping(PingResult),
    Create(CreateResult),
    ModelPreview(ModelPreviewResult),
    AccountExpiration(AccountExpiration),
    Fork(ForkResult),
    ForkPoint(ForkPointResult),
    /// The `session.delete` reply: whether this call removed the Session.
    Deleted(DeleteResult),
    /// The attached Session's directory record, with `model` and
    /// `modelPreferences` from its latest adopted configuration, falling back
    /// to the creation one; `session.summaries` items keep the creation model
    /// until #795.
    Attach(AttachResult),
    Summaries(Vec<SessionSummary>),
    ActiveSessions(Vec<ActiveSession>),
    Catalog(CatalogResult),
    WorkspaceSummaries(WorkspaceSummariesResult),
    Attention(AttentionPage),
    Submit(SubmitResult),
    InputLookup(InputLookupResult),
    History(crate::tree_protocol::HistoryResult),
    HistoryDisplay(crate::tree_protocol::DisplayResult),
    HistoryMobile(crate::mobile_projection::MobileHistory),
    HistoryDetail(Box<serde_json::value::RawValue>),
    Branches(crate::tree_protocol::BranchesResult),
    BranchGet(crate::tree_protocol::BranchDirectoryView),
    Keys(crate::tree_protocol::KeysResult),
    BranchCreate(crate::tree_protocol::CreateResult),
    BranchSetDefault(crate::tree_protocol::SetDefaultResult),
    Barrier(crate::tree_protocol::BarrierResult),
    AgentCreated(AgentCreated),
    Agents(Vec<AgentInfo>),
    Permission(PermissionResult),
    ExecEnded(dim_agent_types::ExecEndedData),
    SessionSkills(SessionSkillsResult),
    ModelGet(ModelGetResult),
    ModelUpdate(ModelUpdateResult),
    Configuration(ConfigurationResult),
    McpState(McpStateResult),
    McpWidget(crate::mcp::McpWidgetResult),
    McpAppCall(crate::mcp::McpAppCallResult),
    SessionMethods(SessionMethodsResult),
    WebOpened(WebOpened),
    WebToggled(WebToggled),
    WebStatus(WebStatus),
    UiOpened(UiOpened),
    UiAttached(UiAttached),
    UiStatus(UiStatusResult),
    Empty(Empty),
}
impl Reply {
    pub fn empty() -> Self {
        Self::Empty(Empty {})
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct ApprovalCall {
    pub name: String,
    pub input: JsonObject,
}
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ApprovalRequest {
    pub session_id: String,
    pub request_id: String,
    pub call: ApprovalCall,
    pub reason: String,
}
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ApprovalCancelled {
    pub session_id: String,
    pub request_id: String,
    pub reason: String,
}
#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct EventNotice {
    pub session_id: String,
    pub event: v1::SharedEvent,
}
#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct StateNotice {
    pub session_id: String,
    pub running: bool,
    pub stopping: bool,
}
#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ClosedNotice {
    pub session_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}
/// Progress of the contributed call `id` (methods contract A.2), sent only
/// to the connection that made the call and before its reply.
#[derive(Debug, Serialize)]
pub struct ProgressNotice {
    pub id: RequestId,
    pub method: String,
    pub data: Value,
}
/// One built-in notification: its variant, payload and wire name in one
/// entry. The [`Notification`] enum and [`BUILTIN_NOTIFICATIONS`] are both
/// derived from this table, so a variant cannot be added without naming its
/// wire name, and the name a provider may not take is the name it serializes
/// under.
macro_rules! notifications {
    ($(
        $(#[$doc:meta])*
        $variant:ident $( { $($field:ident : $ty:ty),* } )? $( ( $payload:ty ) )? = $wire:literal
    ),+ $(,)?) => {
        #[derive(Debug, Serialize)]
        #[serde(tag = "method", content = "params")]
        pub enum Notification {
            $(
                $(#[$doc])*
                #[serde(rename = $wire)]
                $variant $( { $($field : $ty),* } )? $( ( $payload ) )?,
            )+
        }
        /// The wire name of every [`Notification`] variant, in the same order:
        /// a contributed notification name may not collide with one.
        pub(crate) const BUILTIN_NOTIFICATIONS: &[&str] = &[$($wire),+];
    };
}
notifications! {
    AttentionChanged(AttentionNotice) = "session.attention.changed",
    AttentionReset(Empty) = "session.attention.reset",
    UiExtensionsChanged { revision: u64 } = "ui.extensions.changed",
    McpState(McpStateResult) = "session.mcp.state",
    UiShutdown(UiShutdownNotice) = "ui.shutdown",
    Event(EventNotice) = "session.event",
    State(StateNotice) = "session.state",
    ApprovalRequest(ApprovalRequest) = "approval.request",
    ApprovalCancelled(ApprovalCancelled) = "approval.cancelled",
    Closed(ClosedNotice) = "session.closed",
    TreeEvent(crate::tree_protocol::EventNotice) = "session.event",
    Display(crate::tree_protocol::DisplayNotice) = "session.display",
    MobileEvent(crate::mobile_projection::MobileNotice) = "session.mobile.event",
    MobileQuestion(crate::mobile_projection::MobileQuestionNotice) = "session.mobile.question",
    BranchState(crate::tree_protocol::StateNotice) = "session.state",
    TreeApprovalRequest(crate::tree_protocol::ApprovalRequest) = "approval.request",
    TreeApprovalCancelled(crate::tree_protocol::ApprovalCancelled) = "approval.cancelled",
    TreeApprovalResolved(crate::tree_protocol::ApprovalResolved) = "approval.resolved",
    ModelProgress(crate::tree_protocol::ModelProgressNotice) = "session.model.progress",
    Notice(crate::tree_protocol::ForwardedNotice) = "session.notice",
    Progress(ProgressNotice) = "management.progress",
}

#[derive(Debug, Serialize)]
#[serde(untagged)]
pub enum Outbound {
    Success {
        jsonrpc: &'static str,
        id: RequestId,
        result: Reply,
    },
    Error {
        jsonrpc: &'static str,
        id: Option<RequestId>,
        error: RpcError,
    },
    Notice {
        jsonrpc: &'static str,
        #[serde(flatten)]
        notification: Notification,
    },
    /// A notification a provider contributed through `callChannel.notify`
    /// (methods contract A.2): its declared name, written to the calling
    /// connection only.
    Message {
        jsonrpc: &'static str,
        method: String,
        params: serde_json::Map<String, Value>,
    },
}
impl Outbound {
    pub fn result(id: RequestId, result: Result<Reply, RpcError>) -> Self {
        match result {
            Ok(result) => Self::Success {
                jsonrpc: "2.0",
                id,
                result,
            },
            Err(error) => Self::Error {
                jsonrpc: "2.0",
                id: Some(id),
                error,
            },
        }
    }
    pub fn notice(notification: Notification) -> Self {
        Self::Notice {
            jsonrpc: "2.0",
            notification,
        }
    }
    /// A contributed notification, `{"jsonrpc":"2.0","method","params"}`.
    pub fn message(method: String, params: serde_json::Map<String, Value>) -> Self {
        Self::Message {
            jsonrpc: "2.0",
            method,
            params,
        }
    }
}

fn cursor<'de, D: serde::Deserializer<'de>>(deserializer: D) -> Result<u64, D::Error> {
    optional_cursor(deserializer).map(|value| value.expect("cursor parser returns a number"))
}

fn page_limit<'de, D: serde::Deserializer<'de>>(deserializer: D) -> Result<usize, D::Error> {
    let value = cursor(deserializer)?;
    if value == 0 {
        return Err(serde::de::Error::custom("Expected a positive page limit"));
    }
    usize::try_from(value).map_err(serde::de::Error::custom)
}

fn optional_page_limit<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<usize>, D::Error> {
    page_limit(deserializer).map(Some)
}

fn submission_id<'de, D: serde::Deserializer<'de>>(deserializer: D) -> Result<String, D::Error> {
    let value = String::deserialize(deserializer)?;
    uuid::Uuid::parse_str(&value).map_err(serde::de::Error::custom)?;
    Ok(value)
}

fn optional_submission_id<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<String>, D::Error> {
    submission_id(deserializer).map(Some)
}

fn optional_cursor<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<u64>, D::Error> {
    let number = serde_json::Number::deserialize(deserializer)?;
    let value = number
        .as_f64()
        .ok_or_else(|| serde::de::Error::custom("Expected cursor"))?;
    if value < 0.0 || value > JS_MAX_SAFE_INTEGER as f64 || value.fract() != 0.0 {
        return Err(serde::de::Error::custom(
            "Expected a nonnegative safe integer cursor",
        ));
    }
    Ok(Some(value as u64))
}

fn protocol_version<'de, D: serde::Deserializer<'de>>(deserializer: D) -> Result<u32, D::Error> {
    let number = serde_json::Number::deserialize(deserializer)?;
    let value = number
        .as_f64()
        .ok_or_else(|| serde::de::Error::custom("Expected protocol version"))?;
    if value < 0.0 || value > u32::MAX as f64 || value.fract() != 0.0 {
        return Err(serde::de::Error::custom(
            "Expected an integer protocol version",
        ));
    }
    Ok(value as u32)
}

pub(crate) fn optional_worktree<'de, D>(deserializer: D) -> Result<Option<CreateWorktree>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let fields = serde_json::Map::<String, serde_json::Value>::deserialize(deserializer)?;
    CreateWorktree::deserialize(serde_json::Value::Object(fields))
        .map(Some)
        .map_err(serde::de::Error::custom)
}

pub(crate) fn optional_non_null<'de, D, T>(deserializer: D) -> Result<Option<T>, D::Error>
where
    D: serde::Deserializer<'de>,
    T: Deserialize<'de>,
{
    T::deserialize(deserializer).map(Some)
}
