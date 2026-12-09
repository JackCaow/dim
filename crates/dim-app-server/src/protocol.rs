use dim_agent_capabilities::methods::{RpcError, params};
use dim_agent_runtime::{ModelId, PermissionPolicy};
pub use dim_agent_types::{ClearPreference, ModelPreferenceUpdate, PreferenceUpdate};
use dim_agent_types::{InputMode, JS_MAX_SAFE_INTEGER, JsonObject, UserInput, v1};
use serde::{Deserialize, Serialize};
use serde_json::Value;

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
    Contributed { method: String, params: Value },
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
    HistoryDisplay(History, DisplayOptions),
    HistoryDetail(HistoryDetail),
    Keys(Keys),
    Stop(Stop),
    Idle(Idle),
    Close(SessionId),
    Delete(Delete),
    Fork(Fork),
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
    pub(crate) fn is_web_entry(&self) -> bool {
        matches!(
            self,
            Self::WebOpen(_) | Self::WebToggle(_) | Self::WebDisable | Self::WebStatus
        )
    }
    pub(crate) fn defaults_to_the_default_branch(&self) -> bool {
        matches!(self, Self::Submit(..) | Self::Stop(_) | Self::Idle(_))
    }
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

pub const BRANCH_CREATE_TITLE_FEATURE: &str = "session.branch_create.title";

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

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct McpAppWidget {
    pub session_id: String,
    pub tool: String,
}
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
    #[serde(skip_serializing_if = "Option::is_none")]
    pub auto_compact_window_elevation: Option<crate::provider::AutoCompactWindowElevation>,
}
#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ModelGetResult {
    pub branch_id: String,
    pub through: u64,
    pub configuration: Option<ModelConfigurationView>,
}
#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ModelConfigurationView {
    pub model: ModelId,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub catalog_provider_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub capability_snapshot: Option<Box<dim_agent_types::ModelCapabilitySnapshot>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub model_preferences: Option<dim_agent_types::ModelPreferences>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub auto_compact_window: Option<u64>,
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub auto_compact_window_explicit: bool,
}
#[derive(Debug, Serialize)]
pub struct SessionMethodsResult {
    pub methods: Vec<dim_agent_capabilities::methods::MethodListed>,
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
    #[serde(default)]
    pub features: Vec<String>,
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
#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct CreateWorktree {
    #[serde(default, deserialize_with = "optional_non_null")]
    pub base: Option<String>,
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
    #[serde(default, deserialize_with = "optional_non_null")]
    pub interactive: Option<bool>,
    #[serde(default, deserialize_with = "optional_non_null")]
    pub origin: Option<SessionOrigin>,
    #[serde(default, deserialize_with = "optional_non_null")]
    pub language: Option<dim_agent_runtime::ReplyLanguage>,
    #[serde(default, deserialize_with = "optional_non_null")]
    pub tool_mode: Option<dim_agent_runtime::ToolMode>,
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
    #[serde(default, deserialize_with = "optional_non_null")]
    pub session_ids: Option<SessionIds>,
    #[serde(default)]
    pub with_preview: bool,
    #[serde(default)]
    pub with_internal: bool,
    #[serde(default)]
    pub with_acp_sessions: bool,
    #[serde(default)]
    pub with_acp_history: bool,
    #[serde(default)]
    pub with_automation_sessions: bool,
    #[serde(default)]
    pub include_closed: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SessionIds {
    ids: std::collections::BTreeSet<String>,
    submitted: usize,
}

pub const CATALOG_SESSION_IDS_MAX: usize = 200;

impl SessionIds {
    pub(crate) fn into_vec(self) -> Vec<String> {
        self.ids.into_iter().collect()
    }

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

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Workspaces(std::collections::BTreeSet<String>);

impl Workspaces {
    pub(crate) fn into_vec(self) -> Vec<String> {
        self.0.into_iter().collect()
    }
}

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

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Delete {
    pub session_id: String,
    #[serde(default)]
    pub require_inactive: bool,
}
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Fork {
    pub session_id: String,
    #[serde(deserialize_with = "cursor")]
    pub at: u64,
    #[serde(default, deserialize_with = "optional_non_null")]
    pub expected_config: Option<dim_agent_types::SessionConfigExpectation>,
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
    #[serde(default, deserialize_with = "optional_non_null")]
    pub web_search: Option<bool>,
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
    #[serde(default)]
    pub latest_turn: bool,
    #[serde(default, deserialize_with = "optional_cursor")]
    pub before: Option<u64>,
}

#[derive(Debug, Default, Clone, Copy)]
pub struct DisplayOptions {
    pub mobile: bool,
    pub tail: bool,
    pub transcript: bool,
    pub entries: Option<u32>,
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

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct BranchEnd {
    pub session_id: String,
    pub branch_id: String,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct BranchSetDefault {
    pub session_id: String,
    pub branch_id: String,
}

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
    #[serde(default, deserialize_with = "optional_non_null")]
    pub title: Option<String>,
}

const BUILTIN_METHODS: [&str; 49] = [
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

pub(crate) fn builtin_methods() -> impl Iterator<Item = &'static str> {
    BUILTIN_METHODS.into_iter().chain(LOCAL_EXECUTION_METHODS)
}

pub(crate) fn is_builtin_method(method: &str) -> bool {
    builtin_methods().any(|builtin| builtin == method)
}

pub(crate) fn is_builtin_notification(name: &str) -> bool {
    BUILTIN_NOTIFICATIONS.contains(&name)
}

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
                        web_search: None,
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
                let entries = value
                    .as_object_mut()
                    .and_then(|object| object.remove("entries"))
                    .map(params::<u32>)
                    .transpose()?;
                Call::HistoryDisplay(
                    params(value)?,
                    DisplayOptions {
                        mobile: false,
                        tail,
                        transcript,
                        entries,
                    },
                )
            }
            "session.history.mobile" => Call::HistoryDisplay(
                params(raw_params)?,
                DisplayOptions {
                    mobile: true,
                    tail: true,
                    transcript: true,
                    entries: None,
                },
            ),
            "session.history.detail" => Call::HistoryDetail(params(raw_params)?),
            "session.keys" => Call::Keys(params(raw_params)?),
            "session.stop" => Call::Stop(params(raw_params)?),
            "session.idle" => Call::Idle(params(raw_params)?),
            "session.close" => Call::Close(params(raw_params)?),
            "session.delete" => Call::Delete(params(raw_params)?),
            "session.fork" => Call::Fork(params(raw_params)?),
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
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct UiAttach {
    pub session_id: String,
    pub kind: String,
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
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct UiOpen {
    pub session_id: String,
    pub kind: String,
    pub peer: String,
    pub address: String,
    #[serde(default, deserialize_with = "optional_non_null")]
    pub replace: Option<String>,
    #[serde(default, deserialize_with = "optional_non_null")]
    pub expected_generation: Option<u64>,
}
#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct UiOpened {
    pub ui_id: String,
    pub generation: u64,
    pub token: String,
}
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
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct UiReplace {
    pub ui_id: String,
    pub session_id: String,
    pub kind: String,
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
    pub state: &'static str,
}
#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct UiStatusResult {
    pub instances: Vec<UiInstance>,
    pub web_connections: usize,
}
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
    #[serde(skip_serializing_if = "Option::is_none")]
    pub model_preferences: Option<dim_agent_types::ModelPreferences>,
    pub sequence: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub worktree: Option<crate::worktrees::CreatedWorktreeReply>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub auto_compact_window_elevation: Option<crate::provider::AutoCompactWindowElevation>,
}
#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ForkResult {
    pub session_id: String,
    pub sequence: u64,
}
#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct DeleteResult {
    pub deleted: bool,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum SessionOrigin {
    Client,
    Acp,
    Internal,
    Unknown,
    Automation,
}
impl SessionOrigin {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Client => "client",
            Self::Acp => "acp",
            Self::Internal => "internal",
            Self::Unknown => "unknown",
            Self::Automation => "automation",
        }
    }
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
    #[serde(skip_serializing_if = "Option::is_none")]
    pub origin: Option<SessionOrigin>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub parent_session_id: Option<String>,
    #[serde(flatten)]
    pub title: Option<crate::storage::TitleFields>,
}
#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct BranchCursor {
    pub branch_id: String,
    pub sequence: u64,
}
#[derive(Debug)]
pub struct SessionRecord {
    pub info: SessionInfo,
    pub default_branch: BranchCursor,
    pub turn_id: Option<String>,
}
#[derive(Debug, Serialize)]
pub struct AttachResult {
    #[serde(flatten)]
    pub session: SessionInfo,
    #[serde(rename = "defaultBranch")]
    pub default_branch: BranchCursor,
    #[serde(rename = "turnId", skip_serializing_if = "Option::is_none")]
    pub turn_id: Option<String>,
    #[serde(rename = "catalogProviderId", skip_serializing_if = "Option::is_none")]
    pub catalog_provider_id: Option<String>,
    #[serde(rename = "capabilitySnapshot", skip_serializing_if = "Option::is_none")]
    pub capability_snapshot: Option<Box<dim_agent_types::ModelCapabilitySnapshot>>,
    #[serde(rename = "modelPreferences", skip_serializing_if = "Option::is_none")]
    pub model_preferences: Option<dim_agent_types::ModelPreferences>,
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

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct BranchSummary {
    pub default_branch_id: String,
    pub branch_count: u64,
    pub open_branch_count: u64,
    pub has_branches: bool,
}

impl BranchSummary {
    pub(crate) fn from_directory(directory: &dim_agent_runtime::BranchDirectory) -> Self {
        let branch_count = directory.lines.len() as u64;
        let open_branch_count = directory
            .lines
            .iter()
            .filter(|entry| entry.state == dim_agent_runtime::BranchDirectoryState::Open)
            .count() as u64;
        Self {
            default_branch_id: directory.default.clone(),
            branch_count,
            open_branch_count,
            has_branches: branch_count > 1,
        }
    }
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
    pub closed: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub source_cwd: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub branches: Option<BranchSummary>,
}
#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ActiveSession {
    pub session_id: String,
    pub cwd: String,
    pub title: Option<String>,
    pub running: bool,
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
    pub event: crate::tree_protocol::ProductEvent,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub warnings: Vec<dim_agent_types::SubmitWarning>,
}
#[derive(Debug, Serialize)]
#[serde(tag = "status", rename_all = "lowercase")]
pub enum InputLookupResult {
    Accepted {
        event: crate::tree_protocol::ProductEvent,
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
    Deleted(DeleteResult),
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
#[derive(Debug, Serialize)]
pub struct ProgressNotice {
    pub id: RequestId,
    pub method: String,
    pub data: Value,
}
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
