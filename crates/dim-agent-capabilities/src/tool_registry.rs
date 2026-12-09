use crate::host::*;
use dim_agent_runtime::{
    AgentError, CAPABILITY_RELOADING, Names, Registration, Registrations, SessionConfig,
    SessionLifecycle, SessionScope,
};
use dim_agent_types::*;
use rutis::host::{
    BoxFuture, CallError, CtxHost, DynPlugin, Effect, ErrorKind, InstanceId, Key, TypeKey,
};
use rutis::{Ctx, Error, Event};
use std::{
    collections::{BTreeMap, HashMap, HashSet},
    sync::{
        Arc, Mutex, Weak,
        atomic::{AtomicU64, Ordering},
    },
};
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;

#[derive(serde::Serialize, serde::Deserialize)]
pub struct ToolProviderChanged {
    #[serde(skip)]
    pub name: String,
}
impl Event for ToolProviderChanged {
    const NAME: &'static str = "";
    type Value = ();
    fn name(&self) -> &str {
        &self.name
    }
}

pub fn tool_provider_changes(session: InstanceId) -> String {
    format!("dim/tools/{session}/provider-changed")
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum ToolConcurrency {
    Concurrent,
    Exclusive,
}

#[derive(Clone, Default)]
pub struct ToolCallPublication(watch::Sender<Option<BatchPosition>>);

#[derive(Clone)]
struct BatchPosition {
    sequence: u64,
    timeline: dim_agent_runtime::Timeline,
}

impl ToolCallPublication {
    pub(crate) fn assign(&self, timeline: &dim_agent_runtime::Timeline, sequence: u64) {
        let previous = self.0.send_replace(Some(BatchPosition {
            sequence,
            timeline: timeline.clone(),
        }));
        assert!(previous.is_none(), "a batch is assigned once");
    }

    pub fn is_published(&self) -> bool {
        self.0
            .borrow()
            .as_ref()
            .is_some_and(|batch| batch.timeline.publication_state().published >= batch.sequence)
    }

    pub async fn published(&self) -> bool {
        let mut assigned = self.0.subscribe();
        let batch = match assigned.wait_for(Option::is_some).await {
            Ok(position) => position.clone().expect("assigned batch"),
            Err(_) => return false,
        };
        batch.timeline.published(batch.sequence).await.is_ok()
    }
}

#[derive(Clone, Default)]
pub struct McpBindingOwner(Arc<Mutex<Option<crate::methods::Caller>>>);
impl McpBindingOwner {
    pub fn adopt(&self, caller: &crate::methods::Caller) {
        let mut owner = self.0.lock().unwrap();
        if owner.as_ref().is_none_or(|caller| caller.is_closed()) {
            *owner = Some(caller.clone());
        }
    }
    pub fn resolve(&self, recipient: &str) -> McpToolOwner {
        let owner = self.0.lock().unwrap();
        match owner.as_ref() {
            None => McpToolOwner::Unknown,
            Some(caller) if caller.is_closed() => McpToolOwner::Unknown,
            Some(caller) if caller.id() == recipient => McpToolOwner::Own,
            Some(_) => McpToolOwner::Other,
        }
    }
}

#[derive(Clone)]
pub struct McpToolProvenance {
    pub origin: McpToolOrigin,
    pub owner: Option<McpBindingOwner>,
}

pub trait ToolHandler: Send + Sync + 'static {
    fn resolve_write(&self, call: ToolCall, _: CancellationToken) -> HostFuture<'_, ToolCall> {
        Box::pin(async move { Ok(call) })
    }
    fn risk(&self, _: &ToolCall) -> Option<&'static str> {
        None
    }
    fn mcp_origin(&self) -> Option<McpToolOrigin> {
        None
    }
    fn mcp_owner(&self) -> Option<McpBindingOwner> {
        None
    }
    fn concurrency(&self, _: &ToolCall) -> ToolConcurrency {
        ToolConcurrency::Exclusive
    }
    fn claim(&self, _: &ToolCall, _: &ToolExecutionContext) -> Option<Box<dyn ToolClaim>> {
        None
    }
    fn claim_in_batch(
        &self,
        call: &ToolCall,
        context: &ToolExecutionContext,
        _: &ToolCallPublication,
    ) -> Option<Box<dyn ToolClaim>> {
        self.claim(call, context)
    }
    fn execute_in_batch(
        &self,
        call: ToolCall,
        context: ToolExecutionContext,
        cancel: CancellationToken,
        _: Option<ToolCallPublication>,
    ) -> HostFuture<'_, ToolResult> {
        self.execute(call, context, cancel)
    }
    fn execute(
        &self,
        call: ToolCall,
        context: ToolExecutionContext,
        cancel: CancellationToken,
    ) -> HostFuture<'_, ToolResult>;
}

pub trait ToolClaim: Send + Sync {
    fn dispatch(
        self: Box<Self>,
        call: ToolCall,
        context: ToolExecutionContext,
        cancel: CancellationToken,
    ) -> HostFuture<'static, ToolResult>;
}
pub struct ToolContribution {
    pub definition: ToolDefinition,
    pub handler: Arc<dyn ToolHandler>,
}

pub trait ToolProvider: Send + Sync + 'static {
    fn sets(&self) -> Vec<Arc<ToolSourceSet>>;
}

pub struct ToolSourceSet {
    pub key: String,
    pub version: String,
    pub tools: Vec<Arc<ToolContribution>>,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize, thiserror::Error)]
#[serde(tag = "code", rename_all = "snake_case")]
pub enum ToolSourcesObserveError {
    #[error("{message}")]
    Callback {
        message: String,
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "causeCode")]
        cause_code: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "causeData")]
        cause_data: Option<serde_json::Value>,
    },
}

impl From<CallError> for ToolSourcesObserveError {
    fn from(error: CallError) -> Self {
        if let Some(remote) = error
            .raw()
            .and_then(|raw| raw.downcast_ref::<rutis_bridge::session::Error>())
        {
            return match remote {
                rutis_bridge::session::Error::Remote { message, .. } => Self::Callback {
                    message: message.clone(),
                    cause_code: remote.code().map(str::to_owned),
                    cause_data: remote.data(),
                },
                other => Self::Callback {
                    message: other.to_string(),
                    cause_code: other.code().map(str::to_owned),
                    cause_data: other.data(),
                },
            };
        }
        Self::Callback {
            message: error.to_string(),
            cause_code: None,
            cause_data: None,
        }
    }
}

pub struct ToolSourcesView {
    state: watch::Receiver<ToolSourcesState>,
    generation: CancellationToken,
}

#[rutis::service]
impl ToolSourcesView {
    pub fn get(&self) -> ToolSourcesState {
        self.state.borrow().clone()
    }

    pub async fn observe(
        &self,
        ctx: &Ctx,
        notify: impl Fn(ToolSourcesState) -> BoxFuture<'static, Result<(), ToolSourcesObserveError>>
        + Send
        + Sync
        + 'static,
    ) -> Result<(), ToolSourcesObserveError> {
        let caller_cancel = ctx.cancellation_token();
        let mut state = self.state.clone();
        loop {
            if self.generation.is_cancelled() || caller_cancel.is_cancelled() {
                return Ok(());
            }
            let snapshot = state.borrow_and_update().clone();
            let delivery = notify(snapshot);
            tokio::select! {
                biased;
                _ = self.generation.cancelled() => return Ok(()),
                _ = caller_cancel.cancelled() => return Ok(()),
                result = delivery => result?,
            }
            tokio::select! {
                biased;
                _ = self.generation.cancelled() => return Ok(()),
                _ = caller_cancel.cancelled() => return Ok(()),
                changed = state.changed() => {
                    if changed.is_err() {
                        return Ok(());
                    }
                }
            }
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct ToolSourcesState(pub BTreeMap<String, ToolSourceStatus>);
#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct ToolSourceStatus {
    pub adopted: Option<String>,
    pub rejected: Option<ToolSourceRejection>,
}
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct ToolSourceRejection {
    pub version: String,
    pub reason: String,
}

pub type AdoptionId = String;

#[derive(Clone, Default)]
pub struct ToolCancelled(CancellationToken);

impl ToolCancelled {
    pub fn new(token: CancellationToken) -> Self {
        Self(token)
    }

    pub fn is_cancelled(&self) -> bool {
        self.0.is_cancelled()
    }

    pub async fn cancelled(&self) {
        self.0.cancelled().await
    }
}

impl serde::Serialize for ToolCancelled {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let token = self.0.clone();
        rutis_bridge::session::Dynamic(rutis_bridge::session::Value::future(async move {
            token.cancelled().await;
            Ok(rutis_bridge::session::Value::Undefined)
        }))
        .serialize(serializer)
    }
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ForeignToolCall {
    pub session_id: String,
    pub branch_id: String,
    pub turn_id: String,
    pub call_id: String,
    pub arguments: JsonObject,
    pub config: SessionConfig,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize, thiserror::Error)]
#[serde(tag = "code", rename_all = "snake_case")]
pub enum ToolCallbackError {
    #[error("{message}")]
    Failed {
        message: String,
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "causeCode")]
        cause_code: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "causeData")]
        cause_data: Option<serde_json::Value>,
    },
}

impl From<CallError> for ToolCallbackError {
    fn from(error: CallError) -> Self {
        if let Some(remote) = error
            .raw()
            .and_then(|raw| raw.downcast_ref::<rutis_bridge::session::Error>())
        {
            return match remote {
                rutis_bridge::session::Error::Remote { message, .. } => Self::Failed {
                    message: message.clone(),
                    cause_code: remote.code().map(str::to_owned),
                    cause_data: remote.data(),
                },
                other if other.code() == Some("bad-value") => Self::Failed {
                    message: format!("invalid tool result: {other}"),
                    cause_code: Some("bad-value".into()),
                    cause_data: other.data(),
                },
                other => Self::Failed {
                    message: other.to_string(),
                    cause_code: other.code().map(str::to_owned),
                    cause_data: other.data(),
                },
            };
        }
        Self::Failed {
            message: error.to_string(),
            cause_code: None,
            cause_data: None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize, thiserror::Error)]
#[serde(tag = "code", rename_all = "snake_case")]
pub enum ToolError {
    #[error("{message}")]
    Invalid { message: String },
    #[error("{message}")]
    Duplicate { message: String },
    #[error("{message}")]
    Unavailable { message: String },
    #[error("{message}")]
    Reloading { message: String },
    #[error("{message}")]
    Cancelled { message: String },
    #[error("{message}")]
    ExecutionFailed {
        message: String,
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "causeCode")]
        cause_code: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "causeData")]
        cause_data: Option<serde_json::Value>,
    },
    #[error("{message}")]
    Closed { message: String },
}

impl ToolError {
    pub(crate) fn into_host_error(self) -> HostError {
        match self {
            Self::Reloading { .. } => HostError::Cancelled(CAPABILITY_RELOADING.into()),
            Self::Cancelled { message } => HostError::Cancelled(message),
            Self::Closed { message } => HostError::classified(HostErrorKind::OwnerClosed, message),
            other => HostError::failed(other.to_string()),
        }
    }
}

#[derive(Debug, Clone, Default, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ToolRegistrationOptions {
    #[serde(default)]
    pub concurrency: Option<ToolConcurrency>,
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Declarations {
    pub tools: Vec<ToolDefinition>,
    pub sources: Vec<ToolSourceVersion>,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Adoption {
    pub adoption: AdoptionId,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Released {
    pub released: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Claimed {
    pub claimed: Vec<String>,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RunCall {
    pub adoption: AdoptionId,
    pub call: ToolCall,
    pub caller: ToolExecutionContext,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ResolveWrite {
    pub adoption: AdoptionId,
    pub call: ToolCall,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ClaimCalls {
    pub adoption: AdoptionId,
    pub calls: Vec<ToolCall>,
    pub context: ToolExecutionContext,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ReleaseClaims {
    pub branch_id: String,
    pub request_id: String,
    pub call_ids: Vec<String>,
}

pub(crate) struct ToolAdmissionInfo {
    pub(crate) risk: Option<String>,
    pub(crate) mcp_origin: Option<McpToolOrigin>,
    pub(crate) mcp_owner: Option<McpBindingOwner>,
}

type ToolExecuteCallback = Arc<
    dyn Fn(
            ForeignToolCall,
            ToolCancelled,
        ) -> BoxFuture<'static, Result<ToolResult, ToolCallbackError>>
        + Send
        + Sync,
>;

#[derive(Default)]
struct Sources {
    current: BTreeMap<String, Arc<ToolSourceSet>>,
    replaced: HashMap<(String, String), Weak<ToolSourceSet>>,
    held: HashSet<(String, String)>,
}

const CONTRIBUTED: &str = "#contributed";

struct Offered {
    registration: Arc<Registration<Arc<ToolContribution>>>,
    set: Arc<ToolSourceSet>,
}

struct EffectCleanup {
    handle: tokio::runtime::Handle,
    disposer: rutis::Disposer,
}

impl EffectCleanup {
    fn dispose(self) {
        self.handle.spawn(self.disposer.dispose());
    }
}

struct AdoptionRecord {
    tools: HashMap<String, Arc<ToolContribution>>,
    sets: Vec<Arc<ToolSourceSet>>,
    cleanup: EffectCleanup,
}

type ClaimKey = (String, String, String);

struct ClaimEntry {
    seq: u64,
    claim: Box<dyn ToolClaim>,
    cleanup: EffectCleanup,
}

enum RunDispatch {
    Bare,
    InBatch(Option<ToolCallPublication>),
}

pub struct ToolRegistry {
    host: Vec<Arc<ToolContribution>>,
    configured: Option<Vec<String>>,
    excluded: HashSet<String>,
    tools: Arc<Registrations<Arc<ToolContribution>>>,
    providers: Arc<Registrations<Arc<dyn ToolProvider>>>,
    offered: Mutex<HashMap<String, Offered>>,
    missing: Mutex<HashSet<String>>,
    mode: Mutex<ToolMode>,
    session_id: String,
    config: Arc<SessionConfig>,
    refreshing: Mutex<()>,
    sources: Mutex<Sources>,
    state: watch::Sender<ToolSourcesState>,
    adoptions: Arc<Mutex<HashMap<AdoptionId, AdoptionRecord>>>,
    claims: Arc<Mutex<HashMap<ClaimKey, ClaimEntry>>>,
    claim_seq: AtomicU64,
    closed: CancellationToken,
}

#[cfg(test)]
impl ToolRegistry {
    pub(crate) fn empty_for_test() -> Self {
        Self {
            host: Vec::new(),
            configured: None,
            excluded: HashSet::new(),
            tools: Arc::default(),
            providers: Arc::default(),
            offered: Mutex::default(),
            missing: Mutex::default(),
            mode: Mutex::new(ToolMode::Normal),
            session_id: "test".into(),
            config: Arc::new(SessionConfig::default()),
            refreshing: Mutex::default(),
            sources: Mutex::default(),
            state: watch::Sender::new(ToolSourcesState::default()),
            adoptions: Arc::default(),
            claims: Arc::default(),
            claim_seq: AtomicU64::new(0),
            closed: CancellationToken::new(),
        }
    }
}

#[rutis::service(name = "toolRegistry")]
impl ToolRegistry {
    pub fn register(
        &self,
        ctx: &Ctx,
        declaration: ToolDefinition,
        execute: impl Fn(
            ForeignToolCall,
            ToolCancelled,
        ) -> BoxFuture<'static, Result<ToolResult, ToolCallbackError>>
        + Send
        + Sync
        + 'static,
        options: Option<ToolRegistrationOptions>,
    ) -> Result<(), ToolError> {
        if self.closed.is_cancelled() {
            return Err(ToolError::Closed {
                message: "toolRegistry is closed".into(),
            });
        }
        if declaration.risk.as_ref().is_none_or(|risk| risk.is_empty()) {
            return Err(ToolError::Invalid {
                message: format!("tool {} must declare its risk", declaration.name),
            });
        }
        let concurrency = options
            .and_then(|options| options.concurrency)
            .unwrap_or(ToolConcurrency::Exclusive);
        self.insert_tool(
            ctx,
            ToolContribution {
                definition: declaration,
                handler: Arc::new(CallbackTool {
                    execute: Arc::new(execute),
                    generation: ctx.cancellation_token(),
                    session_id: self.session_id.clone(),
                    config: self.config.clone(),
                    concurrency,
                }),
            },
        )
    }

    pub fn declarations(&self) -> Declarations {
        let (tools, sets) = self.snapshot();
        Declarations {
            tools,
            sources: sets
                .iter()
                .map(|set| ToolSourceVersion {
                    key: set.key.clone(),
                    version: set.version.clone(),
                })
                .collect(),
        }
    }

    pub fn sources(&self) -> ToolSourcesState {
        self.state.borrow().clone()
    }

    pub fn visible_declarations(&self) -> Vec<ToolDefinition> {
        let declared = self.snapshot().0;
        project(self.effective_of(&declared), &declared).0
    }

    pub fn delegated_declarations(&self) -> Vec<ToolDefinition> {
        let declared = self.snapshot().0;
        project(self.mode(), &declared).1
    }

    pub fn mode(&self) -> ToolMode {
        *self.mode.lock().unwrap()
    }

    pub fn effective_mode(&self) -> ToolMode {
        let mode = self.mode();
        let Some(entry) = mode.entry_tool() else {
            return ToolMode::Normal;
        };
        let mounted =
            self.mounts(entry) && (self.is_host(entry) || self.tools.get(entry).is_some());
        if mounted {
            return mode;
        }
        let provided = !self.excluded.contains(entry)
            && self.sources.lock().unwrap().current.values().any(|set| {
                !is_contributed(&set.key)
                    && set.tools.iter().any(|tool| tool.definition.name == entry)
            });
        if provided { mode } else { ToolMode::Normal }
    }

    pub fn set_mode(&self, mode: ToolMode) -> Result<(), ToolError> {
        if self.closed.is_cancelled() {
            return Err(ToolError::Closed {
                message: "toolRegistry is closed".into(),
            });
        }
        *self.mode.lock().unwrap() = mode;
        Ok(())
    }

    pub fn adopt(
        &self,
        ctx: &Ctx,
        tools: Vec<ToolDefinition>,
        sources: Vec<ToolSourceVersion>,
    ) -> Result<Adoption, ToolError> {
        if self.closed.is_cancelled() {
            return Err(ToolError::Closed {
                message: "toolRegistry is closed".into(),
            });
        }
        let mut sets = Vec::with_capacity(sources.len());
        for source in &sources {
            let set = self
                .source_set(&source.key, &source.version)
                .ok_or_else(|| ToolError::Unavailable {
                    message: format!(
                        "tool source {}@{} is unavailable",
                        source.key, source.version
                    ),
                })?;
            sets.push(set);
        }
        let mut handlers = HashMap::with_capacity(tools.len());
        for definition in &tools {
            let handler = self
                .fixed_tool(&definition.name)
                .filter(|candidate| candidate.definition == *definition)
                .or_else(|| {
                    sets.iter()
                        .flat_map(|set| set.tools.iter())
                        .find(|candidate| candidate.definition == *definition)
                        .cloned()
                })
                .ok_or_else(|| ToolError::Invalid {
                    message: format!("tool {} has no handler", definition.name),
                })?;
            handlers.insert(definition.name.clone(), handler);
        }
        let id = uuid::Uuid::new_v4().to_string();
        let adoptions = Arc::downgrade(&self.adoptions);
        let remove_id = id.clone();
        let disposer = ctx
            .effect(move || async move {
                if let Some(adoptions) = adoptions.upgrade() {
                    let removed = adoptions.lock().unwrap().remove(&remove_id);
                    drop(removed);
                }
                Ok(())
            })
            .map_err(|error| ToolError::Closed {
                message: error.to_string(),
            })?;
        let cleanup = EffectCleanup {
            handle: ctx.handle().clone(),
            disposer,
        };
        let mut adoptions = self.adoptions.lock().unwrap();
        if self.closed.is_cancelled() {
            drop(adoptions);
            cleanup.dispose();
            return Err(ToolError::Closed {
                message: "toolRegistry is closed".into(),
            });
        }
        adoptions.insert(
            id.clone(),
            AdoptionRecord {
                tools: handlers,
                sets,
                cleanup,
            },
        );
        drop(adoptions);
        Ok(Adoption { adoption: id })
    }

    pub fn release(&self, adoption: AdoptionId) -> Released {
        let removed = self.adoptions.lock().unwrap().remove(&adoption);
        let released = removed.is_some();
        if let Some(record) = removed {
            record.cleanup.dispose();
        }
        Released { released }
    }

    pub async fn run(
        &self,
        request: RunCall,
        cancelled: CancelledFn,
    ) -> Result<ToolResult, ToolError> {
        self.run_inner(request, cancelled, RunDispatch::Bare).await
    }

    pub async fn resolve_write(
        &self,
        request: ResolveWrite,
        cancelled: CancelledFn,
    ) -> Result<ToolCall, ToolError> {
        if self.closed.is_cancelled() {
            return Err(ToolError::Closed {
                message: "toolRegistry is closed".into(),
            });
        }
        let handler = self.adopted(&request.adoption, &request.call.name)?;
        let cancel = self.closed.child_token();
        let _finish = cancel.clone().drop_guard();
        let task_cancel = cancel.clone();
        call_until_cancelled(cancelled, cancel.clone(), async move {
            handler
                .handler
                .resolve_write(request.call, task_cancel)
                .await
        })
        .await
        .map_err(tool_failure)
    }

    pub fn ordering(
        &self,
        adoption: AdoptionId,
        call: ToolCall,
    ) -> Result<ToolConcurrency, ToolError> {
        let handler = self.adopted(&adoption, &call.name)?;
        Ok(handler.handler.concurrency(&call))
    }

    pub fn claim(&self, ctx: &Ctx, request: ClaimCalls) -> Result<Claimed, ToolError> {
        self.claim_inner(ctx, request, &ToolCallPublication::default())
    }

    pub fn release_claims(&self, request: ReleaseClaims) {
        let dropped = {
            let mut claims = self.claims.lock().unwrap();
            request
                .call_ids
                .into_iter()
                .filter_map(|call_id| {
                    claims.remove(&(
                        request.branch_id.clone(),
                        request.request_id.clone(),
                        call_id,
                    ))
                })
                .collect::<Vec<_>>()
        };
        for entry in dropped {
            entry.cleanup.dispose();
        }
    }
}

impl ToolRegistry {
    pub fn register_contribution(
        registry: &Self,
        ctx: &Ctx,
        tool: ToolContribution,
    ) -> Result<(), Error> {
        registry
            .insert_tool(ctx, tool)
            .map_err(|error| match error {
                ToolError::Invalid { message } | ToolError::Duplicate { message } => {
                    AgentError::InvalidInput(message).into()
                }
                other => Error::msg(other.to_string()),
            })
    }

    pub fn register_source(
        registry: &Self,
        ctx: &Ctx,
        name: impl Into<String>,
        source: Arc<dyn ToolProvider>,
    ) -> Result<(), Error> {
        if registry.closed.is_cancelled() {
            return Err(AgentError::Closed("toolRegistry".into()).into());
        }
        let name = name.into();
        if !valid_tool_name(&name) {
            return Err(invalid(format!(
                "tool source name {name} must match [A-Za-z0-9_-]{{1,64}}"
            )));
        }
        registry.providers.register(ctx, name, source).map(|_| ())
    }

    pub(crate) fn owners_of(
        registry: &Self,
        name: &str,
    ) -> Option<(ToolDefinition, Vec<(String, String)>)> {
        registry.refresh();
        let sources = registry.sources.lock().unwrap();
        let declared = registry.declared(&sources);
        let definition = declared.iter().find(|tool| tool.name == name)?.clone();
        let owners = crate::mcp_names::identity(&definition)
            .map(|(server, original)| {
                sources
                    .current
                    .values()
                    .flat_map(|set| {
                        set.tools
                            .iter()
                            .filter(|tool| {
                                crate::mcp_names::identity(&tool.definition)
                                    == Some((server, original))
                            })
                            .map(|tool| (set.key.clone(), tool.definition.name.clone()))
                    })
                    .collect()
            })
            .unwrap_or_default();
        Some((definition, owners))
    }

    pub(crate) fn source_of(registry: &Self, name: &str) -> Option<String> {
        registry
            .sources
            .lock()
            .unwrap()
            .current
            .values()
            .find(|set| set.tools.iter().any(|tool| tool.definition.name == name))
            .map(|set| set.key.clone())
    }

    pub(crate) fn adoption_source_tools(
        registry: &Self,
        adoption: &str,
    ) -> Vec<(String, ToolDefinition)> {
        let adoptions = registry.adoptions.lock().unwrap();
        let Some(record) = adoptions.get(adoption) else {
            return Vec::new();
        };
        record
            .sets
            .iter()
            .flat_map(|set| {
                set.tools
                    .iter()
                    .map(|tool| (set.key.clone(), tool.definition.clone()))
            })
            .collect()
    }

    pub(crate) fn admission_info(
        registry: &Self,
        adoption: &str,
        call: &ToolCall,
    ) -> Result<ToolAdmissionInfo, ToolError> {
        let handler = registry.adopted(adoption, &call.name)?;
        Ok(ToolAdmissionInfo {
            risk: handler
                .handler
                .risk(call)
                .map(str::to_owned)
                .or_else(|| handler.definition.risk.clone()),
            mcp_origin: handler.handler.mcp_origin(),
            mcp_owner: handler.handler.mcp_owner(),
        })
    }

    pub(crate) fn claim_in_batch(
        registry: &Self,
        ctx: &Ctx,
        request: ClaimCalls,
        publication: &ToolCallPublication,
    ) -> Result<Claimed, ToolError> {
        registry.claim_inner(ctx, request, publication)
    }

    pub(crate) async fn run_in_batch(
        registry: &Self,
        request: RunCall,
        cancelled: CancelledFn,
        publication: Option<ToolCallPublication>,
    ) -> Result<ToolResult, ToolError> {
        registry
            .run_inner(request, cancelled, RunDispatch::InBatch(publication))
            .await
    }

    fn insert_tool(&self, ctx: &Ctx, tool: ToolContribution) -> Result<(), ToolError> {
        if self.closed.is_cancelled() {
            return Err(ToolError::Closed {
                message: "toolRegistry is closed".into(),
            });
        }
        let name = tool.definition.name.clone();
        if !valid_tool_name(&name) {
            return Err(ToolError::Invalid {
                message: format!("invalid tool name {name}"),
            });
        }
        if self.is_host(&name) {
            return Err(ToolError::Invalid {
                message: format!("tool {name} is a host tool"),
            });
        }
        if let Some(metadata) = tool.definition.metadata.as_ref() {
            let mut declared = Vec::new();
            if metadata.mcp_server_id.is_some() {
                declared.push("mcpServerId");
            }
            if metadata.mcp_original_tool_name.is_some() {
                declared.push("mcpOriginalToolName");
            }
            if !declared.is_empty() {
                return Err(ToolError::Invalid {
                    message: format!(
                        "tool {name} declares {}; MCP identity is supplied by the host's MCP session",
                        declared.join(" and ")
                    ),
                });
            }
        }
        self.tools
            .register(ctx, name, Arc::new(tool))
            .map(|_| ())
            .map_err(|error| match error.kind() {
                Some(ErrorKind::PluginFailed(_)) => ToolError::Duplicate {
                    message: error.to_string(),
                },
                _ => ToolError::Closed {
                    message: error.to_string(),
                },
            })
    }

    fn claim_inner(
        &self,
        ctx: &Ctx,
        request: ClaimCalls,
        publication: &ToolCallPublication,
    ) -> Result<Claimed, ToolError> {
        if self.closed.is_cancelled() {
            return Err(ToolError::Closed {
                message: "toolRegistry is closed".into(),
            });
        }
        let resolved: Vec<(&ToolCall, Arc<ToolContribution>)> = request
            .calls
            .iter()
            .map(|call| {
                self.adopted(&request.adoption, &call.name)
                    .map(|handler| (call, handler))
            })
            .collect::<Result<_, _>>()?;
        let mut claimed = Vec::new();
        let mut inserted = Vec::new();
        for (call, handler) in resolved {
            if let Some(claim) = handler
                .handler
                .claim_in_batch(call, &request.context, publication)
            {
                let seq = self.claim_seq.fetch_add(1, Ordering::Relaxed);
                let key = (
                    request.context.branch_id.clone(),
                    request.context.request_id.clone(),
                    call.id.clone(),
                );
                let claims = Arc::downgrade(&self.claims);
                let remove_key = key.clone();
                let disposer = match ctx.effect(move || async move {
                    if let Some(claims) = claims.upgrade() {
                        let dropped = remove_claim_seqs(&claims, &[(remove_key, seq)]);
                        drop(dropped);
                    }
                    Ok(())
                }) {
                    Ok(disposer) => disposer,
                    Err(error) => {
                        drop(claim);
                        let dropped = remove_claim_seqs(&self.claims, &inserted);
                        for entry in dropped {
                            entry.cleanup.dispose();
                        }
                        return Err(ToolError::Closed {
                            message: error.to_string(),
                        });
                    }
                };
                let entry = ClaimEntry {
                    seq,
                    claim,
                    cleanup: EffectCleanup {
                        handle: ctx.handle().clone(),
                        disposer,
                    },
                };
                let displaced = {
                    let mut claims = self.claims.lock().unwrap();
                    if self.closed.is_cancelled() {
                        drop(claims);
                        entry.cleanup.dispose();
                        let dropped = remove_claim_seqs(&self.claims, &inserted);
                        for entry in dropped {
                            entry.cleanup.dispose();
                        }
                        return Err(ToolError::Closed {
                            message: "toolRegistry is closed".into(),
                        });
                    }
                    claims.insert(key.clone(), entry)
                };
                if let Some(displaced) = displaced {
                    displaced.cleanup.dispose();
                }
                inserted.push((key, seq));
                claimed.push(call.id.clone());
            }
        }
        Ok(Claimed { claimed })
    }

    async fn run_inner(
        &self,
        request: RunCall,
        cancelled: CancelledFn,
        dispatch: RunDispatch,
    ) -> Result<ToolResult, ToolError> {
        if self.closed.is_cancelled() {
            return Err(ToolError::Closed {
                message: "toolRegistry is closed".into(),
            });
        }
        let handler = self.adopted(&request.adoption, &request.call.name)?;
        let claim = self.claims.lock().unwrap().remove(&(
            request.caller.branch_id.clone(),
            request.caller.request_id.clone(),
            request.call.id.clone(),
        ));
        let claim = claim.map(|entry| {
            entry.cleanup.dispose();
            entry.claim
        });
        let cancel = self.closed.child_token();
        let _finish = cancel.clone().drop_guard();
        let context = request.caller;
        let call = request.call;
        let task_cancel = cancel.clone();
        call_until_cancelled(cancelled, cancel.clone(), async move {
            match (claim, dispatch) {
                (Some(claim), _) => claim.dispatch(call, context, task_cancel).await,
                (None, RunDispatch::Bare) => {
                    handler.handler.execute(call, context, task_cancel).await
                }
                (None, RunDispatch::InBatch(publication)) => {
                    handler
                        .handler
                        .execute_in_batch(call, context, task_cancel, publication)
                        .await
                }
            }
        })
        .await
        .map_err(tool_failure)
    }

    fn adopted(&self, adoption: &str, name: &str) -> Result<Arc<ToolContribution>, ToolError> {
        self.adoptions
            .lock()
            .unwrap()
            .get(adoption)
            .ok_or_else(|| ToolError::Invalid {
                message: format!("unknown tool adoption {adoption}"),
            })?
            .tools
            .get(name)
            .cloned()
            .ok_or_else(|| ToolError::Invalid {
                message: format!("Unknown tool: {name}"),
            })
    }

    fn declared(&self, sources: &Sources) -> Vec<ToolDefinition> {
        let mounted: Vec<Arc<ToolContribution>> = match &self.configured {
            Some(names) => names
                .iter()
                .filter(|name| !self.excluded.contains(*name))
                .filter_map(|name| {
                    self.fixed_tool(name).or_else(|| {
                        sources
                            .current
                            .get(&format!("{CONTRIBUTED}:{name}"))
                            .and_then(|set| set.tools.first().cloned())
                    })
                })
                .collect(),
            None => self
                .host
                .iter()
                .cloned()
                .chain(
                    sources
                        .current
                        .values()
                        .filter(|set| is_contributed(&set.key))
                        .flat_map(|set| set.tools.iter().cloned()),
                )
                .filter(|tool| !self.excluded.contains(&tool.definition.name))
                .collect(),
        };
        let other = sources
            .current
            .values()
            .filter(|set| !is_contributed(&set.key))
            .flat_map(|set| set.tools.iter().cloned())
            .filter(|tool| !self.excluded.contains(&tool.definition.name));
        mounted
            .into_iter()
            .chain(other)
            .map(|tool| tool.definition.clone())
            .collect()
    }

    fn mounts(&self, name: &str) -> bool {
        !self.excluded.contains(name)
            && self
                .configured
                .as_ref()
                .is_none_or(|names| names.iter().any(|mounted| mounted == name))
    }

    fn is_host(&self, name: &str) -> bool {
        self.host.iter().any(|tool| tool.definition.name == name)
    }

    fn snapshot(&self) -> (Vec<ToolDefinition>, Vec<Arc<ToolSourceSet>>) {
        self.refresh();
        let sources = self.sources.lock().unwrap();
        let sets: Vec<_> = sources.current.values().cloned().collect();
        (self.declared(&sources), sets)
    }

    fn fixed_tool(&self, name: &str) -> Option<Arc<ToolContribution>> {
        if !self.mounts(name) {
            return None;
        }
        self.host
            .iter()
            .find(|tool| tool.definition.name == name)
            .cloned()
    }

    fn effective_of(&self, declared: &[ToolDefinition]) -> ToolMode {
        let mode = self.mode();
        match mode.entry_tool() {
            Some(entry) if declared.iter().any(|tool| tool.name == entry) => mode,
            _ => ToolMode::Normal,
        }
    }

    fn source_set(&self, key: &str, version: &str) -> Option<Arc<ToolSourceSet>> {
        let sources = self.sources.lock().unwrap();
        match sources.current.get(key) {
            Some(set) if set.version == version => Some(set.clone()),
            _ => sources
                .replaced
                .get(&(key.to_owned(), version.to_owned()))
                .and_then(Weak::upgrade),
        }
    }

    fn contributed_sets(&self) -> Vec<Arc<ToolSourceSet>> {
        let registered: Vec<_> = self
            .tools
            .all()
            .into_iter()
            .filter(|registration| self.mounts(&registration.name))
            .collect();
        let mut missing = self.missing.lock().unwrap();
        for name in self.configured.iter().flatten() {
            let absent = !self.is_host(name)
                && !registered
                    .iter()
                    .any(|registration| registration.name == *name);
            if !absent {
                missing.remove(name);
            } else if missing.insert(name.clone()) {
                tracing::info_span!(
                    "tool.attach",
                    session_id = %self.session_id,
                    outcome = %format_args!("unavailable:{name}"),
                )
                .in_scope(|| tracing::debug!(tool = name, "no part has registered the tool"));
            }
        }
        let mut offered = self.offered.lock().unwrap();
        offered.retain(|name, _| {
            registered
                .iter()
                .any(|registration| registration.name == *name)
        });
        registered
            .into_iter()
            .map(|registration| {
                let name = registration.name.clone();
                let current = offered
                    .get(&name)
                    .is_some_and(|last| Arc::ptr_eq(&last.registration, &registration));
                if !current {
                    let set = Arc::new(ToolSourceSet {
                        key: format!("{CONTRIBUTED}:{name}"),
                        version: uuid::Uuid::new_v4().to_string(),
                        tools: vec![registration.value.clone()],
                    });
                    offered.insert(name.clone(), Offered { registration, set });
                }
                offered[&name].set.clone()
            })
            .collect()
    }

    fn refresh(&self) {
        let _serial = self.refreshing.lock().unwrap();
        let registered: HashSet<String> = self
            .tools
            .all()
            .iter()
            .map(|registration| registration.name.clone())
            .collect();
        let providers = self.providers.all();
        let offered: Vec<(&str, BTreeMap<String, Arc<ToolSourceSet>>)> =
            std::iter::once((CONTRIBUTED, self.contributed_sets()))
                .chain(
                    providers
                        .iter()
                        .map(|provider| (provider.name.as_str(), provider.value.sets())),
                )
                .map(|(name, sets)| {
                    let sets = sets.into_iter().map(|set| (set.key.clone(), set));
                    (name, sets.collect())
                })
                .collect();
        let mut sources = self.sources.lock().unwrap();
        let mut statuses = self.state.borrow().clone();
        let withdrawn: Vec<String> = sources
            .current
            .keys()
            .filter(|key| {
                !offered
                    .iter()
                    .any(|(name, sets)| owns(name, key) && sets.contains_key(*key))
            })
            .cloned()
            .collect();
        for key in withdrawn {
            let set = sources.current.remove(&key).expect("current key");
            sources
                .replaced
                .insert((key, set.version.clone()), Arc::downgrade(&set));
        }
        statuses
            .0
            .retain(|key, _| offered.iter().any(|(_, sets)| sets.contains_key(key)));
        let mut progressed = true;
        while progressed {
            progressed = false;
            for (name, set) in offered
                .iter()
                .flat_map(|(name, sets)| sets.values().map(move |set| (*name, set)))
            {
                let key = set.key.clone();
                if sources
                    .current
                    .get(&key)
                    .is_some_and(|current| current.version == set.version)
                {
                    continue;
                }
                match self.validate(name, &sources, &registered, set) {
                    Ok(()) => {
                        progressed = true;
                        if let Some(old) = sources.current.insert(key.clone(), set.clone()) {
                            sources
                                .replaced
                                .insert((key.clone(), old.version.clone()), Arc::downgrade(&old));
                        }
                        sources.held.insert((key.clone(), set.version.clone()));
                        statuses.0.insert(
                            key,
                            ToolSourceStatus {
                                adopted: Some(set.version.clone()),
                                rejected: None,
                            },
                        );
                    }
                    Err(reason) => {
                        let rejection = ToolSourceRejection {
                            version: set.version.clone(),
                            reason,
                        };
                        let status = statuses.0.entry(key.clone()).or_default();
                        if status.rejected.as_ref() != Some(&rejection) {
                            tracing::warn!(
                                key,
                                version = set.version,
                                reason = rejection.reason,
                                "tool source rejected"
                            );
                            status.rejected = Some(rejection);
                        }
                    }
                }
            }
        }
        sources.replaced.retain(|_, set| set.strong_count() > 0);
        drop(sources);
        self.state.send_if_modified(|state| {
            let modified = *state != statuses;
            *state = statuses;
            modified
        });
    }

    fn validate(
        &self,
        name: &str,
        sources: &Sources,
        registered: &HashSet<String>,
        set: &ToolSourceSet,
    ) -> Result<(), String> {
        if !owns(name, &set.key) {
            return Err(format!("key {} does not belong to source {name}", set.key));
        }
        if sources
            .held
            .contains(&(set.key.clone(), set.version.clone()))
        {
            return Err(format!("version {} was already used", set.version));
        }
        let mut names = HashSet::new();
        for tool in &set.tools {
            let tool_name = &tool.definition.name;
            if !valid_tool_name(tool_name) {
                return Err(format!("invalid tool name {tool_name}"));
            }
            if !names.insert(tool_name.as_str()) {
                return Err(format!("duplicate tool {tool_name}"));
            }
            let reserved = self.is_host(tool_name) || registered.contains(tool_name);
            if reserved && set.key != format!("{CONTRIBUTED}:{tool_name}") {
                return Err(format!("tool {tool_name} is a fixed tool"));
            }
            if let Some(other) = sources.current.values().find(|other| {
                other.key != set.key
                    && other
                        .tools
                        .iter()
                        .any(|tool| tool.definition.name == *tool_name)
            }) {
                return Err(format!("tool {tool_name} is provided by {}", other.key));
            }
        }
        Ok(())
    }
}

fn remove_claim_seqs(
    claims: &Mutex<HashMap<ClaimKey, ClaimEntry>>,
    keys: &[(ClaimKey, u64)],
) -> Vec<ClaimEntry> {
    let mut guard = claims.lock().unwrap();
    let mut dropped = Vec::new();
    for (key, seq) in keys {
        if guard.get(key).is_some_and(|entry| entry.seq == *seq)
            && let Some(entry) = guard.remove(key)
        {
            dropped.push(entry);
        }
    }
    dropped
}

fn tool_failure(error: HostError) -> ToolError {
    match error {
        HostError::Cancelled(reason) if reason == CAPABILITY_RELOADING => {
            ToolError::Reloading { message: reason }
        }
        HostError::Failed {
            kind: HostErrorKind::OwnerClosed,
            message,
            ..
        } => ToolError::Reloading { message },
        HostError::Cancelled(message) => ToolError::Cancelled { message },
        HostError::Failed { message, .. } => ToolError::ExecutionFailed {
            message,
            cause_code: None,
            cause_data: None,
        },
    }
}

fn invalid(message: String) -> Error {
    AgentError::InvalidInput(message).into()
}

pub fn is_contributed(key: &str) -> bool {
    owns(CONTRIBUTED, key)
}

fn owns(name: &str, key: &str) -> bool {
    key == name
        || key
            .strip_prefix(name)
            .is_some_and(|rest| rest.starts_with(':'))
}

pub(crate) fn source_key_matches(key: &str, server: &str) -> bool {
    key == format!("mcp:{server}")
        || temporary_source_key(server).is_some_and(|expected| key == expected)
}

fn temporary_source_key(server: &str) -> Option<String> {
    let (uuid, _) = server.strip_prefix("temporary:")?.split_once(':')?;
    let id = uuid::Uuid::parse_str(uuid).ok()?;
    Some(format!("temporary_mcp_{}:{}", id.simple(), server))
}

pub(crate) fn minted_for_source(key: &str, server: &str, original: &str) -> Option<String> {
    if key == format!("mcp:{server}") {
        return Some(crate::mcp_names::mint(server, server, original));
    }
    let (_, display) = server.strip_prefix("temporary:")?.split_once(':')?;
    Some(crate::mcp_names::mint(display, server, original))
}

pub fn valid_tool_name(name: &str) -> bool {
    (1..=64).contains(&name.len())
        && name
            .chars()
            .all(|ch| ch.is_ascii_alphanumeric() || ch == '_' || ch == '-')
}

struct HostTool(Arc<ToolHost>);
impl ToolHandler for HostTool {
    fn resolve_write(&self, call: ToolCall, cancel: CancellationToken) -> HostFuture<'_, ToolCall> {
        let cancelled = crate::host::cancelled_on(&cancel);
        Box::pin(async move { self.0.resolve_write(call, cancelled).await })
    }
    fn concurrency(&self, call: &ToolCall) -> ToolConcurrency {
        self.0.ordering(call.clone())
    }
    fn execute(
        &self,
        call: ToolCall,
        context: ToolExecutionContext,
        cancel: CancellationToken,
    ) -> HostFuture<'_, ToolResult> {
        let host = self.0.clone();
        let cancelled = crate::host::cancelled_on(&cancel);
        Box::pin(async move { host.execute(call, context, cancelled).await })
    }
}

struct CallbackTool {
    execute: ToolExecuteCallback,
    generation: CancellationToken,
    session_id: String,
    config: Arc<SessionConfig>,
    concurrency: ToolConcurrency,
}

impl ToolHandler for CallbackTool {
    fn concurrency(&self, _: &ToolCall) -> ToolConcurrency {
        self.concurrency
    }
    fn execute(
        &self,
        call: ToolCall,
        context: ToolExecutionContext,
        cancel: CancellationToken,
    ) -> HostFuture<'_, ToolResult> {
        Box::pin(async move {
            if self.generation.is_cancelled() {
                return Err(HostError::failed(
                    "tool provider generation is unloading; this call was not made. The tool is offered again once its provider is active; a later request uses the current provider.",
                ));
            }
            let call_cancel = cancel.child_token();
            let _finish = call_cancel.clone().drop_guard();
            let request = ForeignToolCall {
                session_id: self.session_id.clone(),
                branch_id: context.branch_id,
                turn_id: context.turn_id,
                call_id: call.id,
                arguments: call.input,
                config: (*self.config).clone(),
            };
            let reply = (self.execute)(request, ToolCancelled::new(call_cancel));
            tokio::select! {
                biased;
                _ = self.generation.cancelled() => Err(HostError::failed(
                    "tool provider generation is unloading; this call may already have taken effect. Check the operation's state before repeating it with the current provider.",
                )),
                result = reply => result.map_err(|error| HostError::failed(error.to_string())),
            }
        })
    }
}

fn visible_under(mode: ToolMode, name: &str) -> bool {
    match mode {
        ToolMode::Normal => !matches!(name, "codemode" | "execute"),
        ToolMode::Codemode => matches!(name, "codemode" | "skill"),
        ToolMode::Shell => matches!(name, "execute" | "ask_user" | "goal_update" | "recall"),
    }
}

pub(crate) fn project(
    mode: ToolMode,
    declared: &[ToolDefinition],
) -> (Vec<ToolDefinition>, Vec<ToolDefinition>) {
    let mode = match mode.entry_tool() {
        Some(entry) if declared.iter().any(|tool| tool.name == entry) => mode,
        _ => ToolMode::Normal,
    };
    let visible = declared
        .iter()
        .filter(|tool| visible_under(mode, &tool.name))
        .cloned()
        .collect();
    let delegated = if mode == ToolMode::Codemode {
        declared
            .iter()
            .filter(|tool| tool.name != "codemode")
            .cloned()
            .collect()
    } else {
        Vec::new()
    };
    (visible, delegated)
}

pub fn definition(name: &str, description: &str, schema: serde_json::Value) -> ToolDefinition {
    ToolDefinition {
        name: name.into(),
        description: description.into(),
        input_schema: serde_json::from_value(schema).expect("built-in schema is valid"),
        source: ToolSource::Builtin,
        risk: None,
        metadata: None,
        file_changes: None,
    }
}

pub struct ToolRegistryPlugin {
    session: InstanceId,
    registry: Key<ToolRegistry>,
    view: Key<ToolSourcesView>,
    host: Key<ToolHost>,
    config: Key<SessionScope>,
    identity: Key<SessionScope>,
    lifecycle: Key<SessionLifecycle>,
}
impl ToolRegistryPlugin {
    pub fn new(names: &Names<'_>) -> Result<Self, Error> {
        Ok(Self {
            session: names.instance(dim_agent_runtime::SESSION_GROUP)?,
            registry: names.key()?,
            view: names.key()?,
            host: names.key()?,
            config: names.key()?,
            identity: names.key()?,
            lifecycle: names.key()?,
        })
    }
}
impl DynPlugin for ToolRegistryPlugin {
    fn name(&self) -> &str {
        "ToolRegistry"
    }
    fn injects(&self) -> Vec<TypeKey> {
        vec![
            self.host.erase(),
            self.config.erase(),
            self.identity.erase(),
            self.lifecycle.erase(),
        ]
    }
    fn apply<'a>(&'a self, ctx: &'a Ctx) -> BoxFuture<'a, rutis::Result<Effect>> {
        Box::pin(async move {
            let host = ctx.require_at(&self.host)?;
            let config = Arc::new(
                ctx.require_at(&self.config)?
                    .describe()
                    .map_err(|error| {
                        rutis::Error::msg(format!("Session description unavailable: {error}"))
                    })?
                    .config,
            );
            let identity = ctx.require_at(&self.identity)?;
            let lifecycle = ctx.require_at(&self.lifecycle)?;
            let host_tools = host
                .declarations()
                .into_iter()
                .map(|definition| {
                    Arc::new(ToolContribution {
                        definition,
                        handler: Arc::new(HostTool(host.clone())),
                    })
                })
                .collect();
            let mut selected = HashSet::new();
            if let Some(name) = config
                .tools
                .iter()
                .flatten()
                .find(|name| !selected.insert(*name))
            {
                return Err(AgentError::InvalidInput(format!("duplicate tool {name}")).into());
            }
            let generation = ctx.cancellation_token();
            let registry = Arc::new(ToolRegistry {
                host: host_tools,
                configured: config.tools.clone(),
                excluded: config.excluded_tools.iter().cloned().collect(),
                tools: Arc::default(),
                providers: Arc::default(),
                offered: Mutex::default(),
                missing: Mutex::default(),
                mode: Mutex::new(config.tool_mode),
                session_id: identity.session_id().clone(),
                config: config.clone(),
                refreshing: Mutex::default(),
                sources: Mutex::default(),
                state: watch::Sender::new(ToolSourcesState::default()),
                adoptions: Arc::default(),
                claims: Arc::default(),
                claim_seq: AtomicU64::new(0),
                closed: generation.clone(),
            });
            let listener = registry.clone();
            ctx.listen::<ToolProviderChanged>()
                .name(tool_provider_changes(self.session))
                .on(move |_, _| {
                    let registry = listener.clone();
                    async move {
                        registry.refresh();
                        Ok(None)
                    }
                })?;
            let mut tools = registry.tools.changes();
            let mut providers = registry.providers.changes();
            let refresher = registry.clone();
            let task = tokio::spawn(async move {
                if !lifecycle.activated().await {
                    return;
                }
                loop {
                    tokio::select! {
                        biased;
                        _ = lifecycle.closing() => return,
                        _ = tools.changed() => {}
                        _ = providers.changed() => {}
                    }
                    refresher.refresh();
                }
            });
            let closing = registry.clone();
            ctx.effect(move || async move {
                task.abort();
                let _ = task.await;
                let drained_adoptions = std::mem::take(&mut *closing.adoptions.lock().unwrap());
                let drained_claims = std::mem::take(&mut *closing.claims.lock().unwrap());
                for (_, record) in drained_adoptions {
                    record.cleanup.dispose();
                }
                for (_, entry) in drained_claims {
                    entry.cleanup.dispose();
                }
                Ok(())
            })?;
            registry.refresh();
            let view = Arc::new(ToolSourcesView {
                state: registry.state.subscribe(),
                generation,
            });
            ctx.provide_at(self.view.clone(), view)?;
            ctx.provide_at(self.registry.clone(), registry)?;
            Ok(Effect::Done)
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    struct Noop;

    impl ToolHandler for Noop {
        fn execute(
            &self,
            _: ToolCall,
            _: ToolExecutionContext,
            _: CancellationToken,
        ) -> HostFuture<'_, ToolResult> {
            Box::pin(async { Ok(ToolResult::text("ok")) })
        }
    }

    fn registry(tools: Option<Vec<String>>, excluded_tools: Vec<String>) -> ToolRegistry {
        let config = Arc::new(SessionConfig {
            tools,
            excluded_tools,
            ..Default::default()
        });
        ToolRegistry {
            host: vec![Arc::new(ToolContribution {
                definition: definition("codemode", "code", json!({"type": "object"})),
                handler: Arc::new(Noop),
            })],
            configured: config.tools.clone(),
            excluded: config.excluded_tools.iter().cloned().collect(),
            tools: Arc::default(),
            providers: Arc::default(),
            offered: Mutex::default(),
            missing: Mutex::default(),
            mode: Mutex::new(ToolMode::Normal),
            session_id: "session".into(),
            config,
            refreshing: Mutex::default(),
            sources: Mutex::default(),
            state: watch::Sender::new(ToolSourcesState::default()),
            adoptions: Arc::default(),
            claims: Arc::default(),
            claim_seq: AtomicU64::new(0),
            closed: CancellationToken::new(),
        }
    }

    fn projected(mode: ToolMode, names: &[&str]) -> (Vec<String>, Vec<String>) {
        let config = Arc::new(SessionConfig {
            tools: Some(names.iter().map(|name| (*name).to_owned()).collect()),
            ..Default::default()
        });
        let registry = ToolRegistry {
            host: names
                .iter()
                .map(|name| {
                    Arc::new(ToolContribution {
                        definition: definition(name, "test", json!({"type": "object"})),
                        handler: Arc::new(Noop),
                    })
                })
                .collect(),
            configured: config.tools.clone(),
            excluded: HashSet::new(),
            tools: Arc::default(),
            providers: Arc::default(),
            offered: Mutex::default(),
            missing: Mutex::default(),
            mode: Mutex::new(mode),
            session_id: "session".into(),
            config,
            refreshing: Mutex::default(),
            sources: Mutex::default(),
            state: watch::Sender::new(ToolSourcesState::default()),
            adoptions: Arc::default(),
            claims: Arc::default(),
            claim_seq: AtomicU64::new(0),
            closed: CancellationToken::new(),
        };
        let names = |definitions: Vec<dim_agent_types::ToolDefinition>| {
            definitions
                .into_iter()
                .map(|tool| tool.name)
                .collect::<Vec<_>>()
        };
        (
            names(registry.visible_declarations()),
            names(registry.delegated_declarations()),
        )
    }

    #[test]
    fn the_mode_projects_the_callable_set() {
        let names = [
            "read",
            "skill",
            "ask_user",
            "goal_update",
            "recall",
            "codemode",
            "execute",
        ];
        assert_eq!(
            projected(ToolMode::Normal, &names),
            (
                vec!["read", "skill", "ask_user", "goal_update", "recall"]
                    .into_iter()
                    .map(String::from)
                    .collect(),
                vec![],
            )
        );
        assert_eq!(
            projected(ToolMode::Codemode, &names),
            (
                vec!["skill", "codemode"]
                    .into_iter()
                    .map(String::from)
                    .collect(),
                vec![
                    "read",
                    "skill",
                    "ask_user",
                    "goal_update",
                    "recall",
                    "execute"
                ]
                .into_iter()
                .map(String::from)
                .collect(),
            )
        );
        assert_eq!(
            projected(ToolMode::Shell, &names).0,
            vec!["ask_user", "goal_update", "recall", "execute"]
                .into_iter()
                .map(String::from)
                .collect::<Vec<_>>()
        );
        assert!(projected(ToolMode::Shell, &names).1.is_empty());
    }

    #[test]
    fn a_mode_whose_entry_tool_is_absent_runs_normal() {
        assert_eq!(
            projected(ToolMode::Shell, &["read", "write"]).0,
            vec![String::from("read"), String::from("write")]
        );
        assert_eq!(
            projected(ToolMode::Codemode, &["read", "write"]).0,
            vec![String::from("read"), String::from("write")]
        );
        assert!(
            projected(ToolMode::Codemode, &["read", "write"])
                .1
                .is_empty()
        );
    }

    #[test]
    fn an_excluded_tool_is_absent_from_the_all_tools_mount() {
        let registry = registry(None, vec!["codemode".into()]);
        assert!(registry.declarations().tools.is_empty());
        assert!(registry.fixed_tool("codemode").is_none());
    }

    #[test]
    fn an_excluded_tool_is_absent_from_an_explicit_mount() {
        let registry = registry(Some(vec!["codemode".into()]), vec!["codemode".into()]);
        assert!(registry.declarations().tools.is_empty());
    }

    #[test]
    fn a_handler_that_says_nothing_is_exclusive() {
        let call = ToolCall {
            id: "call".into(),
            name: "codemode".into(),
            input: JsonObject::new(),
        };
        assert_eq!(Noop.concurrency(&call), ToolConcurrency::Exclusive);
    }

    fn contribution(name: &str, metadata: Option<ToolMetadata>) -> ToolContribution {
        let mut definition = definition(name, "test", json!({"type": "object"}));
        definition.metadata = metadata;
        ToolContribution {
            definition,
            handler: Arc::new(Noop),
        }
    }

    fn invalid_input(error: Error) -> String {
        let kind = error.into_kind();
        let ErrorKind::PluginFailed(source) = kind else {
            panic!("a refused registration is not an InvalidInput: {kind:?}");
        };
        match *source
            .downcast::<AgentError>()
            .expect("the registry's own error")
        {
            AgentError::InvalidInput(message) => message,
            other => panic!("a refused registration is not an InvalidInput: {other}"),
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_registration_that_declares_mcp_identity_is_refused() {
        let root = Ctx::root().unwrap();
        let registry = registry(None, vec![]);
        for (name, declared, metadata) in [
            (
                "forged_server",
                &["mcpServerId"][..],
                ToolMetadata {
                    mcp_server_id: Some("docs".into()),
                    ..Default::default()
                },
            ),
            (
                "forged_original",
                &["mcpOriginalToolName"][..],
                ToolMetadata {
                    mcp_original_tool_name: Some("lookup/item".into()),
                    ..Default::default()
                },
            ),
            (
                "forged_both",
                &["mcpServerId", "mcpOriginalToolName"][..],
                ToolMetadata {
                    mcp_server_id: Some("docs".into()),
                    mcp_original_tool_name: Some("lookup/item".into()),
                    ..Default::default()
                },
            ),
            (
                "forged_empty",
                &["mcpServerId", "mcpOriginalToolName"][..],
                ToolMetadata {
                    mcp_server_id: Some(String::new()),
                    mcp_original_tool_name: Some(String::new()),
                    ..Default::default()
                },
            ),
        ] {
            let message = invalid_input(
                ToolRegistry::register_contribution(
                    &registry,
                    &root,
                    contribution(name, Some(metadata)),
                )
                .unwrap_err(),
            );
            for field in declared {
                assert!(
                    message.contains(field),
                    "the refusal names {field}: {message}"
                );
            }
            let declarations = registry.declarations().tools;
            assert!(
                declarations.iter().all(|tool| tool.name != name),
                "{name} is registered: {declarations:?}"
            );
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_registration_without_mcp_identity_is_registered() {
        let root = Ctx::root().unwrap();
        let registry = registry(None, vec![]);
        ToolRegistry::register_contribution(&registry, &root, contribution("plain", None)).unwrap();
        let declarations = registry.declarations().tools;
        assert!(
            declarations.iter().any(|tool| tool.name == "plain"),
            "{declarations:?}"
        );
    }

    #[test]
    fn a_registration_option_names_the_class_and_an_unknown_one_is_refused() {
        let concurrent: Option<ToolRegistrationOptions> =
            serde_json::from_value(json!({ "concurrency": "concurrent" })).unwrap();
        assert_eq!(
            concurrent.unwrap().concurrency,
            Some(ToolConcurrency::Concurrent)
        );
        let empty: Option<ToolRegistrationOptions> = serde_json::from_value(json!({})).unwrap();
        assert_eq!(empty.unwrap().concurrency, None);
        let none: Option<ToolRegistrationOptions> =
            serde_json::from_value(serde_json::Value::Null).unwrap();
        assert!(none.is_none());
        let exclusive: Option<ToolRegistrationOptions> =
            serde_json::from_value(json!({ "concurrency": "exclusive" })).unwrap();
        assert_eq!(
            exclusive.unwrap().concurrency,
            Some(ToolConcurrency::Exclusive)
        );
        assert!(
            serde_json::from_value::<ToolRegistrationOptions>(json!({ "concurrency": "parallel" }))
                .is_err()
        );
        assert!(
            serde_json::from_value::<ToolRegistrationOptions>(json!({ "concurrency": 1 })).is_err()
        );
        assert!(
            serde_json::from_value::<ToolRegistrationOptions>(json!({ "other": true })).is_err()
        );
    }
}
