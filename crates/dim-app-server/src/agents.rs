use crate::session_tree::{default_line, ended_head};
use crate::{
    ProcessActivity, ServerConfig,
    protocol::{AgentInfo, CreateWorktree, SessionAttention, SessionOrigin},
    settings::Settings,
    storage::{LaunchKeyInput, LaunchKeyRecord, PreparedWorktree, SessionStore},
    worktrees::{
        CreateError as WorktreeCreateError, CreatedWorktreeReply, ManagedWorktrees, WorktreeError,
    },
};
use dim_agent_capabilities::{
    approval::Approval, methods::RpcError, provider_service::ProviderService,
};
use dim_agent_runtime::{
    AGENT_GROUP, Agent, AgentBuilder, AgentError, CollaborationRole, CreateSessionOptions, InUse,
    Modules, Names, NoConfig, QueryFilter, QueryOperand, QueryOutput, QueryPage, QueryPick,
    QueryRow, QuerySelect, QuerySpec, QueryValue, RestoreSessionOptions, RouteError, Session,
    SessionConfig, TimelineKey, TimelineQuery, TimelineQueryScope, TimelineReadScope,
    TimelineReadSegment,
};
pub use dim_agent_types::AgentProfile;
use dim_agent_types::{ROOT_BRANCH_ID, TimelinePosition};
use rutis::host::{
    BoxFuture, CtxHost, DynPlugin, Effect, ErrorKind, FiberState, FiberView, Key, TypeKey,
};
use rutis::{Ctx, Event, Plugin};
use rutis_loader::Loader;
use rutis_loader::edit::{Instance, InstanceResult};
use rutis_loader::resolve::Build;
use std::{
    collections::{BTreeMap, BTreeSet, HashMap, HashSet},
    num::NonZeroU64,
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex, OnceLock, Weak,
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio_util::sync::CancellationToken;

mod attention;
mod configuration;
pub(crate) use configuration::check_configuration;
mod fork;
pub(crate) const SESSION_NAMESPACE: &str = "session.agent";

mod sessions;
#[cfg(feature = "testing")]
pub use sessions::SessionsTestBackend;
pub use sessions::{
    CallRequest, DefaultBranchReply, ExistsReply, HistoryPage, HistoryRequest, LaunchModelRequest,
    LaunchOrigin, LaunchReply, LaunchRequest, SessionPermissions, SessionRef, SessionRequest,
    Sessions, SessionsError, SessionsErrorKind, SessionsFailure, SessionsReply,
};

struct SessionCleanup {
    index: Arc<AgentIndex>,
    session_id: String,
    armed: bool,
}

impl SessionCleanup {
    fn armed(index: &Arc<AgentIndex>, session_id: &str) -> Self {
        Self {
            index: index.clone(),
            session_id: session_id.to_owned(),
            armed: true,
        }
    }

    fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for SessionCleanup {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        let index = self.index.clone();
        let session_id = self.session_id.clone();
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            handle.spawn(async move {
                let _ = index.delete(&session_id).await;
            });
        }
    }
}

pub(crate) struct StartedSession {
    session: Session,
    cleanup: SessionCleanup,
}

impl StartedSession {
    fn session(&self) -> &Session {
        &self.session
    }

    fn into_session(mut self) -> Session {
        self.cleanup.disarm();
        self.session
    }

    async fn discard(self) {
        self.cleanup.discard().await;
    }
}

pub(crate) enum PendingSession {
    Session(StartedSession),
    Worktree(Box<crate::worktrees::Creation<StartedSession>>),
}

impl PendingSession {
    pub(crate) fn session(&self) -> &Session {
        match self {
            Self::Session(started) => started.session(),
            Self::Worktree(creation) => creation.value().session(),
        }
    }

    pub(crate) fn adopt(self) -> (Session, Option<CreatedWorktreeReply>) {
        match self {
            Self::Session(started) => (started.into_session(), None),
            Self::Worktree(creation) => {
                let (created, started) = (*creation).adopt();
                (started.into_session(), Some(created.reply()))
            }
        }
    }

    pub(crate) async fn discard(self) {
        match self {
            Self::Session(started) => started.discard().await,
            Self::Worktree(creation) => (*creation).discard().await,
        }
    }
}

impl SessionCleanup {
    fn discard(mut self) -> BoxFuture<'static, ()> {
        self.armed = false;
        let index = self.index.clone();
        let session_id = self.session_id.clone();
        Box::pin(async move {
            if let Err(error) = index.delete(&session_id).await {
                tracing::warn!(
                    %session_id,
                    %error,
                    "an abandoned worktree creation could not delete its Session"
                );
            }
        })
    }
}

impl crate::worktrees::CreationOutcome for StartedSession {
    fn discard(self) -> BoxFuture<'static, ()> {
        self.cleanup.discard()
    }
}

pub(crate) enum CreateSessionError {
    Agent(AgentError),
    Worktree(WorktreeError),
    Rpc(RpcError),
}
impl From<CreateSessionError> for RpcError {
    fn from(error: CreateSessionError) -> Self {
        match error {
            CreateSessionError::Agent(error) => error.into(),
            CreateSessionError::Worktree(error) => error.rpc(),
            CreateSessionError::Rpc(error) => error,
        }
    }
}

const INITIAL_TITLE: &str = "initialTitle";

const ATTENTION_CHANGE_CAPACITY: usize = 128;

fn process_default(defaults: &SessionConfig) -> AgentProfile {
    AgentProfile {
        name: "default".into(),
        description: String::new(),
        system_prompt: defaults.system_prompt.clone(),
        tools: defaults.tools.clone(),
        model: None,
    }
}
pub(crate) fn session_config(profile: &AgentProfile, defaults: &SessionConfig) -> SessionConfig {
    let mut config = defaults.clone();
    config.system_prompt = profile.system_prompt.clone();
    config.tools = profile.tools.clone();
    if let Some(model) = &profile.model {
        config.model = dim_agent_types::ModelSelection {
            provider_id: model.provider_id.clone(),
            model_id: model.model_id.clone(),
            capability_snapshot: None,
            config: None,
            metadata: None,
        };
    }
    config
}

pub struct AgentHost {
    pub agent: Agent,
    pub agent_id: String,
    pub default: bool,
    pub profile: AgentProfile,
    pub owner: Option<String>,
    pub(crate) ctx: Ctx,
}

#[derive(serde::Serialize, serde::Deserialize)]
pub(crate) struct SessionRestored {
    pub agent_id: String,
    pub session_id: String,
}
impl Event for SessionRestored {
    const NAME: &'static str = "agent/session-restored";
    type Value = ();
}
#[derive(serde::Serialize, serde::Deserialize)]
pub(crate) struct UnloadedSessionDeleted {
    pub agent_id: String,
    pub session_id: String,
}
impl Event for UnloadedSessionDeleted {
    const NAME: &'static str = "agent/unloaded-session-deleted";
    type Value = ();
}
#[derive(serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionDeleted {
    pub agent_id: String,
    pub session_id: String,
}
impl Event for SessionDeleted {
    const NAME: &'static str = "agent/session-deleted";
    type Value = ();
}

#[derive(Debug, thiserror::Error)]
pub enum AgentOpError {
    #[error("unknown agent: {0}")]
    Unknown(String),
    #[error("agent initialization failed: {0}")]
    Build(#[from] AgentError),
    #[error("agent settlement failed: {0}")]
    Settle(AgentError),
    #[error("agent unload failed: {0}")]
    Unload(Arc<ErrorKind>),
}

#[derive(Default)]
struct SessionSlot {
    gate: Arc<tokio::sync::Mutex<()>>,
    uses: AtomicUsize,
    acquired: AtomicU64,
    closing: AtomicBool,
    closed: AtomicBool,
    deleted: AtomicBool,
}
pub(crate) struct SummaryCutoff {
    pub(crate) preview_through: u64,
    pub(crate) activity_through: u64,
    pub(crate) default: String,
}

pub(crate) struct SessionUse {
    pub host: Arc<AgentHost>,
    pub session: Session,
    slot: Arc<SessionSlot>,
    _activity: Arc<tokio_util::sync::DropGuard>,
}
impl SessionUse {
    pub(crate) async fn admission(&self) -> tokio::sync::OwnedMutexGuard<()> {
        self.slot.gate.clone().lock_owned().await
    }

    pub(crate) fn is_exclusive(&self, attached: bool) -> bool {
        self.slot.uses.load(Ordering::Acquire) == 1 + usize::from(attached)
    }
}
impl Clone for SessionUse {
    fn clone(&self) -> Self {
        self.slot.uses.fetch_add(1, Ordering::AcqRel);
        Self {
            host: self.host.clone(),
            session: self.session.clone(),
            slot: self.slot.clone(),
            _activity: self._activity.clone(),
        }
    }
}
impl Drop for SessionUse {
    fn drop(&mut self) {
        self.slot.uses.fetch_sub(1, Ordering::AcqRel);
    }
}

pub(crate) enum DeleteOutcome {
    Removed(bool),
    InUse(String),
}

struct Removed {
    deleted: bool,
    notices: Vec<DeletedNotice>,
}

enum DeletedNotice {
    Unloaded(UnloadedSessionDeleted),
    Session(SessionDeleted),
}

struct Entry {
    host: Arc<AgentHost>,
    view: FiberView,
}
struct Owner {
    agent: String,
    cwd: String,
    load: u64,
}
#[derive(Default)]
struct Inner {
    agents: BTreeMap<String, Entry>,
    sessions: HashMap<String, Arc<SessionSlot>>,
    unavailable_agents: HashMap<String, String>,
    unavailable_sessions: HashMap<String, String>,
    pending: HashMap<String, Arc<AgentHost>>,
    closing: HashMap<String, Arc<AgentHost>>,
    versions: HashMap<String, (String, u32)>,
    owners: HashMap<String, Owner>,
    loads: u64,
    instances: HashMap<String, FiberView>,
}

impl Inner {
    fn closed(&self, id: &str) -> bool {
        self.sessions
            .get(id)
            .is_some_and(|slot| slot.closed.load(Ordering::Acquire))
    }
    fn uses(&self, id: &str) -> usize {
        self.sessions
            .get(id)
            .map_or(0, |slot| slot.uses.load(Ordering::Acquire))
    }
    fn settle(&mut self, id: &str, load: Option<u64>) -> Option<String> {
        let owner = self.owners.get(id)?;
        if load.is_some_and(|load| owner.load != load) {
            return None;
        }
        self.owners.remove(id).map(|owner| owner.cwd)
    }
    fn own(&mut self, id: &str, agent: &str, cwd: &str) -> u64 {
        self.loads += 1;
        self.owners.insert(
            id.to_owned(),
            Owner {
                agent: agent.to_owned(),
                cwd: cwd.to_owned(),
                load: self.loads,
            },
        );
        self.loads
    }
    fn owns(&self, cwd: &str) -> bool {
        self.owners.values().any(|owner| owner.cwd == cwd)
    }
    fn owner(&self, id: &str) -> Option<Arc<AgentHost>> {
        if let Some((agent, _)) = self.versions.get(id) {
            if let Some(entry) = self.agents.get(agent) {
                return Some(entry.host.clone());
            }
            if let Some(host) = self.closing.get(agent) {
                return Some(host.clone());
            }
        }
        self.agents
            .values()
            .find(|entry| entry.host.agent.get_session(id).is_some())
            .map(|entry| entry.host.clone())
    }
    fn sweep(&mut self) {
        let Inner {
            sessions,
            agents,
            closing,
            ..
        } = self;
        sessions.retain(|id, slot| {
            Arc::strong_count(slot) > 1
                || (slot.closed.load(Ordering::Acquire) && !slot.deleted.load(Ordering::Acquire))
                || agents
                    .values()
                    .map(|entry| &entry.host)
                    .chain(closing.values())
                    .any(|host| host.agent.get_session(id).is_some())
        });
    }
}

pub(crate) struct AgentDirectory {
    pub(crate) attention_changes: tokio::sync::broadcast::Sender<String>,
    inner: Mutex<Inner>,
    settings: Mutex<Weak<Settings>>,
    finished: AtomicBool,
    pub(crate) paused: Mutex<Vec<dim_agent_runtime::SessionPause>>,
    ctx: Ctx,
    default_agent_id: OnceLock<String>,
    server_instance_id: String,
}
impl AgentDirectory {
    pub(crate) fn routed_session(&self, id: &str) -> Option<dim_agent_runtime::RoutedSession> {
        let inner = self.inner.lock().expect("agent index");
        inner
            .agents
            .values()
            .find_map(|entry| entry.host.agent.get_session(id).map(|_| entry.host.clone()))
            .and_then(|host| host.agent.routed_session(id))
    }
    fn register(&self, host: Arc<AgentHost>) {
        let mut inner = self.inner.lock().expect("agent index");
        match inner.instances.get(&host.agent_id).cloned() {
            Some(view) if !inner.pending.contains_key(&host.agent_id) => {
                inner
                    .agents
                    .insert(host.agent_id.clone(), Entry { host, view });
            }
            _ => {
                inner.pending.insert(host.agent_id.clone(), host);
            }
        }
    }
    fn forget(&self, agent_id: &str) {
        let mut inner = self.inner.lock().expect("agent index");
        inner.agents.remove(agent_id);
        inner.pending.remove(agent_id);
        inner.versions.retain(|_, (owner, _)| owner != agent_id);
    }
    fn own(self: &Arc<Self>, id: &str, agent: &str, cwd: &str) -> ProjectOwnership {
        let load = self.inner.lock().expect("agent index").own(id, agent, cwd);
        ProjectOwnership {
            directory: self.clone(),
            session: id.to_owned(),
            load,
        }
    }
    fn settle(&self, id: &str, load: Option<u64>) {
        let cwd = {
            let mut inner = self.inner.lock().expect("agent index");
            let Some(cwd) = inner.settle(id, load) else {
                return;
            };
            if inner.owns(&cwd) {
                return;
            }
            cwd
        };
        let settings = self.settings.lock().unwrap().upgrade();
        if let Some(settings) = settings {
            crate::settings::release_project(&settings, Path::new(&cwd));
        }
    }
    fn settle_agent(&self, agent: &str) {
        let released = {
            let mut inner = self.inner.lock().expect("agent index");
            let removed: Vec<String> = inner
                .owners
                .values()
                .filter(|owner| owner.agent == agent)
                .map(|owner| owner.cwd.clone())
                .collect();
            inner.owners.retain(|_, owner| owner.agent != agent);
            let mut released: Vec<String> =
                removed.into_iter().filter(|cwd| !inner.owns(cwd)).collect();
            released.sort();
            released.dedup();
            released
        };
        let settings = self.settings.lock().unwrap().upgrade();
        let Some(settings) = settings else {
            return;
        };
        for cwd in released {
            crate::settings::release_project(&settings, Path::new(&cwd));
        }
    }
    fn set_settings(&self, settings: Option<&Arc<Settings>>) {
        *self.settings.lock().unwrap() = settings.map(Arc::downgrade).unwrap_or_default();
    }
}

pub(crate) struct ProjectOwnership {
    directory: Arc<AgentDirectory>,
    session: String,
    load: u64,
}
impl ProjectOwnership {
    async fn when_closed(self, closed: BoxFuture<'static, dim_agent_runtime::Result<()>>) {
        let _ = closed.await;
    }
}
impl Drop for ProjectOwnership {
    fn drop(&mut self) {
        self.directory.settle(&self.session, Some(self.load));
    }
}
pub(crate) struct AgentDirectoryPlugin;
impl Plugin for AgentDirectoryPlugin {
    type Deps = ();
    fn name(&self) -> &str {
        "AgentDirectory"
    }
    async fn apply(&self, ctx: &Ctx, (): Self::Deps) -> rutis::Result {
        let (attention_changes, _) = tokio::sync::broadcast::channel(ATTENTION_CHANGE_CAPACITY);
        let changes = attention_changes.clone();
        ctx.on::<dim_agent_capabilities::session_broadcast::AttentionChanged>(move |event, _| {
            let _ = changes.send(event.session_id.clone());
            async { Ok(None) }
        })?;
        ctx.provide_as::<AgentDirectory>(Arc::new(AgentDirectory {
            attention_changes,
            inner: Mutex::new(Inner::default()),
            settings: Mutex::new(Weak::new()),
            finished: AtomicBool::new(false),
            paused: Mutex::new(Vec::new()),
            ctx: ctx.clone(),
            default_agent_id: OnceLock::new(),
            server_instance_id: uuid::Uuid::new_v4().to_string(),
        }))?;
        ctx.provide_as::<Sessions>(Arc::new(Sessions::new(ctx.clone())))?;
        ctx.provide_as::<SessionPermissions>(Arc::new(SessionPermissions::new(ctx.clone())))?;
        Ok(())
    }
}

pub struct AgentIndex {
    pub(crate) directory: Arc<AgentDirectory>,
    activity: Arc<ProcessActivity>,
    builder: AgentBuilder,
    session_defaults: SessionConfig,
    selects_models: bool,
    ctx: OnceLock<Ctx>,
    loader: OnceLock<(Loader, Ctx)>,
    startup_timeout: Duration,
    records: Option<Arc<SessionStore>>,
    session_store: Option<Arc<SessionStore>>,
    settings: Option<Arc<Settings>>,
    stopping: CancellationToken,
    #[cfg(feature = "testing")]
    #[cfg(feature = "testing")]
    close_hold: Arc<Mutex<Option<Arc<crate::CloseHold>>>>,
}
pub(crate) fn changes_nothing(request: &crate::agents::sessions::CallRequest) -> bool {
    matches!(
        (request.service.as_str(), request.method.as_str()),
        (
            "timelineContext",
            "waitPublished" | "waitDispatched" | "idle" | "lookup" | "state"
        ) | (
            "timeline",
            "branchId" | "ancestors" | "sequence" | "committed" | "hasPending" | "query"
        )
    )
}

pub(crate) async fn route_call(
    scope: &dim_agent_runtime::SessionScope,
    request: crate::agents::sessions::CallRequest,
) -> std::result::Result<Option<serde_json::Value>, RouteError> {
    match request.line_id {
        Some(line_id) => {
            scope
                .line_call(dim_agent_runtime::LineCall::new(
                    line_id,
                    request.service,
                    request.method,
                    request.args,
                ))
                .await
        }
        None => {
            scope
                .call(dim_agent_runtime::SessionCall::new(
                    request.service,
                    request.method,
                    request.args,
                ))
                .await
        }
    }
}

pub(crate) async fn configure_prompt(
    index: &AgentIndex,
    session_id: &str,
    line: &str,
    request: dim_agent_capabilities::prompt::PromptConfigure,
) -> std::result::Result<dim_agent_runtime::ConfigureOutcome, RouteError> {
    let routed =
        index
            .routed_session(session_id)
            .ok_or_else(|| RouteError::SessionUnavailable {
                session: session_id.to_owned(),
                reason: "the Session's scope is not provided".into(),
            })?;
    let reply = routed
        .scope()
        .line_call(dim_agent_runtime::LineCall::new(
            line,
            "prompt",
            "configure",
            vec![serde_json::to_value(request).expect("a prompt configure is data")],
        ))
        .await?;
    serde_json::from_value(reply.unwrap_or_default()).map_err(|error| RouteError::Owner {
        name: "prompt".into(),
        code: None,
        message: error.to_string(),
        data: None,
        reloading: false,
    })
}

fn held_line(
    routed: &dim_agent_runtime::RoutedSession,
    line: &str,
) -> dim_agent_runtime::Result<dim_agent_runtime::Line> {
    match routed.line(line) {
        Ok(line) => Ok(line),
        Err(error) => Err(match routed.selection(line) {
            dim_agent_runtime::LineSelection::Ended => AgentError::BranchEnded(line.to_owned()),
            dim_agent_runtime::LineSelection::Absent => AgentError::UnknownBranch(line.to_owned()),
            dim_agent_runtime::LineSelection::Closing | dim_agent_runtime::LineSelection::Live => {
                AgentError::Closed(error.to_string())
            }
        }),
    }
}

async fn session_history_page(
    line: &dim_agent_runtime::Line,
    branch: &str,
    after: u64,
    limit: usize,
    through: u64,
) -> dim_agent_runtime::Result<Vec<Arc<dim_agent_types::AgentEvent>>> {
    if after > 0 {
        line.batch_end(after).await?;
    }
    line.batch_end(through).await?;
    if after >= through || limit == 0 {
        return Ok(vec![]);
    }
    let mut from = after + 1;
    let mut wanted = limit;
    let mut events = Vec::new();
    loop {
        let reply = line
            .query(history_page_query(branch, from, through, wanted))
            .await?;
        let QueryOutput::Events { events: rows } = reply.result else {
            unreachable!("event selection returns events")
        };
        if rows.is_empty() {
            break;
        }
        events.extend(rows.into_iter().map(|row| row.event));
        let sequence = events.last().unwrap().sequence;
        if sequence >= through {
            break;
        }
        match line.batch_end(sequence).await {
            Ok(()) => break,
            Err(AgentError::InvalidInput(_)) => {}
            Err(error) => return Err(error),
        }
        from = sequence + 1;
        wanted = 1;
    }
    Ok(events)
}

async fn ended_page(
    session: &Session,
    branch: &str,
    after: u64,
    limit: usize,
    through: u64,
) -> dim_agent_runtime::Result<Vec<Arc<dim_agent_types::AgentEvent>>> {
    let events = session
        .session_service::<dim_agent_capabilities::timeline_tree::TimelineTree>()?
        .read(
            branch.to_owned(),
            TimelineQuery {
                scope: TimelineQueryScope::Branch,
                include_publishing: false,
                from: Some(TimelinePosition {
                    branch_id: branch.into(),
                    sequence: after.saturating_add(1),
                }),
                through: Some(through),
                query: QuerySpec {
                    filter: None,
                    select: QuerySelect::Events,
                    group_by: vec![],
                    pick: None,
                    order_by: vec![],
                },
                page: Some(QueryPage {
                    limit: std::num::NonZeroU64::new(limit as u64)
                        .unwrap_or(std::num::NonZeroU64::MIN),
                    after: None,
                }),
            },
        )
        .await?;
    let dim_agent_runtime::QueryOutput::Events { events } = events.result else {
        unreachable!("an event read answers events")
    };
    Ok(events.into_iter().map(|row| row.event).collect())
}

fn history_page_query(branch: &str, from: u64, through: u64, limit: usize) -> TimelineQuery {
    TimelineQuery {
        scope: TimelineQueryScope::Branch,
        include_publishing: false,
        from: Some(TimelinePosition {
            branch_id: branch.into(),
            sequence: from,
        }),
        through: Some(through),
        query: QuerySpec {
            filter: None,
            select: QuerySelect::Events,
            group_by: vec![],
            pick: None,
            order_by: vec![],
        },
        page: Some(QueryPage {
            limit: NonZeroU64::new(limit as u64).expect("a page keeps one fact"),
            after: None,
        }),
    }
}

impl AgentIndex {
    pub(crate) fn selects_models(&self) -> bool {
        self.selects_models
    }
    pub(crate) fn provider_service(&self) -> Option<Arc<ProviderService>> {
        self.selects_models
            .then(|| self.ctx.get()?.get::<ProviderService>())
            .flatten()
    }
    const SUMMARY_SCAN_MAX_FACTS: NonZeroU64 = NonZeroU64::new(256).unwrap();
    const SUMMARY_PREVIEW_CHARS: usize = 120;
    pub fn session_defaults(&self) -> &SessionConfig {
        &self.session_defaults
    }
    pub fn server_instance_id(&self) -> &str {
        &self.directory.server_instance_id
    }
    pub fn default_agent_id(&self) -> &str {
        self.directory
            .default_agent_id
            .get()
            .expect("AgentsPlugin apply fixed the default id")
    }
    #[cfg(feature = "testing")]
    pub(crate) fn hold_next_close(&self) -> Arc<crate::CloseHold> {
        let hold = Arc::new(crate::CloseHold::default());
        *self.close_hold.lock().expect("close hold") = Some(hold.clone());
        hold
    }
    #[cfg(feature = "testing")]
    pub(crate) fn uses(&self, id: &str) -> usize {
        self.directory.inner.lock().expect("agent index").uses(id)
    }
    pub fn default_host(&self) -> Option<Arc<AgentHost>> {
        self.host(Some(self.default_agent_id()))
    }
    pub fn hosts(&self) -> Vec<Arc<AgentHost>> {
        self.directory
            .inner
            .lock()
            .expect("agent index")
            .agents
            .values()
            .map(|entry| entry.host.clone())
            .collect()
    }
    pub fn host(&self, agent_id: Option<&str>) -> Option<Arc<AgentHost>> {
        let id =
            agent_id.or_else(|| self.directory.default_agent_id.get().map(|id| id.as_str()))?;
        self.directory
            .inner
            .lock()
            .expect("agent index")
            .agents
            .get(id)
            .map(|entry| entry.host.clone())
    }
    pub(crate) fn owner(&self, agent_id: &str) -> Option<Option<String>> {
        self.directory
            .inner
            .lock()
            .expect("agent index")
            .agents
            .get(agent_id)
            .map(|entry| entry.host.owner.clone())
    }
    pub(crate) async fn members(&self) -> dim_agent_runtime::Result<Option<Vec<(String, String)>>> {
        match &self.records {
            Some(records) => records.members().await.map(Some),
            None => Ok(None),
        }
    }
    pub(crate) fn unavailable_agent(&self, id: &str) -> Option<String> {
        self.directory
            .inner
            .lock()
            .expect("agent index")
            .unavailable_agents
            .get(id)
            .cloned()
    }
    pub(crate) fn unavailable_session(&self, id: &str) -> Option<String> {
        self.directory
            .inner
            .lock()
            .expect("agent index")
            .unavailable_sessions
            .get(id)
            .cloned()
    }
    pub fn session(&self, session_id: &str) -> Option<(Arc<AgentHost>, Session)> {
        let inner = self.directory.inner.lock().expect("agent index");
        for entry in inner.agents.values() {
            if let Some(session) = entry.host.agent.get_session(session_id) {
                return Some((entry.host.clone(), session));
            }
        }
        None
    }
    pub(crate) fn routed_session(&self, id: &str) -> Option<dim_agent_runtime::RoutedSession> {
        self.session(id)
            .and_then(|(host, _)| host.agent.routed_session(id))
    }
    pub(crate) fn host_line(
        host: &AgentHost,
        id: &str,
        line: &str,
    ) -> dim_agent_runtime::Result<dim_agent_runtime::Line> {
        let routed = host
            .agent
            .routed_session(id)
            .ok_or_else(|| AgentError::Closed(id.into()))?;
        held_line(&routed, line)
    }
    pub(crate) fn line(
        &self,
        id: &str,
        line: &str,
    ) -> dim_agent_runtime::Result<dim_agent_runtime::Line> {
        let routed = self
            .routed_session(id)
            .ok_or_else(|| AgentError::Closed(id.into()))?;
        held_line(&routed, line)
    }
    pub fn host_by_session(&self, session_id: &str) -> Option<Arc<AgentHost>> {
        self.directory
            .inner
            .lock()
            .expect("agent index")
            .owner(session_id)
    }
    pub fn version_of(&self, session_id: &str) -> Option<u32> {
        self.directory
            .inner
            .lock()
            .expect("agent index")
            .versions
            .get(session_id)
            .map(|(_, version)| *version)
    }
    pub fn insert_version(&self, session_id: &str, agent_id: &str, version: u32) {
        self.directory
            .inner
            .lock()
            .expect("agent index")
            .versions
            .insert(session_id.to_owned(), (agent_id.to_owned(), version));
    }
    pub fn remove_version(&self, session_id: &str) {
        if self.session_store.is_some() {
            if let Some((_, slot)) = self.owned_slot(session_id) {
                slot.closed.store(true, Ordering::Release);
            }
            return;
        }
        self.slot(session_id).closed.store(true, Ordering::Release);
        let mut inner = self.directory.inner.lock().unwrap();
        inner.versions.remove(session_id);
        inner.sessions.remove(session_id);
    }
    pub(crate) async fn close_session(&self, id: &str) -> dim_agent_runtime::Result<()> {
        #[cfg(feature = "testing")]
        let close_hold = self.close_hold.lock().expect("close hold").take();
        if let Some((_, slot)) = self.owned_slot(id) {
            slot.closing.store(true, Ordering::Release);
            #[cfg(feature = "testing")]
            if let Some(hold) = &close_hold {
                hold.admission.notify_one();
            }
            drop(slot.gate.clone().lock_owned().await);
        }
        let result = match self.session(id) {
            Some((_, session)) => session.close().await,
            None => match self
                .host_by_session(id)
                .and_then(|host| host.agent.get_session(id))
            {
                Some(session) => session.closed().await,
                None => Ok(()),
            },
        };
        #[cfg(feature = "testing")]
        if let Some(hold) = close_hold {
            hold.wait().await;
        }
        self.remove_version(id);
        self.directory.settle(id, None);
        result
    }
    pub fn retain_versions(&self) {
        if self.session_store.is_some() {
            return;
        }
        let hosts = self.hosts();
        let mut inner = self.directory.inner.lock().expect("agent index");
        let closing = inner.closing.clone();
        let Inner {
            versions,
            unavailable_sessions,
            sessions,
            ..
        } = &mut *inner;
        versions.retain(|session, (agent, _)| {
            unavailable_sessions.contains_key(session)
                || closing.contains_key(agent)
                || hosts.iter().any(|host| {
                    host.agent_id == *agent && host.agent.get_session(session).is_some()
                })
        });
        sessions.retain(|session, _| versions.contains_key(session));
    }
    pub fn session_count(&self) -> usize {
        self.hosts()
            .iter()
            .map(|host| host.agent.sessions().len())
            .sum()
    }
    pub(crate) fn running_sessions(&self) -> usize {
        self.hosts()
            .iter()
            .flat_map(|host| host.agent.sessions())
            .filter(|session| session.in_use().is_some())
            .count()
    }

    pub(crate) fn quiesce(&self) {
        let paused: Vec<_> = self
            .hosts()
            .iter()
            .flat_map(|host| host.agent.sessions())
            .filter_map(|session| session.pause_if_idle())
            .collect();
        self.directory
            .paused
            .lock()
            .expect("paused sessions")
            .extend(paused);
    }

    pub(crate) fn admission_ctx(&self) -> &Ctx {
        &self.directory.ctx
    }

    async fn hold_session_use(&self) -> dim_agent_runtime::Result<tokio_util::sync::DropGuard> {
        let (admitted_tx, admitted_rx) = tokio::sync::oneshot::channel::<()>();
        let release = CancellationToken::new();
        let wait = release.clone();
        let guard = release.drop_guard();
        let activity = self.activity.clone();
        let ctx = self.admission_ctx().clone();
        let task = tokio::spawn(async move {
            let _ = ProcessActivity::keep_typed(&activity, &ctx, move || async move {
                let _ = admitted_tx.send(());
                wait.cancelled().await;
            })
            .await;
        });
        if admitted_rx.await.is_err() {
            drop(guard);
            let _ = task.await;
            return Err(AgentError::Reloading("process admission".into()));
        }
        Ok(guard)
    }

    pub fn list(&self) -> Vec<AgentInfo> {
        self.hosts()
            .into_iter()
            .filter(|host| host.owner.is_none())
            .map(|host| AgentInfo {
                agent_id: host.agent_id.clone(),
                default: host.default,
                name: host.profile.name.clone(),
                description: host.profile.description.clone(),
                sessions: host.agent.sessions().len(),
            })
            .collect()
    }

    async fn install_default(self: &Arc<Self>) -> Result<(), AgentOpError> {
        let agent_id = self.default_agent_id().to_owned();
        if let Some(records) = &self.records
            && !self.directory.finished.swap(true, Ordering::SeqCst)
        {
            self.remove_unfinished(records).await;
        }
        let stored = match &self.records {
            Some(records) => records.agents().await?,
            None => vec![],
        };
        let owners = match &self.records {
            Some(records) => records.owners().await?,
            None => vec![],
        };
        if stored.is_empty() {
            if !self.running(&agent_id) {
                self.load(
                    agent_id,
                    true,
                    process_default(&self.session_defaults),
                    None,
                )
                .await?;
            }
        } else {
            for record in stored
                .into_iter()
                .filter(|record| !self.running(&record.id))
            {
                let profile = record
                    .profile
                    .and_then(|profile| self.check_profile(&profile).map(|_| profile))
                    .map(|profile| match record.default {
                        true => process_default(&self.session_defaults),
                        false => profile,
                    });
                let loaded = match profile {
                    Ok(profile) => self
                        .load(
                            record.id.clone(),
                            record.default,
                            profile,
                            record.owner.clone(),
                        )
                        .await
                        .map(|_| ())
                        .map_err(|error| error.to_string()),
                    Err(error) => Err(error),
                };
                if let Err(error) = loaded {
                    tracing::error!(agent_id=%record.id, %error, "Stored Agent is unavailable");
                    self.directory
                        .inner
                        .lock()
                        .expect("agent index")
                        .unavailable_agents
                        .insert(record.id, error);
                }
            }
        }
        for owner in owners {
            if let Some((agent_id, version)) = &owner.owner {
                self.insert_version(&owner.session_id, agent_id, *version);
            }
            if let Some(error) = owner.error {
                tracing::error!(session_id=%owner.session_id, %error, "Invalid Session ownership");
                self.directory
                    .inner
                    .lock()
                    .unwrap()
                    .unavailable_sessions
                    .insert(owner.session_id, error);
            }
        }
        Ok(())
    }

    fn running(&self, agent_id: &str) -> bool {
        self.directory
            .inner
            .lock()
            .expect("agent index")
            .instances
            .contains_key(agent_id)
    }
    pub(crate) fn closed(&self, id: &str) -> bool {
        self.directory.inner.lock().expect("agent index").closed(id)
    }
    pub(crate) fn session_available(&self, id: &str) -> bool {
        self.host_by_session(id).is_some() && !self.closed(id)
    }
    pub(crate) async fn history_page(
        &self,
        id: &str,
        branch: &str,
        after: u64,
        limit: usize,
        through: u64,
    ) -> dim_agent_runtime::Result<Vec<Arc<dim_agent_types::AgentEvent>>> {
        let (_, session) = self
            .session(id)
            .ok_or_else(|| AgentError::Closed(id.into()))?;
        if session.is_unloading() {
            return Err(AgentError::Storage("Session is unloading".into()));
        }
        let line = match ended_head(&session, branch) {
            Ok(Some(_)) => None,
            _ => self.line(id, branch).ok(),
        };
        let Some(line) = line else {
            return ended_page(&session, branch, after, limit, through).await;
        };
        match session_history_page(&line, branch, after, limit, through).await {
            Err(AgentError::UnknownBranch(_) | AgentError::BranchEnded(_)) => {
                ended_page(&session, branch, after, limit, through).await
            }
            page => page,
        }
    }
    pub(crate) fn has_session_store(&self) -> bool {
        self.session_store.is_some()
    }
    pub(crate) async fn catalog_updated_at(
        &self,
        session: &str,
    ) -> dim_agent_runtime::Result<Option<u64>> {
        match &self.session_store {
            Some(store) => store.catalog_updated_at(session).await,
            None => Ok(None),
        }
    }
    fn slot(&self, id: &str) -> Arc<SessionSlot> {
        self.directory
            .inner
            .lock()
            .unwrap()
            .sessions
            .entry(id.to_owned())
            .or_default()
            .clone()
    }
    fn owned_slot(&self, id: &str) -> Option<(Arc<AgentHost>, Arc<SessionSlot>)> {
        let mut inner = self.directory.inner.lock().expect("agent index");
        let host = inner.owner(id)?;
        let slot = inner.sessions.entry(id.to_owned()).or_default().clone();
        Some((host, slot))
    }
    pub(crate) async fn acquire(&self, id: &str) -> dim_agent_runtime::Result<SessionUse> {
        self.acquire_checked(id, None).await
    }

    pub(crate) async fn acquire_checked(
        &self,
        id: &str,
        expected_cwd: Option<&std::path::Path>,
    ) -> dim_agent_runtime::Result<SessionUse> {
        let activity = Arc::new(self.hold_session_use().await?);
        if let Some(reason) = self.unavailable_session(id) {
            return Err(AgentError::Storage(reason));
        }
        let Some((host, slot)) = self.owned_slot(id) else {
            if let Some(store) = &self.session_store
                && store.has_records(id).await?
            {
                return Err(AgentError::Storage(format!(
                    "Session {id} has no available owner"
                )));
            }
            return Err(AgentError::Closed(id.into()));
        };
        if self.stopping.is_cancelled() {
            return Err(AgentError::Reloading("process admission".into()));
        }
        let gate = tokio::select! {
            biased;
            _ = self.stopping.cancelled() => {
                return Err(AgentError::Reloading("process admission".into()));
            }
            gate = slot.gate.clone().lock_owned() => gate,
        };
        if slot.closed.load(Ordering::Acquire) {
            return Err(AgentError::Closed(id.into()));
        }
        if self.stopping.is_cancelled() {
            return Err(AgentError::Reloading("process admission".into()));
        }
        let (session, _gate, activity) = match host.agent.get_session(id) {
            Some(session) => {
                if let Some(expected) = expected_cwd
                    && std::path::Path::new(&session.config().cwd) != expected
                    && !tokio::fs::canonicalize(&session.config().cwd)
                        .await
                        .is_ok_and(|actual| actual == expected)
                {
                    return Err(AgentError::InvalidInput(
                        "Session cwd does not match expectedCwd".into(),
                    ));
                }
                (session, gate, activity)
            }
            None if self.session_store.is_some() => {
                if slot.closing.load(Ordering::Acquire) {
                    return Err(AgentError::Closed(id.into()));
                }
                let mut ownership = None;
                if self.settings.is_some() || expected_cwd.is_some() {
                    let config = self
                        .session_store
                        .as_ref()
                        .unwrap()
                        .session_config(id)
                        .await?
                        .ok_or_else(|| AgentError::Storage(format!("unknown session {id}")))?;
                    if let Some(expected) = expected_cwd
                        && std::path::Path::new(&config.cwd) != expected
                        && !tokio::fs::canonicalize(&config.cwd)
                            .await
                            .is_ok_and(|actual| actual == expected)
                    {
                        return Err(AgentError::InvalidInput(
                            "Session cwd does not match expectedCwd".into(),
                        ));
                    }
                    if let Some(settings) = &self.settings {
                        settings
                            .authorize_project(
                                crate::settings::AuthorizeProject {
                                    cwd: config.cwd.clone(),
                                },
                                dim_agent_capabilities::host::cancelled_on(&self.stopping),
                            )
                            .await
                            .map_err(|error| {
                                AgentError::fault("project authorization", error.to_string())
                            })?;
                        ownership = Some(self.directory.own(id, &host.agent_id, &config.cwd));
                    }
                }
                let version = self
                    .version_of(id)
                    .unwrap_or(crate::protocol::PROTOCOL_VERSION);
                let host = host.clone();
                let slot = slot.clone();
                let restoring = id.to_owned();
                let ctx = self
                    .ctx
                    .get()
                    .expect("AgentsPlugin apply sets its context")
                    .clone();
                tokio::spawn(async move {
                    let session = host
                        .agent
                        .restore_session(
                            restoring.clone(),
                            RestoreSessionOptions::default().protocol_version(version),
                        )
                        .await?;
                    if slot.closing.load(Ordering::Acquire) {
                        if let Err(error) = session.close().await {
                            tracing::warn!(%error, session_id = %restoring, "Restored Session close failed");
                        }
                        return Err(AgentError::Closed(restoring));
                    }
                    if let Some(ownership) = ownership {
                        tokio::spawn(ownership.when_closed(session.closed()));
                    }
                    ctx.parallel(SessionRestored {
                        agent_id: host.agent_id.clone(),
                        session_id: restoring,
                    })
                    .await?;
                    Ok::<_, AgentError>((session, gate, activity))
                })
                .await
                .map_err(|error| AgentError::fault("Session restoration", error.to_string()))
                .and_then(|restored| restored)?
            }
            None => return Err(AgentError::Closed(id.into())),
        };
        slot.uses.fetch_add(1, Ordering::AcqRel);
        slot.acquired.fetch_add(1, Ordering::AcqRel);
        Ok(SessionUse {
            host,
            session,
            slot: slot.clone(),
            _activity: activity,
        })
    }
    async fn unload_idle(&self, marks: &mut HashMap<String, (Arc<SessionSlot>, u64)>) {
        let _ = ProcessActivity::keep_typed(&self.activity, self.admission_ctx(), || async {
            let mut next = HashMap::new();
            for host in self.hosts() {
                for session in host.agent.sessions() {
                    if self.stopping.is_cancelled() {
                        return;
                    }
                    let id = session.id();
                    let Some(slot) = self
                        .directory
                        .inner
                        .lock()
                        .expect("agent index")
                        .sessions
                        .get(id)
                        .cloned()
                    else {
                        continue;
                    };
                    let acquired = slot.acquired.load(Ordering::Acquire);
                    if slot.closed.load(Ordering::Acquire) || slot.uses.load(Ordering::Acquire) > 0
                    {
                        continue;
                    }
                    if marks.get(id).is_some_and(|(_, marked)| *marked == acquired)
                        && let Ok(_gate) = slot.gate.try_lock()
                        && slot.acquired.load(Ordering::Acquire) == acquired
                    {
                        match session.unload_if_idle().await {
                            Ok(true) => {
                                tracing::debug!(session_id = id, "Idle Session unloaded");
                                self.directory.settle(id, None);
                                continue;
                            }
                            Ok(false) => {}
                            Err(error) => {
                                tracing::warn!(session_id = id, %error, "Idle Session unload failed");
                                continue;
                            }
                        }
                    }
                    next.insert(id.to_owned(), (slot, acquired));
                }
            }
            *marks = next;
            self.directory.inner.lock().expect("agent index").sweep();
        })
        .await;
    }

    pub(crate) async fn session_catalog(
        &self,
        request: crate::protocol::Catalog,
        agent: Option<String>,
        version: u32,
        cancel: CancellationToken,
    ) -> dim_agent_runtime::Result<crate::protocol::CatalogResult> {
        let store = self
            .session_store
            .as_ref()
            .ok_or_else(|| AgentError::InvalidInput("a catalog needs the native store".into()))?;
        let hosts = self
            .hosts()
            .into_iter()
            .map(|host| host.agent_id.clone())
            .collect();
        let closed: HashSet<String> = self
            .directory
            .inner
            .lock()
            .expect("agent index")
            .sessions
            .iter()
            .filter(|(_, slot)| slot.closed.load(Ordering::Acquire))
            .map(|(id, _)| id.clone())
            .collect();
        let excluded: Vec<String> = if request.include_closed {
            Vec::new()
        } else {
            closed.iter().cloned().collect()
        };
        let stop = cancel.clone();
        let mut page = store
            .catalog(
                request,
                agent,
                version,
                hosts,
                excluded,
                Arc::new(move || {
                    let stop = stop.clone();
                    Box::pin(async move {
                        stop.cancelled().await;
                        Ok(())
                    })
                }),
            )
            .await?;
        for summary in &mut page.sessions {
            summary.closed = closed.contains(&summary.session.session_id);
            let Some((_, session)) = self.session(&summary.session.session_id) else {
                summary.attention = Some(SessionAttention::default());
                continue;
            };
            summary.attention = Some(SessionAttention::read(&session));
            if let Ok(directory) = crate::session_tree::directory(&session) {
                summary.branches = Some(crate::protocol::BranchSummary::from_directory(&directory));
            }
            match default_line(&session).and_then(|default| {
                self.line(&summary.session.session_id, &default)
                    .and_then(|line| line.context().state())
            }) {
                Ok(state) => summary.session.running = state.running,
                Err(_) if session.is_unloading() => {}
                Err(error) => {
                    tracing::warn!(session_id=%summary.session.session_id, %error, "Session state was not read for the catalog");
                }
            }
        }
        let managed = self.ctx.get().and_then(|ctx| ctx.get::<ManagedWorktrees>());
        if !page.sessions.is_empty()
            && let Some(managed) = &managed
        {
            let sessions: Vec<String> = page
                .sessions
                .iter()
                .map(|summary| summary.session.session_id.clone())
                .collect();
            match managed.session_sources(&sessions, &cancel).await {
                Ok(sources) => {
                    let sources: HashMap<_, _> = sources.into_iter().collect();
                    for summary in &mut page.sessions {
                        summary.source_cwd = sources.get(&summary.session.session_id).cloned();
                    }
                }
                Err(crate::worktrees::WorktreeError::Interrupted(reason)) => {
                    return Err(AgentError::Cancelled(reason));
                }
                Err(error) => {
                    tracing::warn!(
                        error = error.message(),
                        "worktree sources were not read for the catalog"
                    );
                }
            }
        }
        Ok(page)
    }

    pub(crate) async fn session_workspace_summaries(
        &self,
        request: crate::protocol::WorkspaceSummaries,
        version: u32,
        cancel: CancellationToken,
    ) -> dim_agent_runtime::Result<crate::protocol::WorkspaceSummariesResult> {
        let store = self.session_store.as_ref().ok_or_else(|| {
            AgentError::InvalidInput("a workspace aggregate needs the native store".into())
        })?;
        let hosts = self
            .hosts()
            .into_iter()
            .map(|host| host.agent_id.clone())
            .collect();
        let closed: Vec<String> = self
            .directory
            .inner
            .lock()
            .expect("agent index")
            .sessions
            .iter()
            .filter(|(_, slot)| slot.closed.load(Ordering::Acquire))
            .map(|(id, _)| id.clone())
            .collect();
        store
            .workspace_summaries(request, version, hosts, closed, cancel)
            .await
    }

    pub(crate) async fn session_record(
        &self,
        host: &AgentHost,
        session: &Session,
        version: u32,
    ) -> dim_agent_runtime::Result<crate::protocol::SessionRecord> {
        let title = match (&self.session_store, version >= 3) {
            (_, false) => None,
            (Some(store), true) => Some(match store.metadata(session.id()).await {
                Ok(metadata) => metadata.into(),
                Err(_) => crate::storage::TitleFields::default(),
            }),
            (None, true) => Some(crate::storage::TitleFields::default()),
        };
        let (origin, parent_session_id) = match (&self.session_store, version >= 3) {
            (Some(store), true) => match store.creation_record(session.id()).await {
                Ok((origin, parent)) => (Some(origin), parent),
                Err(_) => (None, None),
            },
            _ => (None, None),
        };
        let default = default_line(session)?;
        let line = self.line(session.id(), &default)?;
        let state = line.context().state().ok();
        Ok(crate::protocol::SessionRecord {
            info: crate::protocol::SessionInfo {
                session_id: session.id().to_owned(),
                cwd: session.config().cwd.clone(),
                model: dim_agent_types::ModelId {
                    provider_id: session.config().model.provider_id.clone(),
                    model_id: session.config().model.model_id.clone(),
                },
                created_at: session.created_at(),
                running: state.as_ref().is_some_and(|state| state.running),
                sequence: self.line(session.id(), ROOT_BRANCH_ID)?.sequence(),
                attached_clients: 0,
                agent_id: (version >= 3).then(|| host.agent_id.clone()),
                origin,
                parent_session_id,
                title,
            },
            default_branch: crate::protocol::BranchCursor {
                sequence: line.sequence(),
                branch_id: default,
            },
            turn_id: if version >= 3 {
                state.and_then(|state| state.turn_id)
            } else {
                None
            },
        })
    }

    pub(crate) async fn session_summary(
        &self,
        id: &str,
        cutoff: SummaryCutoff,
        created_at: u64,
    ) -> dim_agent_runtime::Result<(Option<String>, u64)> {
        let query = TimelineQuery {
            scope: TimelineQueryScope::Branch,
            from: None,
            through: Some(cutoff.preview_through),
            include_publishing: false,
            query: QuerySpec {
                filter: Some(QueryFilter::In {
                    value: QueryOperand::Field {
                        path: "kind".into(),
                    },
                    values: vec!["input/message".into()],
                }),
                select: QuerySelect::Fields {
                    fields: vec![
                        "data.user.content[].type".into(),
                        "data.user.content[].text".into(),
                    ],
                },
                group_by: vec![],
                pick: None,
                order_by: vec![],
            },
            page: Some(QueryPage {
                limit: Self::SUMMARY_SCAN_MAX_FACTS,
                after: None,
            }),
        };
        let result = self
            .branch_query(id, ROOT_BRANCH_ID, cutoff.preview_through, query)
            .await?;
        let QueryOutput::Rows { rows } = result else {
            unreachable!("field selection returns rows")
        };
        let preview = rows
            .iter()
            .find_map(|row| match row.values.as_slice() {
                [QueryValue::Missing, QueryValue::Missing] => None,
                [
                    QueryValue::Elements { values: kinds },
                    QueryValue::Elements { values: texts },
                ] => Some((kinds, texts)),
                _ => unreachable!("user content projections retain array positions"),
            })
            .and_then(|(kinds, texts)| {
                let text = kinds
                    .iter()
                    .zip(texts)
                    .filter_map(|(kind, text)| match (kind, text) {
                        (
                            QueryValue::Value {
                                value: serde_json::Value::String(kind),
                            },
                            QueryValue::Value {
                                value: serde_json::Value::String(text),
                            },
                        ) if kind == "text" => Some(text.as_str()),
                        _ => None,
                    })
                    .collect::<Vec<_>>()
                    .join("\n");
                (!text.is_empty())
                    .then(|| crate::storage::truncate_preview(&text, Self::SUMMARY_PREVIEW_CHARS))
            });
        let latest = self
            .latest_activity(id, &cutoff.default, cutoff.activity_through)
            .await?;
        let opening = if latest.is_none() && cutoff.default != ROOT_BRANCH_ID {
            self.opening_time(id, &cutoff.default, cutoff.activity_through)
                .await?
        } else {
            None
        };
        let updated_at =
            crate::storage::activity_time(latest, opening, &cutoff.default, || Ok(created_at))?;
        Ok((preview, updated_at))
    }

    async fn latest_activity(
        &self,
        id: &str,
        default: &str,
        through: u64,
    ) -> dim_agent_runtime::Result<Option<u64>> {
        let query = TimelineQuery {
            scope: TimelineQueryScope::Branch,
            from: None,
            through: Some(through),
            include_publishing: false,
            query: QuerySpec {
                filter: Some(QueryFilter::And {
                    conditions: vec![
                        QueryFilter::In {
                            value: QueryOperand::Field {
                                path: "kind".into(),
                            },
                            values: crate::storage::ACTIVITY_KINDS
                                .iter()
                                .map(|kind| (*kind).into())
                                .collect(),
                        },
                        QueryFilter::Or {
                            conditions: vec![
                                QueryFilter::Not {
                                    condition: Box::new(QueryFilter::In {
                                        value: QueryOperand::Field {
                                            path: "kind".into(),
                                        },
                                        values: vec!["input/message".into()],
                                    }),
                                },
                                QueryFilter::Present {
                                    value: QueryOperand::Field {
                                        path: "data.user".into(),
                                    },
                                },
                            ],
                        },
                    ],
                }),
                select: QuerySelect::Fields {
                    fields: vec!["create_at".into()],
                },
                group_by: vec![],
                pick: Some(QueryPick::Last),
                order_by: vec![],
            },
            page: Some(QueryPage {
                limit: NonZeroU64::MIN,
                after: None,
            }),
        };
        let result = self.branch_query(id, default, through, query).await?;
        let QueryOutput::Rows { rows } = result else {
            unreachable!("field selection returns rows")
        };
        Ok(rows.first().map(Self::event_timestamp))
    }

    async fn opening_time(
        &self,
        id: &str,
        branch: &str,
        through: u64,
    ) -> dim_agent_runtime::Result<Option<u64>> {
        let query = TimelineQuery {
            scope: TimelineQueryScope::Branch,
            from: None,
            through: Some(through),
            include_publishing: false,
            query: QuerySpec {
                filter: None,
                select: QuerySelect::Fields {
                    fields: vec!["create_at".into()],
                },
                group_by: vec![],
                pick: Some(QueryPick::First),
                order_by: vec![],
            },
            page: Some(QueryPage {
                limit: NonZeroU64::MIN,
                after: None,
            }),
        };
        let result = self.branch_query(id, branch, through, query).await?;
        let QueryOutput::Rows { rows } = result else {
            unreachable!("field selection returns rows")
        };
        Ok(rows.first().map(Self::event_timestamp))
    }

    async fn branch_query(
        &self,
        id: &str,
        branch: &str,
        through: u64,
        query: TimelineQuery,
    ) -> dim_agent_runtime::Result<QueryOutput> {
        let loaded = match self.session(id) {
            Some((_, session)) => match self.line(id, branch) {
                Ok(line) => match line.query(query.clone()).await {
                    Ok(reply) => Some(reply.result),
                    Err(_) if session.is_unloading() => None,
                    Err(error) => return Err(error),
                },
                Err(_) if session.is_unloading() => None,
                Err(error) => return Err(error),
            },
            None => None,
        };
        if let Some(result) = loaded {
            return Ok(result);
        }
        let store = self
            .session_store
            .as_ref()
            .ok_or_else(|| AgentError::Closed(id.into()))?;
        let scope = TimelineReadScope {
            key: TimelineKey {
                session_id: id.into(),
                branch_id: branch.into(),
            },
            through,
            segments: vec![TimelineReadSegment {
                branch_id: branch.into(),
                from: 1,
                through,
                stored_through: through,
                tail: vec![],
            }],
        };
        Ok(store.query(&scope, &query.query, query.page).await?.result)
    }

    fn event_timestamp(row: &QueryRow) -> u64 {
        let [QueryValue::Value { value: timestamp }] = row.values.as_slice() else {
            unreachable!("event has a creation timestamp")
        };
        timestamp
            .as_u64()
            .expect("event creation timestamp is unsigned")
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "the owner signature mirrors the fields the Session is created with"
    )]
    pub(crate) async fn prepare_session(
        &self,
        host: &AgentHost,
        config: &SessionConfig,
        version: u32,
        leader: Option<&str>,
        origin: SessionOrigin,
        worktree: Option<PreparedWorktree>,
        launch: Option<LaunchKeyInput>,
    ) -> Option<(String, CreateSessionOptions, Option<ProjectOwnership>)> {
        let store = self.session_store.clone()?;
        let stored = config.clone();
        let agent_id = host.agent_id.clone();
        let leader = leader.map(str::to_owned);
        Some(
            self.prepared(config.cwd.clone(), &host.agent_id, move |id| {
                Box::pin(async move {
                    store
                        .create_owned_session_with_launch(
                            &id,
                            &stored,
                            &agent_id,
                            version,
                            leader.as_deref(),
                            origin,
                            worktree,
                            launch,
                        )
                        .await
                })
            }),
        )
    }
    fn prepared<F>(
        &self,
        cwd: String,
        agent: &str,
        step: F,
    ) -> (String, CreateSessionOptions, Option<ProjectOwnership>)
    where
        F: FnOnce(String) -> BoxFuture<'static, dim_agent_runtime::Result<()>> + Send + 'static,
    {
        let id = uuid::Uuid::new_v4().to_string();
        let settings = self.settings.clone();
        let stopping = self.stopping.clone();
        let ownership = settings
            .as_ref()
            .map(|_| self.directory.own(&id, agent, &cwd));
        let options = CreateSessionOptions::default().prepare(id.clone(), move |id: String| {
            Box::pin(async move {
                if let Some(settings) = settings {
                    settings
                        .authorize_project(
                            crate::settings::AuthorizeProject { cwd },
                            dim_agent_capabilities::host::cancelled_on(&stopping),
                        )
                        .await
                        .map_err(|error| {
                            AgentError::fault("project authorization", error.to_string())
                        })?;
                }
                step(id).await
            })
        });
        (id, options, ownership)
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "the owner signature mirrors the fields the Session is created with"
    )]
    pub(crate) async fn create_with_worktree<F>(
        self: &Arc<Self>,
        host: &Arc<AgentHost>,
        config: SessionConfig,
        version: u32,
        origin: SessionOrigin,
        request: Option<CreateWorktree>,
        launch: Option<LaunchKeyInput>,
        finish: F,
    ) -> Result<(Session, Option<CreatedWorktreeReply>), CreateSessionError>
    where
        F: FnOnce(Session) -> BoxFuture<'static, Result<(), CreateSessionError>> + Send + 'static,
    {
        Ok(self
            .start_with_worktree(host, config, version, origin, request, launch, finish)
            .await?
            .adopt())
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "the owner signature mirrors the fields the Session is created with"
    )]
    pub(crate) async fn start_with_worktree<F>(
        self: &Arc<Self>,
        host: &Arc<AgentHost>,
        mut config: SessionConfig,
        version: u32,
        origin: SessionOrigin,
        request: Option<CreateWorktree>,
        launch: Option<LaunchKeyInput>,
        finish: F,
    ) -> Result<PendingSession, CreateSessionError>
    where
        F: FnOnce(Session) -> BoxFuture<'static, Result<(), CreateSessionError>> + Send + 'static,
    {
        let Some(request) = request else {
            let started = self
                .start_session(host, config, version, origin, None, launch, finish)
                .await?;
            return Ok(PendingSession::Session(started));
        };
        let Some(managed) = self.ctx.get().and_then(|ctx| ctx.get::<ManagedWorktrees>()) else {
            return Err(CreateSessionError::Worktree(WorktreeError::Unavailable(
                "This daemon has no managed worktree root".into(),
            )));
        };
        let source = PathBuf::from(&config.cwd);
        let index = self.clone();
        let host = host.clone();
        let created = managed
            .create(source, request.base, request.branch, move |created| {
                let reply = created.reply();
                let prepared = created.prepared.clone();
                let index = index.clone();
                let host = host.clone();
                Box::pin(async move {
                    config.cwd = prepared.subtree.to_string_lossy().into_owned();
                    let mut launch = launch;
                    if let Some(input) = &mut launch {
                        input.worktree = serde_json::to_string(&reply).ok();
                    }
                    index
                        .start_session(
                            &host,
                            config,
                            version,
                            origin,
                            Some(prepared),
                            launch,
                            finish,
                        )
                        .await
                })
            })
            .await;
        match created {
            Ok(creation) => Ok(PendingSession::Worktree(Box::new(creation))),
            Err(WorktreeCreateError::Worktree(error)) => Err(CreateSessionError::Worktree(error)),
            Err(WorktreeCreateError::Start(error)) => Err(error),
        }
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "the owner signature mirrors the fields the Session is created with"
    )]
    async fn start_session<F>(
        self: &Arc<Self>,
        host: &Arc<AgentHost>,
        config: SessionConfig,
        version: u32,
        origin: SessionOrigin,
        worktree: Option<PreparedWorktree>,
        launch: Option<LaunchKeyInput>,
        finish: F,
    ) -> Result<StartedSession, CreateSessionError>
    where
        F: FnOnce(Session) -> BoxFuture<'static, Result<(), CreateSessionError>> + Send + 'static,
    {
        let session = self
            .create_session_with_launch(host, config, version, None, origin, worktree, launch)
            .await
            .map_err(CreateSessionError::Agent)?;
        let mut cleanup = SessionCleanup::armed(self, session.id());
        if let Err(error) = finish(session.clone()).await {
            if let Err(delete) = self.delete(session.id()).await {
                cleanup.disarm();
                return Err(CreateSessionError::Agent(delete));
            }
            cleanup.disarm();
            return Err(error);
        }
        Ok(StartedSession { session, cleanup })
    }

    pub(crate) async fn reclaim_launch_key(
        &self,
        launch_id: String,
        fingerprint: String,
        expected_created_at_ms: i64,
        now_ms: i64,
        lease_ms: i64,
    ) -> dim_agent_runtime::Result<Option<LaunchKeyRecord>> {
        let store = self
            .records
            .as_ref()
            .ok_or_else(|| AgentError::InvalidInput("launchId requires the native store".into()))?;
        store
            .reclaim_launch_key(
                launch_id,
                fingerprint,
                expected_created_at_ms,
                now_ms,
                lease_ms,
            )
            .await
    }

    pub(crate) fn launch_flights(&self) -> Option<Arc<Mutex<HashMap<String, u64>>>> {
        self.records
            .as_ref()
            .map(|records| records.launch_flights())
    }

    pub(crate) async fn launch_key(
        &self,
        launch_id: String,
    ) -> dim_agent_runtime::Result<Option<LaunchKeyRecord>> {
        let store = self
            .records
            .as_ref()
            .ok_or_else(|| AgentError::InvalidInput("launchId requires the native store".into()))?;
        store.launch_key(launch_id).await
    }

    pub(crate) async fn reserve_launch_key(
        &self,
        launch_id: String,
        fingerprint: String,
        now_ms: i64,
    ) -> dim_agent_runtime::Result<Option<LaunchKeyRecord>> {
        let store = self
            .records
            .as_ref()
            .ok_or_else(|| AgentError::InvalidInput("launchId requires the native store".into()))?;
        store
            .reserve_launch_key(launch_id, fingerprint, now_ms)
            .await
    }

    pub(crate) async fn delete_launch_key(
        &self,
        launch_id: String,
        session_id: String,
        created_at_ms: i64,
    ) -> dim_agent_runtime::Result<()> {
        let store = self
            .records
            .as_ref()
            .ok_or_else(|| AgentError::InvalidInput("launchId requires the native store".into()))?;
        store
            .delete_launch_key(launch_id, session_id, created_at_ms)
            .await
    }

    pub(crate) async fn set_launch_published(
        &self,
        launch_id: String,
        session_id: String,
    ) -> dim_agent_runtime::Result<()> {
        let store = self
            .records
            .as_ref()
            .ok_or_else(|| AgentError::InvalidInput("launchId requires the native store".into()))?;
        store.set_launch_published(launch_id, session_id).await
    }

    pub(crate) async fn release_launch_key(
        &self,
        launch_id: String,
        reserved_at_ms: i64,
    ) -> dim_agent_runtime::Result<()> {
        let store = self
            .records
            .as_ref()
            .ok_or_else(|| AgentError::InvalidInput("launchId requires the native store".into()))?;
        store.release_launch_key(launch_id, reserved_at_ms).await
    }

    pub(crate) async fn create_session(
        &self,
        host: &AgentHost,
        config: SessionConfig,
        version: u32,
        leader: Option<&str>,
        origin: SessionOrigin,
        worktree: Option<PreparedWorktree>,
    ) -> dim_agent_runtime::Result<Session> {
        self.create_session_with_launch(host, config, version, leader, origin, worktree, None)
            .await
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "the owner signature mirrors the fields the Session is created with"
    )]
    pub(crate) async fn create_session_with_launch(
        &self,
        host: &AgentHost,
        config: SessionConfig,
        version: u32,
        leader: Option<&str>,
        origin: SessionOrigin,
        worktree: Option<PreparedWorktree>,
        launch: Option<LaunchKeyInput>,
    ) -> dim_agent_runtime::Result<Session> {
        ProcessActivity::keep_typed(&self.activity, self.admission_ctx(), || async {
            let mut config = config;
            config.exclude_codemode_below(version);
            match self
                .prepare_session(host, &config, version, leader, origin, worktree, launch)
                .await
            {
                Some((id, options, ownership)) => {
                    let creation = host.agent.create_session(config, options);
                    self.admit(&id, &host.agent_id, version, creation, ownership)
                        .await
                }
                None => match host.agent.create_session(config, Default::default()).await {
                    Ok(session) => {
                        self.insert_version(session.id(), &host.agent_id, version);
                        Ok(session)
                    }
                    Err(error) => Err(error),
                },
            }
        })
        .await
        .map_err(|_| AgentError::Reloading("process admission".into()))?
    }
    pub(crate) async fn admit(
        &self,
        id: &str,
        agent_id: &str,
        version: u32,
        creation: impl Future<Output = dim_agent_runtime::Result<Session>>,
        ownership: Option<ProjectOwnership>,
    ) -> dim_agent_runtime::Result<Session> {
        ProcessActivity::keep_typed(&self.activity, self.admission_ctx(), || async {
            let slot = self.slot(id);
            let gate = slot.gate.lock().await;
            let created = creation.await;
            match &created {
                Ok(session) => {
                    self.insert_version(id, agent_id, version);
                    if let Some(ownership) = ownership {
                        tokio::spawn(ownership.when_closed(session.closed()));
                    }
                }
                Err(_) => {
                    drop(gate);
                    drop(slot);
                    drop(ownership);
                    self.directory.inner.lock().expect("agent index").sweep();
                }
            }
            created
        })
        .await
        .map_err(|_| AgentError::Reloading("process admission".into()))?
    }
    pub(crate) async fn call(
        &self,
        request: crate::agents::sessions::CallRequest,
        row: Option<&tokio_util::sync::CancellationToken>,
    ) -> std::result::Result<Option<serde_json::Value>, RouteError> {
        let id = request.session_id.clone();
        if self.stopping.is_cancelled() {
            return Err(RouteError::SessionReloading(id));
        }
        let used = self.acquire(&id).await.map_err(|error| match error {
            AgentError::Reloading(_) => RouteError::SessionReloading(id.clone()),
            AgentError::Closed(closed) if self.stopping.is_cancelled() => {
                RouteError::SessionReloading(closed)
            }
            AgentError::Closed(_) => RouteError::NoSession(id.clone()),
            error => RouteError::SessionUnavailable {
                session: id.clone(),
                reason: error.to_string(),
            },
        })?;
        let session = &used.session;
        if session.is_closing() {
            return Err(RouteError::SessionClosing(id));
        }
        let writes = request.service == "timelineContext"
            && matches!(request.method.as_str(), "input" | "inputIfHead" | "inputs");
        if writes
            && (self.stopping.is_cancelled()
                || row.is_some_and(tokio_util::sync::CancellationToken::is_cancelled))
        {
            return Err(RouteError::SessionReloading(id));
        }
        let Some(routed) = used.host.agent.routed_session(&id) else {
            return Err(if session.is_closing() {
                RouteError::SessionClosing(id)
            } else {
                RouteError::SessionUnavailable {
                    session: id,
                    reason: "the Session's scope is not provided".into(),
                }
            });
        };
        let scope = routed.scope().clone();
        route_call(&scope, request).await
    }
    pub(crate) async fn delete(&self, id: &str) -> dim_agent_runtime::Result<bool> {
        ProcessActivity::keep_typed(&self.activity, self.admission_ctx(), || async {
            dim_agent_runtime::check_session_id(id)?;
            let slot = self.slot(id);
            let gate = slot.gate.lock().await;
            let removed = self.remove_locked(id, &slot).await?;
            let deleted = removed.deleted;
            drop(gate);
            drop(slot);
            self.directory.inner.lock().expect("agent index").sweep();
            self.announce(removed).await;
            Ok(deleted)
        })
        .await
        .map_err(|_| AgentError::Reloading("process admission".into()))?
    }

    pub(crate) async fn delete_if_inactive(
        &self,
        id: &str,
    ) -> dim_agent_runtime::Result<DeleteOutcome> {
        dim_agent_runtime::check_session_id(id)?;
        let slot = self.slot(id);
        let gate = slot.gate.lock().await;
        let (outcome, removed) = match self.in_use_reason(id).await? {
            Some(reason) => (DeleteOutcome::InUse(reason), None),
            None => {
                let removed = self.remove_locked(id, &slot).await?;
                (DeleteOutcome::Removed(removed.deleted), Some(removed))
            }
        };
        drop(gate);
        drop(slot);
        self.directory.inner.lock().expect("agent index").sweep();
        if let Some(removed) = removed {
            self.announce(removed).await;
        }
        Ok(outcome)
    }

    async fn remove_locked(
        &self,
        id: &str,
        slot: &Arc<SessionSlot>,
    ) -> dim_agent_runtime::Result<Removed> {
        if let Some(records) = &self.records {
            for member in records.led_members(id).await? {
                Box::pin(self.delete(&member)).await?;
            }
            for agent_id in records.owned_agents(id).await? {
                let _ = self.close(&agent_id).await;
                records.delete(&agent_id).await?;
            }
        }
        let loaded = self
            .host_by_session(id)
            .and_then(|host| host.agent.get_session(id));
        if let Some(session) = &loaded {
            slot.closed.store(true, Ordering::Release);
            if let Err(error) = session.close().await {
                tracing::error!(%error, session_id = id, "Session cleanup failed before its delete");
            }
        }
        self.directory.settle(id, None);
        let unloaded = loaded.is_none() && !slot.closed.load(Ordering::Acquire);
        let recorded_owner = match &self.session_store {
            Some(store) => store.owner(id).await?,
            None => None,
        };
        let stored = match &self.session_store {
            Some(store) => store.delete_session(id).await?,
            None => false,
        };
        let deleted = stored || (self.session_store.is_none() && loaded.is_some());
        let owner = {
            let mut inner = self.directory.inner.lock().expect("agent index");
            let owner = inner.versions.remove(id);
            inner.unavailable_sessions.remove(id);
            if stored || slot.closed.load(Ordering::Acquire) {
                slot.closed.store(true, Ordering::Release);
                slot.deleted.store(true, Ordering::Release);
            }
            owner
        };
        if let Some((agent_id, _)) = &owner {
            let agent_id = agent_id.clone();
            self.release_owned(&agent_id).await;
        }
        let mut notices = Vec::new();
        if let Some((agent_id, _)) = owner.clone().filter(|_| unloaded && stored) {
            notices.push(DeletedNotice::Unloaded(UnloadedSessionDeleted {
                agent_id,
                session_id: id.to_owned(),
            }));
        }
        if deleted {
            let agent_id = owner
                .map(|(agent_id, _)| agent_id)
                .or(recorded_owner)
                .unwrap_or_default();
            notices.push(DeletedNotice::Session(SessionDeleted {
                agent_id,
                session_id: id.to_owned(),
            }));
        }
        Ok(Removed { deleted, notices })
    }

    async fn announce(&self, removed: Removed) {
        let (_, root) = self
            .loader
            .get()
            .expect("AgentsPlugin apply sets the loader");
        for notice in removed.notices {
            let (name, error) = match notice {
                DeletedNotice::Unloaded(notice) => (
                    "an unloaded Session",
                    root.parallel(Arc::new(notice)).await.err(),
                ),
                DeletedNotice::Session(notice) => (
                    "a Session delete",
                    root.parallel(Arc::new(notice)).await.err(),
                ),
            };
            if let Some(error) = error {
                tracing::warn!(%error, "Deletion was not announced: {name}");
            }
        }
    }
    async fn in_use_reason(&self, id: &str) -> dim_agent_runtime::Result<Option<String>> {
        let mut reasons = Vec::new();
        let uses = self.directory.inner.lock().expect("agent index").uses(id);
        if uses > 0 {
            reasons.push(match uses {
                1 => "1 request or subscription is using it".to_owned(),
                uses => format!("{uses} requests or subscriptions are using it"),
            });
        }
        if let Some((_, session)) = self.session(id) {
            match session.in_use() {
                Some(InUse::Held) => reasons.push("a background task holds it".to_owned()),
                Some(InUse::Running) => reasons.push("a turn is running".to_owned()),
                None => {}
            }
        }
        if !reasons.is_empty() {
            return Ok(Some(reasons.join(", ")));
        }
        if let Some(records) = &self.records {
            for member in records.led_members(id).await? {
                if let Some(reason) = Box::pin(self.in_use_reason(&member)).await? {
                    return Ok(Some(format!("its member {member} is in use: {reason}")));
                }
            }
        }
        Ok(None)
    }
    pub(crate) async fn has_members(&self, agent_id: &str) -> bool {
        if self
            .host(Some(agent_id))
            .is_some_and(|host| !host.agent.sessions().is_empty())
        {
            return true;
        }
        match &self.records {
            Some(records) => records
                .member_sessions(agent_id)
                .await
                .map(|members| !members.is_empty())
                .unwrap_or(false),
            None => false,
        }
    }
    pub(crate) async fn release_owned(&self, agent_id: &str) {
        let owned = self.owner(agent_id).is_some_and(|owner| owner.is_some())
            || match &self.records {
                Some(records) => matches!(records.agent_owner(agent_id).await, Ok(Some(_))),
                None => false,
            };
        if !owned {
            return;
        }
        match &self.records {
            Some(records) => {
                if records
                    .member_sessions(agent_id)
                    .await
                    .map(|members| !members.is_empty())
                    .unwrap_or(true)
                {
                    return;
                }
                let _ = self.close(agent_id).await;
                if let Err(error) = records.delete(agent_id).await {
                    tracing::warn!(%error, agent_id, "Owned Agent record was not deleted");
                }
            }
            None if !self.has_open_sessions(agent_id) => {
                let _ = self.close(agent_id).await;
            }
            None => {}
        }
    }
    fn has_open_sessions(&self, agent_id: &str) -> bool {
        self.host(Some(agent_id)).is_some_and(|host| {
            host.agent
                .sessions()
                .iter()
                .any(|session| !session.is_closing())
        })
    }
    async fn remove_unfinished(&self, records: &SessionStore) {
        let unfinished = match records.unfinished_owned().await {
            Ok(unfinished) => unfinished,
            Err(error) => {
                tracing::error!(%error, "Unfinished delegations could not be read");
                return;
            }
        };
        for agent_id in unfinished.incomplete {
            if let Err(error) = records.delete(&agent_id).await {
                tracing::error!(%error, %agent_id, "Incomplete delegation was not removed");
            }
        }
        for agent_id in unfinished.orphaned {
            let members = records.member_sessions(&agent_id).await.unwrap_or_default();
            if let Some(store) = &self.session_store {
                for member in members {
                    if let Err(error) = store.delete_session(&member).await {
                        tracing::error!(%error, session_id = %member, "Orphaned member Session was not removed");
                    }
                }
            }
            if let Err(error) = records.delete(&agent_id).await {
                tracing::error!(%error, %agent_id, "Orphaned owned Agent was not removed");
            }
        }
    }
    pub(crate) async fn fork(
        &self,
        source: &str,
        at: u64,
        expected: Option<&dim_agent_types::SessionConfigExpectation>,
        scope: Option<(&crate::provider::ProviderService, &str)>,
    ) -> Result<Session, RpcError> {
        let store = self
            .session_store
            .clone()
            .ok_or_else(|| AgentError::InvalidInput("a fork needs the native store".into()))?;
        let usage = self.acquire(source).await?;
        let session = &usage.session;
        if session.config().collaboration_role == CollaborationRole::Member {
            return Err(
                AgentError::InvalidInput("a member conversation cannot be forked".into()).into(),
            );
        }
        let checked = async {
            dim_agent_capabilities::history::validate_context_boundary_at(
                self.line(source, ROOT_BRANCH_ID)?.timeline(),
                at,
            )
            .await?
            .map_err(AgentError::InvalidInput)?;
            fork::validate_rest_point(&self.line(source, ROOT_BRANCH_ID)?, at).await
        }
        .await;
        if session.is_closing() {
            return Err(AgentError::Closed(source.into()).into());
        }
        checked?;
        let version = self
            .version_of(source)
            .ok_or_else(|| AgentError::Closed(source.into()))?;
        let stored = store
            .session_config_text(source)
            .await?
            .ok_or_else(|| AgentError::Closed(source.to_owned()))?;
        let mut config = serde_json::from_str::<SessionConfig>(&stored)
            .map_err(|error| AgentError::Storage(format!("the source configuration: {error}")))?;
        if let Some(expected) = expected {
            let line = crate::protocol::BranchCursor {
                branch_id: ROOT_BRANCH_ID.into(),
                sequence: at,
            };
            check_configuration(session, &config, &line, expected, RpcError::from).await?;
        }
        if let Some((provider, scope)) = scope {
            let adopted = session
                .session_service::<dim_agent_capabilities::timeline_tree::TimelineTree>()?
                .adopted_configuration(ROOT_BRANCH_ID.into(), Some(at))
                .await?
                .configuration;
            let (provider_id, metadata) = match &adopted {
                Some(adopted) => (&adopted.provider_id, adopted.metadata.as_ref()),
                None => (&config.model.provider_id, config.model.metadata.as_ref()),
            };
            provider.check_fork_route(scope, provider_id, metadata)?;
        }
        config.exclude_codemode_below(version);
        let mut record = stored;
        if config.initial_title.take().is_some() {
            let mut value: serde_json::Value = serde_json::from_str(&record).map_err(|error| {
                AgentError::Storage(format!("the source configuration: {error}"))
            })?;
            let Some(members) = value.as_object_mut() else {
                return Err(AgentError::Storage(
                    "the source configuration is not an object".into(),
                )
                .into());
            };
            members.remove(INITIAL_TITLE);
            record = serde_json::to_string(&value)
                .map_err(|error| AgentError::Storage(format!("the fork configuration: {error}")))?;
        }
        let source = source.to_owned();
        let (id, options, ownership) =
            self.prepared(config.cwd.clone(), &usage.host.agent_id, move |fork| {
                Box::pin(async move { store.fork_session(&source, &fork, at, &record).await })
            });
        let creation = usage.host.agent.create_session(config, options);
        let fork = self
            .admit(&id, &usage.host.agent_id, version, creation, ownership)
            .await?;
        self.ctx
            .get()
            .expect("AgentsPlugin apply sets its context")
            .parallel(SessionRestored {
                agent_id: usage.host.agent_id.clone(),
                session_id: id,
            })
            .await
            .map_err(AgentError::from)?;
        Ok(fork)
    }
    pub(crate) async fn create(
        &self,
        id: uuid::Uuid,
        profile: Option<AgentProfile>,
        owner: Option<&str>,
    ) -> Result<Arc<AgentHost>, AgentOpError> {
        let profile = match profile {
            Some(profile) => {
                self.check_profile(&profile)
                    .map_err(|error| AgentOpError::Build(AgentError::Build(error)))?;
                profile
            }
            None => process_default(&self.session_defaults),
        };
        self.load(id.to_string(), false, profile, owner.map(str::to_owned))
            .await
    }
    pub fn check_profile(&self, profile: &AgentProfile) -> Result<(), String> {
        let mut seen = BTreeSet::new();
        for tool in profile.tools.iter().flatten() {
            if !seen.insert(tool) {
                return Err(format!("tool {tool} is listed twice"));
            }
        }
        Ok(())
    }
    pub async fn close(&self, agent_id: &str) -> Result<(), AgentOpError> {
        let entry = {
            let mut inner = self.directory.inner.lock().expect("agent index");
            let Some(entry) = inner.agents.remove(agent_id) else {
                return Err(AgentOpError::Unknown(agent_id.to_owned()));
            };
            inner
                .closing
                .insert(agent_id.to_owned(), entry.host.clone());
            entry
        };
        let closed = entry.host.agent.close().await;
        let unloaded = entry.view.shutdown().await;
        self.directory
            .inner
            .lock()
            .expect("agent index")
            .instances
            .remove(agent_id);
        self.directory
            .inner
            .lock()
            .expect("agent index")
            .closing
            .remove(agent_id);
        self.directory.settle_agent(agent_id);
        unloaded.map_err(AgentOpError::Unload)?;
        closed.map_err(AgentOpError::Settle)
    }
    pub async fn settle_all(&self) -> Vec<AgentError> {
        self.stopping.cancel();
        let mut errors = vec![];
        let mut tasks = tokio::task::JoinSet::new();
        for host in self.hosts() {
            let agent = host.agent.clone();
            tasks.spawn(async move { agent.close().await });
        }
        while let Some(joined) = tasks.join_next().await {
            match joined {
                Ok(Err(error)) => errors.push(error),
                Err(error) => errors.push(AgentError::fault(
                    "close",
                    format!("agent close task failed: {error}"),
                )),
                Ok(Ok(())) => {}
            }
        }
        errors
    }

    async fn load(
        &self,
        agent_id: String,
        default: bool,
        profile: AgentProfile,
        owner: Option<String>,
    ) -> Result<Arc<AgentHost>, AgentOpError> {
        let (loader, root) = self
            .loader
            .get()
            .expect("AgentsPlugin apply sets the loader");
        let root = root.clone();
        let spec = AgentSpec {
            builder: self.builder.clone(),
            agent_id: agent_id.clone(),
            default,
            profile,
            owner,
        };
        let deadline = tokio::time::Instant::now() + self.startup_timeout;
        let timed_out = || AgentError::Build(format!("agent {agent_id} initialization timed out"));
        let creating_loader = loader.clone();
        let activity = self.activity.clone();
        let admission_ctx = self.admission_ctx().clone();
        let (admitted_tx, admitted_rx) = tokio::sync::oneshot::channel::<()>();
        let (created_tx, created_rx) =
            tokio::sync::oneshot::channel::<Result<Instance, AgentOpError>>();
        let finish = CancellationToken::new();
        let finish_wait = finish.clone();
        let finish_guard = finish.drop_guard();
        let creation_task = tokio::spawn(async move {
            let _ = ProcessActivity::keep_typed(&activity, &admission_ctx, move || async move {
                let _ = admitted_tx.send(());
                #[cfg(test)]
                tests::creation_held(&spec.agent_id, &root).await;
                let created = creating_loader
                    .create_instance(&root, AGENT_GROUP)
                    .with(spec)
                    .await
                    .map_err(|error| AgentOpError::Build(AgentError::Build(error.to_string())));
                match created {
                    Ok(instance) => {
                        if let Err(Ok(late)) = created_tx.send(Ok(instance)) {
                            let _ = late.view.shutdown().await;
                        } else {
                            finish_wait.cancelled().await;
                        }
                    }
                    Err(error) => {
                        let _ = created_tx.send(Err(error));
                    }
                }
            })
            .await;
        });
        if admitted_rx.await.is_err() {
            drop(finish_guard);
            let _ = creation_task.await;
            return Err(AgentError::Reloading("process admission".into()).into());
        }
        let instance = match tokio::time::timeout_at(deadline, created_rx).await {
            Ok(Ok(Ok(instance))) => instance,
            Ok(Ok(Err(error))) => {
                self.forget(&agent_id);
                drop(finish_guard);
                let _ = creation_task.await;
                return Err(error);
            }
            Ok(Err(_)) => {
                self.forget(&agent_id);
                drop(finish_guard);
                let _ = creation_task.await;
                return Err(AgentOpError::Build(AgentError::fault(
                    "agent creation",
                    "agent creation task ended before reporting an instance",
                )));
            }
            Err(_) => {
                self.forget(&agent_id);
                return Err(timed_out().into());
            }
        };
        let ready = tokio::time::timeout_at(
            deadline,
            wait_for_agent_rows(loader, &instance, &self.stopping),
        )
        .await
        .unwrap_or_else(|_| Err(timed_out()));
        let view = instance.view;
        let host = ready.and_then(|()| {
            let mut inner = self.directory.inner.lock().expect("agent index");
            let host = inner
                .pending
                .remove(&agent_id)
                .ok_or_else(|| AgentError::Build(format!("agent {agent_id} did not register")))?;
            inner.instances.insert(agent_id.clone(), view.clone());
            Ok(host)
        });
        let host = match host {
            Ok(host) => host,
            Err(error) => {
                self.forget(&agent_id);
                let _ = view.shutdown().await;
                drop(finish_guard);
                let _ = creation_task.await;
                return Err(error.into());
            }
        };
        if let Some(records) = &self.records
            && let Err(error) = records
                .save(&agent_id, &host.profile, default, host.owner.as_deref())
                .await
        {
            self.forget(&agent_id);
            let settled = host.agent.close().await;
            let unloaded = view.shutdown().await;
            self.directory
                .inner
                .lock()
                .expect("agent index")
                .instances
                .remove(&agent_id);
            drop(finish_guard);
            let _ = creation_task.await;
            return Err(AgentOpError::Build(
                AgentError::aggregate(
                    std::iter::once(error)
                        .chain(settled.err())
                        .chain(unloaded.err().map(AgentError::from))
                        .collect(),
                )
                .expect_err("Agent record write failed"),
            ));
        }
        self.directory
            .inner
            .lock()
            .expect("agent index")
            .agents
            .insert(
                agent_id,
                Entry {
                    host: host.clone(),
                    view,
                },
            );
        drop(finish_guard);
        let _ = creation_task.await;
        Ok(host)
    }
    pub(crate) fn forget(&self, agent_id: &str) {
        self.directory.forget(agent_id);
    }
}

type StoredKeys = Key<SessionStore>;

pub(crate) struct AgentsPlugin {
    builder: AgentBuilder,
    config: Arc<ServerConfig>,
    root: Ctx,
    stored: Option<StoredKeys>,
    settings: Option<Key<Settings>>,
    loader: Key<Loader>,
    directory: Key<AgentDirectory>,
    activity: Key<ProcessActivity>,
    parts: Key<dim_agent_runtime::PartRegistry>,
    #[cfg(feature = "testing")]
    probe: Option<Arc<crate::AssemblyProbe>>,
}
impl AgentsPlugin {
    pub fn new(
        names: &Names<'_>,
        builder: AgentBuilder,
        config: Arc<ServerConfig>,
        root: Ctx,
    ) -> rutis::Result<Self> {
        Ok(Self {
            stored: config
                .database_path
                .is_some()
                .then(|| names.key())
                .transpose()?,
            settings: config
                .local_execution()
                .then(|| names.key::<Settings>())
                .transpose()?,
            loader: names.key()?,
            directory: Key::of(),
            activity: names.key()?,
            parts: names.key()?,
            builder,
            #[cfg(feature = "testing")]
            probe: config.assembly_probe.clone(),
            config,
            root,
        })
    }
}
impl DynPlugin for AgentsPlugin {
    fn name(&self) -> &str {
        "Agents"
    }
    fn injects(&self) -> Vec<TypeKey> {
        let mut injects = Vec::new();
        if let Some(store) = &self.stored {
            injects.push(store.erase());
        }
        if let Some(settings) = &self.settings {
            injects.push(settings.erase());
        }
        injects.push(self.loader.erase());
        injects.push(self.directory.erase());
        injects.push(self.activity.erase());
        injects.push(self.parts.erase());
        injects
    }
    fn apply<'a>(&'a self, ctx: &'a Ctx) -> BoxFuture<'a, rutis::Result<Effect>> {
        Box::pin(async move {
            let stored = match &self.stored {
                Some(store) => Some(ctx.require_at(store)?),
                None => None,
            };
            let settings = match &self.settings {
                Some(settings) => Some(ctx.require_at(settings)?),
                None => None,
            };
            let loader = ctx.require_at(&self.loader)?;
            let directory = ctx.require_at(&self.directory)?;
            directory.set_settings(settings.as_ref());
            let parts = ctx.require_at(&self.parts)?;
            parts.register(
                ctx,
                dim_agent_runtime::PartScope::Session,
                "AgentsSession",
                |mount| {
                    Ok(Some(
                        Box::new(configuration::AgentsSessionPlugin::new(mount.names)?)
                            as Box<dyn DynPlugin>,
                    ))
                },
            )?;
            let with_store = self.stored.is_some();
            parts.register(
                ctx,
                dim_agent_runtime::PartScope::Session,
                "SessionLanguage",
                move |mount| {
                    Ok(Some(
                        Box::new(crate::session_language::SessionLanguagePlugin::new(
                            mount.names,
                            with_store,
                        )?) as Box<dyn DynPlugin>,
                    ))
                },
            )?;
            parts.register(
                ctx,
                dim_agent_runtime::PartScope::Session,
                "SessionToolMode",
                move |mount| {
                    Ok(Some(
                        Box::new(crate::session_tool_mode::SessionToolModePlugin::new(
                            mount.names,
                            with_store,
                        )?) as Box<dyn DynPlugin>,
                    ))
                },
            )?;
            let mut builder = self.builder.clone();
            let (records, session_store) = match stored {
                Some(store) => {
                    builder.timeline_store(store.timeline_store());
                    (Some(store.clone()), Some(store))
                }
                None => (None, None),
            };
            let default_id = match &records {
                Some(records) => records
                    .agents()
                    .await?
                    .into_iter()
                    .find(|record| record.default)
                    .map(|record| record.id),
                None => None,
            }
            .unwrap_or_else(|| uuid::Uuid::new_v4().to_string());
            let _ = directory.default_agent_id.set(default_id);
            let index = AgentIndex {
                directory,
                activity: ctx.require_at(&self.activity)?,
                builder,
                session_defaults: self.config.session_defaults.clone(),
                ctx: OnceLock::from(ctx.clone()),
                loader: OnceLock::from(((*loader).clone(), self.root.clone())),
                startup_timeout: self.config.startup_timeout,
                records,
                session_store,
                settings,
                selects_models: self.config.protected_profile(),
                stopping: CancellationToken::new(),
                #[cfg(feature = "testing")]
                #[cfg(feature = "testing")]
                close_hold: Arc::new(Mutex::new(None)),
            };
            let index = Arc::new(index);
            let cleanup = index.clone();
            ctx.effect(move || async move {
                cleanup.stopping.cancel();
                Ok(())
            })?;
            if self.config.session_execution {
                index.install_default().await.map_err(|error| {
                    rutis::Error::from(ErrorKind::PluginFailed(
                        format!("default Agent failed: {error}").into(),
                    ))
                })?;
            }
            ctx.provide_as::<AgentIndex>(index.clone())?;
            #[cfg(feature = "testing")]
            if let Some(probe) = &self.probe {
                probe.note_agents_applied();
            }
            if index.session_store.is_some() {
                let grace = self.config.idle_unload_after;
                ctx.effect(move || {
                    let stopping = index.stopping.clone();
                    let pass = tokio::spawn(async move {
                        let mut marks = HashMap::new();
                        loop {
                            tokio::select! {
                                _ = index.stopping.cancelled() => return,
                                _ = tokio::time::sleep(grace) => {}
                            }
                            index.unload_idle(&mut marks).await;
                        }
                    });
                    async move {
                        stopping.cancel();
                        pass.await.map_err(|error| {
                            rutis::Error::from(ErrorKind::PluginFailed(
                                format!("idle unload pass failed: {error}").into(),
                            ))
                        })
                    }
                })?;
            }
            Ok(Effect::Done)
        })
    }
}

pub(crate) fn group_row(
    builder: &AgentBuilder,
    session_row: serde_json::Value,
) -> serde_json::Value {
    builder.agent_row([
        serde_json::json!({ "id": "AgentScope", "name": "AgentScope" }),
        session_row,
    ])
}

async fn wait_for_agent_rows(
    loader: &Loader,
    instance: &Instance,
    stopping: &CancellationToken,
) -> Result<(), AgentError> {
    let mut waiting = Vec::new();
    for (name, result) in &instance.report {
        match result {
            InstanceResult::Active => {}
            InstanceResult::Waiting => waiting.push(name),
            InstanceResult::Failed(rutis_loader::LoaderError::Rejected { error, .. }) => {
                return Err(error.clone().into());
            }
            InstanceResult::Failed(error) => return Err(AgentError::Build(error.to_string())),
            InstanceResult::Skipped => return Err(AgentError::Build(format!("{name}: Skipped"))),
        }
    }
    if waiting.is_empty() {
        return Ok(());
    }
    dim_agent_runtime::active_rows(std::slice::from_ref(&instance.view), stopping).await?;
    let rows = loader.instance_rows(instance.view.instance());
    let mut views = Vec::with_capacity(waiting.len());
    for name in waiting {
        let (_, view) = rows
            .iter()
            .find(|(id, _)| id == name)
            .ok_or_else(|| AgentError::Build(format!("{name} did not start")))?;
        views.push(view.clone());
    }
    dim_agent_runtime::active_rows(&views, stopping).await
}

struct AgentSpec {
    builder: AgentBuilder,
    agent_id: String,
    default: bool,
    profile: AgentProfile,
    owner: Option<String>,
}

pub(crate) fn register(builtins: &mut Modules) {
    builtins
        .builtins
        .register_with("AgentScope", |build: &Build, _: &NoConfig| {
            let spec = build.value::<AgentSpec>().ok_or_else(|| {
                rutis::Error::from(ErrorKind::PluginFailed(
                    "Agent created without its specification".into(),
                ))
            })?;
            Ok(AgentScopePlugin(spec))
        });
}

struct AgentScopePlugin(Arc<AgentSpec>);
impl Plugin for AgentScopePlugin {
    type Deps = (Arc<AgentDirectory>, Arc<Loader>);
    fn name(&self) -> &str {
        "AgentScope"
    }
    async fn apply(&self, ctx: &Ctx, (directory, loader): Self::Deps) -> rutis::Result {
        let spec = &self.0;
        let slot = Arc::new(Mutex::new(None));
        let sessions = ctx.plugin(SessionHost(slot.clone()));
        (&sessions).await.map_err(|error| {
            rutis::Error::from(ErrorKind::PluginFailed(
                format!("Session host failed: {error}").into(),
            ))
        })?;
        let sessions = match (sessions.state().state, slot.lock().unwrap().take()) {
            (FiberState::Active, Some(sessions)) => sessions,
            (state, _) => {
                return Err(rutis::Error::from(ErrorKind::PluginFailed(
                    format!("Session host is {state:?}").into(),
                )));
            }
        };
        let host = Arc::new(AgentHost {
            agent: spec.builder.build((*loader).clone(), ctx),
            agent_id: spec.agent_id.clone(),
            default: spec.default,
            profile: spec.profile.clone(),
            owner: spec.owner.clone(),
            ctx: sessions,
        });
        let owner = host.clone();
        let unloading = directory.clone();
        let agent_id = spec.agent_id.clone();
        ctx.effect(move || async move {
            unloading.forget(&agent_id);
            let closed = owner.agent.close().await;
            unloading.settle_agent(&agent_id);
            closed.map_err(Into::into)
        })?;
        directory.register(host);
        Ok(())
    }
}

struct SessionHost(Arc<Mutex<Option<Ctx>>>);
impl Plugin for SessionHost {
    type Deps = ();
    fn name(&self) -> &str {
        "Sessions"
    }
    async fn apply(&self, ctx: &Ctx, (): Self::Deps) -> rutis::Result {
        *self.0.lock().unwrap() = Some(ctx.clone());
        Ok(())
    }
}

#[cfg(test)]
mod tests;
