use crate::session_tree::{default_line, ended_head};
use crate::{
    ProcessActivity, ProcessHold, ServerConfig,
    protocol::{AgentInfo, CreateWorktree, SessionAttention, SessionOrigin},
    settings::SettingsService,
    storage::{
        LaunchKeyInput, LaunchKeyRecord, PreparedWorktree, SessionMetadataService, SessionStore,
        SqliteStorage, Store,
    },
    worktrees::{CreatedWorktree, ManagedWorktrees, WorktreeError},
};
use dim_agent_capabilities::{approval::Approval, host::ModelSelectionHost, methods::RpcError};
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
use rutis::{Ctx, Error, Event, Plugin};
use rutis_bridge::session::{HostDispatch, host_key};
use rutis_loader::Loader;
use rutis_loader::edit::{Instance, InstanceResult};
use rutis_loader::resolve::Build;
use std::{
    collections::{BTreeMap, BTreeSet, HashMap, HashSet},
    num::NonZeroU64,
    path::Path,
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
pub use sessions::{SessionPermissions, SessionRef, SessionsError};

pub(crate) enum CreateSessionError {
    Agent(AgentError),
    Worktree(WorktreeError),
}
impl From<CreateSessionError> for RpcError {
    fn from(error: CreateSessionError) -> Self {
        match error {
            CreateSessionError::Agent(error) => error.into(),
            CreateSessionError::Worktree(error) => error.rpc(),
        }
    }
}

/// The member a `sessions.launch` caller's title is stored under in a stored
/// `SessionConfig`, whose serde form is camelCase.
const INITIAL_TITLE: &str = "initialTitle";

const ATTENTION_CHANGE_CAPACITY: usize = 128;

/// The process default profile carries the process Session defaults.
fn process_default(defaults: &SessionConfig) -> AgentProfile {
    AgentProfile {
        name: "default".into(),
        description: String::new(),
        system_prompt: defaults.system_prompt.clone(),
        tools: defaults.tools.clone(),
        model: None,
    }
}
/// Session configuration of an Agent before explicit request values.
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

/// One protocol instance: the Agent and its Sessions.
/// Agents are peers: hosting knows no relationship between them.
pub struct AgentHost {
    pub agent: Agent,
    pub agent_id: String,
    pub default: bool,
    pub profile: AgentProfile,
    /// The leader Session whose Team may address this Agent; `None` makes it
    /// public. Stored with the Agent and restored with it.
    pub owner: Option<String>,
    /// Host of the Agent's Session listeners. It unloads after the Agent scope
    /// has closed every Session.
    pub(crate) ctx: Ctx,
}

/// A Session loaded from stored history, including a newly materialized fork,
/// before its caller receives it.
/// Listeners resolve the Session through [`AgentIndex::session`]; an event
/// carries ids, never a handle.
#[derive(serde::Serialize, serde::Deserialize)]
pub(crate) struct SessionRestored {
    pub agent_id: String,
    pub session_id: String,
}
impl Event for SessionRestored {
    const NAME: &'static str = "agent/session-restored";
    type Value = ();
}
/// The end of a stored Session that `session.delete` removed while it was
/// not loaded, so no close announced it. A loaded Session ends through its
/// close instead. Emitted on the process root: a delete can outlive its
/// index generation.
#[derive(serde::Serialize, serde::Deserialize)]
pub(crate) struct UnloadedSessionDeleted {
    pub agent_id: String,
    pub session_id: String,
}
impl Event for UnloadedSessionDeleted {
    const NAME: &'static str = "agent/unloaded-session-deleted";
    type Value = ();
}
/// The end of a Session whose stored rows a successful delete removed,
/// whether it was loaded or not. Emitted on the process root after
/// SessionStore removed the rows, so a listener can tell a delete from a
/// close that keeps the rows
/// ([EventHub §9.1](../../../docs/design/plugins/EventHub.md),
/// [sessions service](../../../docs/design/appserver/sessions-service.md)).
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

/// Agent-scoped operations fail before any Session is involved.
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

/// A Session's admission state ([idle unload §6.4](../../../docs/design/appserver/idle-unload.md#64-admission-slots)).
/// Every holder took its reference from the index map, under the index
/// lock, or cloned one it held. With a native store a slot leaves the map
/// only under that lock once nothing else holds it ([`Inner::sweep`]),
/// so the slot a holder has is the one in the map: callers of one Session
/// wait on one gate, and the pass sees every lease. Without one, nothing
/// restores a Session and no pass runs; `remove_version` and
/// `retain_versions` drop slots as Sessions end.
#[derive(Default)]
struct SessionSlot {
    gate: Arc<tokio::sync::Mutex<()>>,
    uses: AtomicUsize,
    /// Incremented by every `acquire`: while it stays unchanged and `uses`
    /// stays 0, no lease has held the Session (idle unload §6.1).
    acquired: AtomicU64,
    /// Set by a business close before its runtime close: an `acquire` that
    /// would restore the Session refuses it, while a use of the loaded
    /// Session is still admitted until `closed`.
    closing: AtomicBool,
    /// Set by `session.close` and by a delete's close: the Session does not
    /// load again in this process (S5c D5).
    closed: AtomicBool,
    /// Set with `closed` by a delete that leaves no rows of the Session: no
    /// close of it must outlive the slot.
    deleted: AtomicBool,
}
/// The cutoffs one Session summary reads at: its preview stays on the root,
/// where the Session's first words were written, while its activity follows
/// the line the conversation is on (design §5, §15).
pub(crate) struct SummaryCutoff {
    pub(crate) preview_through: u64,
    pub(crate) activity_through: u64,
    pub(crate) default: String,
}

/// An accepted request or subscription pins one loaded instance.
pub(crate) struct SessionUse {
    pub host: Arc<AgentHost>,
    pub session: Session,
    slot: Arc<SessionSlot>,
    activity: Arc<ProcessHold>,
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
            activity: self.activity.clone(),
        }
    }
}
impl Drop for SessionUse {
    fn drop(&mut self) {
        self.slot.uses.fetch_sub(1, Ordering::AcqRel);
    }
}

/// What a delete that requires an inactive Session answers
/// ([S5c §3.5](../../../docs/design/appserver/session-deletion-and-fork.md#35-idempotence-and-errors)):
/// it removed the Session, or it refused because something uses it. The App
/// Server owns this answer; the runtime's errors do not carry it.
pub(crate) enum DeleteOutcome {
    /// The call removed the Session's rows, or a loaded Session.
    Removed(bool),
    /// Nothing was removed; this says what uses the Session.
    InUse(String),
}

/// What a delete leaves for its caller to announce once the admission gate
/// is released
/// ([EventHub §9.1](../../../docs/design/plugins/EventHub.md#91-agents-announces-every-delete-that-removed-the-stored-rows)): a
/// listener may take the EventHub Session lock, which a `subscribe` holds
/// across `sessions.input`, and `sessions.input` waits for that gate in
/// [`AgentIndex::acquire`].
struct Removed {
    deleted: bool,
    notices: Vec<DeletedNotice>,
}

/// One notice a delete emits after its gate is released.
enum DeletedNotice {
    Unloaded(UnloadedSessionDeleted),
    Session(SessionDeleted),
}

struct Entry {
    host: Arc<AgentHost>,
    view: FiberView,
}
/// The Agent a Session's project ownership belongs to, the cwd whose root this
/// process holds for it, and the load that registered the ownership.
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
    /// Registered by an unloading scope apply; completed by its loader.
    pending: HashMap<String, Arc<AgentHost>>,
    /// Agents removed from the live index whose settlement still runs.
    closing: HashMap<String, Arc<AgentHost>>,
    /// Session id -> owning agent id and negotiated protocol version.
    versions: HashMap<String, (String, u32)>,
    /// Session id -> the Agent it belongs to and the cwd whose project root
    /// this process holds for it. A Session is an owner from the load that
    /// authorizes its project until its settlement, and the root is released
    /// once the last owner of its cwd settles.
    owners: HashMap<String, Owner>,
    /// Counts the loads that registered an ownership, so one names the load
    /// that registered it.
    loads: u64,
    /// Loader instances of the Agents this index created, until they close.
    /// They outlive the index's entries: an unloading scope forgets its
    /// entry, and the index closes the instance when it unloads.
    instances: HashMap<String, FiberView>,
}

impl Inner {
    /// Whether Session `id` was closed or deleted in this process. A lookup:
    /// reading the fact creates no slot.
    fn closed(&self, id: &str) -> bool {
        self.sessions
            .get(id)
            .is_some_and(|slot| slot.closed.load(Ordering::Acquire))
    }
    /// How many uses Session `id` has. A lookup: reading the count creates
    /// no slot.
    fn uses(&self, id: &str) -> usize {
        self.sessions
            .get(id)
            .map_or(0, |slot| slot.uses.load(Ordering::Acquire))
    }
    /// Ends Session `id`'s ownership and answers the cwd it owned. `load`
    /// names whose ownership ends: `None` ends whoever owns the Session, as
    /// the synchronous settlements do, and `Some` ends only the ownership that
    /// load registered.
    fn settle(&mut self, id: &str, load: Option<u64>) -> Option<String> {
        let owner = self.owners.get(id)?;
        if load.is_some_and(|load| owner.load != load) {
            return None;
        }
        self.owners.remove(id).map(|owner| owner.cwd)
    }
    /// Records Session `id` as an owner of the cwd whose project root this
    /// process holds for it, and answers the load that registered it.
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
    /// Whether a Session still owns `cwd`.
    fn owns(&self, cwd: &str) -> bool {
        self.owners.values().any(|owner| owner.cwd == cwd)
    }
    /// The Agent owning Session `id`: its recorded owner, live or closing,
    /// or the live Agent that has it loaded.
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
    /// Removes every slot nothing needs: nothing but the map holds it,
    /// neither a caller, a lease nor an idle unload mark; its Session is not
    /// loaded; and it records no close the process must keep, so its Session
    /// is open, or deleted with its rows. A closed Session whose rows remain
    /// keeps its slot (S5c D5). The count is read under the index lock,
    /// where every new reference is taken, so it cannot rise meanwhile.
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

/// Process service routing every Agent: creation, addressing and close.
/// Relationships between Agents are not hosting concerns; whoever needs them
/// (a subagent capability, a workflow) tracks its own edges and policies.
/// The process's Agents and the state kept for their Sessions. It has no
/// dependencies and is not restartable: Agents register here, so they and
/// this state outlive a reload of the `Agents` directory logic.
pub(crate) struct AgentDirectory {
    pub(crate) attention_changes: tokio::sync::broadcast::Sender<String>,
    inner: Mutex<Inner>,
    /// The Settings of the newest generation that provided one. An ownership
    /// can settle after that generation reloaded, so the directory keeps the
    /// weak reference rather than the service.
    settings: Mutex<Weak<SettingsService>>,
    /// The first generation that loads a store removes unfinished delegations;
    /// later generations may run while a creation is in flight.
    finished: AtomicBool,
    default_agent_id: OnceLock<String>,
    /// The protocol instance: it stays while the Agents and their Sessions
    /// do, so clients of an `Agents` reload keep their Sessions.
    server_instance_id: String,
}
impl AgentDirectory {
    /// The router of a Session an Agent in this directory still holds loaded.
    /// The directory outlives an `Agents` reload and so do its Sessions, so a
    /// call that only reads or waits is served here while the next generation
    /// of the index loads ([`changes_nothing`]).
    pub(crate) fn routed_session(&self, id: &str) -> Option<dim_agent_runtime::RoutedSession> {
        let inner = self.inner.lock().expect("agent index");
        inner
            .agents
            .values()
            .find_map(|entry| entry.host.agent.get_session(id).map(|_| entry.host.clone()))
            .and_then(|host| host.agent.routed_session(id))
    }
    /// Registration of a scope that finished apply. A first load completes
    /// the entry with the instance it created; a scope that applies again
    /// in an existing instance enters directly.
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
    /// Drops an Agent and its Session protocol versions; idempotent, so
    /// explicit close and scope unload agree.
    fn forget(&self, agent_id: &str) {
        let mut inner = self.inner.lock().expect("agent index");
        inner.agents.remove(agent_id);
        inner.pending.remove(agent_id);
        inner.versions.retain(|_, (owner, _)| owner != agent_id);
    }
    /// A loaded Session owns the cwd whose project root this process holds for
    /// it, from the load that authorizes that project until its settlement.
    /// The guard ends the ownership when it is dropped; a Session that reaches
    /// the process hands it to its close instead.
    fn own(self: &Arc<Self>, id: &str, agent: &str, cwd: &str) -> ProjectOwnership {
        let load = self.inner.lock().expect("agent index").own(id, agent, cwd);
        ProjectOwnership {
            directory: self.clone(),
            session: id.to_owned(),
            load,
        }
    }
    /// Ends a Session's ownership and releases the project's root once no
    /// Session owns its cwd. Removing the owner and reading the owners that
    /// remain happen under one index lock, so two settlements cannot both
    /// release one project. `load` names whose ownership ends: `None` ends
    /// whoever owns the Session, as the closes, deletes and idle unloads this
    /// process starts do, and `Some` ends only the ownership that load
    /// registered, so a guard dropped after a later load of the same Session
    /// leaves that load's ownership. Idempotent: an ownership the settlement
    /// does not name is unchanged.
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
            settings.release_project(Path::new(&cwd));
        }
    }
    /// Ends every ownership `agent` registered. An Agent close settles the
    /// Sessions the runtime closed, whether or not a snapshot listed them, and
    /// a scope that unloads settles the ones its own close ended.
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
            settings.release_project(Path::new(&cwd));
        }
    }
    /// Records the Settings of the newest generation that provides one. An
    /// ownership that settles after a reload releases through it.
    fn set_settings(&self, settings: Option<&Arc<SettingsService>>) {
        *self.settings.lock().unwrap() = settings.map(Arc::downgrade).unwrap_or_default();
    }
}

/// One Session's ownership of its project's root. Dropping the guard settles
/// the ownership, so a load that fails, is refused, or whose caller gives up
/// before the Session reaches the process leaves none behind. A Session that
/// stays loaded hands the guard to its close, which settles it the same way
/// whether this process or the runtime's fault supervisor closes it.
pub(crate) struct ProjectOwnership {
    directory: Arc<AgentDirectory>,
    session: String,
    /// The load that registered this ownership. The guard settles only it: a
    /// close watcher can reach its close after a later load of the same
    /// Session registered a new ownership, which this one must leave.
    load: u64,
}
impl ProjectOwnership {
    /// Ends the ownership once `closed`, the Session's close, completes.
    /// Callers spawn this, so a close the process did not start releases the
    /// project's root the same way an explicit settlement does.
    async fn when_closed(self, closed: BoxFuture<'static, dim_agent_runtime::Result<()>>) {
        let _ = closed.await;
    }
}
impl Drop for ProjectOwnership {
    fn drop(&mut self) {
        self.directory.settle(&self.session, Some(self.load));
    }
}
/// Provides the [`AgentDirectory`] and the `sessions` service. Neither
/// reloads, so consumers of `sessions` never reload with the index.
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
            default_agent_id: OnceLock::new(),
            server_instance_id: uuid::Uuid::new_v4().to_string(),
        }))?;
        ctx.provide_at::<dyn HostDispatch>(
            host_key("sessions"),
            Arc::new(sessions::SessionsService(ctx.clone())),
        )?;
        ctx.provide_as::<SessionPermissions>(Arc::new(SessionPermissions(ctx.clone())))?;
        Ok(())
    }
}

/// Directory logic and Agent management over the [`AgentDirectory`]:
/// lookups, Session admission and creating and closing Agents through the
/// loader. A reload of it is a reload of the directory logic only.
pub struct AgentIndex {
    pub(crate) directory: Arc<AgentDirectory>,
    activity: Arc<ProcessActivity>,
    builder: AgentBuilder,
    session_defaults: SessionConfig,
    /// Protected profiles resolve Session models through a `ModelSelectionHost`.
    selects_models: bool,
    /// Loading context of `AgentsPlugin`.
    ctx: OnceLock<Ctx>,
    /// The process loader Agents are instances of, and the root they are
    /// created from.
    loader: OnceLock<(Loader, Ctx)>,
    startup_timeout: Duration,
    records: Option<Arc<SqliteStorage>>,
    session_store: Option<Arc<Store>>,
    session_metadata: Option<Arc<SessionMetadataService>>,
    settings: Option<Arc<SettingsService>>,
    stopping: CancellationToken,
    /// Notified once an `idle` call on this generation is admitted and
    /// waiting on its branch. Feature `testing` only.
    #[cfg(feature = "testing")]
    /// The hold the next business close of a Session takes. Feature
    /// `testing` only.
    #[cfg(feature = "testing")]
    close_hold: Arc<Mutex<Option<Arc<crate::CloseHold>>>>,
}
/// Whether a routed call only reads or waits: it changes nothing, so a caller
/// may ask it again, and a Session that stays loaded across an Agents reload
/// can serve it while the next generation loads ([#2227]). The methods are
/// listed one by one: `timeline.append` and every write stay refused.
///
/// [#2227]: https://github.com/arcships/dim/pull/2227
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

/// Runs a routed call on the Session scope it was selected in.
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

/// The holder's line `line` of `routed`, answered as the Session facade
/// answered it: a line that has left the tree with a recorded ended head is
/// `BranchEnded`, so the callers' ended-line paths serve its fixed head; one the
/// Session never had is `UnknownBranch`; a Session whose scope is gone is
/// `Closed` ([#2227]).
///
/// [#2227]: https://github.com/arcships/dim/pull/2227
fn held_line(
    routed: &dim_agent_runtime::RoutedSession,
    line: &str,
) -> dim_agent_runtime::Result<dim_agent_runtime::Line> {
    match routed.line(line) {
        Ok(line) => Ok(line),
        // The route's own classification decides: a line that ended answers
        // `branch_ended`, an id this Session does not hold `unknown branch`.
        Err(error) => Err(match routed.selection(line) {
            dim_agent_runtime::LineSelection::Ended => AgentError::BranchEnded(line.to_owned()),
            dim_agent_runtime::LineSelection::Absent => AgentError::UnknownBranch(line.to_owned()),
            // A Session that is closing or gone closes its lines: the caller
            // reads `Closed`, as the route answers.
            dim_agent_runtime::LineSelection::Closing | dim_agent_runtime::LineSelection::Live => {
                AgentError::Closed(error.to_string())
            }
        }),
    }
}

/// One page of `branch`'s own facts after `after` through its Session's query:
/// at most `limit`, never past `through`, ending on an atomic batch.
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

/// One page of an ended `branch` at its fixed head, from the tree that owns
/// the end. `through` must end an atomic batch, so the page is never cut
/// inside one.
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

/// The facts after `after` a page asks for, up to `limit`.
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
    /// Whether this profile resolves Session models through a host.
    pub(crate) fn selects_models(&self) -> bool {
        self.selects_models
    }
    /// The model selection host, read per call rather than depended on: in
    /// the product profile Provider supplies it, and an inactive or reloading
    /// management owner must not keep Agents, and so Rpc, from loading
    /// (methods contract §3.2). `None` while its provider is not active.
    pub(crate) fn model_selection(&self) -> Option<Arc<ModelSelectionHost>> {
        self.selects_models
            .then(|| self.ctx.get()?.get::<ModelSelectionHost>())
            .flatten()
    }
    /// How many `input/message` facts a session summary's preview scan keeps.
    const SUMMARY_SCAN_LIMIT: u64 = 256;
    const SUMMARY_PREVIEW_CHARS: usize = 120;
    /// Process Session defaults that Agent profiles apply on top of.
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
    /// The hold the next business close of a Session takes. Feature `testing`
    /// only.
    #[cfg(feature = "testing")]
    pub(crate) fn hold_next_close(&self) -> Arc<crate::CloseHold> {
        let hold = Arc::new(crate::CloseHold::default());
        *self.close_hold.lock().expect("close hold") = Some(hold.clone());
        hold
    }
    /// How many uses Session `id` has right now. Feature `testing` only.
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
    /// The owner of a loaded Agent: `None` for an unknown Agent,
    /// `Some(None)` for a public one, `Some(Some(leader))` for an owned one.
    pub(crate) fn owner(&self, agent_id: &str) -> Option<Option<String>> {
        self.directory
            .inner
            .lock()
            .expect("agent index")
            .agents
            .get(agent_id)
            .map(|entry| entry.host.owner.clone())
    }
    /// The leader of every stored member Session; `None` when the process has
    /// no store, so the relations it holds are all there is.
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
    /// Session ids are UUIDs, unique across every Agent of the process.
    pub fn session(&self, session_id: &str) -> Option<(Arc<AgentHost>, Session)> {
        let inner = self.directory.inner.lock().expect("agent index");
        for entry in inner.agents.values() {
            if let Some(session) = entry.host.agent.get_session(session_id) {
                return Some((entry.host.clone(), session));
            }
        }
        None
    }
    /// The line router of Session `id`: the holder's entry to that Session's
    /// lines ([ADR 027 D2](../../../docs/adr/027-cross-scope-access-by-id.md),
    /// [#2027](https://github.com/arcships/dim/issues/2027)). Only the crate
    /// that holds the Agent gets one, and a bare `Session` has no path to it.
    pub(crate) fn routed_session(&self, id: &str) -> Option<dim_agent_runtime::RoutedSession> {
        self.session(id)
            .and_then(|(host, _)| host.agent.routed_session(id))
    }
    /// The line `line` of Session `id` held by `host`, for code that reached
    /// the Session through [`Self::session`] and keeps its host.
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
    /// The line `line` of Session `id`, resolved as the route resolves it: the
    /// holder reads and drives the line through the returned handle.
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
    /// The Agent owning a Session, also after the Session itself closed and
    /// while its Agent is closing; its archives may still be finishing.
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
    /// The business close of Session `id`: it stops the Session's restoration
    /// first, so an `acquire` that finds no loaded Session while this runs
    /// does not load it again, and waits for a restore that already holds the
    /// slot gate to end before closing what it loaded. The runtime close then
    /// completes and the index records that the Session does not load again in
    /// this process. The Session records stay, so a restart loads it again. A
    /// Session no loaded instance holds is already closed.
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
    /// Sessions can also close through the runtime fault supervisor.
    /// Versions of a closing Agent stay until its settlement forgets them.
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
    /// Loaded Sessions with accepted work on any branch or a runtime activity
    /// hold, including detached work an idle shutdown must not disturb.
    pub(crate) fn running_sessions(&self) -> usize {
        self.hosts()
            .iter()
            .flat_map(|host| host.agent.sessions())
            .filter(|session| session.in_use().is_some())
            .count()
    }

    pub(crate) fn pause_sessions(&self) -> Option<Vec<dim_agent_runtime::SessionPause>> {
        self.hosts()
            .iter()
            .flat_map(|host| host.agent.sessions())
            .map(|session| session.pause_if_idle())
            .collect()
    }

    /// The public directory: the default Agent and the Agents
    /// `agent.create` made. An owned Agent belongs to one Team and is reached
    /// through Collaboration's tool.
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

    /// Loads the default Agent, or the stored Agents, and the stored Session
    /// owners. Each `AgentsPlugin` generation calls it before publishing the
    /// index. Agents an earlier generation loaded are still running and stay
    /// as they are.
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

    /// An instance of the Agent exists, created by this or an earlier
    /// generation.
    fn running(&self, agent_id: &str) -> bool {
        self.directory
            .inner
            .lock()
            .expect("agent index")
            .instances
            .contains_key(agent_id)
    }
    /// See [`Inner::closed`].
    pub(crate) fn closed(&self, id: &str) -> bool {
        self.directory.inner.lock().expect("agent index").closed(id)
    }
    pub(crate) fn session_available(&self, id: &str) -> bool {
        self.host_by_session(id).is_some() && !self.closed(id)
    }
    /// One page of `branch`'s own facts after `after`, at most `limit`, never
    /// past `through`, ending on an atomic batch.
    ///
    /// The Session must already be loaded. An ended line is served by the tree
    /// at its fixed head; otherwise the Session query serves the page. The
    /// `ended_head` check is a snapshot: a line that ends while the query reads
    /// it answers `BranchEnded`, and the page is re-read through the tree at
    /// the fixed head.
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
        // The line is selected once: a line the user ended, one that leaves
        // the tree before the selection, and one that ends during the read are
        // all served from the archive at the fixed cutoff ([#2227]).
        let line = match ended_head(&session, branch) {
            Ok(Some(_)) => None,
            _ => self.line(id, branch).ok(),
        };
        let Some(line) = line else {
            return ended_page(&session, branch, after, limit, through).await;
        };
        match session_history_page(&line, branch, after, limit, through).await {
            // The line ended between the check above and the read: the tree
            // serves it at its fixed head.
            Err(AgentError::UnknownBranch(_) | AgentError::BranchEnded(_)) => {
                ended_page(&session, branch, after, limit, through).await
            }
            page => page,
        }
    }
    /// Whether this index has the native Session store the history window
    /// reads (session-history-window §5.3).
    pub(crate) fn has_session_store(&self) -> bool {
        self.session_store.is_some()
    }
    /// The Session's last activity from the catalog projection, when this
    /// index has a native store. The active picker reads it without a lease.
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
    /// Session `id`'s owner and its slot, created if needed, in one step
    /// under the index lock. A delete forgets the owner and drops the slot
    /// under that lock too, so a deleted Session never gets a new, open
    /// slot: it stays `session_closed` rather than being restored.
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
        let activity = self
            .activity
            .take_hold()
            .ok_or_else(|| AgentError::Reloading("process admission".into()))?;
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
        // The slot's gate is held for a whole operation and for a close, so
        // waiting for it is waiting on the Session. A closed Session answers
        // `Closed` as before; one that is still closing is admitted as before,
        // so a concurrent close waits for that close's cleanup instead of
        // answering first. An index that is stopping answers a reload the
        // caller retries once the next generation holds the Session
        // ([#2027]).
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
                            .authorize_project(config.cwd.clone().into(), &self.stopping)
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
                        // The close stopped this Session's restoration while
                        // this restore ran: release what it loaded and refuse it.
                        // The ownership guard ends what the load registered.
                        if let Err(error) = session.close().await {
                            tracing::warn!(%error, session_id = %restoring, "Restored Session close failed");
                        }
                        return Err(AgentError::Closed(restoring));
                    }
                    // The Session is loaded: its ownership ends with its close,
                    // including one this process did not start.
                    if let Some(ownership) = ownership {
                        tokio::spawn(ownership.when_closed(session.closed()));
                    }
                    // Announcing the load neither adds nor takes ownership away:
                    // a refused announcement leaves the loaded Session owning
                    // its project until it closes.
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
            activity: Arc::new(activity),
        })
    }
    /// One pass of idle unload ([§6.1](../../../docs/design/appserver/idle-unload.md#61-the-pass)).
    /// `marks` holds the slot and acquire count of each Session the previous
    /// pass found lease-free. One still lease-free with that count has been
    /// for at least the grace period, and is released under its admission
    /// gate, which the pass never waits for. The pass then drops the slots
    /// that nothing holds any more.
    async fn unload_idle(&self, marks: &mut HashMap<String, (Arc<SessionSlot>, u64)>) {
        let Some(_activity) = self.activity.take_hold() else {
            return;
        };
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
                if slot.closed.load(Ordering::Acquire) || slot.uses.load(Ordering::Acquire) > 0 {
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
        let mut page = store
            .catalog(request, agent, version, hosts, excluded, cancel.clone())
            .await?;
        for summary in &mut page.sessions {
            summary.closed = closed.contains(&summary.session.session_id);
            let Some((_, session)) = self.session(&summary.session.session_id) else {
                summary.attention = Some(SessionAttention::default());
                continue;
            };
            summary.attention = Some(SessionAttention::read(&session));
            // The row's `sequence` stays the root's, as the persisted row
            // stores it, so loading or unloading never changes it; the
            // running state follows the line the conversation is on
            // (design §14, §15).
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
        if !page.sessions.is_empty()
            && let Some(managed) = self
                .ctx
                .get()
                .and_then(|ctx| ctx.get::<crate::worktrees::ManagedWorktrees>())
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

    /// The workspace aggregate (session catalog §3.7): the process's stored
    /// catalog rows grouped by workspace, with the closed Sessions this
    /// process holds left out, as the catalog read leaves them out.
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

    /// The directory record of one Session whose lease the caller holds, with
    /// the fields a session summary carries. It reads this Session's title
    /// row and no other Session or history; the caller fills
    /// `attached_clients`.
    ///
    /// Opening a Session must survive the reloads a catalog read fails on. A
    /// title that cannot be read now leaves the title fields absent, and a
    /// branch whose Loop is being replaced reports not running; both reach an
    /// attached client as notices.
    ///
    /// The record's own `sequence` is the root's, the cutoff a client built
    /// before the default branch moved reads its root transcript from; the
    /// line the conversation is on travels beside it as the branch-qualified
    /// cursor (design §14, §15).
    pub(crate) async fn session_record(
        &self,
        host: &AgentHost,
        session: &Session,
        version: u32,
    ) -> dim_agent_runtime::Result<crate::protocol::SessionRecord> {
        let title = match (&self.session_metadata, version >= 3) {
            (_, false) => None,
            (Some(store), true) => Some(match store.read(session.id()).await {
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
        // The running state and the cursor report the line the Session's
        // conversation is on, read once; the record's own sequence stays the
        // root's (design §14, §15).
        let default = default_line(session)?;
        let line = self.line(session.id(), &default)?;
        Ok(crate::protocol::SessionRecord {
            info: crate::protocol::SessionInfo {
                session_id: session.id().to_owned(),
                cwd: session.config().cwd.clone(),
                model: dim_agent_types::ModelId {
                    provider_id: session.config().model.provider_id.clone(),
                    model_id: session.config().model.model_id.clone(),
                },
                created_at: session.created_at(),
                running: line.context().state().is_ok_and(|state| state.running),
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
        })
    }

    /// One Session's preview from its root and its activity from the line its
    /// conversation is on (design §5, §15): the preview is the Session's first
    /// words, which stay where they were written, and a Session reads as recent
    /// by its default branch.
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
                limit: NonZeroU64::new(Self::SUMMARY_SCAN_LIMIT).unwrap(),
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

    /// The newest Session activity timestamp on `default`, the line the
    /// Session's conversation is on, through the fixed cutoff. Idle unload
    /// falls back to persisted facts, which include all published facts.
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

    /// The first event's timestamp on `branch` through the fixed cutoff: the
    /// opening that dates a line other than the root while it has no activity
    /// of its own (session catalog §3.2).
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

    /// Reads `query` on `branch` through `through` from the loaded Session, or
    /// from its stored rows once it is unloading.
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
        Ok(store
            .query(&scope, &query.query, query.page.as_ref())
            .await?
            .result)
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
    /// A new Session id, the options for its prepared creation, and the
    /// ownership guard of the project its `cwd` names: the project is
    /// authorized, then `step` writes the Session's rows. Creation, `launch`
    /// and a fork share it (S5c §9). The guard ends the ownership if the load
    /// fails or is abandoned before the Session reaches the process; a loaded
    /// Session hands it to its close.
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
                        .authorize_project(cwd.into(), &stopping)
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
    pub(crate) async fn create_with_worktree(
        &self,
        host: &AgentHost,
        mut config: SessionConfig,
        version: u32,
        origin: SessionOrigin,
        request: Option<CreateWorktree>,
        cancel: &CancellationToken,
        mut launch: Option<LaunchKeyInput>,
    ) -> Result<(Session, Option<CreatedWorktree>), CreateSessionError> {
        let managed = self.ctx.get().and_then(|ctx| ctx.get::<ManagedWorktrees>());
        let worktree = match (request, &managed) {
            (Some(request), Some(managed)) => Some(
                managed
                    .create(
                        Path::new(&config.cwd),
                        request.base.as_deref(),
                        request.branch.as_deref(),
                        cancel,
                    )
                    .await
                    .map_err(CreateSessionError::Worktree)?,
            ),
            (Some(_), None) => {
                return Err(CreateSessionError::Worktree(WorktreeError::Unavailable(
                    "This daemon has no managed worktree root".into(),
                )));
            }
            (None, _) => None,
        };
        if let Some(created) = &worktree {
            config.cwd = created.prepared.subtree.to_string_lossy().into_owned();
        }
        if let Some(launch) = &mut launch {
            launch.worktree = worktree
                .as_ref()
                .and_then(|created| serde_json::to_string(&created.reply()).ok());
        }
        match self
            .create_session_with_launch(
                host,
                config,
                version,
                None,
                origin,
                worktree.as_ref().map(|created| created.prepared.clone()),
                launch,
            )
            .await
        {
            Ok(session) => Ok((session, worktree)),
            Err(error) => {
                if let (Some(created), Some(managed)) = (&worktree, &managed) {
                    managed.discard(created, cancel).await;
                }
                Err(CreateSessionError::Agent(error))
            }
        }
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

    /// A new Session of `host` under protocol `version`, recorded for it.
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
        let _activity = self
            .activity
            .take_hold()
            .ok_or_else(|| AgentError::Reloading("process admission".into()))?;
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
            None => {
                let session = host
                    .agent
                    .create_session(config, Default::default())
                    .await?;
                self.insert_version(session.id(), &host.agent_id, version);
                Ok(session)
            }
        }
    }
    /// A prepared creation loads its new id ([S5c §7](../../../docs/design/appserver/session-deletion-and-fork.md#7-serialization-and-races)):
    /// it holds the id's admission gate from before its prepare step commits
    /// the rows, which `session.summaries` then shows, until the Session is
    /// published and its protocol version recorded. A delete of the id waits
    /// for the build and closes what it published. A failed creation keeps
    /// no slot once nothing else holds it. `ownership` is the project's guard
    /// from the load that authorized it: a created Session hands it to its
    /// close, and a failed one settles it here.
    pub(crate) async fn admit(
        &self,
        id: &str,
        agent_id: &str,
        version: u32,
        creation: impl Future<Output = dim_agent_runtime::Result<Session>>,
        ownership: Option<ProjectOwnership>,
    ) -> dim_agent_runtime::Result<Session> {
        let _activity = self
            .activity
            .take_hold()
            .ok_or_else(|| AgentError::Reloading("process admission".into()))?;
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
    }
    /// Calls a data face of the live Session `id`, or of one of its lines
    /// ([#2127](https://github.com/arcships/dim/issues/2127),
    /// [ADR 027](../../../docs/adr/027-cross-scope-access-by-id.md) D1, D5):
    /// the Session is loaded for the call and held while it runs, its own scope
    /// resolves a line, and the target's reply and error come back unchanged.
    /// A target that cannot be selected answers `NoSession`,
    /// `SessionClosing`, `SessionReloading`, `SessionUnavailable`, `NoLine` or
    /// `NoService` before the target's operation runs.
    ///
    /// A call from a runtime row carries that row's cancellation `row`: an
    /// input from a row that retires while the Session is acquired writes
    /// nothing and answers `SessionReloading`, as `sessions.input` refused a
    /// retired row before its handoff (S2 §6.2).
    pub(crate) async fn call(
        &self,
        request: crate::agents::sessions::CallRequest,
        row: Option<&tokio_util::sync::CancellationToken>,
    ) -> std::result::Result<Option<serde_json::Value>, RouteError> {
        let id = request.session_id.clone();
        // A replaced or stopping index is transient: the caller retries the
        // Session it knows against the next generation (#2127).
        if self.stopping.is_cancelled() {
            return Err(RouteError::SessionReloading(id));
        }
        let used = self.acquire(&id).await.map_err(|error| match error {
            AgentError::Reloading(_) => RouteError::SessionReloading(id.clone()),
            // The index stopped between the check above and the acquire: the
            // same transient answer, not a missing Session.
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
        // The last admission check of a write before the target runs, with no
        // await in between: an index that stopped or a calling row that retired
        // while the Session was acquired writes nothing. Reads and waits are
        // not refused, so a retiring row can still settle what it wrote.
        let writes = request.service == "timelineContext"
            && matches!(request.method.as_str(), "input" | "inputIfHead" | "inputs");
        if writes
            && (self.stopping.is_cancelled()
                || row.is_some_and(tokio_util::sync::CancellationToken::is_cancelled))
        {
            return Err(RouteError::SessionReloading(id));
        }
        // The router comes from the owning instance: the runtime hands out a
        // handle it alone can build, so a bare `Session` has no path to it.
        let Some(routed) = used.host.agent.routed_session(&id) else {
            // The scope goes away when the Session closes, so a close in this
            // window is that answer rather than an unavailable Session.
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
        // An admitted call runs to its own outcome: the reload replaces the
        // index, not the Session the call holds.
        route_call(&scope, request).await
    }
    /// `session.delete` ([S5c §3.2](../../../docs/design/appserver/session-deletion-and-fork.md#32-sequence)):
    /// holds S's admission gate, so nothing loads or builds S meanwhile,
    /// closes S if it is loaded, has SessionStore remove what it stores of
    /// S, then forgets S and drops its slot, which stays closed until
    /// nothing else holds it. A stored S that was neither loaded nor closed
    /// ends without a close, so the delete announces it with
    /// [`UnloadedSessionDeleted`]. An unknown id has nothing to remove and
    /// keeps no slot. A delete that fails before the rows go leaves a
    /// Session it closed as `session.close` does, closed in this process with
    /// its rows kept (D5); one it did not close loads again on its next use.
    ///
    /// The reply reports whether this call removed the Session: its stored
    /// rows, or, in a daemon without a native store, a loaded Session. A
    /// Session in use is closed and removed as before;
    /// [`Self::delete_if_inactive`] is the delete that refuses it.
    pub(crate) async fn delete(&self, id: &str) -> dim_agent_runtime::Result<bool> {
        let _activity = self
            .activity
            .take_hold()
            .ok_or_else(|| AgentError::Reloading("process admission".into()))?;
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
    }

    /// `session.delete` with `requireInactive`: a Session that is in use is
    /// answered with [`DeleteOutcome::InUse`] and nothing is removed. The
    /// check runs for S under its admission gate, before its led members,
    /// owned Agents, close and store delete, and covers every Session this
    /// delete would remove with it, its led members recursively; their own
    /// deletes need no second check because this one already covered them.
    pub(crate) async fn delete_if_inactive(
        &self,
        id: &str,
    ) -> dim_agent_runtime::Result<DeleteOutcome> {
        dim_agent_runtime::check_session_id(id)?;
        let slot = self.slot(id);
        let gate = slot.gate.lock().await;
        // One match yields both the outcome and what there is to announce, so
        // neither an `unreachable!()` arm nor a second decision is needed.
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

    /// Removes `id` with its admission gate held: its led members, its owned
    /// Agents, its close, what the store holds of it, and its slot. The
    /// caller drops the gate and the slot and sweeps after this returns,
    /// then emits [`Removed::notices`] with [`Self::announce`].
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
        // The delete notice names the Session's owner even when this process
        // never loaded it: `session_owners` still holds the row, and the
        // delete removes it, so it is read here (EventHub §9.1).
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
        // Every delete that removed the Session's stored rows announces
        // itself, loaded or not: a listener that holds state for the Session
        // removes it, and a close, which keeps the rows, does not
        // ([EventHub §9.1]). The notice carries the
        // owner the index held, else the store's, and an empty `agentId` when
        // neither recorded one.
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

    /// Emits a delete's notices. The caller has released the Session's
    /// admission gate: a listener takes the EventHub Session lock
    /// (`crates/dim-event-hub/src/hub.rs`), and a `subscribe` holds that
    /// lock across `sessions.input`, which waits for this gate in
    /// [`AgentIndex::acquire`]. Emitting under the gate would deadlock the
    /// two.
    ///
    /// A led member's delete goes through [`Self::delete`] and announces
    /// after the member's own gate is released; the parent's gate is still
    /// held then. A listener can wait on the parent's gate only through a
    /// `subscribe` to the parent, which takes the parent's Session lock
    /// there; the member's notice reaches a listener that takes the
    /// member's lock alone, so that path does not deadlock.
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
    /// Why `id` is in use, for a delete that requires an inactive Session:
    /// its uses, its hold or a line of it, or a Session it leads, recursively.
    /// `None` when nothing uses it. A Session that is not loaded has no line
    /// and no hold to read; its uses alone answer. Reading them creates no
    /// slot: a Session with no slot has no uses.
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
    /// Whether an Agent has any member Session, loaded or stored. An owned
    /// Agent with none is an incomplete delegation, which no request may
    /// address.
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
    /// An owned Agent with no open member Session closes; its record goes
    /// when no stored member Session keeps it. A public Agent stays loaded.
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
    /// Removes what a delegation cannot leave behind: an owned Agent with no
    /// member Session, and one whose owner Session is gone with its members.
    async fn remove_unfinished(&self, records: &Arc<SqliteStorage>) {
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
    pub(crate) async fn resolve_fork_point(
        &self,
        source: &str,
        anchor: Option<&crate::protocol::ForkAnchor>,
    ) -> Result<u64, RpcError> {
        let usage = self.acquire(source).await?;
        let root = self.line(source, ROOT_BRANCH_ID)?;
        let through = root.sequence();
        let at = match anchor {
            Some(anchor) => fork::message_cut(&root, through, anchor).await?,
            None => through,
        };
        fork::validate_cut(&root, at).await?;
        if usage.session.is_closing() {
            return Err(AgentError::Closed(source.into()).into());
        }
        if usage.session.config().collaboration_role == CollaborationRole::Member {
            return Err(
                AgentError::InvalidInput("a member conversation cannot be forked".into()).into(),
            );
        }
        Ok(at)
    }

    /// `session.fork` ([S5c §6](../../../docs/design/appserver/session-deletion-and-fork.md#6-fork)):
    /// acquires the source, restoring it if needed, and checks the cut as
    /// `session.branch_create` does (at most the published `main` head, the
    /// end of an atomic batch, a context boundary) and as a rest point. The
    /// fork is a prepared creation whose prepare step is SessionStore's fork
    /// transaction; it belongs to the source's Agent and protocol version,
    /// and its `main` opens with `branch/resume`.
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
        let checked =
            async { fork::validate_cut(&self.line(source, ROOT_BRANCH_ID)?, at).await }.await;
        if session.is_closing() {
            return Err(AgentError::Closed(source.into()).into());
        }
        checked?;
        let version = self
            .version_of(source)
            .ok_or_else(|| AgentError::Closed(source.into()))?;
        // The record is the Session's current configuration: an in-place
        // update (`session.language.update`) rewrites it, while the live
        // Session keeps the value its apply ran with at creation. One read
        // feeds the live fork and the record the copy writes, so a concurrent
        // update cannot make them disagree.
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
        // A fork of an older protocol keeps the live Session's codemode
        // exclusion; the stored record is written without it, as on create.
        config.exclude_codemode_below(version);
        // A fork starts untitled (session-deletion-and-fork §6.3, SessionTitle
        // A7): the seed is the creation caller's, and copying it would have
        // SessionTitle write the source's stale label at revision 0. The
        // record loses that one member and nothing else: it is built from the
        // source text, so the codemode exclusion `config` may have just gained
        // stays out of it, as the comment above requires.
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
    /// `agent.create`: one more Agent, a peer of every other. A requested
    /// profile comes from outside the process and may only select provided
    /// tools, each once; without one the process default profile applies.
    /// Callers allocate a fresh id before loading so their own
    /// access policy can precede publication in the shared directory.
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
    /// A profile from outside the process lists each tool of its mount list
    /// once. A tool that no part registers is reported when the Session
    /// reads its tools.
    pub fn check_profile(&self, profile: &AgentProfile) -> Result<(), String> {
        let mut seen = BTreeSet::new();
        for tool in profile.tools.iter().flatten() {
            if !seen.insert(tool) {
                return Err(format!("tool {tool} is listed twice"));
            }
        }
        Ok(())
    }
    /// Closes exactly one Agent; other Agents are unaffected. New business
    /// requests fail with agent_unknown from the removal on; closing requests
    /// still locate the Agent until its settlement finishes.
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
    /// Process shutdown phase one: business settlement of every Agent.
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
        let activity = Arc::new(
            self.activity
                .take_hold()
                .ok_or_else(|| AgentError::Reloading("process admission".into()))?,
        );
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
        let creating = activity.clone();
        let deadline = tokio::time::Instant::now() + self.startup_timeout;
        let timed_out = || AgentError::Build(format!("agent {agent_id} initialization timed out"));
        let creating_loader = loader.clone();
        let mut creation = tokio::spawn(async move {
            let _activity = creating;
            #[cfg(test)]
            tests::creation_held(&spec.agent_id, &root).await;
            creating_loader
                .create_instance(&root, AGENT_GROUP)
                .with(spec)
                .await
        });
        let instance = match tokio::time::timeout_at(deadline, &mut creation).await {
            Ok(Ok(Ok(instance))) => instance,
            Ok(Ok(Err(error))) => {
                self.forget(&agent_id);
                return Err(AgentOpError::Build(AgentError::Build(error.to_string())));
            }
            Ok(Err(error)) => {
                self.forget(&agent_id);
                return Err(AgentOpError::Build(AgentError::fault(
                    "agent creation",
                    error.to_string(),
                )));
            }
            Err(_) => {
                self.forget(&agent_id);
                tokio::spawn(async move {
                    let _activity = activity;
                    if let Ok(Ok(instance)) = creation.await {
                        let _ = instance.view.shutdown().await;
                    }
                });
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
        Ok(host)
    }
    /// Drops an Agent from the directory; see [`AgentDirectory::forget`].
    pub(crate) fn forget(&self, agent_id: &str) {
        self.directory.forget(agent_id);
    }
}

type StoredKeys = (
    Key<Store>,
    Key<SessionStore>,
    Key<SqliteStorage>,
    Key<SessionMetadataService>,
);

/// Owns every Agent subtree: the process assembly entry.
pub(crate) struct AgentsPlugin {
    builder: AgentBuilder,
    config: Arc<ServerConfig>,
    /// The process root: top-level loader instances are created from it.
    root: Ctx,
    /// Native storage only with a database.
    stored: Option<StoredKeys>,
    /// Settings only with local execution.
    settings: Option<Key<SettingsService>>,
    loader: Key<Loader>,
    directory: Key<AgentDirectory>,
    activity: Key<ProcessActivity>,
    parts: Key<dim_agent_runtime::PartRegistry>,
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
                .then(|| Ok::<_, Error>((names.key()?, names.key()?, names.key()?, names.key()?)))
                .transpose()?,
            settings: config
                .local_execution()
                .then(|| names.key::<SettingsService>())
                .transpose()?,
            loader: names.key()?,
            directory: Key::of(),
            activity: names.key()?,
            parts: names.key()?,
            builder,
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
        if let Some((store, native, storage, metadata)) = &self.stored {
            injects.push(store.erase());
            injects.push(native.erase());
            injects.push(storage.erase());
            injects.push(metadata.erase());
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
                Some((store, native, storage, metadata)) => Some((
                    ctx.require_at(store)?,
                    ctx.require_at(native)?,
                    ctx.require_at(storage)?,
                    ctx.require_at(metadata)?,
                )),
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
            let (records, session_store, session_metadata) = match stored {
                Some((store, native, storage, metadata)) => {
                    builder.timeline_store(native.timeline_store());
                    (Some(storage), Some(store), Some(metadata))
                }
                None => (None, None, None),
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
                session_metadata,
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

/// The loader row of the Agent group: each Agent is its plugin and its
/// Sessions (`session_row`), with the builder's process values.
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

/// What an Agent instance is created with.
struct AgentSpec {
    builder: AgentBuilder,
    agent_id: String,
    default: bool,
    profile: AgentProfile,
    owner: Option<String>,
}

/// Registers the module of the Agent instance's plugin.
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

/// One Agent: the plugin of its loader instance. Its Sessions are instances
/// created beside it; it owns their protocol identity. It depends only on the
/// directory and the loader, which do not reload, so it unloads only when its
/// Agent is closed or the process stops; both settle the Sessions first. Its
/// own cleanup repeats that settlement idempotently; effects unload in
/// reverse order.
struct AgentScopePlugin(Arc<AgentSpec>);
impl Plugin for AgentScopePlugin {
    type Deps = (Arc<AgentDirectory>, Arc<Loader>);
    fn name(&self) -> &str {
        "AgentScope"
    }
    async fn apply(&self, ctx: &Ctx, (directory, loader): Self::Deps) -> rutis::Result {
        let spec = &self.0;
        let slot = Arc::new(Mutex::new(None));
        let sessions = ctx.plugin(Sessions(slot.clone()));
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

/// Host of the listeners on one Agent's Sessions. A child of the Agent
/// plugin registered before its settlement, it unloads after the Sessions
/// closed.
struct Sessions(Arc<Mutex<Option<Ctx>>>);
impl Plugin for Sessions {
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
