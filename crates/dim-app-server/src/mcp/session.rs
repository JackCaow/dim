use super::{
    McpConnection, McpError, McpServerEntry, McpSource,
    server::{APP_MEDIA_TYPE, McpServerError, McpServerState, McpTool, ToolScope, ViewFailure},
};
use dim_agent_capabilities::{
    host::{HostError, HostFuture, ToolExecutionContext},
    tool_registry::{
        McpBindingOwner, McpToolProvenance, ToolConcurrency, ToolContribution, ToolHandler,
        ToolProvider, ToolProviderChanged, ToolRegistry, ToolSourceSet, tool_provider_changes,
    },
};
use dim_agent_runtime::{
    AgentBuilder, Names, PublicService, SESSION_GROUP, SessionLifecycle, SessionLoader,
    SessionScope, StateCell,
};
use dim_agent_types::{
    McpToolOrigin, McpToolSource, ToolCall, ToolContent, ToolDefinition, ToolMetadata, ToolResult,
    ToolSource,
};
use rutis::host::{BoxFuture, CtxHost, DynPlugin, Effect, InstanceId, Key, TypeKey};
use rutis::{Ctx, Error, Event};
use std::{
    collections::BTreeMap,
    path::Path,
    sync::{Arc, Mutex},
};
use tokio::sync::watch;
use tokio_util::{sync::CancellationToken, task::TaskTracker};

pub fn install(builder: &mut AgentBuilder) {
    crate::register_names(builder.catalog_mut());
    builder
        .session_extension_part::<dim_agent_runtime::SessionInstanceDefinition>(
            super::publication::GROUP,
            "McpServer",
            |names, value| {
                Ok(Box::new(super::publication::ConnectionPlugin::new(
                    value,
                    names.instance(dim_agent_runtime::SESSION_GROUP)?,
                )))
            },
        )
        .require_part("McpSession")
        .require_part("TemporaryMcp");
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize)]
#[serde(tag = "state", rename_all = "camelCase")]
pub enum McpSourceState {
    Disabled,
    Connecting,
    Ready { version: String },
    Failed { message: String },
    Disconnected { message: String },
    AuthRequired { expired: bool },
}
impl McpSourceState {
    pub fn into_wire(self) -> (&'static str, Option<String>, Option<String>) {
        match self {
            Self::Disabled => ("disabled", None, None),
            Self::Connecting => ("connecting", None, None),
            Self::Ready { version } => ("ready", Some(version), None),
            Self::Failed { message } => ("failed", None, Some(message)),
            Self::Disconnected { message } => ("disconnected", None, Some(message)),
            Self::AuthRequired { expired } => (
                "auth_required",
                None,
                Some(
                    if expired {
                        "authorization expired"
                    } else {
                        "authorization required"
                    }
                    .into(),
                ),
            ),
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct McpSessionState {
    pub servers: BTreeMap<String, McpSourceState>,
    pub catalog_error: Option<String>,
    pub closed: bool,
}

pub fn state_changes(session_id: &str) -> String {
    format!("mcp/session/{session_id}")
}

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub struct McpStateChanged {
    channel: String,
}
impl Event for McpStateChanged {
    const NAME: &'static str = "mcp.state_changed";
    type Value = ();
    fn name(&self) -> &str {
        &self.channel
    }
}

#[derive(Debug, Clone, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct McpWidgetResult {
    pub server: String,
    pub name: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    pub input_schema: dim_agent_types::JsonSchema,
    pub uri: String,
    pub mime_type: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub text: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub blob: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub app: Option<dim_agent_types::JsonObject>,
}

#[derive(Debug, Clone, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct McpAppCallResult {
    pub content: ToolContent,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub structured_content: Option<dim_agent_types::JsonObject>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub is_error: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub meta: Option<dim_agent_types::JsonObject>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum McpAppError {
    #[error("the tool declares no widget document")]
    Absent,
    #[error("the widget document is not a text/html;profile=mcp-app resource")]
    Unsupported,
    #[error("the tool is not callable by an app")]
    NotCallable,
    #[error("the MCP server is not an entry of this Session")]
    UnknownServer,
    #[error("the MCP server has no usable connection")]
    Unavailable,
    #[error("the request did not reach the MCP connection")]
    Refused,
    #[error("the request reached the MCP connection and its outcome is unknown")]
    Unknown,
}
impl From<ViewFailure> for McpAppError {
    fn from(failure: ViewFailure) -> Self {
        match failure {
            ViewFailure::Refused(McpServerError::AuthRequired { .. })
            | ViewFailure::Refused(McpServerError::InsufficientScope(_))
            | ViewFailure::Unanswered(McpServerError::AuthRequired { .. })
            | ViewFailure::Unanswered(McpServerError::InsufficientScope(_)) => Self::Unavailable,
            ViewFailure::Refused(_) => Self::Refused,
            ViewFailure::Unanswered(_) => Self::Unknown,
        }
    }
}

const MAX_APP_DOCUMENT_BYTES: usize = 4 * 1024 * 1024;

fn usable(state: McpServerState) -> bool {
    matches!(
        state,
        McpServerState::Disconnected | McpServerState::Connected
    )
}

pub struct McpSession {
    files: Option<Arc<dim_agent_capabilities::host::SessionFiles>>,
    session_id: String,
    connections: super::McpOwner,
    entries: Mutex<BTreeMap<String, Published>>,
    names: Mutex<BTreeMap<String, PublishedTool>>,
    state: StateCell<McpSessionState>,
    ctx: Ctx,
    session: InstanceId,
    refresh: watch::Sender<()>,
    stopped: CancellationToken,
}

struct Published {
    set: Arc<ToolSourceSet>,
    connection: Arc<McpConnection>,
}

#[derive(Clone)]
struct PublishedTool {
    server: String,
    name: String,
}
impl PublicService for McpSession {}
#[rutis::service]
impl McpSession {
    pub fn state(&self) -> McpSessionState {
        self.state.get()
    }
    pub fn refresh(&self) -> Result<(), McpError> {
        if self.stopped.is_cancelled() {
            return Err(McpError::Closed);
        }
        self.refresh.send_replace(());
        Ok(())
    }
    fn update_state(&self, update: impl FnOnce(&mut McpSessionState)) {
        self.state.update(update);
        self.state_changed();
    }
    fn set_state(&self, state: McpSessionState) {
        self.state.set(state);
        self.state_changed();
    }
    fn state_changed(&self) {
        if let Err(error) = self.ctx.emit(McpStateChanged {
            channel: state_changes(&self.session_id),
        }) {
            tracing::warn!(%error, "failed to publish mcp.state_changed");
        }
    }
    fn publish(
        &self,
        id: &str,
        published: Option<(Arc<ToolSourceSet>, Arc<McpConnection>)>,
        status: McpSourceState,
        cancel: &CancellationToken,
    ) {
        let mut entries = self.entries.lock().unwrap();
        let mut names = self.names.lock().unwrap();
        if cancel.is_cancelled() {
            return;
        }
        match published {
            Some((set, connection)) => {
                names.retain(|_, tool| tool.server != id);
                for tool in &set.tools {
                    if let Some(origin) = published_tool(&tool.definition) {
                        names.insert(tool.definition.name.clone(), origin.clone());
                        names.insert(
                            dim_agent_capabilities::mcp_names::legacy(&origin.server, &origin.name),
                            origin,
                        );
                    }
                }
                entries.insert(id.to_owned(), Published { set, connection });
            }
            None => {
                entries.remove(id);
            }
        }
        self.update_state(|state| {
            state.servers.insert(id.to_owned(), status);
        });
        drop(names);
        drop(entries);
        self.tools_changed();
    }
    fn remove(&self, id: &str) {
        let mut entries = self.entries.lock().unwrap();
        entries.remove(id);
        self.update_state(|state| {
            state.servers.remove(id);
        });
        drop(entries);
        self.tools_changed();
    }
    fn tools_changed(&self) {
        if let Err(error) = self.ctx.emit(ToolProviderChanged {
            name: tool_provider_changes(self.session),
        }) {
            tracing::warn!(%error, "failed to publish tools.provider_changed");
        }
    }

    pub async fn widget(
        &self,
        published: String,
    ) -> std::result::Result<McpWidgetResult, McpAppError> {
        if self.stopped.is_cancelled() {
            return Err(McpAppError::Unavailable);
        }
        let cancel = self.stopped.child_token();
        let _dropped = cancel.clone().drop_guard();
        let resolved = self
            .names
            .lock()
            .unwrap()
            .get(&published)
            .cloned()
            .ok_or(McpAppError::Absent)?;
        let server = resolved.server;
        let name = resolved.name;
        let connection = {
            let entries = self.entries.lock().unwrap();
            entries
                .get(&server)
                .map(|entry| entry.connection.clone())
                .ok_or(McpAppError::Unavailable)?
        };
        if !usable(connection.state()) {
            return Err(McpAppError::Unavailable);
        }
        let discovered = connection.discovered().ok_or(McpAppError::Absent)?;
        let tool = discovered
            .iter()
            .find(|tool| tool.name == name)
            .ok_or(McpAppError::Absent)?;
        let uri = tool
            .ui
            .as_ref()
            .and_then(|ui| ui.resource_uri.clone())
            .ok_or(McpAppError::Absent)?;
        if !uri.starts_with("ui://") {
            return Err(McpAppError::Unsupported);
        }
        let document = connection
            .resource(uri.clone(), &cancel)
            .await
            .map_err(McpAppError::from)?;
        let mime_type = document.mime_type.ok_or(McpAppError::Unsupported)?;
        if mime_type != APP_MEDIA_TYPE {
            return Err(McpAppError::Unsupported);
        }
        let size = match (&document.text, &document.blob) {
            (Some(text), None) => text.len(),
            (None, Some(blob)) => base64::decoded_len_estimate(blob.len()),
            _ => return Err(McpAppError::Unsupported),
        };
        if size > MAX_APP_DOCUMENT_BYTES {
            return Err(McpAppError::Unsupported);
        }
        Ok(McpWidgetResult {
            server,
            name,
            description: tool.description.clone(),
            input_schema: tool.input_schema.clone(),
            uri,
            mime_type,
            text: document.text,
            blob: document.blob,
            app: document
                .meta
                .and_then(|meta| meta.get("ui").and_then(|ui| ui.as_object()).cloned()),
        })
    }

    pub async fn call(
        &self,
        server: String,
        tool: String,
        arguments: dim_agent_types::JsonObject,
    ) -> std::result::Result<McpAppCallResult, McpAppError> {
        if self.stopped.is_cancelled() {
            return Err(McpAppError::Unavailable);
        }
        let cancel = self.stopped.child_token();
        let _dropped = cancel.clone().drop_guard();
        if !self.state.get().servers.contains_key(&server) {
            return Err(McpAppError::UnknownServer);
        }
        let connection = {
            let entries = self.entries.lock().unwrap();
            entries
                .get(&server)
                .map(|entry| entry.connection.clone())
                .ok_or(McpAppError::Unavailable)?
        };
        if !usable(connection.state()) {
            return Err(McpAppError::Unavailable);
        }
        let discovered = connection.discovered().ok_or(McpAppError::Unavailable)?;
        let tool = discovered
            .iter()
            .find(|discovered| discovered.name == tool)
            .ok_or(McpAppError::Absent)?;
        if !tool.ui.as_ref().is_none_or(|ui| ui.allows(ToolScope::App)) {
            return Err(McpAppError::NotCallable);
        }
        let answer = connection
            .call_result(tool.name.clone(), arguments, &cancel)
            .await
            .map_err(McpAppError::from)?;
        Ok(McpAppCallResult {
            content: ToolContent::Blocks(answer.content),
            structured_content: answer.structured_content,
            is_error: answer.is_error,
            meta: answer.meta,
        })
    }
}
struct Sources(Arc<McpSession>);
impl ToolProvider for Sources {
    fn sets(&self) -> Vec<Arc<ToolSourceSet>> {
        self.0
            .entries
            .lock()
            .unwrap()
            .values()
            .map(|entry| entry.set.clone())
            .collect()
    }
}

pub struct McpSessionPlugin {
    files: Key<dim_agent_capabilities::host::SessionFiles>,
    identity: Key<dim_agent_runtime::SessionScope>,
    session: InstanceId,
    mcp: Key<McpSession>,
    directory: Key<super::McpOperations>,
    config: Key<SessionScope>,
    loader: Key<SessionLoader>,
    lifecycle: Key<SessionLifecycle>,
    tools: Key<ToolRegistry>,
}
impl McpSessionPlugin {
    pub fn new(names: &Names<'_>) -> Result<Self, Error> {
        Ok(Self {
            files: names.key()?,
            identity: names.key()?,
            session: names.instance(SESSION_GROUP)?,
            mcp: names.key()?,
            directory: super::management_key(),
            config: names.key()?,
            loader: names.key()?,
            lifecycle: names.key()?,
            tools: names.key()?,
        })
    }
}
impl DynPlugin for McpSessionPlugin {
    fn name(&self) -> &str {
        "McpSession"
    }
    fn injects(&self) -> Vec<TypeKey> {
        vec![
            self.directory.erase(),
            self.identity.erase(),
            self.config.erase(),
            self.loader.erase(),
            self.lifecycle.erase(),
            self.tools.erase(),
        ]
    }
    fn apply<'a>(&'a self, ctx: &'a Ctx) -> BoxFuture<'a, rutis::Result<Effect>> {
        Box::pin(async move {
            let directory = ctx.require_at(&self.directory)?;
            let config = Arc::new(
                ctx.require_at(&self.config)?
                    .describe()
                    .map_err(|error| {
                        rutis::Error::msg(format!("Session description unavailable: {error}"))
                    })?
                    .config,
            );
            let loader = ctx.require_at(&self.loader)?;
            let session = ctx.require_at(&self.lifecycle)?;
            let tools = ctx.require_at(&self.tools)?;
            let project = directory.project_root(Path::new(&config.cwd));
            let settings = super::config::settings_changes(ctx)?;
            let applied = directory.applied();
            let stopped = ctx.cancellation_token();
            let owner = Arc::new(McpSession {
                files: ctx.get_at(&self.files),
                session_id: ctx.require_at(&self.identity)?.session_id(),
                connections: super::McpOwner::in_session(
                    ctx.clone(),
                    loader,
                    self.session,
                    ctx.require_at(&self.identity)?,
                ),
                entries: Mutex::default(),
                names: Mutex::default(),
                state: StateCell::new(McpSessionState::default()),
                ctx: ctx.clone(),
                session: self.session,
                refresh: watch::Sender::new(()),
                stopped: stopped.clone(),
            });
            let refresh = owner.refresh.subscribe();
            let tasks = TaskTracker::new();
            let cleanup = owner.clone();
            let drain = tasks.clone();
            let publication = directory.clone();
            ctx.effect(move || async move {
                drain.close();
                drain.wait().await;
                cleanup.entries.lock().unwrap().clear();
                cleanup.names.lock().unwrap().clear();
                cleanup.set_state(McpSessionState {
                    closed: true,
                    ..Default::default()
                });
                publication.refresh();
                Ok(())
            })?;
            ctx.provide_at(self.mcp.clone(), owner.clone())?;
            ToolRegistry::register_source(&tools, ctx, "mcp", Arc::new(Sources(owner.clone())))?;
            let workers = tasks.clone();
            tasks.spawn(async move {
                tokio::select! {
                    _ = owner.stopped.cancelled() => return,
                    published = session.activated() => if !published { return },
                }
                let changes = Changes {
                    settings,
                    applied,
                    refresh,
                };
                reconcile(directory, owner, project, &session, changes, workers).await
            });
            Ok(Effect::Done)
        })
    }
}

struct Changes {
    settings: watch::Receiver<()>,
    applied: watch::Receiver<BTreeMap<super::McpSource, super::McpApplication>>,
    refresh: watch::Receiver<()>,
}

struct Active {
    entry: McpServerEntry,
    cancel: CancellationToken,
    lease: Arc<Lease>,
}

#[derive(Default)]
struct Lease(Mutex<Option<Arc<McpConnection>>>);
impl Lease {
    fn hold(&self, connection: &Arc<McpConnection>) {
        *self.0.lock().unwrap() = Some(connection.clone());
    }
    fn release(&self) {
        *self.0.lock().unwrap() = None;
    }
}

fn start_discovery(
    directory: &Arc<super::McpOperations>,
    owner: &Arc<McpSession>,
    project: Option<usize>,
    id: &str,
    cancel: &CancellationToken,
    lease: &Arc<Lease>,
    tasks: &TaskTracker,
) {
    owner.update_state(|state| {
        state
            .servers
            .insert(id.to_owned(), McpSourceState::Connecting);
    });
    tasks.spawn(discover(
        directory.clone(),
        owner.clone(),
        project,
        id.to_owned(),
        cancel.clone(),
        lease.clone(),
    ));
}

async fn reconcile(
    directory: Arc<super::McpOperations>,
    owner: Arc<McpSession>,
    project: Option<usize>,
    session: &SessionLifecycle,
    mut changes: Changes,
    tasks: TaskTracker,
) {
    let mut active: BTreeMap<String, Active> = BTreeMap::new();
    let mut force = false;
    let closing = session.closing();
    tokio::pin!(closing);
    loop {
        if owner.stopped.is_cancelled() {
            break;
        }
        let catalog = tokio::select! {
            biased;
            _ = &mut closing => break,
            catalog = directory.catalog(project, &owner.stopped) => catalog,
        };
        match catalog {
            Ok(catalog) => {
                owner.update_state(|state| state.catalog_error = None);
                let entries = catalog.servers;
                active.retain(|id, active| {
                    let keep = !active.cancel.is_cancelled()
                        && entries.get(id).is_some_and(|next| {
                            next.source == active.entry.source
                                && next.configuration == active.entry.configuration
                        });
                    if !keep {
                        active.cancel.cancel();
                        if !entries.get(id).is_some_and(McpServerEntry::enabled) {
                            owner.remove(id);
                        }
                    }
                    keep
                });
                if force {
                    for (id, active) in active.iter_mut() {
                        active.cancel.cancel();
                        active.cancel = owner.stopped.child_token();
                        if active.entry.enabled() {
                            start_discovery(
                                &directory,
                                &owner,
                                project,
                                id,
                                &active.cancel,
                                &active.lease,
                                &tasks,
                            );
                        }
                    }
                }
                for (id, entry) in entries {
                    if active.contains_key(&id) {
                        continue;
                    }
                    let cancel = owner.stopped.child_token();
                    let lease = Arc::new(Lease::default());
                    if entry.enabled() {
                        start_discovery(&directory, &owner, project, &id, &cancel, &lease, &tasks);
                    } else {
                        owner.publish(&id, None, McpSourceState::Disabled, &cancel);
                    }
                    active.insert(
                        id,
                        Active {
                            entry,
                            cancel,
                            lease,
                        },
                    );
                }
            }
            Err(error) => {
                owner.update_state(|state| state.catalog_error = Some(error.to_string()));
            }
        }
        force = tokio::select! {
            biased;
            _ = &mut closing => break,
            _ = owner.stopped.cancelled() => break,
            result = changes.refresh.changed() => { if result.is_err() { break; } true },
            result = changes.settings.changed() => { if result.is_err() { break; } false },
            result = changes.applied.changed() => { if result.is_err() { break; } false },
        };
    }
    for (_, active) in active {
        active.cancel.cancel();
    }
}

async fn discover(
    directory: Arc<super::McpOperations>,
    owner: Arc<McpSession>,
    project: Option<usize>,
    id: String,
    cancel: CancellationToken,
    lease: Arc<Lease>,
) {
    let mut held = None;
    let result = async {
        let connection = directory
            .server(owner.connections.clone(), project, id.clone(), &cancel)
            .await?;
        let source = connection
            .source()
            .expect("a configured MCP connection names its source");
        lease.hold(&connection);
        held = Some(connection.clone());
        let mut changed = connection.tool_changes();
        let mut state = connection.subscribe();
        let mut credential = connection.credential_changes();
        let mut previous: Option<Vec<McpTool>> = None;
        let mut published: Option<Arc<ToolSourceSet>> = None;
        let mut generation = connection.generation();
        'discover: loop {
            if cancel.is_cancelled() {
                return Ok(());
            }
            if let Some(credential) = credential.as_mut() {
                credential.borrow_and_update();
            }
            let _ = state.borrow_and_update();
            let refused = match connection.tools(&cancel).await {
                Err(McpServerError::AuthRequired { expired }) => Some(expired),
                Err(McpServerError::InsufficientScope(_)) => Some(false),
                result => {
                    let tools = match result {
                        Ok(tools) => tools,
                        Err(error) => {
                            if matches!(error, McpServerError::Closed) {
                                return Err(McpError::Unavailable);
                            }
                            if matches!(error, McpServerError::Cancelled) {
                                return Ok(());
                            }
                            let message = connection.failure().unwrap_or_else(|| error.to_string());
                            let set = published.clone().map(|set| (set, connection.clone()));
                            match connection.state() {
                                McpServerState::Failed => {
                                    owner.publish(
                                        &id,
                                        set,
                                        McpSourceState::Failed { message },
                                        &cancel,
                                    );
                                    wait_for_attempt(
                                        &cancel,
                                        &mut state,
                                        &mut changed,
                                        &mut credential,
                                        true,
                                    )
                                    .await?;
                                    continue 'discover;
                                }
                                McpServerState::Disconnected => {
                                    owner.publish(
                                        &id,
                                        set,
                                        McpSourceState::Disconnected { message },
                                        &cancel,
                                    );
                                    wait_for_attempt(
                                        &cancel,
                                        &mut state,
                                        &mut changed,
                                        &mut credential,
                                        false,
                                    )
                                    .await?;
                                    continue 'discover;
                                }
                                _ => return Err(error.into()),
                            }
                        }
                    };
                    if matches!(connection.state(), McpServerState::Closed) {
                        return Err(McpError::Unavailable);
                    }
                    let current = connection.generation();
                    if previous.as_ref() != Some(&tools) || current != generation {
                        let version = uuid::Uuid::new_v4().to_string();
                        let set = Arc::new(ToolSourceSet {
                            key: format!("mcp:{id}"),
                            version: version.clone(),
                            tools: tools
                                .iter()
                                .filter(|tool| model_visible(tool))
                                .map(|tool| {
                                    contribution(
                                        &id,
                                        tool,
                                        connection.clone(),
                                        owner.stopped.clone(),
                                        owner.files.clone(),
                                        owner.session_id.clone(),
                                        McpToolProvenance {
                                            origin: McpToolOrigin {
                                                source: tool_source(source),
                                                server: id.clone(),
                                                tool: tool.name.clone(),
                                                owner: None,
                                            },
                                            owner: None,
                                        },
                                    )
                                })
                                .collect(),
                        });
                        owner.publish(
                            &id,
                            Some((set.clone(), connection.clone())),
                            McpSourceState::Ready { version },
                            &cancel,
                        );
                        published = Some(set);
                        previous = Some(tools);
                        generation = current;
                    }
                    loop {
                        let current = *state.borrow_and_update();
                        match current {
                            McpServerState::Closed => return Err(McpError::Unavailable),
                            McpServerState::AuthRequired { expired } => break Some(expired),
                            McpServerState::Failed => {
                                let message = connection
                                    .failure()
                                    .unwrap_or_else(|| "MCP connection failed".into());
                                owner.publish(
                                    &id,
                                    published.clone().map(|set| (set, connection.clone())),
                                    McpSourceState::Failed { message },
                                    &cancel,
                                );
                                wait_for_attempt(
                                    &cancel,
                                    &mut state,
                                    &mut changed,
                                    &mut credential,
                                    true,
                                )
                                .await?;
                                continue 'discover;
                            }
                            McpServerState::Disconnected => {
                                let message = connection
                                    .failure()
                                    .unwrap_or_else(|| "MCP connection closed".into());
                                owner.publish(
                                    &id,
                                    published.clone().map(|set| (set, connection.clone())),
                                    McpSourceState::Disconnected { message },
                                    &cancel,
                                );
                                wait_for_attempt(
                                    &cancel,
                                    &mut state,
                                    &mut changed,
                                    &mut credential,
                                    false,
                                )
                                .await?;
                                continue 'discover;
                            }
                            _ => {}
                        }
                        tokio::select! {
                            biased;
                            _ = cancel.cancelled() => return Ok(()),
                            result = state.changed() => {
                                if result.is_err() {
                                    return Err(McpError::Unavailable);
                                }
                            },
                            result = changed.changed() => {
                                if result.is_err() {
                                    return Err(McpError::Unavailable);
                                }
                                continue 'discover;
                            },
                            usable = credential_change(credential.as_mut()) => {
                                if !usable? {
                                    continue 'discover;
                                }
                            },
                        }
                    }
                }
            };
            if let Some(expired) = refused {
                owner.publish(&id, None, McpSourceState::AuthRequired { expired }, &cancel);
                previous = None;
                published = None;
                tokio::select! {
                    biased;
                    _ = cancel.cancelled() => return Ok(()),
                    result = credential_change(credential.as_mut()) => { result?; }
                }
            }
        }
    }
    .await;
    let withdrawn = held.take().is_some_and(|held| held.withdrawn());
    if result.is_err() && !cancel.is_cancelled() {
        lease.release();
    }
    match result {
        Ok(()) => {}
        Err(error) if withdrawn || matches!(error, McpError::Disabled) => {
            owner.publish(&id, None, McpSourceState::Disabled, &cancel);
            cancel.cancel();
        }
        Err(error) => owner.publish(
            &id,
            None,
            McpSourceState::Failed {
                message: error.to_string(),
            },
            &cancel,
        ),
    }
}

async fn wait_for_attempt(
    cancel: &CancellationToken,
    state: &mut watch::Receiver<McpServerState>,
    changed: &mut watch::Receiver<u64>,
    credential: &mut Option<watch::Receiver<bool>>,
    after_cooldown: bool,
) -> std::result::Result<(), McpError> {
    if after_cooldown && !matches!(*state.borrow_and_update(), McpServerState::Failed) {
        return Ok(());
    }
    loop {
        tokio::select! {
            biased;
            _ = cancel.cancelled() => return Ok(()),
            result = state.changed() => {
                if result.is_err() {
                    return Err(McpError::Unavailable);
                }
                return Ok(());
            }
            result = changed.changed() => {
                if result.is_err() {
                    return Err(McpError::Unavailable);
                }
                return Ok(());
            }
            usable = credential_change(credential.as_mut()) => {
                if usable? {
                    return Ok(());
                }
            }
        }
    }
}

async fn credential_change(
    credential: Option<&mut watch::Receiver<bool>>,
) -> Result<bool, McpError> {
    let Some(credential) = credential else {
        return std::future::pending().await;
    };
    credential
        .changed()
        .await
        .map_err(|_| McpError::Unavailable)?;
    Ok(*credential.borrow_and_update())
}

fn published_tool(definition: &ToolDefinition) -> Option<PublishedTool> {
    let metadata = definition.metadata.as_ref()?;
    Some(PublishedTool {
        server: metadata.mcp_server_id.clone()?,
        name: metadata.mcp_original_tool_name.clone()?,
    })
}

fn model_visible(tool: &McpTool) -> bool {
    tool.ui
        .as_ref()
        .is_none_or(|ui| ui.allows(ToolScope::Model))
}

fn tool_source(source: McpSource) -> McpToolSource {
    match source {
        McpSource::User => McpToolSource::User,
        McpSource::Project(_) => McpToolSource::Project,
        McpSource::Plugins => McpToolSource::Plugin,
    }
}

pub(super) fn contribution(
    id: &str,
    tool: &McpTool,
    connection: Arc<McpConnection>,
    stopped: CancellationToken,
    files: Option<Arc<dim_agent_capabilities::host::SessionFiles>>,
    session_id: String,
    provenance: McpToolProvenance,
) -> Arc<ToolContribution> {
    let name = dim_agent_capabilities::mcp_names::mint(&provenance.origin.server, id, &tool.name);
    Arc::new(ToolContribution {
        definition: ToolDefinition {
            name,
            description: tool.description.clone().unwrap_or_default(),
            input_schema: tool.input_schema.clone(),
            source: ToolSource::Dynamic,
            risk: None,
            file_changes: None,
            metadata: Some(ToolMetadata {
                mcp_server_id: Some(id.into()),
                mcp_original_tool_name: Some(tool.name.clone()),
                ..Default::default()
            }),
        },
        handler: Arc::new(McpToolHandler {
            files,
            session_id,
            server: id.to_owned(),
            connection,
            original: tool.name.clone(),
            read_only: tool.read_only,
            provenance,
            stopped,
        }),
    })
}

struct McpToolHandler {
    files: Option<Arc<dim_agent_capabilities::host::SessionFiles>>,
    session_id: String,
    server: String,
    connection: Arc<McpConnection>,
    original: String,
    read_only: bool,
    provenance: McpToolProvenance,
    stopped: CancellationToken,
}
impl ToolHandler for McpToolHandler {
    fn mcp_origin(&self) -> Option<McpToolOrigin> {
        Some(self.provenance.origin.clone())
    }
    fn mcp_owner(&self) -> Option<McpBindingOwner> {
        self.provenance.owner.clone()
    }
    fn concurrency(&self, _: &ToolCall) -> ToolConcurrency {
        if self.read_only {
            ToolConcurrency::Concurrent
        } else {
            ToolConcurrency::Exclusive
        }
    }
    fn execute(
        &self,
        call: ToolCall,
        _: ToolExecutionContext,
        cancel: CancellationToken,
    ) -> HostFuture<'_, ToolResult> {
        Box::pin(async move {
            if self.stopped.is_cancelled() {
                return Err(HostError::Cancelled("MCP Session closed".into()));
            }
            let cancel = cancel.child_token();
            let operation = self
                .connection
                .call(self.original.clone(), call.input, &cancel);
            tokio::pin!(operation);
            let result = tokio::select! {
                biased;
                _ = self.stopped.cancelled() => { cancel.cancel(); operation.await },
                result = &mut operation => result,
            };
            let server = &self.server;
            let refused = |text: String| {
                Ok(ToolResult {
                    content: ToolContent::Text(text),
                    is_error: Some(true),
                    ..ToolResult::default()
                })
            };
            match result {
                Err(McpServerError::AuthRequired { .. }) => refused(format!(
                    "The MCP server \"{server}\" requires the user to sign in. Ask the user to sign in to it with /mcp."
                )),
                Err(McpServerError::InsufficientScope(scopes)) => refused(format!(
                    "The MCP server \"{server}\" needs additional permissions for this tool{}. Ask the user to sign in to it again with /mcp.",
                    if scopes.is_empty() {
                        String::new()
                    } else {
                        format!(" ({scopes})")
                    }
                )),
                Err(error @ (McpServerError::Cancelled | McpServerError::Closed)) => {
                    Err(HostError::Cancelled(error.to_string()))
                }
                Err(other) => Err(HostError::failed(other.to_string())),
                Ok(mut result) => {
                    if let Some(files) = &self.files {
                        dim_agent_capabilities::session_files::store_result(
                            files,
                            &self.session_id,
                            &mut result,
                            &cancel,
                        )
                        .await?;
                    }
                    Ok(result)
                }
            }
        })
    }
}
