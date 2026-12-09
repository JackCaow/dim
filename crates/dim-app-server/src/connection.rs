use crate::outbound::MAX_FRAME_BYTES;
use crate::session_tree::{default_line, ended_head, lines};
use crate::{
    ServerConfig,
    agents::{AgentIndex, DeleteOutcome, SessionUse},
    control::ProcessActivity,
    outbound::{Admission, Frame, Sender},
    protocol::*,
    skills_management::skills_face_error,
};
use axum::extract::ws::{Message, WebSocket};
use dim_agent_capabilities::{
    environment_clients::{ClientChannel, DeclaredClientKind},
    host::{HostError, HostErrorKind, ModelPortError},
    methods::{Accepted, CallSite, CallerConnection, Callers, NotifyError, RpcError},
    permission::{Permission, PermissionState, PermissionUpdateError},
    provider_service::{
        AdoptStartupAdopted, AdoptStartupRequest, PreferencesRequest,
        ProviderService as ProviderFace, ResolveRequest, RetainStartupRequest, StartupTarget,
    },
    skills::SkillsBranch,
    workspace_tools::background::{BackgroundExec, TaskError},
};
use dim_agent_runtime::{AgentError, Names, Session};
use dim_agent_types::{
    ContentBlock, DEFAULT_BRANCH_ID, InputMessageData, ROOT_BRANCH_ID, UserInput,
};
use futures_util::{
    SinkExt, StreamExt,
    stream::{SplitSink, SplitStream},
};
mod attention;
mod mcp;
mod subscription;
mod tree;
mod ui_extensions;
mod upload_staging;
use rutis::host::{BoxFuture, CtxHost, DynPlugin, Effect, Key, TypeKey};
use rutis::{Ctx, Error};
use serde_json::Value;
use std::{
    collections::{HashMap, HashSet},
    io,
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex, OnceLock, RwLock, Weak,
        atomic::{AtomicU64, Ordering},
    },
};
use subscription::Attachment;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader, ReadHalf, WriteHalf};
use tokio_util::{sync::CancellationToken, task::TaskTracker};
use tracing::Instrument;

#[cfg(unix)]
use tokio::net::UnixStream as LocalStream;
#[cfg(windows)]
use tokio::net::windows::named_pipe::NamedPipeServer as LocalStream;
pub(crate) use upload_staging::UploadStaging;

const MAX_REQUESTS: usize = 64;
const CONTROL_RESERVE: usize = 8;

const SUMMARY_READ_ATTEMPTS: usize = 2;

fn rpc_line(
    index: &crate::agents::AgentIndex,
    session: &str,
    line: &str,
) -> Result<dim_agent_runtime::Line, RpcError> {
    index.line(session, line).map_err(RpcError::from)
}

fn summary_record(
    host: &crate::agents::AgentHost,
    session: &Session,
) -> dim_agent_runtime::Result<(SessionInfo, crate::agents::SummaryCutoff)> {
    let default = default_line(session)?;
    let line = crate::agents::AgentIndex::host_line(host, session.id(), &default)?;
    let status = line.context().state()?;
    let cutoff = crate::agents::SummaryCutoff {
        preview_through: crate::agents::AgentIndex::host_line(host, session.id(), ROOT_BRANCH_ID)?
            .sequence(),
        activity_through: line.sequence(),
        default,
    };
    Ok((
        SessionInfo {
            session_id: session.id().to_owned(),
            cwd: session.config().cwd.clone(),
            model: dim_agent_types::ModelId {
                provider_id: session.config().model.provider_id.clone(),
                model_id: session.config().model.model_id.clone(),
            },
            created_at: session.created_at(),
            running: status.running,
            sequence: cutoff.preview_through,
            attached_clients: 0,
            agent_id: Some(host.agent_id.clone()),
            origin: None,
            parent_session_id: None,
            title: Some(crate::storage::TitleFields::default()),
        },
        cutoff,
    ))
}

#[derive(Clone, Debug)]
pub(crate) struct ClientIdentity {
    pub channel: dim_agent_capabilities::environment_clients::ClientChannel,
    pub label: Option<String>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Entry {
    Local,
    Bare,
    Web,
}

pub(crate) enum Reader {
    #[cfg(any(unix, windows))]
    Local(BufReader<ReadHalf<LocalStream>>, Vec<u8>),
    Ws(SplitStream<WebSocket>),
}

pub(crate) enum Writer {
    #[cfg(any(unix, windows))]
    Local(WriteHalf<LocalStream>),
    Ws(SplitSink<WebSocket, Message>),
}

impl Reader {
    async fn next(&mut self) -> io::Result<Option<Vec<u8>>> {
        match self {
            #[cfg(any(unix, windows))]
            Self::Local(reader, bytes) => loop {
                let part = reader.fill_buf().await?;
                if part.is_empty() {
                    return if bytes.is_empty() {
                        Ok(None)
                    } else {
                        Err(io::Error::other("unterminated NDJSON frame"))
                    };
                }
                let newline = part.iter().position(|byte| *byte == b'\n');
                let n = newline.unwrap_or(part.len());
                if bytes.len() + n > MAX_FRAME_BYTES + 1 {
                    return Err(io::Error::other("NDJSON frame exceeds 16 MiB"));
                }
                bytes.extend_from_slice(&part[..n]);
                reader.consume(n + usize::from(newline.is_some()));
                if newline.is_some() {
                    if bytes.last() == Some(&b'\r') {
                        bytes.pop();
                    }
                    if bytes.len() > MAX_FRAME_BYTES {
                        return Err(io::Error::other("NDJSON frame exceeds 16 MiB"));
                    }
                    return Ok(Some(std::mem::take(bytes)));
                }
                if bytes.len() > MAX_FRAME_BYTES && bytes.last() != Some(&b'\r') {
                    return Err(io::Error::other("NDJSON frame exceeds 16 MiB"));
                }
            },
            Self::Ws(reader) => loop {
                match reader.next().await {
                    Some(Ok(Message::Text(text))) => return Ok(Some(text.as_bytes().to_vec())),
                    Some(Ok(Message::Close(_))) | None => return Ok(None),
                    Some(Ok(Message::Ping(_) | Message::Pong(_))) => {}
                    Some(Ok(Message::Binary(_))) => {
                        return Err(io::Error::other("expected a text message"));
                    }
                    Some(Err(error)) => return Err(io::Error::other(error)),
                }
            },
        }
    }
}

impl Writer {
    async fn write(&mut self, bytes: Vec<u8>) -> io::Result<()> {
        match self {
            #[cfg(any(unix, windows))]
            Self::Local(writer) => {
                writer.write_all(&bytes).await?;
                writer.write_all(b"\n").await?;
                writer.flush().await
            }
            Self::Ws(writer) => writer
                .send(Message::Text(
                    String::from_utf8(bytes).map_err(io::Error::other)?.into(),
                ))
                .await
                .map_err(io::Error::other),
        }
    }
}

pub(crate) struct Connection {
    pub(crate) id: String,
    pub(crate) version: OnceLock<u32>,
    pub(crate) features: OnceLock<Vec<String>>,
    pub(crate) instance: OnceLock<String>,
    client: OnceLock<ClientIdentity>,
    pub(crate) entry: Entry,
    hub: Arc<ConnectionHub>,
    pub(crate) closed: CancellationToken,
    pub(crate) sender: Sender,
    shutdown_reply: Mutex<Option<RequestId>>,
    ids: Mutex<HashMap<RequestId, Option<CancellationToken>>>,
    attachments: Mutex<HashMap<String, Attachment>>,
    transitions: tokio::sync::Mutex<()>,
    next_attachment: AtomicU64,
    attention_watch: OnceLock<()>,
}
struct Inflight {
    connection: Arc<Connection>,
    id: RequestId,
}
impl Drop for Inflight {
    fn drop(&mut self) {
        self.connection
            .ids
            .lock()
            .expect("request identities")
            .remove(&self.id);
    }
}

pub(crate) struct DirectConnection {
    id: String,
    features: Vec<String>,
    connection: Weak<Connection>,
    closed: CancellationToken,
    unloading: CancellationToken,
}
impl DirectConnection {
    fn new(connection: &Arc<Connection>, unloading: &CancellationToken) -> Arc<Self> {
        Arc::new(Self {
            id: connection.id.clone(),
            features: connection.features.get().cloned().unwrap_or_default(),
            connection: Arc::downgrade(connection),
            closed: connection.closed.clone(),
            unloading: unloading.clone(),
        })
    }
    fn frame(
        &self,
        method: &str,
        params: serde_json::Map<String, Value>,
    ) -> Result<Frame, NotifyError> {
        let Some(connection) = self.connection.upgrade() else {
            return Err(NotifyError::Gone);
        };
        if self.closed.is_cancelled() || self.unloading.is_cancelled() {
            return Err(NotifyError::Gone);
        }
        connection
            .sender
            .hold(Outbound::message(method.to_owned(), params))
            .map_err(|admission| match admission {
                Admission::TooLarge => NotifyError::TooLarge,
                Admission::Full => NotifyError::Gone,
            })
    }
    fn write(&self, frame: Frame) -> Result<(), NotifyError> {
        let Some(connection) = self.connection.upgrade() else {
            return Err(NotifyError::Gone);
        };
        if connection.sender.push(frame) {
            Ok(())
        } else {
            Err(NotifyError::Gone)
        }
    }
}
impl CallerConnection for DirectConnection {
    fn id(&self) -> &str {
        &self.id
    }
    fn features(&self) -> &[String] {
        &self.features
    }
    fn notify(
        &self,
        method: &str,
        params: serde_json::Map<String, Value>,
    ) -> Result<(), NotifyError> {
        self.write(self.frame(method, params)?)
    }
    fn closed(&self) -> BoxFuture<'static, ()> {
        let (closed, unloading) = (self.closed.clone(), self.unloading.clone());
        Box::pin(async move {
            tokio::select! {
                _ = closed.cancelled() => {}
                _ = unloading.cancelled() => {}
            }
        })
    }
    fn is_closed(&self) -> bool {
        self.closed.is_cancelled() || self.unloading.is_cancelled()
    }
}

pub(crate) struct CallSink {
    direct: Arc<DirectConnection>,
    state: Mutex<CallState>,
}
enum CallState {
    Held(Vec<Frame>),
    Released,
}
impl CallSink {
    fn new(connection: &Arc<Connection>, unloading: &CancellationToken) -> Arc<Self> {
        Arc::new(Self {
            direct: DirectConnection::new(connection, unloading),
            state: Mutex::new(CallState::Held(Vec::new())),
        })
    }
    fn direct(&self) -> Arc<DirectConnection> {
        self.direct.clone()
    }
    fn release(&self) {
        let mut state = self.state.lock().expect("held notifications");
        if let CallState::Held(frames) = &mut *state {
            for frame in frames.drain(..) {
                let _ = self.direct.write(frame);
            }
        }
        *state = CallState::Released;
    }
}
impl CallerConnection for CallSink {
    fn id(&self) -> &str {
        self.direct.id()
    }
    fn features(&self) -> &[String] {
        self.direct.features()
    }
    fn notify(
        &self,
        method: &str,
        params: serde_json::Map<String, Value>,
    ) -> Result<(), NotifyError> {
        let frame = self.direct.frame(method, params)?;
        let mut state = self.state.lock().expect("held notifications");
        match &mut *state {
            CallState::Held(frames) => frames.push(frame),
            CallState::Released => {
                drop(state);
                self.direct.write(frame)?;
            }
        }
        Ok(())
    }
    fn closed(&self) -> BoxFuture<'static, ()> {
        self.direct.closed()
    }
    fn is_closed(&self) -> bool {
        self.direct.is_closed()
    }
}
impl Connection {
    fn new(
        hub: Arc<ConnectionHub>,
        entry: Entry,
        closing: CancellationToken,
    ) -> (Arc<Self>, tokio::sync::mpsc::UnboundedReceiver<Frame>) {
        let closed = closing.child_token();
        let (sender, receiver) = Sender::new(closed.clone());
        let connection = Arc::new(Self {
            id: uuid::Uuid::new_v4().to_string(),
            version: OnceLock::new(),
            features: OnceLock::new(),
            instance: OnceLock::new(),
            client: OnceLock::new(),
            entry,
            closed,
            sender,
            shutdown_reply: Mutex::new(None),
            hub,
            ids: Mutex::new(HashMap::new()),
            attachments: Mutex::new(HashMap::new()),
            transitions: tokio::sync::Mutex::new(()),
            next_attachment: AtomicU64::new(1),
            attention_watch: OnceLock::new(),
        });
        connection
            .hub
            .connections
            .lock()
            .expect("connection index")
            .insert(connection.id.clone(), Arc::downgrade(&connection));
        (connection, receiver)
    }
    async fn run(
        self: Arc<Self>,
        mut reader: Reader,
        mut writer: Writer,
        mut outbound: tokio::sync::mpsc::UnboundedReceiver<Frame>,
    ) {
        let local = self.entry == Entry::Local;
        let closed = self.closed.clone();
        let timeout = self.hub.config().write_timeout;
        let writer_task = tokio::spawn(async move {
            loop {
                let mut frame = tokio::select! {
                    biased;
                    _ = closed.cancelled() => break,
                    frame = outbound.recv() => match frame {
                        Some(frame) => frame,
                        None => break,
                    },
                };
                let bytes = std::mem::take(&mut frame.bytes);
                let result = tokio::time::timeout(timeout, writer.write(bytes)).await;
                if !matches!(result, Ok(Ok(()))) {
                    closed.cancel();
                    return None;
                }
                if let Some(ack) = frame.written.take() {
                    let _ = ack.send(());
                }
            }
            Some(writer)
        });
        let deadline = tokio::time::Instant::now() + self.hub.config().hello_timeout;
        let mut hello = false;
        let mut first_operation = true;
        loop {
            let frame = tokio::select! {
                biased;
                _=self.closed.cancelled()=>break,
                _=tokio::time::sleep_until(deadline),if !hello=>break,
                result=reader.next()=>match result{Ok(Some(frame))=>frame,_=>break},
            };
            let request = match decode(&frame) {
                Ok(request) => request,
                Err((id, error)) => {
                    let _ = self.sender.send(
                        Outbound::Error {
                            jsonrpc: "2.0",
                            id,
                            error,
                        },
                        false,
                    );
                    continue;
                }
            };
            if !hello {
                match request.call {
                    Call::Hello(params)
                        if (1..=PROTOCOL_VERSION).contains(&params.protocol_version)
                            && (self.entry != Entry::Web
                                || params.protocol_version == PROTOCOL_VERSION) =>
                    {
                        let _admitted = match self.hub.admit() {
                            Ok(admitted) => admitted,
                            Err(error) => {
                                let _ = self
                                    .sender
                                    .send(Outbound::result(request.id, Err(error)), false);
                                break;
                            }
                        };
                        let declared = match &params.client_kind {
                            ClientKind::Cli => DeclaredClientKind::Cli,
                            ClientKind::Web => DeclaredClientKind::Web,
                            ClientKind::Other => DeclaredClientKind::Other,
                        };
                        self.client
                            .set(ClientIdentity {
                                channel: ClientChannel::declared(
                                    declared,
                                    params.client_name.as_deref(),
                                ),
                                label: params.client_name.clone(),
                            })
                            .ok();
                        let instance = self
                            .hub
                            .with_rpc(|rpc| {
                                if rpc.stopping.is_cancelled() {
                                    return Err(RpcError::reloading());
                                }
                                if params.protocol_version == PROTOCOL_VERSION
                                    && self.entry != Entry::Bare
                                {
                                    self.follow_ui_extensions().map_err(|error| {
                                        RpcError::service("service_unavailable", error.to_string())
                                    })?;
                                }
                                let instance = rpc.index.server_instance_id().to_owned();
                                self.instance
                                    .set(instance.clone())
                                    .expect("first handshake");
                                Ok((
                                    instance,
                                    rpc.management
                                        .listed()
                                        .into_iter()
                                        .map(|decl| decl.name)
                                        .collect::<Vec<_>>(),
                                ))
                            })
                            .and_then(|instance| instance);
                        let (instance_id, methods) = match instance {
                            Ok(instance) => instance,
                            Err(error) => {
                                let _ = self
                                    .sender
                                    .send(Outbound::result(request.id, Err(error)), false);
                                continue;
                            }
                        };
                        let _ = self.sender.send(
                            Outbound::result(
                                request.id,
                                Ok(Reply::Hello(HelloResult {
                                    instance_id,
                                    server_version: SERVER_VERSION,
                                    build_id: dim_agent_capabilities::build::build_id()
                                        .map(str::to_owned),
                                    protocol_version: params.protocol_version,
                                    daemon_profile: self.hub.config().daemon_profile.clone(),
                                    features: (params.protocol_version >= 3).then(|| {
                                        let trusted = self.entry != Entry::Bare;
                                        let mut features =
                                            if trusted || !self.hub.config().protected_profile() {
                                                let mut methods = vec![
                                                    "session.summaries",
                                                    "session.summaries.attention",
                                                    "session.summaries.branches",
                                                    "session.attention.list",
                                                    "session.attention.watch",
                                                    "session.active",
                                                    "daemon.shutdown.completed",
                                                    "daemon.shutdown.ifIdle",
                                                ];
                                                if self.hub.config().database_path.is_some() {
                                                    methods.push("session.catalog");
                                                    methods.push("session.catalog.cancel");
                                                    methods.push("session.catalog.origins");
                                                    methods.push("session.catalog.workspaces");
                                                    methods.push("session.catalog.includeClosed");
                                                    methods.push("session.catalog.acpHistory");
                                                    methods.push("session.catalog.automation");
                                                    methods.push("session.catalog.sessionIds");
                                                    methods.push("session.workspace.summaries");
                                                }
                                                methods
                                            } else {
                                                vec![]
                                            };
                                        if self.hub.config().session_execution
                                            && (trusted || !self.hub.config().protected_profile())
                                        {
                                            features.extend([
                                                "session.history",
                                                "session.branches",
                                                "session.branch.get",
                                                "session.model.get",
                                                "session.turn.get",
                                                "session.turn.get.inputId",
                                                "session.input.pending.blockPresence",
                                                "session.submit",
                                                "session.submit.webSearch",
                                                "session.stop",
                                                "session.keys",
                                                "session.input_lookup",
                                                "session.create",
                                                "session.delete",
                                                "session.model.progress",
                                                "session.methods",
                                                "session.branch_create",
                                                BRANCH_CREATE_TITLE_FEATURE,
                                                "session.branch_end",
                                                "session.branch_set_default",
                                                "session.create.origin",
                                                "session.language",
                                                "session.tool_mode",
                                                "session.create.toolMode",
                                                "session.attach.expectedCwd",
                                                "session.attach.expectedConfig",
                                            ]);
                                            if self.hub.config().product_home.is_some() {
                                                features
                                                    .push("session.create.clearModelPreferences");
                                            }
                                            if self.hub.config().database_path.is_some()
                                                && self.hub.config().product_home.is_some()
                                            {
                                                features.extend([
                                                    "session.create.worktree",
                                                    "sessions.launch.worktree",
                                                ]);
                                            }
                                            if params.protocol_version >= 3 {
                                                features.extend([
                                                    "session.history.display",
                                                    "session.history.detail",
                                                    dim_agent_types::MCP_IDENTITY_FEATURE,
                                                    dim_agent_types::APPROVAL_TOOL_FEATURE,
                                                ]);
                                            }
                                            if trusted {
                                                features.push("session.model.preview");
                                            }
                                            if local && self.hub.config().product_home.is_some() {
                                                if params.protocol_version == 4 {
                                                    features
                                                        .push(crate::protocol::IOS_SUBMIT_METHOD);
                                                }
                                                features.push("account.plan.expiration");
                                                features.push("session.create.modelFromSession");
                                                features.push(
                                                    "session.model.update.requireExpiredRoute",
                                                );
                                            }
                                            if self.hub.config().database_path.is_some() {
                                                features.push("session.fork");
                                                features.push("session.fork.expectedConfig");
                                                features.push("session.history.latestTurn");
                                                if params.protocol_version >= 3 {
                                                    features.push("session.history.display.tail");
                                                    features
                                                        .push("session.history.display.transcript");
                                                    features
                                                        .push("session.history.display.entries");
                                                    if local && params.protocol_version == 4 {
                                                        features.push("session.history.mobile");
                                                    }
                                                }
                                            }
                                        }
                                        if trusted && self.hub.config().local_execution() {
                                            for mode in &self.hub.config().tool_modes {
                                                match mode {
                                                    dim_agent_types::ToolMode::Codemode => {
                                                        features.push("session.tool_mode.codemode")
                                                    }
                                                    dim_agent_types::ToolMode::Shell => {
                                                        features.push("session.tool_mode.shell")
                                                    }
                                                    dim_agent_types::ToolMode::Normal => {}
                                                }
                                            }
                                            features.extend(LOCAL_EXECUTION_METHODS);
                                        }
                                        if local {
                                            if params.protocol_version == PROTOCOL_VERSION
                                                && self.hub.config().session_execution
                                            {
                                                features
                                                    .push(dim_agent_types::native_files::UPLOAD);
                                            }
                                            features.extend(WEB_ENTRY_METHODS);
                                            features.extend(UI_HOST_METHODS);
                                            features.push("ui.leaf.2");
                                        }
                                        let mut features: Vec<String> =
                                            features.into_iter().map(str::to_owned).collect();
                                        features.extend(
                                            methods
                                                .into_iter()
                                                .filter(|method| {
                                                    local
                                                        || WEB_MANAGEMENT_METHODS
                                                            .contains(&method.as_str())
                                                })
                                                .filter(|_| trusted),
                                        );
                                        features
                                    }),
                                })),
                            ),
                            false,
                        );
                        self.version
                            .set(params.protocol_version)
                            .expect("first handshake");
                        self.features.set(params.features).expect("first handshake");
                        hello = true;
                    }
                    Call::Hello(_) => {
                        if let Ok(Some(ack)) = self.sender.send(
                            Outbound::result(
                                request.id,
                                Err(RpcError::app(
                                    -32000,
                                    "protocol_version",
                                    "Unsupported protocol version",
                                )),
                            ),
                            true,
                        ) {
                            let _ = tokio::time::timeout(timeout, ack).await;
                        }
                        break;
                    }
                    _ => {
                        let _ = self.sender.send(
                            Outbound::result(
                                request.id,
                                Err(RpcError::wire(-32600, "hello is required")),
                            ),
                            false,
                        );
                    }
                }
            } else if let Call::Contributed { method, params } = &request.call
                && method == dim_agent_types::native_files::UPLOAD
            {
                let result = match &mut reader {
                    #[cfg(any(unix, windows))]
                    Reader::Local(input, _)
                        if first_operation && self.version.get() == Some(&PROTOCOL_VERSION) =>
                    {
                        crate::transport::upload::receive(&self.hub, &self, params.clone(), input)
                            .await
                    }
                    _ => {
                        let _ = self.sender.send(
                            Outbound::result(request.id, Err(RpcError::unknown_method())),
                            false,
                        );
                        continue;
                    }
                };
                if let Ok(Some(written)) =
                    self.sender.send(Outbound::result(request.id, result), true)
                {
                    let _ = tokio::time::timeout(timeout, written).await;
                }
                break;
            } else if !crate::control::is_ready(&self.hub.control) {
                let _ = self.sender.send(
                    Outbound::result(
                        request.id,
                        Err(RpcError::wire(-32603, "Server is shutting down")),
                    ),
                    false,
                );
            } else {
                first_operation = false;
                let id = request.id.clone();
                if let Err(error) = self.hub.with_rpc(|rpc| rpc.request(&self, request)) {
                    let _ = self.sender.send(Outbound::result(id, Err(error)), false);
                }
            }
        }
        self.finish().await;
        let mut writer = writer_task.await.unwrap_or_default();
        if let Some(id) = self.shutdown_reply.lock().expect("shutdown reply").take() {
            let control = self.hub.control.clone();
            self.hub.replies.spawn(async move {
                let success = crate::control::settled(&control).await;
                let result = if success {
                    Ok(Reply::empty())
                } else {
                    Err(RpcError::app(
                        -32000,
                        "shutdown_failed",
                        "Daemon cleanup failed",
                    ))
                };
                if let (Some(writer), Ok(bytes)) = (
                    writer.as_mut(),
                    serde_json::to_vec(&Outbound::result(id, result)),
                ) {
                    let _ = tokio::time::timeout(timeout, writer.write(bytes)).await;
                }
            });
        }
    }
    fn is_attached(&self, id: &str) -> bool {
        self.attachments
            .lock()
            .expect("attachments")
            .contains_key(id)
    }
    async fn scoped_route_admission(
        &self,
        rpc: &RpcService,
        usage: &SessionUse,
    ) -> Result<tokio::sync::OwnedMutexGuard<()>, RpcError> {
        let admission = usage.admission().await;
        let session = &usage.session;
        let conflict = || {
            RpcError::service(
                "provider_route_conflict",
                "Temporary routing requires a Session without active work or another client",
            )
        };
        if session.is_closing() || !usage.is_exclusive(self.is_attached(session.id())) {
            return Err(conflict());
        }
        for branch in lines(session)?
            .into_iter()
            .filter(|line| !ended_head(session, &line.id).unwrap_or(None).is_some())
        {
            let line = rpc_line(rpc.index.as_ref(), session.id(), &branch.id)?;
            let dispatched = line.dispatch();
            let publication = line.publication();
            if dispatched.failure.is_some()
                || publication.has_pending()
                || dispatched.sequence < publication.sequence()
                || line.context().state()?.running
            {
                return Err(conflict());
            }
        }
        Ok(admission)
    }
    fn channel(&self) -> ClientChannel {
        self.client
            .get()
            .map_or(ClientChannel::Unknown, |identity| identity.channel)
    }
    fn label(&self) -> Option<String> {
        self.client
            .get()
            .and_then(|identity| identity.label.clone())
    }
    async fn finish(&self) {
        self.closed.cancel();
        let _ = self
            .hub
            .with_rpc(|rpc| rpc.callers.close_connection(&self.id));
        if self.entry == Entry::Local {
            self.hub.web.release(&self.id).await;
        }
        self.hub.ui.release(&self.id);
        self.hub.clear_ui_presence(&self.id);
        let _transition = self.transitions.lock().await;
        let (sessions, attachments): (Vec<String>, Vec<Attachment>) = {
            let mut attachments = self.attachments.lock().expect("attachments");
            let sessions = attachments.keys().cloned().collect();
            (
                sessions,
                attachments
                    .drain()
                    .map(|(_, attachment)| attachment)
                    .collect(),
            )
        };
        for session in sessions {
            self.hub.notify_clients(&session);
        }
        for attachment in attachments {
            attachment.retire().await;
        }
        drop(_transition);
        self.hub
            .connections
            .lock()
            .expect("connection index")
            .remove(&self.id);
    }
    async fn answer(
        self: Arc<Self>,
        id: RequestId,
        guard: Inflight,
        accepted: Accepted,
        sink: Arc<CallSink>,
    ) {
        let Accepted {
            reply,
            settled,
            registration,
        } = accepted;
        let result = reply
            .await
            .unwrap_or_else(|_| Err(RpcError::wire(-32603, "Method operation failed")))
            .map(Reply::Contributed);
        let _ = self.sender.send(Outbound::result(id, result), false);
        sink.release();
        if let Some(registration) = registration {
            registration.finish();
        }
        drop(guard);
        let _ = settled.await;
    }
    fn progress(
        self: &Arc<Self>,
        id: &RequestId,
        method: &str,
    ) -> impl Fn(Value) + Send + Sync + 'static {
        let (connection, id, method) = (self.clone(), id.clone(), method.to_owned());
        move |data| {
            connection
                .sender
                .offer(Outbound::notice(Notification::Progress(ProgressNotice {
                    id: id.clone(),
                    method: method.clone(),
                    data,
                })));
        }
    }
    async fn session_method(
        &self,
        rpc: &RpcService,
        method: String,
        params: Value,
        site: CallSite,
        progress: impl Fn(Value) + Send + Sync + 'static,
    ) -> Result<(Accepted, SessionUse), RpcError> {
        let session_id = params
            .get("sessionId")
            .and_then(Value::as_str)
            .ok_or_else(|| RpcError::invalid("sessionId is required"))?
            .to_owned();
        if !rpc.config.session_execution {
            return Err(integration_pending());
        }
        self.authorize(rpc, &session_id)?;
        let usage = rpc.index.acquire(&session_id).await?;
        if rpc.stopping.is_cancelled() {
            return Err(RpcError::reloading());
        }
        let accepted = crate::methods::session_call(
            &rpc.loader,
            &usage.session,
            method,
            params,
            Some(site),
            rpc.unloading.clone(),
            progress,
        )?;
        Ok((accepted, usage))
    }
    fn admit_entry(&self, rpc: &RpcService, call: &Call) -> Result<(), RpcError> {
        if matches!(call, Call::Contributed { method, .. } if method == "attachment.import")
            && self.entry != Entry::Local
        {
            return Err(RpcError::app(
                -32000,
                "local_transport_required",
                "File-path import requires a local connection",
            ));
        }
        match self.entry {
            Entry::Local => Ok(()),
            Entry::Web => {
                let allowed = match call {
                    Call::Shutdown(_) => false,
                    Call::Contributed { method, params } => {
                        if matches!(method.as_str(), "settings.read" | "settings.update") {
                            params
                                .get("source")
                                .and_then(Value::as_str)
                                .is_some_and(|source| WEB_SETTINGS_SOURCES.contains(&source))
                        } else {
                            !rpc.management.holds(method)
                                || WEB_MANAGEMENT_METHODS.contains(&method.as_str())
                        }
                    }
                    call => !call.is_web_entry() && !call.is_ui_host(),
                };
                if allowed {
                    Ok(())
                } else {
                    Err(RpcError::app(
                        -32601,
                        "unknown_method",
                        "Method is unavailable on the web entry",
                    ))
                }
            }
            Entry::Bare
                if rpc.config.protected_profile()
                    && !matches!(call, Call::Hello(_) | Call::Ping) =>
            {
                Err(RpcError::app(
                    -32000,
                    "local_transport_required",
                    "Execution and management require a protected local connection",
                ))
            }
            Entry::Bare => Ok(()),
        }
    }
    fn admit(self: &Arc<Self>, request: &Request) -> Result<Inflight, RpcError> {
        let mut ids = self.ids.lock().expect("request identities");
        if ids.contains_key(&request.id) {
            return Err(RpcError::invalid("Request id is already in flight"));
        }
        let control = matches!(
            request.call,
            Call::Stop(_)
                | Call::Close(_)
                | Call::Delete(_)
                | Call::AgentClose(_)
                | Call::ExecStop(_)
                | Call::Detach(_)
                | Call::ApprovalRespond(_)
                | Call::Shutdown(_)
                | Call::CatalogCancel(_)
        );
        if ids.len() >= MAX_REQUESTS + if control { CONTROL_RESERVE } else { 0 } {
            return Err(RpcError::app(
                -32000,
                "connection_busy",
                "Connection request limit reached",
            ));
        }
        let cancel = matches!(
            request.call,
            Call::Catalog(_) | Call::Summaries(_) | Call::WorkspaceSummaries(_)
        )
        .then(|| self.closed.child_token());
        ids.insert(request.id.clone(), cancel);
        Ok(Inflight {
            connection: self.clone(),
            id: request.id.clone(),
        })
    }
    fn session(&self, rpc: &RpcService, id: &str) -> Result<Session, RpcError> {
        rpc.index
            .session(id)
            .map(|(_, session)| session)
            .ok_or_else(RpcError::closed)
    }
    fn protocol_version(&self) -> u32 {
        *self.version.get().expect("handshake precedes requests")
    }
    pub(crate) fn offers(&self, feature: &str) -> bool {
        self.features
            .get()
            .is_some_and(|features| features.iter().any(|offered| offered == feature))
    }
    pub(crate) fn mcp_identity(&self) -> bool {
        self.offers(dim_agent_types::MCP_IDENTITY_FEATURE)
    }
    pub(crate) fn web_search_input(&self) -> bool {
        self.offers(dim_agent_types::WEB_SEARCH_FEATURE)
    }
    fn unnamed_branch(&self, session: &Session) -> Result<String, AgentError> {
        if self.projection_carries_the_root_alone() {
            Ok(ROOT_BRANCH_ID.to_owned())
        } else {
            default_line(session)
        }
    }
    fn projection_carries_the_root_alone(&self) -> bool {
        self.protocol_version() == 1
    }
    fn validate_call(&self, rpc: &RpcService, call: &Call) -> Result<(), RpcError> {
        if call.is_web_entry() || call.is_ui_host() {
            if self.protocol_version() < 3 {
                return Err(RpcError::app(
                    -32601,
                    "unknown_method",
                    "Method requires protocol v3",
                ));
            }
            if self.entry != Entry::Local {
                return Err(RpcError::app(
                    -32000,
                    "local_transport_required",
                    "The web entry is managed from a protected local connection",
                ));
            }
            return Ok(());
        }
        if call.is_execution_session() {
            let available = rpc.config.local_execution();
            if self.protocol_version() < 3 || !available {
                return Err(RpcError::app(
                    -32601,
                    "unknown_method",
                    "Management method is unavailable",
                ));
            }
            if self.entry == Entry::Bare {
                return Err(RpcError::app(
                    -32000,
                    "local_transport_required",
                    "Product management requires a protected local connection",
                ));
            }
        }
        if !rpc.config.session_execution
            && !matches!(
                call,
                Call::Hello(_)
                    | Call::Ping
                    | Call::Shutdown(_)
                    | Call::AttentionList(_)
                    | Call::AttentionWatch
                    | Call::ActiveSessions
                    | Call::Summaries(_)
                    | Call::Catalog(_)
                    | Call::CatalogCancel(_)
                    | Call::WorkspaceSummaries(_)
                    | Call::AgentList
            )
        {
            return Err(integration_pending());
        }
        if matches!(
            call,
            Call::HistoryDisplay(_, crate::protocol::DisplayOptions { mobile: true, .. })
                | Call::Attach(Attach { mobile: true, .. })
        ) && (self.protocol_version() != 4 || self.entry != Entry::Local)
        {
            return Err(RpcError::invalid(
                "Mobile projection requires a local v4 connection",
            ));
        }
        if self.protocol_version() < 3
            && matches!(
                call,
                Call::InputLookup(_)
                    | Call::History(_)
                    | Call::HistoryDisplay(..)
                    | Call::HistoryDetail(_)
                    | Call::Branches(_)
                    | Call::BranchGet(_)
                    | Call::ModelGet(_)
                    | Call::Keys(_)
                    | Call::AttentionList(_)
                    | Call::AttentionWatch
                    | Call::ActiveSessions
                    | Call::Summaries(_)
                    | Call::Catalog(_)
                    | Call::CatalogCancel(_)
                    | Call::WorkspaceSummaries(_)
                    | Call::SessionMethods(_)
                    | Call::ModelPreview(_)
                    | Call::AccountExpiration(_)
                    | Call::Delete(_)
                    | Call::Fork(_)
                    | Call::BranchEnd(_)
                    | Call::BranchSetDefault(_)
            )
        {
            return Err(RpcError::app(
                -32601,
                "unknown_method",
                "Method requires protocol v3",
            ));
        }
        if matches!(
            call,
            Call::SessionMcp(_) | Call::McpRefresh(_) | Call::McpAppWidget(_) | Call::McpAppCall(_)
        ) && rpc.mcp.is_none()
        {
            return Err(RpcError::app(
                -32601,
                "unknown_method",
                "MCP integration is unavailable",
            ));
        }
        let (session_id, branch) = match call {
            Call::Submit(p, policy) => {
                if policy.is_some()
                    && (self.entry != Entry::Local
                        || self.protocol_version() != 4
                        || rpc.config.product_home.is_none())
                {
                    return Err(RpcError::app(
                        -32601,
                        "unknown_method",
                        "Restricted submission requires a local v4 product connection",
                    ));
                }
                if p.submission_id.is_some() && self.protocol_version() < 3 {
                    return Err(RpcError::invalid("submissionId requires protocol v3"));
                }
                if self.protocol_version() == 1 && (p.text.is_none() || p.user.is_some()) {
                    return Err(RpcError::invalid(
                        "protocol v1 submit requires text and does not accept user",
                    ));
                }
                (Some(&p.session_id), Some(&p.branch_id))
            }
            Call::InputLookup(p) => (Some(&p.session_id), Some(&p.branch_id)),
            Call::History(p) | Call::HistoryDisplay(p, ..) => {
                (Some(&p.session_id), Some(&p.branch_id))
            }
            Call::HistoryDetail(p) => (Some(&p.session_id), Some(&p.branch_id)),
            Call::Keys(p) => (Some(&p.session_id), Some(&p.branch_id)),
            Call::Stop(p) => (Some(&p.session_id), Some(&p.branch_id)),
            Call::Idle(p) => (Some(&p.session_id), Some(&p.branch_id)),
            Call::ApprovalRespond(p) => (Some(&p.session_id), Some(&p.branch_id)),
            Call::PermissionGet(p) | Call::SessionSkills(p) => (Some(&p.session_id), None),
            Call::PromptRefresh(p) => (Some(&p.session_id), None),
            Call::PermissionUpdate(p) => (Some(&p.session_id), None),
            Call::ExecStop(p) => (Some(&p.session_id), None),
            Call::ModelUpdate(p) => (Some(&p.session_id), None),
            Call::Attach(p) => (Some(&p.session_id), None),
            Call::Detach(p)
            | Call::Close(p)
            | Call::SessionMcp(p)
            | Call::McpRefresh(p)
            | Call::SessionMethods(p) => (Some(&p.session_id), None),
            Call::McpAppWidget(p) => (Some(&p.session_id), None),
            Call::McpAppCall(p) => (Some(&p.session_id), None),
            Call::Create(p) => {
                if p.agent_id.is_some() && self.protocol_version() < 3 {
                    return Err(RpcError::invalid("agentId requires protocol v3"));
                }
                (None, None)
            }
            Call::ModelPreview(p) => {
                if self.entry == Entry::Bare {
                    return Err(RpcError::app(
                        -32000,
                        "local_transport_required",
                        "Model preview requires a protected local connection",
                    ));
                }
                if p.startup.is_some() && self.entry != Entry::Local {
                    return Err(RpcError::app(
                        -32000,
                        "local_transport_required",
                        "Model startup preview requires a protected local connection",
                    ));
                }
                (None, None)
            }
            Call::AccountExpiration(_) if self.entry != Entry::Local => {
                return Err(RpcError::app(
                    -32000,
                    "local_transport_required",
                    "Account expiration requires a protected local connection",
                ));
            }
            Call::BranchEnd(p) => {
                if p.branch_id.is_empty() {
                    return Err(RpcError::invalid("branchId must not be empty"));
                }
                (Some(&p.session_id), None)
            }
            Call::BranchSetDefault(p) => {
                if p.branch_id.is_empty() {
                    return Err(RpcError::invalid("branchId must not be empty"));
                }
                (Some(&p.session_id), None)
            }
            Call::Branches(p) => (Some(&p.session_id), None),
            Call::BranchGet(p) => {
                if p.branch_id.is_empty() {
                    return Err(RpcError::invalid("branchId must not be empty"));
                }
                (Some(&p.session_id), None)
            }
            Call::ModelGet(p) => {
                if p.branch_id.is_empty() {
                    return Err(RpcError::invalid("branchId must not be empty"));
                }
                (Some(&p.session_id), None)
            }
            Call::BranchCreate(p) => {
                if self.protocol_version() < 2 {
                    return Err(RpcError::app(
                        -32601,
                        "unknown_method",
                        "Method requires protocol v2",
                    ));
                }
                (Some(&p.session_id), None)
            }
            Call::Delete(p) => {
                if p.session_id.is_empty() {
                    return Err(RpcError::invalid("sessionId must not be empty"));
                }
                (None, None)
            }
            Call::Fork(p) => {
                if rpc.config.database_path.is_none() {
                    return Err(RpcError::app(
                        -32601,
                        "unknown_method",
                        "Method requires native storage",
                    ));
                }
                (Some(&p.session_id), None)
            }
            Call::AgentCreate(_) | Call::AgentList | Call::AgentClose(_) => {
                if self.protocol_version() < 3 {
                    return Err(RpcError::app(
                        -32601,
                        "unknown_method",
                        "Method requires protocol v3",
                    ));
                }
                (None, None)
            }
            _ => (None, None),
        };
        if let Some(branch) = branch {
            match (self.protocol_version(), branch) {
                (1, None) => {}
                (2..=4, Some(id)) if !id.is_empty() => {}
                (3..=4, None) if call.defaults_to_the_default_branch() => {}
                _ => {
                    return Err(RpcError::invalid(match self.protocol_version() {
                        1 => "branchId must be absent in v1",
                        _ => "branchId is required for this method",
                    }));
                }
            }
        }
        let product_branch = match call {
            Call::PermissionGet(p) | Call::SessionSkills(p) => Some(p.branch_id.as_str()),
            Call::PromptRefresh(p) => p.branch_id.as_deref(),
            Call::PermissionUpdate(p) => {
                if p.policy
                    .allowed_tools
                    .iter()
                    .chain(&p.policy.disallowed_tools)
                    .any(|name| name.trim().is_empty())
                {
                    return Err(RpcError::invalid("Tool names must not be empty"));
                }
                Some(p.branch_id.as_str())
            }
            Call::ExecStop(p) => Some(p.branch_id.as_str()),
            Call::ModelUpdate(p) => p.branch_id.as_deref(),
            _ => None,
        };
        if product_branch.is_some_and(str::is_empty) {
            return Err(RpcError::invalid("branchId must not be empty"));
        }
        if let Some(id) = session_id {
            self.authorize(rpc, id)?;
        }
        Ok(())
    }
    pub(crate) fn authorize(&self, rpc: &RpcService, id: &str) -> Result<(), RpcError> {
        self.authorize_version(rpc, id)?;
        if let Some(reason) = rpc.index.unavailable_session(id) {
            return Err(RpcError::from(AgentError::Storage(reason)));
        }
        Ok(())
    }
    fn authorize_version(&self, rpc: &RpcService, id: &str) -> Result<(), RpcError> {
        if id.is_empty() {
            return Err(RpcError::invalid("sessionId must not be empty"));
        }
        let message = match rpc.index.version_of(id) {
            Some(recorded) if recorded > self.protocol_version() => format!(
                "Session was created by protocol version {recorded}; this connection speaks {}",
                self.protocol_version()
            ),
            None if rpc.index.session(id).is_some() => {
                "Session belongs to another protocol version".to_owned()
            }
            _ => return Ok(()),
        };
        Err(RpcError::app(-32000, "session_protocol_version", message))
    }
    async fn barrier(
        &self,
        sequence: u64,
        delivery: Option<Arc<subscription::Delivery>>,
        unloading: &CancellationToken,
    ) -> Result<Reply, RpcError> {
        if self.protocol_version() >= 2 {
            if let Some(delivery) = delivery {
                tokio::select! {
                    biased;
                    _ = unloading.cancelled() => return Err(RpcError::reloading()),
                    result = delivery.wait() => result?,
                }
            }
            Ok(Reply::Barrier(crate::tree_protocol::BarrierResult {
                sequence,
            }))
        } else {
            Ok(Reply::empty())
        }
    }
    async fn active_sessions(&self, rpc: &RpcService) -> Result<Reply, RpcError> {
        let mut active = Vec::new();
        for host in rpc.index.hosts() {
            if rpc.index.owner(&host.agent_id).flatten().is_some() {
                continue;
            }
            for session in host.agent.sessions() {
                if session.is_closing()
                    || rpc.index.closed(session.id())
                    || rpc
                        .index
                        .version_of(session.id())
                        .is_some_and(|v| v > self.protocol_version())
                {
                    continue;
                }
                let running = lines(&session).unwrap_or_default().iter().any(|branch| {
                    AgentIndex::host_line(&host, session.id(), &branch.id)
                        .and_then(|line| line.context().state())
                        .is_ok_and(|state| state.running)
                });
                if !running && self.hub.attached_clients(session.id()) == 0 {
                    continue;
                }
                let record = match rpc
                    .index
                    .session_record(&host, &session, self.protocol_version())
                    .await
                {
                    Ok(value) => value.info,
                    Err(AgentError::Closed(_)) => continue,
                    Err(error) => return Err(error.into()),
                };
                if matches!(
                    record.origin,
                    Some(SessionOrigin::Internal | SessionOrigin::Automation | SessionOrigin::Acp)
                ) {
                    continue;
                }
                let updated_at = match rpc.index.catalog_updated_at(session.id()).await {
                    Ok(value) => value,
                    Err(error) => {
                        tracing::warn!(
                            session_id = session.id(),
                            %error,
                            "Session activity was not read for the active list"
                        );
                        None
                    }
                };
                active.push(ActiveSession {
                    session_id: record.session_id,
                    cwd: record.cwd,
                    title: record.title.and_then(|row| row.title),
                    running,
                    updated_at,
                });
            }
        }
        active.sort_by(|a, b| a.cwd.cmp(&b.cwd).then(a.session_id.cmp(&b.session_id)));
        Ok(Reply::ActiveSessions(active))
    }

    async fn execution_session(
        &self,
        rpc: &RpcService,
        usage: &SessionUse,
        call: Call,
    ) -> Result<Reply, RpcError> {
        let session = &usage.session;
        Ok(match call {
            Call::SessionMcp(_) => Reply::McpState(mcp::session_state(session)?),
            Call::McpRefresh(_) => {
                session
                    .session_service::<crate::mcp::McpSession>()?
                    .refresh()
                    .map_err(mcp::error)?;
                Reply::empty()
            }
            Call::McpAppWidget(p) => {
                if p.tool.is_empty() {
                    return Err(RpcError::invalid("tool must not be empty"));
                }
                let widget = session
                    .session_service::<crate::mcp::McpSession>()?
                    .widget(p.tool)
                    .await
                    .map_err(mcp::app_error)?;
                Reply::McpWidget(widget)
            }
            Call::McpAppCall(p) => {
                if p.server.is_empty() {
                    return Err(RpcError::invalid("server must not be empty"));
                }
                if p.tool.is_empty() {
                    return Err(RpcError::invalid("tool must not be empty"));
                }
                let started = std::time::Instant::now();
                let outcome = session
                    .session_service::<crate::mcp::McpSession>()?
                    .call(p.server.clone(), p.tool.clone(), p.arguments)
                    .await;
                tracing::info!(
                    target: "mcp.app",
                    session = %session.id(),
                    server = %p.server,
                    tool = %p.tool,
                    operation = "call",
                    outcome = %match &outcome {
                        Ok(_) => "ok".to_owned(),
                        Err(error) => error.to_string(),
                    },
                    duration_ms = started.elapsed().as_millis() as u64,
                );
                Reply::McpAppCall(outcome.map_err(mcp::app_error)?)
            }
            Call::PermissionGet(p) => {
                let state = session
                    .line(&p.branch_id)
                    .map(|owner| owner.get::<PermissionState>())?
                    .ok_or_else(RpcError::reloading)?;
                Reply::Permission(PermissionResult {
                    version: state.version,
                    policy: state.policy,
                })
            }
            Call::PermissionUpdate(p) => {
                let version = session
                    .line(&p.branch_id)
                    .and_then(|owner| owner.service::<Permission>())?
                    .update(p.expected_version, p.policy.clone())
                    .await
                    .map_err(|error| match error {
                        PermissionUpdateError::Conflict { .. } => {
                            RpcError::app(-32000, "permission_conflict", error.to_string())
                        }
                        PermissionUpdateError::Closed => RpcError::reloading(),
                        PermissionUpdateError::Failed(_) => {
                            RpcError::app(-32000, "permission_failed", error.to_string())
                        }
                    })?;
                Reply::Permission(PermissionResult {
                    version,
                    policy: p.policy,
                })
            }
            Call::ExecStop(p) => {
                if p.task_id.is_empty() {
                    return Err(RpcError::invalid("taskId must not be empty"));
                }
                let exec = session
                    .line(&p.branch_id)
                    .and_then(|owner| owner.service::<BackgroundExec>())?;
                let result = exec
                    .stop(p.task_id)
                    .await
                    .map_err(|error| match error {
                        TaskError::Unknown => RpcError::app(
                            -32000,
                            "exec_task_unknown",
                            "Command is not a task of this branch",
                        ),
                        TaskError::Closed => RpcError::reloading(),
                        TaskError::Read(_) => {
                            RpcError::app(-32603, "exec_task_read", "Task facts could not be read")
                        }
                        TaskError::Running => RpcError::app(
                            -32000,
                            "exec_task_running",
                            "The stop was requested; the command is still running and its release is not confirmed",
                        ),
                    })?;
                Reply::ExecEnded(result)
            }
            Call::SessionSkills(p) => {
                let skills = session
                    .line(&p.branch_id)
                    .and_then(|owner| owner.service::<SkillsBranch>())?
                    .list()
                    .map_err(skills_face_error)?;
                Reply::SessionSkills(SessionSkillsResult { skills })
            }
            Call::ModelUpdate(p) => {
                let branch = match p.branch_id {
                    Some(branch) => branch,
                    None => self.unnamed_branch(session).map_err(RpcError::from)?,
                };
                let route_owner = rpc.ctx.get::<crate::provider::ProviderService>();
                let current = session
                    .line(&branch)
                    .map(|owner| {
                        owner.get::<dim_agent_capabilities::prompt_state::PromptSnapshot>()
                    })?
                    .and_then(|state| state.configuration);
                let scoped_target = p.startup.is_none() && p.provider_id.is_some();
                if p.require_expired_route
                    && (self.entry != Entry::Local || !scoped_target || p.model_id.is_none())
                {
                    return Err(RpcError::invalid(
                        "Expired route recovery requires a protected-local catalog model selection",
                    ));
                }
                let recover_shared = if let Some(provider) = &route_owner {
                    let metadata = match &current {
                        Some(current) => current.metadata.as_ref(),
                        None => session.config().model.metadata.as_ref(),
                    };
                    provider.scoped_connection_owner(
                        &self.id,
                        metadata,
                        scoped_target && p.model_id.is_some(),
                    )?
                } else {
                    false
                };
                if p.require_expired_route && !recover_shared {
                    return Err(RpcError::service(
                        "provider_route_not_expired",
                        "Session does not have an expired temporary model route",
                    ));
                }
                let mut scoped_admission = if recover_shared {
                    Some(self.scoped_route_admission(rpc, usage).await?)
                } else {
                    None
                };
                let previous_model = current.as_ref().map_or_else(
                    || session.config().model.clone(),
                    |model| dim_agent_types::ModelSelection {
                        provider_id: model.provider_id.clone(),
                        model_id: model.model_id.clone(),
                        capability_snapshot: model.capability_snapshot.clone(),
                        config: model.config.clone(),
                        metadata: model.metadata.clone(),
                    },
                );
                if let Some(startup) = p.startup {
                    if self.entry != Entry::Local || rpc.config.product_home.is_none() {
                        return Err(RpcError::invalid(
                            "Model startup requires the protected-local product entry",
                        ));
                    }
                    if p.model_preferences.clears_reasoning()
                        || p.model_preferences.clears_service_tier()
                    {
                        return Err(RpcError::invalid(
                            "Startup preferences accept set values only",
                        ));
                    }
                    let state = session
                        .line(&branch)
                        .map(|line| {
                            line.get::<dim_agent_capabilities::prompt_state::PromptSnapshot>()
                        })?
                        .ok_or_else(RpcError::reloading)?;
                    let adopted_current = state
                        .configuration
                        .ok_or_else(|| RpcError::invalid("No model configuration is adopted"))?;
                    let provider = rpc
                        .ctx
                        .get::<ProviderFace>()
                        .ok_or_else(RpcError::reloading)?;
                    let request = AdoptStartupRequest {
                        target: StartupTarget {
                            provider: p.provider_id,
                            model_id: p.model_id,
                        },
                        cwd: session.config().cwd.clone(),
                        preferences: p.model_preferences.values(),
                        input: startup,
                        current: Some(adopted_current),
                        selection_scope: Some(self.id.clone()),
                    };
                    let rollback_slot = Arc::new(Mutex::new(None::<ModelRollback>));
                    let outcome_slot =
                        Arc::new(Mutex::new(None::<(dim_agent_types::ModelId, &'static str)>));
                    let adopt_error_slot = Arc::new(Mutex::new(None::<RpcError>));
                    let adopt_index = rpc.index.clone();
                    let adopt_session = session.clone();
                    let adopt_branch = branch.clone();
                    let adopt_previous = previous_model;
                    let adopt_rollback = rollback_slot.clone();
                    let adopt_outcome = outcome_slot.clone();
                    let adopt_error = adopt_error_slot.clone();
                    let adopt = move |mut model: dim_agent_types::ModelSelection| -> BoxFuture<
                        'static,
                        Result<AdoptStartupAdopted, ModelPortError>,
                    > {
                        let index = adopt_index.clone();
                        let session = adopt_session.clone();
                        let branch = adopt_branch.clone();
                        let previous = adopt_previous.clone();
                        let rollback_slot = adopt_rollback.clone();
                        let outcome_slot = adopt_outcome.clone();
                        let adopt_error = adopt_error.clone();
                        Box::pin(async move {
                            let agent_id = match session.line(&branch).map(|owner| {
                                owner.get::<dim_agent_capabilities::prompt_state::PromptSnapshot>()
                            }) {
                                Ok(state) => state
                                    .and_then(|state| state.configuration)
                                    .and_then(|configuration| configuration.metadata)
                                    .and_then(|metadata| metadata.agent_id),
                                Err(error) => {
                                    let rpc_error = RpcError::from(error);
                                    let message = rpc_error.message.clone();
                                    *adopt_error.lock().unwrap() = Some(rpc_error);
                                    return Err(ModelPortError::Failed { message });
                                }
                            };
                            if let Some(agent_id) = agent_id {
                                let mut metadata = model.metadata.take().unwrap_or_default();
                                metadata.agent_id = Some(agent_id);
                                model.metadata = Some(metadata);
                            }
                            let id = dim_agent_types::ModelId {
                                provider_id: model.provider_id.clone(),
                                model_id: model.model_id.clone(),
                            };
                            let outcome = match crate::agents::configure_prompt(
                                index.as_ref(),
                                session.id(),
                                &branch,
                                dim_agent_capabilities::prompt::PromptConfigure {
                                    model: Some(model),
                                    ..Default::default()
                                },
                            )
                            .await
                            .map_err(RpcError::from)
                            .and_then(configuration_outcome)
                            {
                                Ok(outcome) => outcome,
                                Err(rpc_error) => {
                                    let message = rpc_error.message.clone();
                                    *adopt_error.lock().unwrap() = Some(rpc_error);
                                    return Err(ModelPortError::Failed { message });
                                }
                            };
                            *rollback_slot.lock().unwrap() = Some(ModelRollback::armed(
                                index.clone(),
                                session.id().to_owned(),
                                branch,
                                previous,
                            ));
                            *outcome_slot.lock().unwrap() = Some((id, outcome));
                            Ok(AdoptStartupAdopted {
                                session_id: session.id().to_owned(),
                                generation: session.instance().ok().map(|id| id.to_string()),
                            })
                        })
                    };
                    let reply = match provider.adopt_startup(request, adopt).await {
                        Ok(reply) => {
                            let rollback = rollback_slot.lock().unwrap().take();
                            if let Some(mut rollback) = rollback {
                                rollback.disarm();
                            }
                            reply
                        }
                        Err(error) => {
                            let rollback = rollback_slot.lock().unwrap().take();
                            if let Some(rollback) = rollback {
                                rollback.rollback().await?;
                            }
                            drop(scoped_admission);
                            let rpc_error = adopt_error_slot.lock().unwrap().take();
                            if let Some(rpc_error) = rpc_error {
                                return Err(rpc_error);
                            }
                            return Err(port_error(error));
                        }
                    };
                    drop(scoped_admission);
                    let (id, outcome) = outcome_slot
                        .lock()
                        .unwrap()
                        .take()
                        .expect("adopt configured the branch");
                    return Ok(Reply::ModelUpdate(ModelUpdateResult {
                        model: id,
                        outcome,
                        auto_compact_window_elevation: reply.auto_compact_window_elevation,
                    }));
                }
                let mut startup_admission = None;
                let mut model = match (p.provider_id, p.model_id) {
                    (Some(provider_id), Some(model_id)) => {
                        if provider_id.trim().is_empty() || model_id.trim().is_empty() {
                            return Err(RpcError::invalid("Model target must not be empty"));
                        }
                        rpc.model_selection(
                            Some(dim_agent_types::ModelId {
                                provider_id,
                                model_id,
                            }),
                            Some(PathBuf::from(&session.config().cwd)),
                            p.model_preferences.values().into(),
                            Some(&self.id),
                        )
                        .await?
                    }
                    (None, None) => {
                        if p.model_preferences.is_empty() {
                            return Err(RpcError::invalid("Supply at least one model preference"));
                        }
                        if rpc.config.product_home.is_none() {
                            return Err(provider_error(
                                dim_agent_capabilities::host::HostError::failed(
                                    "Model preferences require a catalog with capability declarations; configure the API-key model's generation settings in --model-config",
                                ),
                            ));
                        }
                        use dim_agent_capabilities::prompt_state::PromptSnapshot;
                        let state = session
                            .line(&branch)?
                            .get::<PromptSnapshot>()
                            .ok_or_else(RpcError::reloading)?;
                        let current = state.configuration.ok_or_else(|| {
                            RpcError::invalid(
                                "No model configuration is adopted; supply providerId and modelId",
                            )
                        })?;
                        let provider = rpc
                            .ctx
                            .get::<ProviderFace>()
                            .ok_or_else(RpcError::reloading)?;
                        provider
                            .preferences(PreferencesRequest {
                                current,
                                update: p.model_preferences,
                            })
                            .await
                            .map_err(port_error)?
                    }
                    _ => {
                        return Err(RpcError::invalid(
                            "providerId and modelId must appear together",
                        ));
                    }
                };
                if scoped_target
                    && !recover_shared
                    && let Some(provider) = route_owner
                    && let Some(admission) = provider.scoped_model(&self.id, &model)?
                {
                    scoped_admission = Some(self.scoped_route_admission(rpc, usage).await?);
                    model = admission.model.clone();
                    startup_admission = Some(admission);
                }
                if let Some(startup) = current
                    .as_ref()
                    .and_then(|model| model.metadata.as_ref())
                    .and_then(|metadata| metadata.startup.as_ref())
                    && (startup.auto_compact_window.is_some()
                        || startup.auto_compact_window_explicit)
                {
                    let metadata = model.metadata.get_or_insert_default();
                    let inherited = metadata.startup.get_or_insert_default();
                    inherited.auto_compact_window = startup.auto_compact_window;
                    inherited.auto_compact_window_explicit = startup.auto_compact_window_explicit;
                }
                if let Some(agent_id) = session
                    .line(&branch)
                    .map(|owner| {
                        owner.get::<dim_agent_capabilities::prompt_state::PromptSnapshot>()
                    })?
                    .and_then(|state| state.configuration)
                    .and_then(|configuration| configuration.metadata)
                    .and_then(|metadata| metadata.agent_id)
                {
                    let mut metadata = model.metadata.take().unwrap_or_default();
                    metadata.agent_id = Some(agent_id);
                    model.metadata = Some(metadata);
                }
                let id = dim_agent_types::ModelId {
                    provider_id: model.provider_id.clone(),
                    model_id: model.model_id.clone(),
                };
                let outcome = crate::agents::configure_prompt(
                    rpc.index.as_ref(),
                    session.id(),
                    &branch,
                    dim_agent_capabilities::prompt::PromptConfigure {
                        model: Some(model.clone()),
                        ..Default::default()
                    },
                )
                .await?;
                let outcome = configuration_outcome(outcome)?;
                if startup_admission.is_some() {
                    let mut rollback = ModelRollback::armed(
                        rpc.index.clone(),
                        session.id().to_owned(),
                        branch.clone(),
                        previous_model,
                    );
                    let retained = if scoped_admission.is_some() && self.closed.is_cancelled() {
                        Err(RpcError::closed())
                    } else {
                        match rpc.ctx.get::<ProviderFace>() {
                            Some(provider) => provider
                                .retain_startup(RetainStartupRequest {
                                    session_id: session.id().to_owned(),
                                    generation: session.instance().ok().map(|id| id.to_string()),
                                    model,
                                })
                                .await
                                .map_err(port_error),
                            None => Err(RpcError::reloading()),
                        }
                    };
                    if let Err(error) = retained {
                        rollback.rollback().await?;
                        return Err(error);
                    }
                    rollback.disarm();
                }
                drop(scoped_admission);
                Reply::ModelUpdate(ModelUpdateResult {
                    model: id,
                    outcome,
                    auto_compact_window_elevation: None,
                })
            }
            Call::PromptRefresh(p) => {
                let branch = match p.branch_id {
                    Some(branch) => branch,
                    None => self.unnamed_branch(session).map_err(RpcError::from)?,
                };
                let outcome = crate::agents::configure_prompt(
                    rpc.index.as_ref(),
                    session.id(),
                    &branch,
                    dim_agent_capabilities::prompt_sources::refresh(),
                )
                .await
                .map_err(|error| match error {
                    dim_agent_runtime::RouteError::Owner {
                        code: Some(code),
                        message,
                        ..
                    } if code == "source_failed" => {
                        RpcError::app(-32000, "session_invalid_input", message)
                    }
                    other => other.into(),
                })?;
                Reply::Configuration(ConfigurationResult {
                    outcome: configuration_outcome(outcome)?,
                })
            }
            _ => unreachable!("only execution Session operations reach this boundary"),
        })
    }
    async fn create(&self, rpc: &RpcService, params: Create) -> Result<Reply, RpcError> {
        if (params.startup.is_some() || params.model_from_session.is_some())
            && (self.entry != Entry::Local || rpc.config.product_home.is_none())
        {
            return Err(RpcError::invalid(
                "Model startup requires the protected-local product entry",
            ));
        }
        if params.model_from_session.is_some()
            && (params.model.is_some()
                || params.startup.is_some()
                || params.model_preferences.is_some())
        {
            return Err(RpcError::invalid(
                "modelFromSession cannot be combined with model, startup or modelPreferences",
            ));
        }
        let source = if let Some(id) = &params.model_from_session {
            self.authorize(rpc, id)?;
            Some(rpc.index.acquire(id).await?)
        } else {
            None
        };
        let cwd = session_cwd(&params.cwd).await?;
        if params
            .tools
            .as_ref()
            .is_some_and(|tools| tools.iter().any(|name| name.trim().is_empty()))
            || params.permission_policy.as_ref().is_some_and(|policy| {
                policy
                    .allowed_tools
                    .iter()
                    .chain(&policy.disallowed_tools)
                    .any(|name| name.trim().is_empty())
            })
        {
            return Err(RpcError::invalid("Tool names must not be empty"));
        }
        let host = rpc.index.host(params.agent_id.as_deref()).ok_or_else(|| {
            let agent_id = params
                .agent_id
                .as_deref()
                .unwrap_or(rpc.index.default_agent_id());
            match rpc.index.unavailable_agent(agent_id) {
                Some(reason) => RpcError::from(AgentError::Storage(reason)),
                None => agent_unknown(),
            }
        })?;
        let mut config = crate::agents::session_config(&host.profile, &rpc.config.session_defaults);
        config.cwd = cwd.clone();
        if let Some(prompt) = params.system_prompt {
            config.system_prompt = prompt;
        }
        if let Some(prompt) = params.append_system_prompt {
            if !config.system_prompt.is_empty() {
                config.system_prompt.push_str("\n\n");
            }
            config.system_prompt.push_str(&prompt);
        }
        if let Some(tools) = params.tools {
            config.tools = Some(tools);
        }
        if self.protocol_version() < 4
            && !config.excluded_tools.iter().any(|name| name == "codemode")
        {
            config.excluded_tools.push("codemode".into());
        }
        if let Some(policy) = params.permission_policy {
            config.permission_policy = policy;
        }
        if let Some(interactive) = params.interactive {
            config.interactive = interactive;
        }
        if let Some(language) = params.language {
            config.language = Some(language);
        }
        if let Some(mode) = params.tool_mode {
            config.tool_mode = mode;
        }
        let origin = match params.origin {
            None | Some(SessionOrigin::Client) => SessionOrigin::Client,
            Some(SessionOrigin::Acp) => SessionOrigin::Acp,
            Some(_) => {
                return Err(RpcError::invalid(
                    "a client may declare client or acp as a Session origin",
                ));
            }
        };
        let (session, worktree, auto_compact_window_elevation) =
            if let Some(startup) = params.startup {
                let preferences = params.model_preferences.unwrap_or_default();
                if !rpc.index.selects_models() && !preferences.is_empty() {
                    return Err(RpcError::invalid(
                        "Model preferences require the product provider",
                    ));
                }
                if preferences.clears_reasoning() || preferences.clears_service_tier() {
                    return Err(RpcError::invalid(
                        "Startup preferences accept set values only",
                    ));
                }
                let provider = rpc
                    .ctx
                    .get::<ProviderFace>()
                    .ok_or_else(RpcError::reloading)?;
                let target = params.model.unwrap_or_else(|| {
                    host.profile
                        .model
                        .clone()
                        .map(|model| ModelSelection {
                            provider: Some(model.provider_id),
                            model_id: Some(model.model_id),
                        })
                        .unwrap_or_default()
                });
                let request = AdoptStartupRequest {
                    target: StartupTarget {
                        provider: target.provider,
                        model_id: target.model_id,
                    },
                    cwd: config.cwd.clone(),
                    preferences: preferences.values(),
                    input: startup,
                    current: None,
                    selection_scope: Some(self.id.clone()),
                };
                let pending_slot = Arc::new(Mutex::new(None::<crate::agents::PendingSession>));
                let adopt_error_slot = Arc::new(Mutex::new(None::<RpcError>));
                let adopt_state = Arc::new(Mutex::new(Some((config, params.worktree))));
                let adopt_index = rpc.index.clone();
                let adopt_host = host.clone();
                let adopt_version = self.protocol_version();
                let adopt_pending = pending_slot.clone();
                let adopt_error = adopt_error_slot.clone();
                let adopt = move |model: dim_agent_types::ModelSelection| -> BoxFuture<
                    'static,
                    Result<AdoptStartupAdopted, ModelPortError>,
                > {
                    let state = adopt_state.clone();
                    let index = adopt_index.clone();
                    let host = adopt_host.clone();
                    let pending_slot = adopt_pending.clone();
                    let adopt_error = adopt_error.clone();
                    Box::pin(async move {
                        let (mut config, worktree) = state
                            .lock()
                            .unwrap()
                            .take()
                            .expect("adoptStartup calls adopt once");
                        config.model = model;
                        let pending = match index
                            .start_with_worktree(
                                &host,
                                config,
                                adopt_version,
                                origin,
                                worktree,
                                None,
                                |_| Box::pin(async { Ok(()) }),
                            )
                            .await
                        {
                            Ok(pending) => pending,
                            Err(error) => {
                                let rpc_error = RpcError::from(error);
                                let message = rpc_error.message.clone();
                                *adopt_error.lock().unwrap() = Some(rpc_error);
                                return Err(ModelPortError::Failed { message });
                            }
                        };
                        let session_id = pending.session().id().to_owned();
                        let generation = pending.session().instance().ok().map(|id| id.to_string());
                        *pending_slot.lock().unwrap() = Some(pending);
                        Ok(AdoptStartupAdopted {
                            session_id,
                            generation,
                        })
                    })
                };
                let adopted = tokio::select! {
                    biased;
                    result = provider.adopt_startup(request, adopt) => result,
                    _ = rpc.unloading.cancelled() => Err(ModelPortError::Cancelled {
                        message: "Provider operation cancelled".into(),
                    }),
                };
                match adopted {
                    Ok(reply) => {
                        let (session, worktree) = pending_slot
                            .lock()
                            .unwrap()
                            .take()
                            .expect("adopt created a Session")
                            .adopt();
                        (session, worktree, reply.auto_compact_window_elevation)
                    }
                    Err(error) => {
                        let pending = pending_slot.lock().unwrap().take();
                        if let Some(pending) = pending {
                            pending.discard().await;
                        }
                        let rpc_error = adopt_error_slot.lock().unwrap().take();
                        if let Some(rpc_error) = rpc_error {
                            return Err(rpc_error);
                        }
                        return Err(port_error(error));
                    }
                }
            } else {
                let mut startup_admission = None;
                if let Some(source) = &source {
                    let adopted = source
                        .session
                        .line(ROOT_BRANCH_ID)
                        .map(|owner| {
                            owner.get::<dim_agent_capabilities::prompt_state::PromptSnapshot>()
                        })?
                        .and_then(|state| state.configuration.clone())
                        .ok_or_else(|| RpcError::invalid("Source Session has no adopted model"))?;
                    config.model = dim_agent_types::ModelSelection {
                        provider_id: adopted.provider_id,
                        model_id: adopted.model_id,
                        capability_snapshot: adopted.capability_snapshot,
                        config: adopted.config,
                        metadata: adopted.metadata.map(|metadata| {
                            dim_agent_types::RequestMetadata {
                                startup: metadata.startup,
                                extensions: {
                                    let mut extensions = metadata.extensions;
                                    extensions.remove("requestId");
                                    extensions
                                },
                                ..Default::default()
                            }
                        }),
                    };
                    if let Some(connection) = config
                        .model
                        .metadata
                        .as_ref()
                        .and_then(|metadata| metadata.startup.as_ref())
                        .and_then(|startup| startup.connection.as_ref())
                    {
                        let provider = rpc
                            .ctx
                            .get::<crate::provider::ProviderService>()
                            .ok_or_else(RpcError::reloading)?;
                        provider.scoped_connection_owner(
                            &self.id,
                            config.model.metadata.as_ref(),
                            false,
                        )?;
                        provider
                            .startup_connection(connection)
                            .map_err(provider_error)?;
                    }
                } else {
                    rpc.session_model(
                        &mut config,
                        &host.profile,
                        params.model,
                        params.model_preferences.unwrap_or_default(),
                        None,
                        Some(&self.id),
                    )
                    .await?;
                }
                if let Some(provider) = rpc.ctx.get::<crate::provider::ProviderService>()
                    && let Some(admission) = provider.scoped_model(&self.id, &config.model)?
                {
                    config.model = admission.model.clone();
                    startup_admission = Some(admission);
                }
                let retain = (startup_admission.is_some() || source.is_some())
                    && config
                        .model
                        .metadata
                        .as_ref()
                        .and_then(|metadata| metadata.startup.as_ref())
                        .is_some_and(|startup| startup.connection.is_some());
                let provider = rpc.ctx.get::<ProviderFace>();
                let finish = move |session: Session| -> BoxFuture<
                    'static,
                    Result<(), crate::agents::CreateSessionError>,
                > {
                    Box::pin(async move {
                        let _source = source;
                        let _admission = startup_admission;
                        if !retain {
                            return Ok(());
                        }
                        let provider = provider.ok_or_else(|| {
                            crate::agents::CreateSessionError::Rpc(RpcError::reloading())
                        })?;
                        provider
                            .retain_startup(RetainStartupRequest {
                                session_id: session.id().to_owned(),
                                generation: session.instance().ok().map(|id| id.to_string()),
                                model: session.config().model.clone(),
                            })
                            .await
                            .map_err(|error| {
                                crate::agents::CreateSessionError::Rpc(port_error(error))
                            })?;
                        drop(_admission);
                        drop(_source);
                        Ok(())
                    })
                };
                let (session, worktree) = rpc
                    .index
                    .create_with_worktree(
                        &host,
                        config,
                        self.protocol_version(),
                        origin,
                        params.worktree,
                        None,
                        finish,
                    )
                    .await?;
                (session, worktree, None)
            };
        rpc.index.retain_versions();
        Ok(Reply::Create(CreateResult {
            session_id: session.id().to_owned(),
            model: dim_agent_types::ModelId {
                provider_id: session.config().model.provider_id.clone(),
                model_id: session.config().model.model_id.clone(),
            },
            model_preferences: crate::provider::adopted_selection_preferences(
                session.config().model.config.as_ref(),
                session.config().model.metadata.as_ref(),
            ),
            sequence: rpc_line(rpc.index.as_ref(), session.id(), ROOT_BRANCH_ID)?.sequence(),
            worktree,
            auto_compact_window_elevation,
        }))
    }

    async fn web(&self, call: Call) -> Result<Reply, RpcError> {
        let web = &self.hub.web;
        Ok(match call {
            Call::WebOpen(params) => {
                Reply::WebOpened(web.open(&self.hub, &self.id, params.port).await?)
            }
            Call::WebToggle(params) => Reply::WebToggled(web.toggle(&self.hub, params.port).await?),
            Call::WebDisable => Reply::WebStatus(web.disable(&self.hub).await),
            Call::WebStatus => Reply::WebStatus(web.status(&self.hub).await),
            _ => unreachable!("validated web entry method"),
        })
    }

    async fn ui(&self, call: Call) -> Result<Reply, RpcError> {
        let ui = &self.hub.ui;
        Ok(match call {
            Call::UiOpen(params) => Reply::UiOpened(ui.open(&self.id, params).await?),
            Call::UiClose(params) => {
                ui.close(&params.ui_id, params.reason).await?;
                Reply::empty()
            }
            Call::UiAttach(params) => Reply::UiAttached(ui.attach(&self.id, &params).await?),
            Call::UiStatus => Reply::UiStatus(ui.status()),
            Call::UiShutdown(params) => {
                ui.shutdown(&params.ui_id, params.reason)?;
                Reply::empty()
            }
            Call::UiReplace(params) => Reply::UiAttached(ui.replace(&self.id, &params).await?),
            _ => unreachable!("validated ui method"),
        })
    }
}

pub(crate) fn configuration_outcome(
    outcome: dim_agent_runtime::ConfigureOutcome,
) -> Result<&'static str, RpcError> {
    match outcome {
        dim_agent_runtime::ConfigureOutcome::Adopted => Ok("adopted"),
        dim_agent_runtime::ConfigureOutcome::Unchanged => Ok("unchanged"),
        dim_agent_runtime::ConfigureOutcome::Superseded => Err(RpcError::app(
            -32000,
            "configuration_superseded",
            "Configuration was superseded by another update",
        )),
    }
}

fn integration_pending() -> RpcError {
    RpcError::app(
        -32000,
        "product_integration_pending",
        "Programming integration is pending",
    )
}

struct ModelRollback {
    index: Arc<AgentIndex>,
    session_id: String,
    branch: String,
    previous: dim_agent_types::ModelSelection,
    armed: bool,
}

impl ModelRollback {
    fn armed(
        index: Arc<AgentIndex>,
        session_id: String,
        branch: String,
        previous: dim_agent_types::ModelSelection,
    ) -> Self {
        Self {
            index,
            session_id,
            branch,
            previous,
            armed: true,
        }
    }

    fn disarm(&mut self) {
        self.armed = false;
    }

    async fn rollback(mut self) -> Result<(), RpcError> {
        self.armed = false;
        match crate::agents::configure_prompt(
            self.index.as_ref(),
            &self.session_id,
            &self.branch,
            dim_agent_capabilities::prompt::PromptConfigure {
                model: Some(self.previous.clone()),
                ..Default::default()
            },
        )
        .await
        .map_err(AgentError::from)
        {
            Ok(outcome) => {
                configuration_outcome(outcome)?;
                Ok(())
            }
            Err(AgentError::Closed(_)) => Ok(()),
            Err(error) => Err(error.into()),
        }
    }
}

impl Drop for ModelRollback {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        let index = self.index.clone();
        let session_id = self.session_id.clone();
        let branch = self.branch.clone();
        let previous = self.previous.clone();
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            handle.spawn(async move {
                let _ = crate::agents::configure_prompt(
                    index.as_ref(),
                    &session_id,
                    &branch,
                    dim_agent_capabilities::prompt::PromptConfigure {
                        model: Some(previous),
                        ..Default::default()
                    },
                )
                .await;
            });
        }
    }
}

pub(crate) fn provider_error(error: dim_agent_capabilities::host::HostError) -> RpcError {
    let kind = match &error {
        dim_agent_capabilities::host::HostError::Cancelled(_) => "provider_cancelled",
        _ => "provider_failed",
    };
    RpcError::app(-32000, kind, error.to_string())
}

fn model_selection_error(error: HostError, default_preview: bool) -> RpcError {
    let exhausted = default_preview
        && matches!(
            error,
            HostError::Failed {
                kind: HostErrorKind::NoAvailableModel,
                ..
            }
        );
    let mut error = provider_error(error);
    if exhausted && let Some(data) = &mut error.data {
        data.details
            .insert("defaultCandidatesExhausted".into(), true.into());
    }
    error
}

pub(crate) fn port_error(error: ModelPortError) -> RpcError {
    let kind = match &error {
        ModelPortError::Cancelled { .. } => "provider_cancelled",
        _ => "provider_failed",
    };
    RpcError::app(-32000, kind, error.to_string())
}

#[derive(Default)]
struct UiPresence {
    leaves: HashSet<String>,
    disposing: HashSet<String>,
}

pub(crate) struct ConnectionHub {
    config: Arc<ServerConfig>,
    pub(crate) control: Arc<ProcessActivity>,
    pub(crate) ctx: Ctx,
    connections: Mutex<HashMap<String, Weak<Connection>>>,
    admission: Mutex<IdleAdmission>,
    pub(crate) tasks: TaskTracker,
    pub(crate) shutdown_requests: TaskTracker,
    pub(crate) replies: TaskTracker,
    closing: CancellationToken,
    rpc: RwLock<Option<Arc<RpcService>>>,
    pub(crate) web: crate::web_entry::WebEntry,
    pub(crate) uploads: tokio::sync::Semaphore,
    staging: tokio::sync::OnceCell<Arc<UploadStaging>>,
    pub(crate) ui: Arc<crate::ui_host::UiHost>,
    ui_presence: Mutex<UiPresence>,
    #[cfg(feature = "testing")]
    follow_hold: Mutex<Option<Arc<crate::FollowHold>>>,
    #[cfg(feature = "testing")]
    branches_hold: Mutex<Option<Arc<crate::BranchesHold>>>,
    #[cfg(feature = "testing")]
    attach_check_hold: Mutex<Option<Arc<crate::AttachCheckHold>>>,
    #[cfg(feature = "testing")]
    fail_attach_before_registration: std::sync::atomic::AtomicBool,
}
#[derive(Default)]
pub(crate) struct IdleAdmission {
    closing_for_idle: bool,
}
#[derive(Clone, Copy, Debug)]
pub(crate) struct IdleBusy {
    pub connections: usize,
    pub attached_sessions: usize,
    pub running: usize,
}
#[derive(Clone, Copy, Debug)]
pub(crate) enum IdleRefusal {
    AlreadyRequested,
    Busy(IdleBusy),
    ProcessWork,
}
impl ConnectionHub {
    pub(crate) fn accept(
        self: &Arc<Self>,
        reader: Reader,
        writer: Writer,
        entry: Entry,
        closing: CancellationToken,
    ) -> tokio::task::JoinHandle<()> {
        let (connection, outbound) = Connection::new(self.clone(), entry, closing);
        self.tasks.spawn(connection.run(reader, writer, outbound))
    }

    pub(crate) fn attached(&self, connection_id: &str, session_id: &str) -> bool {
        self.connection(connection_id)
            .is_some_and(|connection| connection.is_attached(session_id))
    }

    pub(crate) fn write(&self, connection_id: &str, notification: Notification) -> bool {
        let Some(connection) = self.connection(connection_id) else {
            return false;
        };
        connection
            .sender
            .send(Outbound::notice(notification), false)
            .is_ok()
    }

    pub(crate) fn counts(&self, entry: Entry) -> usize {
        self.entry_connections(entry).len()
    }

    pub(crate) fn set_leaf_connection(&self, connection_id: &str, leaf: bool) {
        let mut presence = self.ui_presence.lock().expect("ui presence");
        if leaf {
            presence.leaves.insert(connection_id.to_owned());
        } else {
            presence.leaves.remove(connection_id);
        }
    }

    pub(crate) fn set_disposing(&self, connection_id: &str, disposing: bool) {
        let mut presence = self.ui_presence.lock().expect("ui presence");
        if disposing {
            presence.disposing.insert(connection_id.to_owned());
        } else {
            presence.disposing.remove(connection_id);
        }
    }

    fn clear_ui_presence(&self, connection_id: &str) {
        let mut presence = self.ui_presence.lock().expect("ui presence");
        presence.leaves.remove(connection_id);
        presence.disposing.remove(connection_id);
    }

    fn new(
        config: Arc<ServerConfig>,
        control: Arc<ProcessActivity>,
        ctx: Ctx,
        ui: Arc<crate::ui_host::UiHost>,
    ) -> Self {
        Self {
            web: crate::web_entry::WebEntry::new(config.web_assets.clone()),
            ui,
            ui_presence: Mutex::new(UiPresence::default()),
            connections: Mutex::new(HashMap::new()),
            admission: Mutex::new(IdleAdmission::default()),
            uploads: tokio::sync::Semaphore::new(4),
            staging: Default::default(),
            tasks: TaskTracker::new(),
            shutdown_requests: TaskTracker::new(),
            replies: TaskTracker::new(),
            closing: CancellationToken::new(),
            rpc: RwLock::new(None),
            control,
            ctx,
            config,
            #[cfg(feature = "testing")]
            follow_hold: Mutex::new(None),
            #[cfg(feature = "testing")]
            branches_hold: Mutex::new(None),
            #[cfg(feature = "testing")]
            attach_check_hold: Mutex::new(None),
            #[cfg(feature = "testing")]
            fail_attach_before_registration: std::sync::atomic::AtomicBool::new(false),
        }
    }
    pub(crate) async fn upload_staging(&self) -> Result<&Arc<UploadStaging>, RpcError> {
        self.staging
            .get_or_try_init(|| async {
                let database = self.config.database_path.clone();
                tokio::task::spawn_blocking(move || UploadStaging::open(database).map(Arc::new))
                    .await
                    .map_err(|_| RpcError::interrupted())?
            })
            .await
    }
    pub(crate) fn config(&self) -> &ServerConfig {
        &self.config
    }
    pub(crate) fn with_rpc<R>(&self, f: impl FnOnce(&Arc<RpcService>) -> R) -> Result<R, RpcError> {
        let handler = self.rpc.read().expect("inbound handler");
        let rpc = handler.as_ref().ok_or_else(RpcError::reloading)?;
        Ok(f(rpc))
    }
    fn register(&self, rpc: Arc<RpcService>) {
        let mut handler = self.rpc.write().expect("inbound handler");
        for connection in self
            .connections
            .lock()
            .expect("connection index")
            .values()
            .filter_map(Weak::upgrade)
        {
            if connection
                .instance
                .get()
                .is_some_and(|instance| *instance != rpc.index.server_instance_id())
            {
                connection.closed.cancel();
            }
        }
        *handler = Some(rpc);
    }
    pub(crate) fn take_rpc(&self) -> Option<Arc<RpcService>> {
        self.rpc.write().expect("inbound handler").take()
    }
    fn entry_connections(&self, entry: Entry) -> Vec<Arc<Connection>> {
        self.connections
            .lock()
            .expect("connection index")
            .values()
            .filter_map(Weak::upgrade)
            .filter(|connection| connection.entry == entry)
            .collect()
    }
    fn connection(&self, id: &str) -> Option<Arc<Connection>> {
        self.connections
            .lock()
            .expect("connection index")
            .get(id)
            .and_then(Weak::upgrade)
    }
    pub(crate) fn closing(&self) -> CancellationToken {
        self.closing.clone()
    }
    fn count(&self) -> usize {
        self.connections.lock().expect("connection index").len()
    }
    pub(crate) fn close_for_idle(
        &self,
        requester: &str,
        running: usize,
    ) -> std::result::Result<(), IdleRefusal> {
        let mut admission = self.admission.lock().expect("admission");
        if admission.closing_for_idle {
            return Err(IdleRefusal::AlreadyRequested);
        }
        let connections = self
            .connections
            .lock()
            .expect("connection index")
            .keys()
            .filter(|id| id.as_str() != requester)
            .count();
        let attached_sessions = {
            let connections = self.connections.lock().expect("connection index");
            let mut sessions = std::collections::HashSet::new();
            for connection in connections.values() {
                let Some(connection) = connection.upgrade() else {
                    continue;
                };
                sessions.extend(
                    connection
                        .attachments
                        .lock()
                        .expect("attachments")
                        .keys()
                        .cloned(),
                );
            }
            sessions.len()
        };
        if connections > 0 || attached_sessions > 0 || running > 0 {
            return Err(IdleRefusal::Busy(IdleBusy {
                connections,
                attached_sessions,
                running,
            }));
        }
        if !crate::control::try_pause(&self.control) {
            return Err(IdleRefusal::ProcessWork);
        }
        admission.closing_for_idle = true;
        Ok(())
    }
    pub(crate) fn admit(&self) -> Result<std::sync::MutexGuard<'_, IdleAdmission>, RpcError> {
        let admission = self.admission.lock().expect("admission");
        if admission.closing_for_idle {
            return Err(RpcError::wire(-32603, "Server is shutting down"));
        }
        Ok(admission)
    }
    fn attached_clients(&self, session: &str) -> usize {
        self.connections
            .lock()
            .expect("connection index")
            .values()
            .filter_map(Weak::upgrade)
            .filter(|conn| conn.is_attached(session))
            .count()
    }
    #[cfg(feature = "testing")]
    pub(crate) fn hold_next_follow(&self) -> Arc<crate::FollowHold> {
        let hold = Arc::new(crate::FollowHold::default());
        *self.follow_hold.lock().expect("follow hold") = Some(hold.clone());
        hold
    }
    #[cfg(feature = "testing")]
    pub(crate) fn take_follow_hold(&self) -> Option<Arc<crate::FollowHold>> {
        self.follow_hold.lock().expect("follow hold").take()
    }
    #[cfg(feature = "testing")]
    pub(crate) fn hold_next_branches(&self) -> Arc<crate::BranchesHold> {
        let hold = Arc::new(crate::BranchesHold::default());
        *self.branches_hold.lock().expect("branches hold") = Some(hold.clone());
        hold
    }
    #[cfg(feature = "testing")]
    pub(crate) fn take_branches_hold(&self) -> Option<Arc<crate::BranchesHold>> {
        self.branches_hold.lock().expect("branches hold").take()
    }
    #[cfg(feature = "testing")]
    pub(crate) fn hold_next_attach_check(&self) -> Arc<crate::AttachCheckHold> {
        let hold = Arc::new(crate::AttachCheckHold::default());
        *self.attach_check_hold.lock().expect("attach check hold") = Some(hold.clone());
        hold
    }
    #[cfg(feature = "testing")]
    pub(crate) fn take_attach_check_hold(&self) -> Option<Arc<crate::AttachCheckHold>> {
        self.attach_check_hold
            .lock()
            .expect("attach check hold")
            .take()
    }
    #[cfg(feature = "testing")]
    pub(crate) fn fail_next_attach_before_registration(&self) {
        self.fail_attach_before_registration
            .store(true, Ordering::SeqCst);
    }
    #[cfg(feature = "testing")]
    pub(crate) fn take_attach_failure_before_registration(&self) -> bool {
        self.fail_attach_before_registration
            .swap(false, Ordering::SeqCst)
    }
    pub(crate) fn notify_clients(&self, session: &str) {
        let _ = self.ctx.emit(
            dim_agent_capabilities::environment_clients::ClientsChanged {
                name: dim_agent_capabilities::environment_clients::clients_changes(session),
                session_id: session.to_owned(),
            },
        );
    }
    pub(crate) fn client_presences(
        &self,
        session: &str,
    ) -> Vec<dim_agent_capabilities::environment_clients::ClientPresence> {
        use dim_agent_capabilities::environment_clients::ClientPresence;
        let connections: Vec<_> = self
            .connections
            .lock()
            .expect("connection index")
            .values()
            .filter_map(Weak::upgrade)
            .filter(|conn| conn.is_attached(session))
            .collect();
        let presence = self.ui_presence.lock().expect("ui presence");
        connections
            .into_iter()
            .filter(|conn| !presence.disposing.contains(&conn.id))
            .map(|connection| {
                let channel = if presence.leaves.contains(&connection.id) {
                    ClientChannel::Tui
                } else {
                    connection.channel()
                };
                ClientPresence {
                    channel,
                    label: connection.label(),
                }
            })
            .collect()
    }
    pub(crate) async fn close(&self) {
        self.closing.cancel();
        self.tasks.close();
        self.tasks.wait().await;
    }
}

pub(crate) struct ConnectionPlugin {
    config: Arc<ServerConfig>,
    control: Key<ProcessActivity>,
    ui: Key<crate::ui_host::UiHost>,
    clients: Key<dim_agent_capabilities::environment_clients::Connection>,
    parts: Key<dim_agent_runtime::PartRegistry>,
}
impl ConnectionPlugin {
    pub fn new(names: &Names<'_>, config: Arc<ServerConfig>) -> rutis::Result<Self> {
        Ok(Self {
            config,
            control: names.key()?,
            ui: names.key()?,
            clients: names.key()?,
            parts: names.key()?,
        })
    }
}
fn hub_clients(hub: Arc<ConnectionHub>) -> dim_agent_capabilities::environment_clients::Connection {
    use dim_agent_capabilities::environment_clients::Connection;
    Connection::new(Arc::new(move |session_id| hub.client_presences(session_id)))
}
impl DynPlugin for ConnectionPlugin {
    fn name(&self) -> &str {
        "Connection"
    }
    fn injects(&self) -> Vec<TypeKey> {
        vec![self.control.erase(), self.ui.erase(), self.parts.erase()]
    }
    fn apply<'a>(&'a self, ctx: &'a Ctx) -> BoxFuture<'a, rutis::Result<Effect>> {
        Box::pin(async move {
            let control = ctx.require_at(&self.control)?;
            let ui = ctx.require_at(&self.ui)?;
            let parts = ctx.require_at(&self.parts)?;
            let hub = Arc::new(ConnectionHub::new(
                self.config.clone(),
                control,
                ctx.clone(),
                ui.clone(),
            ));
            ui.connect(&hub);
            let owner = hub.clone();
            ctx.effect(move || async move {
                owner.close().await;
                Ok(())
            })?;
            if self
                .config
                .database_path
                .as_deref()
                .is_some_and(|db| UploadStaging::directory(db).exists())
            {
                let recovering = hub.clone();
                hub.tasks.spawn(async move {
                    let _ = recovering.upload_staging().await;
                });
            }
            ctx.provide_as::<ConnectionHub>(hub.clone())?;
            dim_agent_capabilities::environment_clients::register_parts(ctx, &parts)?;
            ctx.provide_at(self.clients.clone(), Arc::new(hub_clients(hub)))?;
            Ok(Effect::Done)
        })
    }
}

pub(crate) struct RpcService {
    pub(crate) index: Arc<AgentIndex>,
    pub(crate) ctx: Ctx,
    pub(crate) management: Arc<crate::methods::ManagementMethods>,
    pub(crate) loader: rutis_loader::Loader,
    pub(crate) stopping: CancellationToken,
    pub(crate) control: Arc<ProcessActivity>,
    pub(crate) config: Arc<ServerConfig>,
    pub(crate) callers: Arc<Callers>,
    pub(crate) mcp: Option<()>,
    pub(crate) commands: TaskTracker,
    pub(crate) unloading: CancellationToken,
}

impl RpcService {
    pub(crate) fn request(self: &Arc<Self>, connection: &Arc<Connection>, request: Request) {
        let id = request.id.clone();
        let admitted = (|| -> Result<(), RpcError> {
            if connection.closed.is_cancelled()
                || connection.instance.get().map(String::as_str)
                    != Some(self.index.server_instance_id())
            {
                return Err(RpcError::reloading());
            }
            let guard = connection.admit(&request)?;
            connection.admit_entry(self, &request.call)?;
            let this = connection.clone();
            let Request { id, call } = request;
            if let Call::Contributed { method, params } = call {
                if connection.protocol_version() >= 3 && session_candidate(self, &method, &params) {
                    if self.stopping.is_cancelled() {
                        return Err(RpcError::reloading());
                    }
                    let rpc = self.clone();
                    let hub_ctx = this.hub.ctx.clone();
                    let progress = this.progress(&id, &method);
                    let sink = CallSink::new(&this, &rpc.unloading);
                    let site = CallSite {
                        connection: sink.clone(),
                        direct: sink.direct(),
                        callers: rpc.callers.clone(),
                        closed: this.closed.clone(),
                    };
                    let err_this = this.clone();
                    let err_id = id.clone();
                    let control = rpc.control.clone();
                    rpc.commands.clone().spawn(async move {
                        let kept = ProcessActivity::keep_typed(&control, &hub_ctx, || async move {
                            match this
                                .session_method(&rpc, method, params, site, progress)
                                .await
                            {
                                Ok((accepted, usage)) => {
                                    this.answer(id, guard, accepted, sink).await;
                                    drop(usage);
                                }
                                Err(error) => {
                                    let _ =
                                        this.sender.send(Outbound::result(id, Err(error)), false);
                                }
                            }
                        })
                        .await;
                        if kept.is_err() {
                            let _ = err_this
                                .sender
                                .send(Outbound::result(err_id, Err(RpcError::reloading())), false);
                        }
                    });
                    return Ok(());
                }
                if connection.protocol_version() < 3 || connection.entry == Entry::Bare {
                    return Err(RpcError::app(
                        -32601,
                        "unknown_method",
                        "Management method is unavailable",
                    ));
                }
                if self.stopping.is_cancelled() {
                    return Err(RpcError::reloading());
                }
                let rpc = self.clone();
                let hub_ctx = this.hub.ctx.clone();
                let progress = this.progress(&id, &method);
                let sink = CallSink::new(&this, &rpc.unloading);
                let site = CallSite {
                    connection: sink.clone(),
                    direct: sink.direct(),
                    callers: rpc.callers.clone(),
                    closed: this.closed.clone(),
                };
                let err_this = this.clone();
                let err_id = id.clone();
                let control = rpc.control.clone();
                rpc.commands.clone().spawn(async move {
                    let kept = ProcessActivity::keep_typed(&control, &hub_ctx, || async move {
                        match crate::methods::ManagementMethods::call(
                            &rpc.management,
                            method,
                            params,
                            Some(site),
                            rpc.unloading.clone(),
                            progress,
                        ) {
                            Ok(accepted) => {
                                this.answer(id, guard, accepted, sink).await;
                            }
                            Err(error) => {
                                let _ = this.sender.send(Outbound::result(id, Err(error)), false);
                            }
                        }
                    })
                    .await;
                    if kept.is_err() {
                        let _ = err_this
                            .sender
                            .send(Outbound::result(err_id, Err(RpcError::reloading())), false);
                    }
                });
                return Ok(());
            }
            let rpc = self.clone();
            if matches!(call, Call::Shutdown(_)) {
                let shutdown = connection.hub.shutdown_requests.token();
                rpc.commands.clone().spawn(async move {
                    let _guard = guard;
                    let _shutdown = shutdown;
                    let result = rpc.handle(&this, id.clone(), call).await;
                    if let Some(result) = result {
                        let _ = this.sender.send(Outbound::result(id, result), false);
                    }
                });
                return Ok(());
            }
            let hub_ctx = this.hub.ctx.clone();
            let err_this = this.clone();
            let err_id = id.clone();
            let control = rpc.control.clone();
            rpc.commands.clone().spawn(async move {
                let kept = ProcessActivity::keep_typed(&control, &hub_ctx, || async move {
                    let _guard = guard;
                    let result = rpc.handle(&this, id.clone(), call).await;
                    if let Some(result) = result {
                        let _ = this.sender.send(Outbound::result(id, result), false);
                    }
                })
                .await;
                if kept.is_err() {
                    let _ = err_this
                        .sender
                        .send(Outbound::result(err_id, Err(RpcError::reloading())), false);
                }
            });
            Ok(())
        })();
        if let Err(error) = admitted {
            let _ = connection
                .sender
                .send(Outbound::result(id, Err(error)), false);
        }
    }

    async fn handle(
        self: &Arc<Self>,
        connection: &Arc<Connection>,
        id: RequestId,
        call: Call,
    ) -> Option<Result<Reply, RpcError>> {
        let admission_error = |error: RpcError| match &call {
            Call::Attach(_)
            | Call::SessionMethods(_)
            | Call::History(_)
            | Call::HistoryDisplay(..)
            | Call::HistoryDetail(_) => error.for_failed_read(),
            _ => error,
        };
        if let Err(error) = connection.validate_call(self, &call) {
            return Some(Err(admission_error(error)));
        }
        if call.is_web_entry() {
            return Some(connection.web(call).await);
        }
        if call.is_ui_host() {
            return Some(connection.ui(call).await);
        }
        let session_id = match &call {
            Call::Submit(p, _) => Some(&p.session_id),
            Call::InputLookup(p) => Some(&p.session_id),
            Call::History(p) | Call::HistoryDisplay(p, ..) => Some(&p.session_id),
            Call::HistoryDetail(p) => Some(&p.session_id),
            Call::Branches(p) => Some(&p.session_id),
            Call::BranchGet(p) => Some(&p.session_id),
            Call::ModelGet(p) => Some(&p.session_id),
            Call::Keys(p) => Some(&p.session_id),
            Call::Stop(p) => Some(&p.session_id),
            Call::Idle(p) => Some(&p.session_id),
            Call::ApprovalRespond(p) => Some(&p.session_id),
            Call::PermissionGet(p) | Call::SessionSkills(p) => Some(&p.session_id),
            Call::PromptRefresh(p) => Some(&p.session_id),
            Call::PermissionUpdate(p) => Some(&p.session_id),
            Call::ExecStop(p) => Some(&p.session_id),
            Call::ModelUpdate(p) => Some(&p.session_id),
            Call::SessionMcp(p) | Call::McpRefresh(p) => Some(&p.session_id),
            Call::McpAppWidget(p) => Some(&p.session_id),
            Call::McpAppCall(p) => Some(&p.session_id),
            Call::Attach(p) => Some(&p.session_id),
            Call::BranchCreate(p) => Some(&p.session_id),
            Call::BranchEnd(p) => Some(&p.session_id),
            Call::BranchSetDefault(p) => Some(&p.session_id),
            Call::SessionMethods(p) => Some(&p.session_id),
            Call::Close(p) if self.index.session_available(&p.session_id) => Some(&p.session_id),
            _ => None,
        };
        let expected_cwd = match &call {
            Call::Attach(p) => match p.expected_cwd.as_deref() {
                Some(cwd) => match crate::protocol::canonical_cwd(cwd).await {
                    Ok(cwd) => Some(cwd),
                    Err(error) => return Some(Err(error)),
                },
                None => None,
            },
            _ => None,
        };
        let usage = if let Some(session_id) = session_id {
            let timing = match &call {
                Call::Attach(_) => tracing::trace_span!(
                    target: "dim_app_server::startup_timing", parent: None, "session.attach.acquire"
                ),
                Call::History(_) | Call::HistoryDisplay(..) => tracing::trace_span!(
                    target: "dim_app_server::startup_timing", parent: None, "session.history.acquire"
                ),
                _ => tracing::Span::none(),
            };
            match self
                .index
                .acquire_checked(session_id, expected_cwd.as_deref())
                .instrument(timing)
                .await
            {
                Ok(usage) => Some(usage),
                Err(error) => return Some(Err(admission_error(error.into()))),
            }
        } else {
            None
        };
        if call.is_execution_session() {
            return Some(tokio::select! {
                biased;
                _ = self.unloading.cancelled() => Err(RpcError::interrupted()),
                result = connection.execution_session(self, usage.as_ref().expect("execution operation pins its Session"), call) => result,
            });
        }
        let delivery = match &call {
            Call::Stop(p) => Some(&p.session_id),
            Call::Idle(p) => Some(&p.session_id),
            _ => None,
        }
        .and_then(|id| {
            connection
                .attachments
                .lock()
                .expect("attachments")
                .get(id)
                .map(|a| a.delivery.clone())
        });
        Some(match call {
            Call::Hello(_) => Err(RpcError::invalid("hello has already completed")),
            Call::Ping => Ok(Reply::Ping(PingResult {
                sessions: self.index.session_count(),
                connections: connection.hub.count(),
                server_version: SERVER_VERSION,
            })),
            Call::Shutdown(params) => {
                if params.if_idle && !params.force {
                    let running = self.index.running_sessions();
                    match connection.hub.close_for_idle(&connection.id, running) {
                        Ok(()) => {}
                        Err(IdleRefusal::AlreadyRequested) => {
                            return Some(Err(RpcError::invalid("Shutdown already requested")));
                        }
                        Err(IdleRefusal::Busy(busy)) => {
                            return Some(Err(RpcError::daemon_busy(
                                busy.connections,
                                busy.attached_sessions,
                                busy.running,
                            )));
                        }
                        Err(IdleRefusal::ProcessWork) => {
                            return Some(Err(RpcError::service(
                                "daemon_busy",
                                "The daemon has accepted process work; retry after it settles",
                            )));
                        }
                    }
                    self.index.quiesce();
                }
                if !params.force {
                    let mut reply = connection.shutdown_reply.lock().expect("shutdown reply");
                    if reply.is_some() {
                        return Some(Err(RpcError::invalid("Shutdown already requested")));
                    }
                    *reply = Some(id);
                    crate::control::request_shutdown(&self.control, false);
                    return None;
                }
                let ack = connection
                    .sender
                    .send(Outbound::result(id, Ok(Reply::empty())), true);
                if let Ok(Some(ack)) = ack {
                    let _ = tokio::time::timeout(self.config.write_timeout, ack).await;
                }
                crate::control::request_shutdown(&self.control, true);
                return None;
            }
            Call::Create(params) => connection.create(self, *params).await,
            Call::ModelPreview(params) => self.preview_model(params).await,
            Call::AccountExpiration(params) => {
                use std::time::{Duration, SystemTime, UNIX_EPOCH};
                let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default();
                let remaining = Duration::from_millis(params.deadline_unix_ms)
                    .saturating_sub(now)
                    .min(Duration::from_secs(5));
                let provider = self.ctx.get::<crate::provider::ProviderService>();
                let expiration = if let Some(provider) = provider
                    && !remaining.is_zero()
                {
                    let deadline = tokio::time::Instant::now() + remaining;
                    let lookup = provider.expired_subscription(
                        params.provider_id,
                        deadline,
                        &self.unloading,
                    );
                    tokio::select! {
                        biased;
                        _ = connection.closed.cancelled() => None,
                        _ = tokio::time::sleep_until(deadline) => None,
                        result = lookup => result,
                    }
                } else {
                    None
                };
                Ok(Reply::AccountExpiration(AccountExpiration { expiration }))
            }
            Call::CatalogCancel(params) => {
                if let Some(Some(cancel)) = connection
                    .ids
                    .lock()
                    .expect("request identities")
                    .get(&params.request_id)
                {
                    cancel.cancel();
                }
                Ok(Reply::empty())
            }
            Call::Catalog(mut params) => {
                let limit = params.limit.unwrap_or(50);
                if !(1..=200).contains(&limit) {
                    return Some(Err(RpcError::invalid(
                        "catalog limit must be between 1 and 200",
                    )));
                }
                params.limit = Some(limit);
                if let Some(session_ids) = &params.session_ids
                    && session_ids.submitted() > CATALOG_SESSION_IDS_MAX
                {
                    return Some(Err(RpcError::invalid(format!(
                        "catalog sessionIds must hold at most {CATALOG_SESSION_IDS_MAX} entries"
                    ))));
                }
                let cancel = connection.ids.lock().expect("request identities")[&id]
                    .clone()
                    .expect("catalog reads have cancellation");
                match self
                    .index
                    .session_catalog(params, None, connection.protocol_version(), cancel)
                    .await
                {
                    Ok(mut page) => {
                        for summary in &mut page.sessions {
                            summary.session.attached_clients =
                                connection.hub.attached_clients(&summary.session.session_id);
                        }
                        Ok(Reply::Catalog(page))
                    }
                    Err(AgentError::InvalidInput(reason)) => Err(RpcError::invalid(reason)),
                    Err(AgentError::Cancelled(_)) => Err(RpcError::app(
                        -32000,
                        "cancelled",
                        "Session catalog read cancelled",
                    )),
                    Err(error) => Err(RpcError::from(error)),
                }
            }
            Call::AttentionList(params) => self
                .index
                .attention_page(params, connection.protocol_version())
                .map(Reply::Attention),
            Call::AttentionWatch => {
                connection.watch_attention(self);
                Ok(Reply::empty())
            }
            Call::ActiveSessions => connection.active_sessions(self).await,
            Call::WorkspaceSummaries(mut params) => {
                let limit = params.limit.unwrap_or(50);
                if !(1..=200).contains(&limit) {
                    return Some(Err(RpcError::invalid(
                        "workspace limit must be between 1 and 200",
                    )));
                }
                params.limit = Some(limit);
                let cancel = connection.ids.lock().expect("request identities")[&id]
                    .clone()
                    .expect("workspace reads have cancellation");
                match self
                    .index
                    .session_workspace_summaries(params, connection.protocol_version(), cancel)
                    .await
                {
                    Ok(page) => Ok(Reply::WorkspaceSummaries(page)),
                    Err(AgentError::InvalidInput(reason)) => Err(RpcError::invalid(reason)),
                    Err(AgentError::Cancelled(_)) => Err(RpcError::app(
                        -32000,
                        "cancelled",
                        "Workspace summary read cancelled",
                    )),
                    Err(error) => Err(RpcError::from(error)),
                }
            }
            Call::Summaries(Summaries {
                agent_id,
                include_closed,
            }) => {
                if let Some(agent_id) = agent_id.as_deref()
                    && let Some(reason) = self.index.unavailable_agent(agent_id)
                {
                    return Some(Err(RpcError::from(AgentError::Storage(reason))));
                }
                if self.config.database_path.is_some() {
                    let cancel = connection.ids.lock().expect("request identities")[&id]
                        .clone()
                        .expect("summary reads have cancellation");
                    return Some(
                        match self
                            .index
                            .session_catalog(
                                Catalog {
                                    with_internal: true,
                                    with_acp_sessions: true,
                                    with_automation_sessions: true,
                                    include_closed,
                                    ..Catalog::default()
                                },
                                agent_id,
                                connection.protocol_version(),
                                cancel,
                            )
                            .await
                        {
                            Ok(mut page) => {
                                for summary in &mut page.sessions {
                                    summary.session.attached_clients = connection
                                        .hub
                                        .attached_clients(&summary.session.session_id);
                                }
                                Ok(Reply::Summaries(page.sessions))
                            }
                            Err(AgentError::Cancelled(_)) => Err(RpcError::app(
                                -32000,
                                "cancelled",
                                "Session catalog read cancelled",
                            )),
                            Err(error) => Err(RpcError::from(error)),
                        },
                    );
                }
                let sessions = self
                    .index
                    .hosts()
                    .into_iter()
                    .filter(|host| {
                        agent_id
                            .as_ref()
                            .is_none_or(|agent| agent == &host.agent_id)
                    })
                    .flat_map(|host| {
                        let sessions = host.agent.sessions();
                        sessions.into_iter().map(move |s| (host.clone(), s))
                    })
                    .filter(|(_, session)| {
                        self.index
                            .version_of(session.id())
                            .is_some_and(|recorded| recorded <= connection.protocol_version())
                    })
                    .collect::<Vec<_>>();
                let mut summaries = Vec::with_capacity(sessions.len());
                'sessions: for (host, session) in sessions {
                    let mut attempt = 0;
                    let (mut record, preview, updated_at) = loop {
                        attempt += 1;
                        let read = match summary_record(&host, &session) {
                            Ok((record, cutoff)) => self
                                .index
                                .session_summary(session.id(), cutoff, session.created_at())
                                .await
                                .map(|(preview, updated_at)| (record, preview, updated_at)),
                            Err(error) => Err(error),
                        };
                        match read {
                            Ok(row) => break row,
                            Err(AgentError::Closed(_)) => continue 'sessions,
                            Err(AgentError::BranchEnded(_)) if attempt < SUMMARY_READ_ATTEMPTS => {}
                            Err(error) => return Some(Err(RpcError::from(error))),
                        }
                    };
                    record.attached_clients = connection.hub.attached_clients(&record.session_id);
                    summaries.push(SessionSummary {
                        attention: Some(crate::protocol::SessionAttention::read(&session)),
                        closed: self.index.closed(&record.session_id),
                        session: record,
                        preview,
                        updated_at,
                        source_cwd: None,
                        branches: crate::session_tree::directory(&session)
                            .ok()
                            .as_ref()
                            .map(crate::protocol::BranchSummary::from_directory),
                    });
                }
                Ok(Reply::Summaries(summaries))
            }
            Call::Attach(params) => {
                return connection
                    .attach(
                        self,
                        id.clone(),
                        params,
                        usage.expect("attach pins its Session"),
                    )
                    .await
                    .err()
                    .map(Err);
            }
            Call::Detach(params) => {
                let _transition = connection.transitions.lock().await;
                let retired = connection
                    .attachments
                    .lock()
                    .expect("attachments")
                    .remove(&params.session_id);
                connection.hub.ui.detach(&connection.id, &params.session_id);
                connection.hub.notify_clients(&params.session_id);
                if let Some(retired) = retired {
                    retired.retire().await;
                }
                Ok(Reply::empty())
            }
            Call::Submit(params, policy) => connection.submit(self, params, policy).await,
            Call::InputLookup(params) => connection.input_lookup(self, params).await,
            Call::History(params) => {
                connection
                    .history(self, params, false, crate::protocol::DisplayOptions::default())
                    .await
            }
            Call::HistoryDisplay(params, options) => {
                connection.history(self, params, true, options).await
            }
            Call::HistoryDetail(params) => tokio::select! {
                biased;
                _ = connection.closed.cancelled() => return None,
                _ = self.unloading.cancelled() => Err(RpcError::reloading()),
                result = connection.history_detail(self, params) => result,
            },
            Call::Branches(params) => connection.branches(self, params).await,
            Call::BranchGet(params) => connection.branch_get(self, params).await,
            Call::ModelGet(params) => connection.model_get(self, params).await,
            Call::Keys(params) => connection.keys(self, params).await,
            Call::Stop(params) => match connection.session(self, &params.session_id) {
                Ok(session) => {
                    let branch = match params.branch_id {
                        Some(branch) => branch,
                        None => match connection.unnamed_branch(&session) {
                            Ok(branch) => branch,
                            Err(error) => return Some(Err(error.into())),
                        },
                    };
                    let stopped = match connection.line_ended_aware(&session, &branch) {
                        Ok(line) => line.context(),
                        Err(error) => return Some(Err(error)),
                    };
                    let result = stopped
                        .stop(
                            params
                                .reason
                                .unwrap_or_else(|| "User requested stop".into()),
                        )
                        .await
                        .map_err(|error| {
                            tracing::error!(%error, session_id=%params.session_id, "Session stop failed");
                            RpcError::from(error)
                        });
                    match result {
                        Ok(sequence) => {
                            connection
                                .barrier(sequence, delivery, &self.unloading)
                                .await
                        }
                        Err(error) => Err(error),
                    }
                }
                Err(e) => Err(e),
            },
            Call::Idle(params) => match connection.session(self, &params.session_id) {
                Ok(session) => {
                    let branch = match params.branch_id {
                        Some(branch) => branch,
                        None => match connection.unnamed_branch(&session) {
                            Ok(branch) => branch,
                            Err(error) => return Some(Err(error.into())),
                        },
                    };
                    let result = tokio::select! {
                        biased;
                        _ = connection.closed.cancelled() => return None,
                        _ = self.unloading.cancelled() => Err(RpcError::reloading()),
                        result = async {
                            if ended_head(&session, &branch).unwrap_or(None).is_some() {
                                return Err(RpcError::from(
                                    dim_agent_runtime::AgentError::BranchEnded(branch.clone()),
                                ));
                            }
                            let line = rpc_line(self.index.as_ref(), session.id(), &branch)?;
                            line.context().idle().await.map_err(RpcError::from)
                        } => result,
                    };
                    match result {
                        Ok(sequence) => {
                            connection
                                .barrier(sequence, delivery, &self.unloading)
                                .await
                        }
                        Err(error) => Err(error),
                    }
                }
                Err(e) => Err(e),
            },
            Call::Close(params) => self
                .index
                .close_session(&params.session_id)
                .await
                .map_err(|error| {
                    tracing::error!(%error, session_id=%params.session_id, "Session cleanup failed");
                    RpcError::wire(-32000, "Session cleanup failed")
                })
                .map(|_| Reply::empty()),
            Call::Delete(params) if params.require_inactive => {
                match self.index.delete_if_inactive(&params.session_id).await {
                    Ok(DeleteOutcome::Removed(deleted)) => {
                        Ok(Reply::Deleted(DeleteResult { deleted }))
                    }
                    Ok(DeleteOutcome::InUse(reason)) => {
                        Err(RpcError::app(-32000, "session_active", reason))
                    }
                    Err(error) => {
                        tracing::error!(%error, session_id=%params.session_id, "Session delete failed");
                        Err(RpcError::from(error))
                    }
                }
            }
            Call::Delete(params) => self
                .index
                .delete(&params.session_id)
                .await
                .map(|deleted| Reply::Deleted(DeleteResult { deleted }))
                .map_err(|error| {
                    tracing::error!(%error, session_id=%params.session_id, "Session delete failed");
                    RpcError::from(error)
                }),
            Call::Fork(params) => match self
                .index
                .fork(
                    &params.session_id,
                    params.at,
                    params.expected_config.as_ref(),
                    self.ctx
                        .get::<crate::provider::ProviderService>()
                        .as_deref()
                        .map(|provider| (provider, connection.id.as_str())),
                )
                .await
            {
                Ok(fork) => rpc_line(self.index.as_ref(), fork.id(), ROOT_BRANCH_ID)
                    .map(|line| line.sequence())
                    .map(|sequence| {
                        Reply::Fork(ForkResult {
                            session_id: fork.id().to_owned(),
                            sequence,
                        })
                    }),
                Err(error) => Err(error),
            },
            Call::ApprovalRespond(params) => {
                let branch = params
                    .branch_id
                    .clone()
                    .unwrap_or_else(|| DEFAULT_BRANCH_ID.into());
                let result = crate::approval::respond(
                    self.index.as_ref(),
                    &params.session_id,
                    &branch,
                    &params.request_id,
                    params.decision,
                )
                .await
                .map(|_| Reply::empty());
                result.map_err(|error| {
                    let closing = usage
                        .as_ref()
                        .is_some_and(|used| used.session.is_closing());
                    let live = !closing
                        && self
                            .index
                            .line(&params.session_id, &branch)
                            .ok()
                            .and_then(|line| line.context().state().ok())
                            .is_some_and(|state| !state.closed);
                    if error.is_closed() && live {
                        RpcError::reloading()
                    } else {
                        error
                    }
                })
            }
            Call::BranchCreate(params) => connection.create_branch(self, params).await,
            Call::BranchEnd(params) => connection.end_branch(self, params).await,
            Call::BranchSetDefault(params) => connection.set_default_branch(self, params).await,
            Call::SessionMethods(_) => crate::methods::session_listed(
                &self.management,
                &usage.expect("session.methods pins its Session").session,
            )
            .map(|methods| Reply::SessionMethods(SessionMethodsResult { methods })),
            Call::AgentCreate(params) => self
                .index
                .create(uuid::Uuid::new_v4(), params.profile, None)
                .await
                .map(|host| {
                    Reply::AgentCreated(AgentCreated {
                        agent_id: host.agent_id.clone(),
                    })
                })
                .map_err(RpcError::from),
            Call::AgentList => Ok(Reply::Agents(self.index.list())),
            Call::AgentClose(params) => {
                if let Some(reason) = self.index.unavailable_agent(&params.agent_id) {
                    return Some(Err(RpcError::from(AgentError::Storage(reason))));
                }
                if params.agent_id == self.index.default_agent_id() {
                    return Some(Err(RpcError::app(
                        -32000,
                        "agent_default",
                        "The default Agent cannot be closed",
                    )));
                }
                if self
                    .index
                    .owner(&params.agent_id)
                    .is_some_and(|owner| owner.is_some())
                {
                    return Some(Err(crate::protocol::agent_unknown()));
                }
                match self.index.close(&params.agent_id).await {
                    Ok(()) => Ok(Reply::empty()),
                    Err(
                        error @ (crate::agents::AgentOpError::Unload(_)
                        | crate::agents::AgentOpError::Settle(_)),
                    ) => {
                        tracing::error!(%error, agent_id=%params.agent_id, "Agent close failed");
                        Err(RpcError::from(error))
                    }
                    Err(error) => Err(RpcError::from(error)),
                }
            }
            _ => unreachable!("contributed methods are dispatched before session operations"),
        })
    }

    async fn preview_model(&self, params: ModelPreview) -> Result<Reply, RpcError> {
        let cwd = session_cwd(&params.cwd).await?;
        let host = self
            .index
            .host(params.agent_id.as_deref())
            .ok_or_else(agent_unknown)?;
        let mut config =
            crate::agents::session_config(&host.profile, &self.config.session_defaults);
        config.cwd = cwd;
        let admission = self
            .session_model(
                &mut config,
                &host.profile,
                params.model,
                params.model_preferences.unwrap_or_default().into(),
                params.startup,
                None,
            )
            .await?;
        Ok(Reply::ModelPreview(ModelPreviewResult {
            model_preferences: crate::provider::adopted_selection_preferences(
                config.model.config.as_ref(),
                config.model.metadata.as_ref(),
            ),
            auto_compact_window_elevation: admission
                .as_ref()
                .and_then(|admission| admission.auto_compact_window_elevation.clone()),
            model: dim_agent_types::ModelId {
                provider_id: config.model.provider_id,
                model_id: config.model.model_id,
            },
        }))
    }

    async fn session_model(
        &self,
        config: &mut dim_agent_runtime::SessionConfig,
        profile: &crate::agents::AgentProfile,
        model: Option<ModelSelection>,
        preferences: ModelPreferenceUpdate,
        startup: Option<crate::provider::StartupInput>,
        scope: Option<&str>,
    ) -> Result<Option<crate::provider::StartupSelection>, RpcError> {
        if !self.index.selects_models() && !preferences.is_empty() {
            return Err(RpcError::invalid(
                "Model preferences require the product provider",
            ));
        }
        if let Some(startup) = startup {
            if preferences.clears_reasoning() || preferences.clears_service_tier() {
                return Err(RpcError::invalid(
                    "Startup preferences accept set values only",
                ));
            }
            if self.config.product_home.is_none() {
                return Err(RpcError::invalid(
                    "Model startup requires the protected-local product entry",
                ));
            }
            let provider = self
                .ctx
                .get::<crate::provider::ProviderService>()
                .ok_or_else(RpcError::reloading)?;
            let target = model.unwrap_or_else(|| {
                profile
                    .model
                    .clone()
                    .map(|model| ModelSelection {
                        provider: Some(model.provider_id),
                        model_id: Some(model.model_id),
                    })
                    .unwrap_or_default()
            });
            let default_preview = scope.is_none()
                && target.provider.is_none()
                && target.model_id.is_none()
                && startup.connection.is_none();
            let admission = provider
                .startup_configuration(
                    target,
                    Path::new(&config.cwd),
                    preferences.values(),
                    startup,
                    scope,
                    None,
                    &self.unloading,
                )
                .await
                .map_err(|error| model_selection_error(error, default_preview))?;
            config.model = admission.model.clone();
            return Ok(Some(admission));
        }
        if self.index.selects_models() {
            let explicit = match model {
                Some(ModelSelection {
                    provider: Some(provider_id),
                    model_id: Some(model_id),
                }) => Some(dim_agent_types::ModelId {
                    provider_id,
                    model_id,
                }),
                None
                | Some(ModelSelection {
                    provider: None,
                    model_id: None,
                }) => None,
                _ => {
                    return Err(RpcError::invalid(
                        "Explicit model requires provider and modelId",
                    ));
                }
            };
            config.model = self
                .model_selection(
                    explicit.or_else(|| profile.model.clone()),
                    Some(PathBuf::from(&config.cwd)),
                    preferences,
                    scope,
                )
                .await?;
        } else if let Some(model) = model {
            config.model = dim_agent_types::ModelSelection {
                provider_id: model
                    .provider
                    .unwrap_or_else(|| config.model.provider_id.clone()),
                model_id: model
                    .model_id
                    .unwrap_or_else(|| config.model.model_id.clone()),
                capability_snapshot: None,
                config: None,
                metadata: None,
            };
        }
        Ok(None)
    }

    async fn model_selection(
        &self,
        explicit: Option<dim_agent_types::ModelId>,
        cwd: Option<PathBuf>,
        preferences: ModelPreferenceUpdate,
        scope: Option<&str>,
    ) -> Result<dim_agent_types::ModelSelection, RpcError> {
        if self.config.product_home.is_some() {
            let provider = self
                .ctx
                .get::<crate::provider::ProviderService>()
                .ok_or_else(RpcError::reloading)?;
            let default_preview = scope.is_none() && explicit.is_none();
            return provider
                .configuration_with_preference_update(
                    explicit,
                    cwd.as_deref(),
                    preferences,
                    scope,
                    &self.unloading,
                )
                .await
                .map_err(|error| model_selection_error(error, default_preview));
        }
        if !preferences.is_empty() {
            return Err(provider_error(
                dim_agent_capabilities::host::HostError::failed(
                    "Model preferences require a catalog with capability declarations; configure the API-key model's generation settings in --model-config",
                ),
            ));
        }
        self.index
            .provider_service()
            .ok_or_else(RpcError::reloading)?
            .resolve(ResolveRequest {
                explicit,
                cwd: cwd.map(|path| path.to_string_lossy().into_owned()),
                reasoning_effort: None,
            })
            .await
            .map_err(port_error)
    }
}

pub(crate) struct RpcPlugin {
    config: Arc<ServerConfig>,
    root: Ctx,
    index: Key<AgentIndex>,
    collaboration: Key<crate::collaboration::Collaboration>,
    hub: Key<ConnectionHub>,
    control: Key<ProcessActivity>,
    loader: Key<rutis_loader::Loader>,
    management: Key<crate::methods::ManagementMethods>,
    callers: Key<Callers>,
}
impl RpcPlugin {
    pub fn new(names: &Names<'_>, config: Arc<ServerConfig>, root: Ctx) -> rutis::Result<Self> {
        Ok(Self {
            config,
            root,
            index: names.key()?,
            collaboration: names.key()?,
            hub: names.key()?,
            control: names.key()?,
            loader: names.key()?,
            management: names.key()?,
            callers: Key::of(),
        })
    }
}
impl DynPlugin for RpcPlugin {
    fn name(&self) -> &str {
        "Rpc"
    }
    fn injects(&self) -> Vec<TypeKey> {
        vec![
            self.index.erase(),
            self.collaboration.erase(),
            self.hub.erase(),
            self.control.erase(),
            self.loader.erase(),
            self.management.erase(),
            self.callers.erase(),
        ]
    }
    fn apply<'a>(&'a self, ctx: &'a Ctx) -> BoxFuture<'a, rutis::Result<Effect>> {
        Box::pin(async move {
            let index = ctx.require_at(&self.index)?;
            let hub = ctx.require_at(&self.hub)?;
            let control = ctx.require_at(&self.control)?;
            let loader = ctx.require_at(&self.loader)?;
            let management = ctx.require_at(&self.management)?;
            let callers = ctx.require_at(&self.callers)?;
            let service = Arc::new(RpcService {
                index,
                ctx: self.root.clone(),
                management,
                loader: (*loader).clone(),
                stopping: ctx.cancellation_token(),
                control,
                config: self.config.clone(),
                callers,
                mcp: self.config.local_execution().then_some(()),
                commands: TaskTracker::new(),
                unloading: CancellationToken::new(),
            });
            let registered = service.clone();
            let handler = hub.clone();
            ctx.effect(move || async move {
                {
                    let mut handler = hub.rpc.write().expect("inbound handler");
                    if handler
                        .as_ref()
                        .is_some_and(|current| Arc::ptr_eq(current, &service))
                    {
                        *handler = None;
                    }
                }
                service.unloading.cancel();
                service.commands.close();
                service.commands.wait().await;
                service.callers.clear();
                Ok(())
            })?;
            handler.register(registered);
            Ok(Effect::Done)
        })
    }
}

fn session_candidate(rpc: &RpcService, method: &str, params: &Value) -> bool {
    dim_agent_capabilities::methods::valid_name(method)
        && !rpc.management.holds(method)
        && params.get("sessionId").is_some()
}

/// Process service `callChannel` for connection-bound notifications and close waiting.
pub struct CallChannel {
    callers: Arc<Callers>,
}

impl CallChannel {
    pub fn new(callers: Arc<Callers>) -> Self {
        Self { callers }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct NotifyRequest {
    pub connection_id: String,
    pub call_id: String,
    pub method: String,
    #[serde(default)]
    pub params: serde_json::Map<String, Value>,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ClosedRequest {
    pub connection_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, thiserror::Error)]
#[serde(tag = "code", rename_all = "snake_case")]
pub enum CallChannelError {
    #[error("{message}")]
    Undeclared { message: String },
    #[error("{message}")]
    Gone { message: String },
    #[error("{message}")]
    TooLarge { message: String },
}

impl CallChannelError {
    fn from_notify(method: &str, connection: &str, error: NotifyError) -> Self {
        match error {
            NotifyError::Undeclared => Self::Undeclared {
                message: format!(
                    "notification {method} is not declared by a namespace the calling row registered"
                ),
            },
            NotifyError::Gone => Self::Gone {
                message: format!("connection {connection} is closed or was not served by this row"),
            },
            NotifyError::TooLarge => Self::TooLarge {
                message: format!("notification {method} exceeds the frame limit"),
            },
        }
    }
}

#[rutis::service]
impl CallChannel {
    /// Sends one notification to the calling row's connection after `request.callId`'s reply.
    pub fn notify(&self, caller: &Ctx, request: NotifyRequest) -> Result<(), CallChannelError> {
        self.callers
            .notify(
                caller.instance(),
                &request.connection_id,
                &request.call_id,
                &request.method,
                request.params,
            )
            .map_err(|error| {
                CallChannelError::from_notify(&request.method, &request.connection_id, error)
            })
    }

    /// Resolves when the connection closes or its admitting RPC load unloads,
    /// or immediately if it is already closed.
    pub async fn closed(&self, caller: &Ctx, request: ClosedRequest) {
        if let Some(closed) = self
            .callers
            .closed(caller.instance(), &request.connection_id)
        {
            closed.await;
        }
    }
}

pub(crate) struct CallChannelPlugin;
impl DynPlugin for CallChannelPlugin {
    fn name(&self) -> &str {
        "CallChannel"
    }
    fn injects(&self) -> Vec<TypeKey> {
        Vec::new()
    }
    fn apply<'a>(&'a self, ctx: &'a Ctx) -> BoxFuture<'a, rutis::Result<Effect>> {
        Box::pin(async move {
            let callers = Arc::new(Callers::default());
            ctx.provide_as::<CallChannel>(Arc::new(CallChannel::new(callers.clone())))?;
            ctx.provide_as::<Callers>(callers)?;
            Ok(Effect::Done)
        })
    }
}
