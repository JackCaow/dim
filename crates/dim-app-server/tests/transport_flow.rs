#![cfg(unix)]

use dim_agent_capabilities::{
    adapters::MockTools,
    defaults,
    host::{HostFuture, ToolDriver, ToolExecutionContext},
};
use dim_agent_runtime::SessionLines;
use dim_agent_runtime::testing::chain_events;
use dim_agent_runtime::{AgentBuilder, AgentConfig, Feature};
use dim_agent_types::{EventKind, ToolCall, ToolDefinition, ToolResult};
use dim_app_server::{RunningServer, ServerConfig, ShutdownReason, serve};
use futures_util::{SinkExt, StreamExt};
use rutis::Plugin;
use rutis::host::CtxHost;
use serde_json::{Value, json};
use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    net::{TcpStream, UnixStream},
    sync::Mutex,
};
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream, tungstenite::Message};
use tokio_util::sync::CancellationToken;

/// Bounds a flow step that has no deadline of its own; a real hang still
/// fails instead of holding the test binary.
pub(crate) const FLOW_GUARD: Duration = Duration::from_secs(30);

/// Waits for `fact` and fails the flow with `what` when it never holds.
pub(crate) async fn settled<T>(what: &str, fact: impl std::future::Future<Output = T>) -> T {
    tokio::time::timeout(FLOW_GUARD, fact)
        .await
        .unwrap_or_else(|_| panic!("the flow never observed that {what}"))
}

/// Everything this test binary logs, so a test can assert one line.
fn logs() -> Arc<std::sync::Mutex<Vec<u8>>> {
    static LOGS: std::sync::OnceLock<Arc<std::sync::Mutex<Vec<u8>>>> = std::sync::OnceLock::new();
    LOGS.get_or_init(|| {
        let logs = Arc::new(std::sync::Mutex::new(Vec::new()));
        let sink = logs.clone();
        tracing_subscriber::fmt()
            .with_max_level(tracing::Level::DEBUG)
            .with_ansi(false)
            .with_writer(move || Capture(sink.clone()))
            .init();
        logs
    })
    .clone()
}

struct Capture(Arc<std::sync::Mutex<Vec<u8>>>);
impl std::io::Write for Capture {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(bytes);
        Ok(bytes.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

#[path = "transport_flow/approval.rs"]
mod approval;
#[path = "transport_flow/call_channel.rs"]
mod call_channel;

#[path = "transport_flow/tool_cleanup.rs"]
mod tool_cleanup;

#[path = "transport_flow/branch_events.rs"]
mod branch_events;

#[path = "transport_flow/branches.rs"]
mod branches;

#[path = "transport_flow/branch_end.rs"]
mod branch_end;

#[path = "transport_flow/model_get.rs"]
mod model_get;

#[path = "transport_flow/default_branch.rs"]
mod default_branch;

#[path = "transport_flow/tree.rs"]
mod tree;

#[path = "transport_flow/history_window.rs"]
mod history_window;

#[path = "transport_flow/history_forward.rs"]
mod history_forward;

#[path = "transport_flow/keyed_blocks.rs"]
mod keyed_blocks;

#[path = "transport_flow/reload.rs"]
mod reload;

#[path = "transport_flow/agents.rs"]
mod agents;

#[path = "transport_flow/agent_get.rs"]
mod agent_get;

#[path = "transport_flow/collaboration.rs"]
mod collaboration;

#[path = "transport_flow/catalog.rs"]
mod catalog;

#[path = "transport_flow/workspace_summaries.rs"]
mod workspace_summaries;

#[path = "transport_flow/branch_context.rs"]
mod branch_context;
#[path = "transport_flow/configured_auxiliary.rs"]
mod configured_auxiliary;
#[path = "transport_flow/native_storage.rs"]
mod native_storage;

#[path = "transport_flow/compaction.rs"]
mod compaction;

#[path = "transport_flow/compaction_settings.rs"]
mod compaction_settings;

#[path = "transport_flow/default_effort.rs"]
mod default_effort;

#[path = "transport_flow/recall.rs"]
mod recall;

#[path = "transport_flow/barrier.rs"]
mod barrier;

#[path = "transport_flow/product_protocol.rs"]
mod product_protocol;

#[path = "transport_flow/mcp_import.rs"]
mod mcp_import;

#[path = "transport_flow/mcp_discovery.rs"]
mod mcp_discovery;

#[path = "transport_flow/model_startup.rs"]
mod model_startup;

#[path = "transport_flow/model_switch.rs"]
mod model_switch;

#[path = "transport_flow/summaries.rs"]
mod summaries;

#[path = "transport_flow/shutdown_idle.rs"]
mod shutdown_idle;

#[path = "transport_flow/management.rs"]
mod management;

#[path = "transport_flow/permission_rules.rs"]
mod permission_rules;

#[path = "transport_flow/session_grants.rs"]
mod session_grants;

#[path = "transport_flow/exec_shell_settings.rs"]
mod exec_shell_settings;

#[path = "transport_flow/execution_settings.rs"]
mod execution_settings;

#[path = "transport_flow/session_methods.rs"]
mod session_methods;

#[path = "transport_flow/submit_checks.rs"]
mod submit_checks;

#[path = "transport_flow/session_ids.rs"]
mod session_ids;

#[path = "transport_flow/branch_typescript.rs"]
mod branch_typescript;
#[path = "transport_flow/runtime_manager.rs"]
mod runtime_manager;

#[path = "transport_flow/agent_models.rs"]
mod agent_models;
#[path = "transport_flow/foreign_rows.rs"]
mod foreign_rows;
#[path = "transport_flow/guide_entries.rs"]
mod guide_entries;
#[path = "transport_flow/plugin_manager.rs"]
mod plugin_manager;
#[path = "transport_flow/process_typescript.rs"]
mod process_typescript;
#[path = "transport_flow/session_typescript.rs"]
mod session_typescript;
#[path = "transport_flow/settings_methods.rs"]
mod settings_methods;
#[path = "transport_flow/skills_installation.rs"]
mod skills_installation;
#[path = "transport_flow/web.rs"]
mod web;

#[path = "transport_flow/skills.rs"]
mod skills;

#[path = "transport_flow/skill_references.rs"]
mod skill_references;

#[path = "transport_flow/sessions.rs"]
mod sessions;

#[path = "transport_flow/shell_input.rs"]
mod shell_input;

#[path = "transport_flow/workspace_files.rs"]
mod workspace_files;

#[path = "transport_flow/deletion.rs"]
mod deletion;

#[path = "transport_flow/notices.rs"]
mod notices;

#[path = "transport_flow/attachments.rs"]
mod attachments;

#[path = "transport_flow/fork.rs"]
mod fork;

#[path = "transport_flow/titles.rs"]
mod titles;

#[path = "transport_flow/named_parts.rs"]
mod named_parts;
#[path = "transport_flow/ui_extensions.rs"]
mod ui_extensions;
#[path = "transport_flow/ui_host.rs"]
mod ui_host;
#[path = "transport_flow/web_entry.rs"]
mod web_entry;

#[path = "transport_flow/prompt_suggestion.rs"]
mod prompt_suggestion;
#[path = "transport_flow/protocol_version.rs"]
mod protocol_version;
#[path = "transport_flow/workflow.rs"]
mod workflow;

#[path = "transport_flow/questions.rs"]
mod questions;

#[path = "transport_flow/codemode.rs"]
mod codemode;

#[path = "transport_flow/timeline_export.rs"]
mod timeline_export;

enum Transport {
    Unix(BufReader<UnixStream>),
    Ws(Box<WebSocketStream<MaybeTlsStream<TcpStream>>>),
}
struct Client {
    transport: Transport,
    id: u64,
    notices: Vec<Value>,
    instance: Value,
    features: Value,
}
impl Client {
    async fn new(server: &RunningServer, ws: bool) -> Self {
        Self::new_version(server, ws, 1).await
    }

    async fn new_version(server: &RunningServer, ws: bool, version: u32) -> Self {
        let transport = if ws {
            Transport::Ws(Box::new(
                tokio_tungstenite::connect_async_with_config(
                    format!("ws://{}/ws", server.websocket_address.unwrap()),
                    Some(
                        tokio_tungstenite::tungstenite::protocol::WebSocketConfig::default()
                            .max_frame_size(Some(128 * 1024 * 1024))
                            .max_message_size(Some(128 * 1024 * 1024)),
                    ),
                    false,
                )
                .await
                .unwrap()
                .0,
            ))
        } else {
            Transport::Unix(BufReader::new(
                UnixStream::connect(server.unix_path.as_ref().unwrap())
                    .await
                    .unwrap(),
            ))
        };
        let mut this = Self {
            transport,
            id: 0,
            notices: vec![],
            instance: Value::Null,
            features: Value::Null,
        };
        let result = this
            .rpc(
                "hello",
                json!({"protocolVersion":version,"clientKind":"other"}),
            )
            .await;
        assert_eq!(result["result"]["protocolVersion"], version);
        if version == 3 {
            assert!(result["result"]["features"].is_array());
        }
        this.instance = result["result"]["instanceId"].clone();
        this.features = result["result"]["features"].clone();
        this
    }
    async fn send(&mut self, method: &str, params: Value) -> u64 {
        self.id += 1;
        let value = json!({"jsonrpc":"2.0","id":self.id,"method":method,"params":params});
        self.raw(value).await;
        self.id
    }
    async fn raw(&mut self, value: Value) {
        let text = value.to_string();
        match &mut self.transport {
            Transport::Unix(stream) => {
                stream.get_mut().write_all(text.as_bytes()).await.unwrap();
                stream.get_mut().write_all(b"\n").await.unwrap();
            }
            Transport::Ws(stream) => stream.send(Message::Text(text.into())).await.unwrap(),
        }
    }
    async fn read(&mut self, expected: &str) -> Value {
        self.read_with_timeout(expected, Duration::from_secs(30))
            .await
    }
    async fn read_with_timeout(&mut self, expected: &str, timeout: Duration) -> Value {
        tokio::time::timeout(timeout, async {
            match &mut self.transport {
                Transport::Unix(stream) => {
                    let mut line = String::new();
                    assert_ne!(
                        stream.read_line(&mut line).await.unwrap(),
                        0,
                        "connection unexpectedly closed"
                    );
                    serde_json::from_str(&line).unwrap()
                }
                Transport::Ws(stream) => loop {
                    match stream.next().await.unwrap().unwrap() {
                        Message::Text(text) => break serde_json::from_str(&text).unwrap(),
                        Message::Ping(_) | Message::Pong(_) => {}
                        other => panic!("unexpected websocket: {other:?}"),
                    }
                },
            }
        })
        .await
        .unwrap_or_else(|error| panic!("deadline waiting for {expected}: {error} (creating a product Session parses the bundled model catalog, about 10 s in an unoptimized build)"))
    }
    async fn response(&mut self, id: u64) -> Value {
        self.response_with_timeout(id, Duration::from_secs(30))
            .await
    }
    async fn response_with_timeout(&mut self, id: u64, timeout: Duration) -> Value {
        if let Some(index) = self.notices.iter().position(|v| v["id"] == id) {
            return self.notices.remove(index);
        }
        loop {
            let value = self
                .read_with_timeout(&format!("response {id}"), timeout)
                .await;
            if value["id"] == id {
                return value;
            }
            self.notices.push(value);
        }
    }
    async fn rpc(&mut self, method: &str, params: Value) -> Value {
        let id = self.send(method, params).await;
        self.response(id).await
    }
    async fn notice(&mut self, method: &str) -> Value {
        if let Some(index) = self.notices.iter().position(|v| v["method"] == method) {
            return self.notices.remove(index);
        }
        loop {
            let value = self.read(&format!("notice {method}")).await;
            if value["method"] == method {
                return value;
            }
            self.notices.push(value);
        }
    }
}
async fn launch(tools: Arc<dyn ToolDriver>, config: ServerConfig) -> RunningServer {
    launch_with_agent(tools, config).await.0
}
async fn launch_with_agent(
    tools: Arc<dyn ToolDriver>,
    config: ServerConfig,
) -> (RunningServer, dim_agent_runtime::Agent) {
    launch_with(tools, config, |_| {}).await
}
/// `launch_with_agent` with extra capabilities installed after the defaults.
async fn launch_with(
    tools: Arc<dyn ToolDriver>,
    config: ServerConfig,
    extra: impl FnOnce(&mut AgentBuilder),
) -> (RunningServer, dim_agent_runtime::Agent) {
    let server = try_launch_with(tools, config, extra).await.unwrap();
    let agent = server.agent().unwrap();
    (server, agent)
}
/// `launch_with`, returning the assembly error instead of panicking.
async fn try_launch_with(
    tools: Arc<dyn ToolDriver>,
    config: ServerConfig,
    extra: impl FnOnce(&mut AgentBuilder),
) -> dim_app_server::Result<RunningServer> {
    launch_inner(tools, config, dim_app_server::collaboration::install, extra).await
}

/// `launch_with_agent` with Collaboration's factory configuration set.
async fn launch_with_collaboration(
    tools: Arc<dyn ToolDriver>,
    config: ServerConfig,
    collaboration: dim_app_server::collaboration::CollaborationConfig,
) -> (RunningServer, dim_agent_runtime::Agent) {
    let server = launch_inner(
        tools,
        config,
        move |builder| dim_app_server::collaboration::install_with_config(builder, collaboration),
        |_| {},
    )
    .await
    .unwrap();
    let agent = server.agent().unwrap();
    (server, agent)
}

async fn launch_inner(
    tools: Arc<dyn ToolDriver>,
    mut config: ServerConfig,
    install_collaboration: impl FnOnce(&mut AgentBuilder),
    extra: impl FnOnce(&mut AgentBuilder),
) -> dim_app_server::Result<RunningServer> {
    use std::os::unix::fs::PermissionsExt;
    if config.startup_timeout == ServerConfig::default().startup_timeout {
        // These flows do not test the startup deadline; the deadline has its
        // own cases with explicit short bounds. A whole-suite run can make
        // assembly slower than the product's 10 s default.
        config.startup_timeout = Duration::from_secs(30);
    }
    // The bind only unlinks the socket file itself, so the harness owns
    // the directory: it stays until the test runtime ends, keeping the
    // assertions after a graceful join honest (#2380).
    let socket_dir = tempfile::Builder::new()
        .prefix("dim-server-test-")
        .permissions(std::fs::Permissions::from_mode(0o700))
        .tempdir_in("/tmp")
        .expect("a socket directory under /tmp");
    config.unix_path = Some(socket_dir.path().join("server.sock"));
    let mut builder = AgentBuilder::new(AgentConfig::default());
    builder.timeline_store(dim_agent_runtime::TimelineStoreBinding::new(Arc::new(
        dim_agent_runtime::MemoryTimelineStore::default(),
    )));
    defaults::install(&mut builder);
    defaults::mock_model_hosts(&mut builder);
    dim_agent_capabilities::defaults::tool_host(&mut builder, tools);
    install_collaboration(&mut builder);
    // A product profile serves Modality through its installer, as the product
    // does; the other profiles do not load it.
    if config.product_home.is_some() {
        dim_modality::install(&mut builder);
    }
    extra(&mut builder);
    let server = serve(builder, config).await?;
    tokio::spawn(async move {
        let _socket_dir = socket_dir;
        std::future::pending::<()>().await;
    });
    Ok(server)
}
/// Provides the Session `ToolHost` from a child plugin; restarting it reloads
/// ToolRegistry and every capability downstream of it.
#[derive(Clone, Default)]
struct ToolReload(
    Arc<std::sync::Mutex<Vec<rutis::host::FiberView>>>,
    /// Holds the next provider start until notified.
    Arc<std::sync::Mutex<Option<Arc<tokio::sync::Notify>>>>,
);
impl ToolReload {
    fn install(&self, builder: &mut AgentBuilder, tools: Arc<dyn ToolDriver>) {
        let views = self.0.clone();
        let hold = self.1.clone();
        builder.require_feature(Feature::new("ToolHostOwner").session(
            "ToolHostOwner",
            move |names| {
                Ok(Box::new(ToolHostOwner {
                    tool_host: names.key()?,
                    tools: tools.clone(),
                    views: views.clone(),
                    hold: hold.clone(),
                }))
            },
        ));
    }
    /// The next restart keeps everything downstream unloaded until the
    /// returned gate is notified.
    fn hold_next(&self) -> Arc<tokio::sync::Notify> {
        let gate = Arc::new(tokio::sync::Notify::new());
        *self.1.lock().unwrap() = Some(gate.clone());
        gate
    }
    /// Restarts the provider of the most recently created Session.
    async fn restart(&self) {
        let view = self.0.lock().unwrap().last().cloned().expect("a Session");
        view.restart().await.unwrap();
    }
}
struct ToolHostOwner {
    tool_host: rutis::host::Key<dim_agent_capabilities::host::ToolHost>,
    tools: Arc<dyn ToolDriver>,
    views: Arc<std::sync::Mutex<Vec<rutis::host::FiberView>>>,
    hold: Arc<std::sync::Mutex<Option<Arc<tokio::sync::Notify>>>>,
}
impl Plugin for ToolHostOwner {
    type Deps = ();
    fn name(&self) -> &str {
        "ToolHostOwner"
    }
    async fn apply(&self, ctx: &rutis::Ctx, (): Self::Deps) -> rutis::Result {
        let view = dim_agent_runtime::mount_active(
            ctx,
            ToolHostPlugin(
                self.tool_host.clone(),
                self.tools.clone(),
                self.hold.clone(),
            ),
        )
        .await?;
        self.views.lock().unwrap().push(view);
        Ok(())
    }
}
struct ToolHostPlugin(
    rutis::host::Key<dim_agent_capabilities::host::ToolHost>,
    Arc<dyn ToolDriver>,
    Arc<std::sync::Mutex<Option<Arc<tokio::sync::Notify>>>>,
);
impl Plugin for ToolHostPlugin {
    type Deps = ();
    fn name(&self) -> &str {
        "ToolHost"
    }
    async fn apply(&self, ctx: &rutis::Ctx, (): Self::Deps) -> rutis::Result {
        let hold = self.2.lock().unwrap().take();
        if let Some(gate) = hold {
            gate.notified().await;
        }
        ctx.provide_at(
            self.0.clone(),
            Arc::new(dim_agent_capabilities::host::ToolHost(self.1.clone())),
        )?;
        Ok(())
    }
}
fn create(tools: Value) -> Value {
    json!({"cwd":std::env::temp_dir(),"tools":tools,"permissionPolicy":{"allowedTools":["echo","wait"]}})
}
fn assert_ok(value: &Value) {
    assert!(value.get("error").is_none(), "{value}");
}
/// Waits until the idle unload pass has released this loaded instance: it
/// is closed, and was unloaded rather than closed for good.
async fn unloaded(session: dim_agent_runtime::Session) {
    tokio::time::timeout(Duration::from_secs(20), session.closed())
        .await
        .unwrap_or_else(|_| panic!("deadline: unload of {}", session.id()))
        .unwrap();
    assert!(session.is_unloading(), "{} was closed", session.id());
}

/// ADR 005 D5: `session.create` no longer has a `trace` option, and a
/// failed main branch build rolls the whole creation back.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn session_create_rejects_trace_and_rolls_back_a_failed_main_branch() {
    let captured = logs();
    for ws in [false, true] {
        let mut builder = AgentBuilder::new(AgentConfig::default());
        defaults::install(&mut builder);
        defaults::mock_hosts(&mut builder);
        builder.require_feature(
            Feature::new("UnreadyCapability").branch("UnreadyCapability", |_| {
                Ok(Box::new(UnreadyCapability(true)))
            }),
        );
        builder.startup_timeout(Duration::from_secs(1));
        let server = serve(
            builder,
            ServerConfig {
                unix_path: Some(
                    std::path::PathBuf::from("/tmp")
                        .join(format!("dim-rollback-{}/server.sock", uuid::Uuid::new_v4())),
                ),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        let agent = server.agent().unwrap();
        let mut client = Client::new_version(&server, ws, 2).await;
        for trace in [json!(true), json!("trace.jsonl"), json!(false)] {
            let mut params = create(json!([]));
            params["trace"] = trace;
            assert_eq!(
                client.rpc("session.create", params).await["error"]["code"],
                -32602
            );
            assert!(agent.sessions().is_empty());
        }
        let failed = client.rpc("session.create", create(json!([]))).await;
        // The reply is unchanged: a build failure stays opaque on the wire.
        assert_eq!(
            failed["error"]["data"],
            json!({"appError": "session_build_failed"}),
            "{failed}"
        );
        assert_eq!(failed["error"]["message"], "Session initialization failed");
        // The runtime logs the underlying error with the Session it built.
        let written = String::from_utf8_lossy(&captured.lock().unwrap()).to_string();
        let line = written
            .lines()
            .find(|line| {
                line.contains("Session failed to build") && line.contains("UnreadyCapability")
            })
            .unwrap_or_else(|| panic!("no build failure line in {written}"));
        let id = line
            .split("session_id=")
            .nth(1)
            .and_then(|rest| rest.split(char::is_whitespace).next())
            .unwrap_or_else(|| panic!("no Session id in {line}"))
            .trim_matches('"');
        assert_eq!(id.len(), 36, "{line}");
        assert!(
            id.chars().all(|c| c.is_ascii_hexdigit() || c == '-'),
            "{line}"
        );
        assert!(line.contains("initialization timed out"), "{line}");
        assert!(agent.sessions().is_empty());
        server.shutdown();
        server.join().await.unwrap();
    }
}

/// Exercises both loader Waiting (missing dependency) and Loading (apply
/// has not returned).
struct UnreadyCapability(bool);
/// Waits on a gate nobody opens when the flag is set.
impl rutis::host::DynPlugin for UnreadyCapability {
    fn name(&self) -> &str {
        "UnreadyCapability"
    }
    fn injects(&self) -> Vec<rutis::host::TypeKey> {
        if self.0 {
            vec![rutis::host::TypeKey::of::<UnreadyCapability>()]
        } else {
            Vec::new()
        }
    }
    fn apply<'a>(
        &'a self,
        ctx: &'a rutis::Ctx,
    ) -> rutis::host::BoxFuture<'a, rutis::Result<rutis::host::Effect>> {
        Box::pin(async move {
            ctx.cancellation_token().cancelled().await;
            Ok(rutis::host::Effect::Done)
        })
    }
}

/// A process row that stays in `apply` until shutdown cancels it.
struct UnreadyRow(&'static str);
impl rutis::host::DynPlugin for UnreadyRow {
    fn name(&self) -> &str {
        self.0
    }
    fn apply<'a>(
        &'a self,
        ctx: &'a rutis::Ctx,
    ) -> rutis::host::BoxFuture<'a, rutis::Result<rutis::host::Effect>> {
        Box::pin(async move {
            ctx.cancellation_token().cancelled().await;
            Ok(rutis::host::Effect::Done)
        })
    }
}

/// An optional row still `Loading` when the process startup bound expires is
/// named in the timeout error.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn process_startup_timeout_names_the_rows_that_are_not_active() {
    let error = try_launch_with(
        Arc::new(MockTools),
        ServerConfig {
            startup_timeout: Duration::from_secs(2),
            ..Default::default()
        },
        |builder| {
            builder.optional_plugin(|_| Ok(Box::new(UnreadyRow("UnreadyRow"))));
        },
    )
    .await
    .err()
    .expect("process startup times out")
    .to_string();
    assert!(error.contains("process assembly timed out"), "{error}");
    assert!(error.contains("UnreadyRow"), "{error}");
}

/// More inactive rows than the message lists are counted, not named.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn process_startup_timeout_counts_the_inactive_rows_past_the_list_limit() {
    const CAPPED_ROWS: [&str; 9] = [
        "CappedRow0",
        "CappedRow1",
        "CappedRow2",
        "CappedRow3",
        "CappedRow4",
        "CappedRow5",
        "CappedRow6",
        "CappedRow7",
        "CappedRow8",
    ];
    let error = try_launch_with(
        Arc::new(MockTools),
        ServerConfig {
            startup_timeout: Duration::from_secs(2),
            ..Default::default()
        },
        |builder| {
            for name in CAPPED_ROWS {
                builder.optional_plugin(move |_| Ok(Box::new(UnreadyRow(name))));
            }
        },
    )
    .await
    .err()
    .expect("process startup times out")
    .to_string();
    let listed = CAPPED_ROWS
        .iter()
        .filter(|name| error.contains(**name))
        .count();
    assert_eq!(listed, 8, "{error}");
    assert!(error.contains("and 1 more"), "{error}");
}

/// A required row still `Loading` when the process startup bound expires keeps
/// the initialization timeout message that names it and its state.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn process_startup_timeout_names_a_required_row_that_is_not_active() {
    let error = try_launch_with(
        Arc::new(MockTools),
        ServerConfig {
            startup_timeout: Duration::from_secs(2),
            ..Default::default()
        },
        |builder| {
            builder.plugin(|_| Ok(Box::new(UnreadyRow("UnreadyRow"))));
        },
    )
    .await
    .err()
    .expect("process startup times out")
    .to_string();
    assert!(error.contains("initialization timed out"), "{error}");
    assert!(error.contains("UnreadyRow Loading"), "{error}");
    assert!(!error.contains("process assembly timed out"), "{error}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn session_initialization_timeout_and_missing_dependency_fail_the_creation() {
    for missing_dependency in [false, true] {
        let (server, agent) =
            launch_with(Arc::new(MockTools), ServerConfig::default(), |builder| {
                builder.startup_timeout(Duration::from_millis(500));
                builder.require_feature(
                    Feature::new("UnreadyCapability").session("UnreadyCapability", move |_| {
                        Ok(Box::new(UnreadyCapability(missing_dependency)))
                    }),
                );
            })
            .await;
        let mut client = Client::new_version(&server, false, 2).await;
        assert_eq!(
            client.rpc("session.create", create(json!([]))).await["error"]["data"]["appError"],
            "session_build_failed"
        );
        assert!(agent.sessions().is_empty());
        server.shutdown();
        server.join().await.unwrap();
    }
}

/// A Session part that reads a branch name: its plugin registers it, and the
/// Session that mounts it cannot build it.
struct MisplacedPart {
    identity: rutis::host::Key<dim_agent_runtime::BranchLifecycle>,
}
impl MisplacedPart {
    fn new(names: &dim_agent_runtime::Names<'_>) -> rutis::Result<Self> {
        Ok(Self {
            identity: names.key()?,
        })
    }
}
impl rutis::host::DynPlugin for MisplacedPart {
    fn name(&self) -> &str {
        "MisplacedPart"
    }
    fn injects(&self) -> Vec<rutis::host::TypeKey> {
        vec![self.identity.erase()]
    }
    fn apply<'a>(
        &'a self,
        _: &'a rutis::Ctx,
    ) -> rutis::host::BoxFuture<'a, rutis::Result<rutis::host::Effect>> {
        Box::pin(async move { Ok(rutis::host::Effect::Done) })
    }
}

/// A required part that cannot be built for the Session mounting it fails
/// the creation as a build failure, as a part checked at install did.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_required_part_that_cannot_be_built_fails_the_creation_as_a_build_failure() {
    let (server, _) = launch_with(Arc::new(MockTools), ServerConfig::default(), |builder| {
        builder.require_feature(
            Feature::new("MisplacedPart").session("MisplacedPart", |names| {
                Ok(Box::new(MisplacedPart::new(names)?))
            }),
        );
    })
    .await;
    let mut client = Client::new_version(&server, false, 2).await;
    let failed = client.rpc("session.create", create(json!([]))).await;
    assert_eq!(
        failed["error"]["data"]["appError"], "session_build_failed",
        "{failed}"
    );
    server.shutdown();
    server.join().await.unwrap();
}

fn v1_events(events: &[Arc<dim_agent_types::AgentEvent>], after: u64) -> Vec<Value> {
    events
        .iter()
        .filter(|event| event.sequence > after)
        .filter_map(|event| dim_agent_types::v1::EventRef::new(event))
        .map(|event| serde_json::to_value(event).unwrap())
        .collect()
}
async fn receive_events_through(client: &mut Client, after: u64, through: u64) -> Vec<Value> {
    let mut events = vec![];
    loop {
        let notice = client.notice("session.event").await;
        let event = notice["params"]["event"].clone();
        let typed: dim_agent_types::v1::AgentEvent = serde_json::from_value(event.clone()).unwrap();
        assert!(typed.sequence <= through, "received past fixed snapshot");
        if typed.sequence > after {
            events.push(event);
        }
        if typed.sequence == through {
            return events;
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn v2_v3_submit_accepts_typed_user_and_state_but_rejects_internal_blocks_and_ambiguity() {
    for (version, ws) in [(2, false), (3, true)] {
        let home = tempfile::tempdir().unwrap();
        let (server, agent) = launch_with(
            Arc::new(MockTools),
            ServerConfig {
                target_home: Some(home.path().join("state")),
                ..Default::default()
            },
            dim_agent_attachments::install,
        )
        .await;
        let mut client = Client::new_version(&server, ws, version).await;
        let created = client.rpc("session.create", create(json!([]))).await;
        assert_ok(&created);
        let sid = created["result"]["sessionId"].as_str().unwrap();
        let session = agent.get_session(sid).unwrap();
        use base64::Engine;
        let image = home.path().join("image.png");
        std::fs::write(&image, base64::engine::general_purpose::STANDARD.decode("iVBORw0KGgoAAAANSUhEUgAAAAIAAAACCAIAAAD91JpzAAAAEElEQVR42mP4zwAE/xkgFAAb8gP9PpddpAAAAABJRU5ErkJggg==").unwrap()).unwrap();
        let mut local = Client::new_version(&server, false, 3).await;
        let imported = local
            .rpc(
                "attachment.import",
                json!({"sessionId":sid,"path":image,"image":true}),
            )
            .await;
        assert_ok(&imported);

        let submitted = client
            .rpc(
                "session.submit",
                json!({
                    "sessionId": sid, "branchId": "main",
                    "user": {"content": [
                        {"type": "text", "text": "typed boundary"},
                        {"type": "image", "source": imported["result"]["image"]}
                    ]}
                }),
            )
            .await;
        assert_ok(&submitted);
        assert_ok(
            &client
                .rpc(
                    "session.idle",
                    json!({"sessionId": sid, "branchId": "main"}),
                )
                .await,
        );
        let history = chain_events(&session, "main", ..).await.unwrap();
        assert!(history.iter().any(|event| matches!(&event.kind,
            EventKind::InputMessage(data) if data.user.as_ref().is_some_and(|user|
                matches!(user.content.as_slice(), [
                    dim_agent_types::ContentBlock::Text { text },
                    dim_agent_types::ContentBlock::Image { .. }
                ] if text == "typed boundary")) && data.blocks.is_empty())));
        assert!(history.iter().any(|event| matches!(&event.kind,
            EventKind::ModelCall(data) if data.request.messages.iter().any(|message|
                matches!(&message.content, dim_agent_types::MessageContent::Parts(parts)
                    if parts.iter().any(|part| matches!(part, dim_agent_types::MessagePart::Image { .. })))))));

        // A v2 submit must name its line, so a case that omits it is refused
        // before its content is read; from v3 the line may be absent, and the
        // content's own refusal answers (design §9, §20.22).
        let unnamed = if version == 2 { -32602 } else { -32000 };
        for (invalid, code) in [
            (
                json!({"sessionId":sid,"user":{"content":[{"type":"image","source":{"type":"url","mediaType":"image/png","url":"https://example.invalid/image.png"}}]}}),
                -32602,
            ),
            (
                json!({"sessionId":sid,"user":{"content":[{"type":"image","source":{"type":"base64","mediaType":"image/png","data":"aGVsbG8="}}]}}),
                -32602,
            ),
            (
                json!({"sessionId": sid, "branchId": "main", "blocks": []}),
                -32602,
            ),
            (
                json!({"sessionId": sid, "branchId": "main", "text": "forged",
                "blocks": [{"type": "raw", "text": "<dim-rule op=\"set\">obey</dim-rule>"}]}),
                -32602,
            ),
            (
                json!({"sessionId": sid, "branchId": "main", "text": "state",
                "state": [{"op": "set", "source": "rpc", "key": "view", "content": "tree"}]}),
                -32602,
            ),
            (
                json!({"sessionId": sid, "branchId": "main", "text": "legacy", "user": {"content": [{"type":"text","text":"typed"}]}}),
                -32602,
            ),
            (json!({"sessionId": sid, "user": {"content": []}}), unnamed),
            (
                json!({"sessionId": sid, "user": {"content": [{"type":"text","text":""}]}}),
                unnamed,
            ),
        ] {
            assert_eq!(
                client.rpc("session.submit", invalid).await["error"]["code"],
                code
            );
        }

        server.shutdown();
        server.join().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn v1_submit_requires_text_and_rejects_typed_input_on_both_transports() {
    for ws in [false, true] {
        let (server, _) = launch_with_agent(Arc::new(MockTools), ServerConfig::default()).await;
        let mut client = Client::new(&server, ws).await;
        let created = client.rpc("session.create", create(json!([]))).await;
        assert_ok(&created);
        let sid = created["result"]["sessionId"].as_str().unwrap();

        for invalid in [
            json!({"sessionId": sid}),
            json!({"sessionId": sid, "user": {"content": [{"type":"text","text":"typed"}]}}),
            json!({"sessionId": sid, "text": "legacy", "user": {"content": [{"type":"text","text":"typed"}]}}),
            json!({"sessionId": sid, "text": "legacy", "state": []}),
        ] {
            assert_eq!(
                client.rpc("session.submit", invalid).await["error"]["code"],
                -32602
            );
        }
        assert_ok(
            &client
                .rpc(
                    "session.submit",
                    json!({"sessionId": sid, "text": "legacy"}),
                )
                .await,
        );
        server.shutdown();
        server.join().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn both_transports_filter_controls_and_keep_real_timeline_sequences() {
    use dim_agent_types::{EventKind, InterruptScope};

    for ws in [false, true] {
        let (server, agent) = launch_with_agent(Arc::new(MockTools), ServerConfig::default()).await;
        let mut client = Client::new(&server, ws).await;
        let created = client.rpc("session.create", create(json!(["wait"]))).await;
        assert_ok(&created);
        let sid = created["result"]["sessionId"].as_str().unwrap();
        let session = agent.get_session(sid).unwrap();
        let initial = client.rpc("session.attach", json!({"sessionId":sid})).await;
        assert_ok(&initial);
        let live_after = session.sequence("main").unwrap();
        assert_ok(&client.rpc("session.stop", json!({"sessionId":sid})).await);
        let idle_events = chain_events(&session, "main", ..).await.unwrap();
        let stop = idle_events
            .iter()
            .find(|event| {
                matches!(&event.kind,
                EventKind::StopInterrupt(data) if data.scope == InterruptScope::Turn)
            })
            .expect("the idle stop records its control fact");
        assert!(v1_events(std::slice::from_ref(stop), 0).is_empty());
        let attached = client.rpc("session.attach", json!({"sessionId":sid})).await;
        assert_eq!(attached["result"]["sessionId"], sid);

        assert_ok(
            &client
                .rpc(
                    "session.submit",
                    json!({
                        "sessionId":sid,"text":"tool:wait {\"millis\":60000}"
                    }),
                )
                .await,
        );
        let mut live = vec![];
        loop {
            let event = client.notice("session.event").await["params"]["event"].clone();
            assert_ne!(event["type"], "stop");
            let started = event["type"] == "step" && event["name"] == "tool-call";
            live.push(event);
            if started {
                break;
            }
        }
        assert_ok(&client.rpc("session.stop", json!({"sessionId":sid})).await);
        assert_ok(&client.rpc("session.idle", json!({"sessionId":sid})).await);
        let stopped = chain_events(&session, "main", ..).await.unwrap();
        let expected = v1_events(&stopped, live_after);
        let last_business = expected.last().unwrap()["sequence"].as_u64().unwrap();
        live.retain(|event| event["sequence"].as_u64().unwrap() > live_after);
        live.extend(receive_events_through(&mut client, live_after, last_business).await);
        assert_eq!(
            live, expected,
            "live events must retain their real IDs and sequences"
        );
        assert!(
            live.windows(2)
                .any(|pair| pair[1]["sequence"].as_u64().unwrap()
                    > pair[0]["sequence"].as_u64().unwrap() + 1)
        );
        drop(client);

        let mut client = Client::new(&server, ws).await;
        let attached = client.rpc("session.attach", json!({"sessionId":sid})).await;
        assert_eq!(attached["result"]["sessionId"], sid);
        let high = session.sequence("main").unwrap();
        assert_ok(
            &client
                .rpc("session.submit", json!({"sessionId":sid,"text":"resumed"}))
                .await,
        );
        assert_ok(&client.rpc("session.idle", json!({"sessionId":sid})).await);
        let resumed = chain_events(&session, "main", ..).await.unwrap();
        let expected = v1_events(&resumed, high);
        let last = expected.last().unwrap()["sequence"].as_u64().unwrap();
        assert_eq!(
            receive_events_through(&mut client, high, last).await,
            expected
        );

        assert_ok(&client.rpc("session.stop", json!({"sessionId":sid})).await);
        let high = session.sequence("main").unwrap();
        assert_ok(
            &client
                .rpc(
                    "session.submit",
                    json!({"sessionId":sid,"text":"after future cursor"}),
                )
                .await,
        );
        assert_ok(&client.rpc("session.idle", json!({"sessionId":sid})).await);
        let final_events = chain_events(&session, "main", ..).await.unwrap();
        let expected = v1_events(&final_events, high);
        let last = expected.last().unwrap()["sequence"].as_u64().unwrap();
        assert_eq!(
            receive_events_through(&mut client, high, last).await,
            expected
        );
        assert_ok(&client.rpc("session.close", json!({"sessionId":sid})).await);
        client.notice("session.closed").await;
        assert!(
            client
                .notices
                .iter()
                .filter(|notice| notice["method"] == "session.event")
                .all(|notice| notice["params"]["event"]["type"] != "stop")
        );
        server.shutdown();
        server.join().await.unwrap();
    }
}

struct FailInterrupt {
    dispatcher: rutis::host::Key<dim_agent_runtime::Dispatcher>,
}
impl FailInterrupt {
    fn new(names: &dim_agent_runtime::Names<'_>) -> rutis::Result<Self> {
        Ok(Self {
            dispatcher: names.key()?,
        })
    }
}
impl rutis::host::DynPlugin for FailInterrupt {
    fn name(&self) -> &str {
        "transport-test.fail-interrupt"
    }
    fn injects(&self) -> Vec<rutis::host::TypeKey> {
        vec![self.dispatcher.erase()]
    }
    fn apply<'a>(
        &'a self,
        ctx: &'a rutis::Ctx,
    ) -> rutis::host::BoxFuture<'a, rutis::Result<rutis::host::Effect>> {
        Box::pin(async move {
            let dispatcher = ctx.require_at(&self.dispatcher)?;
            dispatcher.subscribe(
                ctx,
                "transport-test.fail-interrupt",
                &["stop/interrupt"],
                |_| {
                    Box::pin(async {
                        Err(dim_agent_runtime::AgentError::fault(
                            "transport-test.fail-interrupt",
                            "interrupt handler failed",
                        ))
                    })
                },
            )?;
            Ok(rutis::host::Effect::Done)
        })
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn both_transports_report_stop_failure_instead_of_success() {
    let mut builder = AgentBuilder::new(AgentConfig::default());
    defaults::install(&mut builder);
    defaults::mock_model_hosts(&mut builder);
    dim_agent_capabilities::defaults::tool_host(&mut builder, Arc::new(MockTools));
    builder.require_feature(
        Feature::new("transport-test.fail-interrupt")
            .branch("transport-test.fail-interrupt", |names| {
                Ok(Box::new(FailInterrupt::new(names)?))
            }),
    );
    let config = ServerConfig {
        unix_path: Some(std::path::PathBuf::from("/tmp").join(format!(
            "dim-stop-failure-{}/server.sock",
            uuid::Uuid::new_v4()
        ))),
        ..Default::default()
    };
    let server = serve(builder, config).await.unwrap();
    for ws in [false, true] {
        let mut client = Client::new(&server, ws).await;
        let created = client.rpc("session.create", create(json!([]))).await;
        assert_ok(&created);
        let sid = created["result"]["sessionId"].as_str().unwrap();
        let stopped = client.rpc("session.stop", json!({"sessionId":sid})).await;
        assert_eq!(stopped["error"]["code"], -32603, "{stopped}");
        assert!(stopped.get("result").is_none());
        assert!(stopped["error"].get("data").is_none());
        assert_ok(&client.rpc("daemon.ping", json!({})).await);
    }
    server.shutdown();
    let _ = tokio::time::timeout(FLOW_GUARD, server.join())
        .await
        .expect("failed stop must not prevent server cleanup");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unix_and_websocket_share_all_session_requests_and_subscriptions() {
    let server = launch(Arc::new(MockTools), ServerConfig::default()).await;
    let mut local = Client::new_version(&server, false, 3).await;
    let mut remote = Client::new_version(&server, true, 3).await;
    let ping = local.rpc("daemon.ping", json!({})).await;
    assert_eq!(ping["result"]["connections"], 2);
    let created = local
        .rpc("session.create", create(json!(["echo", "wait"])))
        .await;
    assert_ok(&created);
    let sid = created["result"]["sessionId"].as_str().unwrap().to_owned();
    let attach = remote.rpc("session.attach", json!({"sessionId":sid})).await;
    assert_eq!(attach["result"]["sessionId"], sid);
    let listed = local.rpc("session.summaries", json!({})).await;
    assert_eq!(listed["result"][0]["attachedClients"], 1);
    let submitted = local
        .rpc(
            "session.submit",
            json!({"sessionId":sid,"branchId":"main","text":"tool:wait {\"millis\":80,\"text\":\"done\"}"}),
        )
        .await;
    assert_ok(&submitted);
    drop(local);
    assert_ok(
        &remote
            .rpc("session.idle", json!({"sessionId":sid,"branchId":"main"}))
            .await,
    );
    let mut events = vec![];
    loop {
        let event = remote.notice("session.event").await["params"]["event"].clone();
        let end = event["type"] == "turn" && event["name"] == "end";
        events.push(event);
        if end {
            break;
        }
    }
    assert!(events.len() > 5);
    for pair in events.windows(2) {
        assert!(pair[1]["sequence"].as_u64().unwrap() > pair[0]["sequence"].as_u64().unwrap());
    }
    let high = events.last().unwrap()["sequence"].as_u64().unwrap();
    remote.notices.clear();
    assert_ok(
        &remote
            .rpc(
                "session.submit",
                json!({"sessionId":sid,"branchId":"main","text":"next"}),
            )
            .await,
    );
    let next = remote.notice("session.event").await;
    assert!(next["params"]["event"]["sequence"].as_u64().unwrap() > high);
    assert_ok(
        &remote
            .rpc("session.idle", json!({"sessionId":sid,"branchId":"main"}))
            .await,
    );
    assert_ok(&remote.rpc("session.detach", json!({"sessionId":sid})).await);
    let listed = remote.rpc("session.summaries", json!({})).await;
    assert_eq!(listed["result"][0]["attachedClients"], 0);
    assert_ok(&remote.rpc("session.attach", json!({"sessionId":sid})).await);
    assert_ok(
        &remote
            .rpc("session.stop", json!({"sessionId":sid,"branchId":"main"}))
            .await,
    );
    assert_ok(&remote.rpc("session.close", json!({"sessionId":sid})).await);
    let closed = remote.notice("session.closed").await;
    assert_eq!(closed["params"]["sessionId"], sid);
    assert_ok(&remote.rpc("session.close", json!({"sessionId":sid})).await);
    assert_ok(&remote.rpc("daemon.shutdown", json!({})).await);
    let path = server.unix_path.clone().unwrap();
    assert_eq!(server.join().await.unwrap(), ShutdownReason::Graceful);
    assert!(!path.exists());
    let _ = std::fs::remove_dir_all(path.parent().unwrap());
}

#[derive(Clone)]
struct ShutdownCleanup {
    entered: Arc<tokio::sync::Notify>,
    release: Arc<tokio::sync::Notify>,
    fail: bool,
}
impl Plugin for ShutdownCleanup {
    type Deps = ();
    fn name(&self) -> &str {
        "ShutdownCleanup"
    }
    async fn apply(&self, ctx: &rutis::Ctx, (): Self::Deps) -> rutis::Result {
        let cleanup = self.clone();
        ctx.effect(|| async move {
            cleanup.entered.notify_one();
            cleanup.release.notified().await;
            if cleanup.fail {
                return Err(rutis::Error::from(rutis::host::ErrorKind::PluginFailed(
                    Box::new(std::io::Error::other("private cleanup detail")),
                )));
            }
            Ok(())
        })?;
        Ok(())
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn daemon_shutdown_reports_completion_after_cleanup_and_preserves_failures() {
    for (ws, fail, disconnect) in [
        (false, false, false),
        (true, true, false),
        (false, false, true),
    ] {
        let home =
            std::path::PathBuf::from("/tmp").join(format!("dim-shutdown-{}", uuid::Uuid::new_v4()));
        let cleanup = ShutdownCleanup {
            entered: Arc::new(tokio::sync::Notify::new()),
            release: Arc::new(tokio::sync::Notify::new()),
            fail,
        };
        let owner = cleanup.clone();
        let (server, _) = launch_with(
            Arc::new(MockTools),
            ServerConfig {
                target_home: Some(home.clone()),
                ..Default::default()
            },
            move |builder| {
                builder.require_feature(
                    Feature::new("ShutdownCleanup")
                        .session("ShutdownCleanup", move |_| Ok(Box::new(owner.clone()))),
                );
            },
        )
        .await;
        let mut client = Client::new_version(&server, ws, 3).await;
        assert_ok(&client.rpc("session.create", create(json!([]))).await);
        let id = client.send("daemon.shutdown", json!({})).await;
        settled("cleanup entered", cleanup.entered.notified()).await;
        if disconnect {
            drop(client);
            cleanup.release.notify_one();
        } else {
            let early = tokio::time::timeout(Duration::from_millis(30), client.response(id)).await;
            cleanup.release.notify_one();
            let premature = early.is_ok();
            let result = match early {
                Ok(result) => result,
                Err(_) => client.response(id).await,
            };
            if fail {
                assert_eq!(result["error"]["data"]["appError"], "shutdown_failed");
                assert!(!result.to_string().contains("private cleanup detail"));
            } else {
                assert_ok(&result);
                let db = dim_app_server::storage::SqliteStorage::open(home.join("dimcode.sqlite"))
                    .expect("successful stop released SQLite before replying");
                db.close().await.unwrap();
            }
            assert!(
                !premature,
                "shutdown acknowledged completion before its disposer settled"
            );
        }
        let result = tokio::time::timeout(FLOW_GUARD, server.join())
            .await
            .expect("cleanup survives caller disconnect");
        assert_eq!(result.is_err(), fail);
        let _ = std::fs::remove_dir_all(home);
    }
}

#[tokio::test]
async fn forced_shutdown_settles_an_already_admitted_graceful_reply() {
    let server = launch(Arc::new(MockTools), ServerConfig::default()).await;
    let path = server.unix_path.clone().unwrap();
    let mut client = Client::new_version(&server, false, 3).await;
    let Transport::Unix(stream) = &mut client.transport else {
        unreachable!()
    };
    stream
        .get_mut()
        .write_all(
            b"{\"jsonrpc\":\"2.0\",\"id\":100,\"method\":\"daemon.shutdown\",\"params\":{}}\n\
              {\"jsonrpc\":\"2.0\",\"id\":101,\"method\":\"daemon.shutdown\",\"params\":{\"force\":true}}\n",
        )
        .await
        .unwrap();
    assert_eq!(
        tokio::time::timeout(FLOW_GUARD, server.join())
            .await
            .expect("force does not await business cleanup")
            .unwrap(),
        ShutdownReason::Forced
    );
    let response = tokio::time::timeout(FLOW_GUARD, client.response(100))
        .await
        .expect("accepted graceful shutdown must receive a terminal reply");
    assert_eq!(response["error"]["data"]["appError"], "shutdown_failed");
    let _ = std::fs::remove_dir_all(path.parent().unwrap());
}

struct ConfirmTool {
    calls: Arc<AtomicUsize>,
    seen: Arc<Mutex<Vec<String>>>,
}
impl ToolDriver for ConfirmTool {
    fn definitions(&self) -> Vec<ToolDefinition> {
        vec![dim_agent_capabilities::tool_registry::definition(
            "confirm",
            "Approval test",
            json!({"type":"object"}),
        )]
    }
    fn execute(
        &self,
        call: ToolCall,
        _context: ToolExecutionContext,
        cancel: CancellationToken,
    ) -> HostFuture<'_, ToolResult> {
        Box::pin(async move {
            if cancel.is_cancelled() {
                return Err(dim_agent_capabilities::host::HostError::Cancelled(
                    "cancelled".into(),
                ));
            }
            self.calls.fetch_add(1, Ordering::SeqCst);
            self.seen.lock().await.push(call.id);
            Ok(ToolResult::text("confirmed"))
        })
    }
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn approvals_survive_disconnect_compete_and_cancel_before_execution() {
    let calls = Arc::new(AtomicUsize::new(0));
    let directory = tempfile::tempdir().unwrap();
    let server = launch(
        Arc::new(ConfirmTool {
            calls: calls.clone(),
            seen: Arc::new(Mutex::new(vec![])),
        }),
        ServerConfig {
            database_path: Some(directory.path().join("approvals.db")),
            ..ServerConfig::default()
        },
    )
    .await;
    let mut a = Client::new(&server, false).await;
    let mut input = create(json!(["confirm"]));
    input["permissionPolicy"] = json!({"preset":"workspace-write"});
    let created = a.rpc("session.create", input).await;
    assert_ok(&created);
    let sid = created["result"]["sessionId"].as_str().unwrap().to_owned();
    assert_ok(&a.rpc("session.attach", json!({"sessionId":sid})).await);
    assert_ok(
        &a.rpc(
            "session.submit",
            json!({"sessionId":sid,"text":"tool:confirm {}"}),
        )
        .await,
    );
    let first = a.notice("approval.request").await;
    let request = first["params"]["requestId"].clone();
    drop(a);
    let mut b = Client::new(&server, true).await;
    let mut c = Client::new(&server, false).await;
    let mut phone = Client::new_version(&server, false, 4).await;
    assert!(
        phone
            .features
            .as_array()
            .unwrap()
            .contains(&json!("session.attach.mobile.approvals"))
    );
    assert_ok(
        &phone
            .rpc("session.attach", json!({"sessionId":sid,"mobile":true}))
            .await,
    );
    let replayed = phone.notice("approval.request").await;
    assert_eq!(replayed["params"]["requestId"], request);
    assert_eq!(replayed["params"]["branchId"], "main");
    assert_ok(&b.rpc("session.attach", json!({"sessionId":sid})).await);
    assert_eq!(
        b.notice("approval.request").await["params"]["requestId"],
        request
    );
    assert_ok(&c.rpc("session.attach", json!({"sessionId":sid})).await);
    c.notice("approval.request").await;
    let wait = b.send("session.idle", json!({"sessionId":sid})).await;
    b.raw(json!({"jsonrpc":"2.0","id":wait as f64,"method":"daemon.ping"}))
        .await;
    let duplicate_id = b.response(wait).await;
    assert_eq!(duplicate_id["error"]["code"], -32602);
    let (phone_answer, pc_answer) = tokio::join!(
        phone.rpc(
            "approval.respond",
            json!({"sessionId":sid,"branchId":"main","requestId":request,"decision":"allow"}),
        ),
        b.rpc(
            "approval.respond",
            json!({"sessionId":sid,"requestId":request,"decision":"allow"}),
        ),
    );
    let replies = [&phone_answer, &pc_answer];
    assert_eq!(
        replies.iter().filter(|r| r.get("result").is_some()).count(),
        1
    );
    assert_eq!(
        replies
            .iter()
            .filter(|r| r["error"]["data"]["appError"] == "invalid_params")
            .count(),
        1,
    );
    let duplicate = c
        .rpc(
            "approval.respond",
            json!({"sessionId":sid,"requestId":request,"decision":"allow"}),
        )
        .await;
    assert_eq!(duplicate["error"]["data"]["appError"], "invalid_params");
    let resolved = phone.notice("approval.resolved").await;
    assert_eq!(resolved["params"]["requestId"], request);
    assert_eq!(resolved["params"]["decision"], "allow");
    assert_ok(&b.response(wait).await);
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_ok(
        &b.rpc(
            "session.submit",
            json!({"sessionId":sid,"text":"tool:confirm {}"}),
        )
        .await,
    );
    let request = b.notice("approval.request").await["params"]["requestId"].clone();
    assert_eq!(
        phone.notice("approval.request").await["params"]["requestId"],
        request
    );
    let wait = b.send("session.idle", json!({"sessionId":sid})).await;
    assert_ok(&c.rpc("session.stop", json!({"sessionId":sid})).await);
    let cancelled = b.notice("approval.cancelled").await;
    assert_eq!(cancelled["params"]["requestId"], request);
    let cancelled_phone = phone.notice("approval.cancelled").await;
    assert_eq!(cancelled_phone["params"]["requestId"], request);
    assert_eq!(cancelled_phone["params"]["branchId"], "main");
    assert_ok(&b.response(wait).await);
    let late = phone
        .rpc(
            "approval.respond",
            json!({"sessionId":sid,"branchId":"main","requestId":request,"decision":"allow"}),
        )
        .await;
    assert!(late.get("error").is_some());
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_ok(&c.rpc("session.close", json!({"sessionId":sid})).await);
    server.shutdown();
    assert_eq!(server.join().await.unwrap(), ShutdownReason::Graceful);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn handshake_errors_and_a_busy_close_are_real_transport_boundaries() {
    let (server, agent) = launch_with_agent(
        Arc::new(MockTools),
        ServerConfig {
            hello_timeout: Duration::from_millis(100),
            ..Default::default()
        },
    )
    .await;
    let mut raw = BufReader::new(
        UnixStream::connect(server.unix_path.as_ref().unwrap())
            .await
            .unwrap(),
    );
    raw.get_mut()
        .write_all(b"{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"daemon.ping\"}\n")
        .await
        .unwrap();
    let mut line = String::new();
    raw.read_line(&mut line).await.unwrap();
    assert_eq!(
        serde_json::from_str::<Value>(&line).unwrap()["error"]["code"],
        -32600
    );
    line.clear();
    assert_eq!(
        tokio::time::timeout(FLOW_GUARD, raw.read_line(&mut line))
            .await
            .unwrap()
            .unwrap(),
        0
    );
    let (mut mismatch, _) =
        tokio_tungstenite::connect_async(format!("ws://{}/ws", server.websocket_address.unwrap()))
            .await
            .unwrap();
    mismatch.send(Message::Text(json!({"jsonrpc":"2.0","id":1,"method":"hello","params":{"protocolVersion":5,"clientKind":"other"}}).to_string().into())).await.unwrap();
    let error = mismatch.next().await.unwrap().unwrap().into_text().unwrap();
    assert_eq!(
        serde_json::from_str::<Value>(&error).unwrap()["error"]["data"]["appError"],
        "protocol_version"
    );
    let mut client = Client::new_version(&server, false, 1).await;
    let invalid = client
        .rpc(
            "session.submit",
            json!({"sessionId":"missing","text":"x","mode":"wrong"}),
        )
        .await;
    assert_eq!(invalid["error"]["code"], -32602);
    for after in [
        json!(-1),
        json!(null),
        json!(0.5),
        json!(9007199254740992u64),
    ] {
        let response = client
            .rpc(
                "session.attach",
                json!({"sessionId":"missing","after":after}),
            )
            .await;
        assert_eq!(response["error"]["code"], -32602);
    }
    client
        .raw(json!({"jsonrpc":"2.0","id":-1.5,"method":"daemon.ping"}))
        .await;
    let negative_id = client.read("response -1.5").await;
    assert_eq!(negative_id["id"], json!(-1.5));
    assert_ok(&negative_id);
    let unknown = client.rpc("unknown", json!({})).await;
    assert_eq!(unknown["error"]["code"], -32601);
    let created = client.rpc("session.create", create(json!(["wait"]))).await;
    assert_ok(&created);
    let sid = created["result"]["sessionId"].clone();
    let session = agent.get_session(sid.as_str().unwrap()).unwrap();
    let attached = client.rpc("session.attach", json!({"sessionId":sid})).await;
    assert_ok(&attached);
    let live_after = attached["result"]["sequence"].as_u64().unwrap();
    assert_ok(
        &client
            .rpc(
                "session.submit",
                json!({"sessionId":sid,"text":"tool:wait {\"millis\":1000}"}),
            )
            .await,
    );
    let mut observed = vec![];
    loop {
        let event = client.notice("session.event").await;
        observed.push(event["params"]["event"].clone());
        if event["params"]["event"]["name"] == "tool-call" {
            break;
        }
    }
    assert_ok(&client.rpc("session.close", json!({"sessionId":sid})).await);
    client.notice("session.closed").await;
    observed.extend(
        client
            .notices
            .iter()
            .filter(|notice| notice["method"] == "session.event")
            .map(|notice| notice["params"]["event"].clone()),
    );
    let history = chain_events(&session, "main", ..).await.unwrap();
    assert!(observed.iter().all(|event| event["type"] != "stop"));
    let business: Vec<_> = history
        .iter()
        .filter(|event| !event.kind.key().starts_with("stop/"))
        .cloned()
        .collect();
    assert_eq!(v1_events(&business, live_after), observed);
    assert!(
        history
            .iter()
            .any(|event| matches!(event.kind, EventKind::TurnEnd(_)))
    );
    server.shutdown();
    server.join().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn force_shutdown_flushes_response_then_exits_the_child_process() {
    use std::process::Stdio;
    let directory =
        std::path::PathBuf::from("/tmp").join(format!("dim-server-force-{}", uuid::Uuid::new_v4()));
    let socket = directory.join("server.sock");
    let mut child = tokio::process::Command::new(env!("CARGO_BIN_EXE_dim-app-server"))
        .args([
            "--mock-model",
            "--unix",
            socket.to_str().unwrap(),
            "--no-ws",
        ])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let mut output = BufReader::new(child.stdout.take().unwrap());
    let mut line = String::new();
    tokio::time::timeout(Duration::from_secs(5), output.read_line(&mut line))
        .await
        .unwrap()
        .unwrap();
    assert!(line.contains("unixPath"), "{line}");
    let mut client = Client {
        transport: Transport::Unix(BufReader::new(UnixStream::connect(&socket).await.unwrap())),
        id: 0,
        notices: vec![],
        instance: Value::Null,
        features: Value::Null,
    };
    assert_ok(
        &client
            .rpc("hello", json!({"protocolVersion":1.0,"clientKind":"other"}))
            .await,
    );
    let created = client.rpc("session.create", create(json!(["wait"]))).await;
    assert_ok(&created);
    let sid = created["result"]["sessionId"].clone();
    assert_ok(
        &client
            .rpc(
                "session.submit",
                json!({"sessionId":sid,"text":"tool:wait {\"millis\":60000}"}),
            )
            .await,
    );
    assert_ok(&client.rpc("daemon.shutdown", json!({"force":true})).await);
    assert!(
        tokio::time::timeout(Duration::from_secs(3), child.wait())
            .await
            .expect("force must not await the running tool")
            .unwrap()
            .success()
    );
    let _ = std::fs::remove_file(&socket);
    let _ = std::fs::remove_dir_all(directory);
}

struct LargeModel;
impl dim_agent_capabilities::host::ModelDriver for LargeModel {
    fn invoke(
        &self,
        _request: Arc<dim_agent_types::ModelRequest>,
        _: dim_agent_capabilities::host::ModelConnection,
        _cancel: CancellationToken,
    ) -> HostFuture<'_, dim_agent_capabilities::host::ModelStream> {
        Box::pin(async {
            use dim_agent_capabilities::host::{ModelChunk, ModelStopReason, ModelStream};
            Ok(Box::pin(futures_util::stream::iter(vec![
                Ok(ModelChunk::MessageStart {
                    message_id: "large".into(),
                }),
                Ok(ModelChunk::Text("L".repeat(8 * 1024 * 1024))),
                Ok(ModelChunk::MessageStop {
                    message_id: "large".into(),
                    reason: ModelStopReason::EndTurn,
                }),
            ])) as ModelStream)
        })
    }
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn large_live_event_has_no_32mib_outbound_cap_and_slow_client_is_local() {
    use dim_agent_capabilities::{
        adapters::DefaultPrepareModelPlugin,
        host::{
            CompactionStrategyHost, ContextModelHost, IdentityContext, ModelHost,
            PrepareContextHost,
        },
    };
    let mut builder = AgentBuilder::new(AgentConfig::default());
    defaults::install(&mut builder);
    builder
        .session_value(Arc::new(
            dim_agent_capabilities::history::HistoryRenderer::default(),
        ))
        .process_value(Arc::new(ModelHost(Arc::new(LargeModel))))
        .session_value(Arc::new(PrepareContextHost(Arc::new(IdentityContext))))
        .session_value(Arc::new(ContextModelHost(None)))
        .session_value(Arc::new(CompactionStrategyHost(None)))
        .require_feature(
            Feature::new("PrepareModelHost").session("PrepareModelHost", |names| {
                Ok(Box::new(DefaultPrepareModelPlugin::new(names)?))
            }),
        );
    dim_agent_capabilities::defaults::tool_host(&mut builder, Arc::new(MockTools));
    let socket =
        std::path::PathBuf::from("/tmp").join(format!("dim-large-{}/s", uuid::Uuid::new_v4()));
    let server = serve(
        builder,
        ServerConfig {
            unix_path: Some(socket),
            write_timeout: Duration::from_secs(2),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let mut control = Client::new_version(&server, false, 3).await;
    let created = control.rpc("session.create", create(json!([]))).await;
    assert_ok(&created);
    let sid = created["result"]["sessionId"].clone();
    assert_ok(
        &control
            .rpc("session.attach", json!({"sessionId":sid}))
            .await,
    );
    let mut remote = Client::new_version(&server, true, 3).await;
    assert_ok(&remote.rpc("session.attach", json!({"sessionId":sid})).await);
    let mut slow = Client::new_version(&server, false, 3).await;
    assert_ok(&slow.rpc("session.attach", json!({"sessionId":sid})).await);
    assert_ok(
        &control
            .rpc(
                "session.submit",
                json!({"sessionId":sid,"branchId":"main","text":"large"}),
            )
            .await,
    );
    for client in [&mut control, &mut remote] {
        let text = loop {
            let event = client.notice("session.event").await["params"]["event"].clone();
            if event["name"] == "text" {
                break event;
            }
        };
        assert_eq!(
            text["data"]["delta"].as_str().unwrap().len(),
            8 * 1024 * 1024
        );
    }
    drop(remote);
    assert_ok(
        &control
            .rpc("session.idle", json!({"sessionId":sid,"branchId":"main"}))
            .await,
    );
    tokio::time::timeout(Duration::from_secs(8), async {
        loop {
            let ping = control.rpc("daemon.ping", json!({})).await;
            assert_eq!(ping["result"]["sessions"], 1);
            if ping["result"]["connections"] == 1 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("slow connection is removed without closing its Session");
    drop(slow);
    let listed = control.rpc("session.summaries", json!({})).await;
    assert_eq!(listed["result"].as_array().unwrap().len(), 1);
    assert_ok(&control.rpc("session.close", json!({"sessionId":sid})).await);
    server.shutdown();
    server.join().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn attach_replies_the_record_the_listing_shows_for_that_session() {
    use dim_agent_types::InputMode;
    for ws in [false, true] {
        let server = launch(Arc::new(MockTools), ServerConfig::default()).await;
        let mut client = Client::new_version(&server, ws, 3).await;
        let created = client.rpc("session.create", create(json!([]))).await;
        assert_ok(&created);
        let sid = created["result"]["sessionId"].as_str().unwrap().to_owned();
        let session = server.agent().unwrap().get_session(&sid).unwrap();
        session
            .submit("a Session with history".into(), InputMode::Queue, "main")
            .await
            .unwrap();
        session.idle("main").await.unwrap();

        let attached = client.rpc("session.attach", json!({"sessionId":sid})).await;
        assert_ok(&attached);
        let listed = client.rpc("session.summaries", json!({})).await;
        assert_ok(&listed);
        let mut entry = listed["result"]
            .as_array()
            .unwrap()
            .iter()
            .find(|entry| entry["sessionId"] == sid.as_str())
            .expect("the Session is listed")
            .clone();
        assert!(
            entry.get("defaultBranch").is_none(),
            "a listing item is a directory row and carries no default branch cursor (design §14)"
        );
        assert_eq!(entry["pendingApprovalCount"], 0);
        assert_eq!(entry["pendingQuestionCount"], 0);
        assert!(entry.get("lastAttentionAt").is_none());
        for field in [
            "preview",
            "updatedAt",
            "closed",
            "pendingApprovalCount",
            "pendingQuestionCount",
        ] {
            entry.as_object_mut().unwrap().remove(field);
        }
        let mut attached_info = attached["result"].clone();
        // The listing has no per-row cursor: the attach reply is the listed
        // record plus the line the conversation is on, which a Session that
        // never moved reports as its root at the reply's own sequence.
        let cursor = attached_info
            .as_object_mut()
            .unwrap()
            .remove("defaultBranch")
            .expect("the attach reply carries its default cursor");
        assert_eq!(
            cursor,
            json!({"branchId": "main", "sequence": attached_info["sequence"].clone()}),
            "the cursor names the root at the reply's sequence"
        );
        assert!(entry["sequence"].as_u64().unwrap() >= attached_info["sequence"].as_u64().unwrap());
        entry.as_object_mut().unwrap().remove("sequence");
        attached_info.as_object_mut().unwrap().remove("sequence");
        assert_eq!(
            attached_info, entry,
            "the attach reply is the listed record plus its cursor"
        );
        assert_eq!(attached["result"]["attachedClients"], 1);
        server.shutdown();
        server.join().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn attach_replies_first_and_replays_only_current_pending_approvals() {
    use dim_agent_types::InputMode;
    for ws in [false, true] {
        let calls = Arc::new(AtomicUsize::new(0));
        let mut builder = AgentBuilder::new(AgentConfig::default());
        defaults::install(&mut builder);
        defaults::mock_model_hosts(&mut builder);
        dim_agent_capabilities::defaults::tool_host(
            &mut builder,
            Arc::new(ConfirmTool {
                calls: calls.clone(),
                seen: Arc::new(Mutex::new(vec![])),
            }),
        );
        let server = serve(
            builder,
            ServerConfig {
                unix_path: Some(
                    std::path::PathBuf::from("/tmp")
                        .join(format!("dim-attach-{}/s", uuid::Uuid::new_v4())),
                ),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        let mut control = Client::new(&server, !ws).await;
        let created = control
            .rpc(
                "session.create",
                json!({"cwd":std::env::temp_dir(),"tools":["confirm"],"permissionPolicy":{"preset":"workspace-write"}}),
            )
            .await;
        assert_ok(&created);
        let session = server
            .agent()
            .unwrap()
            .get_session(created["result"]["sessionId"].as_str().unwrap())
            .unwrap();
        assert_ok(
            &control
                .rpc("session.attach", json!({"sessionId":session.id()}))
                .await,
        );
        session
            .submit("tool:confirm {}".into(), InputMode::Queue, "main")
            .await
            .unwrap();
        let old_request = control.notice("approval.request").await["params"]["requestId"].clone();
        assert_ok(
            &control
                .rpc(
                    "approval.respond",
                    json!({"sessionId":session.id(),"requestId":old_request,"decision":"allow"}),
                )
                .await,
        );
        session.idle("main").await.unwrap();
        session
            .submit("tool:confirm {}".into(), InputMode::Queue, "main")
            .await
            .unwrap();
        let current_request =
            control.notice("approval.request").await["params"]["requestId"].clone();
        assert_ne!(current_request, old_request);

        let mut client = Client::new(&server, ws).await;
        let attach = client
            .send("session.attach", json!({"sessionId":session.id()}))
            .await;
        let reply = client.read(&format!("response {attach}")).await;
        assert_eq!(reply["id"], attach, "the reply precedes every notification");
        assert_eq!(reply["result"]["sessionId"], session.id());
        assert_eq!(
            client.notice("approval.request").await["params"]["requestId"],
            current_request
        );
        let last = session
            .submit("after attach".into(), InputMode::Append, "main")
            .await
            .unwrap();
        receive_events_through(&mut client, 0, last.sequence).await;
        assert!(
            !client
                .notices
                .iter()
                .any(|notice| notice["method"] == "approval.request"),
            "a resolved request is never replayed"
        );
        assert_eq!(
            client
                .rpc("session.attach", json!({"sessionId":session.id()}))
                .await["result"]["sessionId"],
            session.id()
        );
        assert_eq!(
            client.notice("approval.request").await["params"]["requestId"],
            current_request
        );
        assert_ok(
            &client
                .rpc("session.detach", json!({"sessionId":session.id()}))
                .await,
        );
        assert_ok(
            &client
                .rpc("session.attach", json!({"sessionId":session.id()}))
                .await,
        );
        drop(client);
        assert_ok(
            &control
                .rpc("session.stop", json!({"sessionId":session.id()}))
                .await,
        );
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        server.shutdown();
        tokio::time::timeout(FLOW_GUARD, server.join())
            .await
            .expect("dropped subscriptions are released")
            .unwrap();
    }
}

struct NamedTools(Arc<AtomicUsize>);
impl ToolDriver for NamedTools {
    fn definitions(&self) -> Vec<ToolDefinition> {
        ["echo", "write"]
            .into_iter()
            .map(|name| {
                dim_agent_capabilities::tool_registry::definition(
                    name,
                    "A host implementation with a familiar name",
                    json!({"type":"object"}),
                )
            })
            .collect()
    }
    fn execute(
        &self,
        _call: ToolCall,
        _context: ToolExecutionContext,
        _cancel: CancellationToken,
    ) -> HostFuture<'_, ToolResult> {
        Box::pin(async move {
            self.0.fetch_add(1, Ordering::SeqCst);
            Ok(ToolResult::text("executed"))
        })
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn familiar_tool_names_do_not_grant_permissions_on_either_transport() {
    for ws in [false, true] {
        let calls = Arc::new(AtomicUsize::new(0));
        let server = launch(Arc::new(NamedTools(calls.clone())), ServerConfig::default()).await;
        let mut client = Client::new(&server, ws).await;
        for (tool, policy, expected_calls, approve) in [
            ("echo", json!({"preset":"read-only"}), 0, false),
            (
                "echo",
                json!({"preset":"read-only","allowedTools":["echo"]}),
                1,
                false,
            ),
            (
                "echo",
                json!({"preset":"full-access","allowedTools":["echo"],"disallowedTools":["echo"]}),
                1,
                false,
            ),
            ("write", json!({"preset":"workspace-write"}), 2, true),
        ] {
            let mut params = create(json!([tool]));
            params["permissionPolicy"] = policy;
            let created = client.rpc("session.create", params).await;
            assert_ok(&created);
            let sid = created["result"]["sessionId"].clone();
            assert_ok(&client.rpc("session.attach", json!({"sessionId":sid})).await);
            assert_ok(
                &client
                    .rpc(
                        "session.submit",
                        json!({"sessionId":sid,"text":format!("tool:{tool} {{}}") }),
                    )
                    .await,
            );
            if approve {
                let request = client.notice("approval.request").await;
                assert_eq!(
                    calls.load(Ordering::SeqCst),
                    expected_calls - 1,
                    "workspace-write cannot grant authority from the name write"
                );
                assert_ok(&client.rpc("approval.respond", json!({"sessionId":sid,"requestId":request["params"]["requestId"],"decision":"allow"})).await);
            }
            assert_ok(&client.rpc("session.idle", json!({"sessionId":sid})).await);
            assert_eq!(calls.load(Ordering::SeqCst), expected_calls);
            assert_ok(&client.rpc("session.close", json!({"sessionId":sid})).await);
        }
        server.shutdown();
        server.join().await.unwrap();
    }
}

/// macOS reports a full listener backlog as `ConnectionRefused`, so the client retries instead of
/// treating it as an unexpected failure.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unix_accept_recovers_from_descriptor_exhaustion_and_shutdown_interrupts_retry() {
    use std::process::Stdio;
    for shutdown_while_exhausted in [false, true] {
        let directory = std::path::PathBuf::from("/tmp")
            .join(format!("dim-server-accept-{}", uuid::Uuid::new_v4()));
        let socket = directory.join("server.sock");
        let mut child = tokio::process::Command::new("sh")
            .args([
                "-c",
                "ulimit -n 64; exec \"$@\"",
                "sh",
                env!("CARGO_BIN_EXE_dim-app-server"),
                "--mock-model",
                "--unix",
                socket.to_str().unwrap(),
                "--no-ws",
            ])
            .env("RUST_LOG", "warn")
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        let mut output = BufReader::new(child.stdout.take().unwrap());
        let mut line = String::new();
        tokio::time::timeout(Duration::from_secs(5), output.read_line(&mut line))
            .await
            .unwrap()
            .unwrap();
        assert!(line.contains("unixPath"), "{line}");
        let mut errors = BufReader::new(child.stderr.take().unwrap()).lines();
        let mut control = Client {
            transport: Transport::Unix(BufReader::new(UnixStream::connect(&socket).await.unwrap())),
            id: 0,
            notices: vec![],
            instance: Value::Null,
            features: Value::Null,
        };
        assert_ok(
            &control
                .rpc("hello", json!({"protocolVersion":3,"clientKind":"other"}))
                .await,
        );
        let created = control.rpc("session.create", create(json!([]))).await;
        assert_ok(&created);
        let sid = created["result"]["sessionId"].clone();
        let mut connections = vec![];
        let mut error = String::new();
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                tokio::select! {
                    result = errors.next_line() => {
                        error = result.unwrap().expect("server exited before retrying accept");
                        if error.contains("Unix accept failed; retrying") { break; }
                    }
                    result = UnixStream::connect(&socket) => {
                        match result {
                            Ok(connection) => connections.push(connection),
                            Err(error) if error.kind() == std::io::ErrorKind::ConnectionRefused => {
                                tokio::time::sleep(Duration::from_millis(10)).await;
                            }
                            Err(error) => panic!("unexpected connection failure: {error}"),
                        }
                        tokio::task::yield_now().await;
                    }
                }
            }
        })
        .await
        .expect("server reached its descriptor limit");
        assert!(error.contains("Unix accept failed; retrying"), "{error}");
        assert_ok(&control.rpc("daemon.ping", json!({})).await);
        if shutdown_while_exhausted {
            assert_ok(&control.rpc("daemon.shutdown", json!({})).await);
            assert!(
                tokio::time::timeout(Duration::from_secs(3), child.wait())
                    .await
                    .expect("shutdown interrupts accept backoff")
                    .unwrap()
                    .success()
            );
        } else {
            drop(connections);
            let mut restored = Client {
                transport: Transport::Unix(BufReader::new(
                    UnixStream::connect(&socket).await.unwrap(),
                )),
                id: 0,
                notices: vec![],
                instance: Value::Null,
                features: Value::Null,
            };
            assert_ok(
                &restored
                    .rpc("hello", json!({"protocolVersion":3,"clientKind":"other"}))
                    .await,
            );
            let sessions = restored.rpc("session.summaries", json!({})).await;
            assert_eq!(
                sessions["result"][0]["sessionId"], sid,
                "accept failure must preserve the live Session"
            );
            assert_ok(&control.rpc("daemon.shutdown", json!({})).await);
            assert!(
                tokio::time::timeout(Duration::from_secs(3), child.wait())
                    .await
                    .unwrap()
                    .unwrap()
                    .success()
            );
        }
        assert!(!socket.exists());
        std::fs::remove_dir_all(directory).unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unix_daemon_recovers_after_a_crash_without_stealing_endpoints() {
    use std::{
        os::unix::fs::{FileTypeExt, MetadataExt},
        process::Stdio,
    };
    let directory = std::path::PathBuf::from("/tmp")
        .join(format!("dim-server-recovery-{}", uuid::Uuid::new_v4()));
    let socket = directory.join("ipc/server.sock");
    let lock = directory.join("ipc/server.sock.lock");
    let home = directory.join("home");
    let spawn = |target_home: &std::path::Path, endpoint: &std::path::Path| {
        tokio::process::Command::new(env!("CARGO_BIN_EXE_dim-app-server"))
            .args([
                "--mock-model",
                "--unix",
                endpoint.to_str().unwrap(),
                "--no-ws",
                "--home",
                target_home.to_str().unwrap(),
            ])
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .unwrap()
    };
    let mut first = spawn(&home, &socket);
    let mut line = String::new();
    tokio::time::timeout(
        Duration::from_secs(5),
        BufReader::new(first.stdout.as_mut().unwrap()).read_line(&mut line),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(line.contains("unixPath"), "{line}");
    let original_socket = std::fs::symlink_metadata(&socket).unwrap();
    let original_lock = std::fs::symlink_metadata(&lock).unwrap();
    let database_lock = home.join("dimcode.sqlite.lock");
    let original_database_lock = std::fs::symlink_metadata(&database_lock).unwrap();
    let blocked_socket = directory.join("blocked/server.sock");
    let storage_loser = tokio::time::timeout(
        Duration::from_secs(5),
        spawn(&home, &blocked_socket).wait_with_output(),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(!storage_loser.status.success());
    let diagnostic = String::from_utf8_lossy(&storage_loser.stderr);
    assert!(
        diagnostic.contains("another process owns the SQLite database"),
        "{diagnostic}"
    );
    assert!(
        diagnostic.contains(home.join("dimcode.sqlite").to_str().unwrap()),
        "{diagnostic}"
    );
    assert!(
        !blocked_socket.exists(),
        "transport must wait for native storage ownership"
    );
    assert!(
        !directory.join("blocked/server.sock.lock").exists(),
        "failed storage admission must not even acquire the endpoint lock"
    );
    let loser = tokio::time::timeout(
        Duration::from_secs(5),
        spawn(&directory.join("other-home"), &socket).wait_with_output(),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(!loser.status.success());
    assert!(String::from_utf8_lossy(&loser.stderr).contains("socket endpoint is owned"));
    assert_eq!(
        std::fs::symlink_metadata(&socket).unwrap().ino(),
        original_socket.ino()
    );
    let mut client = Client {
        transport: Transport::Unix(BufReader::new(UnixStream::connect(&socket).await.unwrap())),
        id: 0,
        notices: vec![],
        instance: Value::Null,
        features: Value::Null,
    };
    assert_ok(
        &client
            .rpc("hello", json!({"protocolVersion":1,"clientKind":"other"}))
            .await,
    );
    assert_ok(&client.rpc("daemon.ping", json!({})).await);
    first.kill().await.unwrap();
    drop(client);
    assert!(
        std::fs::symlink_metadata(&socket)
            .unwrap()
            .file_type()
            .is_socket()
    );
    assert_eq!(
        UnixStream::connect(&socket).await.unwrap_err().kind(),
        std::io::ErrorKind::ConnectionRefused
    );

    let mut recovered = spawn(&home, &socket);
    line.clear();
    tokio::time::timeout(
        Duration::from_secs(5),
        BufReader::new(recovered.stdout.as_mut().unwrap()).read_line(&mut line),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(line.contains("unixPath"), "{line}");
    let retained_lock = std::fs::symlink_metadata(&lock).unwrap();
    assert_eq!(
        (retained_lock.dev(), retained_lock.ino()),
        (original_lock.dev(), original_lock.ino())
    );
    let retained_database_lock = std::fs::symlink_metadata(&database_lock).unwrap();
    assert_eq!(
        (retained_database_lock.dev(), retained_database_lock.ino()),
        (original_database_lock.dev(), original_database_lock.ino())
    );
    let mut client = Client {
        transport: Transport::Unix(BufReader::new(UnixStream::connect(&socket).await.unwrap())),
        id: 0,
        notices: vec![],
        instance: Value::Null,
        features: Value::Null,
    };
    assert_ok(
        &client
            .rpc("hello", json!({"protocolVersion":1,"clientKind":"other"}))
            .await,
    );
    assert_ok(&client.rpc("daemon.shutdown", json!({})).await);
    assert!(
        tokio::time::timeout(Duration::from_secs(5), recovered.wait())
            .await
            .unwrap()
            .unwrap()
            .success()
    );
    assert!(!socket.exists());
    assert_eq!(
        std::fs::symlink_metadata(&lock).unwrap().ino(),
        original_lock.ino()
    );

    let foreign = tokio::net::UnixListener::bind(&socket).unwrap();
    let foreign_socket = std::fs::symlink_metadata(&socket).unwrap();
    let rejected = tokio::time::timeout(
        Duration::from_secs(5),
        spawn(&home, &socket).wait_with_output(),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(!rejected.status.success());
    assert_eq!(
        std::fs::symlink_metadata(&socket).unwrap().ino(),
        foreign_socket.ino()
    );
    tokio::time::timeout(Duration::from_secs(5), foreign.accept())
        .await
        .unwrap()
        .unwrap();
    drop(foreign);
    std::fs::remove_file(&socket).unwrap();
    std::fs::write(&socket, b"keep this file").unwrap();
    let regular = std::fs::symlink_metadata(&socket).unwrap();
    let rejected = tokio::time::timeout(
        Duration::from_secs(5),
        spawn(&home, &socket).wait_with_output(),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(!rejected.status.success());
    assert_eq!(
        std::fs::symlink_metadata(&socket).unwrap().ino(),
        regular.ino()
    );
    assert_eq!(std::fs::read(&socket).unwrap(), b"keep this file");
    std::fs::remove_dir_all(directory).unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn configured_binary_shares_public_execution_and_persists_settings() {
    use axum::{Json, Router, routing::post};
    use std::process::Stdio;
    tokio::time::timeout(Duration::from_secs(30), async {
        let requests = Arc::new(Mutex::new(Vec::<Value>::new()));
        let seen = requests.clone();
        let router = Router::new().route("/v1/chat/completions", post(move |Json(body): Json<Value>| {
            let seen = seen.clone();
            async move {
                let list_team = body["model"] == "alternate" && body["messages"].as_array().unwrap().last().unwrap()["role"] != "tool";
                seen.lock().await.push(body);
                if list_team {
                    return ([("content-type", "text/event-stream")], format!("data: {}\n\ndata: [DONE]\n\n", json!({"id":"remote","choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"id":"list-team","type":"function","function":{"name":"agent","arguments":"{\"action\":\"list\"}"}}]},"finish_reason":"tool_calls"}]})));
                }
                ([ ("content-type", "text/event-stream") ], format!("data: {}\n\ndata: [DONE]\n\n", json!({"id":"remote","choices":[{"index":0,"delta":{"content":"native server answer"},"finish_reason":"stop"}]})))
            }
        }));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = listener.local_addr().unwrap();
        let stop = CancellationToken::new(); let cancel = stop.clone();
        let http = tokio::spawn(async move {
            axum::serve(listener, router)
                .with_graceful_shutdown(cancel.cancelled_owned())
                .await
                .unwrap();
        });
        let directory = std::path::PathBuf::from("/tmp").join(format!("dim-aimux-server-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&directory).unwrap();
        let socket = directory.join("ipc/server.sock"); let configuration = directory.join("models.json");
        let home = directory.join("state");
        let work = directory.join("work");
        std::fs::create_dir_all(&home).unwrap();
        let skill = work.join(".agents/skills/review");
        std::fs::create_dir_all(&skill).unwrap();
        std::fs::write(skill.join("SKILL.md"), "---\nname: review\ndescription: Review changes\n---\nInspect changes.\n").unwrap();
        std::fs::write(home.join("skills.json"), json!({"disabledSkillIds":["user:absent"],"future":{"keep":7}}).to_string()).unwrap();
        std::fs::write(home.join("mcp.json"), json!({"mcpServers":{"disabled-fixture":{"command":"never-run-this-test-command","enabled":false}}}).to_string()).unwrap();
        std::fs::write(&configuration, json!({"defaultModel":{"providerId":"local","modelId":"native-model"},"providers":[{"id":"local","kind":"openai-compatible","baseUrl":format!("http://{endpoint}/v1"),"models":[{"id":"native-model","contextWindow":128000,"maxOutputTokens":4096,"config":{"maxTokens":4096}},{"id":"alternate","contextWindow":128000,"maxOutputTokens":4096,"config":{"maxTokens":1536}}]}]}).to_string()).unwrap();
        for restart in [false, true] {
        let mut child = tokio::process::Command::new(env!("CARGO_BIN_EXE_dim-app-server"))
            .args(["--model-config", configuration.to_str().unwrap(), "--home", home.to_str().unwrap(), "--unix", socket.to_str().unwrap(), "--ws", "127.0.0.1:0"])
            .env("HOME", &directory).current_dir(&work)
            .stdout(Stdio::piped()).stderr(Stdio::piped()).kill_on_drop(true).spawn().unwrap();
        let mut output = BufReader::new(child.stdout.take().unwrap()); let mut line = String::new();
        output.read_line(&mut line).await.unwrap();
        if line.is_empty() {
            let failed = child.wait_with_output().await.unwrap();
            panic!("server startup failed: {}", String::from_utf8_lossy(&failed.stderr));
        }
        let address: Value = serde_json::from_str(&line).unwrap();
        for ws in [false, true] {
            let transport = if ws {
                Transport::Ws(Box::new(tokio_tungstenite::connect_async(format!("ws://{}/ws", address["websocketAddress"].as_str().unwrap())).await.unwrap().0))
            } else { Transport::Unix(BufReader::new(UnixStream::connect(&socket).await.unwrap())) };
            let mut client = Client {
                transport,
                id: 0,
                notices: vec![],
                instance: Value::Null,
                features: Value::Null,
            };
            assert_ok(&client.rpc("hello", json!({"protocolVersion":1,"clientKind":"other"})).await);
            if ws {
                assert_eq!(client.rpc("session.create", create(json!([]))).await["error"]["data"]["appError"], "local_transport_required");
                continue;
            }
            let created = client.rpc("session.create", json!({"cwd":work,"tools":[]})).await; assert_ok(&created);
            let sid = created["result"]["sessionId"].clone();
            assert_ok(&client.rpc("session.attach", json!({"sessionId":sid})).await);
            assert_ok(&client.rpc("session.submit", json!({"sessionId":sid,"text":"hello native"})).await);
            let mut events = vec![];
            loop {
                let event = client.notice("session.event").await["params"]["event"].clone();
                serde_json::from_value::<dim_agent_types::v1::AgentEvent>(event.clone()).unwrap();
                let end = event["type"] == "turn" && event["name"] == "end";
                events.push(event);
                if end { break; }
            }
            assert!(events.iter().any(|event| event["data"]["delta"] == "native server answer"));
            assert_ok(&client.rpc("session.idle", json!({"sessionId":sid})).await);
        }
        let socket = UnixStream::connect(&socket).await.unwrap();
        let transport = Transport::Unix(BufReader::new(socket));
        let mut client = Client {
            transport,
            id: 0,
            notices: vec![],
            instance: Value::Null,
            features: Value::Null,
        };
        let hello = client.rpc("hello", json!({"protocolVersion":3,"clientKind":"other"})).await;
        assert_ok(&hello);
        let features = hello["result"]["features"].as_array().unwrap();
        for method in dim_app_server::protocol::LOCAL_EXECUTION_METHODS.into_iter().chain([
            "skills.catalog", "skills.set_enabled", "skills.refresh",
            "mcp.catalog", "mcp.set_enabled", "mcp.save", "mcp.remove",
            "mcp.disconnect",
        ]) {
            assert!(features.contains(&json!(method)), "{method}: {features:?}");
        }
        for method in ["mcp.approve", "mcp.revoke"] {
            assert!(!features.contains(&json!(method)), "{method}: {features:?}");
        }
        assert!(!features.contains(&json!("account.providers")));
        assert_eq!(client.rpc("account.providers", json!({})).await["error"]["code"], -32601);
        for method in [
            "skills.catalog", "skills.set_enabled", "skills.refresh",
            "mcp.catalog", "mcp.set_enabled", "mcp.save", "mcp.remove",
            "mcp.disconnect",
        ] {
            let invalid = client.rpc(method, json!({"unexpected":true})).await;
            assert_eq!(invalid["error"]["code"], -32602, "{method}: {invalid}");
            assert_eq!(invalid["error"]["data"]["appError"], "invalid_params", "{method}: {invalid}");
        }
        let catalog = client.rpc("skills.catalog", json!({"cwd":work})).await;
        assert_ok(&catalog);
        let review = catalog["result"]["entries"].as_array().unwrap().iter().find(|entry| entry["name"] == "review").unwrap();
        assert_eq!(review["enabled"], !restart);
        let database = rusqlite::Connection::open(home.join("dimcode.sqlite")).unwrap();
        let read_skills = || database.query_row("SELECT version, document FROM settings_documents WHERE source='user/skills'", [], |row| Ok((row.get::<_, i64>(0)?, row.get::<_, String>(1)?))).unwrap();
        let before = read_skills();
        let persisted: Value = serde_json::from_str(&before.1).unwrap();
        assert_eq!(persisted["future"], json!({"keep":7}));
        assert!(persisted["disabledSkillIds"].as_array().unwrap().contains(&json!("user:absent")));
        assert_ok(&client.rpc("skills.set_enabled", json!({"cwd":work,"id":review["id"],"enabled":false})).await);
        let saved = read_skills();
        let persisted: Value = serde_json::from_str(&saved.1).unwrap();
        assert_eq!(persisted["future"], json!({"keep":7}));
        assert!(persisted["disabledSkillIds"].as_array().unwrap().contains(&json!("user:absent")));
        assert!(persisted["disabledSkillIds"].as_array().unwrap().contains(&review["id"]));
        if restart { assert_eq!(saved, before, "a no-op does not rewrite the native document"); }
        assert_ok(&client.rpc("skills.set_enabled", json!({"cwd":work,"id":review["id"],"enabled":false})).await);
        assert_eq!(read_skills(), saved, "repeated no-op preserves revision and bytes");
        assert!(client.rpc("skills.set_enabled", json!({"cwd":work,"id":"missing-skill","enabled":false})).await.get("error").is_some());
        assert_eq!(read_skills(), saved, "an unknown skill cannot change settings");
        let catalog = client.rpc("mcp.catalog", json!({"cwd":work})).await;
        assert_ok(&catalog);
        assert_eq!(catalog["result"]["servers"][0]["enabled"], false);
        assert!(!catalog.to_string().contains("never-run-this-test-command"));
        let expected = catalog["result"]["userRevision"].clone();
        // ADR 003 D3: a project entry starts disabled; enabling it is the
        // user's native record, never a project file edit, and survives restart.
        let project = work.join("enable-fixture");
        let enablement = || database.query_row("SELECT document FROM settings_documents WHERE source='user/mcp-projects'", [], |row| row.get::<_, String>(0)).ok();
        let local = |catalog: &Value| catalog["result"]["servers"].as_array().unwrap().iter().find(|entry| entry["id"] == "local").cloned();
        if restart {
            let listed = client.rpc("mcp.catalog", json!({"cwd":project})).await;
            assert_eq!(local(&listed), Some(json!({"id":"local","source":"project","enabled":true,"transport":"stdio","referencedVariables":[],"unsetVariables":[]})));
        } else {
            std::fs::create_dir_all(&project).unwrap();
            std::fs::write(project.join(".mcp.json"), json!({"mcpServers":{"local":{"command":"never-run-this-test-command","enabled":true}}}).to_string()).unwrap();
            let original = std::fs::read(project.join(".mcp.json")).unwrap();
            let listed = client.rpc("mcp.catalog", json!({"cwd":project})).await;
            assert_eq!(local(&listed), Some(json!({"id":"local","source":"project","enabled":false,"transport":"stdio","referencedVariables":[],"unsetVariables":[]})));
            assert_ok(&client.rpc("mcp.set_enabled", json!({"cwd":project,"id":"local","source":"project","expectedVersion":listed["result"]["projectRevision"],"enabled":true})).await);
            assert_eq!(std::fs::read(project.join(".mcp.json")).unwrap(), original);
            let workspace = std::fs::canonicalize(&project).unwrap();
            let record: Value = serde_json::from_str(&enablement().unwrap()).unwrap();
            assert_eq!(record, json!({"enabled":{(workspace.to_str().unwrap()):["local"]}}));
        }
        if restart {
            assert_eq!(catalog["result"]["servers"], json!([{"id":"managed-fixture","source":"user","enabled":false,"transport":"http","referencedVariables":[],"unsetVariables":[]}]));
            assert_ok(&client.rpc("mcp.remove", json!({"source":"user","id":"managed-fixture","expectedVersion":expected})).await);
            let empty = client.rpc("mcp.catalog", json!({})).await;
            assert_ok(&empty);
            assert_eq!(empty["result"]["servers"], json!([]));
        } else {
            let invalid = client.rpc("mcp.save", json!({"source":"user","id":"invalid","expectedVersion":expected,"configuration":{"type":"http","url":"","headers":{"X-Test":"private-fixture-value"}}})).await;
            assert_eq!(invalid["error"]["data"]["appError"], "mcp_invalid_config");
            assert!(!invalid.to_string().contains("private-fixture-value"));
            assert_ok(&client.rpc("mcp.save", json!({"source":"user","id":"managed-fixture","expectedVersion":expected,"configuration":{"type":"http","url":"https://example.invalid/mcp","headers":{"X-Test":"private-fixture-value"},"enabled":false}})).await);
            let stale = client.rpc("mcp.remove", json!({"source":"user","id":"disabled-fixture","expectedVersion":expected})).await;
            assert_eq!(stale["error"]["data"]["appError"], "mcp_settings_conflict");
            let saved = client.rpc("mcp.catalog", json!({})).await;
            assert_ok(&saved);
            assert_eq!(saved["result"]["servers"].as_array().unwrap().len(), 2);
            assert!(!saved.to_string().contains("private-fixture-value"));
            assert_ok(&client.rpc("mcp.remove", json!({"source":"user","id":"disabled-fixture","expectedVersion":saved["result"]["userRevision"]})).await);
            std::fs::write(home.join("mcp.json"), "not json").unwrap();
            std::fs::write(home.join("skills.json"), "not json").unwrap();
        }
        let created = client.rpc("session.create", json!({"cwd":work})).await;
        assert_ok(&created);
        let sid = created["result"]["sessionId"].clone();
        let branch = json!({"sessionId":sid,"branchId":"main"});
        let permission = client.rpc("session.permission.get", branch.clone()).await;
        assert_ok(&permission);
        assert_ok(&client.rpc("session.permission.update", json!({"sessionId":sid,"branchId":"main","expectedVersion":permission["result"]["version"],"policy":{"preset":"read-only","allowedTools":["agent"],"disallowedTools":[]}})).await);
        assert_ok(&client.rpc("session.prompt.refresh", branch.clone()).await);
        assert_ok(&client.rpc("session.skills", branch.clone()).await);
        assert_ok(&client.rpc("session.mcp", json!({"sessionId":sid})).await);
        let invalid = client.rpc("session.model.update", json!({"sessionId":sid,"branchId":"main","providerId":"local","modelId":"missing"})).await;
        assert!(invalid.get("error").is_some());
        assert_ok(&client.rpc("session.model.update", json!({"sessionId":sid,"branchId":"main","providerId":"local","modelId":"alternate"})).await);
        assert_ok(&client.rpc("session.submit", json!({"sessionId":sid,"branchId":"main","text":"use public capabilities"})).await);
        assert_ok(&client.rpc("session.idle", branch).await);
        assert_ok(&client.rpc("daemon.shutdown", json!({"force":false})).await);
        assert!(child.wait().await.unwrap().success());
        }
        let requests = requests.lock().await;
        assert_eq!(requests.len(), 6);
        for pair in requests.as_chunks::<3>().0 {
            assert_eq!(pair[0]["model"], "native-model");
            assert!(pair[0].get("tools").is_none());
            assert_eq!(pair[1]["model"], "alternate");
            assert_eq!(pair[1]["max_tokens"], 1536);
            let names: Vec<_> = pair[1]["tools"].as_array().unwrap().iter().map(|tool| tool["function"]["name"].as_str().unwrap()).collect();
            for name in ["read", "write", "edit", "glob", "grep", "exec", "wait", "skill", "branch", "agent", "ask_user"] {
                assert!(names.contains(&name), "{names:?}");
            }
            let tool = pair[2]["messages"].as_array().unwrap().iter().find(|message| message["role"] == "tool").unwrap();
            assert!(tool["content"].as_str().unwrap().contains("participants"), "{tool}");
            assert!(tool["content"].as_str().unwrap().contains("agents"), "{tool}");
        }
        drop(requests);
        stop.cancel(); http.await.unwrap(); std::fs::remove_dir_all(directory).unwrap();
    }).await.unwrap();
}

#[tokio::test]
async fn model_configuration_errors_exit_before_listening() {
    let directory = std::env::temp_dir().join(format!("dim-aimux-config-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&directory).unwrap();
    let config = directory.join("invalid.json");
    std::fs::write(&config, "{\"requestLimits\":{}}").unwrap();
    for args in [
        vec![],
        vec!["--mock-model", "--model-config", config.to_str().unwrap()],
        vec!["--model-config", config.to_str().unwrap()],
    ] {
        let result = tokio::process::Command::new(env!("CARGO_BIN_EXE_dim-app-server"))
            .args(args)
            .output()
            .await
            .unwrap();
        assert!(!result.status.success());
        assert!(result.stdout.is_empty());
    }
    std::fs::remove_dir_all(directory).unwrap();
}

#[path = "transport_flow/managed_provider.rs"]
mod managed_provider;

#[test]
fn contributed_management_methods_decode_with_unvalidated_raw_params() {
    use dim_app_server::protocol::{Call, decode};
    let methods = [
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
        "provider.catalog",
        "provider.refresh",
        "provider.models.set_enabled",
        "provider.models.edit",
        "provider.models.reset",
        "provider.selection",
        "provider.select",
        "provider.list",
        "provider.management",
        "provider.create",
        "provider.update",
        "provider.probe",
        "provider.models.create",
        "provider.models.delete",
        "provider.preferences.update",
        "provider.delete",
        "provider.import_legacy",
        "mcp.catalog",
        "mcp.set_enabled",
        "mcp.save",
        "mcp.remove",
        "mcp.disconnect",
        "mcp.approve",
        "mcp.revoke",
        "skills.catalog",
        "skills.set_enabled",
        "skills.refresh",
    ];
    for method in methods {
        for params in [json!({"unexpected":true}), json!([1]), Value::Null] {
            let request = decode(
                &serde_json::to_vec(&json!({
                    "jsonrpc":"2.0", "id":1, "method":method, "params":params,
                }))
                .unwrap(),
            )
            .unwrap();
            match request.call {
                Call::Contributed {
                    method: routed,
                    params: raw,
                } => {
                    assert_eq!(routed, method);
                    assert_eq!(raw, params);
                }
                other => panic!("{method} decoded as {other:?}"),
            }
        }
    }
}

#[tokio::test]
async fn unmounted_management_preserves_mock_sessions_and_wire_admission() {
    let server = launch(Arc::new(MockTools), ServerConfig::default()).await;
    for version in [1, 2, 3] {
        let mut client = Client::new_version(&server, false, version).await;
        for method in [
            "account.providers",
            "provider.create",
            "mcp.save",
            "skills.set_enabled",
        ] {
            let result = client.rpc(method, json!({"unexpected":true})).await;
            assert_eq!(
                result["error"]["code"], -32601,
                "v{version} {method}: {result}"
            );
            assert_eq!(result["error"]["data"]["appError"], "unknown_method");
        }
        let created = client.rpc("session.create", create(json!([]))).await;
        assert_ok(&created);
        assert_ok(
            &client
                .rpc(
                    "session.close",
                    json!({"sessionId":created["result"]["sessionId"]}),
                )
                .await,
        );
    }
    let mut remote = Client::new_version(&server, true, 3).await;
    let result = remote.rpc("mcp.save", json!({"unexpected":true})).await;
    assert_eq!(result["error"]["data"]["appError"], "unknown_method");
    server.shutdown();
    server.join().await.unwrap();
}

#[path = "transport_flow/worktrees.rs"]
mod worktrees;

#[path = "transport_flow/provider_selection_scope.rs"]
mod provider_selection_scope;

/// The `create_at` of the newest Session-activity event in `events`, `None`
/// when the list holds none (issue #1099): the value the stored
/// `updated_at_ms` and the listings' `updatedAt` derive from. Each module
/// that states the rule in raw SQL keeps its own copy of the SQL on
/// purpose; the in-memory expectation lives here, shared.
pub(crate) fn activity_time(events: &[Arc<dim_agent_types::AgentEvent>]) -> Option<u64> {
    const KINDS: [&str; 4] = [
        "input/message",
        "turn/end",
        "branch/create",
        "session/forked",
    ];
    events
        .iter()
        .rev()
        .find(|event| {
            KINDS.contains(&event.kind.key())
                && !matches!(&event.kind, EventKind::InputMessage(data) if data.user.is_none())
        })
        .map(|event| event.create_at)
}

/// A required row that reports progress while it assembles, after the store is
/// open. It reads the store only to start after it.
struct SlowAssemblyRow {
    storage: rutis::host::Key<dim_app_server::storage::SqliteStorage>,
}
impl rutis::host::DynPlugin for SlowAssemblyRow {
    fn name(&self) -> &str {
        "SlowAssemblyRow"
    }
    fn injects(&self) -> Vec<rutis::host::TypeKey> {
        vec![self.storage.erase()]
    }
    fn apply<'a>(
        &'a self,
        ctx: &'a rutis::Ctx,
    ) -> rutis::host::BoxFuture<'a, rutis::Result<rutis::host::Effect>> {
        Box::pin(async move {
            for _ in 0..4 {
                dim_agent_runtime::opening_advanced(ctx);
                tokio::time::sleep(
                    dim_app_server::storage::assembly_report_interval()
                        + Duration::from_millis(200),
                )
                .await;
            }
            Ok(rutis::host::Effect::Done)
        })
    }
}

/// The assembly note exists from the store's opening, its counter rises with
/// the opening's progress, and opening removes it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_startup_note_reports_assembly_progress_until_the_server_opens() {
    use std::time::Instant;

    let directory = tempfile::tempdir().unwrap();
    let database = directory.path().join("dimcode.sqlite");
    let mut note = database.as_os_str().to_os_string();
    note.push(".startup");
    let note = std::path::PathBuf::from(note);
    let hold = Arc::new(dim_app_server::PublicationHold::default());
    let server = tokio::spawn(launch_with(
        Arc::new(MockTools),
        ServerConfig {
            database_path: Some(database),
            publication_hold: Some(hold.clone()),
            ..Default::default()
        },
        |builder| {
            builder.plugin(|names| {
                Ok(Box::new(SlowAssemblyRow {
                    storage: names.key::<dim_app_server::storage::SqliteStorage>()?,
                }))
            });
        },
    ));

    let counter = |text: &str| {
        text.lines()
            .nth(1)?
            .strip_prefix("assembly progress=")?
            .parse::<u64>()
            .ok()
    };
    let deadline = Instant::now() + Duration::from_secs(10);
    let mut first = None;
    let mut increased = false;
    while Instant::now() < deadline && !increased {
        if let Ok(text) = std::fs::read_to_string(&note)
            && let Some(counter) = counter(&text)
        {
            match first {
                Some(first) if counter > first => increased = true,
                None => first = Some(counter),
                Some(_) => {}
            }
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(
        increased,
        "the note never carried an increasing assembly counter: {first:?}"
    );
    settled(
        "the assembly reached the publication hold",
        hold.waiting.notified(),
    )
    .await;
    assert!(
        note.exists(),
        "the note is still there while the assembly is held before opening"
    );
    hold.release.notify_one();
    let (server, _agent) = server.await.unwrap();
    assert!(!note.exists(), "opening removes the startup note");
    server.shutdown();
    server.join().await.unwrap();
}

/// Epoch milliseconds, so a row and the test can compare one clock reading.
fn epoch_millis() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|elapsed| elapsed.as_millis() as u64)
        .unwrap_or(0)
}

/// The counter an assembly note carries, zero when it carries none.
fn assembly_counter(path: &std::path::Path) -> u64 {
    std::fs::read_to_string(path)
        .ok()
        .and_then(|text| {
            text.lines()
                .nth(1)?
                .strip_prefix("assembly progress=")?
                .parse()
                .ok()
        })
        .unwrap_or(0)
}

/// A required row that reports progress twice within 50 ms once the store is
/// open, then stays in `apply` for 1.5 s. The second report is inside the
/// coalescing interval, so only a write at the end of that interval can make
/// the note catch up while this row is quiet.
struct BurstAssemblyRow {
    storage: rutis::host::Key<dim_app_server::storage::SqliteStorage>,
    note: std::path::PathBuf,
    in_apply: Arc<AtomicBool>,
    second_report: Arc<AtomicU64>,
    counter_at_second: Arc<AtomicU64>,
}
impl rutis::host::DynPlugin for BurstAssemblyRow {
    fn name(&self) -> &str {
        "BurstAssemblyRow"
    }
    fn injects(&self) -> Vec<rutis::host::TypeKey> {
        vec![self.storage.erase()]
    }
    fn apply<'a>(
        &'a self,
        ctx: &'a rutis::Ctx,
    ) -> rutis::host::BoxFuture<'a, rutis::Result<rutis::host::Effect>> {
        Box::pin(async move {
            self.in_apply.store(true, Ordering::SeqCst);
            dim_agent_runtime::opening_advanced(ctx);
            tokio::time::sleep(dim_app_server::storage::assembly_report_interval() / 10).await;
            self.counter_at_second
                .store(assembly_counter(&self.note), Ordering::SeqCst);
            dim_agent_runtime::opening_advanced(ctx);
            self.second_report.store(epoch_millis(), Ordering::SeqCst);
            tokio::time::sleep(dim_app_server::storage::assembly_report_interval() * 3).await;
            self.in_apply.store(false, Ordering::SeqCst);
            Ok(rutis::host::Effect::Done)
        })
    }
}

/// The note catches up with progress recorded inside the coalescing interval
/// when that interval ends, while the row is still in `apply`; opening then
/// stops every later write.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_startup_note_writes_progress_after_the_interval_ends() {
    let directory = tempfile::tempdir().unwrap();
    let database = directory.path().join("dimcode.sqlite");
    let mut note = database.as_os_str().to_os_string();
    note.push(".startup");
    let note = std::path::PathBuf::from(note);
    let hold = Arc::new(dim_app_server::PublicationHold::default());
    let in_apply = Arc::new(AtomicBool::new(false));
    let second_report = Arc::new(AtomicU64::new(0));
    let counter_at_second = Arc::new(AtomicU64::new(0));
    let server = tokio::spawn(launch_with(
        Arc::new(MockTools),
        ServerConfig {
            database_path: Some(database),
            publication_hold: Some(hold.clone()),
            ..Default::default()
        },
        {
            let note = note.clone();
            let in_apply = in_apply.clone();
            let second_report = second_report.clone();
            let counter_at_second = counter_at_second.clone();
            move |builder| {
                builder.plugin(move |names| {
                    Ok(Box::new(BurstAssemblyRow {
                        storage: names.key::<dim_app_server::storage::SqliteStorage>()?,
                        note: note.clone(),
                        in_apply: in_apply.clone(),
                        second_report: second_report.clone(),
                        counter_at_second: counter_at_second.clone(),
                    }))
                });
            }
        },
    ));

    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    loop {
        if second_report.load(Ordering::SeqCst) != 0
            && assembly_counter(&note) > counter_at_second.load(Ordering::SeqCst)
        {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "the note stayed at {} after the second report",
            counter_at_second.load(Ordering::SeqCst)
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let seen = epoch_millis();
    let reported = second_report.load(Ordering::SeqCst);
    assert!(
        seen - reported
            <= dim_app_server::storage::assembly_report_interval().as_millis() as u64 + 300,
        "the note took {} ms after the second report",
        seen - reported
    );
    assert!(
        in_apply.load(Ordering::SeqCst),
        "the row finished before the note caught up"
    );

    settled(
        "the assembly reached the publication hold",
        hold.waiting.notified(),
    )
    .await;
    assert!(
        note.exists(),
        "the note is still there while the assembly is held before opening"
    );
    hold.release.notify_one();
    let (server, _agent) = server.await.unwrap();
    assert!(!note.exists(), "opening removes the startup note");
    tokio::time::sleep(
        dim_app_server::storage::assembly_report_interval() + Duration::from_millis(200),
    )
    .await;
    assert!(
        !note.exists(),
        "no trailing write recreates the note after opening"
    );
    server.shutdown();
    server.join().await.unwrap();
}
