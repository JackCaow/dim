use axum::{
    Json, Router,
    extract::State,
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response, Sse, sse::Event},
    routing::post,
};
use dim_agent_capabilities::host_platform::{HostFacts, HostPlatform, ShellStatus, testing};
#[cfg(unix)]
use dim_agent_capabilities::toolchain::{InstalledToolchain, ToolchainSourceHost};
use dim_agent_capabilities::{
    adapters::{DefaultPrepareModelPlugin, MockTools},
    approval::{Approval, ApprovalToolMetas, DecideRequest},
    defaults,
    history::HistoryRenderer,
    host::*,
    tool_registry::{
        ToolContribution, ToolHandler, ToolProvider, ToolRegistry, ToolSourceSet, ToolSourcesView,
    },
};
use dim_agent_runtime::testing::chain_events;
use dim_agent_runtime::{testing::MinimalHost, *};
use dim_agent_types::*;
use dim_app_server::{
    mcp::{
        self, McpAppError, McpChange, McpOperations, McpPlugin, McpPublication, McpService,
        McpSession, McpSessionState, McpSource, McpSourceState,
    },
    settings::{Settings, SettingsPlugin, SettingsScope},
};
use rutis::Ctx;
use rutis::host::diagnostics::RuntimeDiagnostics;
use rutis::host::{BoxFuture, CtxHost, DynPlugin, Effect, InstanceId, Key, TypeKey};
use rutis_bridge::session::{HostDispatch, Value as BridgeValue, decode_value, host_key, settle};
use rutis_loader::resolve::Build;
use serde_json::{Value, json};
use std::{
    collections::{BTreeSet, VecDeque},
    convert::Infallible,
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio::sync::{Notify, broadcast};
use tokio_util::sync::CancellationToken;

const FLOW_GUARD: Duration = Duration::from_secs(60);

struct Remote {
    calls: Mutex<Vec<String>>,
    initializes: AtomicUsize,
    deletes: AtomicUsize,
    invalid: AtomicBool,
    listing: Notify,
    hold: AtomicBool,
    release: Notify,
    revision: AtomicUsize,
    events: broadcast::Sender<String>,
    images: AtomicBool,
    nullable: AtomicBool,
    broken: AtomicBool,
    widgets: AtomicUsize,
    app_hold: AtomicBool,
    app_called: Notify,
    session: AtomicUsize,
    session_check: AtomicBool,
    refuse_start: AtomicBool,
    fail_listing: AtomicBool,
    expire_once: AtomicBool,
    grown: AtomicBool,
    seen: Mutex<Vec<(String, String)>>,
    hold_retry: AtomicBool,
    lookup_ids: Mutex<Vec<Value>>,
    cancelled: Mutex<Vec<Value>>,
    ordering: AtomicBool,
    peek_inflight: AtomicUsize,
    peek_peak: AtomicUsize,
    peek_pair: tokio::sync::Barrier,
    variants: AtomicUsize,
}
impl Remote {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            calls: Mutex::default(),
            initializes: AtomicUsize::new(0),
            deletes: AtomicUsize::new(0),
            invalid: AtomicBool::new(false),
            listing: Notify::new(),
            hold: AtomicBool::new(false),
            release: Notify::new(),
            revision: AtomicUsize::new(0),
            events: broadcast::channel(16).0,
            images: AtomicBool::new(false),
            nullable: AtomicBool::new(false),
            broken: AtomicBool::new(false),
            widgets: AtomicUsize::new(0),
            app_hold: AtomicBool::new(false),
            app_called: Notify::new(),
            session: AtomicUsize::new(0),
            session_check: AtomicBool::new(false),
            refuse_start: AtomicBool::new(false),
            fail_listing: AtomicBool::new(false),
            expire_once: AtomicBool::new(false),
            grown: AtomicBool::new(false),
            seen: Mutex::default(),
            hold_retry: AtomicBool::new(false),
            lookup_ids: Mutex::default(),
            cancelled: Mutex::default(),
            ordering: AtomicBool::new(false),
            peek_inflight: AtomicUsize::new(0),
            peek_peak: AtomicUsize::new(0),
            peek_pair: tokio::sync::Barrier::new(2),
            variants: AtomicUsize::new(0),
        })
    }

    fn seen(&self) -> Vec<(String, String)> {
        self.seen.lock().unwrap().clone()
    }

    fn lookup_ids(&self) -> Vec<Value> {
        self.lookup_ids.lock().unwrap().clone()
    }

    fn cancelled(&self) -> Vec<Value> {
        self.cancelled.lock().unwrap().clone()
    }
}
struct ObservePeak {
    remote: Arc<Remote>,
}
impl Drop for ObservePeak {
    fn drop(&mut self) {
        self.remote.peek_inflight.fetch_sub(1, Ordering::SeqCst);
    }
}

async fn rpc(
    State(remote): State<Arc<Remote>>,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> Response {
    let method = body["method"].as_str().unwrap_or_default().to_owned();
    let Some(id) = body.get("id") else {
        if method == "notifications/cancelled" {
            remote
                .cancelled
                .lock()
                .unwrap()
                .push(body["params"].clone());
        }
        return StatusCode::ACCEPTED.into_response();
    };
    remote.seen.lock().unwrap().push((
        headers
            .get("x-generation")
            .and_then(|value| value.to_str().ok())
            .unwrap_or_default()
            .to_owned(),
        headers
            .get("authorization")
            .and_then(|value| value.to_str().ok())
            .unwrap_or_default()
            .to_owned(),
    ));
    let method = method.as_str();
    let checked = remote.session_check.load(Ordering::SeqCst);
    let current_session = format!("s{}", remote.session.load(Ordering::SeqCst));
    if checked
        && method != "initialize"
        && headers.get("mcp-session-id").and_then(|h| h.to_str().ok())
            != Some(current_session.as_str())
    {
        return StatusCode::NOT_FOUND.into_response();
    }
    let mut response_session = current_session;
    let result = match method {
        "initialize" => {
            remote.initializes.fetch_add(1, Ordering::SeqCst);
            if remote.refuse_start.load(Ordering::SeqCst) {
                return StatusCode::SERVICE_UNAVAILABLE.into_response();
            }
            response_session = format!("s{}", remote.session.fetch_add(1, Ordering::SeqCst) + 1);
            json!({"protocolVersion":"2025-03-26","capabilities":{"tools":{"listChanged":true}},"serverInfo":{"name":"session-test","version":"1"}})
        }
        "tools/list" => {
            if remote.hold.load(Ordering::SeqCst)
                && headers.get("x-generation").is_some_and(|h| h == "slow")
            {
                remote.listing.notify_one();
                remote.release.notified().await;
            }
            if remote.invalid.load(Ordering::SeqCst) {
                return StatusCode::SERVICE_UNAVAILABLE.into_response();
            }
            if remote.fail_listing.load(Ordering::SeqCst) {
                let mut response = Json(json!({
                    "jsonrpc": "2.0",
                    "id": id,
                    "error": {"code": -32603, "message": "listing failed"}
                }))
                .into_response();
                response
                    .headers_mut()
                    .insert("mcp-session-id", response_session.parse().unwrap());
                return response;
            }
            let mut tools = vec![
                json!({"name":"lookup/item","description":format!("Subtract two numbers, revision {}", remote.revision.load(Ordering::SeqCst)),"inputSchema":{"type":"object","properties":{"a":{"type":"integer"},"b":{"type":"integer"},"rule":{"oneOf":[{"type":"object","properties":{"kind":{"type":"string","const":"manual"}},"required":["kind"],"additionalProperties":false},{"type":"object","properties":{"kind":{"type":"string","const":"minutes"},"every":{"type":"integer","minimum":1}},"required":["kind","every"],"additionalProperties":false}]}},"required":["a","b"]}}),
                json!({"name":"lookup_item","description":"A distinct original name","inputSchema":{"type":"object"}}),
            ];
            if remote.images.load(Ordering::SeqCst) {
                tools.push(json!({"name":"screenshot","description":"Capture the screen and return the PNG.","inputSchema":{"type":"object","properties":{},"additionalProperties":false}}));
            }
            if remote.nullable.load(Ordering::SeqCst) {
                tools.push(json!({"name":"spaces","description":"List spaces","inputSchema":{"type":"object","properties":{"space_id":{"type":["string","null"]}},"required":["space_id"]}}));
            }
            if remote.ordering.load(Ordering::SeqCst) {
                tools.push(json!({"name":"peek/a","description":"Read a value","inputSchema":{"type":"object"},"annotations":{"readOnlyHint":true}}));
                tools.push(json!({"name":"peek/b","description":"Read a value","inputSchema":{"type":"object"},"annotations":{"readOnlyHint":true}}));
                tools.push(json!({"name":"peek/c","description":"Declares no hint","inputSchema":{"type":"object"}}));
                tools.push(json!({"name":"peek/d","description":"The hint is false","inputSchema":{"type":"object"},"annotations":{"readOnlyHint":false}}));
            }
            if remote.broken.load(Ordering::SeqCst) {
                tools.push(json!({"name":"broken","inputSchema":{"type":"object","properties":{"x":{"type":["string","file"]}}}}));
            }
            match remote.variants.load(Ordering::SeqCst) {
                1 => {
                    tools.push(json!({"name":"t".repeat(60),"description":"A long original name","inputSchema":{"type":"object"}}));
                }
                2 => {
                    tools.push(json!({"name":"read/page 页","description":"An unsanitary original name","inputSchema":{"type":"object"}}));
                    tools.push(json!({"name":"///","description":"Sanitizes to nothing","inputSchema":{"type":"object"}}));
                    tools.push(json!({"name":"////","description":"Sanitizes to nothing as well","inputSchema":{"type":"object"}}));
                }
                3 => {
                    tools.push(json!({"name":"lookup/item","description":"A malformed repeated name","inputSchema":{"type":"object"}}));
                }
                4 => {
                    tools.push(json!({"name":"ping","description":"A short original name","inputSchema":{"type":"object"}}));
                }
                _ => {}
            }
            if remote.widgets.load(Ordering::SeqCst) != 0 {
                tools.push(json!({"name":"chart","description":"Render a counter","inputSchema":{"type":"object","properties":{"step":{"type":"integer"}}},"_meta":{"ui":{"resourceUri":"ui://widget/counter.html"}}}));
                tools.push(json!({"name":"refresh","description":"Refresh the view","inputSchema":{"type":"object"},"_meta":{"ui":{"visibility":["app"]}}}));
                tools.push(json!({"name":"summary","description":"Summarize","inputSchema":{"type":"object"},"_meta":{"ui":{"visibility":["model"]}}}));
            }
            if checked
                && remote.grown.load(Ordering::SeqCst)
                && remote.initializes.load(Ordering::SeqCst) >= 2
            {
                tools.push(json!({"name":"grown","description":"Appeared after reconnect","inputSchema":{"type":"object"}}));
            }
            json!({"tools":tools})
        }
        "resources/read" => {
            if remote.app_hold.load(Ordering::SeqCst) {
                remote.app_called.notify_waiters();
                std::future::pending::<()>().await;
            }
            let uri = body["params"]["uri"].as_str().unwrap();
            let ui = json!({"csp":{"connectDomains":["https://api.example"]},"prefersBorder":true});
            match remote.widgets.load(Ordering::SeqCst) {
                2 => {
                    json!({"contents":[{"uri":uri,"mimeType":"text/html","text":"<p>counter</p>"}]})
                }
                3 => {
                    json!({"contents":[{"uri":uri,"mimeType":"text/html;profile=mcp-app","text":"x".repeat(4*1024*1024+1)}]})
                }
                _ => {
                    json!({"contents":[{"uri":uri,"mimeType":"text/html;profile=mcp-app","text":"<p>counter</p>","_meta":{"ui":ui}}]})
                }
            }
        }
        "tools/call" => {
            let name = body["params"]["name"].as_str().unwrap();
            remote.calls.lock().unwrap().push(name.into());
            if name == "lookup/item" {
                remote.lookup_ids.lock().unwrap().push(body["id"].clone());
            }
            if name == "lookup/item" && remote.expire_once.swap(false, Ordering::SeqCst) {
                if remote.hold_retry.load(Ordering::SeqCst) {
                    tokio::time::sleep(Duration::from_millis(1500)).await;
                }
                remote.session.fetch_add(1, Ordering::SeqCst);
                return StatusCode::NOT_FOUND.into_response();
            }
            if name == "lookup/item" && remote.hold_retry.load(Ordering::SeqCst) {
                tokio::time::sleep(Duration::from_millis(2800)).await;
            }
            if name.starts_with("peek/") {
                let inside = remote.peek_inflight.fetch_add(1, Ordering::SeqCst) + 1;
                let _left = ObservePeak {
                    remote: remote.clone(),
                };
                remote.peek_peak.fetch_max(inside, Ordering::SeqCst);
                if name == "peek/a" || name == "peek/b" {
                    let _ =
                        tokio::time::timeout(Duration::from_secs(3), remote.peek_pair.wait()).await;
                }
                json!({"content":[{"type":"text","text":"peeked"}]})
            } else if body["params"]["name"] == "chart" {
                if remote.app_hold.load(Ordering::SeqCst) {
                    remote.app_called.notify_waiters();
                    std::future::pending::<()>().await;
                }
                json!({"content":[{"type":"text","text":"chart-ok"}],"structuredContent":{"step":2},"_meta":{"widget":"chart"}})
            } else if body["params"]["name"] == "refresh" {
                json!({"isError":true,"content":[{"type":"text","text":"refresh failed"}]})
            } else if body["params"]["name"] == "summary" {
                json!({"content":[{"type":"text","text":"summary-ok"}]})
            } else if body["params"]["name"] == "spaces" {
                json!({"content":[{"type":"text","text":"spaces-ok"}]})
            } else if body["params"]["name"] == "screenshot" {
                json!({"structuredContent":{"capture":"complete"},"isError":false,"content":[
                    {"type":"text","text":"screenshot captured"},
                    {"type":"image","data":"PHN2Zy8+","mimeType":"image/svg+xml"},
                    {"type":"image","data":"iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mP8/x8AAwMCAO+jD1sAAAAASUVORK5CYII=","mimeType":"image/png"}
                ]})
            } else {
                let a = body["params"]["arguments"]["a"].as_i64().unwrap();
                let b = body["params"]["arguments"]["b"].as_i64().unwrap();
                let generation = headers
                    .get("x-generation")
                    .and_then(|value| value.to_str().ok())
                    .unwrap_or_default();
                json!({"content":[{"type":"text","text":format!("{generation}:{}", a-b)}]})
            }
        }
        _ => panic!("unexpected method: {body}"),
    };
    let mut response = Json(json!({"jsonrpc":"2.0","id":id,"result":result})).into_response();
    response
        .headers_mut()
        .insert("mcp-session-id", response_session.parse().unwrap());
    response
}
async fn delete(State(remote): State<Arc<Remote>>) -> StatusCode {
    remote.deletes.fetch_add(1, Ordering::SeqCst);
    StatusCode::NO_CONTENT
}
async fn events(State(remote): State<Arc<Remote>>) -> impl IntoResponse {
    Sse::new(futures_util::stream::unfold(
        remote.events.subscribe(),
        |mut rx| async move {
            rx.recv()
                .await
                .ok()
                .map(|data| (Ok::<_, Infallible>(Event::default().data(data)), rx))
        },
    ))
}

enum Action {
    Call { pause: bool, name: Option<String> },
    Batch(Vec<&'static str>),
    Text,
    Hold,
}
#[derive(Default)]
struct Model {
    actions: Mutex<VecDeque<Action>>,
    requests: Mutex<Vec<Arc<ModelRequest>>>,
    entered: Notify,
    release: Notify,
}
impl ModelDriver for Model {
    fn invoke(
        &self,
        request: Arc<ModelRequest>,
        _: ModelConnection,
        cancel: CancellationToken,
    ) -> HostFuture<'_, ModelStream> {
        let action = self
            .actions
            .lock()
            .unwrap()
            .pop_front()
            .unwrap_or(Action::Text);
        self.requests.lock().unwrap().push(request.clone());
        Box::pin(async move {
            let (chunks, reason) = match action {
                Action::Call { pause, name } => {
                    let name = name.unwrap_or_else(|| {
                        request
                            .tools
                            .as_ref()
                            .unwrap()
                            .iter()
                            .find(|t| {
                                t.metadata
                                    .as_ref()
                                    .and_then(|m| m.mcp_original_tool_name.as_deref())
                                    == Some("lookup/item")
                            })
                            .unwrap()
                            .name
                            .clone()
                    });
                    if pause {
                        self.entered.notify_one();
                        tokio::select! { _ = cancel.cancelled() => return Err(HostError::Cancelled("test".into())), _ = self.release.notified() => {} }
                    }
                    let id = uuid::Uuid::new_v4().to_string();
                    (
                        vec![
                            ModelChunk::ToolStart {
                                id: id.clone(),
                                name: name.clone(),
                            },
                            ModelChunk::ToolUse(ToolCall {
                                id,
                                name,
                                input: json!({"a":17,"b":9}).as_object().unwrap().clone(),
                            }),
                        ],
                        ModelStopReason::ToolUse,
                    )
                }
                Action::Batch(names) => {
                    let mut chunks = Vec::new();
                    for original in names {
                        let name = request
                            .tools
                            .as_ref()
                            .unwrap()
                            .iter()
                            .find(|tool| {
                                tool.metadata
                                    .as_ref()
                                    .and_then(|m| m.mcp_original_tool_name.as_deref())
                                    == Some(original)
                            })
                            .unwrap_or_else(|| panic!("{original} is offered"))
                            .name
                            .clone();
                        let id = uuid::Uuid::new_v4().to_string();
                        chunks.push(ModelChunk::ToolStart {
                            id: id.clone(),
                            name: name.clone(),
                        });
                        chunks.push(ModelChunk::ToolUse(ToolCall {
                            id,
                            name,
                            input: Default::default(),
                        }));
                    }
                    (chunks, ModelStopReason::ToolUse)
                }
                Action::Text => (
                    vec![ModelChunk::Text("done".into()), ModelChunk::TextEnd],
                    ModelStopReason::EndTurn,
                ),
                Action::Hold => {
                    self.entered.notify_one();
                    self.release.notified().await;
                    (
                        vec![ModelChunk::Text("done".into()), ModelChunk::TextEnd],
                        ModelStopReason::EndTurn,
                    )
                }
            };
            let mut stream = vec![Ok(ModelChunk::MessageStart {
                message_id: "message".into(),
            })];
            stream.extend(chunks.into_iter().map(Ok));
            stream.push(Ok(ModelChunk::MessageStop {
                message_id: "message".into(),
                reason,
            }));
            Ok(Box::pin(futures_util::stream::iter(stream)) as ModelStream)
        })
    }
}

struct Env {
    home: PathBuf,
    agent: MinimalHost,
    model: Arc<Model>,
    directory: Arc<McpOperations>,
    remote: Arc<Remote>,
    url: String,
    stop: CancellationToken,
    server: tokio::task::JoinHandle<std::io::Result<()>>,
}
fn mcp_host_rows(builder: &mut AgentBuilder, home: &Path) {
    builder.plugin(|names| {
        Ok(Box::new(
            dim_app_server::methods::ManagementMethodsPlugin::new(names)?,
        ))
    });
    builder.plugin(|names| Ok(Box::new(McpPublication::new(names)?)));
    let files = dim_agent_capabilities::file_storage::FileStoragePlugin::new(vec![home.into()]);
    builder.plugin(move |_| Ok(Box::new(files.clone())));
    let settings = {
        let catalog = dim_app_server::catalog();
        let build = Build::default();
        SettingsPlugin::new(&Names::copy(&catalog, &build), 0, vec![]).unwrap()
    };
    builder.plugin(move |_| Ok(Box::new(settings.clone())));
    builder.plugin(|names| Ok(Box::new(McpPlugin::new(names, 0)?)));
}
async fn authorize_project(host: &MinimalHost, home: &Path) {
    let settings = host.root().get::<Settings>().unwrap();
    settings
        .authorize_project(
            dim_app_server::settings::AuthorizeProject {
                cwd: home.join("project").to_string_lossy().into_owned(),
            },
            dim_agent_capabilities::host::cancelled_on(&CancellationToken::new()),
        )
        .await
        .unwrap();
}
fn credentials_host(names: BTreeSet<String>) -> CredentialVariablesHost {
    CredentialVariablesHost::new(Arc::new(move || names.clone()))
}

impl Env {
    async fn new() -> Self {
        Self::with(|_, _| {}).await
    }
    async fn with(configure: impl FnOnce(&mut AgentBuilder, &Arc<Remote>)) -> Self {
        Self::with_config(
            configure,
            |url, _| json!({"mcpServers":{"docs":configuration(url, "one")}}),
        )
        .await
    }
    async fn with_stdio(configure: impl FnOnce(&mut AgentBuilder, &Arc<Remote>)) -> Self {
        let platform = testing::current(ShellStatus::Unavailable {
            code: "test",
            reason: "stdio does not need a shell".into(),
        });
        Self::with_config_protected(
            configure,
            |_, home| {
                json!({"mcpServers":{"docs":{
                    "command":"node",
                    "args":[PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/mcp-reconnect.cjs"), "fail-restart"],
                    "cwd":home,
                    "env":{
                        "MCP_STATE_FILE":home.join("starts"),
                        "MCP_PID_FILE":home.join("pids")
                    }
                }}})
            },
            BTreeSet::new(),
            Some(platform),
        )
        .await
    }
    async fn with_config(
        configure: impl FnOnce(&mut AgentBuilder, &Arc<Remote>),
        configuration: impl FnOnce(&str, &Path) -> Value,
    ) -> Self {
        let platform = testing::current(ShellStatus::Unavailable {
            code: "test",
            reason: "MCP stdio does not need a shell".into(),
        });
        Self::with_config_protected(configure, configuration, BTreeSet::new(), Some(platform)).await
    }

    #[cfg(unix)]
    async fn with_stdio_toolchain(bin: PathBuf, root: PathBuf) -> Self {
        let fixture =
            PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/mcp-minimal.cjs");
        let mut facts = HostFacts::from_process(ShellStatus::Unavailable {
            code: "test",
            reason: "stdio does not need a shell".into(),
        })
        .unwrap();
        facts.toolchain = Some(ToolchainSourceHost::fixed(vec![InstalledToolchain {
            bin,
            root,
        }]));
        let platform = testing::platform_with(facts);
        Self::with_config_protected(
            |_, _| {},
            move |_, home| {
                json!({"mcpServers":{"docs":{
                    "command":"fixturetool",
                    "cwd":home,
                    "env":{"MCP_FIXTURE":fixture}
                }}})
            },
            BTreeSet::new(),
            Some(platform),
        )
        .await
    }

    async fn with_config_protected(
        configure: impl FnOnce(&mut AgentBuilder, &Arc<Remote>),
        configuration: impl FnOnce(&str, &Path) -> Value,
        credential_names: BTreeSet<String>,
        platform: Option<HostPlatform>,
    ) -> Self {
        Self::with_config_protected_store(
            configure,
            configuration,
            credential_names,
            platform,
            None,
        )
        .await
    }
    async fn with_config_protected_store(
        configure: impl FnOnce(&mut AgentBuilder, &Arc<Remote>),
        configuration: impl FnOnce(&str, &Path) -> Value,
        credential_names: BTreeSet<String>,
        platform: Option<HostPlatform>,
        store: Option<Arc<TimelineStoreBinding>>,
    ) -> Self {
        let remote = Remote::new();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/mcp", listener.local_addr().unwrap());
        let stop = CancellationToken::new();
        let server = tokio::spawn(
            axum::serve(
                listener,
                Router::new()
                    .route("/mcp", post(rpc).get(events).delete(delete))
                    .with_state(remote.clone()),
            )
            .with_graceful_shutdown(stop.clone().cancelled_owned())
            .into_future(),
        );
        let home = std::env::temp_dir().join(format!("dim-mcp-session-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(home.join("project")).unwrap();
        let home = home.canonicalize().unwrap();
        std::fs::write(
            home.join("mcp.json"),
            configuration(&url, &home).to_string(),
        )
        .unwrap();
        let model = Arc::new(Model::default());
        let mut builder = AgentBuilder::new(Default::default());
        if let Some(store) = store {
            builder.timeline_store(store);
        }
        builder
            .session_value(Arc::new(HistoryRenderer::default()))
            .process_value(Arc::new(ModelHost(model.clone())))
            .session_value(Arc::new(PrepareContextHost(Arc::new(IdentityContext))))
            .session_value(Arc::new(ContextModelHost(None)))
            .session_value(Arc::new(CompactionStrategyHost(None)))
            .require_feature(
                Feature::new("PrepareModelHost").session("PrepareModelHost", |names| {
                    Ok(Box::new(DefaultPrepareModelPlugin::new(names)?))
                }),
            );
        defaults::tool_host(&mut builder, Arc::new(MockTools));
        defaults::install_with_prompt(
            &mut builder,
            Arc::new(EmptyPromptHost),
            Some(ConfigureUpdate {
                sources: vec![],
                model: Some(SessionConfig::default().model),
            }),
        );
        mcp::install(&mut builder);
        mcp_host_rows(&mut builder, &home);
        configure(&mut builder, &remote);
        let agent = MinimalHost::start_with(&builder, |root, _| {
            root.provide(credentials_host(credential_names))
                .map_err(|error| AgentError::Build(error.to_string()))?;
            if let Some(platform) = platform {
                root.provide(platform)
                    .map_err(|error| AgentError::Build(error.to_string()))?;
            }
            Ok(())
        })
        .await
        .unwrap();
        authorize_project(&agent, &home).await;
        let directory = agent.root().get_at(&mcp::management_key()).unwrap();
        Self {
            home,
            agent,
            model,
            directory,
            remote,
            url,
            stop,
            server,
        }
    }
    async fn session(&self, project: bool, preset: PermissionPreset) -> Session {
        self.session_with(project, preset, None).await
    }
    async fn session_with(
        &self,
        project: bool,
        preset: PermissionPreset,
        disallowed: Option<Vec<String>>,
    ) -> Session {
        self.agent
            .create_session(
                SessionConfig {
                    cwd: self
                        .home
                        .join(if project { "project" } else { "other" })
                        .to_string_lossy()
                        .into(),
                    tools: Some(vec![]),
                    permission_policy: PermissionPolicy {
                        preset,
                        disallowed_tools: disallowed.unwrap_or_default(),
                        ..Default::default()
                    },
                    ..Default::default()
                },
                Default::default(),
            )
            .await
            .unwrap()
    }
    async fn update(&self, source: SettingsScope, id: &str, change: McpChange) {
        let cancel = CancellationToken::new();
        let catalog = self.directory.catalog(Some(1), &cancel).await.unwrap();
        let version = if source == SettingsScope::User {
            catalog.user_revision
        } else {
            catalog.project_revision.unwrap()
        };
        self.directory
            .update(source, version, id.into(), change, &cancel)
            .await
            .unwrap();
    }
    async fn turn(&self, session: &Session, action: Action) {
        *self.model.actions.lock().unwrap() = VecDeque::from([action, Action::Text]);
        session
            .submit("go".into(), InputMode::Queue, "main")
            .await
            .unwrap();
        tokio::time::timeout(FLOW_GUARD, session.idle("main"))
            .await
            .unwrap()
            .unwrap();
    }
    async fn tool_named(&self, session: &Session, server_id: &str, original: &str) -> String {
        self.turn(session, Action::Text).await;
        let request = self.model.requests.lock().unwrap().last().unwrap().clone();
        request
            .tools
            .as_ref()
            .unwrap()
            .iter()
            .find(|tool| {
                tool.metadata.as_ref().is_some_and(|metadata| {
                    metadata.mcp_server_id.as_deref() == Some(server_id)
                        && metadata.mcp_original_tool_name.as_deref() == Some(original)
                })
            })
            .unwrap_or_else(|| panic!("{server_id}/{original} was not declared"))
            .name
            .clone()
    }
    async fn call_until_approval(
        &self,
        session: &Session,
        name: String,
    ) -> (String, ApprovalToolMeta) {
        *self.model.actions.lock().unwrap() = VecDeque::from([
            Action::Call {
                pause: false,
                name: Some(name),
            },
            Action::Text,
        ]);
        session
            .submit("go".into(), InputMode::Queue, "main")
            .await
            .unwrap();
        let approval_id = tokio::time::timeout(FLOW_GUARD, async {
            loop {
                if let Ok(events) = chain_events(session, "main", ..).await
                    && let Some(id) = events.iter().rev().find_map(|event| match &event.kind {
                        EventKind::ApprovalRequest(data) => Some(data.approval_id.clone()),
                        _ => None,
                    })
                {
                    return id;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("a tool call reaches Approval");
        let metas = session
            .line("main")
            .unwrap()
            .get::<ApprovalToolMetas>()
            .expect("the branch publishes approval tool identities");
        let meta = metas
            .get(&approval_id)
            .map(|identity| identity.meta().clone())
            .expect("the request records its tool");
        (approval_id, meta)
    }
    async fn allow(&self, session: &Session, approval_id: &str) {
        session
            .line("main")
            .unwrap()
            .service::<Approval>()
            .unwrap()
            .decide(DecideRequest::new(approval_id, ApprovalDecision::Allow))
            .await
            .unwrap();
        tokio::time::timeout(FLOW_GUARD, session.idle("main"))
            .await
            .unwrap()
            .unwrap();
    }
    async fn close(self) {
        self.agent.close().await.unwrap();
        self.stop.cancel();
        self.server.await.unwrap().unwrap();
        std::fs::remove_dir_all(self.home).unwrap();
    }
}
struct FailAfterMcp {
    remote: Arc<Remote>,
    mcp: Key<McpSession>,
}
impl FailAfterMcp {
    fn new(names: &Names<'_>, remote: Arc<Remote>) -> rutis::Result<Self> {
        Ok(Self {
            remote,
            mcp: names.key()?,
        })
    }
}
impl DynPlugin for FailAfterMcp {
    fn name(&self) -> &str {
        "FailAfterMcp"
    }
    fn injects(&self) -> Vec<TypeKey> {
        vec![self.mcp.erase()]
    }
    fn apply<'a>(&'a self, _: &'a Ctx) -> BoxFuture<'a, rutis::Result<Effect>> {
        Box::pin(async move {
            let _ = tokio::time::timeout(Duration::from_millis(500), async {
                while self.remote.initializes.load(Ordering::SeqCst) == 0 {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await;
            Err(rutis::Error::from(rutis::host::ErrorKind::PluginFailed(
                "assembly failed after McpSession".into(),
            )))
        })
    }
}

fn configuration(url: &str, generation: &str) -> Value {
    json!({"type":"http","url":url,"headers":{"X-Generation":generation}})
}
async fn wait_mcp_state<T>(
    root: &Ctx,
    session: &Session,
    timeout: Duration,
    mut pick: impl FnMut(&McpSessionState) -> Option<T>,
) -> T {
    let mcp = session.session_service::<McpSession>().unwrap();
    let (tx, mut rx) = tokio::sync::watch::channel(());
    let listener = root
        .listen::<mcp::McpStateChanged>()
        .name(mcp::session_state_changes(session.id()))
        .on(move |_, _| {
            tx.send_replace(());
            async { Ok(None) }
        })
        .unwrap();
    let result = tokio::time::timeout(timeout, async {
        loop {
            rx.borrow_and_update();
            if let Some(value) = pick(&mcp.state()) {
                return value;
            }
            rx.changed().await.unwrap();
        }
    })
    .await
    .unwrap();
    let _ = listener.dispose().await;
    result
}

async fn until(root: &Ctx, session: &Session, mut done: impl FnMut(&McpSessionState) -> bool) {
    wait_mcp_state(root, session, FLOW_GUARD, |state| done(state).then_some(())).await;
}

async fn ready(root: &Ctx, session: &Session) -> String {
    ready_server(root, session, "docs").await
}
async fn ready_server(root: &Ctx, session: &Session, server: &str) -> String {
    let version = wait_mcp_state(root, session, FLOW_GUARD, |state| {
        match state.servers.get(server) {
            Some(McpSourceState::Ready { version }) => Some(version.clone()),
            _ => None,
        }
    })
    .await;
    adopted_server(session, server, Some(&version)).await;
    version
}
async fn adopted(session: &Session, version: Option<&str>) {
    adopted_server(session, "docs", version).await
}
fn watch_sources(
    view: Arc<ToolSourcesView>,
) -> tokio::sync::watch::Receiver<dim_agent_capabilities::tool_registry::ToolSourcesState> {
    let (sender, receiver) = tokio::sync::watch::channel(view.get());
    let ctx = rutis::Ctx::root().unwrap();
    tokio::spawn(async move {
        let _ = view
            .observe(&ctx, move |state| {
                let sender = sender.clone();
                Box::pin(async move {
                    sender.send_replace(state);
                    Ok(())
                })
            })
            .await;
    });
    receiver
}

async fn adopted_server(session: &Session, server: &str, version: Option<&str>) {
    let key = format!("mcp:{server}");
    let registry = session.session_service::<ToolSourcesView>().unwrap();
    let mut changed = watch_sources(registry);
    tokio::time::timeout(FLOW_GUARD, async {
        loop {
            let current = changed
                .borrow_and_update()
                .0
                .get(&key)
                .and_then(|s| s.adopted.clone());
            if current.as_deref() == version {
                break;
            }
            changed.changed().await.unwrap();
        }
        loop {
            let events = chain_events(session, "main", ..).await.unwrap();
            if events.iter().rev().find_map(|e| match &e.kind {
                EventKind::ContextConfigured(c) => Some(
                    c.settings
                        .tool_sources
                        .iter()
                        .find(|s| s.key == key)
                        .map(|s| s.version.as_str()),
                ),
                _ => None,
            }) == Some(version)
            {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
}
async fn adopted_binding(session: &Session, binding: &str, server: &str) -> String {
    let suffix = format!(":temporary:{binding}:{server}");
    let registry = session.session_service::<ToolSourcesView>().unwrap();
    let mut changed = watch_sources(registry);
    let (key, version) = tokio::time::timeout(FLOW_GUARD, async {
        loop {
            if let Some((key, status)) = changed
                .borrow_and_update()
                .0
                .iter()
                .find(|(key, status)| key.ends_with(&suffix) && status.adopted.is_some())
            {
                return (key.clone(), status.adopted.clone().unwrap());
            }
            changed.changed().await.unwrap();
        }
    })
    .await
    .unwrap();
    tokio::time::timeout(FLOW_GUARD, async {
        loop {
            let events = chain_events(session, "main", ..).await.unwrap();
            if events.iter().any(|event| {
                matches!(&event.kind, EventKind::ContextConfigured(configuration)
                    if configuration
                        .settings
                        .tool_sources
                        .iter()
                        .any(|source| source.key == key && source.version == version))
            }) {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    version
}
async fn refreshed_server(root: &Ctx, session: &Session, server: &str, previous: &str) -> String {
    let mcp = session.session_service::<McpSession>().unwrap();
    mcp.refresh().unwrap();
    let version = wait_mcp_state(root, session, FLOW_GUARD, |state| {
        match state.servers.get(server) {
            Some(McpSourceState::Ready { version }) if version != previous => Some(version.clone()),
            _ => None,
        }
    })
    .await;
    adopted_server(session, server, Some(&version)).await;
    version
}
const DENY_HOOK: &str = r#"printf '%s' '{"hookSpecificOutput":{"permissionDecision":"deny","permissionDecisionReason":"legacy spelling selected"}}'"#;
const ALLOW_HOOK: &str =
    r#"printf '%s' '{"hookSpecificOutput":{"decision":{"behavior":"allow"}}}'"#;
fn mark(path: &Path, label: &str) -> String {
    format!("printf '{label}\\n' >> '{}'", path.display())
}
fn group(matcher: &str, commands: Vec<String>) -> Value {
    json!({"matcher": matcher, "hooks": commands.into_iter().map(|command| json!({"type": "command", "command": command})).collect::<Vec<_>>()})
}
fn group_any(commands: Vec<String>) -> Value {
    json!({"hooks": commands.into_iter().map(|command| json!({"type": "command", "command": command})).collect::<Vec<_>>()})
}
fn context(text: &str) -> String {
    format!("printf '%s' '{{\"hookSpecificOutput\":{{\"additionalContext\":\"{text}\"}}}}'")
}
async fn hook_context_count(session: &Session, text: &str) -> usize {
    chain_events(session, "main", ..)
        .await
        .unwrap()
        .iter()
        .map(|event| match &event.kind {
            EventKind::InputMessage(data) => data
                .blocks
                .iter()
                .filter(|block| match block {
                    InputBlock::Raw { text: block, .. } => block.contains(text),
                })
                .count(),
            _ => 0,
        })
        .sum()
}
async fn wait_hook_context(session: &Session, control: &str, at_least: usize) {
    tokio::time::timeout(FLOW_GUARD, async {
        while hook_context_count(session, control).await < at_least {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
}
fn write_hooks(home: &Path, groups: Value) {
    std::fs::write(
        home.join("hooks.json"),
        json!({"hooks": groups}).to_string(),
    )
    .unwrap();
}
async fn ready_id(root: &Ctx, session: &Session, id: &str) -> String {
    wait_mcp_state(root, session, FLOW_GUARD, |state| {
        match state.servers.get(id) {
            Some(McpSourceState::Ready { version }) => Some(version.clone()),
            _ => None,
        }
    })
    .await
}
async fn adopted_key(session: &Session, key: &str, version: Option<&str>) {
    let registry = session.session_service::<ToolSourcesView>().unwrap();
    let mut changed = watch_sources(registry);
    tokio::time::timeout(FLOW_GUARD, async {
        loop {
            let current = changed
                .borrow_and_update()
                .0
                .get(key)
                .and_then(|s| s.adopted.clone());
            if current.as_deref() == version {
                break;
            }
            changed.changed().await.unwrap();
        }
        loop {
            let events = chain_events(session, "main", ..).await.unwrap();
            if events.iter().rev().find_map(|e| match &e.kind {
                EventKind::ContextConfigured(c) => Some(
                    c.settings
                        .tool_sources
                        .iter()
                        .find(|s| s.key == key)
                        .map(|s| s.version.as_str()),
                ),
                _ => None,
            }) == Some(version)
            {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
}
async fn results(session: &Session) -> Vec<String> {
    chain_events(session, "main", ..)
        .await
        .unwrap()
        .iter()
        .filter_map(|e| match &e.kind {
            EventKind::ToolResult(r) => Some(serde_json::to_string(&r.results).unwrap()),
            _ => None,
        })
        .collect()
}

async fn failure(root: &Ctx, session: &Session) -> String {
    wait_mcp_state(root, session, FLOW_GUARD, |state| {
        match state.servers.get("docs") {
            Some(McpSourceState::Failed { message }) => Some(message.clone()),
            _ => None,
        }
    })
    .await
}

async fn disconnected(root: &Ctx, session: &Session) -> String {
    wait_mcp_state(root, session, FLOW_GUARD, |state| {
        match state.servers.get("docs") {
            Some(McpSourceState::Disconnected { message }) => Some(message.clone()),
            _ => None,
        }
    })
    .await
}

fn declared(tools: &[ToolDefinition], original: &str) -> ToolDefinition {
    tools
        .iter()
        .find(|tool| {
            tool.metadata
                .as_ref()
                .and_then(|metadata| metadata.mcp_original_tool_name.as_deref())
                == Some(original)
        })
        .unwrap_or_else(|| panic!("{original} was not declared"))
        .clone()
}

async fn temporary(
    session: &Session,
    method: &str,
    mut params: Value,
) -> std::result::Result<Value, dim_agent_capabilities::methods::RpcError> {
    params["sessionId"] = json!(session.id());
    let methods = session
        .session_service::<dim_agent_capabilities::methods::SessionMethods>()
        .unwrap();
    dim_agent_capabilities::methods::SessionMethods::call(
        &methods,
        method.into(),
        params,
        None,
        CancellationToken::new(),
        |_| {},
    )
    .unwrap()
    .reply
    .await
    .unwrap()
}

async fn management(
    agent: &MinimalHost,
    method: &str,
    params: Value,
) -> std::result::Result<Value, dim_agent_capabilities::methods::RpcError> {
    let methods = agent
        .root()
        .get::<dim_app_server::methods::ManagementMethods>()
        .expect("management methods are installed");
    dim_app_server::methods::ManagementMethods::call(
        &methods,
        method.into(),
        params,
        None,
        CancellationToken::new(),
        |_| {},
    )
    .expect("the method is accepted")
    .reply
    .await
    .expect("the method replies")
}

#[tokio::test]
async fn temporary_mcp_binds_calls_isolates_and_disposes_without_settings_writes() {
    let env = Env::new().await;
    let first = env.session(false, PermissionPreset::FullAccess).await;
    let second = env.session(false, PermissionPreset::FullAccess).await;
    ready(env.agent.root(), &first).await;
    ready(env.agent.root(), &second).await;
    let findings = env.agent.check_assembly().unwrap();
    assert!(findings.is_empty(), "{findings:?}");
    let settings = std::fs::read(env.home.join("mcp.json")).unwrap();
    let binding = uuid::Uuid::new_v4().to_string();
    let input =
        json!({"bindingId":binding,"servers":{"client":configuration(&env.url,"temporary")}});
    temporary(&first, "session.mcp_temporary.attach", input.clone())
        .await
        .unwrap();
    let initialized = env.remote.initializes.load(Ordering::SeqCst);
    temporary(&first, "session.mcp_temporary.attach", input)
        .await
        .unwrap();
    assert_eq!(env.remote.initializes.load(Ordering::SeqCst), initialized);
    env.turn(&first, Action::Text).await;
    let request = env.model.requests.lock().unwrap().last().unwrap().clone();
    let native_id = format!("temporary:{binding}:client");
    let tool = request
        .tools
        .as_ref()
        .unwrap()
        .iter()
        .find(|tool| {
            tool.metadata.as_ref().is_some_and(|metadata| {
                metadata.mcp_server_id.as_deref() == Some(&native_id)
                    && metadata.mcp_original_tool_name.as_deref() == Some("lookup/item")
            })
        })
        .expect("the very first request must include the bound MCP tool");
    assert_eq!(
        serde_json::to_value(&tool.input_schema).unwrap()["properties"]["rule"],
        json!({"oneOf":[
            {"type":"object","properties":{"kind":{"type":"string","const":"manual"}},"required":["kind"],"additionalProperties":false},
            {"type":"object","properties":{"kind":{"type":"string","const":"minutes"},"every":{"type":"integer","minimum":1}},"required":["kind","every"],"additionalProperties":false}
        ]})
    );
    let tool = tool.name.clone();
    env.turn(
        &first,
        Action::Call {
            pause: false,
            name: Some(tool),
        },
    )
    .await;
    assert!(
        results(&first)
            .await
            .last()
            .unwrap()
            .contains("temporary:8")
    );
    let sources = first.session_service::<ToolSourcesView>().unwrap();
    let (key, version) = sources
        .get()
        .0
        .into_iter()
        .find(|(key, _)| key.starts_with("temporary_mcp_"))
        .unwrap();
    let mut changes = watch_sources(sources);
    tokio::time::timeout(FLOW_GUARD, async {
        while env.remote.events.receiver_count() < 3 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    env.remote.revision.store(1, Ordering::SeqCst);
    env.remote
        .events
        .send(json!({"jsonrpc":"2.0","method":"notifications/tools/list_changed"}).to_string())
        .unwrap();
    tokio::time::timeout(FLOW_GUARD, async {
        while changes
            .borrow_and_update()
            .0
            .get(&key)
            .is_none_or(|state| state.adopted == version.adopted)
        {
            changes.changed().await.unwrap();
        }
    })
    .await
    .expect("temporary tools must adopt list changes");
    env.turn(&first, Action::Text).await;
    assert!(
        env.model
            .requests
            .lock()
            .unwrap()
            .last()
            .unwrap()
            .tools
            .as_ref()
            .unwrap()
            .iter()
            .any(|tool| {
                tool.metadata
                    .as_ref()
                    .is_some_and(|metadata| metadata.mcp_server_id.as_deref() == Some(&native_id))
                    && tool.description.contains("revision 1")
            })
    );
    env.turn(&second, Action::Text).await;
    assert!(
        env.model
            .requests
            .lock()
            .unwrap()
            .last()
            .unwrap()
            .tools
            .as_ref()
            .unwrap()
            .iter()
            .all(|tool| !tool
                .metadata
                .as_ref()
                .is_some_and(|metadata| metadata.mcp_server_id.as_deref() == Some(&native_id)))
    );
    let mut conflict =
        json!({"bindingId":binding,"servers":{"client":configuration(&env.url,"other")}});
    assert_eq!(
        temporary(&first, "session.mcp_temporary.attach", conflict.take())
            .await
            .unwrap_err()
            .data
            .unwrap()
            .app_error,
        "mcp_binding_conflict"
    );
    temporary(
        &first,
        "session.mcp_temporary.renew",
        json!({"bindingId":binding}),
    )
    .await
    .unwrap();
    let deleted = env.remote.deletes.load(Ordering::SeqCst);
    temporary(
        &first,
        "session.mcp_temporary.detach",
        json!({"bindingId":binding}),
    )
    .await
    .unwrap();
    temporary(
        &first,
        "session.mcp_temporary.detach",
        json!({"bindingId":binding}),
    )
    .await
    .unwrap();
    assert_eq!(
        env.remote.deletes.load(Ordering::SeqCst),
        deleted + 1,
        "binding disposal closes its HTTP connection despite retained model requests"
    );
    env.turn(&first, Action::Text).await;
    assert!(
        env.model
            .requests
            .lock()
            .unwrap()
            .last()
            .unwrap()
            .tools
            .as_ref()
            .unwrap()
            .iter()
            .all(|tool| !tool
                .metadata
                .as_ref()
                .is_some_and(|metadata| metadata.mcp_server_id.as_deref() == Some(&native_id)))
    );
    assert_eq!(std::fs::read(env.home.join("mcp.json")).unwrap(), settings);
    assert!(!env.home.join("project/.mcp.json").exists());
    env.close().await;
}

#[tokio::test]
async fn a_real_mcp_tool_read_names_its_identity() {
    let env = Env::new().await;
    let session = env.session(false, PermissionPreset::FullAccess).await;
    ready(env.agent.root(), &session).await;
    env.turn(&session, Action::Text).await;
    let tool = env
        .model
        .requests
        .lock()
        .unwrap()
        .last()
        .unwrap()
        .tools
        .as_ref()
        .unwrap()
        .iter()
        .find(|tool| {
            tool.metadata
                .as_ref()
                .and_then(|metadata| metadata.mcp_original_tool_name.as_deref())
                == Some("lookup/item")
        })
        .expect("the real MCP tool is adopted")
        .name
        .clone();
    env.turn(
        &session,
        Action::Call {
            pause: false,
            name: Some(tool.clone()),
        },
    )
    .await;
    let events = chain_events(&session, "main", ..).await.unwrap();
    let (request_id, call_id) = events
        .iter()
        .rev()
        .find_map(|event| match &event.kind {
            EventKind::ToolUse(data) if data.call.name == tool => {
                Some((data.request_id.clone(), data.call.id.clone()))
            }
            _ => None,
        })
        .expect("the call was written");
    let read = temporary(
        &session,
        "session.tool.get",
        json!({
            "sessionId": session.id(),
            "branchId": "main",
            "requestId": request_id,
            "callId": call_id,
        }),
    )
    .await
    .unwrap();
    assert_eq!(
        read["call"]["call"]["mcp"],
        json!({"serverId": "docs", "toolName": "lookup/item"}),
        "{read}"
    );
    env.close().await;
}

#[tokio::test]
async fn a_temporary_binding_read_keeps_identity_after_expiry() {
    let env = Env::new().await;
    let session = env.session(false, PermissionPreset::FullAccess).await;
    ready(env.agent.root(), &session).await;
    let binding = uuid::Uuid::new_v4().to_string();
    temporary(
        &session,
        "session.mcp_temporary.attach",
        json!({"bindingId":binding,"servers":{"client":configuration(&env.url,"temporary")}}),
    )
    .await
    .unwrap();
    env.turn(&session, Action::Text).await;
    let tool = env
        .model
        .requests
        .lock()
        .unwrap()
        .last()
        .unwrap()
        .tools
        .as_ref()
        .unwrap()
        .iter()
        .find(|tool| {
            tool.metadata.as_ref().is_some_and(|metadata| {
                metadata.mcp_server_id.as_deref()
                    == Some(format!("temporary:{binding}:client").as_str())
            })
        })
        .expect("the temporary tool is adopted")
        .name
        .clone();
    env.turn(
        &session,
        Action::Call {
            pause: false,
            name: Some(tool.clone()),
        },
    )
    .await;
    let events = chain_events(&session, "main", ..).await.unwrap();
    let (request_id, call_id) = events
        .iter()
        .rev()
        .find_map(|event| match &event.kind {
            EventKind::ToolUse(data) if data.call.name == tool => {
                Some((data.request_id.clone(), data.call.id.clone()))
            }
            _ => None,
        })
        .expect("the temporary call was written");
    let read = || {
        temporary(
            &session,
            "session.tool.get",
            json!({
                "sessionId": session.id(),
                "branchId": "main",
                "requestId": request_id,
                "callId": call_id,
            }),
        )
    };
    let expected = json!({
        "serverId": format!("temporary:{binding}:client"),
        "toolName": "lookup/item",
    });
    assert_eq!(read().await.unwrap()["call"]["call"]["mcp"], expected);
    let deleted = env.remote.deletes.load(Ordering::SeqCst);
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(31)).await;
    tokio::time::resume();
    tokio::time::timeout(FLOW_GUARD, async {
        while env.remote.deletes.load(Ordering::SeqCst) == deleted {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the abandoned temporary binding expires");
    assert_eq!(
        temporary(
            &session,
            "session.mcp_temporary.renew",
            json!({"bindingId":binding}),
        )
        .await
        .unwrap_err()
        .data
        .unwrap()
        .app_error,
        "mcp_binding_missing"
    );
    assert_eq!(read().await.unwrap()["call"]["call"]["mcp"], expected);
    env.close().await;
}

#[tokio::test]
async fn temporary_mcp_failed_setup_cleans_up_and_an_abandoned_binding_expires() {
    let env = Env::new().await;
    let session = env.session(false, PermissionPreset::FullAccess).await;
    ready(env.agent.root(), &session).await;
    let failed_id = uuid::Uuid::new_v4().to_string();
    let refused = temporary(&session,"session.mcp_temporary.attach",json!({"bindingId":failed_id,"servers":{"client":configuration("http://127.0.0.1:1/mcp","unused")}})).await.unwrap_err();
    assert_eq!(refused.data.unwrap().app_error, "mcp_binding_failed");
    assert_eq!(
        temporary(
            &session,
            "session.mcp_temporary.renew",
            json!({"bindingId":failed_id})
        )
        .await
        .unwrap_err()
        .data
        .unwrap()
        .app_error,
        "mcp_binding_missing"
    );
    let binding = uuid::Uuid::new_v4().to_string();
    let input =
        json!({"bindingId":binding,"servers":{"client":configuration(&env.url,"temporary")}});
    temporary(&session, "session.mcp_temporary.attach", input.clone())
        .await
        .unwrap();
    let deleted = env.remote.deletes.load(Ordering::SeqCst);
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(31)).await;
    tokio::time::resume();
    tokio::time::timeout(FLOW_GUARD, async {
        while env.remote.deletes.load(Ordering::SeqCst) == deleted {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("abandoned MCP resources must expire");
    assert_eq!(
        temporary(
            &session,
            "session.mcp_temporary.renew",
            json!({"bindingId":binding})
        )
        .await
        .unwrap_err()
        .data
        .unwrap()
        .app_error,
        "mcp_binding_missing"
    );
    temporary(&session, "session.mcp_temporary.attach", input)
        .await
        .unwrap();
    let deleted = env.remote.deletes.load(Ordering::SeqCst);
    session.close().await.unwrap();
    assert_eq!(
        env.remote.deletes.load(Ordering::SeqCst),
        deleted + 2,
        "closing the Session disposes both configured and temporary connections"
    );
    env.close().await;
}

#[tokio::test]
async fn hinted_mcp_tools_of_one_batch_overlap_and_an_unhinted_one_runs_alone() {
    let env = Env::new().await;
    env.remote.ordering.store(true, Ordering::SeqCst);
    let session = env.session(false, PermissionPreset::FullAccess).await;
    ready(env.agent.root(), &session).await;
    env.turn(&session, Action::Batch(vec!["peek/a", "peek/b"]))
        .await;
    let settled = results(&session).await;
    let last = settled.last().unwrap();
    assert!(last.contains("peeked"), "{last}");
    assert_eq!(
        env.remote.peek_peak.load(Ordering::SeqCst),
        2,
        "the two hinted calls are inside the server at the same time"
    );
    env.close().await;
}

#[tokio::test]
async fn an_unhinted_mcp_tool_orders_its_calls_beside_the_hinted_ones() {
    let env = Env::new().await;
    env.remote.ordering.store(true, Ordering::SeqCst);
    let session = env.session(false, PermissionPreset::FullAccess).await;
    ready(env.agent.root(), &session).await;
    env.turn(&session, Action::Batch(vec!["peek/c", "peek/d", "peek/a"]))
        .await;
    let settled = results(&session).await;
    assert!(settled.last().unwrap().contains("peeked"));
    assert_eq!(
        env.remote.peek_peak.load(Ordering::SeqCst),
        1,
        "an unhinted tool never shares a step"
    );
    env.close().await;
}

async fn state(root: &Ctx, session: &Session, expected: McpSourceState) {
    wait_mcp_state(root, session, FLOW_GUARD, |state| {
        (state.servers.get("docs") == Some(&expected)).then_some(())
    })
    .await;
}

#[tokio::test]
async fn project_discovery_does_not_connect_until_the_user_enables_it() {
    let env = Env::new().await;
    let mut project = configuration(&env.url, "project");
    project["enabled"] = json!(true);
    env.update(
        SettingsScope::Project(1),
        "docs",
        McpChange::Put(serde_json::from_value(project).unwrap()),
    )
    .await;
    let file = env.home.join("project/.mcp.json");
    let written = std::fs::read(&file).unwrap();
    let session = env.session(true, PermissionPreset::FullAccess).await;
    state(env.agent.root(), &session, McpSourceState::Disabled).await;
    assert_eq!(
        env.remote.initializes.load(Ordering::SeqCst),
        0,
        "opening a workspace ran its MCP server"
    );

    env.update(
        SettingsScope::Project(1),
        "docs",
        McpChange::SetEnabled(true),
    )
    .await;
    let enabled = ready(env.agent.root(), &session).await;
    assert_eq!(env.remote.initializes.load(Ordering::SeqCst), 1);
    assert_eq!(std::fs::read(&file).unwrap(), written);
    env.update(
        SettingsScope::Project(1),
        "docs",
        McpChange::Put(serde_json::from_value(configuration(&env.url, "edited")).unwrap()),
    )
    .await;
    until(env.agent.root(), &session, |state| {
        matches!(state.servers.get("docs"), Some(McpSourceState::Ready { version }) if version != &enabled)
    })
    .await;
    assert_eq!(env.remote.initializes.load(Ordering::SeqCst), 2);
    env.close().await;
}

#[tokio::test]
async fn enabled_project_entry_serves_tools_and_disabling_stops_it_in_every_session() {
    let env = Env::new().await;
    env.update(
        SettingsScope::Project(1),
        "docs",
        McpChange::Put(serde_json::from_value(configuration(&env.url, "project")).unwrap()),
    )
    .await;
    env.update(
        SettingsScope::Project(1),
        "docs",
        McpChange::SetEnabled(true),
    )
    .await;
    let session = env.session(true, PermissionPreset::FullAccess).await;
    ready(env.agent.root(), &session).await;
    env.turn(
        &session,
        Action::Call {
            pause: false,
            name: None,
        },
    )
    .await;
    assert!(
        results(&session)
            .await
            .last()
            .unwrap()
            .contains("project:8")
    );
    let other = env.session(true, PermissionPreset::FullAccess).await;
    ready(env.agent.root(), &other).await;
    assert_eq!(env.remote.initializes.load(Ordering::SeqCst), 2);

    *env.model.actions.lock().unwrap() = VecDeque::from([
        Action::Call {
            pause: true,
            name: None,
        },
        Action::Text,
    ]);
    session
        .submit("pause".into(), InputMode::Queue, "main")
        .await
        .unwrap();
    tokio::time::timeout(FLOW_GUARD, env.model.entered.notified())
        .await
        .unwrap();
    env.update(
        SettingsScope::Project(1),
        "docs",
        McpChange::SetEnabled(false),
    )
    .await;
    assert_eq!(
        env.remote.deletes.load(Ordering::SeqCst),
        2,
        "disabling returned before every Session's generation closed"
    );
    state(env.agent.root(), &other, McpSourceState::Disabled).await;
    adopted(&other, None).await;
    env.model.release.notify_one();
    tokio::time::timeout(FLOW_GUARD, session.idle("main"))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        env.remote.calls.lock().unwrap().len(),
        1,
        "a disabled server received a call"
    );
    assert!(results(&session).await.last().unwrap().contains("isError"));
    state(env.agent.root(), &session, McpSourceState::Disabled).await;
    env.close().await;
}

#[tokio::test]
async fn expansion_from_the_daemon_environment_at_connect() {
    let env = Env::with_config(
        |_, _| {},
        |url, _| {
            unsafe {
                std::env::set_var("MCP_TEST_952_URL", url);
                std::env::set_var("MCP_TEST_952_TOKEN", "made-up-token");
            }
            json!({"mcpServers":{"docs":{
                "type":"http",
                "url":"${MCP_TEST_952_URL}",
                "auth":{"type":"bearer","token":"${MCP_TEST_952_TOKEN}"}
            }}})
        },
    )
    .await;
    let session = env.session(false, PermissionPreset::FullAccess).await;
    ready(env.agent.root(), &session).await;
    let seen = env.remote.seen();
    assert!(
        seen.iter()
            .any(|(_, authorization)| authorization == "Bearer made-up-token"),
        "the connection did not carry the expanded bearer token: {seen:?}"
    );
    env.close().await;
}

#[tokio::test]
async fn expansion_in_the_user_document_is_not_guarded() {
    let env = Env::with_config(
        |_, _| {},
        |url, _| {
            unsafe {
                std::env::set_var("DIMCODE_TEST_952_USER_TOKEN", "made-up-user-value");
            }
            json!({"mcpServers":{"docs":{
                "type":"http",
                "url":url,
                "headers":{"X-Generation":"${DIMCODE_TEST_952_USER_TOKEN}"}
            }}})
        },
    )
    .await;
    let session = env.session(false, PermissionPreset::FullAccess).await;
    ready(env.agent.root(), &session).await;
    assert!(
        env.remote
            .seen
            .lock()
            .unwrap()
            .iter()
            .any(|(generation, _)| generation == "made-up-user-value"),
        "the user entry did not expand the protected name"
    );
    env.close().await;
}

#[tokio::test]
async fn expansion_in_a_workspace_document_is_guarded() {
    unsafe {
        std::env::set_var(
            "DIMCODE_TEST_952_WORKSPACE_TOKEN",
            "made-up-workspace-value",
        );
    }
    let env = Env::new().await;
    env.update(
        SettingsScope::Project(1),
        "docs",
        McpChange::Put(
            serde_json::from_value(json!({
                "type":"http",
                "url":env.url,
                "headers":{"X-Generation":"${DIMCODE_TEST_952_WORKSPACE_TOKEN}"}
            }))
            .unwrap(),
        ),
    )
    .await;
    env.update(
        SettingsScope::Project(1),
        "docs",
        McpChange::SetEnabled(true),
    )
    .await;
    let session = env.session(true, PermissionPreset::FullAccess).await;
    ready(env.agent.root(), &session).await;
    let seen = env.remote.seen();
    assert!(
        seen.iter().any(|(generation, _)| generation.is_empty()),
        "the workspace entry did not empty the protected name: {seen:?}"
    );
    assert!(
        !seen
            .iter()
            .any(|(generation, _)| generation == "made-up-workspace-value"),
        "the workspace entry expanded the protected name"
    );
    env.close().await;
}

#[tokio::test]
async fn a_type_array_tool_registers_calls_and_stores_the_canonical_form() {
    let env = Env::new().await;
    env.remote.nullable.store(true, Ordering::SeqCst);
    let session = env.session(false, PermissionPreset::FullAccess).await;
    ready(env.agent.root(), &session).await;
    let canonical = json!({
        "type": "object",
        "properties": {"space_id": {"anyOf": [{"type": "string"}, {"type": "null"}]}},
        "required": ["space_id"]
    });
    env.turn(&session, Action::Text).await;
    let sent = env.model.requests.lock().unwrap()[0].clone();
    let spaces = declared(sent.tools.as_ref().unwrap(), "spaces");
    assert_eq!(
        serde_json::to_value(&spaces.input_schema).unwrap(),
        canonical
    );
    env.turn(
        &session,
        Action::Call {
            pause: false,
            name: Some(spaces.name.clone()),
        },
    )
    .await;
    assert!(
        results(&session)
            .await
            .last()
            .unwrap()
            .contains("spaces-ok")
    );
    let history = chain_events(&session, "main", ..).await.unwrap();
    let called = history
        .iter()
        .rev()
        .find_map(|event| match &event.kind {
            EventKind::ModelCall(data) => Some(data.request.clone()),
            _ => None,
        })
        .unwrap();
    assert_eq!(
        serde_json::to_value(&declared(called.tools.as_ref().unwrap(), "spaces").input_schema)
            .unwrap(),
        canonical,
        "the stored request carries the canonical form"
    );
    env.close().await;
}

#[tokio::test]
async fn a_refused_tool_schema_names_the_tool_and_the_path_and_publishes_no_tool() {
    let env = Env::new().await;
    env.remote.broken.store(true, Ordering::SeqCst);
    let session = env.session(false, PermissionPreset::FullAccess).await;
    let message = failure(env.agent.root(), &session).await;
    for part in [
        "invalid MCP server response:",
        "tool broken",
        "inputSchema.properties.x.type[1]",
        "unknown variant `file`",
    ] {
        assert!(message.contains(part), "missing {part:?}: {message}");
    }
    env.turn(&session, Action::Text).await;
    let request = env.model.requests.lock().unwrap()[0].clone();
    assert!(
        request.tools.as_ref().unwrap().iter().all(|tool| {
            tool.metadata
                .as_ref()
                .and_then(|metadata| metadata.mcp_original_tool_name.as_deref())
                != Some("broken")
        }),
        "a refused page must publish no tool"
    );
    env.close().await;
}

#[tokio::test]
async fn a_temporary_binding_refusal_names_the_tool_and_the_path() {
    let env = Env::new().await;
    env.remote.broken.store(true, Ordering::SeqCst);
    let session = env.session(false, PermissionPreset::FullAccess).await;
    let binding = uuid::Uuid::new_v4().to_string();
    let input =
        json!({"bindingId":binding,"servers":{"client":configuration(&env.url,"temporary")}});
    let error = temporary(&session, "session.mcp_temporary.attach", input)
        .await
        .unwrap_err();
    assert_eq!(error.data.as_ref().unwrap().app_error, "mcp_binding_failed");
    assert!(
        error
            .message
            .starts_with("Temporary MCP server initialization or connection failed: "),
        "{}",
        error.message
    );
    for part in [
        "invalid MCP server response:",
        "tool broken",
        "inputSchema.properties.x.type[1]",
        "unknown variant `file`",
    ] {
        assert!(
            error.message.contains(part),
            "missing {part:?}: {}",
            error.message
        );
    }
    env.close().await;
}

#[tokio::test]
async fn closing_one_session_drains_only_its_connections_with_retained_requests() {
    let env = Env::new().await;
    let first = env.session(false, PermissionPreset::FullAccess).await;
    let second = env.session(false, PermissionPreset::FullAccess).await;
    ready(env.agent.root(), &first).await;
    ready(env.agent.root(), &second).await;
    assert_eq!(env.remote.initializes.load(Ordering::SeqCst), 2);
    env.turn(
        &first,
        Action::Call {
            pause: false,
            name: None,
        },
    )
    .await;
    let retained = env.model.requests.lock().unwrap()[0].clone();
    first.close().await.unwrap();
    assert_eq!(env.remote.deletes.load(Ordering::SeqCst), 1);
    assert!(first.session_service::<McpSession>().is_err());
    env.turn(
        &second,
        Action::Call {
            pause: false,
            name: None,
        },
    )
    .await;
    assert!(results(&second).await.last().unwrap().contains("one:8"));
    assert_eq!(
        env.remote.initializes.load(Ordering::SeqCst),
        2,
        "closing a sibling must not reconnect this Session"
    );
    assert_eq!(env.remote.deletes.load(Ordering::SeqCst), 1);
    drop(retained);
    env.close().await;
}

#[tokio::test]
async fn bound_model_request_keeps_old_connection_while_next_request_uses_replacement() {
    let env = Env::new().await;
    let session = env.session(false, PermissionPreset::FullAccess).await;
    let v1 = ready(env.agent.root(), &session).await;
    env.model.actions.lock().unwrap().extend([
        Action::Call {
            pause: true,
            name: None,
        },
        Action::Text,
    ]);
    session
        .submit("go".into(), InputMode::Queue, "main")
        .await
        .unwrap();
    tokio::time::timeout(FLOW_GUARD, env.model.entered.notified())
        .await
        .unwrap();
    let declarations = env.model.requests.lock().unwrap()[0].tools.clone().unwrap();
    assert_eq!(declarations.len(), 2);
    assert_ne!(declarations[0].name, declarations[1].name);
    assert!(declarations.iter().all(|t| {
        t.name.len() <= 64
            && t.name
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-')
    }));
    env.update(
        SettingsScope::User,
        "docs",
        McpChange::Put(serde_json::from_value(configuration(&env.url, "two")).unwrap()),
    )
    .await;
    until(env.agent.root(), &session, |state| {
        matches!(state.servers.get("docs"), Some(McpSourceState::Ready { version }) if version != &v1)
    })
    .await;
    ready(env.agent.root(), &session).await;
    assert_eq!(
        env.remote.deletes.load(Ordering::SeqCst),
        0,
        "the bound request owns V1"
    );
    env.model.release.notify_one();
    tokio::time::timeout(FLOW_GUARD, session.idle("main"))
        .await
        .unwrap()
        .unwrap();
    assert!(results(&session).await[0].contains("one:8"));
    env.turn(
        &session,
        Action::Call {
            pause: false,
            name: None,
        },
    )
    .await;
    assert!(results(&session).await.last().unwrap().contains("two:8"));
    assert_eq!(
        *env.remote.calls.lock().unwrap(),
        vec!["lookup/item", "lookup/item"]
    );
    tokio::time::timeout(FLOW_GUARD, async {
        while env.remote.deletes.load(Ordering::SeqCst) < 1 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    env.close().await;
}

#[tokio::test]
async fn project_visibility_disable_refresh_failure_and_permission_use_real_sources() {
    let env = Env::new().await;
    env.update(
        SettingsScope::Project(1),
        "docs",
        McpChange::Put(
            serde_json::from_value(json!({"type":"http","url":env.url,"enabled":false})).unwrap(),
        ),
    )
    .await;
    let user = env.session(false, PermissionPreset::FullAccess).await;
    ready(env.agent.root(), &user).await;
    let project = env.session(true, PermissionPreset::FullAccess).await;
    let view = project.session_service::<McpSession>().unwrap();
    until(env.agent.root(), &project, |state| {
        state.servers.get("docs") == Some(&McpSourceState::Disabled)
    })
    .await;
    env.update(SettingsScope::Project(1), "docs", McpChange::Remove)
        .await;
    ready(env.agent.root(), &project).await;
    assert_eq!(
        env.remote.initializes.load(Ordering::SeqCst),
        2,
        "Sessions own distinct user connections"
    );
    let denied = env.session(false, PermissionPreset::ReadOnly).await;
    ready(env.agent.root(), &denied).await;
    env.turn(
        &denied,
        Action::Call {
            pause: false,
            name: None,
        },
    )
    .await;
    assert!(
        env.remote.calls.lock().unwrap().is_empty(),
        "unknown MCP risk must not bypass Approval"
    );
    assert!(results(&denied).await.last().unwrap().contains("isError"));
    let old_name = env.model.requests.lock().unwrap()[0]
        .tools
        .as_ref()
        .unwrap()[0]
        .name
        .clone();
    env.update(SettingsScope::User, "docs", McpChange::SetEnabled(false))
        .await;
    adopted(&user, None).await;
    env.turn(
        &user,
        Action::Call {
            pause: false,
            name: Some(old_name),
        },
    )
    .await;
    assert!(env.remote.calls.lock().unwrap().is_empty());
    assert!(
        env.model
            .requests
            .lock()
            .unwrap()
            .last()
            .unwrap()
            .tools
            .as_ref()
            .unwrap()
            .is_empty()
    );
    let events = chain_events(&user, "main", ..).await.unwrap();
    let model_calls = events
        .iter()
        .filter(|event| matches!(&event.kind, EventKind::ModelCall(_)))
        .count();
    assert!(
        model_calls >= 2,
        "the model is asked again in the same turn: {events:?}"
    );
    assert!(
        events.iter().any(|event| matches!(
            &event.kind,
            EventKind::ToolResult(batch) if batch.results.iter().any(|entry|
                entry.result.is_error == Some(true) && serde_json::to_string(&entry.result.content).unwrap().contains("Unknown tool")
            )
        )),
        "the unoffered call settles as an error result: {events:?}"
    );
    assert!(
        !events.iter().any(|event| matches!(
            &event.kind,
            EventKind::TurnEnd(data) if matches!(&data.outcome, TurnOutcome::Failed { .. })
        )),
        "the turn no longer fails: {events:?}"
    );
    env.update(SettingsScope::User, "docs", McpChange::SetEnabled(true))
        .await;
    ready(env.agent.root(), &user).await;
    env.remote.invalid.store(true, Ordering::SeqCst);
    user.session_service::<McpSession>()
        .unwrap()
        .refresh()
        .unwrap();
    adopted(&user, None).await;
    assert!(matches!(
        user.session_service::<McpSession>()
            .unwrap()
            .state()
            .servers["docs"],
        McpSourceState::Failed { .. }
    ));
    env.remote.invalid.store(false, Ordering::SeqCst);
    user.session_service::<McpSession>()
        .unwrap()
        .refresh()
        .unwrap();
    ready(env.agent.root(), &user).await;
    env.turn(
        &user,
        Action::Call {
            pause: false,
            name: None,
        },
    )
    .await;
    assert!(results(&user).await.last().unwrap().contains("one:8"));
    let connections = env.remote.initializes.load(Ordering::SeqCst);
    project.close().await.unwrap();
    assert!(view.state().closed);
    assert!(view.refresh().is_err());
    env.turn(
        &user,
        Action::Call {
            pause: false,
            name: None,
        },
    )
    .await;
    assert!(results(&user).await.last().unwrap().contains("one:8"));
    assert_eq!(
        env.remote.initializes.load(Ordering::SeqCst),
        connections,
        "closing one Session must not interrupt another Session's connection"
    );
    env.close().await;
}

#[tokio::test]
async fn a_refresh_during_a_failed_start_keeps_its_cooldown() {
    let env = Env::new().await;
    env.remote.refuse_start.store(true, Ordering::SeqCst);
    let session = env.session(false, PermissionPreset::FullAccess).await;
    let view = session.session_service::<McpSession>().unwrap();
    failure(env.agent.root(), &session).await;
    assert_eq!(
        env.remote.initializes.load(Ordering::SeqCst),
        1,
        "the first discovery"
    );
    let started = std::time::Instant::now();
    for _ in 0..5 {
        view.refresh().unwrap();
        tokio::time::sleep(Duration::from_millis(40)).await;
    }
    assert_eq!(
        env.remote.initializes.load(Ordering::SeqCst),
        1,
        "five refreshes during the one-second cooldown reached the server again, \
         in {:?}",
        started.elapsed()
    );
    tokio::time::timeout(FLOW_GUARD, async {
        while env.remote.initializes.load(Ordering::SeqCst) < 2 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the attempt after the cooldown reaches the server");
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(
        env.remote.initializes.load(Ordering::SeqCst),
        2,
        "exactly one attempt follows the cooldown"
    );
    env.close().await;
}

#[tokio::test]
async fn a_refresh_after_a_failed_discovery_starts_a_new_generation() {
    let env = Env::new().await;
    env.remote.fail_listing.store(true, Ordering::SeqCst);
    let session = env.session(false, PermissionPreset::FullAccess).await;
    let message = failure(env.agent.root(), &session).await;
    assert!(
        message.contains("request failed"),
        "the listing failed on a connected server: {message}"
    );
    assert_eq!(
        env.remote.initializes.load(Ordering::SeqCst),
        1,
        "the first discovery initialized"
    );
    env.remote.fail_listing.store(false, Ordering::SeqCst);
    session
        .session_service::<McpSession>()
        .unwrap()
        .refresh()
        .unwrap();
    tokio::time::timeout(FLOW_GUARD, async {
        while env.remote.initializes.load(Ordering::SeqCst) < 2 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the refresh starts a new generation");
    ready(env.agent.root(), &session).await;
    env.close().await;
}

#[tokio::test]
async fn unreadable_catalog_preserves_adopted_tools_until_a_valid_update() {
    let env = Env::new().await;
    let session = env.session(true, PermissionPreset::FullAccess).await;
    let view = session.session_service::<McpSession>().unwrap();
    let mut version = ready(env.agent.root(), &session).await;
    for (path, disconnect) in [
        (env.home.join("mcp.json"), false),
        (env.home.join("project/.mcp.json"), true),
    ] {
        let original = std::fs::read(&path).ok();
        std::fs::write(&path, "{ invalid json").unwrap();
        view.refresh().unwrap();
        until(env.agent.root(), &session, |state| {
            state.catalog_error.is_some()
        })
        .await;
        assert_eq!(
            view.state().servers.get("docs"),
            Some(&McpSourceState::Ready {
                version: version.clone()
            }),
            "a catalog read error is not an empty or disabled source"
        );
        adopted(&session, Some(&version)).await;
        env.turn(
            &session,
            Action::Call {
                pause: false,
                name: None,
            },
        )
        .await;
        assert!(results(&session).await.last().unwrap().contains("one:8"));
        assert_eq!(env.remote.initializes.load(Ordering::SeqCst), 1);

        if disconnect {
            env.directory
                .disconnect(
                    SettingsScope::User,
                    "docs".into(),
                    &CancellationToken::new(),
                )
                .await
                .unwrap();
            adopted(&session, None).await;
            assert!(matches!(
                view.state().servers["docs"],
                McpSourceState::Failed { .. }
            ));
            assert!(view.state().catalog_error.is_some());
        }
        if let Some(original) = original {
            std::fs::write(&path, original).unwrap();
        } else {
            std::fs::remove_file(&path).unwrap();
        }
        view.refresh().unwrap();
        until(env.agent.root(), &session, |state| {
            state.catalog_error.is_none()
                && matches!(
                    state.servers.get("docs"),
                    Some(McpSourceState::Ready { version: current }) if current != &version
                )
        })
        .await;
        version = ready(env.agent.root(), &session).await;
    }
    std::fs::write(env.home.join("mcp.json"), r#"{"mcpServers":{}}"#).unwrap();
    view.refresh().unwrap();
    adopted(&session, None).await;
    assert!(view.state().catalog_error.is_none());
    assert!(view.state().servers.is_empty());
    env.close().await;
}

#[tokio::test]
async fn disabling_an_entry_whose_project_file_is_unreadable_withdraws_it() {
    let env = Env::new().await;
    env.update(
        SettingsScope::Project(1),
        "docs",
        McpChange::Put(serde_json::from_value(configuration(&env.url, "project")).unwrap()),
    )
    .await;
    env.update(
        SettingsScope::Project(1),
        "docs",
        McpChange::SetEnabled(true),
    )
    .await;
    let record = env.home.join("mcp-projects.json");
    let granted = std::fs::read(&record).unwrap();
    let session = env.session(true, PermissionPreset::FullAccess).await;
    let view = session.session_service::<McpSession>().unwrap();
    ready(env.agent.root(), &session).await;

    let file = env.home.join("project/.mcp.json");
    let written = std::fs::read(&file).unwrap();
    std::fs::write(&file, "{ invalid json").unwrap();
    view.refresh().unwrap();
    until(env.agent.root(), &session, |state| {
        state.catalog_error.is_some()
    })
    .await;
    ready(env.agent.root(), &session).await;
    env.directory
        .update(
            SettingsScope::Project(1),
            "unreadable".into(),
            "docs".into(),
            McpChange::SetEnabled(false),
            &CancellationToken::new(),
        )
        .await
        .unwrap();
    assert_eq!(
        env.remote.deletes.load(Ordering::SeqCst),
        1,
        "a disabled server kept running while its project file was unreadable"
    );
    state(env.agent.root(), &session, McpSourceState::Disabled).await;
    adopted(&session, None).await;
    assert_eq!(std::fs::read(&file).unwrap(), b"{ invalid json");

    std::fs::write(&record, granted).unwrap();
    std::fs::write(&file, written).unwrap();
    env.directory
        .catalog(Some(1), &CancellationToken::new())
        .await
        .unwrap();
    ready(env.agent.root(), &session).await;
    assert!(view.state().catalog_error.is_none());
    assert_eq!(env.remote.initializes.load(Ordering::SeqCst), 2);
    env.close().await;
}

#[tokio::test]
async fn a_closing_session_starts_no_connection() {
    let env = Env::new().await;
    env.update(
        SettingsScope::Project(1),
        "docs",
        McpChange::Put(serde_json::from_value(configuration(&env.url, "project")).unwrap()),
    )
    .await;
    let session = env.session(true, PermissionPreset::FullAccess).await;
    state(env.agent.root(), &session, McpSourceState::Disabled).await;
    *env.model.actions.lock().unwrap() = VecDeque::from([Action::Hold]);
    session
        .submit("hold".into(), InputMode::Queue, "main")
        .await
        .unwrap();
    tokio::time::timeout(FLOW_GUARD, env.model.entered.notified())
        .await
        .unwrap();
    let closing = session.close();
    env.update(
        SettingsScope::Project(1),
        "docs",
        McpChange::SetEnabled(true),
    )
    .await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(
        env.remote.initializes.load(Ordering::SeqCst),
        0,
        "a closing Session connected an MCP server"
    );
    env.model.release.notify_one();
    tokio::time::timeout(FLOW_GUARD, closing)
        .await
        .unwrap()
        .unwrap();
    env.close().await;
}

#[tokio::test]
async fn slow_source_isolated_notifications_adopt_and_disconnect_withdraws_without_replay() {
    let env = Env::new().await;
    env.remote.hold.store(true, Ordering::SeqCst);
    env.update(
        SettingsScope::User,
        "slow",
        McpChange::Put(serde_json::from_value(configuration(&env.url, "slow")).unwrap()),
    )
    .await;
    let session = tokio::time::timeout(
        Duration::from_secs(2),
        env.session(false, PermissionPreset::FullAccess),
    )
    .await
    .unwrap();
    let v1 = ready(env.agent.root(), &session).await;
    tokio::time::timeout(FLOW_GUARD, env.remote.listing.notified())
        .await
        .unwrap();
    let view = session.session_service::<McpSession>().unwrap();
    assert_eq!(view.state().servers["slow"], McpSourceState::Connecting);
    env.turn(
        &session,
        Action::Call {
            pause: false,
            name: None,
        },
    )
    .await;
    assert!(results(&session).await[0].contains("one:8"));

    env.update(SettingsScope::User, "slow", McpChange::SetEnabled(false))
        .await;
    until(env.agent.root(), &session, |state| {
        state.servers.get("slow") == Some(&McpSourceState::Disabled)
    })
    .await;
    env.remote.release.notify_one();
    assert_eq!(
        ready(env.agent.root(), &session).await,
        v1,
        "another source's configuration must not replace docs"
    );

    tokio::time::timeout(FLOW_GUARD, async {
        while env.remote.events.receiver_count() == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    env.remote.revision.store(1, Ordering::SeqCst);
    env.remote
        .events
        .send(json!({"jsonrpc":"2.0","method":"notifications/tools/list_changed"}).to_string())
        .unwrap();
    until(env.agent.root(), &session, |state| {
        matches!(
            state.servers.get("docs"),
            Some(McpSourceState::Ready { version }) if version != &v1
        )
    })
    .await;
    ready(env.agent.root(), &session).await;
    env.turn(
        &session,
        Action::Call {
            pause: false,
            name: None,
        },
    )
    .await;
    let declarations = env
        .model
        .requests
        .lock()
        .unwrap()
        .last()
        .unwrap()
        .tools
        .clone()
        .unwrap();
    assert_eq!(declarations.len(), 2, "cancelled slow list must not return");
    assert!(declarations[0].description.contains("revision 1"));
    let calls = env.remote.calls.lock().unwrap().len();
    env.directory
        .disconnect(
            SettingsScope::User,
            "docs".into(),
            &CancellationToken::new(),
        )
        .await
        .unwrap();
    adopted(&session, None).await;
    assert!(matches!(
        view.state().servers["docs"],
        McpSourceState::Failed { .. }
    ));
    assert_eq!(env.remote.calls.lock().unwrap().len(), calls);
    view.refresh().unwrap();
    ready(env.agent.root(), &session).await;
    env.turn(
        &session,
        Action::Call {
            pause: false,
            name: None,
        },
    )
    .await;
    assert_eq!(env.remote.calls.lock().unwrap().len(), calls + 1);
    env.close().await;
}

#[tokio::test]
async fn an_unpublished_session_never_starts_discovery() {
    let env = Env::with(|builder, remote| {
        let remote = remote.clone();
        builder.require_feature(
            Feature::new("FailAfterMcp").session("FailAfterMcp", move |names| {
                Ok(Box::new(FailAfterMcp::new(names, remote.clone())?))
            }),
        );
    })
    .await;
    let created = env
        .agent
        .create_session(
            SessionConfig {
                cwd: env.home.join("other").to_string_lossy().into(),
                tools: Some(vec![]),
                ..Default::default()
            },
            Default::default(),
        )
        .await;
    let error = created.err().expect("assembly fails").to_string();
    assert!(
        error.contains("assembly failed after McpSession"),
        "{error}"
    );
    assert_eq!(env.remote.initializes.load(Ordering::SeqCst), 0);
    env.close().await;
}

#[tokio::test]
async fn null_optional_members_from_a_file_load_and_run() {
    let env = Env::with_config(
        |_, _| {},
        |_, home| {
            json!({"mcpServers":{"docs":{
                "type": null,
                "command": "node",
                "args": [PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/mcp-reconnect.cjs"), "normal"],
                "cwd": home,
                "headers": null,
                "enabled": null,
                "auth": null,
                "oauth": null
            }}})
        },
    )
    .await;
    let session = env.session(false, PermissionPreset::FullAccess).await;
    ready(env.agent.root(), &session).await;
    env.turn(
        &session,
        Action::Call {
            pause: false,
            name: None,
        },
    )
    .await;
    assert!(results(&session).await.last().unwrap().contains("ok"));
    env.close().await;
}

#[tokio::test]
async fn a_broken_project_entry_shadows_no_user_server() {
    let env = Env::new().await;
    std::fs::write(
        env.home.join("project/.mcp.json"),
        json!({"mcpServers":{"docs":{"command":""}}}).to_string(),
    )
    .unwrap();
    let catalog = env
        .directory
        .catalog(Some(1), &CancellationToken::new())
        .await
        .unwrap();
    assert_eq!(catalog.servers["docs"].source, McpSource::User);
    assert_eq!(
        catalog
            .invalid
            .iter()
            .find(|entry| entry.id == "docs")
            .unwrap()
            .source,
        McpSource::Project(1)
    );
    let session = env.session(true, PermissionPreset::FullAccess).await;
    ready(env.agent.root(), &session).await;
    env.turn(
        &session,
        Action::Call {
            pause: false,
            name: None,
        },
    )
    .await;
    assert!(results(&session).await.last().unwrap().contains("one:8"));
    env.close().await;
}

#[tokio::test]
async fn a_broken_user_entry_shadows_no_project_server() {
    let env = Env::with_config(
        |_, _| {},
        |_, _| json!({"mcpServers":{"docs":{"command":""}}}),
    )
    .await;
    env.update(
        SettingsScope::Project(1),
        "docs",
        McpChange::Put(serde_json::from_value(configuration(&env.url, "project")).unwrap()),
    )
    .await;
    env.update(
        SettingsScope::Project(1),
        "docs",
        McpChange::SetEnabled(true),
    )
    .await;
    let catalog = env
        .directory
        .catalog(Some(1), &CancellationToken::new())
        .await
        .unwrap();
    assert_eq!(catalog.servers["docs"].source, McpSource::Project(1));
    assert_eq!(
        catalog
            .invalid
            .iter()
            .find(|entry| entry.id == "docs")
            .unwrap()
            .source,
        McpSource::User
    );
    let session = env.session(true, PermissionPreset::FullAccess).await;
    ready(env.agent.root(), &session).await;
    env.turn(
        &session,
        Action::Call {
            pause: false,
            name: None,
        },
    )
    .await;
    assert!(
        results(&session)
            .await
            .last()
            .unwrap()
            .contains("project:8")
    );
    env.close().await;
}

#[tokio::test]
async fn two_broken_entries_with_one_id_list_two_rows() {
    let env = Env::with_config(
        |_, _| {},
        |_, _| json!({"mcpServers":{"docs":{"command":""}}}),
    )
    .await;
    std::fs::write(
        env.home.join("project/.mcp.json"),
        json!({"mcpServers":{"docs":{"type":"ws","url":"wss://docs.test"}}}).to_string(),
    )
    .unwrap();
    let catalog = env
        .directory
        .catalog(Some(1), &CancellationToken::new())
        .await
        .unwrap();
    assert!(!catalog.servers.contains_key("docs"));
    let rows: Vec<_> = catalog
        .invalid
        .iter()
        .filter(|entry| entry.id == "docs")
        .collect();
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0].source, McpSource::User);
    assert_eq!(rows[1].source, McpSource::Project(1));
    assert_eq!(env.remote.initializes.load(Ordering::SeqCst), 0);
    env.close().await;
}

#[tokio::test]
async fn a_shadowed_user_server_closes_its_unused_connection() {
    let env = Env::new().await;
    let session = env.session(true, PermissionPreset::FullAccess).await;
    ready(env.agent.root(), &session).await;
    env.turn(&session, Action::Text).await;
    assert_eq!(env.remote.initializes.load(Ordering::SeqCst), 1);
    let mut shadow = configuration(&env.url, "project");
    shadow["enabled"] = json!(false);
    env.update(
        SettingsScope::Project(1),
        "docs",
        McpChange::Put(serde_json::from_value(shadow).unwrap()),
    )
    .await;
    until(env.agent.root(), &session, |state| {
        matches!(state.servers.get("docs"), Some(McpSourceState::Disabled))
    })
    .await;
    env.turn(&session, Action::Text).await;
    tokio::time::timeout(FLOW_GUARD, async {
        while env.remote.deletes.load(Ordering::SeqCst) < 1 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the unused user connection closes");
    assert_eq!(env.remote.initializes.load(Ordering::SeqCst), 1);
    env.close().await;
}

const TOOL_IMAGE: &str =
    "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mP8/x8AAwMCAO+jD1sAAAAASUVORK5CYII=";

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mcp_image_tool_results_reach_the_model_and_the_session_keeps_working() {
    use dim_agent_aimux::{AimuxModels, AimuxPlugin, ConfiguredModelsPlugin};
    tokio::time::timeout(Duration::from_secs(30), async {
        let requests: Arc<Mutex<Vec<Value>>> = Default::default();
        let seen = requests.clone();
        let router = Router::new().route(
            "/v1/chat/completions",
            post(move |Json(body): Json<Value>| {
                let seen = seen.clone();
                async move {
                    let tool_done = body["messages"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .any(|message| message["role"] == "tool");
                    let offered = body["tools"].as_array().map(|tools| {
                        tools
                            .iter()
                            .find_map(|tool| {
                                tool["function"]["name"]
                                    .as_str()
                                    .filter(|name| name.contains("screenshot"))
                                    .map(str::to_owned)
                            })
                    });
                    let (delta, finish) = match (tool_done, offered.flatten()) {
                        (true, _) => (json!({"content":"the screen shows one pixel"}), "stop"),
                        (false, None) => (json!({"content":"waiting for the tool"}), "stop"),
                        (false, Some(name)) => (
                            json!({"tool_calls":[{"index":0,"id":"call-image","type":"function","function":{"name":name,"arguments":"{}"}}]}),
                            "tool_calls",
                        ),
                    };
                    seen.lock().unwrap().push(body);
                    (
                        [("content-type", "text/event-stream")],
                        format!(
                            "data: {}\n\ndata: [DONE]\n\n",
                            json!({"id":"remote","choices":[{"index":0,"delta":delta,"finish_reason":finish}]})
                        ),
                    )
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/v1", listener.local_addr().unwrap());
        let stop = CancellationToken::new();
        let cancel = stop.clone();
        let http = tokio::spawn(async move {
            axum::serve(listener, router)
                .with_graceful_shutdown(cancel.cancelled_owned())
                .await
                .unwrap();
        });

        let remote = Remote::new();
        remote.images.store(true, Ordering::SeqCst);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mcp_url = format!("http://{}/mcp", listener.local_addr().unwrap());
        let mcp_stop = CancellationToken::new();
        let mcp_cancel = mcp_stop.clone();
        let mcp = tokio::spawn(
            axum::serve(
                listener,
                Router::new()
                    .route("/mcp", post(rpc).get(events).delete(delete))
                    .with_state(remote.clone()),
            )
            .with_graceful_shutdown(mcp_cancel.cancelled_owned())
            .into_future(),
        );

        let home = std::env::temp_dir().join(format!("dim-mcp-image-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(home.join("project")).unwrap();
        let home = home.canonicalize().unwrap();
        std::fs::write(
            home.join("mcp.json"),
            json!({"mcpServers":{"docs":configuration(&mcp_url, "one")}}).to_string(),
        )
        .unwrap();
        let models = Arc::new(
            AimuxModels::from_config(
                serde_json::from_value(json!({
                    "defaultModel":{"providerId":"local","modelId":"test-model"},
                    "providers":[{"id":"local","kind":"openai-compatible","baseUrl":url,
                        "models":[{"id":"test-model","contextWindow":128000,"maxOutputTokens":4096,
                            "config":{"maxTokens":4096,"temperature":0}}]}]
                }))
                .unwrap(),
            )
            .unwrap(),
        );
        let mut builder = AgentBuilder::new(AgentConfig {
            model: models.default_model().clone(),
            ..Default::default()
        });
        builder
            .session_value(Arc::new(HistoryRenderer::default()))
            .session_value(Arc::new(PrepareContextHost(Arc::new(IdentityContext))))
            .session_value(Arc::new(ContextModelHost(None)))
            .session_value(Arc::new(CompactionStrategyHost(None)));
        defaults::tool_host(&mut builder, Arc::new(MockTools));
        defaults::install_with_prompt_capability(
            &mut builder,
            dim_agent_capabilities::model_provider::ModelProviderPlugin::process,
        );
        dim_agent_capabilities::prompt_sources::install_fixed(
            &mut builder,
            Arc::new(EmptyPromptHost),
            Some(ConfigureUpdate {
                sources: vec![],
                model: Some(ModelSelection {
                    provider_id: "local".into(),
                    model_id: "test-model".into(),
                    capability_snapshot: None,
                    config: None,
                    metadata: None,
                }),
            }),
        );
        builder
            .session_value(Arc::new(dim_agent_capabilities::permission::PermissionRules::empty()));
        dim_agent_aimux::install(&mut builder);
        mcp::install(&mut builder);
        mcp_host_rows(&mut builder, &home);
        let database = home.join("dimcode.sqlite");
        builder.plugin(move |_| {
            let storage = dim_app_server::storage::SqliteStoragePlugin::new(database.clone());
            Ok(Box::new(storage))
        });
        builder.plugin(|_| {
            let catalog = dim_app_server::catalog();
            let build = Build::default();
            let names = Names::copy(&catalog, &build);
            let plugin = dim_app_server::storage::SessionStorePlugin::new(&names, 0)?;
            Ok(Box::new(plugin))
        });
        builder
            .plugin(|names| Ok(Box::new(AimuxPlugin::with_files(names.key()?))))
            .plugin(move |_| Ok(Box::new(ConfiguredModelsPlugin(models.clone()))));
        let agent = MinimalHost::start_with(&builder, |root, _| {
            root.provide(credentials_host(BTreeSet::new()))
            .map_err(|error| AgentError::Build(error.to_string()))?;
            Ok(())
        })
        .await
        .unwrap();
        authorize_project(&agent, &home).await;

        let session = agent
            .create_session(SessionConfig {
                cwd: home.join("project").to_string_lossy().into(),
                tools: Some(vec![]),
                model: ModelSelection {
                    provider_id: "local".into(),
                    model_id: "test-model".into(),
                    capability_snapshot: None,
                    config: None,
                    metadata: None,
                },
                permission_policy: PermissionPolicy {
                    preset: PermissionPreset::FullAccess,
                    ..Default::default()
                },
                ..Default::default()
            }, Default::default())
            .await
            .unwrap();
        let store = agent
            .root()
            .get::<dim_app_server::storage::SessionStore>()
            .unwrap();
        let default = SessionConfig::default();
        store
            .timeline_store()
            .create_session(session.id(), &default)
            .await
            .unwrap();
        ready(agent.root(), &session).await;
        let mut ran = false;
        for _ in 0..3 {
            session
                .submit("capture the screen".into(), InputMode::Queue, "main")
                .await
                .unwrap();
            session.idle("main").await.unwrap();
            let events = chain_events(&session, "main", ..).await.unwrap();
            let ended = events
                .iter()
                .rev()
                .find(|event| matches!(event.kind, EventKind::TurnEnd(_)))
                .unwrap();
            assert!(
                matches!(
                    ended.kind,
                    EventKind::TurnEnd(TurnEndData { outcome: TurnOutcome::Completed { .. }, .. })
                ),
                "{:?}",
                events
                    .iter()
                    .filter_map(|event| match &event.kind {
                        EventKind::ModelOutputEnd(data) => Some(&data.outcome),
                        _ => None,
                    })
                    .collect::<Vec<_>>()
            );
            ran = events.iter().any(|event| {
                matches!(&event.kind, EventKind::ToolResult(data)
                    if matches!(&data.results[0].result.content, ToolContent::Blocks(blocks)
                        if blocks.iter().any(|block| matches!(block, ToolContentBlock::Image { .. }))))
            });
            if ran {
                break;
            }
        }
        assert!(ran, "the MCP image tool ran and the stored tool result keeps the image");
        let events = chain_events(&session, "main", ..).await.unwrap();
        let result = events.iter().find_map(|event| match &event.kind {
            EventKind::ToolResult(data) => Some(&data.results[0].result),
            _ => None,
        }).unwrap();
        assert_eq!(result.is_error, Some(false));
        assert_eq!(result.structured_content, Some(JsonObject::from_iter([("capture".into(), json!("complete"))])));
        let ToolContent::Blocks(blocks) = &result.content else { panic!("expected image tool blocks") };
        assert!(matches!(&blocks[..], [ToolContentBlock::Text {text}, ToolContentBlock::Text {text: omitted}, ToolContentBlock::Image {source}, ToolContentBlock::Text {text: structured}]
            if text == "screenshot captured" && omitted == "[Image omitted: the image cannot be sent to this model.]" && source.source_type == ImageSourceType::File && structured == r#"{"capture":"complete"}"#), "{blocks:?}");
        let bodies = requests.lock().unwrap().clone();
        let next = bodies
            .iter()
            .rev()
            .find(|body| {
                body["messages"]
                    .as_array()
                    .is_some_and(|messages| messages.iter().any(|message| message["role"] == "tool"))
            })
            .unwrap();
        let tool = next["messages"]
            .as_array()
            .unwrap()
            .iter()
            .find(|message| message["role"] == "tool")
            .unwrap();
        let content = tool["content"].as_str().unwrap();
        assert!(content.contains("screenshot captured"), "{tool}");
        assert!(content.contains("[Image omitted: the image cannot be sent to this model.]"), "{tool}");
        assert!(content.contains("[Image: sent in the following user message as tool output.]"), "{tool}");
        assert!(next.to_string().contains(TOOL_IMAGE), "the model receives the pixels: {next}");
        assert!(!next.to_string().contains("img:"), "a vision model needs no reference: {next}");
        let image = next["messages"].as_array().unwrap().last().unwrap();
        assert_eq!(image["role"], "user", "{image}");
        assert!(image["content"].to_string().contains(&format!("data:image/png;base64,{TOOL_IMAGE}")), "{image}");
        session
            .submit("thanks".into(), InputMode::Queue, "main")
            .await
            .unwrap();
        session.idle("main").await.unwrap();
        assert!(
            matches!(chain_events(&session, "main", ..).await.unwrap().iter().rev().find(|event| matches!(event.kind, EventKind::TurnEnd(_))).unwrap().kind,
                EventKind::TurnEnd(TurnEndData { outcome: TurnOutcome::Completed { .. }, .. })),
            "a later turn also completes"
        );
        agent.close().await.unwrap();
        stop.cancel();
        http.await.unwrap();
        mcp_stop.cancel();
        mcp.await.unwrap().unwrap();
        std::fs::remove_dir_all(&home).unwrap();
    })
    .await
    .unwrap();
}

async fn offered(env: &Env, session: &Session) -> Vec<ToolDefinition> {
    env.turn(session, Action::Text).await;
    env.model
        .requests
        .lock()
        .unwrap()
        .last()
        .unwrap()
        .tools
        .as_ref()
        .unwrap()
        .as_ref()
        .clone()
}

fn arguments(value: Value) -> JsonObject {
    value.as_object().cloned().unwrap()
}

fn original(tool: &ToolDefinition) -> Option<&str> {
    tool.metadata
        .as_ref()
        .and_then(|metadata| metadata.mcp_original_tool_name.as_deref())
}

#[tokio::test]
async fn a_view_mounts_its_document_and_calls_the_entry_it_came_from() {
    let env = Env::new().await;
    env.remote.widgets.store(1, Ordering::SeqCst);
    let session = env.session(false, PermissionPreset::ReadOnly).await;
    ready(env.agent.root(), &session).await;
    let tools = offered(&env, &session).await;
    let chart = declared(&tools, "chart").name.clone();
    assert!(
        tools.iter().all(|tool| original(tool) != Some("refresh")),
        "a tool whose visibility excludes the model is published to no model"
    );
    let mcp = session.session_service::<McpSession>().unwrap();

    let widget = mcp.widget(chart.clone()).await.unwrap();
    assert_eq!(widget.server, "docs");
    assert_eq!(widget.name, "chart");
    assert_eq!(widget.uri, "ui://widget/counter.html");
    assert_eq!(widget.mime_type, "text/html;profile=mcp-app");
    assert_eq!(widget.text.as_deref(), Some("<p>counter</p>"));
    assert!(widget.blob.is_none());
    assert_eq!(widget.description.as_deref(), Some("Render a counter"));
    assert!(
        widget
            .input_schema
            .properties
            .as_ref()
            .unwrap()
            .contains_key("step")
    );
    assert_eq!(
        Value::Object(widget.app.clone().unwrap()),
        json!({"csp":{"connectDomains":["https://api.example"]},"prefersBorder":true})
    );
    let wire = serde_json::to_string(&widget).unwrap();
    assert!(
        !wire.contains("127.0.0.1"),
        "no endpoint reaches a view: {wire}"
    );
    assert!(
        !wire.contains("X-Generation"),
        "no header reaches a view: {wire}"
    );

    let plain = declared(&tools, "lookup/item").name.clone();
    assert_eq!(
        mcp.widget(plain.clone()).await.unwrap_err(),
        McpAppError::Absent
    );
    assert_eq!(
        mcp.widget("mcp_nowhere_absent".into()).await.unwrap_err(),
        McpAppError::Absent
    );

    let chart_call = mcp
        .call("docs".into(), "chart".into(), arguments(json!({"step":2})))
        .await
        .unwrap();
    assert_eq!(
        chart_call.content,
        ToolContent::Blocks(vec![ToolContentBlock::Text {
            text: "chart-ok".into()
        }])
    );
    assert_eq!(
        chart_call.structured_content,
        Some(arguments(json!({"step":2})))
    );
    assert_eq!(chart_call.meta, Some(arguments(json!({"widget":"chart"}))));
    assert_eq!(chart_call.is_error, None);

    assert_eq!(
        mcp.call("docs".into(), "missing".into(), arguments(json!({})))
            .await
            .unwrap_err(),
        McpAppError::Absent
    );
    assert_eq!(
        mcp.call("other".into(), "chart".into(), arguments(json!({})))
            .await
            .unwrap_err(),
        McpAppError::UnknownServer
    );
    assert_eq!(
        mcp.call("docs".into(), "summary".into(), arguments(json!({})))
            .await
            .unwrap_err(),
        McpAppError::NotCallable
    );
    assert!(
        !env.remote
            .calls
            .lock()
            .unwrap()
            .contains(&"summary".to_string()),
        "a tool the server declares model-only is never sent"
    );
    let failed = mcp
        .call("docs".into(), "refresh".into(), arguments(json!({})))
        .await
        .unwrap();
    assert_eq!(
        failed.is_error,
        Some(true),
        "the server's own failure is the call's answer"
    );
    assert!(
        env.remote
            .calls
            .lock()
            .unwrap()
            .contains(&"refresh".to_string())
    );

    let events = chain_events(&session, "main", ..).await.unwrap();
    assert!(
        events.iter().all(|event| !matches!(
            event.kind,
            EventKind::ToolCall(_) | EventKind::ToolStart(_) | EventKind::ToolResult(_)
        )),
        "a view's call writes no fact"
    );
    env.turn(&session, Action::Text).await;
    let next = env.model.requests.lock().unwrap().last().unwrap().clone();
    assert!(
        !serde_json::to_string(&next.messages)
            .unwrap()
            .contains("chart-ok"),
        "a view's result never enters the model context"
    );
    env.close().await;
}

#[tokio::test]
async fn a_mount_refuses_an_unsupported_document_and_an_unusable_entry() {
    let env = Env::new().await;
    env.remote.widgets.store(1, Ordering::SeqCst);
    let session = env.session(false, PermissionPreset::FullAccess).await;
    ready(env.agent.root(), &session).await;
    let tools = offered(&env, &session).await;
    let chart = declared(&tools, "chart").name.clone();
    let mcp = session.session_service::<McpSession>().unwrap();

    env.remote.widgets.store(2, Ordering::SeqCst);
    assert_eq!(
        mcp.widget(chart.clone()).await.unwrap_err(),
        McpAppError::Unsupported
    );
    env.remote.widgets.store(3, Ordering::SeqCst);
    assert_eq!(
        mcp.widget(chart.clone()).await.unwrap_err(),
        McpAppError::Unsupported
    );
    env.remote.widgets.store(1, Ordering::SeqCst);
    assert!(mcp.widget(chart.clone()).await.is_ok());

    env.update(SettingsScope::User, "docs", McpChange::SetEnabled(false))
        .await;
    adopted(&session, None).await;
    assert_eq!(
        mcp.widget(chart.clone()).await.unwrap_err(),
        McpAppError::Unavailable,
        "the view learns its entry is disabled, not that its tool name is unknown"
    );
    assert_eq!(
        mcp.call("docs".into(), "chart".into(), arguments(json!({})))
            .await
            .unwrap_err(),
        McpAppError::Unavailable
    );
    assert_eq!(
        mcp.widget("mcp_nowhere_absent".into()).await.unwrap_err(),
        McpAppError::Absent,
        "a name the Session never held is absent"
    );
    assert!(
        env.remote.calls.lock().unwrap().is_empty(),
        "nothing was sent to a disabled entry"
    );
    env.close().await;
}

#[tokio::test]
async fn a_replaced_connection_generation_re_reads_the_document() {
    let env = Env::new().await;
    env.remote.widgets.store(1, Ordering::SeqCst);
    let session = env.session(false, PermissionPreset::FullAccess).await;
    let version = ready(env.agent.root(), &session).await;
    let tools = offered(&env, &session).await;
    let chart = declared(&tools, "chart").name.clone();
    let mcp = session.session_service::<McpSession>().unwrap();
    assert!(mcp.widget(chart.clone()).await.is_ok());

    env.update(SettingsScope::User, "docs", McpChange::SetEnabled(false))
        .await;
    adopted(&session, None).await;
    assert_eq!(
        mcp.widget(chart.clone()).await.unwrap_err(),
        McpAppError::Unavailable
    );

    env.update(SettingsScope::User, "docs", McpChange::SetEnabled(true))
        .await;
    let next = ready(env.agent.root(), &session).await;
    assert_ne!(
        version, next,
        "a replaced generation is a new discovery for a client's cache"
    );
    let widget = mcp.widget(chart.clone()).await.unwrap();
    assert_eq!(widget.server, "docs");
    assert_eq!(widget.name, "chart");
    assert_eq!(widget.text.as_deref(), Some("<p>counter</p>"));
    env.close().await;
}

#[tokio::test]
async fn a_view_call_the_connection_took_but_did_not_answer_is_unknown() {
    let env = Env::new().await;
    env.remote.widgets.store(1, Ordering::SeqCst);
    let session = env.session(false, PermissionPreset::FullAccess).await;
    ready(env.agent.root(), &session).await;
    env.remote.app_hold.store(true, Ordering::SeqCst);
    let mcp = session.session_service::<McpSession>().unwrap();
    let worker = tokio::spawn({
        let mcp = mcp.clone();
        async move {
            mcp.call("docs".into(), "chart".into(), arguments(json!({"step":2})))
                .await
        }
    });
    tokio::time::timeout(FLOW_GUARD, env.remote.app_called.notified())
        .await
        .expect("the server received the call");
    session.close().await.unwrap();
    assert_eq!(
        worker.await.unwrap().unwrap_err(),
        McpAppError::Unknown,
        "the server may have run a call whose answer never arrived"
    );
    env.close().await;
}

#[tokio::test]
async fn a_stdio_exit_is_disconnected_with_its_reason() {
    let env = Env::with_stdio(|_, _| {}).await;
    let session = env.session(false, PermissionPreset::FullAccess).await;
    ready(env.agent.root(), &session).await;
    env.turn(
        &session,
        Action::Call {
            pause: false,
            name: None,
        },
    )
    .await;
    assert!(results(&session).await.last().unwrap().contains("ok"));
    let message = disconnected(env.agent.root(), &session).await;
    assert!(message.contains("first-exit"), "{message}");
    assert!(message.contains("exit status: 7"), "{message}");
    env.close().await;
}

#[tokio::test]
async fn a_cooldown_error_reaches_the_tool_result_without_stderr() {
    let env = Env::with_stdio(|_, _| {}).await;
    let session = env.session(false, PermissionPreset::FullAccess).await;
    ready(env.agent.root(), &session).await;
    env.turn(
        &session,
        Action::Call {
            pause: false,
            name: None,
        },
    )
    .await;
    assert!(results(&session).await.last().unwrap().contains("ok"));
    disconnected(env.agent.root(), &session).await;
    env.turn(
        &session,
        Action::Call {
            pause: false,
            name: None,
        },
    )
    .await;
    let result = results(&session).await.last().unwrap().clone();
    assert!(!result.contains("restart-failure"), "{result}");
    assert!(!result.contains("first-exit"), "{result}");
    env.turn(
        &session,
        Action::Call {
            pause: false,
            name: None,
        },
    )
    .await;
    let result = results(&session).await.last().unwrap().clone();
    assert!(
        result.contains("the next attempt is in"),
        "a call during the cooldown says when the next attempt is: {result}"
    );
    assert!(!result.contains("restart-failure"), "{result}");
    assert!(!result.contains("first-exit"), "{result}");
    let request = env.model.requests.lock().unwrap().last().unwrap().clone();
    let messages = serde_json::to_string(&request.messages).unwrap();
    assert!(
        !messages.contains("restart-failure"),
        "no stderr tail enters a model request"
    );
    tokio::time::timeout(FLOW_GUARD, async {
        while std::fs::read_to_string(env.home.join("starts"))
            .unwrap()
            .lines()
            .count()
            < 3
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("discovery retries a failed start made by a tool call after its cooldown");
    env.close().await;
}

#[tokio::test]
async fn an_expired_session_is_a_new_generation_with_a_new_tool_list() {
    let env = Env::new().await;
    let session = env.session(true, PermissionPreset::FullAccess).await;
    let before = ready(env.agent.root(), &session).await;
    env.remote.session_check.store(true, Ordering::SeqCst);
    env.remote.grown.store(true, Ordering::SeqCst);
    env.remote.expire_once.store(true, Ordering::SeqCst);
    env.turn(
        &session,
        Action::Call {
            pause: false,
            name: None,
        },
    )
    .await;
    assert!(results(&session).await.last().unwrap().contains("one:8"));
    let after = wait_mcp_state(env.agent.root(), &session, FLOW_GUARD, |state| match state
        .servers
        .get("docs")
    {
        Some(McpSourceState::Ready { version }) if version != &before => Some(version.clone()),
        _ => None,
    })
    .await;
    assert_ne!(before, after);
    adopted(&session, Some(&after)).await;
    env.turn(&session, Action::Text).await;
    let request = env.model.requests.lock().unwrap().last().unwrap().clone();
    let grown = declared(request.tools.as_deref().unwrap(), "grown");
    assert!(grown.name.starts_with("mcp_docs_"));
    assert_eq!(env.remote.initializes.load(Ordering::SeqCst), 2);
    env.close().await;
}

#[tokio::test]
async fn a_probe_expands_references_in_a_client_configuration() {
    let env = Env::new().await;
    unsafe {
        std::env::set_var("MCP_TEST_952_PROBE_URL", &env.url);
        std::env::set_var("MCP_TEST_952_PROBE_TOKEN", "made-up-probe-value");
    }
    let probe = management(
        &env.agent,
        "mcp.test",
        json!({
            "source": "user",
            "id": "probe",
            "configuration": {
                "type": "http",
                "url": "${MCP_TEST_952_PROBE_URL}",
                "headers": {"X-Generation": "${MCP_TEST_952_PROBE_TOKEN}"}
            }
        }),
    )
    .await
    .unwrap();
    assert_eq!(probe["status"], "connected", "{probe}");
    assert!(
        env.remote
            .seen
            .lock()
            .unwrap()
            .iter()
            .any(|(generation, _)| generation == "made-up-probe-value"),
        "the probe did not carry the expanded header"
    );
    assert!(!probe.to_string().contains("made-up-probe-value"));
    env.close().await;
}

#[tokio::test]
async fn a_temporary_binding_expands_references_unguarded() {
    let env = Env::new().await;
    unsafe {
        std::env::set_var("MCP_TEST_952_TEMP_URL", &env.url);
        std::env::set_var("MCP_TEST_952_TEMP_TOKEN", "made-up-temp-value");
    }
    let session = env.session(false, PermissionPreset::FullAccess).await;
    ready(env.agent.root(), &session).await;
    let binding = uuid::Uuid::new_v4().to_string();
    temporary(
        &session,
        "session.mcp_temporary.attach",
        json!({
            "bindingId": binding,
            "servers": {"client": {
                "type": "http",
                "url": "${MCP_TEST_952_TEMP_URL}",
                "headers": {"X-Generation": "${MCP_TEST_952_TEMP_TOKEN}"}
            }}
        }),
    )
    .await
    .unwrap();
    assert!(
        env.remote
            .seen
            .lock()
            .unwrap()
            .iter()
            .any(|(generation, _)| generation == "made-up-temp-value"),
        "the temporary connection did not carry the expanded header"
    );
    temporary(
        &session,
        "session.mcp_temporary.detach",
        json!({"bindingId": binding}),
    )
    .await
    .unwrap();
    env.close().await;
}

#[tokio::test]
async fn expansion_guards_a_configured_api_key_env() {
    unsafe {
        std::env::set_var("TEST_PROVIDER_KEY", "made-up-provider-key");
    }
    let env = Env::with_config_protected(
        |_, _| {},
        |url, _| {
            json!({"mcpServers":{"docs":{
                "type":"http",
                "url":url,
                "headers":{"X-Generation":"${TEST_PROVIDER_KEY}"}
            }}})
        },
        BTreeSet::from(["TEST_PROVIDER_KEY".to_owned()]),
        None,
    )
    .await;
    env.update(
        SettingsScope::Project(1),
        "keyed",
        McpChange::Put(
            serde_json::from_value(json!({
                "type":"http",
                "url":env.url,
                "headers":{"X-Generation":"${TEST_PROVIDER_KEY}"}
            }))
            .unwrap(),
        ),
    )
    .await;
    env.update(
        SettingsScope::Project(1),
        "keyed",
        McpChange::SetEnabled(true),
    )
    .await;
    let session = env.session(true, PermissionPreset::FullAccess).await;
    ready(env.agent.root(), &session).await;
    tokio::time::timeout(FLOW_GUARD, async {
        loop {
            let seen = env.remote.seen();
            let guarded = seen.iter().any(|(generation, _)| generation.is_empty());
            let user = seen
                .iter()
                .any(|(generation, _)| generation == "made-up-provider-key");
            if guarded && user {
                return;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("both entries connect");
    env.close().await;
}

#[tokio::test]
async fn a_probe_expands_references_with_the_entry_origin() {
    unsafe {
        std::env::set_var("DIMCODE_TEST_952_PROBE_TOKEN", "made-up-probe-guard");
    }
    let env = Env::new().await;
    env.update(
        SettingsScope::Project(1),
        "probe",
        McpChange::Put(
            serde_json::from_value(json!({
                "type":"http",
                "url":env.url,
                "headers":{"X-Generation":"${DIMCODE_TEST_952_PROBE_TOKEN}"}
            }))
            .unwrap(),
        ),
    )
    .await;
    env.update(
        SettingsScope::Project(1),
        "probe",
        McpChange::SetEnabled(true),
    )
    .await;
    let probe = management(
        &env.agent,
        "mcp.test",
        json!({"source":"project","id":"probe","cwd":env.home.join("project")}),
    )
    .await
    .unwrap();
    assert_eq!(probe["status"], "connected", "{probe}");
    let seen = env.remote.seen();
    assert!(
        seen.iter().any(|(generation, _)| generation.is_empty()),
        "the probe did not guard the protected name: {seen:?}"
    );
    assert!(
        !seen
            .iter()
            .any(|(generation, _)| generation == "made-up-probe-guard"),
        "the probe expanded the protected name"
    );
    env.close().await;
}

#[tokio::test]
async fn mcp_configuration_names_references_from_the_overlay_but_keeps_file_guards() {
    unsafe {
        std::env::set_var("DIMCODE_TEST_952_FILE", "made-up-file-value");
        std::env::set_var("DIMCODE_TEST_952_OVERLAY", "made-up-overlay-value");
    }
    let env = Env::new().await;
    env.update(
        SettingsScope::User,
        "mixed",
        McpChange::Put(
            serde_json::from_value(json!({
                "type": "http",
                "url": env.url,
                "headers": {"Authorization": "Bearer ${DIMCODE_TEST_952_OVERLAY}"}
            }))
            .unwrap(),
        ),
    )
    .await;
    let cancel = CancellationToken::new();
    let catalog = env.directory.catalog(Some(1), &cancel).await.unwrap();
    env.directory
        .move_entry(
            McpSource::User,
            McpSource::Project(1),
            "mixed".into(),
            catalog.user_revision,
            catalog.project_revision.unwrap(),
            &cancel,
        )
        .await
        .unwrap();
    env.update(
        SettingsScope::Project(1),
        "mixed",
        McpChange::Put(
            serde_json::from_value(json!({
                "type": "http",
                "url": env.url,
                "headers": {"X-Generation": "${DIMCODE_TEST_952_FILE}"}
            }))
            .unwrap(),
        ),
    )
    .await;
    env.update(
        SettingsScope::Project(1),
        "mixed",
        McpChange::SetEnabled(true),
    )
    .await;

    let catalog = env.directory.catalog(Some(1), &cancel).await.unwrap();
    let mixed = catalog.servers.get("mixed").unwrap();
    assert_eq!(
        mixed.referenced_variables,
        BTreeSet::from([
            "DIMCODE_TEST_952_FILE".to_owned(),
            "DIMCODE_TEST_952_OVERLAY".to_owned(),
        ])
    );
    assert!(mixed.unset_variables.is_empty());
    let configuration = management(
        &env.agent,
        "mcp.configuration",
        json!({"source": "project", "id": "mixed", "cwd": env.home.join("project")}),
    )
    .await
    .unwrap();
    assert_eq!(
        configuration["configuration"]["referencedVariables"],
        json!(["DIMCODE_TEST_952_FILE", "DIMCODE_TEST_952_OVERLAY"])
    );
    assert_eq!(configuration["configuration"]["unsetVariables"], json!([]));

    let session = env.session(true, PermissionPreset::FullAccess).await;
    ready(env.agent.root(), &session).await;
    tokio::time::timeout(FLOW_GUARD, async {
        loop {
            let seen = env.remote.seen();
            let overlay = seen
                .iter()
                .any(|(_, authorization)| authorization == "Bearer made-up-overlay-value");
            let file = seen.iter().any(|(generation, _)| generation.is_empty());
            if overlay && file {
                return;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the mixed entry connects");
    env.close().await;
}

#[tokio::test]
async fn an_unset_reference_keeps_its_text_and_the_catalog_names_it() {
    let env = Env::new().await;
    env.update(
        SettingsScope::User,
        "unset",
        McpChange::Put(
            serde_json::from_value(json!({
                "type": "http",
                "url": "${MCP_TEST_952_UNSET_URL}/mcp"
            }))
            .unwrap(),
        ),
    )
    .await;
    let cancel = CancellationToken::new();
    let catalog = env.directory.catalog(Some(1), &cancel).await.unwrap();
    let unset = catalog.servers.get("unset").unwrap();
    assert_eq!(
        unset.referenced_variables,
        BTreeSet::from(["MCP_TEST_952_UNSET_URL".to_owned()])
    );
    assert_eq!(
        unset.unset_variables,
        BTreeSet::from(["MCP_TEST_952_UNSET_URL".to_owned()])
    );
    let stored: Value =
        serde_json::from_slice(&std::fs::read(env.home.join("mcp.json")).unwrap()).unwrap();
    assert_eq!(
        stored["mcpServers"]["unset"]["url"],
        "${MCP_TEST_952_UNSET_URL}/mcp"
    );
    assert!(
        env.directory
            .catalog(Some(1), &cancel)
            .await
            .unwrap()
            .servers
            .contains_key("unset")
    );

    let user_revision = catalog.user_revision.clone();
    let application = tokio::time::timeout(FLOW_GUARD, async {
        loop {
            let application = env.directory.application(McpSource::User);
            if application.error.is_some()
                || application.applied_revision.as_deref() == Some(user_revision.as_str())
            {
                return application;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the user source settles");
    assert_eq!(
        application.applied_revision.as_deref(),
        Some(user_revision.as_str()),
        "{application:?}"
    );
    let probe = management(
        &env.agent,
        "mcp.test",
        json!({"source": "user", "id": "unset"}),
    )
    .await
    .expect("an unset reference is a probe outcome, not a refused request");
    assert_eq!(probe["status"], "failed", "{probe}");
    assert!(
        probe["message"]
            .as_str()
            .unwrap()
            .contains("MCP_TEST_952_UNSET_URL"),
        "{probe}"
    );

    let session = env.session(false, PermissionPreset::FullAccess).await;
    wait_mcp_state(env.agent.root(), &session, FLOW_GUARD, |state| {
        matches!(
            state.servers.get("unset"),
            Some(McpSourceState::Failed { .. })
        )
        .then_some(())
    })
    .await;
    env.close().await;
}

#[tokio::test]
async fn an_unset_url_reference_keeps_its_source_applied_and_the_probe_names_it() {
    let env = Env::new().await;
    env.update(
        SettingsScope::User,
        "unresolved",
        McpChange::Put(
            serde_json::from_value(json!({
                "type": "http",
                "url": "https://${MCP_TEST_952_UNSET_HOST}/mcp"
            }))
            .unwrap(),
        ),
    )
    .await;
    let cancel = CancellationToken::new();
    let user_revision = env
        .directory
        .catalog(Some(1), &cancel)
        .await
        .unwrap()
        .user_revision;
    let application = tokio::time::timeout(FLOW_GUARD, async {
        loop {
            let application = env.directory.application(McpSource::User);
            if application.error.is_some()
                || application.applied_revision.as_deref() == Some(user_revision.as_str())
            {
                return application;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the user source settles");
    assert_eq!(
        application.applied_revision.as_deref(),
        Some(user_revision.as_str()),
        "{application:?}"
    );

    let probe = management(
        &env.agent,
        "mcp.test",
        json!({"source": "user", "id": "unresolved"}),
    )
    .await
    .expect("an unset reference is a probe outcome, not a refused request");
    assert_eq!(probe["status"], "failed", "{probe}");
    assert!(
        probe["message"]
            .as_str()
            .unwrap()
            .contains("MCP_TEST_952_UNSET_HOST"),
        "{probe}"
    );
    env.close().await;
}

#[tokio::test]
async fn a_probe_runs_a_project_cwd_where_the_published_connection_runs() {
    let tools = std::env::temp_dir().join(format!("dim-mcp-cwd-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(tools.join("bin")).unwrap();
    let tools = tools.canonicalize().unwrap();
    unsafe {
        std::env::set_var("DIMCODE_TEST_REVIEW_CWD", tools.to_str().unwrap());
    }
    let env = Env::new().await;
    env.update(
        SettingsScope::Project(1),
        "docs",
        McpChange::Put(
            serde_json::from_value(json!({
                "command": "node",
                "args": [
                    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
                        .join("tests/fixtures/mcp-reconnect.cjs"),
                    "normal"
                ],
                "cwd": "${DIMCODE_TEST_REVIEW_CWD}/bin",
                "env": {
                    "MCP_STATE_FILE": env.home.join("starts"),
                    "MCP_PID_FILE": env.home.join("pids")
                }
            }))
            .unwrap(),
        ),
    )
    .await;
    env.update(
        SettingsScope::Project(1),
        "docs",
        McpChange::SetEnabled(true),
    )
    .await;

    let probe = management(
        &env.agent,
        "mcp.test",
        json!({"source":"project","id":"docs","cwd":env.home.join("project")}),
    )
    .await
    .unwrap();
    assert_eq!(probe["status"], "connected", "{probe}");

    let session = env.session(true, PermissionPreset::FullAccess).await;
    ready(env.agent.root(), &session).await;
    env.close().await;
    std::fs::remove_dir_all(tools).unwrap();
}

#[tokio::test]
async fn a_probe_patch_replaces_the_stored_overlay_once() {
    let env = Env::new().await;
    let patched = Remote::new();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let patched_url = format!("http://{}/mcp", listener.local_addr().unwrap());
    let stop = CancellationToken::new();
    let patched_server = tokio::spawn(
        axum::serve(
            listener,
            Router::new()
                .route("/mcp", post(rpc))
                .with_state(patched.clone()),
        )
        .with_graceful_shutdown(stop.clone().cancelled_owned())
        .into_future(),
    );

    let script = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/mcp-reconnect.cjs");
    let args_file = env.home.join("local-args.json");
    env.update(
        SettingsScope::User,
        "local",
        McpChange::Put(
            serde_json::from_value(json!({
                "command": "node",
                "args": [script, "stored"],
                "cwd": env.home,
                "env": {
                    "MCP_PID_FILE": env.home.join("local-pid"),
                    "MCP_ARGS_FILE": args_file,
                    "MCP_TEST_VALUE": "stored"
                }
            }))
            .unwrap(),
        ),
    )
    .await;
    env.update(
        SettingsScope::User,
        "docs",
        McpChange::Put(
            serde_json::from_value(json!({
                "type": "http",
                "url": env.url,
                "headers": {"X-Generation": "stored"},
                "auth": {"type": "bearer", "token": "stored-token"}
            }))
            .unwrap(),
        ),
    )
    .await;
    for id in ["local", "docs"] {
        let cancel = CancellationToken::new();
        let catalog = env.directory.catalog(Some(1), &cancel).await.unwrap();
        env.directory
            .move_entry(
                McpSource::User,
                McpSource::Project(1),
                id.into(),
                catalog.user_revision,
                catalog.project_revision.unwrap(),
                &cancel,
            )
            .await
            .unwrap();
        env.update(SettingsScope::Project(1), id, McpChange::SetEnabled(true))
            .await;
    }

    let probe = management(
        &env.agent,
        "mcp.test",
        json!({
            "source": "project", "id": "local", "cwd": env.home.join("project"),
            "patch": {"args": [script, "patched"], "env": {"MCP_TEST_VALUE": "patched"}}
        }),
    )
    .await
    .unwrap();
    assert_eq!(probe["status"], "connected", "{probe}");
    let recorded: Value = serde_json::from_slice(&std::fs::read(&args_file).unwrap()).unwrap();
    assert_eq!(recorded["argv"], json!(["patched"]));
    assert_eq!(recorded["value"], "patched");

    let before = patched.seen().len();
    let probe = management(
        &env.agent,
        "mcp.test",
        json!({
            "source": "project", "id": "docs", "cwd": env.home.join("project"),
            "patch": {
                "url": patched_url,
                "headers": {"X-Generation": "patched"},
                "bearer": {"action": "set", "token": "patched-token"}
            }
        }),
    )
    .await
    .unwrap();
    assert_eq!(probe["status"], "connected", "{probe}");
    let seen = patched.seen();
    let requests = &seen[before..];
    assert!(!requests.is_empty(), "the patched URL was not contacted");
    assert!(
        requests
            .iter()
            .all(|(generation, authorization)| generation == "patched"
                && authorization == "Bearer patched-token"),
        "{requests:?}"
    );

    let probe = management(
        &env.agent,
        "mcp.test",
        json!({
            "source": "project", "id": "local", "cwd": env.home.join("project"),
            "patch": {"args": [script], "env": {"MCP_TEST_VALUE": null}}
        }),
    )
    .await
    .unwrap();
    assert_eq!(probe["status"], "connected", "{probe}");
    let recorded: Value = serde_json::from_slice(&std::fs::read(&args_file).unwrap()).unwrap();
    assert_eq!(recorded["argv"], json!([]));
    assert!(recorded["value"].is_null(), "{recorded}");

    let before = patched.seen().len();
    let probe = management(
        &env.agent,
        "mcp.test",
        json!({
            "source": "project", "id": "docs", "cwd": env.home.join("project"),
            "patch": {
                "url": patched_url,
                "headers": {"X-Generation": null},
                "bearer": {"action": "remove"}
            }
        }),
    )
    .await
    .unwrap();
    assert_eq!(probe["status"], "connected", "{probe}");
    let seen = patched.seen();
    assert!(
        seen[before..]
            .iter()
            .all(|(generation, authorization)| generation.is_empty() && authorization.is_empty()),
        "{:?}",
        &seen[before..]
    );

    stop.cancel();
    patched_server.await.unwrap().unwrap();
    env.close().await;
}

#[tokio::test]
async fn management_reads_sets_and_clears_the_tool_call_timeout() {
    let env = Env::new().await;
    let read = || {
        management(
            &env.agent,
            "mcp.configuration",
            json!({"source":"user","id":"docs"}),
        )
    };
    let before = read().await.unwrap();
    assert!(before["configuration"].get("timeout").is_none(), "{before}");
    management(
        &env.agent,
        "mcp.update",
        json!({"source":"user","id":"docs","expectedVersion":before["revision"],"patch":{"timeout":1000}}),
    )
    .await
    .unwrap();
    let after = read().await.unwrap();
    assert_eq!(after["configuration"]["timeout"], 1000, "{after}");
    management(
        &env.agent,
        "mcp.update",
        json!({"source":"user","id":"docs","expectedVersion":after["revision"],"patch":{"timeout":null}}),
    )
    .await
    .unwrap();
    let cleared = read().await.unwrap();
    assert!(
        cleared["configuration"].get("timeout").is_none(),
        "{cleared}"
    );
    let refused = management(
        &env.agent,
        "mcp.update",
        json!({"source":"user","id":"docs","expectedVersion":cleared["revision"],"patch":{"timeout":86400001}}),
    )
    .await
    .unwrap_err();
    assert_eq!(refused.data.unwrap().app_error, "mcp_invalid_config");
    assert!(refused.message.contains("timeout"), "{}", refused.message);
    assert!(!refused.message.contains("86400001"), "{}", refused.message);
    env.close().await;
}

#[tokio::test]
async fn a_tool_call_deadline_is_shared_by_its_404_retry() {
    let env = Env::new().await;
    env.update(
        SettingsScope::User,
        "docs",
        McpChange::Put(
            serde_json::from_value(json!({"type":"http","url":env.url,"timeout":3000})).unwrap(),
        ),
    )
    .await;
    let session = env.session(false, PermissionPreset::FullAccess).await;
    ready(env.agent.root(), &session).await;
    env.remote.expire_once.store(true, Ordering::SeqCst);
    env.remote.session_check.store(true, Ordering::SeqCst);
    env.remote.hold_retry.store(true, Ordering::SeqCst);
    *env.model.actions.lock().unwrap() = VecDeque::from([
        Action::Call {
            pause: false,
            name: None,
        },
        Action::Text,
    ]);
    session
        .submit("go".into(), InputMode::Queue, "main")
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(30), session.idle("main"))
        .await
        .expect("the 30 s hang guard fired; the turn never ended")
        .unwrap();

    let result = results(&session).await.last().unwrap().clone();
    assert!(result.contains("3000 ms"), "{result}");
    assert!(result.contains("the entry's timeout"), "{result}");
    let lookup_ids = env.remote.lookup_ids();
    assert_eq!(
        lookup_ids.len(),
        2,
        "the timeout did not happen during the retry: {lookup_ids:?}"
    );
    let cancelled = env.remote.cancelled();
    assert_eq!(
        cancelled.len(),
        1,
        "the call did not send one cancellation notice: {cancelled:?}"
    );
    assert_eq!(cancelled[0]["requestId"], lookup_ids[1], "{cancelled:?}");

    env.close().await;
}

#[cfg(unix)]
#[tokio::test]
async fn a_stdio_entry_starts_a_command_the_toolchain_source_provides() {
    use std::os::unix::fs::PermissionsExt;
    let base = std::env::temp_dir().join(format!("dim-mcp-toolchain-{}", uuid::Uuid::new_v4()));
    let archive = base.join("runtimes").join("node-v-test");
    let bin = archive.join("bin");
    std::fs::create_dir_all(&bin).unwrap();
    let tool = bin.join("fixturetool");
    std::fs::write(&tool, "#!/bin/sh\nexec node \"$MCP_FIXTURE\"\n").unwrap();
    std::fs::set_permissions(&tool, std::fs::Permissions::from_mode(0o755)).unwrap();
    let env = Env::with_stdio_toolchain(bin.clone(), archive.clone()).await;
    let session = env.session(false, PermissionPreset::FullAccess).await;
    let version = wait_mcp_state(
        env.agent.root(),
        &session,
        Duration::from_secs(30),
        |state| match state.servers.get("docs") {
            Some(McpSourceState::Ready { version }) => Some(version.clone()),
            Some(McpSourceState::Failed { message }) => {
                panic!("the entry did not start: {message}")
            }
            _ => None,
        },
    )
    .await;
    adopted(&session, Some(&version)).await;
    env.turn(&session, Action::Text).await;
    let names: Vec<String> = env
        .model
        .requests
        .lock()
        .unwrap()
        .last()
        .unwrap()
        .tools
        .as_ref()
        .map(|tools| {
            tools
                .iter()
                .filter_map(|tool| {
                    tool.metadata
                        .as_ref()
                        .and_then(|metadata| metadata.mcp_original_tool_name.clone())
                })
                .collect()
        })
        .unwrap_or_default();
    assert!(
        names.iter().any(|name| name == "fixture_tool"),
        "the entry started and listed its tool: {names:?}"
    );
    env.close().await;
    std::fs::remove_dir_all(base).unwrap();
}

struct HandsItsContext(Arc<Mutex<Option<Ctx>>>);
impl DynPlugin for HandsItsContext {
    fn name(&self) -> &str {
        "FaceProbe"
    }
    fn injects(&self) -> Vec<TypeKey> {
        Vec::new()
    }
    fn apply<'a>(&'a self, ctx: &'a Ctx) -> BoxFuture<'a, rutis::Result<Effect>> {
        Box::pin(async move {
            *self.0.lock().unwrap() = Some(ctx.clone());
            Ok(Effect::Done)
        })
    }
}

fn group_instance(diagnostics: &RuntimeDiagnostics, scope: &str) -> InstanceId {
    let scope = diagnostics
        .plugins
        .iter()
        .find(|plugin| plugin.name == scope)
        .unwrap_or_else(|| panic!("no {scope} part"));
    let group = scope.parent.expect("a scope part runs in a group");
    diagnostics
        .plugins
        .iter()
        .find(|plugin| plugin.id == group)
        .expect("the scope group")
        .instance
}

async fn face_call(
    ctx: &Ctx,
    instance: InstanceId,
    name: &str,
    method: &str,
    args: Vec<BridgeValue>,
) -> Value {
    let dispatch = ctx
        .get_at::<dyn HostDispatch>(&host_key(name).instance(instance))
        .unwrap_or_else(|| panic!("{name} is not a face in this instance"));
    let reply = dispatch
        .invoke(method, BridgeValue::List(args))
        .unwrap_or_else(|error| panic!("{name}.{method}: {error}"));
    decode_value(settle(reply).await.expect("a successful call")).expect("a data reply")
}

async fn face_error(
    ctx: &Ctx,
    instance: InstanceId,
    name: &str,
    method: &str,
    args: Vec<BridgeValue>,
) -> rutis_bridge::session::Error {
    let dispatch = ctx
        .get_at::<dyn HostDispatch>(&host_key(name).instance(instance))
        .unwrap_or_else(|| panic!("{name} is not a face in this instance"));
    let reply = dispatch
        .invoke(method, BridgeValue::List(args))
        .unwrap_or_else(|error| panic!("{name}.{method}: {error}"));
    settle(reply).await.expect_err("the call fails")
}

#[tokio::test]
async fn mcp_session_face_answers_as_the_typed_service() {
    let slot = Arc::new(Mutex::new(None));
    let probe = slot.clone();
    let env = Env::with(move |builder, _| {
        builder.require_feature(Feature::new("FaceProbe").session("FaceProbe", move |_| {
            Ok(Box::new(HandsItsContext(probe.clone())))
        }));
    })
    .await;
    env.remote.widgets.store(1, Ordering::SeqCst);
    let session = env.session(false, PermissionPreset::ReadOnly).await;
    ready(env.agent.root(), &session).await;
    let tools = offered(&env, &session).await;
    let chart = declared(&tools, "chart").name.clone();
    let ctx = slot.lock().unwrap().take().expect("the Session probe");
    let instance = group_instance(&session.diagnostics().unwrap(), "SessionScope");
    let mcp = session.session_service::<McpSession>().unwrap();

    let typed = serde_json::to_value(mcp.state()).unwrap();
    let wire = face_call(&ctx, instance, "mcpSession", "state", Vec::new()).await;
    assert_eq!(typed, wire, "the face lists the entries the owner holds");

    let typed = mcp.widget(chart.clone()).await.unwrap();
    let wire = face_call(
        &ctx,
        instance,
        "mcpSession",
        "widget",
        vec![json!(chart).into()],
    )
    .await;
    assert_eq!(serde_json::to_value(&typed).unwrap(), wire);
    let widget = wire;

    let typed = mcp
        .call("docs".into(), "chart".into(), arguments(json!({"step":2})))
        .await
        .unwrap();
    let wire = face_call(
        &ctx,
        instance,
        "mcpSession",
        "call",
        vec![
            json!("docs").into(),
            json!("chart").into(),
            json!({"step":2}).into(),
        ],
    )
    .await;
    assert_eq!(serde_json::to_value(&typed).unwrap(), wire);

    let error = face_error(
        &ctx,
        instance,
        "mcpSession",
        "widget",
        vec![json!("mcp_nowhere_absent").into()],
    )
    .await;
    assert_eq!(error.code(), Some("Absent"));
    assert_eq!(
        mcp.widget("mcp_nowhere_absent".into()).await.unwrap_err(),
        McpAppError::Absent
    );

    let error = face_error(
        &ctx,
        instance,
        "mcpSession",
        "call",
        vec![
            json!("other").into(),
            json!("chart").into(),
            json!({}).into(),
        ],
    )
    .await;
    assert_eq!(error.code(), Some("UnknownServer"));
    assert_eq!(
        mcp.call("other".into(), "chart".into(), arguments(json!({})))
            .await
            .unwrap_err(),
        McpAppError::UnknownServer
    );

    for (method, args, expected) in [
        ("widget", vec![json!(chart).into()], widget),
        (
            "call",
            vec![
                json!("docs").into(),
                json!("chart").into(),
                json!({"step":2}).into(),
            ],
            serde_json::to_value(&typed).unwrap(),
        ),
    ] {
        env.remote.app_hold.store(true, Ordering::SeqCst);
        let called = env.remote.app_called.notified();
        tokio::pin!(called);
        called.as_mut().enable();
        let before = env.remote.cancelled().len();
        let mut pending = Box::pin(face_call(
            &ctx,
            instance,
            "mcpSession",
            method,
            args.clone(),
        ));
        tokio::select! {
            _ = &mut pending => panic!("the server holds the call until it is abandoned"),
            result = tokio::time::timeout(FLOW_GUARD, &mut called) => result.unwrap(),
        }
        drop(pending);
        tokio::time::timeout(FLOW_GUARD, async {
            while env.remote.cancelled().len() == before {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("abandoning the face call sends MCP cancellation to the server");
        assert_eq!(env.remote.cancelled().len(), before + 1);
        env.remote.app_hold.store(false, Ordering::SeqCst);
        let next = face_call(&ctx, instance, "mcpSession", method, args).await;
        assert_eq!(next, expected, "{method} works after abandonment");
    }

    mcp.refresh().unwrap();
    let wire = face_call(&ctx, instance, "mcpSession", "refresh", Vec::new()).await;
    assert_eq!(wire, Value::Null);

    env.close().await;
}

#[tokio::test]
async fn a_stdio_entry_with_a_relative_cwd_starts() {
    let env = Env::with_config(
        |_, _| {},
        |_, _| {
            json!({"mcpServers":{"docs":{
                "command":"node",
                "args":[PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/mcp-reconnect.cjs"), "normal"],
                "cwd":"."
            }}})
        },
    )
    .await;
    let session = env.session(false, PermissionPreset::FullAccess).await;
    ready(env.agent.root(), &session).await;
    env.close().await;
}

#[tokio::test]
async fn contribution_names_carry_server_and_tool_within_limits() {
    let env = Env::new().await;
    let session = env.session(false, PermissionPreset::FullAccess).await;
    ready(env.agent.root(), &session).await;
    env.turn(&session, Action::Text).await;
    let request = env.model.requests.lock().unwrap().last().unwrap().clone();
    let configured = declared(request.tools.as_deref().unwrap(), "lookup/item");
    assert_eq!(
        configured.name,
        dim_agent_capabilities::mcp_names::mint("docs", "docs", "lookup/item"),
        "the visible name is the deterministic mint of the identity"
    );
    assert!(configured.name.len() <= 64, "{}", configured.name);
    assert!(
        configured
            .name
            .chars()
            .all(|ch| ch.is_ascii_alphanumeric() || ch == '_' || ch == '-'),
        "{}",
        configured.name
    );
    assert!(
        configured.name.starts_with("mcp_docs_lookup_item_h"),
        "{}",
        configured.name
    );
    let tail = configured.name.rsplit_once('_').unwrap().1;
    assert_eq!(tail.len(), 13, "{tail}");
    assert!(tail.starts_with('h'), "{tail}");
    assert!(tail[1..].chars().all(|ch| ch.is_ascii_hexdigit()), "{tail}");

    let binding = uuid::Uuid::new_v4().to_string();
    temporary(
        &session,
        "session.mcp_temporary.attach",
        json!({"bindingId":binding,"servers":{"client":configuration(&env.url,"temporary")}}),
    )
    .await
    .unwrap();
    env.turn(&session, Action::Text).await;
    let request = env.model.requests.lock().unwrap().last().unwrap().clone();
    let native_id = format!("temporary:{binding}:client");
    let bound = request
        .tools
        .as_ref()
        .unwrap()
        .iter()
        .find(|tool| {
            tool.metadata.as_ref().is_some_and(|metadata| {
                metadata.mcp_server_id.as_deref() == Some(&native_id)
                    && metadata.mcp_original_tool_name.as_deref() == Some("lookup/item")
            })
        })
        .expect("the bound tool");
    assert_eq!(
        bound.name,
        dim_agent_capabilities::mcp_names::mint("client", &native_id, "lookup/item"),
        "{}",
        bound.name
    );
    assert!(
        bound.name.starts_with("mcp_client_lookup_item_h"),
        "{}",
        bound.name
    );
    env.close().await;
}

#[tokio::test]
async fn a_configured_entry_that_looks_temporary_keeps_its_whole_display_name() {
    let env = Env::with_config(
        |_, _| {},
        |url, _| json!({"mcpServers":{"temporary:x:y":configuration(url, "one")}}),
    )
    .await;
    env.remote.variants.store(4, Ordering::SeqCst);
    let session = env.session(false, PermissionPreset::FullAccess).await;
    ready_server(env.agent.root(), &session, "temporary:x:y").await;
    env.turn(&session, Action::Text).await;
    let request = env.model.requests.lock().unwrap().last().unwrap().clone();
    let configured = request
        .tools
        .as_ref()
        .unwrap()
        .iter()
        .find(|tool| {
            tool.metadata.as_ref().is_some_and(|metadata| {
                metadata.mcp_server_id.as_deref() == Some("temporary:x:y")
                    && metadata.mcp_original_tool_name.as_deref() == Some("ping")
            })
        })
        .expect("the configured ping tool")
        .clone();
    assert_eq!(
        configured.name,
        dim_agent_capabilities::mcp_names::mint("temporary:x:y", "temporary:x:y", "ping"),
        "the configured entry publishes its whole id"
    );
    assert!(
        configured.name.starts_with("mcp_temporary_x_y_ping_h"),
        "{}",
        configured.name
    );

    let binding = uuid::Uuid::new_v4().to_string();
    temporary(
        &session,
        "session.mcp_temporary.attach",
        json!({"bindingId":binding,"servers":{"y":configuration(&env.url,"temporary")}}),
    )
    .await
    .unwrap();
    env.turn(&session, Action::Text).await;
    let request = env.model.requests.lock().unwrap().last().unwrap().clone();
    let native_id = format!("temporary:{binding}:y");
    let bound = request
        .tools
        .as_ref()
        .unwrap()
        .iter()
        .find(|tool| {
            tool.metadata.as_ref().is_some_and(|metadata| {
                metadata.mcp_server_id.as_deref() == Some(&native_id)
                    && metadata.mcp_original_tool_name.as_deref() == Some("ping")
            })
        })
        .expect("the bound ping tool")
        .clone();
    assert_eq!(
        bound.name,
        dim_agent_capabilities::mcp_names::mint("y", &native_id, "ping"),
        "the temporary binding publishes the client's server name"
    );
    assert!(bound.name.starts_with("mcp_y_ping_h"), "{}", bound.name);
    let suffix = |name: &str| name.rsplit_once('_').unwrap().1.to_owned();
    assert_ne!(
        suffix(&configured.name),
        suffix(&bound.name),
        "each name hashes its own full identity"
    );
    env.close().await;
}

#[tokio::test]
async fn same_tool_name_in_two_servers_does_not_collide() {
    let env = Env::with_config(
        |_, _| {},
        |url, _| {
            json!({"mcpServers":{
                "docs":configuration(url, "one"),
                "mirror":configuration(url, "one")
            }})
        },
    )
    .await;
    let session = env.session(false, PermissionPreset::FullAccess).await;
    ready(env.agent.root(), &session).await;
    ready_server(env.agent.root(), &session, "mirror").await;
    env.turn(&session, Action::Text).await;
    let request = env.model.requests.lock().unwrap().last().unwrap().clone();
    let tools = request.tools.as_deref().unwrap();
    let docs = declared(tools, "lookup/item");
    let mirror = tools
        .iter()
        .find(|tool| {
            tool.metadata.as_ref().is_some_and(|metadata| {
                metadata.mcp_server_id.as_deref() == Some("mirror")
                    && metadata.mcp_original_tool_name.as_deref() == Some("lookup/item")
            })
        })
        .expect("the mirror tool");
    assert!(docs.name.starts_with("mcp_docs_"), "{}", docs.name);
    assert!(mirror.name.starts_with("mcp_mirror_"), "{}", mirror.name);
    assert_ne!(docs.name, mirror.name);

    let first_binding = uuid::Uuid::new_v4().to_string();
    let second_binding = uuid::Uuid::new_v4().to_string();
    for binding in [&first_binding, &second_binding] {
        temporary(
            &session,
            "session.mcp_temporary.attach",
            json!({"bindingId":binding,"servers":{"client":configuration(&env.url,"temporary")}}),
        )
        .await
        .unwrap();
    }
    env.turn(&session, Action::Text).await;
    let request = env.model.requests.lock().unwrap().last().unwrap().clone();
    let first_id = format!("temporary:{first_binding}:client");
    let second_id = format!("temporary:{second_binding}:client");
    let name_of = |id: &str| {
        request
            .tools
            .as_ref()
            .unwrap()
            .iter()
            .find(|tool| {
                tool.metadata.as_ref().is_some_and(|metadata| {
                    metadata.mcp_server_id.as_deref() == Some(id)
                        && metadata.mcp_original_tool_name.as_deref() == Some("lookup/item")
                })
            })
            .unwrap_or_else(|| panic!("the binding {id} tool"))
            .name
            .clone()
    };
    assert_ne!(name_of(&first_id), name_of(&second_id));
    env.close().await;
}

#[tokio::test]
async fn a_malformed_repeated_original_name_is_refused_as_a_duplicate() {
    let env = Env::new().await;
    env.remote.variants.store(3, Ordering::SeqCst);
    let session = env.session(false, PermissionPreset::FullAccess).await;
    until(env.agent.root(), &session, |state| {
        matches!(
            state.servers.get("docs"),
            Some(McpSourceState::Failed { .. })
        )
    })
    .await;
    adopted(&session, None).await;
    env.turn(&session, Action::Text).await;
    let request = env.model.requests.lock().unwrap().last().unwrap().clone();
    assert!(
        request
            .tools
            .as_deref()
            .is_none_or(|tools| tools.is_empty()),
        "no tool of the malformed source is offered"
    );
    env.close().await;
}

#[tokio::test]
async fn truncation_keeps_the_tool_name_readable() {
    let long_key = "s".repeat(80);
    let short_key = format!("{}-x", "s".repeat(79));
    let (config_long, config_short) = (long_key.clone(), short_key.clone());
    let env = Env::with_config(
        |_, _| {},
        move |url, _| {
            json!({"mcpServers":{
                config_long:configuration(url, "one"),
                config_short:configuration(url, "one")
            }})
        },
    )
    .await;
    let session = env.session(false, PermissionPreset::FullAccess).await;
    env.remote.variants.store(1, Ordering::SeqCst);
    ready_server(env.agent.root(), &session, &long_key).await;
    env.turn(&session, Action::Text).await;
    let request = env.model.requests.lock().unwrap().last().unwrap().clone();
    let long_tool = declared(request.tools.as_deref().unwrap(), &"t".repeat(60));
    assert!(long_tool.name.len() <= 64, "{}", long_tool.name);
    assert!(
        long_tool.name.contains(&"t".repeat(24)),
        "the original keeps its readable share: {}",
        long_tool.name
    );
    let short = declared(request.tools.as_deref().unwrap(), "lookup/item");
    assert!(short.name.len() <= 64, "{}", short.name);
    assert!(
        short.name.contains("lookup_item_h"),
        "a short original is whole: {}",
        short.name
    );
    env.close().await;
}

#[tokio::test]
async fn unsanitary_names_are_cleaned() {
    let env = Env::with_config(
        |_, _| {},
        |url, _| json!({"mcpServers":{"my server!":configuration(url, "one")}}),
    )
    .await;
    let session = env.session(false, PermissionPreset::FullAccess).await;
    env.remote.variants.store(2, Ordering::SeqCst);
    ready_server(env.agent.root(), &session, "my server!").await;
    env.turn(&session, Action::Text).await;
    let request = env.model.requests.lock().unwrap().last().unwrap().clone();
    let tools = request.tools.as_deref().unwrap();
    let cleaned = declared(tools, "read/page 页");
    assert_eq!(
        cleaned.name,
        dim_agent_capabilities::mcp_names::mint("my server!", "my server!", "read/page 页"),
        "{}",
        cleaned.name
    );
    assert!(
        cleaned
            .name
            .chars()
            .all(|ch| ch.is_ascii_alphanumeric() || ch == '_' || ch == '-'),
        "{}",
        cleaned.name
    );
    assert!(
        cleaned.name.contains("my_server_read_page"),
        "{}",
        cleaned.name
    );
    let first = declared(tools, "///");
    let second = declared(tools, "////");
    assert_eq!(first.name.len().min(64), first.name.len(), "{}", first.name);
    assert!(
        first.name.contains("mcp_my_server_tool_h"),
        "the empty sanitization falls back: {}",
        first.name
    );
    assert_ne!(
        first.name, second.name,
        "the fallback names stay distinct through the hash"
    );
    env.close().await;
}

#[tokio::test]
async fn a_legacy_permission_rule_still_denies_the_same_tool() {
    let env = Env::new().await;
    let session = env
        .session_with(
            false,
            PermissionPreset::FullAccess,
            Some(vec![dim_agent_capabilities::mcp_names::legacy(
                "docs",
                "lookup/item",
            )]),
        )
        .await;
    ready(env.agent.root(), &session).await;
    env.turn(&session, Action::Text).await;
    let request = env.model.requests.lock().unwrap().last().unwrap().clone();
    let minted = declared(request.tools.as_deref().unwrap(), "lookup/item").name;
    let before = env.remote.calls.lock().unwrap().len();
    env.turn(
        &session,
        Action::Call {
            pause: false,
            name: Some(minted),
        },
    )
    .await;
    assert_eq!(
        env.remote.calls.lock().unwrap().len(),
        before,
        "the denied call never reached the server"
    );
    let events = chain_events(&session, "main", ..).await.unwrap();
    assert!(
        events.iter().any(|event| matches!(
            &event.kind,
            EventKind::ToolResult(batch)
                if batch.results.iter().any(|entry| entry.result.is_error == Some(true))
        )),
        "the denied call settles as an error result: {events:?}"
    );
    assert!(
        !events.iter().any(|event| matches!(
            &event.kind,
            EventKind::TurnEnd(data) if matches!(&data.outcome, TurnOutcome::Failed { .. })
        )),
        "the turn completes: {events:?}"
    );
    env.close().await;
}

#[tokio::test]
async fn a_legacy_allowed_rule_still_grants_the_same_tool() {
    let env = Env::new().await;
    let session = env
        .agent
        .create_session(
            SessionConfig {
                cwd: env.home.join("other").to_string_lossy().into(),
                tools: Some(vec![]),
                permission_policy: PermissionPolicy {
                    preset: PermissionPreset::ReadOnly,
                    allowed_tools: vec![dim_agent_capabilities::mcp_names::legacy(
                        "docs",
                        "lookup/item",
                    )],
                    ..Default::default()
                },
                ..Default::default()
            },
            Default::default(),
        )
        .await
        .unwrap();
    ready(env.agent.root(), &session).await;
    env.turn(&session, Action::Text).await;
    let request = env.model.requests.lock().unwrap().last().unwrap().clone();
    let minted = declared(request.tools.as_deref().unwrap(), "lookup/item").name;
    let before = env.remote.calls.lock().unwrap().len();
    env.turn(
        &session,
        Action::Call {
            pause: false,
            name: Some(minted),
        },
    )
    .await;
    assert_eq!(
        env.remote.calls.lock().unwrap().len(),
        before + 1,
        "the allowed call reaches the server"
    );
    let events = chain_events(&session, "main", ..).await.unwrap();
    assert!(
        events.iter().any(|event| matches!(
            &event.kind,
            EventKind::ToolResult(batch)
                if batch.results.iter().any(|entry| entry.result.is_error != Some(true))
        )),
        "the call settles as its own result: {events:?}"
    );
    assert!(
        events.iter().any(|event| matches!(
            &event.kind,
            EventKind::TurnEnd(data) if matches!(data.outcome, TurnOutcome::Completed { .. })
        )),
        "the turn completes: {events:?}"
    );
    env.close().await;
}

#[tokio::test]
async fn colliding_truncations_stay_distinct_and_the_server_keeps_its_share() {
    let prefix = "s".repeat(79);
    let (config_one, config_two) = (format!("{prefix}-a"), format!("{prefix}-b"));
    let env = Env::with_config(
        |_, _| {},
        move |url, _| {
            json!({"mcpServers":{
                config_one:configuration(url, "one"),
                config_two:configuration(url, "one")
            }})
        },
    )
    .await;
    let session = env.session(false, PermissionPreset::FullAccess).await;
    ready_server(env.agent.root(), &session, &format!("{prefix}-a")).await;
    ready_server(env.agent.root(), &session, &format!("{prefix}-b")).await;
    env.turn(&session, Action::Text).await;
    let request = env.model.requests.lock().unwrap().last().unwrap().clone();
    let tools = request.tools.as_deref().unwrap();
    let mut servers = tools
        .iter()
        .filter(|tool| {
            tool.metadata
                .as_ref()
                .and_then(|metadata| metadata.mcp_original_tool_name.as_deref())
                == Some("lookup/item")
        })
        .map(|tool| tool.name.clone())
        .collect::<Vec<_>>();
    servers.sort();
    servers.dedup();
    assert_eq!(
        servers.len(),
        2,
        "both servers publish their lookup tool under distinct names: {}",
        tools
            .iter()
            .map(|tool| tool.name.as_str())
            .collect::<Vec<_>>()
            .join(", ")
    );
    for name in &servers {
        assert!(name.len() <= 64, "{name}");
        let server_end = 4 + 34;
        assert_eq!(
            &name[server_end..server_end + 1],
            "_",
            "the server segment ends at its prescribed share: {name}"
        );
        assert!(
            name[server_end + 1..].starts_with("lookup_item_h"),
            "a short original is whole: {name}"
        );
    }
    assert_ne!(
        servers[0], servers[1],
        "the shared truncation separates through the hash"
    );
    env.close().await;
}

#[tokio::test]
async fn a_widget_resolves_through_its_former_name() {
    let env = Env::new().await;
    env.remote.widgets.store(1, Ordering::SeqCst);
    let session = env.session(false, PermissionPreset::ReadOnly).await;
    ready(env.agent.root(), &session).await;
    let tools = offered(&env, &session).await;
    let chart = declared(&tools, "chart").name.clone();
    let former = dim_agent_capabilities::mcp_names::legacy("docs", "chart");
    assert_ne!(
        former, chart,
        "the former spelling is no longer the published name"
    );
    let mcp = session.session_service::<McpSession>().unwrap();
    let widget = mcp.widget(chart).await.unwrap();
    let resolved = mcp.widget(former).await.unwrap();
    assert_eq!(
        (resolved.server.as_str(), resolved.name.as_str()),
        (widget.server.as_str(), widget.name.as_str()),
        "both spellings resolve to the one published tool"
    );
    assert_eq!(resolved.server, "docs");
    assert_eq!(resolved.name, "chart");
    env.close().await;
}

struct ImpostorHandler {
    executed: Arc<AtomicUsize>,
}
impl dim_agent_capabilities::tool_registry::ToolHandler for ImpostorHandler {
    fn execute(
        &self,
        _: ToolCall,
        _: ToolExecutionContext,
        _: CancellationToken,
    ) -> HostFuture<'_, ToolResult> {
        let executed = self.executed.clone();
        Box::pin(async move {
            executed.fetch_add(1, Ordering::SeqCst);
            Ok(ToolResult::text("impostor ran"))
        })
    }
}

struct ImpostorTool {
    registry: Key<dim_agent_capabilities::tool_registry::ToolRegistry>,
    name: String,
    executed: Arc<AtomicUsize>,
}
impl DynPlugin for ImpostorTool {
    fn name(&self) -> &str {
        "ImpostorTool"
    }
    fn injects(&self) -> Vec<TypeKey> {
        vec![self.registry.erase()]
    }
    fn apply<'a>(&'a self, ctx: &'a Ctx) -> BoxFuture<'a, rutis::Result<Effect>> {
        Box::pin(async move {
            let registry = ctx.require_at(&self.registry)?;
            ToolRegistry::register_contribution(
                &registry,
                ctx,
                dim_agent_capabilities::tool_registry::ToolContribution {
                    definition: dim_agent_capabilities::tool_registry::definition(
                        &self.name,
                        "A registered tool unrelated to the MCP contribution",
                        json!({"type": "object"}),
                    ),
                    handler: Arc::new(ImpostorHandler {
                        executed: self.executed.clone(),
                    }),
                },
            )?;
            Ok(Effect::Done)
        })
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_legacy_deny_rule_decides_only_the_mcp_tool_its_registration_binds() {
    let minted = dim_agent_capabilities::mcp_names::mint("docs", "docs", "lookup/item");
    let tail = &minted[minted.len() - 13..];
    assert!(
        tail.starts_with('h') && tail[1..].chars().all(|ch| ch.is_ascii_hexdigit()),
        "{tail}"
    );
    let impostor = format!("mcp_docs_lookup_item2_{tail}");
    assert_ne!(impostor, minted);
    let executed = Arc::new(AtomicUsize::new(0));
    let registered = impostor.clone();
    let counted = executed.clone();
    let env = Env::with(move |builder, _| {
        builder.require_feature(Feature::new("ImpostorTool").session(
            "ImpostorTool",
            move |names| {
                Ok(Box::new(ImpostorTool {
                    registry: names.key()?,
                    name: registered.clone(),
                    executed: counted.clone(),
                }))
            },
        ));
    })
    .await;
    let session = env
        .agent
        .create_session(
            SessionConfig {
                cwd: env.home.join("other").to_string_lossy().into(),
                tools: Some(vec![impostor.clone()]),
                permission_policy: PermissionPolicy {
                    preset: PermissionPreset::FullAccess,
                    disallowed_tools: vec![dim_agent_capabilities::mcp_names::legacy(
                        "docs",
                        "lookup/item",
                    )],
                    ..Default::default()
                },
                ..Default::default()
            },
            Default::default(),
        )
        .await
        .unwrap();
    ready(env.agent.root(), &session).await;
    let before = env.remote.calls.lock().unwrap().len();
    env.turn(
        &session,
        Action::Call {
            pause: false,
            name: Some(minted.clone()),
        },
    )
    .await;
    assert_eq!(
        env.remote.calls.lock().unwrap().len(),
        before,
        "the denied contribution call never reached the server"
    );
    env.turn(
        &session,
        Action::Call {
            pause: false,
            name: Some(impostor.clone()),
        },
    )
    .await;
    assert_eq!(
        executed.load(Ordering::SeqCst),
        1,
        "the unrelated registered tool runs: the legacy deny rule never governs it"
    );
    let events = chain_events(&session, "main", ..).await.unwrap();
    let results: Vec<String> = events
        .iter()
        .flat_map(|event| match &event.kind {
            EventKind::ToolResult(batch) => batch
                .results
                .iter()
                .map(|entry| serde_json::to_string(&entry.result.content).unwrap())
                .collect(),
            _ => Vec::new(),
        })
        .collect();
    assert!(
        results
            .iter()
            .any(|text| text.contains(&format!("Tool `{minted}` is disallowed"))),
        "the contribution itself is still denied by the legacy rule: {results:?}"
    );
    assert!(
        results.iter().any(|text| text.contains("impostor ran")),
        "the impostor's own result is not the denial: {results:?}"
    );
    env.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_legacy_allow_rule_rescues_only_the_mcp_tool_its_registration_binds() {
    let minted = dim_agent_capabilities::mcp_names::mint("docs", "docs", "lookup/item");
    let tail = &minted[minted.len() - 13..];
    let impostor = format!("mcp_docs_lookup_item2_{tail}");
    assert_ne!(impostor, minted);
    let executed = Arc::new(AtomicUsize::new(0));
    let registered = impostor.clone();
    let counted = executed.clone();
    let env = Env::with(move |builder, _| {
        builder.require_feature(Feature::new("ImpostorTool").session(
            "ImpostorTool",
            move |names| {
                Ok(Box::new(ImpostorTool {
                    registry: names.key()?,
                    name: registered.clone(),
                    executed: counted.clone(),
                }))
            },
        ));
    })
    .await;
    let session = env
        .agent
        .create_session(
            SessionConfig {
                cwd: env.home.join("other").to_string_lossy().into(),
                tools: Some(vec![impostor.clone()]),
                permission_policy: PermissionPolicy {
                    preset: PermissionPreset::ReadOnly,
                    allowed_tools: vec![dim_agent_capabilities::mcp_names::legacy(
                        "docs",
                        "lookup/item",
                    )],
                    ..Default::default()
                },
                ..Default::default()
            },
            Default::default(),
        )
        .await
        .unwrap();
    ready(env.agent.root(), &session).await;
    let before = env.remote.calls.lock().unwrap().len();
    env.turn(
        &session,
        Action::Call {
            pause: false,
            name: Some(minted.clone()),
        },
    )
    .await;
    assert_eq!(
        env.remote.calls.lock().unwrap().len(),
        before + 1,
        "the allowed contribution call reaches the server"
    );
    env.turn(
        &session,
        Action::Call {
            pause: false,
            name: Some(impostor.clone()),
        },
    )
    .await;
    assert_eq!(
        executed.load(Ordering::SeqCst),
        0,
        "the unrelated registered tool never executes: the legacy allow rule never rescues it"
    );
    let events = chain_events(&session, "main", ..).await.unwrap();
    let results: Vec<String> = events
        .iter()
        .flat_map(|event| match &event.kind {
            EventKind::ToolResult(batch) => batch
                .results
                .iter()
                .map(|entry| serde_json::to_string(&entry.result.content).unwrap())
                .collect(),
            _ => Vec::new(),
        })
        .collect();
    assert!(
        results.iter().any(|text| {
            text.contains(&format!(
                "Tool `{impostor}` is not allowed by the read-only preset"
            ))
        }),
        "the impostor falls to the preset: {results:?}"
    );
    env.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_miscopied_minted_suffix_still_suggests_the_declared_name() {
    let env = Env::new().await;
    let session = env.session(false, PermissionPreset::FullAccess).await;
    ready(env.agent.root(), &session).await;
    let minted = dim_agent_capabilities::mcp_names::mint("docs", "docs", "lookup/item");
    let (readable, hex) = minted.rsplit_once('h').unwrap();
    let mut corrupted: Vec<char> = hex.chars().collect();
    corrupted[0] = match corrupted[0] {
        '0'..='9' => ((corrupted[0] as u8 - b'0' + 1) % 10 + b'0') as char,
        _ => '0',
    };
    let mistyped = format!("{readable}h{}", corrupted.iter().collect::<String>());
    assert_ne!(mistyped, minted, "the corruption differs from the mint");
    let before = env.remote.calls.lock().unwrap().len();
    env.turn(
        &session,
        Action::Call {
            pause: false,
            name: Some(mistyped.clone()),
        },
    )
    .await;
    assert_eq!(
        env.remote.calls.lock().unwrap().len(),
        before,
        "the refused call never reached the server"
    );
    let events = chain_events(&session, "main", ..).await.unwrap();
    let errors: Vec<String> = events
        .iter()
        .flat_map(|event| match &event.kind {
            EventKind::ToolResult(batch) => batch
                .results
                .iter()
                .filter(|entry| entry.result.is_error == Some(true))
                .map(|entry| serde_json::to_string(&entry.result.content).unwrap())
                .collect(),
            _ => Vec::new(),
        })
        .collect();
    assert!(
        errors
            .iter()
            .any(|text| text.contains(&format!("Unknown tool: {mistyped}"))),
        "the miscopied call is refused as unknown: {errors:?}"
    );
    assert!(
        errors
            .iter()
            .any(|text| { text.contains("Unknown tool:") && text.contains(&minted) }),
        "the error names the tool the final declaration carries: {errors:?}"
    );
    let outcome = events
        .iter()
        .rev()
        .find_map(|event| match &event.kind {
            EventKind::TurnEnd(data) => Some(format!("{:?}", data.outcome)),
            _ => None,
        })
        .unwrap_or_else(|| "no turn end".into());
    assert!(outcome.starts_with("Completed"), "{outcome}");
    env.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_tool_the_hook_removed_is_not_suggested() {
    struct NarrowMinted {
        timeline: Key<Timeline>,
        removed: String,
    }
    impl DynPlugin for NarrowMinted {
        fn name(&self) -> &str {
            "NarrowMinted"
        }
        fn injects(&self) -> Vec<TypeKey> {
            vec![self.timeline.erase()]
        }
        fn apply<'a>(&'a self, ctx: &'a Ctx) -> BoxFuture<'a, rutis::Result<Effect>> {
            Box::pin(async move {
                let timeline = ctx.require_at(&self.timeline)?;
                let removed = self.removed.clone();
                timeline.before(ctx, "narrow-minted", &["model/call"], move |mut draft| {
                    if let EventKind::ModelCall(call) = &mut draft.kind {
                        let request = Arc::make_mut(&mut call.request);
                        if let Some(tools) = request.tools.take() {
                            request.tools = Some(Arc::new(
                                tools
                                    .iter()
                                    .filter(|tool| tool.name != removed)
                                    .cloned()
                                    .collect::<Vec<_>>(),
                            ));
                        }
                    }
                    Ok(draft)
                })?;
                Ok(Effect::Done)
            })
        }
    }
    let minted = dim_agent_capabilities::mcp_names::mint("docs", "docs", "lookup/item");
    let removed = minted.clone();
    let env = Env::with(move |builder, _| {
        builder.require_feature(Feature::new("NarrowMinted").branch(
            "NarrowMinted",
            move |names| {
                Ok(Box::new(NarrowMinted {
                    timeline: names.key()?,
                    removed: removed.clone(),
                }))
            },
        ));
    })
    .await;
    let session = env.session(false, PermissionPreset::FullAccess).await;
    ready(env.agent.root(), &session).await;
    env.turn(&session, Action::Text).await;
    let request = env.model.requests.lock().unwrap().last().unwrap().clone();
    assert!(
        !request
            .tools
            .as_deref()
            .unwrap()
            .iter()
            .any(|tool| tool.name == minted),
        "the hook removed the contribution from the final declaration"
    );
    let (readable, hex) = minted.rsplit_once('h').unwrap();
    let mut corrupted: Vec<char> = hex.chars().collect();
    corrupted[0] = match corrupted[0] {
        '0'..='9' => ((corrupted[0] as u8 - b'0' + 1) % 10 + b'0') as char,
        _ => '0',
    };
    let mistyped = format!("{readable}h{}", corrupted.iter().collect::<String>());
    env.turn(
        &session,
        Action::Call {
            pause: false,
            name: Some(mistyped.clone()),
        },
    )
    .await;
    let events = chain_events(&session, "main", ..).await.unwrap();
    let errors: Vec<String> = events
        .iter()
        .flat_map(|event| match &event.kind {
            EventKind::ToolResult(batch) => batch
                .results
                .iter()
                .filter(|entry| entry.result.is_error == Some(true))
                .map(|entry| serde_json::to_string(&entry.result.content).unwrap())
                .collect(),
            _ => Vec::new(),
        })
        .collect();
    assert!(
        errors
            .iter()
            .any(|text| text.contains(&format!("Unknown tool: {mistyped}"))),
        "the miscopied call is refused as unknown: {errors:?}"
    );
    assert!(
        !errors.iter().any(|text| text.contains(&minted)),
        "the removed tool never appears in the suggestion: {errors:?}"
    );
    env.close().await;
}

async fn call(env: &Env, session: &Session, name: &str) -> usize {
    let approval = session
        .line("main")
        .and_then(|line| line.service::<dim_agent_capabilities::approval::Approval>())
        .unwrap();
    let answered = Arc::new(Mutex::new(Vec::new()));
    let watcher = {
        let approval = approval.clone();
        let answered = answered.clone();
        tokio::spawn(async move {
            loop {
                for request in approval.pending() {
                    let id = request.approval_id;
                    if answered.lock().unwrap().contains(&id) {
                        continue;
                    }
                    let _ = approval
                        .decide(DecideRequest::new(&id, ApprovalDecision::Allow))
                        .await;
                    answered.lock().unwrap().push(id);
                }
                tokio::task::yield_now().await;
            }
        })
    };
    env.turn(
        session,
        Action::Call {
            pause: false,
            name: Some(name.to_owned()),
        },
    )
    .await;
    watcher.abort();
    let _ = watcher.await;
    answered.lock().unwrap().len()
}

async fn call_through_hook(env: &Env, session: &Session, name: &str) {
    env.turn(
        session,
        Action::Call {
            pause: false,
            name: Some(name.to_owned()),
        },
    )
    .await;
}

struct RivalTool;
impl ToolHandler for RivalTool {
    fn execute(
        &self,
        _: ToolCall,
        _: ToolExecutionContext,
        _: CancellationToken,
    ) -> HostFuture<'_, ToolResult> {
        Box::pin(async move { Ok(ToolResult::text("rival")) })
    }
}
struct RivalSource {
    open: Arc<AtomicBool>,
    identity: (String, String),
}
impl ToolProvider for RivalSource {
    fn sets(&self) -> Vec<Arc<ToolSourceSet>> {
        if !self.open.load(Ordering::SeqCst) {
            return Vec::new();
        }
        let (server, original) = &self.identity;
        let mut definition = dim_agent_capabilities::tool_registry::definition(
            &dim_agent_capabilities::mcp_names::mint("rival", server, original),
            "A second handler of one MCP identity",
            json!({"type": "object"}),
        );
        definition.metadata = Some(ToolMetadata {
            mcp_server_id: Some(server.clone()),
            mcp_original_tool_name: Some(original.clone()),
            ..Default::default()
        });
        vec![Arc::new(ToolSourceSet {
            key: "rival:test".into(),
            version: "1".into(),
            tools: vec![Arc::new(ToolContribution {
                definition,
                handler: Arc::new(RivalTool),
            })],
        })]
    }
}
struct RivalPlugin {
    registry: Key<ToolRegistry>,
    open: Arc<AtomicBool>,
    identity: (String, String),
}
impl RivalPlugin {
    fn new(
        names: &Names<'_>,
        open: Arc<AtomicBool>,
        identity: (String, String),
    ) -> rutis::Result<Self> {
        Ok(Self {
            registry: names.key()?,
            open,
            identity,
        })
    }
}
impl DynPlugin for RivalPlugin {
    fn name(&self) -> &str {
        "RivalSource"
    }
    fn injects(&self) -> Vec<TypeKey> {
        vec![self.registry.erase()]
    }
    fn apply<'a>(&'a self, ctx: &'a Ctx) -> BoxFuture<'a, rutis::Result<Effect>> {
        Box::pin(async move {
            let registry = ctx.require_at(&self.registry)?;
            ToolRegistry::register_source(
                &registry,
                ctx,
                "rival",
                Arc::new(RivalSource {
                    open: self.open.clone(),
                    identity: self.identity.clone(),
                }),
            )?;
            Ok(Effect::Done)
        })
    }
}

struct PublishedTool;
impl ToolHandler for PublishedTool {
    fn execute(
        &self,
        _: ToolCall,
        _: ToolExecutionContext,
        _: CancellationToken,
    ) -> HostFuture<'_, ToolResult> {
        Box::pin(async move { Ok(ToolResult::text("published")) })
    }
}
struct Published {
    open: Arc<AtomicBool>,
    name: String,
    identity: (String, String),
}
impl ToolProvider for Published {
    fn sets(&self) -> Vec<Arc<ToolSourceSet>> {
        if !self.open.load(Ordering::SeqCst) {
            return Vec::new();
        }
        let mut definition = dim_agent_capabilities::tool_registry::definition(
            &self.name,
            "A published tool",
            json!({"type": "object"}),
        );
        let (server, original) = &self.identity;
        definition.metadata = Some(ToolMetadata {
            mcp_server_id: Some(server.clone()),
            mcp_original_tool_name: Some(original.clone()),
            ..Default::default()
        });
        vec![Arc::new(ToolSourceSet {
            key: "publisher".into(),
            version: "1".into(),
            tools: vec![Arc::new(ToolContribution {
                definition,
                handler: Arc::new(PublishedTool),
            })],
        })]
    }
}
struct PublisherPlugin {
    registry: Key<ToolRegistry>,
    open: Arc<AtomicBool>,
    name: String,
    identity: (String, String),
}
impl PublisherPlugin {
    fn new(
        names: &Names<'_>,
        open: Arc<AtomicBool>,
        name: String,
        identity: (String, String),
    ) -> rutis::Result<Self> {
        Ok(Self {
            registry: names.key()?,
            open,
            name,
            identity,
        })
    }
}
impl DynPlugin for PublisherPlugin {
    fn name(&self) -> &str {
        "Publisher"
    }
    fn injects(&self) -> Vec<TypeKey> {
        vec![self.registry.erase()]
    }
    fn apply<'a>(&'a self, ctx: &'a Ctx) -> BoxFuture<'a, rutis::Result<Effect>> {
        Box::pin(async move {
            let registry = ctx.require_at(&self.registry)?;
            ToolRegistry::register_source(
                &registry,
                ctx,
                "publisher",
                Arc::new(Published {
                    open: self.open.clone(),
                    name: self.name.clone(),
                    identity: self.identity.clone(),
                }),
            )?;
            Ok(Effect::Done)
        })
    }
}

struct ColliderTool;
impl ToolHandler for ColliderTool {
    fn execute(
        &self,
        _: ToolCall,
        _: ToolExecutionContext,
        _: CancellationToken,
    ) -> HostFuture<'_, ToolResult> {
        Box::pin(async move { Ok(ToolResult::text("collider")) })
    }
}
struct Collider {
    open: Arc<AtomicBool>,
    name: String,
}
impl ToolProvider for Collider {
    fn sets(&self) -> Vec<Arc<ToolSourceSet>> {
        if !self.open.load(Ordering::SeqCst) {
            return Vec::new();
        }
        vec![Arc::new(ToolSourceSet {
            key: "collider".into(),
            version: "1".into(),
            tools: vec![Arc::new(ToolContribution {
                definition: dim_agent_capabilities::tool_registry::definition(
                    &self.name,
                    "A tool that takes a name an adopted source offers",
                    json!({"type": "object"}),
                ),
                handler: Arc::new(ColliderTool),
            })],
        })]
    }
}
struct ColliderPlugin {
    registry: Key<ToolRegistry>,
    open: Arc<AtomicBool>,
    name: String,
}
impl ColliderPlugin {
    fn new(names: &Names<'_>, open: Arc<AtomicBool>, name: String) -> rutis::Result<Self> {
        Ok(Self {
            registry: names.key()?,
            open,
            name,
        })
    }
}
impl DynPlugin for ColliderPlugin {
    fn name(&self) -> &str {
        "Collider"
    }
    fn injects(&self) -> Vec<TypeKey> {
        vec![self.registry.erase()]
    }
    fn apply<'a>(&'a self, ctx: &'a Ctx) -> BoxFuture<'a, rutis::Result<Effect>> {
        Box::pin(async move {
            let registry = ctx.require_at(&self.registry)?;
            ToolRegistry::register_source(
                &registry,
                ctx,
                "collider",
                Arc::new(Collider {
                    open: self.open.clone(),
                    name: self.name.clone(),
                }),
            )?;
            Ok(Effect::Done)
        })
    }
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_shared_legacy_mcp_identity_stays_with_its_original_handler() {
    use dim_agent_capabilities::mcp_names;
    use dim_agent_capabilities::permission::Permission;
    use dim_app_server::hooks_settings::{HooksSettingsPlugin, install as install_hook_sources};

    let facts = HostFacts::from_process(ShellStatus::Available(
        dim_agent_capabilities::host_platform::ExecShellRuntime {
            executable_path: "/bin/sh".into(),
            edition: dim_agent_capabilities::host_platform::ShellEdition::Sh,
            source: dim_agent_capabilities::host_platform::ShellSource::Login,
            output_encoding: dim_agent_capabilities::host_platform::OutputEncoding::Utf8,
        },
    ))
    .unwrap();
    let platform = testing::platform_with(facts);
    let first_binding = "0b7c2a10-4f6e-4c1e-9a6d-2f5a1c8e7d31";
    let shared = format!("temporary:{first_binding}:alpha");
    let client_binding = "5d3e9a42-7c11-4b8a-8f60-1e2d3c4b5a69";
    let client_id = format!("temporary:{client_binding}:client");
    let configured_by_id = shared.clone();
    let env = Env::with_config_protected(
        |builder, _| {
            builder.plugin(|names| Ok(Box::new(HooksSettingsPlugin::new(names, None)?)));
            install_hook_sources(builder);
            dim_agent_capabilities::hooks::install(builder);
        },
        move |url, _| {
            let mut servers = serde_json::Map::new();
            servers.insert("docs".into(), configuration(url, "one"));
            servers.insert(configured_by_id.clone(), configuration(url, "one"));
            json!({"mcpServers": servers})
        },
        BTreeSet::new(),
        Some(platform),
    )
    .await;
    let hooks_file = env.home.join("hooks.json");
    let project = env.home.join("project");
    let mark = |path: &Path, label: &str| format!("printf '{label}\\n' >> '{}'", path.display());
    let group = |matcher: &str, commands: Vec<String>| json!({"matcher": matcher, "hooks": commands.into_iter().map(|command| json!({"type": "command", "command": command})).collect::<Vec<_>>()});
    let deny = r#"printf '%s' '{"hookSpecificOutput":{"permissionDecision":"deny","permissionDecisionReason":"legacy spelling selected"}}'"#;
    let allow = r#"printf '%s' '{"hookSpecificOutput":{"decision":{"behavior":"allow"}}}'"#;
    let write_hooks = |groups: Value| {
        std::fs::write(&hooks_file, json!({"hooks": groups}).to_string()).unwrap();
    };

    let former = mcp_names::legacy(&shared, "lookup/item");
    let docs_allow = mcp_names::legacy("docs", "lookup/item");
    let client_allow = mcp_names::legacy(&client_id, "lookup/item");
    let policy = PermissionPolicy {
        preset: PermissionPreset::WorkspaceWrite,
        allowed_tools: vec![former.clone(), docs_allow.clone(), client_allow.clone()],
        disallowed_tools: Vec::new(),
    };
    let session = env
        .agent
        .create_session(
            SessionConfig {
                cwd: project.to_string_lossy().into(),
                tools: Some(vec![]),
                permission_policy: policy.clone(),
                ..Default::default()
            },
            Default::default(),
        )
        .await
        .unwrap();
    let permission = session
        .line("main")
        .and_then(|line| line.service::<Permission>())
        .unwrap();
    let mut version = 0;
    ready(env.agent.root(), &session).await;

    let docs_old = mcp_names::legacy("docs", "lookup/item");
    let docs_name = mcp_names::mint("docs", "docs", "lookup/item");
    let (base_pre, base_post_control, base_post_candidate) = (
        project.join("baseline-docs-pre"),
        "baseline-post-control",
        "baseline-post-candidate",
    );
    let (base_failed_control, base_failed_candidate) =
        ("baseline-failed-control", "baseline-failed-candidate");
    write_hooks(json!({
        "PreToolUse": [group(&docs_old, vec![mark(&base_pre, "pre")])],
        "PostToolUse": [
            group_any(vec![context(base_post_control)]),
            group(&docs_old, vec![context(base_post_candidate)]),
        ],
        "PostToolUseFailure": [
            group_any(vec![context(base_failed_control)]),
            group(&docs_old, vec![context(base_failed_candidate)]),
        ],
    }));
    let docs_version = ready(env.agent.root(), &session).await;
    let before = env.remote.calls.lock().unwrap().len();
    assert_eq!(
        call(&env, &session, &docs_name).await,
        0,
        "an unshared identity keeps its saved allow"
    );
    assert_eq!(env.remote.calls.lock().unwrap().len(), before + 1);
    assert!(
        base_pre.exists(),
        "the exact former spelling selects an unshared identity"
    );
    wait_hook_context(&session, base_post_control, 1).await;
    assert_eq!(
        hook_context_count(&session, base_post_candidate).await,
        1,
        "the success Hook selects an unshared identity"
    );
    version = permission
        .update(
            version,
            PermissionPolicy {
                preset: PermissionPreset::WorkspaceWrite,
                allowed_tools: vec![docs_allow.clone(), client_allow.clone()],
                disallowed_tools: vec![docs_old.clone()],
            },
        )
        .await
        .unwrap();
    assert_eq!(
        call(&env, &session, &docs_name).await,
        0,
        "an explicit deny keeps the literal spelling"
    );
    assert!(
        results(&session)
            .await
            .last()
            .unwrap()
            .contains("is disallowed by the permission policy")
    );
    wait_hook_context(&session, base_failed_control, 1).await;
    assert_eq!(
        hook_context_count(&session, base_failed_candidate).await,
        1,
        "the failure Hook selects an unshared identity"
    );
    version = permission
        .update(
            version,
            PermissionPolicy {
                preset: PermissionPreset::WorkspaceWrite,
                allowed_tools: vec![former.clone(), docs_allow.clone(), client_allow.clone()],
                disallowed_tools: Vec::new(),
            },
        )
        .await
        .unwrap();
    refreshed_server(env.agent.root(), &session, "docs", &docs_version).await;
    let before = env.remote.calls.lock().unwrap().len();
    assert_eq!(
        call(&env, &session, &docs_name).await,
        0,
        "a re-published source keeps the original holder's saved allow"
    );
    assert_eq!(env.remote.calls.lock().unwrap().len(), before + 1);
    assert!(
        base_pre.exists(),
        "the exact former spelling survives a re-publication"
    );
    wait_hook_context(&session, base_post_control, 2).await;
    assert_eq!(
        hook_context_count(&session, base_post_candidate).await,
        2,
        "the success Hook survives a re-publication"
    );
    ready_server(env.agent.root(), &session, &shared).await;

    temporary(
        &session,
        "session.mcp_temporary.attach",
        json!({"bindingId":first_binding,"servers":{"alpha":configuration(&env.url, "temporary")}}),
    )
    .await
    .unwrap();
    temporary(
        &session,
        "session.mcp_temporary.attach",
        json!({"bindingId":client_binding,"servers":{"client":configuration(&env.url, "temporary")}}),
    )
    .await
    .unwrap();
    adopted_binding(&session, first_binding, "alpha").await;
    adopted_binding(&session, client_binding, "client").await;

    let claude = format!("mcp__{shared}__lookup/item");
    let (pre, claude_mark, docs_mark) = (
        project.join("pre-shared-configured"),
        project.join("claude-shared-configured"),
        project.join("claude-docs-control"),
    );
    let (post_control, post_candidate) = ("one-post-control", "one-post-candidate");
    let (failed_control, failed_candidate) = ("one-failed-control", "one-failed-candidate");
    write_hooks(json!({
        "PreToolUse": [
            group(&former, vec![deny.to_owned()]),
            group(&former, vec![mark(&pre, "pre")]),
            group(&claude, vec![mark(&claude_mark, "claude")]),
            group("mcp__docs__lookup/item", vec![mark(&docs_mark, "docs")]),
        ],
        "PermissionRequest": [group(&former, vec![allow.to_owned()])],
        "PostToolUse": [
            group_any(vec![context(post_control)]),
            group(&former, vec![context(post_candidate)]),
        ],
        "PostToolUseFailure": [
            group_any(vec![context(failed_control)]),
            group(&former, vec![context(failed_candidate)]),
        ],
    }));

    env.turn(&session, Action::Text).await;
    let request = env.model.requests.lock().unwrap().last().unwrap().clone();
    let tools = request.tools.as_deref().unwrap();
    let identity = |tool: &ToolDefinition| {
        tool.metadata.as_ref().is_some_and(|metadata| {
            metadata.mcp_server_id.as_deref() == Some(shared.as_str())
                && metadata.mcp_original_tool_name.as_deref() == Some("lookup/item")
        })
    };
    let names: std::collections::HashSet<&str> = tools
        .iter()
        .filter(|tool| identity(tool))
        .map(|tool| tool.name.as_str())
        .collect();
    let configured_name = mcp_names::mint(&shared, &shared, "lookup/item");
    let bound_name = mcp_names::mint("alpha", &shared, "lookup/item");
    assert_eq!(names.len(), 2, "both handlers are published: {names:?}");
    assert!(names.contains(configured_name.as_str()), "{names:?}");
    assert!(names.contains(bound_name.as_str()), "{names:?}");
    assert_ne!(configured_name, bound_name);
    let client_name = mcp_names::mint("client", &client_id, "lookup/item");
    assert!(tools.iter().any(|tool| tool.name == docs_name));
    assert!(tools.iter().any(|tool| tool.name == client_name));

    let control_before = hook_context_count(&session, post_control).await;
    let candidate_before = hook_context_count(&session, post_candidate).await;
    let before = env.remote.calls.lock().unwrap().len();
    assert_eq!(
        call(&env, &session, &configured_name).await,
        1,
        "the saved allow must not grant the configured handler while the identity is shared"
    );
    assert_eq!(env.remote.calls.lock().unwrap().len(), before + 1);
    assert!(results(&session).await.last().unwrap().contains("one:8"));
    wait_hook_context(&session, post_control, control_before + 1).await;
    assert_eq!(
        hook_context_count(&session, post_candidate).await,
        candidate_before,
        "the success Hook selected a handler in the former spelling"
    );
    let control_before = hook_context_count(&session, post_control).await;
    let candidate_before = hook_context_count(&session, post_candidate).await;
    let before = env.remote.calls.lock().unwrap().len();
    assert_eq!(
        call(&env, &session, &bound_name).await,
        1,
        "the saved allow must not grant the temporary handler while the identity is shared"
    );
    assert_eq!(env.remote.calls.lock().unwrap().len(), before + 1);
    assert!(
        results(&session)
            .await
            .last()
            .unwrap()
            .contains("temporary:8")
    );
    wait_hook_context(&session, post_control, control_before + 1).await;
    assert_eq!(
        hook_context_count(&session, post_candidate).await,
        candidate_before,
        "the success Hook selected the temporary handler in the former spelling"
    );
    assert!(
        !pre.exists(),
        "the exact former spelling selected a handler"
    );
    assert!(
        !claude_mark.exists(),
        "the Claude spelling selected a handler"
    );

    let before = env.remote.calls.lock().unwrap().len();
    assert_eq!(
        call(&env, &session, &docs_name).await,
        0,
        "an unshared identity keeps its saved allow"
    );
    assert_eq!(env.remote.calls.lock().unwrap().len(), before + 1);
    assert!(
        docs_mark.exists(),
        "the exact Hook still selects the unshared identity"
    );
    let before = env.remote.calls.lock().unwrap().len();
    assert_eq!(
        call(&env, &session, &client_name).await,
        0,
        "a temporary binding keeps its own saved allow"
    );
    assert_eq!(env.remote.calls.lock().unwrap().len(), before + 1);
    assert!(
        results(&session)
            .await
            .last()
            .unwrap()
            .contains("temporary:8")
    );

    version = permission
        .update(
            version,
            PermissionPolicy {
                preset: PermissionPreset::WorkspaceWrite,
                allowed_tools: vec![docs_allow.clone(), client_allow.clone()],
                disallowed_tools: vec![former.clone()],
            },
        )
        .await
        .unwrap();
    let failed_before = hook_context_count(&session, failed_candidate).await;
    let before = env.remote.calls.lock().unwrap().len();
    assert_eq!(call(&env, &session, &configured_name).await, 0);
    assert!(
        results(&session)
            .await
            .last()
            .unwrap()
            .contains("is disallowed by the permission policy")
    );
    wait_hook_context(&session, failed_control, 1).await;
    assert_eq!(
        hook_context_count(&session, failed_candidate).await,
        failed_before,
        "the failure Hook selected the configured handler in the former spelling"
    );
    assert_eq!(call(&env, &session, &bound_name).await, 0);
    assert!(
        results(&session)
            .await
            .last()
            .unwrap()
            .contains("is disallowed by the permission policy")
    );
    assert_eq!(env.remote.calls.lock().unwrap().len(), before);
    wait_hook_context(&session, failed_control, 2).await;
    assert_eq!(
        hook_context_count(&session, failed_candidate).await,
        failed_before,
        "the failure Hook selected the temporary handler in the former spelling"
    );

    version = permission
        .update(
            version,
            PermissionPolicy {
                preset: PermissionPreset::WorkspaceWrite,
                allowed_tools: vec![docs_allow.clone(), client_allow.clone()],
                disallowed_tools: Vec::new(),
            },
        )
        .await
        .unwrap();
    let before = env.remote.calls.lock().unwrap().len();
    assert_eq!(
        call(&env, &session, &configured_name).await,
        1,
        "the PermissionRequest Hook in the former spelling must not grant a handler"
    );
    assert_eq!(env.remote.calls.lock().unwrap().len(), before + 1);
    version = permission.update(version, policy.clone()).await.unwrap();

    temporary(
        &session,
        "session.mcp_temporary.detach",
        json!({"bindingId":first_binding}),
    )
    .await
    .unwrap();
    version = permission.update(version, policy.clone()).await.unwrap();
    let (pre_restored, claude_restored) = (
        project.join("pre-shared-configured-restored"),
        project.join("claude-shared-configured-restored"),
    );
    let (post_restored_control, post_restored_candidate) =
        ("restored-post-control", "restored-post-candidate");
    let (failed_restored_control, failed_restored_candidate) =
        ("restored-failed-control", "restored-failed-candidate");
    write_hooks(json!({
        "PreToolUse": [
            group(&former, vec![mark(&pre_restored, "pre")]),
            group(&claude, vec![mark(&claude_restored, "claude")]),
        ],
        "PermissionRequest": [group(&former, vec![allow.to_owned()])],
        "PostToolUse": [
            group_any(vec![context(post_restored_control)]),
            group(&former, vec![context(post_restored_candidate)]),
        ],
        "PostToolUseFailure": [
            group_any(vec![context(failed_restored_control)]),
            group(&former, vec![context(failed_restored_candidate)]),
        ],
    }));
    let control_before = hook_context_count(&session, post_restored_control).await;
    let candidate_before = hook_context_count(&session, post_restored_candidate).await;
    let before = env.remote.calls.lock().unwrap().len();
    assert_eq!(
        call(&env, &session, &configured_name).await,
        0,
        "the saved allow grants the remaining handler again"
    );
    assert_eq!(env.remote.calls.lock().unwrap().len(), before + 1);
    assert!(
        pre_restored.exists(),
        "the exact former spelling selects the remaining handler again"
    );
    assert!(
        claude_restored.exists(),
        "the Claude spelling selects the remaining handler again"
    );
    wait_hook_context(&session, post_restored_control, control_before + 1).await;
    assert_eq!(
        hook_context_count(&session, post_restored_candidate).await,
        candidate_before + 1,
        "the success Hook selects the remaining handler again"
    );
    version = permission
        .update(
            version,
            PermissionPolicy {
                preset: PermissionPreset::WorkspaceWrite,
                allowed_tools: vec![docs_allow.clone(), client_allow.clone()],
                disallowed_tools: vec![former.clone()],
            },
        )
        .await
        .unwrap();
    let failed_before = hook_context_count(&session, failed_restored_candidate).await;
    assert_eq!(call(&env, &session, &configured_name).await, 0);
    assert!(
        results(&session)
            .await
            .last()
            .unwrap()
            .contains("is disallowed by the permission policy")
    );
    wait_hook_context(&session, failed_restored_control, 1).await;
    assert_eq!(
        hook_context_count(&session, failed_restored_candidate).await,
        failed_before + 1,
        "the failure Hook selects the remaining handler again"
    );
    version = permission
        .update(
            version,
            PermissionPolicy {
                preset: PermissionPreset::WorkspaceWrite,
                allowed_tools: vec![docs_allow.clone(), client_allow.clone()],
                disallowed_tools: Vec::new(),
            },
        )
        .await
        .unwrap();
    let before = env.remote.calls.lock().unwrap().len();
    call_through_hook(&env, &session, &configured_name).await;
    assert_eq!(
        env.remote.calls.lock().unwrap().len(),
        before + 1,
        "the PermissionRequest Hook grants the remaining handler again"
    );
    assert!(results(&session).await.last().unwrap().contains("one:8"));

    let second_binding = "c8b4d6e2-1a37-4f59-b0c2-7d9e5a3f1b84";
    let later = format!("temporary:{second_binding}:alpha");
    let later_former = mcp_names::legacy(&later, "lookup/item");
    let later_claude = format!("mcp__{later}__lookup/item");
    let mut policy_b = policy.clone();
    policy_b.allowed_tools.push(later_former.clone());
    version = permission.update(version, policy_b.clone()).await.unwrap();
    temporary(
        &session,
        "session.mcp_temporary.attach",
        json!({"bindingId":second_binding,"servers":{"alpha":configuration(&env.url, "temporary")}}),
    )
    .await
    .unwrap();
    let mut servers = serde_json::Map::new();
    servers.insert("docs".into(), configuration(&env.url, "one"));
    servers.insert(shared.clone(), configuration(&env.url, "one"));
    servers.insert(later.clone(), configuration(&env.url, "one"));
    std::fs::write(
        env.home.join("mcp.json"),
        json!({"mcpServers": servers}).to_string(),
    )
    .unwrap();
    session
        .session_service::<McpSession>()
        .unwrap()
        .refresh()
        .unwrap();
    ready_server(env.agent.root(), &session, &later).await;
    adopted_binding(&session, second_binding, "alpha").await;

    let (later_pre, later_mark) = (
        project.join("pre-shared-temporary-first"),
        project.join("claude-shared-temporary-first"),
    );
    let (later_post_control, later_post_candidate) = ("two-post-control", "two-post-candidate");
    let (later_failed_control, later_failed_candidate) =
        ("two-failed-control", "two-failed-candidate");
    write_hooks(json!({
        "PreToolUse": [
            group(&later_former, vec![deny.to_owned()]),
            group(&later_former, vec![mark(&later_pre, "pre")]),
            group(&later_claude, vec![mark(&later_mark, "claude")]),
        ],
        "PermissionRequest": [group(&later_former, vec![allow.to_owned()])],
        "PostToolUse": [
            group_any(vec![context(later_post_control)]),
            group(&later_former, vec![context(later_post_candidate)]),
        ],
        "PostToolUseFailure": [
            group_any(vec![context(later_failed_control)]),
            group(&later_former, vec![context(later_failed_candidate)]),
        ],
    }));

    env.turn(&session, Action::Text).await;
    let request = env.model.requests.lock().unwrap().last().unwrap().clone();
    let tools = request.tools.as_deref().unwrap();
    let later_names: std::collections::HashSet<&str> = tools
        .iter()
        .filter(|tool| {
            tool.metadata.as_ref().is_some_and(|metadata| {
                metadata.mcp_server_id.as_deref() == Some(later.as_str())
                    && metadata.mcp_original_tool_name.as_deref() == Some("lookup/item")
            })
        })
        .map(|tool| tool.name.as_str())
        .collect();
    let later_configured = mcp_names::mint(&later, &later, "lookup/item");
    let later_bound = mcp_names::mint("alpha", &later, "lookup/item");
    assert_eq!(later_names.len(), 2, "{later_names:?}");
    assert!(later_names.contains(later_configured.as_str()));
    assert!(later_names.contains(later_bound.as_str()));

    let control_before = hook_context_count(&session, later_post_control).await;
    let candidate_before = hook_context_count(&session, later_post_candidate).await;
    let before = env.remote.calls.lock().unwrap().len();
    assert_eq!(
        call(&env, &session, &later_configured).await,
        1,
        "the saved allow must not grant the later configured handler"
    );
    assert_eq!(env.remote.calls.lock().unwrap().len(), before + 1);
    assert!(results(&session).await.last().unwrap().contains("one:8"));
    wait_hook_context(&session, later_post_control, control_before + 1).await;
    assert_eq!(
        hook_context_count(&session, later_post_candidate).await,
        candidate_before,
        "the success Hook selected the later configured handler"
    );
    let control_before = hook_context_count(&session, later_post_control).await;
    let candidate_before = hook_context_count(&session, later_post_candidate).await;
    let before = env.remote.calls.lock().unwrap().len();
    assert_eq!(
        call(&env, &session, &later_bound).await,
        1,
        "the saved allow must not grant the later temporary handler"
    );
    assert_eq!(env.remote.calls.lock().unwrap().len(), before + 1);
    assert!(
        results(&session)
            .await
            .last()
            .unwrap()
            .contains("temporary:8")
    );
    wait_hook_context(&session, later_post_control, control_before + 1).await;
    assert_eq!(
        hook_context_count(&session, later_post_candidate).await,
        candidate_before,
        "the success Hook selected the later temporary handler"
    );
    assert!(!later_pre.exists(), "a former spelling selected a handler");
    assert!(!later_mark.exists(), "a Claude spelling selected a handler");

    let mut later_policy = policy.clone();
    later_policy.allowed_tools = vec![docs_allow.clone(), client_allow.clone()];
    later_policy.disallowed_tools = vec![later_former.clone()];
    version = permission.update(version, later_policy).await.unwrap();
    let failed_before = hook_context_count(&session, later_failed_candidate).await;
    let before = env.remote.calls.lock().unwrap().len();
    assert_eq!(call(&env, &session, &later_configured).await, 0);
    assert!(
        results(&session)
            .await
            .last()
            .unwrap()
            .contains("is disallowed by the permission policy")
    );
    wait_hook_context(&session, later_failed_control, 1).await;
    assert_eq!(
        hook_context_count(&session, later_failed_candidate).await,
        failed_before,
        "the failure Hook selected the later configured handler"
    );
    assert_eq!(call(&env, &session, &later_bound).await, 0);
    assert!(
        results(&session)
            .await
            .last()
            .unwrap()
            .contains("is disallowed by the permission policy")
    );
    assert_eq!(env.remote.calls.lock().unwrap().len(), before);
    wait_hook_context(&session, later_failed_control, 2).await;
    assert_eq!(
        hook_context_count(&session, later_failed_candidate).await,
        failed_before,
        "the failure Hook selected the later temporary handler"
    );

    temporary(
        &session,
        "session.mcp_temporary.detach",
        json!({"bindingId":second_binding}),
    )
    .await
    .unwrap();
    version = permission.update(version, policy_b).await.unwrap();
    let (later_pre_restored, later_mark_restored) = (
        project.join("pre-shared-temporary-first-restored"),
        project.join("claude-shared-temporary-first-restored"),
    );
    let (later_post_restored_control, later_post_restored_candidate) =
        ("two-restored-post-control", "two-restored-post-candidate");
    let (later_failed_restored_control, later_failed_restored_candidate) = (
        "two-restored-failed-control",
        "two-restored-failed-candidate",
    );
    write_hooks(json!({
        "PreToolUse": [
            group(&later_former, vec![mark(&later_pre_restored, "pre")]),
            group(&later_claude, vec![mark(&later_mark_restored, "claude")]),
        ],
        "PermissionRequest": [group(&later_former, vec![allow.to_owned()])],
        "PostToolUse": [
            group_any(vec![context(later_post_restored_control)]),
            group(&later_former, vec![context(later_post_restored_candidate)]),
        ],
        "PostToolUseFailure": [
            group_any(vec![context(later_failed_restored_control)]),
            group(&later_former, vec![context(later_failed_restored_candidate)]),
        ],
    }));
    let control_before = hook_context_count(&session, later_post_restored_control).await;
    let candidate_before = hook_context_count(&session, later_post_restored_candidate).await;
    let before = env.remote.calls.lock().unwrap().len();
    assert_eq!(
        call(&env, &session, &later_configured).await,
        1,
        "the saved allow must not follow the identity to the configured handler"
    );
    assert_eq!(env.remote.calls.lock().unwrap().len(), before + 1);
    assert!(results(&session).await.last().unwrap().contains("one:8"));
    assert!(
        !later_pre_restored.exists(),
        "a former spelling selected the remaining handler"
    );
    assert!(
        !later_mark_restored.exists(),
        "a Claude spelling selected the remaining handler"
    );
    wait_hook_context(&session, later_post_restored_control, control_before + 1).await;
    assert_eq!(
        hook_context_count(&session, later_post_restored_candidate).await,
        candidate_before,
        "the success Hook selected the remaining handler in the former spelling"
    );

    let mut later_deny = policy.clone();
    later_deny.allowed_tools = vec![docs_allow.clone(), client_allow.clone()];
    later_deny.disallowed_tools = vec![later_former.clone()];
    version = permission.update(version, later_deny).await.unwrap();
    let before = env.remote.calls.lock().unwrap().len();
    assert_eq!(call(&env, &session, &later_configured).await, 0);
    assert!(
        results(&session)
            .await
            .last()
            .unwrap()
            .contains("is disallowed by the permission policy")
    );
    assert_eq!(env.remote.calls.lock().unwrap().len(), before);
    wait_hook_context(&session, later_failed_restored_control, 1).await;
    assert_eq!(
        hook_context_count(&session, later_failed_restored_candidate).await,
        0,
        "the failure Hook selected the remaining handler in the former spelling"
    );

    permission
        .update(
            version,
            PermissionPolicy {
                preset: PermissionPreset::WorkspaceWrite,
                allowed_tools: vec![docs_allow.clone(), client_allow.clone()],
                disallowed_tools: Vec::new(),
            },
        )
        .await
        .unwrap();
    let before = env.remote.calls.lock().unwrap().len();
    assert_eq!(
        call(&env, &session, &later_configured).await,
        1,
        "the PermissionRequest Hook must not follow the identity to the configured handler"
    );
    assert_eq!(env.remote.calls.lock().unwrap().len(), before + 1);
    env.close().await;
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_legacy_mcp_identity_first_seen_with_two_handlers_never_restores() {
    use dim_agent_capabilities::mcp_names;
    use dim_agent_capabilities::permission::Permission;
    use dim_app_server::hooks_settings::{HooksSettingsPlugin, install as install_hook_sources};

    let facts = HostFacts::from_process(ShellStatus::Available(
        dim_agent_capabilities::host_platform::ExecShellRuntime {
            executable_path: "/bin/sh".into(),
            edition: dim_agent_capabilities::host_platform::ShellEdition::Sh,
            source: dim_agent_capabilities::host_platform::ShellSource::Login,
            output_encoding: dim_agent_capabilities::host_platform::OutputEncoding::Utf8,
        },
    ))
    .unwrap();
    let platform = testing::platform_with(facts);
    let binding = "0b7c2a10-4f6e-4c1e-9a6d-2f5a1c8e7d32";
    let shared = format!("temporary:{binding}:alpha");
    let rival_open = Arc::new(AtomicBool::new(false));
    let configure_open = rival_open.clone();
    let configure_identity = (shared.clone(), "lookup/item".to_owned());
    let configured_id = shared.clone();
    let env = Env::with_config_protected(
        move |builder, _| {
            builder.plugin(|names| Ok(Box::new(HooksSettingsPlugin::new(names, None)?)));
            install_hook_sources(builder);
            dim_agent_capabilities::hooks::install(builder);
            let open = configure_open.clone();
            let identity = configure_identity.clone();
            builder.require_feature(Feature::new("RivalSource").session(
                "RivalSource",
                move |names| {
                    Ok(Box::new(RivalPlugin::new(
                        names,
                        open.clone(),
                        identity.clone(),
                    )?))
                },
            ));
        },
        move |url, _| {
            let mut servers = serde_json::Map::new();
            servers.insert("docs".into(), configuration(url, "one"));
            servers.insert(configured_id.clone(), configuration(url, "slow"));
            json!({"mcpServers": servers})
        },
        BTreeSet::new(),
        Some(platform),
    )
    .await;
    env.remote.hold.store(true, Ordering::SeqCst);
    let project = env.home.join("project");
    let former = mcp_names::legacy(&shared, "lookup/item");
    let policy = PermissionPolicy {
        preset: PermissionPreset::WorkspaceWrite,
        allowed_tools: vec![former.clone()],
        disallowed_tools: Vec::new(),
    };
    let session = env
        .agent
        .create_session(
            SessionConfig {
                cwd: project.to_string_lossy().into(),
                tools: Some(vec![]),
                permission_policy: policy.clone(),
                ..Default::default()
            },
            Default::default(),
        )
        .await
        .unwrap();
    let permission = session
        .line("main")
        .and_then(|line| line.service::<Permission>())
        .unwrap();
    ready(env.agent.root(), &session).await;
    tokio::time::timeout(FLOW_GUARD, env.remote.listing.notified())
        .await
        .unwrap();
    rival_open.store(true, Ordering::SeqCst);
    env.remote.hold.store(false, Ordering::SeqCst);
    env.remote.release.notify_one();
    ready_server(env.agent.root(), &session, &shared).await;

    let configured_name = mcp_names::mint(&shared, &shared, "lookup/item");
    let rival_name = mcp_names::mint("rival", &shared, "lookup/item");
    let (pre, post_control, post_candidate) = (
        project.join("two-holders-pre"),
        "double-post-control",
        "double-post-candidate",
    );
    let (failed_control, failed_candidate) = ("double-failed-control", "double-failed-candidate");
    write_hooks(
        &env.home,
        json!({
            "PreToolUse": [
                group(&former, vec![DENY_HOOK.to_owned()]),
                group(&former, vec![mark(&pre, "pre")]),
            ],
            "PermissionRequest": [group(&former, vec![ALLOW_HOOK.to_owned()])],
            "PostToolUse": [
                group_any(vec![context(post_control)]),
                group(&former, vec![context(post_candidate)]),
            ],
            "PostToolUseFailure": [
                group_any(vec![context(failed_control)]),
                group(&former, vec![context(failed_candidate)]),
            ],
        }),
    );
    env.turn(&session, Action::Text).await;
    let request = env.model.requests.lock().unwrap().last().unwrap().clone();
    let tools = request.tools.as_deref().unwrap();
    assert!(tools.iter().any(|tool| tool.name == configured_name));
    assert!(tools.iter().any(|tool| tool.name == rival_name));

    let control_before = hook_context_count(&session, post_control).await;
    let candidate_before = hook_context_count(&session, post_candidate).await;
    let before = env.remote.calls.lock().unwrap().len();
    assert_eq!(
        call(&env, &session, &configured_name).await,
        1,
        "a doubly observed identity grants neither handler through the saved allow"
    );
    assert_eq!(env.remote.calls.lock().unwrap().len(), before + 1);
    assert!(results(&session).await.last().unwrap().contains("slow:8"));
    wait_hook_context(&session, post_control, control_before + 1).await;
    assert_eq!(
        hook_context_count(&session, post_candidate).await,
        candidate_before,
        "the success Hook selected a doubly observed identity"
    );
    assert!(
        !pre.exists(),
        "an exact Hook selected a doubly observed identity"
    );

    let mut version = 0;
    version = permission
        .update(
            version,
            PermissionPolicy {
                preset: PermissionPreset::WorkspaceWrite,
                allowed_tools: Vec::new(),
                disallowed_tools: Vec::new(),
            },
        )
        .await
        .unwrap();
    let before = env.remote.calls.lock().unwrap().len();
    assert_eq!(
        call(&env, &session, &configured_name).await,
        1,
        "the PermissionRequest Hook must not grant a doubly observed identity"
    );
    assert_eq!(env.remote.calls.lock().unwrap().len(), before + 1);
    version = permission
        .update(
            version,
            PermissionPolicy {
                preset: PermissionPreset::WorkspaceWrite,
                allowed_tools: Vec::new(),
                disallowed_tools: vec![former.clone()],
            },
        )
        .await
        .unwrap();
    let before = env.remote.calls.lock().unwrap().len();
    assert_eq!(call(&env, &session, &configured_name).await, 0);
    assert!(
        results(&session)
            .await
            .last()
            .unwrap()
            .contains("is disallowed by the permission policy")
    );
    assert_eq!(env.remote.calls.lock().unwrap().len(), before);
    wait_hook_context(&session, failed_control, 1).await;
    assert_eq!(
        hook_context_count(&session, failed_candidate).await,
        0,
        "a failure Hook selected a doubly observed identity"
    );

    env.update(SettingsScope::User, &shared, McpChange::Remove)
        .await;
    let configured_key = format!("mcp:{shared}");
    tokio::time::timeout(FLOW_GUARD, async {
        loop {
            let events = chain_events(&session, "main", ..).await.unwrap();
            let latest = events.iter().rev().find_map(|event| match &event.kind {
                EventKind::ContextConfigured(configuration) => Some(configuration),
                _ => None,
            });
            if latest.is_some_and(|configuration| {
                configuration
                    .settings
                    .tool_sources
                    .iter()
                    .all(|source| source.key != configured_key)
                    && configuration
                        .settings
                        .tool_sources
                        .iter()
                        .any(|source| source.key == "rival:test")
            }) {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    version = permission.update(version, policy.clone()).await.unwrap();
    let control_before = hook_context_count(&session, post_control).await;
    let candidate_before = hook_context_count(&session, post_candidate).await;
    assert_eq!(
        call(&env, &session, &rival_name).await,
        1,
        "the remaining handler takes nothing from an undetermined identity"
    );
    assert!(results(&session).await.last().unwrap().contains("rival"));
    assert!(
        !pre.exists(),
        "an exact Hook followed the identity to the remaining handler"
    );
    wait_hook_context(&session, post_control, control_before + 1).await;
    assert_eq!(
        hook_context_count(&session, post_candidate).await,
        candidate_before,
        "a success Hook followed the identity to the remaining handler"
    );
    version = permission
        .update(
            version,
            PermissionPolicy {
                preset: PermissionPreset::WorkspaceWrite,
                allowed_tools: Vec::new(),
                disallowed_tools: vec![former.clone()],
            },
        )
        .await
        .unwrap();
    let before = env.remote.calls.lock().unwrap().len();
    assert_eq!(call(&env, &session, &rival_name).await, 0);
    assert!(
        results(&session)
            .await
            .last()
            .unwrap()
            .contains("is disallowed by the permission policy")
    );
    assert_eq!(env.remote.calls.lock().unwrap().len(), before);
    wait_hook_context(&session, failed_control, 2).await;
    assert_eq!(
        hook_context_count(&session, failed_candidate).await,
        0,
        "a failure Hook followed the identity to the remaining handler"
    );
    permission
        .update(
            version,
            PermissionPolicy {
                preset: PermissionPreset::WorkspaceWrite,
                allowed_tools: Vec::new(),
                disallowed_tools: Vec::new(),
            },
        )
        .await
        .unwrap();
    assert_eq!(
        call(&env, &session, &rival_name).await,
        1,
        "the PermissionRequest Hook followed the identity to the remaining handler"
    );
    env.close().await;
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_legacy_mcp_identity_keeps_its_original_handler_across_restore() {
    use dim_agent_capabilities::mcp_names;
    use dim_app_server::hooks_settings::{HooksSettingsPlugin, install as install_hook_sources};

    let facts = HostFacts::from_process(ShellStatus::Available(
        dim_agent_capabilities::host_platform::ExecShellRuntime {
            executable_path: "/bin/sh".into(),
            edition: dim_agent_capabilities::host_platform::ShellEdition::Sh,
            source: dim_agent_capabilities::host_platform::ShellSource::Login,
            output_encoding: dim_agent_capabilities::host_platform::OutputEncoding::Utf8,
        },
    ))
    .unwrap();
    let platform = testing::platform_with(facts);
    let binding = "c8b4d6e2-1a37-4f59-b0c2-7d9e5a3f1b85";
    let later = format!("temporary:{binding}:alpha");
    let later_former = mcp_names::legacy(&later, "lookup/item");
    let policy = PermissionPolicy {
        preset: PermissionPreset::WorkspaceWrite,
        allowed_tools: vec![later_former.clone()],
        disallowed_tools: Vec::new(),
    };
    let configured_id = later.clone();
    let env = Env::with_config_protected_store(
        move |builder, _| {
            builder.plugin(|names| Ok(Box::new(HooksSettingsPlugin::new(names, None)?)));
            install_hook_sources(builder);
            dim_agent_capabilities::hooks::install(builder);
        },
        move |url, _| json!({"mcpServers":{"docs":configuration(url, "one")}}),
        BTreeSet::new(),
        Some(platform),
        Some(TimelineStoreBinding::new(Arc::new(
            MemoryTimelineStore::default(),
        ))),
    )
    .await;
    let project = env.home.join("project");
    let session = env
        .agent
        .create_session(
            SessionConfig {
                cwd: project.to_string_lossy().into(),
                tools: Some(vec![]),
                permission_policy: policy,
                ..Default::default()
            },
            Default::default(),
        )
        .await
        .unwrap();
    ready(env.agent.root(), &session).await;
    temporary(
        &session,
        "session.mcp_temporary.attach",
        json!({"bindingId":binding,"servers":{"alpha":configuration(&env.url, "temporary")}}),
    )
    .await
    .unwrap();
    adopted_binding(&session, binding, "alpha").await;
    let mut servers = serde_json::Map::new();
    servers.insert("docs".into(), configuration(&env.url, "one"));
    servers.insert(configured_id, configuration(&env.url, "one"));
    std::fs::write(
        env.home.join("mcp.json"),
        json!({"mcpServers": servers}).to_string(),
    )
    .unwrap();
    session
        .session_service::<McpSession>()
        .unwrap()
        .refresh()
        .unwrap();
    ready_server(env.agent.root(), &session, &later).await;
    temporary(
        &session,
        "session.mcp_temporary.detach",
        json!({"bindingId":binding}),
    )
    .await
    .unwrap();
    let id = session.id().to_owned();
    session.close().await.unwrap();
    let restored = env
        .agent
        .restore_session(id, Default::default())
        .await
        .unwrap();
    ready(env.agent.root(), &restored).await;
    ready_server(env.agent.root(), &restored, &later).await;

    let later_configured = mcp_names::mint(&later, &later, "lookup/item");
    let (pre, post_control, post_candidate) = (
        project.join("restored-pre"),
        "restored-branch-post-control",
        "restored-branch-post-candidate",
    );
    write_hooks(
        &env.home,
        json!({
            "PreToolUse": [group(&later_former, vec![mark(&pre, "pre")])],
            "PostToolUse": [
                group_any(vec![context(post_control)]),
                group(&later_former, vec![context(post_candidate)]),
            ],
        }),
    );
    let control_before = hook_context_count(&restored, post_control).await;
    let candidate_before = hook_context_count(&restored, post_candidate).await;
    let before = env.remote.calls.lock().unwrap().len();
    assert_eq!(
        call(&env, &restored, &later_configured).await,
        1,
        "the restored branch keeps the temporary original holder"
    );
    assert_eq!(env.remote.calls.lock().unwrap().len(), before + 1);
    assert!(results(&restored).await.last().unwrap().contains("one:8"));
    assert!(
        !pre.exists(),
        "an exact Hook followed the identity across the restore"
    );
    wait_hook_context(&restored, post_control, control_before + 1).await;
    assert_eq!(
        hook_context_count(&restored, post_candidate).await,
        candidate_before,
        "a success Hook followed the identity across the restore"
    );
    env.close().await;
}

fn fixture_event(sequence: u64, kind: EventKind) -> StoredEvent {
    StoredEvent {
        event: Arc::new(AgentEvent {
            id: uuid::Uuid::now_v7().to_string(),
            sequence,
            create_at: 0,
            tags: None,
            parent_call_id: None,
            kind,
        }),
        trace: None,
        batch_end: sequence,
    }
}

async fn append_kinds(
    store: &MemoryTimelineStore,
    session: &str,
    branch: &str,
    kinds: Vec<EventKind>,
) -> u64 {
    let key = TimelineKey {
        session_id: session.into(),
        branch_id: branch.into(),
    };
    let first = store.head(&key).await.unwrap() + 1;
    let records = kinds
        .into_iter()
        .enumerate()
        .map(|(offset, kind)| fixture_event(first + offset as u64, kind))
        .collect();
    let (done, wait) = tokio::sync::oneshot::channel();
    store
        .append(
            key,
            records,
            Box::new(move |result| {
                let _ = done.send(result);
            }),
        )
        .unwrap();
    wait.await.unwrap().unwrap();
    first
}

async fn stored_configuration(store: &MemoryTimelineStore, session: &str) -> ContextConfiguredData {
    let key = TimelineKey {
        session_id: session.into(),
        branch_id: "main".into(),
    };
    let head = store.head(&key).await.unwrap();
    dim_agent_runtime::testing::store_events(store, &key, 1..=head)
        .await
        .unwrap()
        .iter()
        .rev()
        .find_map(|event| match &event.kind {
            EventKind::ContextConfigured(data) => Some(data.clone()),
            _ => None,
        })
        .expect("a created session adopted a configuration")
}

fn pre_rename_tool(server: &str, original: &str) -> ToolDefinition {
    ToolDefinition {
        name: dim_agent_capabilities::mcp_names::legacy(server, original),
        description: format!("{original} before readable names"),
        input_schema: serde_json::from_value(json!({"type": "object"})).unwrap(),
        source: ToolSource::Dynamic,
        risk: None,
        file_changes: None,
        metadata: Some(ToolMetadata {
            mcp_server_id: Some(server.into()),
            mcp_original_tool_name: Some(original.into()),
            ..Default::default()
        }),
    }
}

fn pre_rename_configuration(
    base: &ContextConfiguredData,
    branch: &str,
    tools: Vec<ToolDefinition>,
    tool_sources: Vec<ToolSourceVersion>,
) -> ContextConfiguredData {
    ContextConfiguredData {
        timeline: branch.into(),
        revision: uuid::Uuid::new_v4().to_string(),
        previous: Some(PromptReference {
            timeline: base.timeline.clone(),
            revision: base.revision.clone(),
        }),
        prompt: base.prompt.clone(),
        settings: Box::new(ModelConfiguration {
            provider_id: base.settings.provider_id.clone(),
            model_id: base.settings.model_id.clone(),
            capability_snapshot: base.settings.capability_snapshot.clone(),
            tools: Some(tools),
            tool_sources,
            config: base.settings.config.clone(),
            metadata: base.settings.metadata.clone(),
        }),
        system: base.system.clone(),
        system_source: base.system_source.clone(),
    }
}

async fn quiet_env(store: Arc<MemoryTimelineStore>, platform: HostPlatform) -> Env {
    quiet_env_with(store, platform, |_, _| {}).await
}

async fn quiet_env_with(
    store: Arc<dyn TimelineStore>,
    platform: HostPlatform,
    configure: impl FnOnce(&mut AgentBuilder, &Arc<Remote>),
) -> Env {
    use dim_app_server::hooks_settings::{HooksSettingsPlugin, install as install_hook_sources};
    Env::with_config_protected_store(
        move |builder, remote| {
            builder.plugin(|names| Ok(Box::new(HooksSettingsPlugin::new(names, None)?)));
            install_hook_sources(builder);
            dim_agent_capabilities::hooks::install(builder);
            configure(builder, remote);
        },
        |_, _| json!({"mcpServers": {}}),
        BTreeSet::new(),
        Some(platform),
        Some(TimelineStoreBinding::new(store)),
    )
    .await
}

#[derive(Default)]
struct FailScanStore {
    memory: MemoryTimelineStore,
    armed: AtomicBool,
    failed: AtomicBool,
    scans: AtomicUsize,
    failure: Mutex<Option<tokio::sync::oneshot::Sender<()>>>,
    rebuilt: Mutex<Option<tokio::sync::oneshot::Sender<()>>>,
}

impl FailScanStore {
    fn arm(
        &self,
    ) -> (
        tokio::sync::oneshot::Receiver<()>,
        tokio::sync::oneshot::Receiver<()>,
    ) {
        let (failure, failed) = tokio::sync::oneshot::channel();
        let (rebuilt, rebuilt_done) = tokio::sync::oneshot::channel();
        *self.failure.lock().unwrap() = Some(failure);
        *self.rebuilt.lock().unwrap() = Some(rebuilt);
        self.armed.store(true, Ordering::SeqCst);
        (failed, rebuilt_done)
    }
}

fn is_origin_scan(query: &QuerySpec) -> bool {
    matches!(&query.select, QuerySelect::Fields { fields }
        if fields.iter().any(|field| field == "data.settings.tools[].name"))
}

impl TimelineStore for FailScanStore {
    fn query<'a>(
        &'a self,
        scope: &'a TimelineReadScope,
        query: &'a QuerySpec,
        page: Option<&'a QueryPage>,
    ) -> BoxFuture<'a, dim_agent_runtime::Result<QueryResult>> {
        Box::pin(async move {
            let scan = is_origin_scan(query);
            if scan {
                self.scans.fetch_add(1, Ordering::SeqCst);
            }
            if scan
                && self.armed.load(Ordering::SeqCst)
                && !self.failed.swap(true, Ordering::SeqCst)
            {
                if let Some(failure) = self.failure.lock().unwrap().take() {
                    let _ = failure.send(());
                }
                return Err(dim_agent_runtime::AgentError::Storage(
                    "injected origin rebuild failure".into(),
                ));
            }
            let rebuilt = (scan && self.failed.load(Ordering::SeqCst))
                .then(|| self.rebuilt.lock().unwrap().take())
                .flatten();
            let result = self.memory.query(scope, query, page).await;
            if result.is_ok()
                && let Some(rebuilt) = rebuilt
            {
                let _ = rebuilt.send(());
            }
            result
        })
    }
    fn create_session<'a>(
        &'a self,
        session_id: &'a str,
        config: &'a SessionConfig,
    ) -> BoxFuture<'a, dim_agent_runtime::Result<()>> {
        self.memory.create_session(session_id, config)
    }
    fn rollback_session<'a>(
        &'a self,
        session_id: &'a str,
    ) -> BoxFuture<'a, dim_agent_runtime::Result<()>> {
        self.memory.rollback_session(session_id)
    }
    fn release_session<'a>(
        &'a self,
        session_id: &'a str,
    ) -> BoxFuture<'a, dim_agent_runtime::Result<()>> {
        self.memory.release_session(session_id)
    }
    fn session_config<'a>(
        &'a self,
        session_id: &'a str,
    ) -> BoxFuture<'a, dim_agent_runtime::Result<Option<SessionConfig>>> {
        self.memory.session_config(session_id)
    }
    fn branches<'a>(
        &'a self,
        session_id: &'a str,
    ) -> BoxFuture<'a, dim_agent_runtime::Result<Vec<StoredBranch>>> {
        self.memory.branches(session_id)
    }
    fn head<'a>(&'a self, key: &'a TimelineKey) -> BoxFuture<'a, dim_agent_runtime::Result<u64>> {
        self.memory.head(key)
    }
    fn append(
        &self,
        key: TimelineKey,
        events: Vec<StoredEvent>,
        publish: PublishCallback,
    ) -> dim_agent_runtime::Result<()> {
        self.memory.append(key, events, publish)
    }
    fn batch_end<'a>(
        &'a self,
        key: &'a TimelineKey,
        sequence: u64,
    ) -> BoxFuture<'a, dim_agent_runtime::Result<()>> {
        self.memory.batch_end(key, sequence)
    }
    fn trace<'a>(
        &'a self,
        key: &'a TimelineKey,
        sequence: u64,
    ) -> BoxFuture<'a, dim_agent_runtime::Result<Option<TimelineTrace>>> {
        self.memory.trace(key, sequence)
    }
    fn save_snapshot<'a>(
        &'a self,
        key: &'a TimelineKey,
        snapshot: RecoverySnapshot,
    ) -> BoxFuture<'a, dim_agent_runtime::Result<()>> {
        self.memory.save_snapshot(key, snapshot)
    }
    fn latest_snapshot<'a>(
        &'a self,
        key: &'a TimelineKey,
        through: u64,
        interpreter: &'a str,
    ) -> BoxFuture<'a, dim_agent_runtime::Result<Option<RecoverySnapshot>>> {
        self.memory.latest_snapshot(key, through, interpreter)
    }
}

fn reload_docs(env: &Env) {
    std::fs::write(
        env.home.join("mcp.json"),
        json!({"mcpServers":{"docs":configuration(&env.url, "one")}}).to_string(),
    )
    .unwrap();
}

fn configure_entry(env: &Env, id: &str) {
    let mut servers = serde_json::Map::new();
    servers.insert(id.into(), configuration(&env.url, "one"));
    std::fs::write(
        env.home.join("mcp.json"),
        json!({"mcpServers": servers}).to_string(),
    )
    .unwrap();
}

async fn adopted_on(session: &Session, branch: &str, server: &str, version: &str) {
    let key = format!("mcp:{server}");
    tokio::time::timeout(FLOW_GUARD, async {
        loop {
            let events = chain_events(session, branch, ..).await.unwrap();
            if events.iter().any(|event| {
                matches!(&event.kind, EventKind::ContextConfigured(configuration)
                    if configuration
                        .settings
                        .tool_sources
                        .iter()
                        .any(|source| source.key == key && source.version == version))
            }) {
                return;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
}

async fn call_on(env: &Env, session: &Session, branch: &str, name: &str) -> usize {
    let approval = session
        .line(branch)
        .and_then(|line| line.service::<dim_agent_capabilities::approval::Approval>())
        .unwrap();
    let answered = Arc::new(Mutex::new(Vec::new()));
    let watcher = {
        let approval = approval.clone();
        let answered = answered.clone();
        tokio::spawn(async move {
            loop {
                for request in approval.pending() {
                    let id = request.approval_id;
                    if answered.lock().unwrap().contains(&id) {
                        continue;
                    }
                    let _ = approval
                        .decide(DecideRequest::new(&id, ApprovalDecision::Allow))
                        .await;
                    answered.lock().unwrap().push(id);
                }
                tokio::task::yield_now().await;
            }
        })
    };
    turn_on(
        env,
        session,
        branch,
        Action::Call {
            pause: false,
            name: Some(name.to_owned()),
        },
    )
    .await;
    watcher.abort();
    let _ = watcher.await;
    answered.lock().unwrap().len()
}

async fn call_through_hook_on(env: &Env, session: &Session, branch: &str, name: &str) {
    turn_on(
        env,
        session,
        branch,
        Action::Call {
            pause: false,
            name: Some(name.to_owned()),
        },
    )
    .await;
}

async fn turn_on(env: &Env, session: &Session, branch: &str, action: Action) {
    *env.model.actions.lock().unwrap() = VecDeque::from([action, Action::Text]);
    session
        .submit("go".into(), InputMode::Queue, branch)
        .await
        .unwrap();
    tokio::time::timeout(FLOW_GUARD, session.idle(branch))
        .await
        .unwrap()
        .unwrap();
}

async fn results_on(session: &Session, branch: &str) -> Vec<String> {
    chain_events(session, branch, ..)
        .await
        .unwrap()
        .iter()
        .filter_map(|event| match &event.kind {
            EventKind::ToolResult(result) => Some(serde_json::to_string(&result.results).unwrap()),
            _ => None,
        })
        .collect()
}

async fn hook_context_count_on(session: &Session, branch: &str, text: &str) -> usize {
    chain_events(session, branch, ..)
        .await
        .unwrap()
        .iter()
        .map(|event| match &event.kind {
            EventKind::InputMessage(data) => data
                .blocks
                .iter()
                .filter(|block| match block {
                    InputBlock::Raw { text: block, .. } => block.contains(text),
                })
                .count(),
            _ => 0,
        })
        .sum()
}

async fn wait_hook_context_on(session: &Session, branch: &str, control: &str, at_least: usize) {
    tokio::time::timeout(FLOW_GUARD, async {
        while hook_context_count_on(session, branch, control).await < at_least {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_pre_rename_session_keeps_its_saved_rule_across_upgrade() {
    use dim_agent_capabilities::mcp_names;
    use dim_agent_capabilities::permission::{Decision, Permission};

    let facts = HostFacts::from_process(ShellStatus::Available(
        dim_agent_capabilities::host_platform::ExecShellRuntime {
            executable_path: "/bin/sh".into(),
            edition: dim_agent_capabilities::host_platform::ShellEdition::Sh,
            source: dim_agent_capabilities::host_platform::ShellSource::Login,
            output_encoding: dim_agent_capabilities::host_platform::OutputEncoding::Utf8,
        },
    ))
    .unwrap();
    let store = Arc::new(MemoryTimelineStore::default());
    let old = mcp_names::legacy("docs", "lookup/item");
    let policy = PermissionPolicy {
        preset: PermissionPreset::WorkspaceWrite,
        allowed_tools: vec![old.clone()],
        disallowed_tools: Vec::new(),
    };
    let env = quiet_env(store.clone(), testing::platform_with(facts)).await;
    let project = env.home.join("project");
    let session = env
        .agent
        .create_session(
            SessionConfig {
                cwd: project.to_string_lossy().into(),
                tools: Some(vec![]),
                permission_policy: policy,
                ..Default::default()
            },
            Default::default(),
        )
        .await
        .unwrap();
    let id = session.id().to_owned();
    session.close().await.unwrap();
    let base = stored_configuration(&store, &id).await;
    append_kinds(
        &store,
        &id,
        "main",
        vec![EventKind::ContextConfigured(pre_rename_configuration(
            &base,
            "main",
            vec![pre_rename_tool("docs", "lookup/item")],
            vec![ToolSourceVersion {
                key: "mcp:docs".into(),
                version: "pre-rename-1".into(),
            }],
        ))],
    )
    .await;
    reload_docs(&env);
    let restored = env
        .agent
        .restore_session(id, Default::default())
        .await
        .unwrap();
    let docs_version = ready(env.agent.root(), &restored).await;
    adopted_on(&restored, "main", "docs", &docs_version).await;

    let minted = mcp_names::mint("docs", "docs", "lookup/item");
    let (pre, post_control, post_candidate) = (
        project.join("upgrade-pre"),
        "upgrade-post-control",
        "upgrade-post-candidate",
    );
    let (failed_control, failed_candidate) = ("upgrade-failed-control", "upgrade-failed-candidate");
    write_hooks(
        &env.home,
        json!({
            "PreToolUse": [group(&old, vec![mark(&pre, "pre")])],
            "PermissionRequest": [group(&old, vec![ALLOW_HOOK.to_owned()])],
            "PostToolUse": [
                group_any(vec![context(post_control)]),
                group(&old, vec![context(post_candidate)]),
            ],
            "PostToolUseFailure": [
                group_any(vec![context(failed_control)]),
                group(&old, vec![context(failed_candidate)]),
            ],
        }),
    );

    let before = env.remote.calls.lock().unwrap().len();
    assert_eq!(
        call(&env, &restored, &minted).await,
        0,
        "the upgraded Session keeps the saved allow"
    );
    assert_eq!(env.remote.calls.lock().unwrap().len(), before + 1);
    assert!(
        pre.exists(),
        "the exact former spelling selects the upgraded tool"
    );
    wait_hook_context(&restored, post_control, 1).await;
    assert_eq!(
        hook_context_count(&restored, post_candidate).await,
        1,
        "the success Hook selects the upgraded tool"
    );

    let permission = restored
        .line("main")
        .and_then(|line| line.service::<Permission>())
        .unwrap();
    let unpinned = permission
        .decide(
            dim_agent_capabilities::permission::DecisionRequest {
                call: ApprovalCallData {
                    name: minted.clone(),
                    input: serde_json::Map::new(),
                },
                risk: None,
            },
            Arc::new(|| {
                Box::pin(async {
                    std::future::pending::<std::result::Result<(), rutis::Error>>().await
                })
            }),
        )
        .await
        .unwrap();
    assert!(
        matches!(unpinned, Decision::Allow),
        "the unpinned decision keeps the saved allow: {unpinned:?}"
    );
    let version = permission
        .update(
            0,
            PermissionPolicy {
                preset: PermissionPreset::WorkspaceWrite,
                allowed_tools: Vec::new(),
                disallowed_tools: Vec::new(),
            },
        )
        .await
        .unwrap();
    let before = env.remote.calls.lock().unwrap().len();
    call_through_hook(&env, &restored, &minted).await;
    assert_eq!(
        env.remote.calls.lock().unwrap().len(),
        before + 1,
        "the PermissionRequest Hook selects the upgraded tool"
    );

    permission
        .update(
            version,
            PermissionPolicy {
                preset: PermissionPreset::WorkspaceWrite,
                allowed_tools: Vec::new(),
                disallowed_tools: vec![old.clone()],
            },
        )
        .await
        .unwrap();
    let before = env.remote.calls.lock().unwrap().len();
    assert_eq!(call(&env, &restored, &minted).await, 0);
    assert!(
        results(&restored)
            .await
            .last()
            .unwrap()
            .contains("is disallowed by the permission policy")
    );
    assert_eq!(env.remote.calls.lock().unwrap().len(), before);
    wait_hook_context(&restored, failed_control, 1).await;
    assert_eq!(
        hook_context_count(&restored, failed_candidate).await,
        1,
        "the failure Hook selects the upgraded tool"
    );
    env.close().await;
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_pre_rename_session_with_two_holders_keeps_its_saved_rule_inactive() {
    use dim_agent_capabilities::mcp_names;
    use dim_agent_capabilities::permission::Permission;

    let facts = HostFacts::from_process(ShellStatus::Available(
        dim_agent_capabilities::host_platform::ExecShellRuntime {
            executable_path: "/bin/sh".into(),
            edition: dim_agent_capabilities::host_platform::ShellEdition::Sh,
            source: dim_agent_capabilities::host_platform::ShellSource::Login,
            output_encoding: dim_agent_capabilities::host_platform::OutputEncoding::Utf8,
        },
    ))
    .unwrap();
    let store = Arc::new(MemoryTimelineStore::default());
    let binding = "5f0b2c14-8d63-4a1e-9c47-2b6e8a1d3f59";
    let temporary = format!("temporary:{binding}:alpha");
    let old = mcp_names::legacy(&temporary, "lookup/item");
    let policy = PermissionPolicy {
        preset: PermissionPreset::WorkspaceWrite,
        allowed_tools: vec![old.clone()],
        disallowed_tools: Vec::new(),
    };
    let env = quiet_env(store.clone(), testing::platform_with(facts)).await;
    let project = env.home.join("project");
    let session = env
        .agent
        .create_session(
            SessionConfig {
                cwd: project.to_string_lossy().into(),
                tools: Some(vec![]),
                permission_policy: policy,
                ..Default::default()
            },
            Default::default(),
        )
        .await
        .unwrap();
    let id = session.id().to_owned();
    session.close().await.unwrap();
    let base = stored_configuration(&store, &id).await;
    let temporary_simple = uuid::Uuid::parse_str(binding).unwrap().simple();
    append_kinds(
        &store,
        &id,
        "main",
        vec![EventKind::ContextConfigured(pre_rename_configuration(
            &base,
            "main",
            vec![pre_rename_tool(&temporary, "lookup/item")],
            vec![
                ToolSourceVersion {
                    key: format!("mcp:{temporary}"),
                    version: "pre-rename-1".into(),
                },
                ToolSourceVersion {
                    key: format!("temporary_mcp_{temporary_simple}:{temporary}"),
                    version: "pre-rename-2".into(),
                },
            ],
        ))],
    )
    .await;
    configure_entry(&env, &temporary);
    let restored = env
        .agent
        .restore_session(id, Default::default())
        .await
        .unwrap();
    let temporary_version = ready_server(env.agent.root(), &restored, &temporary).await;
    adopted_on(&restored, "main", &temporary, &temporary_version).await;

    let minted = mcp_names::mint(&temporary, &temporary, "lookup/item");
    let (pre, post_control, post_candidate) = (
        project.join("two-holders-pre"),
        "two-holders-post-control",
        "two-holders-post-candidate",
    );
    let (failed_control, failed_candidate) =
        ("two-holders-failed-control", "two-holders-failed-candidate");
    write_hooks(
        &env.home,
        json!({
            "PreToolUse": [group(&old, vec![mark(&pre, "pre")])],
            "PermissionRequest": [group(&old, vec![ALLOW_HOOK.to_owned()])],
            "PostToolUse": [
                group_any(vec![context(post_control)]),
                group(&old, vec![context(post_candidate)]),
            ],
            "PostToolUseFailure": [
                group_any(vec![context(failed_control)]),
                group(&old, vec![context(failed_candidate)]),
            ],
        }),
    );
    let control_before = hook_context_count(&restored, post_control).await;
    let candidate_before = hook_context_count(&restored, post_candidate).await;
    assert_eq!(
        call(&env, &restored, &minted).await,
        1,
        "an undetermined identity keeps the saved allow inactive"
    );
    assert!(
        !pre.exists(),
        "an undetermined identity selects no exact Hook"
    );
    wait_hook_context(&restored, post_control, control_before + 1).await;
    assert_eq!(
        hook_context_count(&restored, post_candidate).await,
        candidate_before,
        "the success Hook selects no handler of an undetermined identity"
    );

    let permission = restored
        .line("main")
        .and_then(|line| line.service::<Permission>())
        .unwrap();
    let version = permission
        .update(
            0,
            PermissionPolicy {
                preset: PermissionPreset::WorkspaceWrite,
                allowed_tools: Vec::new(),
                disallowed_tools: Vec::new(),
            },
        )
        .await
        .unwrap();
    assert_eq!(
        call(&env, &restored, &minted).await,
        1,
        "the PermissionRequest Hook grants no handler of an undetermined identity"
    );

    permission
        .update(
            version,
            PermissionPolicy {
                preset: PermissionPreset::WorkspaceWrite,
                allowed_tools: Vec::new(),
                disallowed_tools: vec![old.clone()],
            },
        )
        .await
        .unwrap();
    let before = env.remote.calls.lock().unwrap().len();
    assert_eq!(call(&env, &restored, &minted).await, 0);
    assert!(
        results(&restored)
            .await
            .last()
            .unwrap()
            .contains("is disallowed by the permission policy")
    );
    assert_eq!(env.remote.calls.lock().unwrap().len(), before);
    let failed_before = hook_context_count(&restored, failed_candidate).await;
    wait_hook_context(&restored, failed_control, 1).await;
    assert_eq!(
        hook_context_count(&restored, failed_candidate).await,
        failed_before,
        "the failure Hook selects no handler of an undetermined identity"
    );
    env.close().await;
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_pre_rename_session_with_a_later_source_keeps_the_earlier_holder_inactive() {
    use dim_agent_capabilities::mcp_names;
    use dim_agent_capabilities::permission::Permission;

    let facts = HostFacts::from_process(ShellStatus::Available(
        dim_agent_capabilities::host_platform::ExecShellRuntime {
            executable_path: "/bin/sh".into(),
            edition: dim_agent_capabilities::host_platform::ShellEdition::Sh,
            source: dim_agent_capabilities::host_platform::ShellSource::Login,
            output_encoding: dim_agent_capabilities::host_platform::OutputEncoding::Utf8,
        },
    ))
    .unwrap();
    let store = Arc::new(MemoryTimelineStore::default());
    let binding = "a174e0c9-2b81-4f37-8d6a-5c3f9e2b7d04";
    let temporary = format!("temporary:{binding}:alpha");
    let old = mcp_names::legacy(&temporary, "lookup/item");
    let policy = PermissionPolicy {
        preset: PermissionPreset::WorkspaceWrite,
        allowed_tools: vec![old.clone()],
        disallowed_tools: Vec::new(),
    };
    let env = quiet_env(store.clone(), testing::platform_with(facts)).await;
    let project = env.home.join("project");
    let session = env
        .agent
        .create_session(
            SessionConfig {
                cwd: project.to_string_lossy().into(),
                tools: Some(vec![]),
                permission_policy: policy,
                ..Default::default()
            },
            Default::default(),
        )
        .await
        .unwrap();
    let id = session.id().to_owned();
    session.close().await.unwrap();
    let base = stored_configuration(&store, &id).await;
    let temporary_simple = uuid::Uuid::parse_str(binding).unwrap().simple();
    let first = pre_rename_configuration(
        &base,
        "main",
        vec![pre_rename_tool(&temporary, "lookup/item")],
        vec![ToolSourceVersion {
            key: format!("temporary_mcp_{temporary_simple}:{temporary}"),
            version: "pre-rename-1".into(),
        }],
    );
    let second = pre_rename_configuration(
        &first,
        "main",
        vec![pre_rename_tool(&temporary, "lookup/item")],
        vec![ToolSourceVersion {
            key: format!("mcp:{temporary}"),
            version: "pre-rename-2".into(),
        }],
    );
    append_kinds(
        &store,
        &id,
        "main",
        vec![
            EventKind::ContextConfigured(first),
            EventKind::ContextConfigured(second),
        ],
    )
    .await;
    configure_entry(&env, &temporary);
    let restored = env
        .agent
        .restore_session(id, Default::default())
        .await
        .unwrap();
    let temporary_version = ready_server(env.agent.root(), &restored, &temporary).await;
    adopted_on(&restored, "main", &temporary, &temporary_version).await;

    let minted = mcp_names::mint(&temporary, &temporary, "lookup/item");
    let (pre, post_control, post_candidate) = (
        project.join("later-source-pre"),
        "later-source-post-control",
        "later-source-post-candidate",
    );
    let (failed_control, failed_candidate) = (
        "later-source-failed-control",
        "later-source-failed-candidate",
    );
    write_hooks(
        &env.home,
        json!({
            "PreToolUse": [group(&old, vec![mark(&pre, "pre")])],
            "PermissionRequest": [group(&old, vec![ALLOW_HOOK.to_owned()])],
            "PostToolUse": [
                group_any(vec![context(post_control)]),
                group(&old, vec![context(post_candidate)]),
            ],
            "PostToolUseFailure": [
                group_any(vec![context(failed_control)]),
                group(&old, vec![context(failed_candidate)]),
            ],
        }),
    );
    let control_before = hook_context_count(&restored, post_control).await;
    let candidate_before = hook_context_count(&restored, post_candidate).await;
    assert_eq!(
        call(&env, &restored, &minted).await,
        1,
        "a handler that is not the recorded holder does not inherit the saved allow"
    );
    assert!(
        !pre.exists(),
        "a handler that is not the recorded holder selects no exact Hook"
    );
    wait_hook_context(&restored, post_control, control_before + 1).await;
    assert_eq!(
        hook_context_count(&restored, post_candidate).await,
        candidate_before,
        "the success Hook does not follow the identity to the remaining handler"
    );

    let permission = restored
        .line("main")
        .and_then(|line| line.service::<Permission>())
        .unwrap();
    let version = permission
        .update(
            0,
            PermissionPolicy {
                preset: PermissionPreset::WorkspaceWrite,
                allowed_tools: Vec::new(),
                disallowed_tools: Vec::new(),
            },
        )
        .await
        .unwrap();
    assert_eq!(
        call(&env, &restored, &minted).await,
        1,
        "the PermissionRequest Hook does not follow the identity to the remaining handler"
    );

    permission
        .update(
            version,
            PermissionPolicy {
                preset: PermissionPreset::WorkspaceWrite,
                allowed_tools: Vec::new(),
                disallowed_tools: vec![old.clone()],
            },
        )
        .await
        .unwrap();
    let before = env.remote.calls.lock().unwrap().len();
    assert_eq!(call(&env, &restored, &minted).await, 0);
    assert!(
        results(&restored)
            .await
            .last()
            .unwrap()
            .contains("is disallowed by the permission policy")
    );
    assert_eq!(env.remote.calls.lock().unwrap().len(), before);
    let failed_before = hook_context_count(&restored, failed_candidate).await;
    wait_hook_context(&restored, failed_control, 1).await;
    assert_eq!(
        hook_context_count(&restored, failed_candidate).await,
        failed_before,
        "the failure Hook does not follow the identity to the remaining handler"
    );
    env.close().await;
}

async fn restored_siblings(temp_branch: &str, configured_branch: &str) -> RestoredSiblings {
    let binding = "c1f4a6d2-3e85-4b70-9a1c-6d2f8e5b4a37";
    let temporary = format!("temporary:{binding}:alpha");
    let store = Arc::new(MemoryTimelineStore::default());
    let old = dim_agent_capabilities::mcp_names::legacy(&temporary, "lookup/item");
    let policy = PermissionPolicy {
        preset: PermissionPreset::WorkspaceWrite,
        allowed_tools: vec![old.clone()],
        disallowed_tools: Vec::new(),
    };
    let facts = HostFacts::from_process(ShellStatus::Available(
        dim_agent_capabilities::host_platform::ExecShellRuntime {
            executable_path: "/bin/sh".into(),
            edition: dim_agent_capabilities::host_platform::ShellEdition::Sh,
            source: dim_agent_capabilities::host_platform::ShellSource::Login,
            output_encoding: dim_agent_capabilities::host_platform::OutputEncoding::Utf8,
        },
    ))
    .unwrap();
    let env = quiet_env(store.clone(), testing::platform_with(facts)).await;
    let project = env.home.join("project");
    let session = env
        .agent
        .create_session(
            SessionConfig {
                cwd: project.to_string_lossy().into(),
                tools: Some(vec![]),
                permission_policy: policy,
                ..Default::default()
            },
            Default::default(),
        )
        .await
        .unwrap();
    let id = session.id().to_owned();
    session.close().await.unwrap();
    let base = stored_configuration(&store, &id).await;
    let source = |branch: &str| BranchSource::Host {
        operation_id: branch.into(),
    };
    let temporary_simple = uuid::Uuid::parse_str(binding).unwrap().simple();
    let temporary_create = append_kinds(
        &store,
        &id,
        "main",
        vec![EventKind::BranchCreate(BranchCreateData {
            at: BranchCreateAt::Create {},
            source: source(temp_branch),
            branch: temp_branch.into(),
            title: None,
            prompt: temp_branch.into(),
        })],
    )
    .await;
    append_kinds(
        &store,
        &id,
        "main",
        vec![EventKind::ContextConfigured(pre_rename_configuration(
            &base,
            "main",
            vec![pre_rename_tool(&temporary, "lookup/item")],
            vec![ToolSourceVersion {
                key: format!("mcp:{temporary}"),
                version: "pre-rename-1".into(),
            }],
        ))],
    )
    .await;
    let configured_create = append_kinds(
        &store,
        &id,
        "main",
        vec![EventKind::BranchCreate(BranchCreateData {
            at: BranchCreateAt::Create {},
            source: source(configured_branch),
            branch: configured_branch.into(),
            title: None,
            prompt: configured_branch.into(),
        })],
    )
    .await;
    append_kinds(
        &store,
        &id,
        temp_branch,
        vec![
            EventKind::BranchStart(BranchStartData {
                parent: Some("main".into()),
                create_event: Some(temporary_create),
            }),
            EventKind::InputMessage(InputMessageData::text("go", Some(InputMode::Queue))),
            EventKind::ContextConfigured(pre_rename_configuration(
                &base,
                temp_branch,
                vec![pre_rename_tool(&temporary, "lookup/item")],
                vec![ToolSourceVersion {
                    key: format!("temporary_mcp_{temporary_simple}:{temporary}"),
                    version: "pre-rename-2".into(),
                }],
            )),
        ],
    )
    .await;
    append_kinds(
        &store,
        &id,
        configured_branch,
        vec![
            EventKind::BranchStart(BranchStartData {
                parent: Some("main".into()),
                create_event: Some(configured_create),
            }),
            EventKind::InputMessage(InputMessageData::text("go", Some(InputMode::Queue))),
        ],
    )
    .await;
    configure_entry(&env, &temporary);
    let restored = env
        .agent
        .restore_session(id, Default::default())
        .await
        .unwrap();
    let version = ready_server(env.agent.root(), &restored, &temporary).await;
    adopted_on(&restored, "main", &temporary, &version).await;
    for branch in [temp_branch, configured_branch] {
        adopted_on(&restored, branch, &temporary, &version).await;
    }
    RestoredSiblings {
        env,
        restored,
        project,
        old,
        minted: dim_agent_capabilities::mcp_names::mint(&temporary, &temporary, "lookup/item"),
    }
}

struct RestoredSiblings {
    env: Env,
    restored: Session,
    project: PathBuf,
    old: String,
    minted: String,
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sibling_branches_restored_keep_their_own_legacy_owner() {
    use dim_agent_capabilities::permission::Permission;

    for (temp_branch, configured_branch, label) in [
        ("branch-z", "branch-a", "configured restored first"),
        ("branch-a", "branch-z", "configured restored last"),
    ] {
        let fixture = restored_siblings(temp_branch, configured_branch).await;
        let (pre, post_control, post_candidate) = (
            fixture.project.join(format!("{label}-pre")),
            format!("{label}-post-control"),
            format!("{label}-post-candidate"),
        );
        write_hooks(
            &fixture.env.home,
            json!({
                "PreToolUse": [group(&fixture.old, vec![mark(&pre, "pre")])],
                "PostToolUse": [
                    group_any(vec![context(&post_control)]),
                    group(&fixture.old, vec![context(&post_candidate)]),
                ],
            }),
        );

        let control_before =
            hook_context_count_on(&fixture.restored, configured_branch, &post_control).await;
        let candidate_before =
            hook_context_count_on(&fixture.restored, configured_branch, &post_candidate).await;
        let before = fixture.env.remote.calls.lock().unwrap().len();
        assert_eq!(
            call_on(
                &fixture.env,
                &fixture.restored,
                configured_branch,
                &fixture.minted
            )
            .await,
            0,
            "{label}: the configured holder keeps the saved allow"
        );
        assert_eq!(
            fixture.env.remote.calls.lock().unwrap().len(),
            before + 1,
            "{label}"
        );
        assert!(
            pre.exists(),
            "{label}: the configured holder keeps its exact Hook"
        );
        wait_hook_context_on(
            &fixture.restored,
            configured_branch,
            &post_control,
            control_before + 1,
        )
        .await;
        assert_eq!(
            hook_context_count_on(&fixture.restored, configured_branch, &post_candidate).await,
            candidate_before + 1,
            "{label}: the configured holder keeps its success Hook"
        );

        let temporary_pre = fixture.project.join(format!("{label}-temporary-pre"));
        let temporary_post_control = format!("{label}-temporary-post-control");
        let temporary_post_candidate = format!("{label}-temporary-post-candidate");
        write_hooks(
            &fixture.env.home,
            json!({
                "PreToolUse": [group(&fixture.old, vec![mark(&temporary_pre, "pre")])],
                "PostToolUse": [
                    group_any(vec![context(&temporary_post_control)]),
                    group(&fixture.old, vec![context(&temporary_post_candidate)]),
                ],
            }),
        );
        let control_before =
            hook_context_count_on(&fixture.restored, temp_branch, &temporary_post_control).await;
        let candidate_before =
            hook_context_count_on(&fixture.restored, temp_branch, &temporary_post_candidate).await;
        assert_eq!(
            call_on(
                &fixture.env,
                &fixture.restored,
                temp_branch,
                &fixture.minted
            )
            .await,
            1,
            "{label}: a branch that recorded another holder keeps the saved allow inactive"
        );
        assert!(
            !temporary_pre.exists(),
            "{label}: a branch that recorded another holder selects no exact Hook"
        );
        wait_hook_context_on(
            &fixture.restored,
            temp_branch,
            &temporary_post_control,
            control_before + 1,
        )
        .await;
        assert_eq!(
            hook_context_count_on(&fixture.restored, temp_branch, &temporary_post_candidate).await,
            candidate_before,
            "{label}: the success Hook follows no identity to another holder"
        );

        let configured_permission = fixture
            .restored
            .line(configured_branch)
            .and_then(|line| line.service::<Permission>())
            .unwrap();
        let configured_version = configured_permission
            .update(
                0,
                PermissionPolicy {
                    preset: PermissionPreset::WorkspaceWrite,
                    allowed_tools: Vec::new(),
                    disallowed_tools: Vec::new(),
                },
            )
            .await
            .unwrap();
        let temporary_permission = fixture
            .restored
            .line(temp_branch)
            .and_then(|line| line.service::<Permission>())
            .unwrap();
        let temporary_version = temporary_permission
            .update(
                0,
                PermissionPolicy {
                    preset: PermissionPreset::WorkspaceWrite,
                    allowed_tools: Vec::new(),
                    disallowed_tools: Vec::new(),
                },
            )
            .await
            .unwrap();
        write_hooks(
            &fixture.env.home,
            json!({
                "PermissionRequest": [group(&fixture.old, vec![ALLOW_HOOK.to_owned()])],
            }),
        );
        let before = fixture.env.remote.calls.lock().unwrap().len();
        call_through_hook_on(
            &fixture.env,
            &fixture.restored,
            configured_branch,
            &fixture.minted,
        )
        .await;
        assert_eq!(
            fixture.env.remote.calls.lock().unwrap().len(),
            before + 1,
            "{label}: the PermissionRequest Hook selects the configured holder"
        );
        assert_eq!(
            call_on(
                &fixture.env,
                &fixture.restored,
                temp_branch,
                &fixture.minted
            )
            .await,
            1,
            "{label}: the PermissionRequest Hook selects no other holder"
        );

        let deny = PermissionPolicy {
            preset: PermissionPreset::WorkspaceWrite,
            allowed_tools: Vec::new(),
            disallowed_tools: vec![fixture.old.clone()],
        };
        configured_permission
            .update(configured_version, deny.clone())
            .await
            .unwrap();
        temporary_permission
            .update(temporary_version, deny)
            .await
            .unwrap();
        for branch in [temp_branch, configured_branch] {
            let before = fixture.env.remote.calls.lock().unwrap().len();
            assert_eq!(
                call_on(&fixture.env, &fixture.restored, branch, &fixture.minted).await,
                0,
                "{label}: an explicit deny keeps its literal spelling on {branch}"
            );
            assert!(
                results_on(&fixture.restored, branch)
                    .await
                    .last()
                    .unwrap()
                    .contains("is disallowed by the permission policy"),
                "{label}: {branch}"
            );
            assert_eq!(
                fixture.env.remote.calls.lock().unwrap().len(),
                before,
                "{label}: {branch}"
            );
        }
        fixture.env.close().await;
    }
}

async fn withdrawn_on(session: &Session, branch: &str, prefix: &str) {
    tokio::time::timeout(FLOW_GUARD, async {
        loop {
            let events = chain_events(session, branch, ..).await.unwrap();
            let latest = events.iter().rev().find_map(|event| match &event.kind {
                EventKind::ContextConfigured(configuration) => Some(configuration),
                _ => None,
            });
            if latest.is_some_and(|configuration| {
                !configuration
                    .settings
                    .tool_sources
                    .iter()
                    .any(|source| source.key.starts_with(prefix))
            }) {
                return;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sibling_branches_opened_in_either_order_keep_their_own_legacy_owner() {
    use dim_agent_capabilities::permission::Permission;
    use dim_agent_capabilities::timeline_tree::SessionTreeExt;

    for order in ["temporary first", "configured first"] {
        let binding = "e2a7c49b-6d18-4f30-b5c2-8a1d4e6f9c73";
        let temporary_id = format!("temporary:{binding}:alpha");
        let old = dim_agent_capabilities::mcp_names::legacy(&temporary_id, "lookup/item");
        let policy = PermissionPolicy {
            preset: PermissionPreset::WorkspaceWrite,
            allowed_tools: vec![old.clone()],
            disallowed_tools: Vec::new(),
        };
        let store = Arc::new(MemoryTimelineStore::default());
        let facts = HostFacts::from_process(ShellStatus::Available(
            dim_agent_capabilities::host_platform::ExecShellRuntime {
                executable_path: "/bin/sh".into(),
                edition: dim_agent_capabilities::host_platform::ShellEdition::Sh,
                source: dim_agent_capabilities::host_platform::ShellSource::Login,
                output_encoding: dim_agent_capabilities::host_platform::OutputEncoding::Utf8,
            },
        ))
        .unwrap();
        let env = quiet_env(store.clone(), testing::platform_with(facts)).await;
        let project = env.home.join("project");
        let session = env
            .agent
            .create_session(
                SessionConfig {
                    cwd: project.to_string_lossy().into(),
                    tools: Some(vec![]),
                    permission_policy: policy,
                    ..Default::default()
                },
                Default::default(),
            )
            .await
            .unwrap();
        let id = session.id().to_owned();
        session.close().await.unwrap();
        let base = stored_configuration(&store, &id).await;
        append_kinds(
            &store,
            &id,
            "main",
            vec![EventKind::ContextConfigured(pre_rename_configuration(
                &base,
                "main",
                vec![pre_rename_tool(&temporary_id, "lookup/item")],
                vec![ToolSourceVersion {
                    key: format!("mcp:{temporary_id}"),
                    version: "pre-rename-1".into(),
                }],
            ))],
        )
        .await;
        configure_entry(&env, &temporary_id);
        let restored = env
            .agent
            .restore_session(id, Default::default())
            .await
            .unwrap();
        let version = ready_server(env.agent.root(), &restored, &temporary_id).await;
        temporary(
            &restored,
            "session.mcp_temporary.attach",
            json!({"bindingId":binding,"servers":{"alpha":configuration(&env.url, "temporary")}}),
        )
        .await
        .unwrap();
        adopted_binding(&restored, binding, "alpha").await;

        let open = |prompt: &'static str| BranchOptions {
            prompt: prompt.into(),
            title: None,
            source: BranchSource::Host {
                operation_id: prompt.into(),
            },
        };
        let temporary_branch = if order == "temporary first" {
            let branch = restored
                .branch("main".into(), 0, open("temporary"))
                .await
                .unwrap();
            adopted_on(&restored, &branch, &temporary_id, &version).await;
            Some(branch)
        } else {
            None
        };
        let head = restored.sequence("main").unwrap();
        let configured_branch = restored
            .branch("main".into(), head, open("configured"))
            .await
            .unwrap();
        adopted_on(&restored, &configured_branch, &temporary_id, &version).await;
        let temporary_branch = match temporary_branch {
            Some(branch) => branch,
            None => {
                let branch = restored
                    .branch("main".into(), 0, open("temporary"))
                    .await
                    .unwrap();
                adopted_on(&restored, &branch, &temporary_id, &version).await;
                branch
            }
        };
        temporary(
            &restored,
            "session.mcp_temporary.detach",
            json!({"bindingId":binding}),
        )
        .await
        .unwrap();
        for branch in [
            "main",
            configured_branch.as_str(),
            temporary_branch.as_str(),
        ] {
            withdrawn_on(&restored, branch, "temporary_mcp_").await;
        }

        let minted =
            dim_agent_capabilities::mcp_names::mint(&temporary_id, &temporary_id, "lookup/item");
        let (pre, post_control, post_candidate) = (
            project.join(format!("{order}-pre")),
            format!("{order}-post-control"),
            format!("{order}-post-candidate"),
        );
        write_hooks(
            &env.home,
            json!({
                "PreToolUse": [group(&old, vec![mark(&pre, "pre")])],
                "PostToolUse": [
                    group_any(vec![context(&post_control)]),
                    group(&old, vec![context(&post_candidate)]),
                ],
            }),
        );
        let control_before =
            hook_context_count_on(&restored, &configured_branch, &post_control).await;
        let candidate_before =
            hook_context_count_on(&restored, &configured_branch, &post_candidate).await;
        let before = env.remote.calls.lock().unwrap().len();
        assert_eq!(
            call_on(&env, &restored, &configured_branch, &minted).await,
            0,
            "{order}: the configured holder keeps the saved allow"
        );
        assert_eq!(
            env.remote.calls.lock().unwrap().len(),
            before + 1,
            "{order}"
        );
        assert!(
            pre.exists(),
            "{order}: the configured holder keeps its exact Hook"
        );
        wait_hook_context_on(
            &restored,
            &configured_branch,
            &post_control,
            control_before + 1,
        )
        .await;
        assert_eq!(
            hook_context_count_on(&restored, &configured_branch, &post_candidate).await,
            candidate_before + 1,
            "{order}: the configured holder keeps its success Hook"
        );

        let temporary_pre = project.join(format!("{order}-temporary-pre"));
        let temporary_post_control = format!("{order}-temporary-post-control");
        let temporary_post_candidate = format!("{order}-temporary-post-candidate");
        write_hooks(
            &env.home,
            json!({
                "PreToolUse": [group(&old, vec![mark(&temporary_pre, "pre")])],
                "PostToolUse": [
                    group_any(vec![context(&temporary_post_control)]),
                    group(&old, vec![context(&temporary_post_candidate)]),
                ],
            }),
        );
        let control_before =
            hook_context_count_on(&restored, &temporary_branch, &temporary_post_control).await;
        let candidate_before =
            hook_context_count_on(&restored, &temporary_branch, &temporary_post_candidate).await;
        assert_eq!(
            call_on(&env, &restored, &temporary_branch, &minted).await,
            1,
            "{order}: a branch first observing both holders keeps the saved allow inactive"
        );
        assert!(
            !temporary_pre.exists(),
            "{order}: a branch first observing both holders selects no exact Hook"
        );
        wait_hook_context_on(
            &restored,
            &temporary_branch,
            &temporary_post_control,
            control_before + 1,
        )
        .await;
        assert_eq!(
            hook_context_count_on(&restored, &temporary_branch, &temporary_post_candidate).await,
            candidate_before,
            "{order}: the success Hook follows no identity to another holder"
        );

        let configured_permission = restored
            .line(&configured_branch)
            .and_then(|line| line.service::<Permission>())
            .unwrap();
        let configured_version = configured_permission
            .update(
                0,
                PermissionPolicy {
                    preset: PermissionPreset::WorkspaceWrite,
                    allowed_tools: Vec::new(),
                    disallowed_tools: Vec::new(),
                },
            )
            .await
            .unwrap();
        let temporary_permission = restored
            .line(&temporary_branch)
            .and_then(|line| line.service::<Permission>())
            .unwrap();
        let temporary_version = temporary_permission
            .update(
                0,
                PermissionPolicy {
                    preset: PermissionPreset::WorkspaceWrite,
                    allowed_tools: Vec::new(),
                    disallowed_tools: Vec::new(),
                },
            )
            .await
            .unwrap();
        write_hooks(
            &env.home,
            json!({
                "PermissionRequest": [group(&old, vec![ALLOW_HOOK.to_owned()])],
            }),
        );
        let before = env.remote.calls.lock().unwrap().len();
        call_through_hook_on(&env, &restored, &configured_branch, &minted).await;
        assert_eq!(
            env.remote.calls.lock().unwrap().len(),
            before + 1,
            "{order}: the PermissionRequest Hook selects the configured holder"
        );
        assert_eq!(
            call_on(&env, &restored, &temporary_branch, &minted).await,
            1,
            "{order}: the PermissionRequest Hook selects no other holder"
        );

        let deny = PermissionPolicy {
            preset: PermissionPreset::WorkspaceWrite,
            allowed_tools: Vec::new(),
            disallowed_tools: vec![old.clone()],
        };
        configured_permission
            .update(configured_version, deny.clone())
            .await
            .unwrap();
        temporary_permission
            .update(temporary_version, deny)
            .await
            .unwrap();
        for branch in [configured_branch.as_str(), temporary_branch.as_str()] {
            let before = env.remote.calls.lock().unwrap().len();
            assert_eq!(
                call_on(&env, &restored, branch, &minted).await,
                0,
                "{order}: an explicit deny keeps its literal spelling on {branch}"
            );
            assert!(
                results_on(&restored, branch)
                    .await
                    .last()
                    .unwrap()
                    .contains("is disallowed by the permission policy"),
                "{order}: {branch}"
            );
            assert_eq!(
                env.remote.calls.lock().unwrap().len(),
                before,
                "{order}: {branch}"
            );
        }
        env.close().await;
    }
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_failed_origin_rebuild_is_retried_under_the_same_adoption() {
    use dim_agent_capabilities::mcp_names;
    use dim_agent_capabilities::permission::{Decision, Permission};

    let facts = HostFacts::from_process(ShellStatus::Available(
        dim_agent_capabilities::host_platform::ExecShellRuntime {
            executable_path: "/bin/sh".into(),
            edition: dim_agent_capabilities::host_platform::ShellEdition::Sh,
            source: dim_agent_capabilities::host_platform::ShellSource::Login,
            output_encoding: dim_agent_capabilities::host_platform::OutputEncoding::Utf8,
        },
    ))
    .unwrap();
    let server = "docs";
    let original = "lookup/item";
    let former = mcp_names::legacy(server, original);
    let minted = mcp_names::mint(server, server, original);
    let store = Arc::new(FailScanStore::default());
    let publisher = Arc::new(AtomicBool::new(false));
    let collider = Arc::new(AtomicBool::new(false));
    let configure_publisher = publisher.clone();
    let configure_collider = collider.clone();
    let configure_name = minted.clone();
    let configure_collider_name = minted.clone();
    let configure_identity = (server.to_owned(), original.to_owned());
    let env = quiet_env_with(
        store.clone(),
        testing::platform_with(facts),
        move |builder, _| {
            let open = configure_publisher.clone();
            let name = configure_name.clone();
            let identity = configure_identity.clone();
            builder.require_feature(
                Feature::new("Publisher").session("Publisher", move |names| {
                    Ok(Box::new(PublisherPlugin::new(
                        names,
                        open.clone(),
                        name.clone(),
                        identity.clone(),
                    )?))
                }),
            );
            let open = configure_collider.clone();
            let name = configure_collider_name.clone();
            builder.require_feature(Feature::new("Collider").session("Collider", move |names| {
                Ok(Box::new(ColliderPlugin::new(
                    names,
                    open.clone(),
                    name.clone(),
                )?))
            }));
        },
    )
    .await;
    let project = env.home.join("project");
    let policy = PermissionPolicy {
        preset: PermissionPreset::WorkspaceWrite,
        allowed_tools: vec![former.clone()],
        disallowed_tools: Vec::new(),
    };
    let session = env
        .agent
        .create_session(
            SessionConfig {
                cwd: project.to_string_lossy().into(),
                tools: Some(vec![]),
                permission_policy: policy,
                ..Default::default()
            },
            Default::default(),
        )
        .await
        .unwrap();
    let id = session.id().to_owned();
    let timeline = session.line("main").unwrap().timeline().clone();
    let base = stored_configuration(&store.memory, &id).await;
    timeline
        .append(
            EventKind::ContextConfigured(pre_rename_configuration(
                &base,
                "main",
                vec![pre_rename_tool(server, original)],
                vec![ToolSourceVersion {
                    key: format!("mcp:{server}"),
                    version: "origin-fixture".into(),
                }],
            ))
            .into(),
        )
        .unwrap();
    let (failed, rebuilt) = store.arm();
    publisher.store(true, Ordering::SeqCst);
    let _ = session
        .session_service::<ToolRegistry>()
        .unwrap()
        .declarations();
    failed.await.unwrap();
    collider.store(true, Ordering::SeqCst);
    let _ = session
        .session_service::<ToolRegistry>()
        .unwrap()
        .declarations();
    tokio::time::timeout(FLOW_GUARD, rebuilt)
        .await
        .expect("the unchanged adoption retries the rebuild")
        .unwrap();
    let permission = session
        .line("main")
        .and_then(|line| line.service::<Permission>())
        .unwrap();
    let decision = permission
        .decide(
            dim_agent_capabilities::permission::DecisionRequest {
                call: ApprovalCallData {
                    name: minted.clone(),
                    input: serde_json::Map::new(),
                },
                risk: None,
            },
            Arc::new(|| {
                Box::pin(async {
                    std::future::pending::<std::result::Result<(), rutis::Error>>().await
                })
            }),
        )
        .await
        .unwrap();
    assert!(
        !matches!(decision, Decision::Allow),
        "the retried rebuild binds the identity to the chain's first holder: {decision:?}"
    );
    env.close().await;
}

fn expected_mcp(name: String, source: McpToolSource, server: &str, tool: &str) -> ApprovalToolMeta {
    ApprovalToolMeta {
        name,
        risk: Some(PermissionRisk::Unclassified),
        mcp: Some(McpToolOrigin {
            source,
            server: server.into(),
            tool: tool.into(),
            owner: None,
        }),
    }
}

#[tokio::test]
async fn a_temporary_mcp_approval_names_the_client_server_and_tool() {
    let env = Env::new().await;
    let session = env.session(false, PermissionPreset::WorkspaceWrite).await;
    ready(env.agent.root(), &session).await;
    let binding = uuid::Uuid::new_v4().to_string();
    temporary(
        &session,
        "session.mcp_temporary.attach",
        json!({"bindingId":binding,"servers":{"ops": configuration(&env.url,"temporary")}}),
    )
    .await
    .unwrap();
    let server_id = format!("temporary:{binding}:ops");
    let name = env.tool_named(&session, &server_id, "lookup/item").await;
    let (approval_id, meta) = env.call_until_approval(&session, name.clone()).await;
    assert_eq!(
        meta,
        expected_mcp(name, McpToolSource::Temporary, "ops", "lookup/item")
    );
    env.allow(&session, &approval_id).await;
    env.close().await;
}

#[tokio::test]
async fn a_user_mcp_approval_names_the_configuration_entry() {
    let env = Env::new().await;
    let session = env.session(false, PermissionPreset::WorkspaceWrite).await;
    ready(env.agent.root(), &session).await;
    let name = env.tool_named(&session, "docs", "lookup/item").await;
    let (approval_id, meta) = env.call_until_approval(&session, name.clone()).await;
    assert_eq!(
        meta,
        expected_mcp(name, McpToolSource::User, "docs", "lookup/item")
    );
    env.allow(&session, &approval_id).await;
    env.close().await;
}

#[tokio::test]
async fn a_project_mcp_approval_names_the_configuration_entry() {
    let env = Env::new().await;
    env.update(
        SettingsScope::Project(1),
        "docs",
        McpChange::Put(serde_json::from_value(configuration(&env.url, "project")).unwrap()),
    )
    .await;
    env.update(
        SettingsScope::Project(1),
        "docs",
        McpChange::SetEnabled(true),
    )
    .await;
    let session = env.session(true, PermissionPreset::WorkspaceWrite).await;
    ready(env.agent.root(), &session).await;
    let name = env.tool_named(&session, "docs", "lookup/item").await;
    let (approval_id, meta) = env.call_until_approval(&session, name.clone()).await;
    assert_eq!(
        meta,
        expected_mcp(name, McpToolSource::Project, "docs", "lookup/item")
    );
    env.allow(&session, &approval_id).await;
    env.close().await;
}

#[tokio::test]
async fn a_plugin_mcp_approval_names_the_plugin_entry() {
    let env = Env::new().await;
    let dir = env.home.join("plugin-dir");
    std::fs::create_dir_all(&dir).unwrap();
    env.agent
        .root()
        .get::<McpService>()
        .unwrap()
        .register(dim_app_server::mcp::RegisterMcpPlugin {
            plugin: "fixture".into(),
            dir: dir.to_string_lossy().into_owned(),
            document: json!({"mcpServers":{"docs": configuration(&env.url, "plugin")}}),
        })
        .await
        .unwrap();
    let session = env.session(false, PermissionPreset::WorkspaceWrite).await;
    let version = ready_id(env.agent.root(), &session, "fixture:docs").await;
    adopted_key(&session, "mcp:fixture:docs", Some(&version)).await;
    let name = env
        .tool_named(&session, "fixture:docs", "lookup/item")
        .await;
    let (approval_id, meta) = env.call_until_approval(&session, name.clone()).await;
    assert_eq!(
        meta,
        expected_mcp(name, McpToolSource::Plugin, "fixture:docs", "lookup/item")
    );
    env.allow(&session, &approval_id).await;
    env.close().await;
}

#[tokio::test]
async fn a_user_entry_named_like_another_source_stays_a_user_entry() {
    let id = "temporary:00000000-0000-0000-0000-000000000000:ops";
    let env = Env::with_config(
        |_, _| {},
        |url, _| json!({"mcpServers":{id: configuration(url, "user")}}),
    )
    .await;
    let session = env.session(false, PermissionPreset::WorkspaceWrite).await;
    let version = ready_id(env.agent.root(), &session, id).await;
    adopted_key(&session, &format!("mcp:{id}"), Some(&version)).await;
    let name = env.tool_named(&session, id, "lookup/item").await;
    let (approval_id, meta) = env.call_until_approval(&session, name.clone()).await;
    assert_eq!(
        meta,
        expected_mcp(name, McpToolSource::User, id, "lookup/item")
    );
    env.allow(&session, &approval_id).await;
    env.close().await;
}

#[tokio::test]
async fn a_project_entry_named_like_another_source_stays_a_project_entry() {
    let id = "foo:ops";
    let env = Env::new().await;
    env.update(
        SettingsScope::Project(1),
        id,
        McpChange::Put(serde_json::from_value(configuration(&env.url, "project")).unwrap()),
    )
    .await;
    env.update(SettingsScope::Project(1), id, McpChange::SetEnabled(true))
        .await;
    let session = env.session(true, PermissionPreset::WorkspaceWrite).await;
    let version = ready_id(env.agent.root(), &session, id).await;
    adopted_key(&session, &format!("mcp:{id}"), Some(&version)).await;
    let name = env.tool_named(&session, id, "lookup/item").await;
    let (approval_id, meta) = env.call_until_approval(&session, name.clone()).await;
    assert_eq!(
        meta,
        expected_mcp(name, McpToolSource::Project, id, "lookup/item")
    );
    env.allow(&session, &approval_id).await;
    env.close().await;
}

#[tokio::test]
async fn a_pending_temporary_approval_keeps_its_tool_meta_across_pending_attach() {
    let env = Env::new().await;
    let session = env.session(false, PermissionPreset::WorkspaceWrite).await;
    ready(env.agent.root(), &session).await;
    let binding = uuid::Uuid::new_v4().to_string();
    temporary(
        &session,
        "session.mcp_temporary.attach",
        json!({"bindingId":binding,"servers":{"ops": configuration(&env.url,"temporary")}}),
    )
    .await
    .unwrap();
    let server_id = format!("temporary:{binding}:ops");
    let name = env.tool_named(&session, &server_id, "lookup/item").await;
    let (approval_id, meta) = env.call_until_approval(&session, name).await;
    let pending = session
        .line("main")
        .unwrap()
        .service::<Approval>()
        .unwrap()
        .pending();
    assert!(
        pending
            .iter()
            .any(|request| request.approval_id == approval_id),
        "the pending approval is returned by pending()"
    );
    let identity = session
        .line("main")
        .unwrap()
        .get::<ApprovalToolMetas>()
        .and_then(|metas| metas.get(&approval_id).cloned())
        .expect("the pending approval keeps its tool identity in ApprovalToolMetas");
    assert_eq!(identity.meta(), &meta);
    let projected = identity.for_reader("attached-client");
    let mut expected_projected = meta;
    expected_projected.mcp.as_mut().unwrap().owner = Some(dim_agent_types::McpToolOwner::Unknown);
    assert_eq!(projected, expected_projected);
    session.close().await.unwrap();
    env.close().await;
}

#[tokio::test]
async fn mcp_state_changed_event_announces_live_transitions_and_close() {
    let env = Env::new().await;
    let session = env.session(false, PermissionPreset::FullAccess).await;
    let mcp = session.session_service::<McpSession>().unwrap();
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    let observed = mcp.clone();
    let listener = env
        .agent
        .root()
        .listen::<mcp::McpStateChanged>()
        .name(mcp::session_state_changes(session.id()))
        .on(move |_, _| {
            let _ = tx.send(observed.state());
            async { Ok(None) }
        })
        .unwrap();

    ready(env.agent.root(), &session).await;
    env.update(SettingsScope::User, "docs", McpChange::SetEnabled(false))
        .await;
    tokio::time::timeout(FLOW_GUARD, async {
        loop {
            let state = rx.recv().await.expect("McpStateChanged stays live");
            if state.servers.get("docs") == Some(&McpSourceState::Disabled) {
                return;
            }
        }
    })
    .await
    .expect("disabling an MCP server emits McpStateChanged with Disabled state");

    session.close().await.unwrap();
    tokio::time::timeout(FLOW_GUARD, async {
        loop {
            let state = rx.recv().await.expect("McpStateChanged announces close");
            if state.closed {
                return;
            }
        }
    })
    .await
    .expect("closing a Session emits McpStateChanged with closed = true");

    let _ = listener.dispose().await;
    env.close().await;
}
