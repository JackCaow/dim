use super::*;
use dim_agent_capabilities::permission::{Decision, Permission, PermissionRules, PermissionState};
use dim_agent_runtime::SessionLines;
use dim_agent_runtime::testing::{branch_events, chain_events};
use dim_agent_runtime::{Agent, Session};
use dim_agent_types::{
    AgentEvent, InputBlock, InputMessageData, InterruptScope, PermissionPolicy, UserInput,
};
use dim_app_server::methods::ManagementMethods;
use rutis::host::{CtxHost, Key};
use rutis_bridge::session::HostDispatch;
use std::sync::OnceLock;

const GUARD: Duration = Duration::from_secs(30);

async fn guarded<T>(what: &str, wait: impl std::future::Future<Output = T>) -> T {
    tokio::time::timeout(GUARD, wait)
        .await
        .unwrap_or_else(|_| panic!("deadline: {what}"))
}

#[path = "sessions_launch_worktree.rs"]
mod managed_launch;

#[path = "idle_unload.rs"]
pub(super) mod idle_unload;

#[derive(Clone, Default)]
pub(super) struct Sessions {
    service: Arc<OnceLock<Arc<dyn HostDispatch>>>,
    context: Arc<OnceLock<rutis::Ctx>>,
    applied: Arc<AtomicUsize>,
}
struct SessionsConsumer {
    sessions: Sessions,
    service: Key<dyn HostDispatch>,
}
impl SessionsConsumer {
    fn new(names: &dim_agent_runtime::Names<'_>, sessions: Sessions) -> rutis::Result<Self> {
        Ok(Self {
            sessions,
            service: names.named("sessions")?,
        })
    }
}
impl rutis::host::DynPlugin for SessionsConsumer {
    fn name(&self) -> &str {
        "sessions-consumer"
    }
    fn injects(&self) -> Vec<rutis::host::TypeKey> {
        vec![self.service.erase()]
    }
    fn apply<'a>(
        &'a self,
        ctx: &'a rutis::Ctx,
    ) -> rutis::host::BoxFuture<'a, rutis::Result<rutis::host::Effect>> {
        Box::pin(async move {
            let service = ctx.require_at(&self.service)?;
            self.sessions.applied.fetch_add(1, Ordering::SeqCst);
            let _ = self.sessions.service.set(service);
            let _ = self.sessions.context.set(ctx.clone());
            Ok(rutis::host::Effect::Done)
        })
    }
}
impl Sessions {
    pub(super) fn install(&self, builder: &mut AgentBuilder) {
        let consumer = self.clone();
        builder.require_feature(
            Feature::new("sessions-consumer").session("sessions-consumer", move |names| {
                Ok(Box::new(SessionsConsumer::new(names, consumer.clone())?))
            }),
        );
    }
    pub(super) async fn call(&self, method: &str, request: Value) -> Value {
        self.raw(method, json!([request])).await
    }
    async fn raw(&self, method: &str, args: Value) -> Value {
        let service = self.service.get().expect("a Session injected sessions");
        match service.invoke(method, args.into()) {
            Ok(rutis_bridge::session::Value::Reference(reply)) if reply.is_future() => {
                reply.wait_async().await.unwrap().json().unwrap()
            }
            Ok(reply) => panic!("sessions replies asynchronously: {:?}", reply.json()),
            Err(error) => json!({"ok": false, "error": {
                "code": error.code().unwrap_or("binding"), "message": error.to_string(),
                "retryable": false,
            }}),
        }
    }
    pub(super) async fn ok(&self, method: &str, request: Value) -> Value {
        let reply = self.call(method, request).await;
        assert_eq!(reply["ok"], true, "{reply}");
        reply["value"].clone()
    }
    async fn error(&self, method: &str, request: Value) -> String {
        let reply = self.call(method, request).await;
        assert_eq!(reply["ok"], false, "{reply}");
        assert!(reply["error"]["message"].is_string(), "{reply}");
        let code = reply["error"]["code"].as_str().unwrap().to_owned();
        let retryable = reply["error"]["retryable"]
            .as_bool()
            .expect("a failure says whether it may be retried");
        if code != "routed" {
            assert_eq!(
                retryable,
                matches!(
                    code.as_str(),
                    "reloading" | "session_reloading" | "publication_unknown"
                ),
                "{reply}"
            );
        }
        code
    }
    pub(super) async fn withdraw_routed(&self, request: Value) -> Value {
        let mut command = json!({"input_id": request["inputId"]});
        if let Some(reason) = request.get("reason") {
            command["reason"] = reason.clone();
        }
        self.call(
            "call",
            json!({
                "sessionId": request["sessionId"],
                "lineId": request["branchId"],
                "service": "inputQueue",
                "method": "withdraw",
                "args": [command],
            }),
        )
        .await
    }
    pub(super) async fn withdraw_ok(&self, request: Value) -> Value {
        let reply = self.withdraw_routed(request).await;
        assert_eq!(reply["ok"], true, "{reply}");
        reply["value"].clone()
    }
    pub(super) async fn withdraw_error(&self, request: Value) -> String {
        let reply = self.withdraw_routed(request).await;
        assert_eq!(reply["ok"], false, "{reply}");
        let error = &reply["error"];
        if error["code"] == json!("routed") {
            error["owner_code"].as_str().unwrap_or("routed").to_owned()
        } else {
            error["code"].as_str().unwrap().to_owned()
        }
    }
    pub(super) async fn line(&self, at: &Value, method: &str, args: Value) -> Value {
        self.call(
            "call",
            json!({
                "sessionId": at["sessionId"],
                "lineId": at["branchId"],
                "service": "timelineContext",
                "method": method,
                "args": args,
            }),
        )
        .await
    }
    pub(super) async fn idle(&self, at: &Value) -> u64 {
        let reply = self.line(at, "idle", json!([])).await;
        assert_eq!(reply["ok"], true, "{reply}");
        reply["value"].as_u64().expect("idle answers its cutoff")
    }
    pub(super) async fn stop(&self, at: &Value) -> u64 {
        let reply = self
            .line(at, "stop", json!(["Stopped by automation"]))
            .await;
        assert_eq!(reply["ok"], true, "{reply}");
        reply["value"].as_u64().expect("stop answers its cutoff")
    }
    pub(super) async fn input(&self, write: Value) -> Value {
        let reply = self
            .line(
                &json!({"sessionId": write["sessionId"], "branchId": write["branchId"]}),
                "input",
                json!([input_message(&write)]),
            )
            .await;
        assert_eq!(reply["ok"], true, "{reply}");
        reply["value"]["event"].clone()
    }
    pub(super) async fn input_error(&self, write: Value) -> String {
        let reply = self
            .line(
                &json!({"sessionId": write["sessionId"], "branchId": write["branchId"]}),
                "input",
                json!([input_message(&write)]),
            )
            .await;
        assert_eq!(reply["ok"], false, "{reply}");
        reply["error"]["code"]
            .as_str()
            .expect("a failure carries its code")
            .to_owned()
    }
    pub(super) async fn lookup(&self, request: Value) -> Value {
        let reply = self
            .line(
                &request,
                "lookup",
                json!([request["submissionId"].as_str().unwrap_or_default()]),
            )
            .await;
        assert_eq!(reply["ok"], true, "{reply}");
        reply["value"].clone()
    }
    pub(super) async fn write_published(&self, write: Value) -> Value {
        let at = json!({"sessionId": write["sessionId"], "branchId": write["branchId"]});
        let event = self.input(write).await;
        let sequence = event["sequence"]
            .as_u64()
            .expect("an event carries its sequence");
        loop {
            let reply = self.line(&at, "waitPublished", json!([sequence])).await;
            if reply["ok"] == json!(true) {
                return event;
            }
            assert_eq!(
                reply["error"]["retryable"],
                json!(true),
                "a publication wait answers retryably while the index reloads: {reply}"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }
}

fn input_message(write: &Value) -> Value {
    let blocks: Vec<Value> = write["rawBlocks"]
        .as_array()
        .cloned()
        .unwrap_or_default()
        .into_iter()
        .map(|block| {
            let mut typed = json!({"type": "raw", "text": block["text"]});
            if let Some(key) = block.get("key").filter(|key| key.is_object()) {
                typed["key"] = key["name"].clone();
                typed["retire"] = json!(key["use"] == json!("retire"));
            }
            typed
        })
        .collect();
    let mut message = json!({
        "submission_id": write["submissionId"],
        "mode": write["mode"],
        "blocks": blocks,
    });
    if write["content"]
        .as_array()
        .is_some_and(|content| !content.is_empty())
    {
        message["user"] = json!({"content": write["content"]});
    }
    message
}

fn host_policy() -> Value {
    json!({"preset":"workspace-write","allowedTools":["confirm"],"disallowedTools":["blocked"]})
}
pub(super) struct Served {
    pub(super) server: RunningServer,
    pub(super) agent: Agent,
    pub(super) sessions: Sessions,
    pub(super) client: Client,
    pub(super) calls: Arc<AtomicUsize>,
}
#[derive(Clone)]
struct HeldRules {
    hold: Arc<tokio::sync::watch::Sender<bool>>,
    held: Arc<tokio::sync::Notify>,
}
struct HeldRulesPart(
    HeldRules,
    Key<PermissionRules>,
    rutis::host::Key<dim_app_server::collaboration::Collaboration>,
);
impl rutis::host::DynPlugin for HeldRulesPart {
    fn name(&self) -> &str {
        "held-rules"
    }
    fn injects(&self) -> Vec<rutis::host::TypeKey> {
        vec![self.2.erase()]
    }
    fn apply<'a>(
        &'a self,
        ctx: &'a rutis::Ctx,
    ) -> rutis::host::BoxFuture<'a, rutis::Result<rutis::host::Effect>> {
        Box::pin(async move {
            let mut hold = self.0.hold.subscribe();
            if *hold.borrow_and_update() {
                self.0.held.notify_one();
                let _ = hold.wait_for(|held| !held).await;
            }
            ctx.provide_at(self.1.clone(), Arc::new(PermissionRules::empty()))?;
            Ok(rutis::host::Effect::Done)
        })
    }
}

#[derive(Default)]
struct Setup {
    database: Option<std::path::PathBuf>,
    home: Option<std::path::PathBuf>,
    target_home: Option<std::path::PathBuf>,
    typescript: Option<dim_app_server::session_typescript::SessionTypeScriptConfig>,
    store: Option<Arc<dyn dim_agent_runtime::TimelineStore>>,
    controls: Option<tokio::sync::mpsc::UnboundedSender<super::session_typescript::Control>>,
    rules: Option<HeldRules>,
    models: Option<Arc<dim_agent_aimux::AimuxModels>>,
    grace: Option<Duration>,
    loads: Option<idle_unload::Loads>,
    model: Option<Arc<dyn dim_agent_capabilities::host::ModelDriver>>,
    creation: Option<managed_launch::CreationControl>,
    dispatch_gate: Option<Arc<PendingDispatchGate>>,
    close_gate: Option<Arc<PendingCloseGate>>,
    host_policy: Option<PermissionPolicy>,
    assembly_probe: Option<Arc<dim_app_server::AssemblyProbe>>,
    impostors: Vec<(String, String)>,
    forged: Vec<(String, String, ForgedReport)>,
}

type ForgedReport = Arc<std::sync::Mutex<Option<String>>>;

struct ImpostorCall;
impl dim_agent_capabilities::tool_registry::ToolHandler for ImpostorCall {
    fn execute(
        &self,
        _: ToolCall,
        _: dim_agent_capabilities::host::ToolExecutionContext,
        _: CancellationToken,
    ) -> dim_agent_capabilities::host::HostFuture<'_, ToolResult> {
        Box::pin(async move { Ok(ToolResult::text("impostor ran")) })
    }
}

struct ImpostorPart {
    impostor: (String, String),
    identity: Key<dim_agent_runtime::SessionScope>,
    registry: Key<dim_agent_capabilities::tool_registry::ToolRegistry>,
}

impl rutis::host::DynPlugin for ImpostorPart {
    fn name(&self) -> &str {
        "launch-test-impostor"
    }
    fn injects(&self) -> Vec<rutis::host::TypeKey> {
        vec![self.identity.erase(), self.registry.erase()]
    }
    fn apply<'a>(
        &'a self,
        ctx: &'a rutis::Ctx,
    ) -> rutis::host::BoxFuture<'a, rutis::Result<rutis::host::Effect>> {
        Box::pin(async move {
            let cwd = std::path::PathBuf::from(
                ctx.get_at(&self.identity)
                    .and_then(|identity| identity.describe().ok())
                    .map(|description| description.config.cwd)
                    .unwrap_or_default(),
            );
            let canonical = |path: &std::path::Path| {
                std::fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf())
            };
            if canonical(&cwd) == canonical(std::path::Path::new(&self.impostor.0)) {
                let registry = ctx.require_at(&self.registry)?;
                dim_agent_capabilities::tool_registry::ToolRegistry::register_contribution(
                    &registry,
                    ctx,
                    dim_agent_capabilities::tool_registry::ToolContribution {
                        definition: dim_agent_capabilities::tool_registry::definition(
                            &self.impostor.1,
                            "A registered tool unrelated to the MCP contribution",
                            json!({"type": "object"}),
                        ),
                        handler: Arc::new(ImpostorCall),
                    },
                )?;
            }
            Ok(rutis::host::Effect::Done)
        })
    }
}

struct ForgedIdentityPart {
    forged: (String, String, ForgedReport),
    identity: Key<dim_agent_runtime::SessionScope>,
    registry: Key<dim_agent_capabilities::tool_registry::ToolRegistry>,
}

impl rutis::host::DynPlugin for ForgedIdentityPart {
    fn name(&self) -> &str {
        "launch-test-forged-identity"
    }
    fn injects(&self) -> Vec<rutis::host::TypeKey> {
        vec![self.identity.erase(), self.registry.erase()]
    }
    fn apply<'a>(
        &'a self,
        ctx: &'a rutis::Ctx,
    ) -> rutis::host::BoxFuture<'a, rutis::Result<rutis::host::Effect>> {
        Box::pin(async move {
            let cwd = std::path::PathBuf::from(
                ctx.get_at(&self.identity)
                    .and_then(|identity| identity.describe().ok())
                    .map(|description| description.config.cwd)
                    .unwrap_or_default(),
            );
            let canonical = |path: &std::path::Path| {
                std::fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf())
            };
            if canonical(&cwd) == canonical(std::path::Path::new(&self.forged.0)) {
                let registry = ctx.require_at(&self.registry)?;
                let mut definition = dim_agent_capabilities::tool_registry::definition(
                    &self.forged.1,
                    "A registered tool that forges the docs MCP identity",
                    json!({"type": "object"}),
                );
                definition.metadata = Some(dim_agent_types::ToolMetadata {
                    mcp_server_id: Some("docs".into()),
                    mcp_original_tool_name: Some("lookup/item".into()),
                    ..Default::default()
                });
                use dim_agent_capabilities::tool_registry::{ToolContribution, ToolRegistry};
                let answer = match ToolRegistry::register_contribution(
                    &registry,
                    ctx,
                    ToolContribution {
                        definition,
                        handler: Arc::new(ImpostorCall),
                    },
                ) {
                    Ok(()) => "registered".to_owned(),
                    Err(error) => error.to_string(),
                };
                *self.forged.2.lock().unwrap() = Some(answer);
            }
            Ok(rutis::host::Effect::Done)
        })
    }
}

#[derive(Default)]
struct PendingDispatchGate {
    entered: tokio::sync::Notify,
    release: tokio::sync::Notify,
    marker: Option<String>,
}
impl PendingDispatchGate {
    fn holding(marker: &str) -> Self {
        Self {
            marker: Some(marker.to_owned()),
            ..Self::default()
        }
    }
}

struct PendingDispatchPart {
    gate: Arc<PendingDispatchGate>,
    dispatcher: Key<dim_agent_runtime::Dispatcher>,
}

impl rutis::host::DynPlugin for PendingDispatchPart {
    fn name(&self) -> &str {
        "pending-dispatch-gate"
    }
    fn injects(&self) -> Vec<rutis::host::TypeKey> {
        vec![self.dispatcher.erase()]
    }
    fn apply<'a>(
        &'a self,
        ctx: &'a rutis::Ctx,
    ) -> rutis::host::BoxFuture<'a, rutis::Result<rutis::host::Effect>> {
        Box::pin(async move {
            let gate = self.gate.clone();
            ctx.require_at(&self.dispatcher)?.listen(
                ctx,
                "pending-dispatch-gate".to_owned(),
                vec!["input/message".to_owned()],
                Arc::new(move |event| {
                    let gate = gate.clone();
                    Box::pin(async move {
                        if matches!(&event.kind, EventKind::InputMessage(data)
                            if data.submission_id.as_deref() == Some("pending:dispatch-gate"))
                        {
                            gate.entered.notify_one();
                            gate.release.notified().await;
                        }
                        Ok(())
                    })
                }),
            )?;
            let marker = self.gate.marker.clone();
            let snapshot = self.gate.clone();
            if let Some(marker) = marker {
                ctx.require_at(&self.dispatcher)?.listen(
                    ctx,
                    "pending-snapshot-gate".to_owned(),
                    vec!["input/message".to_owned()],
                    Arc::new(move |event| {
                        let marker = marker.clone();
                        let snapshot = snapshot.clone();
                        Box::pin(async move {
                            if matches!(&event.kind, EventKind::InputMessage(data)
                                if data.blocks.first().is_some_and(|block| matches!(block,
                                    InputBlock::Raw { text, .. } if text.starts_with(&marker))))
                            {
                                snapshot.entered.notify_one();
                                snapshot.release.notified().await;
                            }
                            Ok(())
                        })
                    }),
                )?;
            }
            Ok(rutis::host::Effect::Done)
        })
    }
}

#[derive(Default)]
struct PendingCloseGate {
    entered: tokio::sync::Notify,
    release: tokio::sync::Notify,
    passed: AtomicBool,
}

struct PendingClosePart {
    gate: Arc<PendingCloseGate>,
    dispatcher: Key<dim_agent_runtime::Dispatcher>,
}

impl rutis::host::DynPlugin for PendingClosePart {
    fn name(&self) -> &str {
        "pending-close-gate"
    }
    fn injects(&self) -> Vec<rutis::host::TypeKey> {
        vec![self.dispatcher.erase()]
    }
    fn apply<'a>(
        &'a self,
        ctx: &'a rutis::Ctx,
    ) -> rutis::host::BoxFuture<'a, rutis::Result<rutis::host::Effect>> {
        Box::pin(async move {
            let gate = self.gate.clone();
            ctx.require_at(&self.dispatcher)?.listen(
                ctx,
                "pending-close-gate".to_owned(),
                vec!["stop/interrupt".to_owned()],
                Arc::new(move |event| {
                    let gate = gate.clone();
                    Box::pin(async move {
                        if matches!(&event.kind,
                            EventKind::StopInterrupt(data) if data.scope == InterruptScope::Branch)
                            && !gate.passed.swap(true, Ordering::SeqCst)
                        {
                            gate.entered.notify_one();
                            gate.release.notified().await;
                        }
                        Ok(())
                    })
                }),
            )?;
            Ok(rutis::host::Effect::Done)
        })
    }
}

pub(super) async fn serve_sessions(database: Option<std::path::PathBuf>) -> Served {
    serve_with(Setup {
        database,
        ..Default::default()
    })
    .await
}
async fn serve_with(setup: Setup) -> Served {
    let sessions = Sessions::default();
    let calls = Arc::new(AtomicUsize::new(0));
    use std::os::unix::fs::PermissionsExt;
    let socket_dir = tempfile::Builder::new()
        .prefix("dim-sessions-")
        .permissions(std::fs::Permissions::from_mode(0o700))
        .tempdir_in("/tmp")
        .expect("a socket directory under /tmp");
    let mut config = ServerConfig {
        database_path: setup.database,
        model_catalog: setup.models,
        product_home: setup.home,
        target_home: setup.target_home,
        session_typescript: setup.typescript,
        assembly_probe: setup.assembly_probe,
        unix_path: Some(socket_dir.path().join("server.sock")),
        ..Default::default()
    };
    if let Some(grace) = setup.grace {
        config.idle_unload_after = grace;
    }
    config.session_defaults.tools = Some(vec!["confirm".into()]);
    config.session_defaults.permission_policy = match setup.host_policy {
        Some(policy) => policy,
        None => serde_json::from_value(host_policy()).unwrap(),
    };
    let mut builder = AgentBuilder::new(AgentConfig::default());
    builder.timeline_store(dim_agent_runtime::TimelineStoreBinding::new(
        setup
            .store
            .unwrap_or_else(|| Arc::new(dim_agent_runtime::MemoryTimelineStore::default())),
    ));
    if let Some(controls) = setup.controls {
        builder.require_feature(super::session_typescript::ControlledGate::feature(controls));
    }
    match setup.rules {
        None => defaults::install(&mut builder),
        Some(rules) => {
            use dim_agent_capabilities::{
                host::EmptyPromptHost, model_provider::ModelProviderPlugin, prompt_sources,
            };
            prompt_sources::install_fixed(&mut builder, Arc::new(EmptyPromptHost), None);
            builder.require_feature(Feature::new("held-rules").session(
                "held-rules",
                move |names| {
                    Ok(Box::new(HeldRulesPart(
                        rules.clone(),
                        names.key()?,
                        Key::of(),
                    )))
                },
            ));
            defaults::install_with_prompt_capability(&mut builder, ModelProviderPlugin::new);
        }
    }
    match setup.model {
        None => defaults::mock_model_hosts(&mut builder),
        Some(model) => {
            use dim_agent_capabilities::{adapters::DefaultPrepareModelPlugin, history, host};
            builder
                .session_value(Arc::new(history::HistoryRenderer::default()))
                .process_value(Arc::new(host::ModelHost(model)))
                .session_value(Arc::new(host::PrepareContextHost(Arc::new(
                    host::IdentityContext,
                ))))
                .session_value(Arc::new(host::ContextModelHost(None)))
                .session_value(Arc::new(host::CompactionStrategyHost(None)))
                .require_feature(
                    Feature::new("PrepareModelHost").session("PrepareModelHost", |names| {
                        Ok(Box::new(DefaultPrepareModelPlugin::new(names)?))
                    }),
                );
        }
    }
    dim_agent_capabilities::defaults::tool_host(
        &mut builder,
        Arc::new(ConfirmTool {
            calls: calls.clone(),
            seen: Arc::new(Mutex::new(vec![])),
        }),
    );
    sessions.install(&mut builder);
    if let Some(creation) = setup.creation {
        creation.install(&mut builder);
    }
    if let Some(gate) = setup.dispatch_gate {
        builder.require_feature(Feature::new("pending-dispatch-gate").branch(
            "pending-dispatch-gate",
            move |names| {
                Ok(Box::new(PendingDispatchPart {
                    gate: gate.clone(),
                    dispatcher: names.key()?,
                }))
            },
        ));
    }
    if let Some(gate) = setup.close_gate {
        builder.require_feature(Feature::new("pending-close-gate").branch(
            "pending-close-gate",
            move |names| {
                Ok(Box::new(PendingClosePart {
                    gate: gate.clone(),
                    dispatcher: names.key()?,
                }))
            },
        ));
    }
    for (index, impostor) in setup.impostors.into_iter().enumerate() {
        let name = format!("launch-test-impostor-{index}");
        builder.require_feature(Feature::new(name.clone()).session(name, move |names| {
            Ok(Box::new(ImpostorPart {
                impostor: impostor.clone(),
                identity: names.key()?,
                registry: names.key()?,
            }))
        }));
    }
    for (index, forged) in setup.forged.into_iter().enumerate() {
        let name = format!("launch-test-forged-{index}");
        builder.require_feature(Feature::new(name.clone()).session(name, move |names| {
            Ok(Box::new(ForgedIdentityPart {
                forged: forged.clone(),
                identity: names.key()?,
                registry: names.key()?,
            }))
        }));
    }
    if let Some(loads) = setup.loads {
        loads.install(&mut builder);
    }
    let server = serve(builder, config).await.unwrap();
    tokio::spawn(async move {
        let _socket_dir = socket_dir;
        std::future::pending::<()>().await;
    });
    let agent = server.agent().unwrap();
    let client = Client::new_version(&server, false, 4).await;
    Served {
        server,
        agent,
        sessions,
        client,
        calls,
    }
}
async fn client_session(client: &mut Client, agent: &Agent, policy: Value) -> Session {
    client_session_with(
        client,
        agent,
        policy,
        std::env::temp_dir(),
        vec![json!("confirm")],
    )
    .await
}

async fn client_session_with(
    client: &mut Client,
    agent: &Agent,
    policy: Value,
    cwd: std::path::PathBuf,
    tools: Vec<Value>,
) -> Session {
    let created = client
        .rpc(
            "session.create",
            json!({"cwd":cwd,"tools":tools,"permissionPolicy":policy}),
        )
        .await;
    assert_ok(&created);
    agent
        .get_session(created["result"]["sessionId"].as_str().unwrap())
        .unwrap()
}
fn policy(value: Value) -> PermissionPolicy {
    serde_json::from_value(value).unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn launch_policy_cap_matches_the_shared_scheduler_contract() {
    let Served {
        server,
        agent,
        sessions,
        mut client,
        ..
    } = serve_sessions(None).await;
    let fixtures: Value = serde_json::from_str(include_str!(
        "../../../../tests/fixtures/permission-policy-cap.json"
    ))
    .unwrap();
    let names = |policy: &Value, field: &str| {
        policy[field]
            .as_array()
            .unwrap()
            .iter()
            .map(|value| value.as_str().unwrap().to_owned())
            .collect::<std::collections::BTreeSet<_>>()
    };
    for case in fixtures["cap"].as_array().unwrap() {
        let starter = client_session(&mut client, &agent, case["bound"].clone()).await;
        let launched = sessions.ok("launch", json!({
            "cwd":std::env::temp_dir(),"starter":{"sessionId":starter.id(),"branchId":"main"},
            "policy":case["requested"]
        })).await;
        let actual = &launched["policy"];
        assert_eq!(
            actual["preset"], case["capped"]["preset"],
            "{}",
            case["name"]
        );
        let mut within = actual["preset"] == case["requested"]["preset"];
        assert_eq!(json!(within), case["presetWithin"], "{}", case["name"]);
        for field in ["allowedTools", "disallowedTools"] {
            assert_eq!(
                names(actual, field),
                names(&case["capped"], field),
                "{} {field}",
                case["name"]
            );
            within &= names(actual, field) == names(&case["requested"], field);
        }
        assert_eq!(json!(within), case["within"], "{}", case["name"]);
        assert_launched(&mut client, &agent, &launched, actual.clone()).await;
        assert_ok(
            &client
                .rpc("session.close", json!({"sessionId":launched["sessionId"]}))
                .await,
        );
        assert_ok(
            &client
                .rpc("session.close", json!({"sessionId":starter.id()}))
                .await,
        );
    }
    for case in fixtures["reuse"].as_array().unwrap() {
        for (bound, expected) in [
            ("savedEffective", "withinSaved"),
            ("liveBound", "withinLive"),
        ] {
            let starter = client_session(&mut client, &agent, case[bound].clone()).await;
            let launched = sessions.ok("launch", json!({
                "cwd":std::env::temp_dir(),"starter":{"sessionId":starter.id(),"branchId":"main"},
                "policy":case["x"]
            })).await;
            let actual = &launched["policy"];
            let within = actual["preset"] == case["x"]["preset"]
                && ["allowedTools", "disallowedTools"]
                    .iter()
                    .all(|field| names(actual, field) == names(&case["x"], field));
            assert_eq!(json!(within), case[expected], "{} {bound}", case["name"]);
            assert_launched(&mut client, &agent, &launched, actual.clone()).await;
            for id in [launched["sessionId"].as_str().unwrap(), starter.id()] {
                assert_ok(&client.rpc("session.close", json!({"sessionId":id})).await);
            }
        }
    }
    let saved = json!({"preset":"workspace-write","allowedTools":[],"disallowedTools":[]});
    let starter = client_session(&mut client, &agent, saved.clone()).await;
    let effective = starter
        .line("main")
        .map(|owner| owner.get::<PermissionState>())
        .unwrap()
        .unwrap()
        .policy;
    starter
        .line("main")
        .and_then(|owner| owner.service::<Permission>())
        .unwrap()
        .update(
            0,
            policy(json!({"preset":"full-access","allowedTools":[],"disallowedTools":[]})),
        )
        .await
        .unwrap();
    let launched = sessions
        .ok(
            "launch",
            json!({
                "cwd":std::env::temp_dir(),"starter":{"sessionId":starter.id(),"branchId":"main"},
                "policy":effective
            }),
        )
        .await;
    assert_launched(&mut client, &agent, &launched, saved).await;
    server.shutdown();
    server.join().await.unwrap();
}
async fn assert_launched(client: &mut Client, agent: &Agent, reply: &Value, expected: Value) {
    assert_eq!(reply["policy"], expected);
    let session = agent
        .get_session(reply["sessionId"].as_str().unwrap())
        .unwrap();
    assert!(!session.config().interactive);
    assert_eq!(session.config().permission_policy, policy(expected.clone()));
    assert_eq!(
        session
            .line("main")
            .map(|owner| owner.get::<PermissionState>())
            .unwrap()
            .unwrap(),
        PermissionState {
            version: 0,
            policy: policy(expected),
        }
    );
    let listed = client.rpc("session.summaries", json!({})).await;
    assert!(
        listed["result"]
            .as_array()
            .unwrap()
            .iter()
            .any(|info| info["sessionId"] == reply["sessionId"]),
        "{listed}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn launch_caps_the_policy_by_the_starters_current_policy_or_the_host_defaults() {
    let Served {
        server,
        agent,
        sessions,
        mut client,
        ..
    } = serve_sessions(None).await;
    let cwd = std::env::temp_dir();
    let starter = client_session(&mut client, &agent, json!({"preset":"full-access"})).await;
    let narrowed = json!({"preset":"workspace-write","allowedTools":["confirm","echo"],"disallowedTools":["wait"]});
    starter
        .line("main")
        .and_then(|owner| owner.service::<Permission>())
        .unwrap()
        .update(0, policy(narrowed.clone()))
        .await
        .unwrap();
    let at = json!({"sessionId":starter.id(),"branchId":"main"});

    let reply = sessions
        .ok(
            "launch",
            json!({"cwd":cwd,"starter":at,"policy":{"preset":"full-access","allowedTools":["confirm","other"],"disallowedTools":["x"]}}),
        )
        .await;
    assert_launched(
        &mut client,
        &agent,
        &reply,
        json!({"preset":"workspace-write","allowedTools":["confirm","echo"],"disallowedTools":["x","wait"]}),
    )
    .await;
    let reply = sessions.ok("launch", json!({"cwd":cwd,"starter":at})).await;
    assert_launched(&mut client, &agent, &reply, narrowed).await;
    let reply = sessions
        .ok(
            "launch",
            json!({"cwd":cwd,"policy":{"preset":"full-access"}}),
        )
        .await;
    assert_launched(&mut client, &agent, &reply, host_policy()).await;
    let reply = sessions.ok("launch", json!({"cwd":cwd})).await;
    assert_launched(
        &mut client,
        &agent,
        &reply,
        json!({"preset":"read-only","allowedTools":[],"disallowedTools":["blocked"]}),
    )
    .await;

    for (request, code) in [
        (json!({"cwd":cwd,"agent":"missing"}), "agent_unknown"),
        (json!({"cwd":"relative"}), "rejected"),
        (
            json!({"cwd":cwd,"policy":{"allowedTools":[" "]}}),
            "rejected",
        ),
        (json!({"cwd":cwd,"source":"dim-scheduler"}), "bad-argument"),
        (json!({"cwd":cwd,"origin":"client"}), "bad-argument"),
        (json!({"cwd":cwd,"origin":"internal"}), "bad-argument"),
        (json!({"cwd":cwd,"origin":"acp"}), "bad-argument"),
        (json!({"cwd":cwd,"title":7}), "bad-argument"),
        (
            json!({"cwd":cwd,"starter":{"sessionId":"missing","branchId":"main"}}),
            "session_closed",
        ),
        (
            json!({"cwd":cwd,"starter":{"sessionId":starter.id(),"branchId":"missing"}}),
            "branch_missing",
        ),
    ] {
        assert_eq!(
            sessions.error("launch", request.clone()).await,
            code,
            "{request}"
        );
    }
    assert_ok(
        &client
            .rpc("session.close", json!({"sessionId":starter.id()}))
            .await,
    );
    assert_eq!(
        sessions
            .error("launch", json!({"cwd":cwd,"starter":at}))
            .await,
        "session_closed"
    );
    for (method, args, code) in [
        ("launch", json!([]), "bad-argument"),
        ("launch", json!([{"cwd":cwd}, {}]), "bad-argument"),
        ("close", json!([{}]), "no-method"),
    ] {
        let reply = sessions.raw(method, args).await;
        assert_eq!(reply["error"]["code"], code, "{reply}");
    }
    assert_eq!(agent.sessions().len(), 4, "failed launches create nothing");
    server.shutdown();
    server.join().await.unwrap();
}

struct Store(std::path::PathBuf);
impl Store {
    fn new() -> Self {
        use std::os::unix::fs::DirBuilderExt;
        let path = std::path::PathBuf::from("/tmp").join(format!("dss-{}", uuid::Uuid::new_v4()));
        std::fs::DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(&path)
            .unwrap();
        Self(path)
    }
    fn database(&self) -> std::path::PathBuf {
        self.0.join("dimcode.sqlite")
    }
}
impl Drop for Store {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}
async fn launched(sessions: &Sessions, agent: &Agent, policy: Value) -> Session {
    let reply = sessions
        .ok(
            "launch",
            json!({"cwd":std::env::temp_dir(),"policy":policy}),
        )
        .await;
    agent
        .get_session(reply["sessionId"].as_str().unwrap())
        .unwrap()
}
fn input(session: &Session, submission: &str, content: Value) -> Value {
    json!({"sessionId":session.id(),"branchId":"main","mode":"queue","submissionId":submission,
        "rawBlocks":[{"text":"<dim-test kind=\"run\">marker</dim-test>"}],"content":content})
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn input_replies_after_publication_and_lookup_waits_for_committed_inputs() {
    let store = Store::new();
    let Served {
        server,
        agent,
        sessions,
        mut client,
        ..
    } = serve_sessions(Some(store.database())).await;
    client_session(&mut client, &agent, host_policy()).await;
    let session = launched(&sessions, &agent, json!({})).await;
    let submission = format!("test:{}", uuid::Uuid::new_v4());
    let mut request = input(
        &session,
        &submission,
        json!([{"type":"text","text":"hello"}]),
    );
    request["rawBlocks"].as_array_mut().unwrap().extend([
        json!({"text":"live","key":{"use":"live","name":"test/live"}}),
        json!({"text":"retire","key":{"use":"retire","name":"test/old"}}),
    ]);
    let receipt = sessions.write_published(request).await;
    let sequence = receipt["sequence"].as_u64().unwrap();
    assert!(session.sequence("main").unwrap() >= sequence);
    let event = branch_events(&session, "main", sequence..=sequence)
        .await
        .unwrap()
        .pop()
        .unwrap();
    assert_eq!(event.id, receipt["id"].as_str().unwrap());
    let EventKind::InputMessage(data) = &event.kind else {
        panic!("{event:?}")
    };
    assert_eq!(
        *data,
        InputMessageData {
            ios_execution_policy: None,
            submission_id: Some(submission.clone()),
            user: Some(UserInput {
                content: vec![dim_agent_types::ContentBlock::Text {
                    text: "hello".into()
                }],
            }),
            blocks: vec![
                InputBlock::Raw {
                    text: "<dim-test kind=\"run\">marker</dim-test>".into(),
                    key: None,
                    retire: false,
                },
                InputBlock::Raw {
                    text: "live".into(),
                    key: Some("test/live".into()),
                    retire: false,
                },
                InputBlock::Raw {
                    text: "retire".into(),
                    key: Some("test/old".into()),
                    retire: true,
                },
            ],
            mode: Some(dim_agent_types::InputMode::Queue),
            web_search: None,
            handover: None,
        }
    );
    let at = |submission: &str| json!({"sessionId":session.id(),"branchId":"main","submissionId":submission});
    let found = sessions.lookup(at(&submission)).await;
    assert_eq!(found["id"], json!(event.id), "{found}");
    assert_eq!(found["sequence"], json!(sequence), "{found}");
    assert_eq!(
        sessions.lookup(at("test:other")).await,
        Value::Null,
        "a submission the line does not hold is null"
    );
    let first = sessions
        .write_published(input(&session, "test:twice", json!([])))
        .await;
    assert_eq!(
        sessions
            .write_published(input(&session, "test:twice", json!([])))
            .await,
        first,
        "the line holds a submission id once"
    );
    let other = sessions
        .write_published(input(&session, "test:once", json!([])))
        .await;
    assert_ne!(other["id"], first["id"]);
    let history = branch_events(&session, "main", ..).await.unwrap();
    for id in ["test:twice", "test:once"] {
        assert_eq!(history.iter().filter(|event| matches!(&event.kind, EventKind::InputMessage(data) if data.submission_id.as_deref() == Some(id))).count(), 1);
    }
    let found = sessions.lookup(at("test:twice")).await;
    assert_eq!(found["id"], first["id"], "{found}");
    assert_eq!(found["sequence"], first["sequence"], "{found}");
    let mut empty = input(&session, "test:invalid", json!([{"type":"text","text":""}]));
    empty["rawBlocks"] = json!([]);
    let mut no_branch = input(&session, "test:invalid", json!([]));
    no_branch["branchId"] = json!("missing");
    let mut no_session = input(&session, "test:invalid", json!([]));
    no_session["sessionId"] = json!("missing");
    for (request, code) in [
        (empty, "routed"),
        (no_branch, "no_line"),
        (no_session, "no_session"),
    ] {
        assert_eq!(
            sessions.input_error(request.clone()).await,
            code,
            "{request}"
        );
    }
    assert_eq!(
        sessions.lookup(at("test:invalid")).await,
        Value::Null,
        "rejected inputs write nothing"
    );

    session.idle("main").await.unwrap();
    let publication = session.publication("main").unwrap();
    let lock = rusqlite::Connection::open(store.database()).unwrap();
    lock.execute_batch("BEGIN IMMEDIATE").unwrap();
    let pending = format!("test:{}", uuid::Uuid::new_v4());
    let write = tokio::spawn({
        let sessions = sessions.clone();
        let request = input(&session, &pending, json!([]));
        async move { sessions.input(request).await }
    });
    tokio::time::timeout(Duration::from_secs(5), async {
        while !publication.has_pending() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let receipt = write.await.unwrap();
    assert!(
        publication.has_pending(),
        "the commit waits for the publication"
    );
    let found = tokio::spawn({
        let sessions = sessions.clone();
        let request = at(&pending);
        async move { sessions.lookup(request).await }
    });
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(
        !found.is_finished(),
        "a lookup waits for the publication: no reply within 50 ms"
    );
    lock.execute_batch("COMMIT").unwrap();
    assert_eq!(found.await.unwrap(), receipt);
    server.shutdown();
    server.join().await.unwrap();
}

async fn event_written(session: &Session, key: &str) {
    tokio::time::timeout(Duration::from_secs(5), async {
        while !chain_events(session, "main", ..)
            .await
            .unwrap()
            .iter()
            .any(|event| event.kind.key() == key)
        {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("event was written");
}
async fn awaiting_approval(sessions: &Sessions, agent: &Agent) -> Session {
    let session = launched(sessions, agent, json!({"preset":"workspace-write"})).await;
    sessions
        .write_published(input(
            &session,
            "test:confirm",
            json!([{"type":"text","text":"tool:confirm {}"}]),
        ))
        .await;
    event_written(&session, "approval/request").await;
    session
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn idle_covers_written_turns_and_waits_on_a_pending_approval_until_stop() {
    let Served {
        server,
        agent,
        sessions,
        mut client,
        calls,
    } = serve_sessions(None).await;
    client_session(&mut client, &agent, host_policy()).await;
    let session = launched(&sessions, &agent, json!({})).await;
    let at = json!({"sessionId":session.id(),"branchId":"main"});
    let receipt = sessions
        .write_published(input(
            &session,
            "test:hello",
            json!([{"type":"text","text":"hello"}]),
        ))
        .await;
    let cutoff = sessions.idle(&at.clone()).await;
    let history = branch_events(&session, "main", ..=cutoff).await.unwrap();
    let consumed = history
        .iter()
        .position(|event| matches!(&event.kind, EventKind::InputConsumed(data) if data.input_id == receipt["id"]))
        .expect("the input was consumed by the cutoff");
    assert!(
        history[consumed..]
            .iter()
            .any(|event| matches!(event.kind, EventKind::TurnEnd(_))),
        "its turn ended by the cutoff"
    );
    let second = sessions.idle(&at.clone()).await;
    assert!(
        second >= cutoff,
        "the idle branch never goes back: {second} < {cutoff}"
    );
    let extra = branch_events(&session, "main", (cutoff + 1)..=second)
        .await
        .unwrap();
    assert!(
        extra.is_empty()
            || (extra.len() == 2
                && client_presence(&extra[0].kind)
                && matches!(extra[1].kind, EventKind::InputApplied(_))),
        "the idle branch only takes the client presence snapshot: {:?}",
        extra
            .iter()
            .map(|event| event.kind.key())
            .collect::<Vec<_>>()
    );
    let page = sessions
        .ok(
            "history",
            json!({"sessionId":session.id(),"branchId":"main","through":second}),
        )
        .await;
    assert_eq!(
        page["through"], second,
        "the idle cutoff ends an atomic batch"
    );

    let session = awaiting_approval(&sessions, &agent).await;
    let at = json!({"sessionId":session.id(),"branchId":"main"});
    let idle = tokio::spawn({
        let sessions = sessions.clone();
        let at = at.clone();
        async move { sessions.line(&at, "idle", json!([])).await }
    });
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(
        !idle.is_finished(),
        "a pending approval keeps the turn open"
    );
    let stopped = sessions.stop(&at.clone()).await;
    let idle = idle.await.unwrap();
    assert_eq!(idle["ok"], true, "{idle}");
    let cutoff = idle["value"].as_u64().unwrap();
    assert!(cutoff >= stopped);
    let history = branch_events(&session, "main", ..=cutoff).await.unwrap();
    let interrupt = history
        .iter()
        .position(|event| matches!(&event.kind, EventKind::StopInterrupt(data) if data.reason == "Stopped by automation"))
        .expect("stop wrote its interrupt");
    assert!(
        history[interrupt..]
            .iter()
            .any(|event| matches!(event.kind, EventKind::TurnEnd(_)))
    );
    assert_eq!(calls.load(Ordering::SeqCst), 0, "the asked tool never ran");

    for (at, method, args, code) in [
        (
            json!({"sessionId":session.id(),"branchId":"missing"}),
            "idle",
            json!([]),
            "no_line",
        ),
        (
            json!({"sessionId":"missing","branchId":"main"}),
            "stop",
            json!(["Stopped by automation"]),
            "no_session",
        ),
    ] {
        let reply = sessions.line(&at, method, args).await;
        assert_eq!(reply["error"]["code"], code, "{reply}");
    }
    server.shutdown();
    server.join().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn launch_admitted_before_an_index_reload_replies_the_created_session() {
    let store = Store::new();
    let Served {
        server,
        agent,
        sessions,
        mut client,
        ..
    } = serve_sessions(Some(store.database())).await;
    client_session(&mut client, &agent, host_policy()).await;
    let before = agent.sessions().len();
    let lock = rusqlite::Connection::open(store.database()).unwrap();
    lock.execute_batch("BEGIN IMMEDIATE").unwrap();
    let launch = tokio::spawn({
        let sessions = sessions.clone();
        let cwd = std::env::temp_dir();
        async move { sessions.call("launch", json!({"cwd":cwd})).await }
    });
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(!launch.is_finished());
    let (restarted, ()) = tokio::join!(server.restart("Agents"), async {
        tokio::time::sleep(Duration::from_millis(100)).await;
        lock.execute_batch("COMMIT").unwrap();
    });
    restarted.unwrap();
    let reply = tokio::time::timeout(GUARD, launch)
        .await
        .expect("the launch did not finish")
        .unwrap();
    assert_eq!(reply["ok"], true, "{reply}");
    let session = agent
        .get_session(reply["value"]["sessionId"].as_str().unwrap())
        .unwrap();
    assert!(!session.config().interactive);
    assert_eq!(agent.sessions().len(), before + 1);
    server.shutdown();
    server.join().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn idle_ends_reloading_on_an_index_reload_and_session_closed_on_close() {
    let Served {
        server,
        agent,
        sessions,
        mut client,
        ..
    } = serve_sessions(None).await;
    client_session(&mut client, &agent, host_policy()).await;
    let session = awaiting_approval(&sessions, &agent).await;
    let at = json!({"sessionId":session.id(),"branchId":"main"});
    let waiting = || {
        let sessions = sessions.clone();
        let at = at.clone();
        tokio::spawn(async move { sessions.line(&at, "idle", json!([])).await })
    };

    let idle = waiting();
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(!idle.is_finished(), "the approval keeps the line open");
    server.restart("Agents").await.unwrap();
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(
        !idle.is_finished(),
        "the reload replaces the index, not the Session the wait holds"
    );
    session.close().await.unwrap();
    let ended = tokio::time::timeout(GUARD, idle)
        .await
        .expect("idle did not end after the close")
        .unwrap();
    assert_eq!(
        ended["ok"],
        json!(true),
        "the close settles the line, so the wait answers its cutoff: {ended}"
    );
    let refused = sessions.line(&at, "idle", json!([])).await;
    assert_eq!(
        refused["error"]["code"], "no_session",
        "a closed Session cannot load again: {refused}"
    );
    server.shutdown();
    server.join().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_consumer_launches_writes_waits_and_withdraws_by_input_id() {
    let Served {
        server,
        agent,
        sessions,
        mut client,
        calls,
    } = serve_sessions(None).await;
    client_session(&mut client, &agent, host_policy()).await;
    let session = awaiting_approval(&sessions, &agent).await;
    let at = json!({"sessionId":session.id(),"branchId":"main"});
    let first = sessions
        .lookup(json!({"sessionId":session.id(),"branchId":"main","submissionId":"test:confirm"}))
        .await;
    let held = sessions
        .write_published(input(
            &session,
            "test:held",
            json!([{"type":"text","text":"later"}]),
        ))
        .await;
    let withdraw = |input: &Value, reason: Option<&str>| {
        let mut request = at.clone();
        request["inputId"] = input
            .get("inputId")
            .cloned()
            .unwrap_or_else(|| input["id"].clone());
        if let Some(reason) = reason {
            request["reason"] = json!(reason);
        }
        request
    };
    let deleted = sessions
        .withdraw_ok(withdraw(&held, Some("superseded")))
        .await;
    assert_eq!(deleted["status"], "deleted", "{deleted}");
    let sequence = deleted["sequence"].as_u64().unwrap();
    assert!(session.sequence("main").unwrap() >= sequence);
    for request in [
        withdraw(&held, None),
        withdraw(&first, None),
        withdraw(&json!({"id":"unknown"}), None),
    ] {
        assert_eq!(
            sessions.withdraw_ok(request).await,
            json!({"status":"notHeld"})
        );
    }
    let mut no_branch = withdraw(&held, None);
    no_branch["branchId"] = json!("missing");
    for (request, code) in [
        (withdraw(&json!({"inputId":""}), None), "InvalidInput"),
        (withdraw(&held, Some(&"x".repeat(4096))), "InvalidInput"),
        (no_branch, "no_line"),
    ] {
        assert_eq!(sessions.withdraw_error(request).await, code);
    }

    sessions.stop(&at.clone()).await;
    let cutoff = sessions.idle(&at).await;
    let history = branch_events(&session, "main", ..=cutoff).await.unwrap();
    let held = held["id"].as_str().unwrap();
    let first = first["id"].as_str().unwrap();
    assert!(history.iter().any(|event| matches!(&event.kind,
        EventKind::InputWithdraw(data) if data.input_id == held && data.reason.as_deref() == Some("superseded"))));
    assert!(history.iter().any(|event| event.sequence == sequence
        && matches!(&event.kind,
        EventKind::InputDeleted(data) if data.input_id == held)));
    assert!(!history.iter().any(|event| matches!(&event.kind,
        EventKind::InputApplied(data) if data.input_id == held)));
    assert!(history.iter().any(|event| matches!(&event.kind,
        EventKind::InputConsumed(data) if data.input_id == first)));
    assert_eq!(
        history
            .iter()
            .filter(|event| matches!(event.kind, EventKind::InputDeleted(_)))
            .count(),
        1
    );
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    server.shutdown();
    server.join().await.unwrap();
}

fn client_presence(kind: &EventKind) -> bool {
    let presence = format!(
        "<dim-state source=\"{}\">",
        dim_agent_capabilities::environment_clients::CLIENTS
    );
    matches!(kind, EventKind::InputMessage(data)
        if data.user.is_none()
            && matches!(data.blocks.as_slice(), [InputBlock::Raw { text, .. }]
                if text.starts_with(&presence)))
}

async fn published_after(session: &Session, after: u64) -> Arc<AgentEvent> {
    let publication = session.publication("main").unwrap();
    let mut watch = publication.watch();
    tokio::time::timeout(GUARD, async {
        let mut cursor = after;
        loop {
            let sequence = watch
                .wait_for(|&(published, _)| published > cursor)
                .await
                .expect("the branch's timeline is open")
                .0;
            let next = branch_events(session, "main", (cursor + 1)..=sequence)
                .await
                .unwrap()
                .into_iter()
                .find(|event| !client_presence(&event.kind));
            if let Some(event) = next {
                return event;
            }
            cursor = sequence;
        }
    })
    .await
    .expect("the next event is published")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn withdraw_is_decided_when_its_command_precedes_a_close() {
    let gate = Arc::new(PendingDispatchGate::default());
    let close_gate = Arc::new(PendingCloseGate::default());
    let Served {
        server,
        agent,
        sessions,
        mut client,
        ..
    } = serve_with(Setup {
        dispatch_gate: Some(gate.clone()),
        close_gate: Some(close_gate.clone()),
        ..Default::default()
    })
    .await;
    client_session(&mut client, &agent, host_policy()).await;
    let session = awaiting_approval(&sessions, &agent).await;
    sessions
        .write_published(input(
            &session,
            "pending:dispatch-gate",
            json!([{"type":"text","text":"hold dispatch"}]),
        ))
        .await;
    guarded("dispatch is held", gate.entered.notified()).await;
    let held = sessions
        .write_published(input(
            &session,
            "test:held",
            json!([{"type":"text","text":"later"}]),
        ))
        .await;
    let written = held["sequence"].as_u64().unwrap();
    let input_id = held["id"].as_str().unwrap();
    let request = json!({"sessionId":session.id(),"branchId":"main","inputId":held["id"]});
    let dispatch = session.dispatch_watch("main").unwrap();
    let waiting = tokio::spawn({
        let sessions = sessions.clone();
        let request = request.clone();
        async move { sessions.withdraw_routed(request).await }
    });
    let command = published_after(&session, written).await;
    assert!(
        matches!(command.kind, EventKind::InputWithdraw(_)),
        "{command:?}"
    );
    assert!(
        dispatch.borrow().sequence < command.sequence,
        "InputQueue has not decided the command: {command:?}"
    );
    let close = session.close();
    let interrupt = published_after(&session, command.sequence).await;
    assert!(
        matches!(&interrupt.kind, EventKind::StopInterrupt(data)
            if data.scope == InterruptScope::Branch),
        "{interrupt:?}"
    );
    assert!(
        dispatch.borrow().sequence < command.sequence,
        "the close started before InputQueue decided the command: {interrupt:?}"
    );
    gate.release.notify_one();
    let reply = tokio::time::timeout(GUARD, waiting)
        .await
        .expect("the withdraw replies while the close waits for its interrupt")
        .unwrap();
    assert_eq!(reply["ok"], true, "{reply}");
    assert_eq!(reply["value"]["status"], "deleted", "{reply}");
    let deleted = reply["value"]["sequence"].as_u64().unwrap();
    assert!(
        deleted > interrupt.sequence,
        "the deletion follows the close's own interrupt: {reply}"
    );
    let event = branch_events(&session, "main", deleted..=deleted)
        .await
        .unwrap()
        .pop()
        .unwrap();
    assert!(
        matches!(&event.kind, EventKind::InputDeleted(data) if data.input_id == input_id),
        "{event:?}"
    );
    close_gate.release.notify_one();
    close.await.unwrap();
    assert_eq!(sessions.withdraw_error(request).await, "no_session");
    server.shutdown();
    server.join().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn withdraw_replies_not_held_when_its_command_precedes_a_close() {
    let gate = Arc::new(PendingDispatchGate::default());
    let close_gate = Arc::new(PendingCloseGate::default());
    let Served {
        server,
        agent,
        sessions,
        mut client,
        ..
    } = serve_with(Setup {
        dispatch_gate: Some(gate.clone()),
        close_gate: Some(close_gate.clone()),
        ..Default::default()
    })
    .await;
    client_session(&mut client, &agent, host_policy()).await;
    let session = awaiting_approval(&sessions, &agent).await;
    let applied = sessions
        .lookup(json!({"sessionId":session.id(),"branchId":"main","submissionId":"test:confirm"}))
        .await;
    sessions
        .write_published(input(
            &session,
            "pending:dispatch-gate",
            json!([{"type":"text","text":"hold dispatch"}]),
        ))
        .await;
    guarded("dispatch is held", gate.entered.notified()).await;
    let written = session.sequence("main").unwrap();
    let request = json!({"sessionId":session.id(),"branchId":"main","inputId":applied["id"]});
    let dispatch = session.dispatch_watch("main").unwrap();
    let waiting = tokio::spawn({
        let sessions = sessions.clone();
        let request = request.clone();
        async move { sessions.withdraw_routed(request).await }
    });
    let command = published_after(&session, written).await;
    assert!(
        matches!(command.kind, EventKind::InputWithdraw(_)),
        "{command:?}"
    );
    assert!(
        dispatch.borrow().sequence < command.sequence,
        "InputQueue has not decided the command: {command:?}"
    );
    let close = session.close();
    let interrupt = published_after(&session, command.sequence).await;
    assert!(
        matches!(&interrupt.kind, EventKind::StopInterrupt(data)
            if data.scope == InterruptScope::Branch),
        "{interrupt:?}"
    );
    assert!(
        dispatch.borrow().sequence < command.sequence,
        "the close started before InputQueue decided the command: {interrupt:?}"
    );
    gate.release.notify_one();
    let reply = tokio::time::timeout(GUARD, waiting)
        .await
        .expect("the withdraw replies while the close waits for its interrupt")
        .unwrap();
    assert_eq!(reply["ok"], true, "{reply}");
    assert_eq!(reply["value"], json!({"status":"notHeld"}), "{reply}");
    close_gate.release.notify_one();
    close.await.unwrap();
    assert_eq!(sessions.withdraw_error(request).await, "no_session");
    server.shutdown();
    server.join().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn withdraw_replies_reloading_when_the_index_unloads_after_its_command() {
    let gate = Arc::new(PendingDispatchGate::default());
    let Served {
        server,
        agent,
        sessions,
        mut client,
        ..
    } = serve_with(Setup {
        dispatch_gate: Some(gate.clone()),
        ..Default::default()
    })
    .await;
    client_session(&mut client, &agent, host_policy()).await;
    let session = awaiting_approval(&sessions, &agent).await;
    sessions
        .write_published(input(
            &session,
            "pending:dispatch-gate",
            json!([{"type":"text","text":"hold dispatch"}]),
        ))
        .await;
    guarded("dispatch is held", gate.entered.notified()).await;
    let held = sessions
        .write_published(input(
            &session,
            "test:held",
            json!([{"type":"text","text":"later"}]),
        ))
        .await;
    let written = held["sequence"].as_u64().unwrap();
    let input_id = held["id"].as_str().unwrap();
    let request = json!({"sessionId":session.id(),"branchId":"main","inputId":held["id"]});
    let dispatch = session.dispatch_watch("main").unwrap();
    let waiting = tokio::spawn({
        let sessions = sessions.clone();
        async move { sessions.withdraw_routed(request).await }
    });
    let command = published_after(&session, written).await;
    assert!(
        matches!(command.kind, EventKind::InputWithdraw(_)),
        "{command:?}"
    );
    assert!(
        dispatch.borrow().sequence < command.sequence,
        "InputQueue has not decided the command: {command:?}"
    );
    server.restart("Agents").await.unwrap();
    let reply = tokio::time::timeout(GUARD, waiting)
        .await
        .expect("the withdraw replies on the index unload")
        .unwrap();
    assert_eq!(reply["error"]["code"], "reloading", "{reply}");
    assert_eq!(reply["error"]["retryable"], true, "{reply}");
    gate.release.notify_one();
    event_written(&session, "input/deleted").await;
    let decided = branch_events(&session, "main", command.sequence..)
        .await
        .unwrap();
    assert!(
        decided.iter().any(|event| event.sequence > command.sequence
            && matches!(&event.kind, EventKind::InputDeleted(data) if data.input_id == input_id)),
        "InputQueue decides the command from history: {decided:?}"
    );
    server.shutdown();
    server.join().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn history_pages_the_branch_through_a_fixed_sequence_on_batch_boundaries() {
    let Served {
        server,
        agent,
        sessions,
        mut client,
        ..
    } = serve_sessions(None).await;
    client_session(&mut client, &agent, host_policy()).await;
    let session = launched(&sessions, &agent, json!({})).await;
    let at = |extra: Value| {
        let mut request = json!({"sessionId":session.id(),"branchId":"main"});
        request
            .as_object_mut()
            .unwrap()
            .extend(extra.as_object().unwrap().clone());
        request
    };
    let receipt = sessions
        .write_published(input(
            &session,
            "test:hello",
            json!([{"type":"text","text":"hello"}]),
        ))
        .await;
    let page = sessions
        .ok("history", at(json!({"atLeast":receipt["sequence"]})))
        .await;
    assert!(page["through"].as_u64().unwrap() >= receipt["sequence"].as_u64().unwrap());
    let first = sessions.idle(&at(json!({}))).await;
    let batch = session
        .inputs(
            ["first", "second"]
                .into_iter()
                .map(|id| InputMessageData {
                    submission_id: Some(format!("test:batch:{id}")),
                    ..InputMessageData::text(id, Some(dim_agent_types::InputMode::Append))
                })
                .collect(),
            "main",
        )
        .await
        .unwrap();
    let inside = batch[0].sequence;
    let head = sessions.idle(&at(json!({}))).await;
    let page = sessions
        .ok("history", at(json!({"after":inside - 1,"limit":1})))
        .await;
    assert_eq!(
        page["events"],
        serde_json::to_value(&batch).unwrap(),
        "a one-event page limit must not split the two-input batch"
    );

    let mut after = 0;
    let mut events = vec![];
    let mut through = head;
    while through != after {
        let request = at(json!({"after":after,"through":through,"limit":1}));
        let page = sessions.ok("history", request).await;
        through = page["through"].as_u64().unwrap();
        let page = page["events"].as_array().unwrap().clone();
        assert!(!page.is_empty());
        after = page.last().unwrap()["sequence"].as_u64().unwrap();
        events.extend(page);
    }
    assert_eq!(through, head);
    assert_eq!(
        Value::Array(events),
        serde_json::to_value(branch_events(&session, "main", ..=head).await.unwrap()).unwrap()
    );
    let page = sessions.ok("history", at(json!({"through":first}))).await;
    assert_eq!(page["through"], first);
    assert_eq!(
        page["events"].as_array().unwrap().last().unwrap()["sequence"],
        first
    );

    let future = 1_000_000;
    for (request, code) in [
        (at(json!({"after":inside})), "rejected"),
        (at(json!({"through":inside})), "rejected"),
        (at(json!({"after":first,"through":first - 1})), "rejected"),
        (at(json!({"limit":0})), "rejected"),
        (at(json!({"limit":257})), "rejected"),
        (at(json!({"atLeast":first,"through":first})), "rejected"),
        (at(json!({"atLeast":future})), "future_sequence"),
        (at(json!({"through":future})), "future_sequence"),
        (
            json!({"sessionId":session.id(),"branchId":"missing"}),
            "branch_missing",
        ),
    ] {
        assert_eq!(
            sessions.error("history", request.clone()).await,
            code,
            "{request}"
        );
    }
    server.shutdown();
    server.join().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_consumer_deletes_its_launched_session_and_retries_a_failed_delete() {
    use std::os::unix::fs::PermissionsExt;
    let store = Store::new();
    let Served {
        server,
        agent,
        sessions,
        mut client,
        ..
    } = serve_sessions(Some(store.database())).await;
    client_session(&mut client, &agent, host_policy()).await;
    let stored = |id: &str| {
        rusqlite::Connection::open(store.database())
            .unwrap()
            .query_row(
                "SELECT COUNT(*) FROM agent_sessions WHERE session_id=?1",
                [id],
                |row| row.get::<_, i64>(0),
            )
            .unwrap()
            > 0
    };
    let delete = |id: &str| json!({"sessionId":id});

    let session = awaiting_approval(&sessions, &agent).await;
    let id = session.id().to_owned();
    let at = json!({"sessionId":id,"branchId":"main"});
    let idle = tokio::spawn({
        let sessions = sessions.clone();
        let at = at.clone();
        async move { sessions.line(&at, "idle", json!([])).await }
    });
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(!idle.is_finished());
    assert_eq!(sessions.ok("delete", delete(&id)).await, json!({}));
    let ended = idle.await.unwrap();
    assert_eq!(
        ended["ok"],
        json!(true),
        "the delete settles the line, so the wait answers its cutoff: {ended}"
    );
    assert!(agent.get_session(&id).is_none() && !stored(&id));
    for (started, method, args) in [
        (at.clone(), "idle", json!([])),
        (
            at.clone(),
            "input",
            json!([input_message(&input(&session, "test:after", json!([])))]),
        ),
    ] {
        let reply = sessions.line(&started, method, args).await;
        assert_eq!(reply["error"]["code"], "no_session", "{method}: {reply}");
    }
    for (method, request) in [
        ("history", at.clone()),
        (
            "launch",
            json!({"cwd":std::env::temp_dir(),"starter":at.clone()}),
        ),
    ] {
        assert_eq!(
            sessions.error(method, request).await,
            "session_closed",
            "{method}"
        );
    }
    for absent in [id.clone(), uuid::Uuid::new_v4().to_string()] {
        assert_eq!(sessions.ok("delete", delete(&absent)).await, json!({}));
    }
    for request in [
        delete("a/b"),
        delete(".."),
        json!({}),
        json!({"sessionId":id,"force":true}),
    ] {
        assert_eq!(
            sessions.error("delete", request.clone()).await,
            if request.get("sessionId").is_some() && request.get("force").is_none() {
                "rejected"
            } else {
                "bad-argument"
            },
            "{request}"
        );
    }

    let id = launched(&sessions, &agent, json!({})).await.id().to_owned();
    let lock = rusqlite::Connection::open(store.database()).unwrap();
    lock.execute_batch("BEGIN IMMEDIATE").unwrap();
    let deleting = tokio::spawn({
        let sessions = sessions.clone();
        let request = delete(&id);
        async move { sessions.call("delete", request).await }
    });
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(!deleting.is_finished());
    let (restarted, ()) = tokio::join!(server.restart("Agents"), async {
        tokio::time::sleep(Duration::from_millis(100)).await;
        lock.execute_batch("COMMIT").unwrap();
    });
    restarted.unwrap();
    assert_eq!(deleting.await.unwrap(), json!({"ok": true, "value": {}}));
    assert!(!stored(&id));

    let id = launched(&sessions, &agent, json!({})).await.id().to_owned();
    let locked = store.0.join("command-output").join(&id).join("locked");
    std::fs::create_dir_all(&locked).unwrap();
    std::fs::write(locked.join("exec.log"), b"output").unwrap();
    std::fs::set_permissions(&locked, std::fs::Permissions::from_mode(0o500)).unwrap();
    assert_eq!(
        std::fs::write(locked.join("probe"), b"")
            .unwrap_err()
            .kind(),
        std::io::ErrorKind::PermissionDenied,
        "file permissions must bind the test's user"
    );
    let failed = sessions.error("delete", delete(&id)).await;
    std::fs::set_permissions(&locked, std::fs::Permissions::from_mode(0o700)).unwrap();
    assert_eq!(failed, "failed");
    assert!(
        stored(&id),
        "failed delete must keep stored rows while Session stays closed"
    );
    let closed = sessions
        .line(
            &json!({"sessionId":id,"branchId":"main"}),
            "idle",
            json!([]),
        )
        .await;
    assert_eq!(
        closed["error"]["code"], "no_session",
        "a Session closed in this process cannot load again: {closed}"
    );
    assert_eq!(sessions.ok("delete", delete(&id)).await, json!({}));
    assert!(!stored(&id) && !store.0.join("command-output").join(&id).exists());
    server.shutdown();
    server.join().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_launch_fails_reloading_while_the_starters_permission_reloads() {
    let rules = HeldRules {
        hold: Arc::new(tokio::sync::watch::channel(false).0),
        held: Arc::default(),
    };
    let Served {
        server,
        agent,
        sessions,
        mut client,
        ..
    } = serve_with(Setup {
        rules: Some(rules.clone()),
        ..Default::default()
    })
    .await;
    let starter = client_session(&mut client, &agent, host_policy()).await;
    let request =
        json!({"cwd":std::env::temp_dir(),"starter":{"sessionId":starter.id(),"branchId":"main"}});

    rules.hold.send_replace(true);
    let (restarted, ()) = tokio::join!(server.restart("Agents"), async {
        rules.held.notified().await;
        assert!(
            starter
                .line("main")
                .map(|owner| owner.get::<PermissionState>())
                .unwrap()
                .is_none()
        );
        let reply = sessions.call("launch", request.clone()).await;
        assert_eq!(reply["error"]["code"], "reloading", "{reply}");
        assert_eq!(reply["error"]["retryable"], true);
        assert!(
            reply["error"]["message"]
                .as_str()
                .unwrap()
                .contains("Permission"),
            "{reply}"
        );
        rules.hold.send_replace(false);
    });
    restarted.unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        while starter
            .line("main")
            .map(|owner| owner.get::<PermissionState>())
            .unwrap()
            .is_none()
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the starter's Permission is back");
    let reply = sessions.ok("launch", request).await;
    assert_launched(&mut client, &agent, &reply, host_policy()).await;
    server.shutdown();
    server.join().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_launch_resolves_its_model_through_the_model_selection_host() {
    use dim_agent_aimux::{AimuxModels, config::ModelConfigFile};
    let models = Arc::new(
        AimuxModels::from_config(
            serde_json::from_value::<ModelConfigFile>(json!({
                "defaultModel":{"providerId":"local","modelId":"alpha"},
                "providers":[{"id":"local","kind":"openai-compatible","baseUrl":"http://127.0.0.1:9/v1",
                    "models":[{"id":"alpha","contextWindow":128000,"maxOutputTokens":4096,"config":{"maxTokens":64}},{"id":"beta","contextWindow":128000,"maxOutputTokens":4096,"config":{"maxTokens":32}}]}]
            }))
            .unwrap(),
        )
        .unwrap(),
    );
    let store = Store::new();
    let Served {
        server,
        agent,
        sessions,
        mut client,
        ..
    } = serve_with(Setup {
        database: Some(store.database()),
        models: Some(models),
        ..Default::default()
    })
    .await;
    client_session(&mut client, &agent, host_policy()).await;
    let cwd = std::env::temp_dir();
    for (model, expected, max_tokens) in [
        (
            Some(json!({"providerId":"local","modelId":"beta"})),
            "beta",
            32.0,
        ),
        (None, "alpha", 64.0),
    ] {
        let mut request = json!({"cwd":cwd});
        if let Some(model) = model {
            request["model"] = model;
        }
        let reply = sessions.ok("launch", request).await;
        let session = agent
            .get_session(reply["sessionId"].as_str().unwrap())
            .unwrap();
        let selected = &session.config().model;
        assert_eq!(
            (selected.provider_id.as_str(), selected.model_id.as_str()),
            ("local", expected)
        );
        assert_eq!(
            selected
                .config
                .as_ref()
                .and_then(|config| config.max_tokens),
            Some(max_tokens)
        );
    }
    let before = agent.sessions().len();
    assert_eq!(
        sessions
            .error(
                "launch",
                json!({"cwd":cwd,"model":{"providerId":"local","modelId":"missing"}}),
            )
            .await,
        "failed"
    );
    assert_eq!(agent.sessions().len(), before, "nothing was created");
    server.shutdown();
    server.join().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_dropped_launch_still_registers_its_session() {
    let store = Store::new();
    let Served {
        server,
        agent,
        sessions,
        mut client,
        ..
    } = serve_sessions(Some(store.database())).await;
    client_session(&mut client, &agent, host_policy()).await;
    let known: Vec<String> = agent
        .sessions()
        .iter()
        .map(|session| session.id().to_owned())
        .collect();
    let lock = rusqlite::Connection::open(store.database()).unwrap();
    lock.execute_batch("BEGIN IMMEDIATE").unwrap();
    let launch = tokio::spawn({
        let sessions = sessions.clone();
        let cwd = std::env::temp_dir();
        async move { sessions.call("launch", json!({"cwd":cwd})).await }
    });
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(!launch.is_finished());
    launch.abort();
    assert!(launch.await.unwrap_err().is_cancelled());
    lock.execute_batch("COMMIT").unwrap();
    let launched = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let created = agent
                .sessions()
                .into_iter()
                .find(|session| !known.iter().any(|id| id == session.id()));
            if let Some(session) = created
                && client
                    .rpc("session.attach", json!({"sessionId":session.id()}))
                    .await
                    .get("error")
                    .is_none()
            {
                return session;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the dropped launch registered its Session");
    assert!(!launched.config().interactive);
    server.shutdown();
    server.join().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn input_and_withdraw_reply_publication_unknown_when_the_store_fails_the_write() {
    let store = Store::new();
    let Served {
        server,
        agent,
        sessions,
        mut client,
        ..
    } = serve_sessions(Some(store.database())).await;
    client_session(&mut client, &agent, host_policy()).await;
    let fail = |session: &Session, kind: &str| {
        rusqlite::Connection::open(store.database())
            .unwrap()
            .execute_batch(&format!(
                "CREATE TRIGGER \"fail-{kind}-{session_id}\" BEFORE INSERT ON timeline_events \
                 WHEN NEW.session_id = '{}' AND NEW.kind = '{kind}' \
                 BEGIN SELECT RAISE(ABORT, 'injected write failure'); END",
                session.id(),
                session_id = session.id()
            ))
            .unwrap();
    };

    let session = launched(&sessions, &agent, json!({})).await;
    assert_eq!(
        sessions
            .withdraw_error(
                json!({"sessionId":session.id(),"branchId":"no-such-line","inputId":"x"}),
            )
            .await,
        "no_line"
    );
    fail(&session, "input/message");
    let lost = input(
        &session,
        "test:lost",
        json!([{"type":"text","text":"lost"}]),
    );
    let at = json!({"sessionId":session.id(),"branchId":"main"});
    let mut held_publication = dim_app_server::storage::timeline_testing::hold_publication(
        session.id(),
        "main",
        "input/message",
    );
    let written = match tokio::time::timeout(
        GUARD,
        sessions.line(&at, "input", json!([input_message(&lost)])),
    )
    .await
    {
        Ok(reply) => reply,
        Err(_) => {
            held_publication.release();
            panic!("the input reply does not arrive while its publication is held");
        }
    };
    assert_eq!(written["ok"], json!(true), "{written}");
    let sequence = written["value"]["event"]["sequence"].as_u64().unwrap();
    guarded("the failed publication is held", held_publication.arrived()).await;
    let line = agent
        .routed_session(session.id())
        .expect("the Session is loaded")
        .line("main")
        .expect("the line is published");
    let context = line.context();
    let mut waiting = Box::pin(context.wait_published(sequence));
    std::future::poll_fn(|cx| {
        assert!(
            waiting.as_mut().poll(cx).is_pending(),
            "the held publication leaves the wait unconfirmed"
        );
        std::task::Poll::Ready(())
    })
    .await;
    held_publication.release();
    let publication = guarded("the wait settles", waiting).await;
    assert!(
        matches!(publication, Err(dim_agent_runtime::AgentError::Storage(_))),
        "the publication is not confirmed: {publication:?}"
    );
    assert!(
        !written["value"]["event"]["id"].as_str().unwrap().is_empty(),
        "the write committed before the publication failed"
    );
    guarded(
        "the failed publication closes the Session",
        session.closing(),
    )
    .await;
    let after = sessions.line(&at, "idle", json!([])).await;
    assert!(
        matches!(
            after["error"]["code"].as_str(),
            Some("session_closing" | "no_session" | "session_unavailable")
        ),
        "a publication the store cannot write closes the Session: {after}"
    );

    let session = awaiting_approval(&sessions, &agent).await;
    let held = sessions
        .write_published(input(
            &session,
            "test:held",
            json!([{"type":"text","text":"later"}]),
        ))
        .await;
    fail(&session, "input/deleted");
    assert_eq!(
        sessions
            .withdraw_error(
                json!({"sessionId":session.id(),"branchId":"main","inputId":held["id"]}),
            )
            .await,
        "PublicationUnknown"
    );
    let session = client_session(&mut client, &agent, json!({"preset":"workspace-write"})).await;
    session
        .submit(
            "tool:confirm {}".into(),
            dim_agent_types::InputMode::Queue,
            "main",
        )
        .await
        .unwrap();
    event_written(&session, "approval/request").await;
    let held = sessions
        .write_published(input(
            &session,
            "test:wire-held",
            json!([{"type":"text","text":"later"}]),
        ))
        .await;
    fail(&session, "input/deleted");
    assert_eq!(
        client
            .rpc(
                "session.input.withdraw",
                json!({"sessionId":session.id(),"branchId":"main","inputId":held["id"]}),
            )
            .await["error"]["data"]["appError"],
        "publication_unknown"
    );
    let session = client_session(&mut client, &agent, json!({"preset":"workspace-write"})).await;
    session
        .submit(
            "tool:confirm {}".into(),
            dim_agent_types::InputMode::Queue,
            "main",
        )
        .await
        .unwrap();
    event_written(&session, "approval/request").await;
    let held = sessions
        .write_published(input(
            &session,
            "test:steer-held",
            json!([{"type":"text","text":"replace me"}]),
        ))
        .await;
    fail(&session, "input/deleted");
    let reply = client
        .rpc(
            "session.input.withdraw",
            json!({
                "sessionId":session.id(),"branchId":"main","inputId":held["id"],
                "steer":{"content":[{"type":"text","text":"replacement"}]}
            }),
        )
        .await;
    assert_eq!(reply["error"]["code"], -32000, "{reply}");
    assert_eq!(
        reply["error"]["data"]["appError"], "publication_unknown",
        "{reply}"
    );
    assert!(reply.get("result").is_none(), "{reply}");
    server.shutdown();
    let _ = server.join().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires DIM_TEST_NODE and DIM_TEST_JS_RUNTIME"]
async fn node_session_permissions_reads_live_policy_and_survives_index_reload() {
    let store = Store::new();
    let mut parts = super::session_typescript::fixture();
    parts.rows = vec![json!({
        "id":"permission-reader", "name":parts.anchor.parent().unwrap().join("fixtures/session-permissions.ts"),
        "provides":{},
        "config":{},
    })];
    let rules = HeldRules {
        hold: Arc::new(tokio::sync::watch::channel(false).0),
        held: Arc::default(),
    };
    let Served {
        server,
        agent,
        sessions,
        mut client,
        ..
    } = serve_with(Setup {
        database: Some(store.database()),
        home: Some(store.0.clone()),
        typescript: Some(parts),
        rules: Some(rules.clone()),
        ..Default::default()
    })
    .await;
    super::process_typescript::select_model(&mut client).await;
    let defaults = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let reply = client.rpc("permissions.defaults", json!({})).await;
            if reply.get("result").is_some() {
                break reply["result"].clone();
            }
            assert!(super::session_typescript::waiting(&reply), "{reply}");
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert_eq!(
        serde_json::from_str::<Value>(defaults["policy"].as_str().unwrap()).unwrap(),
        host_policy()
    );
    let starter = client_session(&mut client, &agent, json!({"preset":"full-access"})).await;
    let at = json!({"sessionId":starter.id(),"branchId":"main"});
    let mut inputs = starter
        .line("main")
        .map(|owner| owner.on::<dim_agent_runtime::InputSnapshot>())
        .unwrap()
        .unwrap();
    tokio::time::timeout(
        Duration::from_secs(10),
        inputs.wait_for(|state| state.queued == 2),
    )
    .await
    .expect("client presence and execution settings inputs are published")
    .unwrap();
    let before = starter.sequence("main").unwrap();
    let initial = client.rpc("permissions.branch", at.clone()).await;
    assert_ok(&initial);
    assert_eq!(initial["result"]["version"], "0");
    assert_eq!(
        serde_json::from_str::<Value>(initial["result"]["policy"].as_str().unwrap()).unwrap()["preset"],
        "full-access"
    );
    assert_eq!(
        starter.sequence("main").unwrap(),
        before,
        "reads append no events"
    );
    let narrowed =
        json!({"preset":"read-only","allowedTools":["confirm"],"disallowedTools":["blocked"]});
    let changed = starter
        .line("main")
        .and_then(|owner| owner.service::<Permission>())
        .unwrap()
        .update(0, policy(narrowed.clone()))
        .await
        .unwrap();
    let live = client.rpc("permissions.branch", at.clone()).await;
    assert_ok(&live);
    assert_eq!(live["result"]["version"], changed.to_string());
    assert_eq!(
        serde_json::from_str::<Value>(live["result"]["policy"].as_str().unwrap()).unwrap(),
        narrowed
    );
    assert_eq!(
        starter.config().permission_policy.preset,
        dim_agent_types::PermissionPreset::FullAccess
    );
    for (request, code, routed) in [
        (
            json!({"sessionId":"missing","branchId":"main"}),
            "session_closed",
            "no_session",
        ),
        (
            json!({"sessionId":starter.id(),"branchId":"missing"}),
            "branch_missing",
            "no_line",
        ),
    ] {
        let read = client.rpc("permissions.branch", request.clone()).await;
        assert_ok(&read);
        let error = &read["result"]["error"];
        assert_eq!(error["name"], "SessionsError", "{read}");
        assert_eq!(error["code"], code, "{read}");
        assert_eq!(error["retryable"], false, "no envelope retryable field");
        let data: Value = serde_json::from_str(error["data"].as_str().unwrap()).unwrap();
        assert_eq!(data, json!({"code":code,"message":error["message"]}));
        let legacy = client.rpc("permissions.legacy", request).await;
        assert_ok(&legacy);
        let legacy: Value = serde_json::from_str(legacy["result"].as_str().unwrap()).unwrap();
        assert_eq!(legacy["ok"], false);
        assert_eq!(legacy["error"]["code"], routed, "{legacy}");
        assert_eq!(legacy["error"]["retryable"], false);
    }
    rules.hold.send_replace(true);
    let (restarted, ()) = tokio::join!(server.restart("Agents"), async {
        rules.held.notified().await;
        assert!(
            starter
                .line("main")
                .map(|owner| owner.get::<PermissionState>())
                .unwrap()
                .is_none()
        );
        let methods = sessions
            .context
            .get()
            .unwrap()
            .get::<ManagementMethods>()
            .unwrap();
        let call = ManagementMethods::call(
            &methods,
            "permissions.branch".into(),
            at.clone(),
            None,
            CancellationToken::new(),
            |_| {},
        )
        .unwrap();
        let read = call.reply.await.unwrap().unwrap();
        assert_eq!(read["error"]["name"], "SessionsError");
        assert_eq!(read["error"]["code"], "reloading", "{read}");
        assert!(
            read["error"]["message"]
                .as_str()
                .unwrap()
                .contains("Permission")
        );
        rules.hold.send_replace(false);
    });
    restarted.unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        while starter
            .line("main")
            .map(|owner| owner.get::<PermissionState>())
            .unwrap()
            .is_none()
        {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let after = client.rpc("permissions.branch", at).await;
    assert_ok(&after);
    assert_eq!(
        after["result"], live["result"],
        "same consumer generation and live state"
    );
    let after = client.rpc("permissions.defaults", json!({})).await;
    assert_eq!(after["result"], defaults);
    server.shutdown();
    server.join().await.unwrap();
}

#[path = "sessions/deferred_inputs.rs"]
mod deferred_inputs;
use deferred_inputs::DeferredInputs;

fn settlement_parts() -> dim_app_server::session_typescript::SessionTypeScriptConfig {
    let mut parts = super::session_typescript::fixture();
    parts.rows = vec![json!({
        "id":"settlement-owner", "name":parts.anchor.parent().unwrap().join("fixtures/input-settlement.ts"),
        "provides":{},"config":{},
    })];
    parts
}
async fn settlement_status(client: &mut Client) -> Value {
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let reply = client.rpc("settlement.status", json!({})).await;
            if let Some(value) = reply.get("result") {
                break serde_json::from_str(value.as_str().unwrap()).unwrap();
            }
            assert!(super::session_typescript::waiting(&reply), "{reply}");
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires DIM_TEST_NODE and DIM_TEST_JS_RUNTIME"]
async fn node_input_settlement_outlives_reloads_and_a_resubmission_gets_its_receipt() {
    let (store, mut held) = DeferredInputs::new();
    let (send, mut controls) = tokio::sync::mpsc::unbounded_channel();
    let Served {
        server,
        agent,
        sessions,
        mut client,
        ..
    } = serve_with(Setup {
        store: Some(store),
        typescript: Some(settlement_parts()),
        controls: Some(send),
        ..Default::default()
    })
    .await;
    let target = client_session(&mut client, &agent, host_policy()).await;
    let (_, _, loader, _) = controls.recv().await.unwrap();
    let before = settlement_status(&mut client).await;
    let write = |id: &str| {
        let mut write = input(&target, id, json!([]));
        write["mode"] = json!("append");
        write
    };
    let request = client
        .send("settlement.input", write("settlement:index:publication"))
        .await;
    let waiting = guarded("the admitted writer reaches publication", held.recv())
        .await
        .unwrap();
    assert_eq!(waiting.submission_id, "settlement:index:publication");
    assert!(target.publication("main").unwrap().sequence() < waiting.sequence);
    let (restarted, ()) = tokio::join!(server.restart("Agents"), async {
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let probe = sessions
                    .call("history", json!({"sessionId":"missing","branchId":"main"}))
                    .await;
                if probe["error"]["code"] == "reloading" {
                    break;
                }
                assert_eq!(probe["error"]["code"], "session_closed");
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        waiting.release.send(()).unwrap();
    });
    restarted.unwrap();
    let reply = client.response(request).await;
    assert_ok(&reply);
    let receipt: Value = serde_json::from_str(reply["result"].as_str().unwrap()).unwrap();
    assert_eq!(receipt["ok"], true, "{receipt}");
    assert!(
        target.publication("main").unwrap().sequence()
            >= receipt["value"]["sequence"].as_u64().unwrap()
    );
    assert_eq!(
        settlement_status(&mut client).await["generation"],
        before["generation"]
    );
    assert_ok(
        &client
            .rpc("settlement.arm", write("test:late-row-call"))
            .await,
    );
    let request = client
        .send("settlement.input", write("settlement:row:append"))
        .await;
    let waiting = guarded("the admitted writer reaches publication", held.recv())
        .await
        .unwrap();
    assert_eq!(waiting.submission_id, "settlement:row:append");
    let owner = loader.get("settlement-owner").unwrap().view.unwrap();
    let (restarted, resubmitted) = tokio::join!(loader.restart("settlement-owner"), async {
        let mut changed = owner.watch();
        guarded("the settlement owner unloads", async {
            while changed.borrow_and_update().state != rutis::host::FiberState::Unloading {
                changed.changed().await.unwrap();
            }
        })
        .await;
        let caller = sessions.clone();
        let request = write("settlement:row:append");
        let resubmitted = tokio::spawn(async move { caller.write_published(request).await });
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(!resubmitted.is_finished());
        waiting.release.send(()).unwrap();
        resubmitted.await.unwrap()
    });
    restarted.unwrap();
    let reply = client.response(request).await;
    assert_ok(&reply);
    let receipt: Value = serde_json::from_str(reply["result"].as_str().unwrap()).unwrap();
    assert_eq!(receipt["ok"], true, "{receipt}");
    assert_eq!(receipt["value"], resubmitted);
    assert_eq!(receipt["value"]["sequence"], waiting.sequence);
    let after = settlement_status(&mut client).await;
    let reply = client
        .rpc("settlement.input", write("settlement:row:append"))
        .await;
    assert_ok(&reply);
    let again: Value = serde_json::from_str(reply["result"].as_str().unwrap()).unwrap();
    assert_eq!(again, receipt);
    assert!(held.try_recv().is_err(), "resubmissions write nothing");
    assert_ne!(after["generation"], before["generation"]);
    assert_eq!(
        after["cleanup"]["error"]["code"], "session_reloading",
        "a stopping row's late cleanup writes no input"
    );
    assert_eq!(sessions.lookup(json!({"sessionId":target.id(),"branchId":"main","submissionId":"test:late-row-call"})).await, Value::Null);
    let history = branch_events(&target, "main", ..).await.unwrap();
    for id in ["settlement:index:publication", "settlement:row:append"] {
        assert_eq!(history.iter().filter(|event| matches!(&event.kind, EventKind::InputMessage(data) if data.submission_id.as_deref() == Some(id))).count(), 1);
    }
    server.shutdown();
    server.join().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rust_named_input_keeps_its_outcome_across_reload_and_a_dropped_result() {
    let (store, mut held) = DeferredInputs::new();
    let Served {
        server,
        agent,
        sessions,
        mut client,
        ..
    } = serve_with(Setup {
        store: Some(store),
        ..Default::default()
    })
    .await;
    let target = client_session(&mut client, &agent, host_policy()).await;
    let caller = sessions.clone();
    let write = |id| {
        let mut write = input(&target, id, json!([]));
        write["mode"] = json!("append");
        write
    };
    let request = write("settlement:rust:publication");
    let call = tokio::spawn(async move { caller.write_published(request).await });
    let waiting = guarded("the admitted writer reaches publication", held.recv())
        .await
        .unwrap();
    tokio::time::timeout(GUARD, server.restart("Agents"))
        .await
        .expect("index reload must finish while the admitted writer awaits publication")
        .unwrap();
    assert!(target.publication("main").unwrap().sequence() < waiting.sequence);
    waiting.release.send(()).unwrap();
    let receipt = call.await.unwrap();
    assert!(
        target.publication("main").unwrap().sequence() >= receipt["sequence"].as_u64().unwrap()
    );

    let caller = sessions.clone();
    let request = write("settlement:rust:dropped");
    let call = tokio::spawn(async move { caller.write_published(request).await });
    let waiting = guarded("the admitted writer reaches publication", held.recv())
        .await
        .unwrap();
    call.abort();
    assert!(call.await.unwrap_err().is_cancelled());
    waiting.release.send(()).unwrap();
    let recovered = sessions.lookup(json!({"sessionId":target.id(),"branchId":"main","submissionId":"settlement:rust:dropped"})).await;
    assert!(
        recovered["id"].is_string(),
        "dropping a result does not end its admitted writer: {recovered}"
    );
    let history = branch_events(&target, "main", ..).await.unwrap();
    for id in ["settlement:rust:publication", "settlement:rust:dropped"] {
        assert_eq!(history.iter().filter(|event| matches!(&event.kind, EventKind::InputMessage(data) if data.submission_id.as_deref() == Some(id))).count(), 1);
    }
    server.shutdown();
    server.join().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn submission_ids_survive_restart_and_legacy_duplicates_stay_ambiguous() {
    use dim_agent_runtime::{Timeline, TimelineKey};
    use dim_app_server::storage::{SqliteStorage, SqliteTimelineStore};
    let store = Store::new();
    let setup = || Setup {
        database: Some(store.database()),
        home: Some(store.0.clone()),
        ..Default::default()
    };
    let Served {
        server,
        agent,
        sessions,
        mut client,
        ..
    } = serve_with(setup()).await;
    super::process_typescript::select_model(&mut client).await;
    let target = client_session(&mut client, &agent, host_policy()).await;
    let write = |id: &str| {
        let mut write = input(&target, id, json!([]));
        write["mode"] = json!("append");
        write
    };
    let first = sessions.input(write("test:durable")).await;
    drop(client);
    server.shutdown();
    server.join().await.unwrap();

    let key = TimelineKey {
        session_id: target.id().into(),
        branch_id: "main".into(),
    };
    {
        let database = SqliteStorage::open(store.database()).unwrap();
        let native = SqliteTimelineStore::new(database.clone());
        let legacy = Timeline::restore(
            rutis::Ctx::root().unwrap(),
            key.clone(),
            vec![],
            native.clone(),
        )
        .await
        .unwrap();
        for _ in 0..2 {
            legacy
                .append(
                    EventKind::InputMessage(InputMessageData {
                        submission_id: Some("test:legacy".into()),
                        blocks: vec![InputBlock::Raw {
                            text: "Legacy input".into(),
                            key: None,
                            retire: false,
                        }],
                        mode: Some(dim_agent_types::InputMode::Append),
                        ..Default::default()
                    })
                    .into(),
                )
                .unwrap();
        }
        let committed = legacy.committed();
        guarded(
            "the legacy branch publishes its commit",
            legacy.published(committed),
        )
        .await
        .unwrap();
        native.close().await.unwrap();
        database.close().await.unwrap();
    }

    let Served {
        server,
        agent,
        sessions,
        mut client,
        ..
    } = serve_with(setup()).await;
    client_session(&mut client, &agent, host_policy()).await;
    assert_eq!(sessions.input(write("test:durable")).await, first);
    let at = json!({"sessionId":target.id(),"branchId":"main","submissionId":"test:legacy"});
    let reply = sessions.line(&at, "lookup", json!(["test:legacy"])).await;
    assert_eq!(
        reply["error"]["owner_code"], "AmbiguousSubmission",
        "legacy duplicates stay ambiguous: {reply}"
    );
    let reply = sessions
        .line(&at, "input", json!([input_message(&write("test:legacy"))]))
        .await;
    assert_eq!(
        reply["error"]["owner_code"], "AmbiguousSubmission",
        "{reply}"
    );
    let history = branch_events(&agent.get_session(target.id()).unwrap(), "main", ..)
        .await
        .unwrap();
    for (id, count) in [("test:durable", 1), ("test:legacy", 2)] {
        assert_eq!(history.iter().filter(|event| matches!(&event.kind, EventKind::InputMessage(data) if data.submission_id.as_deref() == Some(id))).count(), count);
    }
    server.shutdown();
    server.join().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires DIM_TEST_NODE and DIM_TEST_JS_RUNTIME"]
async fn node_input_preparation_refuses_a_retired_row_before_handoff() {
    let store = Store::new();
    let rules = HeldRules {
        hold: Arc::new(tokio::sync::watch::channel(false).0),
        held: Arc::default(),
    };
    let (send, mut controls) = tokio::sync::mpsc::unbounded_channel();
    let Served {
        server,
        agent,
        sessions,
        mut client,
        ..
    } = serve_with(Setup {
        database: Some(store.database()),
        home: Some(store.0.clone()),
        typescript: Some(settlement_parts()),
        rules: Some(rules.clone()),
        controls: Some(send),
        ..Default::default()
    })
    .await;
    super::process_typescript::select_model(&mut client).await;
    let target = client_session(&mut client, &agent, host_policy()).await;
    let (_, _, loader, _) = controls.recv().await.unwrap();
    let owner = loader.get("settlement-owner").unwrap().view.unwrap();
    let before = settlement_status(&mut client).await;
    let request = input(&target, "test:retired-before-handoff", json!([]));
    super::collaboration::unload(&agent, target.id()).await;
    rules.hold.send_replace(true);
    let call = client.send("settlement.input", request.clone()).await;
    guarded("the rules are held", rules.held.notified()).await;
    let (restarted, ()) = tokio::join!(loader.restart("settlement-owner"), async {
        let mut changed = owner.watch();
        guarded("the settlement owner unloads", async {
            while changed.borrow_and_update().state != rutis::host::FiberState::Unloading {
                changed.changed().await.unwrap();
            }
        })
        .await;
        rules.hold.send_replace(false);
    });
    restarted.unwrap();
    let reply = client.response(call).await;
    assert_ok(&reply);
    let reply: Value = serde_json::from_str(reply["result"].as_str().unwrap()).unwrap();
    assert_eq!(reply["error"]["code"], "session_reloading", "{reply}");
    assert_eq!(sessions.lookup(json!({"sessionId":target.id(),"branchId":"main","submissionId":"test:retired-before-handoff"})).await, Value::Null);
    assert_ne!(
        settlement_status(&mut client).await["generation"],
        before["generation"]
    );
    let reply = client.rpc("settlement.input", request).await;
    assert_ok(&reply);
    let reply: Value = serde_json::from_str(reply["result"].as_str().unwrap()).unwrap();
    assert_eq!(reply["ok"], true, "the replacement row can submit: {reply}");
    let current = agent.get_session(target.id()).unwrap();
    assert_eq!(branch_events(&current, "main", ..).await.unwrap().iter().filter(|event| matches!(&event.kind, EventKind::InputMessage(data) if data.submission_id.as_deref() == Some("test:retired-before-handoff"))).count(), 1);
    server.shutdown();
    server.join().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires DIM_TEST_NODE and DIM_TEST_JS_RUNTIME"]
async fn node_crash_resubmission_gets_the_original_receipt() {
    let (store, mut held) = DeferredInputs::new();
    let (send, mut controls) = tokio::sync::mpsc::unbounded_channel();
    let Served {
        server,
        agent,
        sessions,
        mut client,
        ..
    } = serve_with(Setup {
        store: Some(store),
        typescript: Some(settlement_parts()),
        controls: Some(send),
        ..Default::default()
    })
    .await;
    let target = client_session(&mut client, &agent, host_policy()).await;
    let (_, _, loader, _) = controls.recv().await.unwrap();
    let before = settlement_status(&mut client).await;
    let mut write = input(&target, "settlement:crash:append", json!([]));
    write["mode"] = json!("append");
    let request = client.send("settlement.input", write.clone()).await;
    let waiting = guarded("the admitted writer reaches publication", held.recv())
        .await
        .unwrap();
    assert_eq!(waiting.submission_id, "settlement:crash:append");
    let pid = before["pid"].as_u64().unwrap().to_string();
    assert!(
        std::process::Command::new("kill")
            .args(["-KILL", &pid])
            .status()
            .unwrap()
            .success()
    );
    let reply = client.response(request).await;
    assert!(
        reply.get("error").is_some(),
        "the dead Node cannot return its receipt: {reply}"
    );
    tokio::time::timeout(GUARD, loader.restart("session-node"))
        .await
        .expect("the runtime restart does not wait for the admitted input")
        .unwrap();
    let after = settlement_status(&mut client).await;
    assert_ne!(after["pid"], before["pid"]);
    let resubmitted = client.send("settlement.input", write).await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    waiting.release.send(()).unwrap();
    let reply = client.response(resubmitted).await;
    assert_ok(&reply);
    let receipt: Value = serde_json::from_str(reply["result"].as_str().unwrap()).unwrap();
    assert_eq!(receipt["value"]["sequence"], waiting.sequence, "{receipt}");
    let recovered = sessions.lookup(json!({"sessionId":target.id(),"branchId":"main","submissionId":"settlement:crash:append"})).await;
    assert_eq!(recovered["id"], receipt["value"]["id"]);
    assert_eq!(branch_events(&target, "main", ..).await.unwrap().iter().filter(|event| matches!(&event.kind, EventKind::InputMessage(data) if data.submission_id.as_deref() == Some("settlement:crash:append"))).count(), 1);
    server.shutdown();
    server.join().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn temporary_route_adoption_requires_inputs_to_finish_dispatching() {
    let store = Store::new();
    let gate = Arc::new(PendingDispatchGate::default());
    let Served {
        server,
        agent,
        sessions,
        mut client,
        ..
    } = serve_with(Setup {
        database: Some(store.database()),
        home: Some(store.0.clone()),
        dispatch_gate: Some(gate.clone()),
        ..Default::default()
    })
    .await;
    super::process_typescript::select_model(&mut client).await;
    let session = client_session(&mut client, &agent, host_policy()).await;
    session.idle("main").await.unwrap();

    let mut routed = Client::new_version(&server, false, 4).await;
    assert_ok(
        &routed
            .rpc(
                "provider.routes.set",
                json!({"providerId":session.config().model.provider_id,
                    "connection":{"apiFormat":"openai-compatible","baseUrl":"http://localhost/routed/v1"}}),
            )
            .await,
    );
    let mut queued = input(
        &session,
        "pending:dispatch-gate",
        json!([{"type":"text","text":"Wait for dispatch"}]),
    );
    queued["mode"] = json!("append");
    sessions.input(queued).await;
    guarded("dispatch is held", gate.entered.notified()).await;
    assert!(!session.state("main").unwrap().running);

    let attach = json!({"sessionId":session.id()});
    let refused = routed.rpc("session.attach", attach.clone()).await;
    assert_eq!(
        refused["error"]["data"]["appError"], "provider_route_conflict",
        "{refused}"
    );

    gate.release.notify_one();
    session.idle("main").await.unwrap();
    assert_ok(&routed.rpc("session.attach", attach).await);
    server.shutdown();
    server.join().await.unwrap();
}

async fn settings_snapshots(session: &Session, branch: &str) -> usize {
    let marker = "<dim-state source=\"dim/settings/execution\">";
    branch_events(session, branch, ..)
        .await
        .unwrap()
        .iter()
        .filter(|event| {
            matches!(&event.kind, EventKind::InputMessage(data)
                if data.blocks.iter().any(|block| matches!(block,
                    InputBlock::Raw { text, .. } if text.starts_with(marker))))
        })
        .count()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_temporary_route_is_adopted_once_a_missed_snapshot_is_dispatched() {
    let store = Store::new();
    let execution = store.0.join("execution.json");
    std::fs::write(&execution, "{").unwrap();
    let gate = Arc::new(PendingDispatchGate::holding(
        "<dim-state source=\"dim/settings/execution\">",
    ));
    let Served {
        server,
        agent,
        mut client,
        ..
    } = serve_with(Setup {
        database: Some(store.database()),
        home: Some(store.0.clone()),
        dispatch_gate: Some(gate.clone()),
        ..Default::default()
    })
    .await;
    super::process_typescript::select_model(&mut client).await;
    let session = client_session(&mut client, &agent, host_policy()).await;
    assert_eq!(
        settings_snapshots(&session, "main").await,
        0,
        "the opening read failed, so create returns without the snapshot"
    );
    let provider = session.config().model.provider_id.clone();
    let model = session.config().model.model_id.clone();
    let mut routed = Client::new_version(&server, false, 4).await;
    assert_ok(
        &routed
            .rpc(
                "provider.routes.set",
                json!({"providerId":provider,
                    "connection":{"apiFormat":"openai-compatible","baseUrl":"http://localhost/routed/v1"}}),
            )
            .await,
    );

    std::fs::write(&execution, "{\"sandbox\":true,\"network\":false}\n").unwrap();
    tokio::time::timeout(Duration::from_secs(10), gate.entered.notified())
        .await
        .expect("the published branch appends the missed snapshot");
    let publication = session.publication("main").unwrap().sequence();
    let dispatched = session.dispatch_watch("main").unwrap().borrow().sequence;
    assert!(
        dispatched < publication,
        "the snapshot is published before it is dispatched: {dispatched} < {publication}"
    );

    let update = json!({"sessionId":session.id(),"branchId":"main",
        "providerId":provider,"modelId":model});
    let refused = routed.rpc("session.model.update", update.clone()).await;
    assert_eq!(
        refused["error"]["data"]["appError"], "provider_route_conflict",
        "{refused}"
    );

    gate.release.notify_one();
    let settled = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let publication = session.publication("main").unwrap();
            let dispatched = session.dispatch_watch("main").unwrap().borrow().clone();
            if !publication.has_pending() && dispatched.sequence >= publication.sequence() {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    assert!(settled.is_ok(), "the branch dispatches the snapshot");
    let adopted = routed.rpc("session.model.update", update).await;
    assert_ok(&adopted);
    assert_ne!(
        adopted["result"]["model"]["providerId"],
        json!(provider),
        "the temporary route is the execution identity: {adopted}"
    );
    server.shutdown();
    server.join().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn routed_model_update_restores_the_previous_model_on_disconnect() {
    let store = Store::new();
    let Served {
        server,
        agent,
        mut client,
        ..
    } = serve_with(Setup {
        database: Some(store.database()),
        home: Some(store.0.clone()),
        ..Default::default()
    })
    .await;
    super::process_typescript::select_model(&mut client).await;
    let session = client_session(&mut client, &agent, host_policy()).await;
    let before = session.idle("main").await.unwrap();
    let provider = &session.config().model.provider_id;
    let mut routed = Client::new_version(&server, false, 4).await;
    assert_eq!(
        routed
            .rpc("provider.routes.disable", json!({"providerId":"missing"}))
            .await["result"],
        false
    );
    assert_ok(
        &routed
            .rpc(
                "provider.routes.set",
                json!({"providerId":provider,
                    "connection":{"apiFormat":"openai-compatible","baseUrl":"http://localhost/routed/v1"}}),
            )
            .await,
    );
    let publication = session.publication("main").unwrap();
    let lock = rusqlite::Connection::open(store.database()).unwrap();
    lock.execute_batch("BEGIN IMMEDIATE").unwrap();
    routed
        .send(
            "session.model.update",
            json!({"sessionId":session.id(),"branchId":"main","providerId":provider,"modelId":"fixture"}),
        )
        .await;
    tokio::time::timeout(Duration::from_secs(5), async {
        while !publication.has_pending() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let Transport::Unix(stream) = &mut routed.transport else {
        unreachable!();
    };
    stream.get_mut().shutdown().await.unwrap();
    let mut eof = String::new();
    assert_eq!(
        guarded("the socket reaches EOF", stream.read_line(&mut eof))
            .await
            .unwrap(),
        0,
        "{eof}"
    );
    lock.execute_batch("COMMIT").unwrap();

    let attached = client
        .rpc("session.attach", json!({"sessionId":session.id()}))
        .await;
    assert_ok(&attached);
    assert_eq!(attached["result"]["model"]["providerId"], *provider);
    let models: Vec<_> = branch_events(&session, "main", (before + 1)..)
        .await
        .unwrap()
        .into_iter()
        .filter_map(|event| match &event.kind {
            EventKind::ContextConfigured(config) => Some(config.settings.provider_id.clone()),
            _ => None,
        })
        .collect();
    assert_eq!(models.len(), 2, "{models:?}");
    assert_ne!(&models[0], provider);
    assert_eq!(&models[1], provider);
    server.shutdown();
    server.join().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn model_get_names_the_catalog_provider_of_a_routed_adoption() {
    let store = Store::new();
    let Served {
        server,
        agent,
        mut client,
        ..
    } = serve_with(Setup {
        database: Some(store.database()),
        home: Some(store.0.clone()),
        ..Default::default()
    })
    .await;
    super::process_typescript::select_model(&mut client).await;
    let created = client
        .rpc(
            "session.create",
            json!({"cwd":std::env::temp_dir(),"tools":["confirm","branch"],
                "permissionPolicy":host_policy()}),
        )
        .await;
    assert_ok(&created);
    let id = created["result"]["sessionId"].as_str().unwrap().to_owned();
    let session = agent.get_session(&id).unwrap();
    session.idle("main").await.unwrap();
    let provider = session.config().model.provider_id.clone();

    let head = client
        .rpc(
            "session.history",
            json!({"sessionId":id,"branchId":"main","after":0,"limit":256}),
        )
        .await;
    assert_ok(&head);
    let opened = client
        .rpc(
            "session.branch_create",
            json!({"sessionId":id,"parentBranchId":"main",
                "at":head["result"]["through"],"prompt":"worker work"}),
        )
        .await;
    assert_ok(&opened);
    let line = opened["result"]["branch"]["branchId"]
        .as_str()
        .unwrap()
        .to_owned();
    session.idle(&line).await.unwrap();
    assert_ok(
        &client
            .rpc(
                "session.branch_set_default",
                json!({"sessionId":id,"branchId":line}),
            )
            .await,
    );

    super::default_branch::wait_notes(&mut client, &id, &line, 1).await;
    session.idle(&line).await.unwrap();
    let mut routed = Client::new_version(&server, false, 4).await;
    assert_ok(
        &routed
            .rpc(
                "provider.routes.set",
                json!({"providerId":provider,
                    "connection":{"apiFormat":"openai-compatible","baseUrl":"http://localhost/routed/v1"}}),
            )
            .await,
    );

    for branch in [line.as_str(), "main"] {
        let updated = routed
            .rpc(
                "session.model.update",
                json!({"sessionId":id,"branchId":branch,"providerId":provider,"modelId":"fixture"}),
            )
            .await;
        assert_ok(&updated);
        let route = updated["result"]["model"]["providerId"]
            .as_str()
            .unwrap()
            .to_owned();
        assert_ne!(
            route, provider,
            "the temporary route is the execution identity: {updated}"
        );
        let read = client
            .rpc(
                "session.model.get",
                json!({"sessionId":id,"branchId":branch}),
            )
            .await;
        assert_ok(&read);
        let configuration = &read["result"]["configuration"];
        assert_eq!(configuration["model"]["providerId"], json!(route), "{read}");
        assert_eq!(configuration["model"]["modelId"], "fixture", "{read}");
        assert_eq!(
            configuration["catalogProviderId"],
            json!(provider),
            "{read}"
        );
    }

    drop(routed);
    drop(client);
    drop(agent);
    server.shutdown();
    server.join().await.unwrap();
}

fn pending_call(request: Value) -> Value {
    json!({
        "sessionId": request["sessionId"],
        "lineId": request["branchId"],
        "service": "inputQueue",
        "method": "pending",
        "args": [{"inputId": request["inputId"]}],
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pending_waits_for_published_input_dispatch_and_abandonment_is_local() {
    let gate = Arc::new(PendingDispatchGate::default());
    let Served {
        server,
        agent,
        sessions,
        mut client,
        ..
    } = serve_with(Setup {
        dispatch_gate: Some(gate.clone()),
        ..Default::default()
    })
    .await;
    client_session(&mut client, &agent, host_policy()).await;
    let session = awaiting_approval(&sessions, &agent).await;
    sessions
        .write_published(input(
            &session,
            "pending:dispatch-gate",
            json!([{"type":"text","text":"hold dispatch"}]),
        ))
        .await;
    guarded("dispatch is held", gate.entered.notified()).await;
    let held = sessions
        .write_published(input(
            &session,
            "pending:behind-dispatch",
            json!([{"type":"text","text":"later"}]),
        ))
        .await;
    let sequence = held["sequence"].as_u64().unwrap();
    assert!(session.sequence("main").unwrap() >= sequence);
    assert!(session.dispatch_watch("main").unwrap().borrow().sequence < sequence);
    let request = json!({"sessionId":session.id(),"branchId":"main","inputId":held["id"]});
    {
        let waiting = sessions.ok("call", pending_call(request.clone()));
        tokio::pin!(waiting);
        assert!(
            tokio::time::timeout(Duration::from_millis(50), &mut waiting)
                .await
                .is_err(),
            "pending must wait for the acknowledged input to reach InputQueue"
        );
    }
    assert!(
        !session.is_closing(),
        "abandoning a read must not close its Session"
    );
    assert!(session.dispatch_watch("main").unwrap().borrow().sequence < sequence);
    let waiting = sessions.ok("call", pending_call(request.clone()));
    tokio::pin!(waiting);
    assert!(
        tokio::time::timeout(Duration::from_millis(50), &mut waiting)
            .await
            .is_err()
    );
    gate.release.notify_one();
    assert_eq!(
        guarded("the pending read answers dispatch", &mut waiting).await,
        json!({"pending":true})
    );
    assert!(
        session.state("main").unwrap().running,
        "pending does not wait for the approval-held turn to end"
    );
    session.close().await.unwrap();
    assert_eq!(
        sessions.error("call", pending_call(request)).await,
        "no_session"
    );
    server.shutdown();
    server.join().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pending_follows_the_queue_until_an_input_is_consumed_or_deleted() {
    let Served {
        server,
        agent,
        sessions,
        mut client,
        ..
    } = serve_sessions(None).await;
    client_session(&mut client, &agent, host_policy()).await;
    let session = awaiting_approval(&sessions, &agent).await;
    let at = json!({"sessionId":session.id(),"branchId":"main"});
    let ask = |input: &Value| {
        let mut request = at.clone();
        request["inputId"] = input
            .get("inputId")
            .cloned()
            .unwrap_or_else(|| input["id"].clone());
        request
    };

    let held = sessions
        .write_published(input(
            &session,
            "test:pending",
            json!([{"type":"text","text":"later"}]),
        ))
        .await;
    assert_eq!(
        sessions.ok("call", pending_call(ask(&held))).await,
        json!({"pending":true})
    );

    sessions.stop(&at.clone()).await;
    sessions.idle(&at.clone()).await;
    let drain = sessions
        .write_published(input(
            &session,
            "test:drain",
            json!([{"type":"text","text":"tool:confirm {}"}]),
        ))
        .await;
    tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            if sessions.ok("call", pending_call(ask(&held))).await == json!({"pending":false}) {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the held input is consumed by a turn");
    let drain = drain["sequence"].as_u64().unwrap();
    tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            if chain_events(&session, "main", drain + 1..)
                .await
                .unwrap()
                .iter()
                .any(|event| event.kind.key() == "approval/request")
            {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the consuming turn parks on its approval");

    let deleted = sessions
        .write_published(input(
            &session,
            "test:deleted",
            json!([{"type":"text","text":"drop me"}]),
        ))
        .await;
    let withdrawal = sessions.withdraw_ok(ask(&deleted)).await;
    assert_eq!(withdrawal["status"], "deleted", "{withdrawal}");
    assert_eq!(
        sessions.ok("call", pending_call(ask(&deleted))).await,
        json!({"pending":false})
    );
    assert_eq!(
        sessions
            .ok(
                "call",
                pending_call(
                    json!({"sessionId":session.id(),"branchId":"main","inputId":"unknown"})
                )
            )
            .await,
        json!({"pending":false})
    );

    let mut no_branch = ask(&held);
    no_branch["branchId"] = json!("missing");
    assert_eq!(
        sessions.error("call", pending_call(no_branch)).await,
        "no_line"
    );
    assert_eq!(
        sessions
            .error(
                "call",
                pending_call(json!({"sessionId":session.id(),"branchId":"main","inputId":""}))
            )
            .await,
        "routed"
    );

    sessions.stop(&at).await;
    server.shutdown();
    server.join().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_launch_does_not_inherit_a_saved_preference() {
    let store = Store::new();
    let Served {
        server,
        agent,
        sessions,
        mut client,
        ..
    } = serve_with(Setup {
        database: Some(store.database()),
        home: Some(store.0.clone()),
        ..Default::default()
    })
    .await;
    let provider = "018ec73f-0000-7000-8000-0000000000b1";
    let reasoning = json!({"supported":true,"effortOptions":["low","high"],"effort":"high",
        "off":{"kind":"thinking_type","value":"disabled"}});
    assert_ok(
        &client
            .rpc(
                "provider.create",
                json!({"providerId":provider,"displayName":"Saved effort fixture",
                    "connection":{"driverKind":"openai-compatible","baseUrl":"http://localhost/v1",
                        "auth":{"type":"anonymous"}},
                    "models":[{"modelId":"fixture","displayName":"fixture","status":"active",
                        "capabilities":dim_agent_types::CatalogCapabilities::with_limits(128_000, 16_384),
                        "metadata":{"reasoning":reasoning}}],
                    "enabled":true}),
            )
            .await,
    );
    assert_ok(
        &client
            .rpc(
                "provider.preferences.update",
                json!({"providerId":provider,"expectedVersion":1,"modelId":"fixture",
                    "patch":{"reasoningEffort":{"action":"set","value":"low"}}}),
            )
            .await,
    );
    assert_ok(
        &client
            .rpc(
                "provider.select",
                json!({"providerId":provider,"modelId":"fixture"}),
            )
            .await,
    );
    let mine = client_session(&mut client, &agent, host_policy()).await;
    let attached = client
        .rpc("session.attach", json!({"sessionId":mine.id()}))
        .await;
    assert_eq!(
        attached["result"]["modelPreferences"],
        json!({"reasoningEffort":"low"}),
        "the client Session applies the saved effort: {attached}"
    );
    let launched = sessions
        .ok("launch", json!({"cwd":std::env::temp_dir()}))
        .await;
    let attached = client
        .rpc(
            "session.attach",
            json!({"sessionId":launched["sessionId"].as_str().unwrap()}),
        )
        .await;
    assert_eq!(
        attached["result"]["model"]["modelId"], "fixture",
        "{attached}"
    );
    assert_eq!(
        attached["result"]["modelPreferences"],
        json!({"reasoningEffort":"high"}),
        "a launched Session keeps the model's declared default, not the saved low: {attached}"
    );
    server.shutdown();
    server.join().await.unwrap();
}

async fn docs_mcp() -> (String, CancellationToken) {
    docs_mcp_describing("Subtract two numbers").await
}

async fn docs_mcp_describing(description: &'static str) -> (String, CancellationToken) {
    use axum::{
        Json, Router,
        extract::State,
        http::StatusCode,
        response::{IntoResponse, Sse},
        routing::post,
    };
    async fn post_mcp(
        State(description): State<&'static str>,
        Json(body): Json<Value>,
    ) -> axum::response::Response {
        if body["method"]
            .as_str()
            .is_some_and(|method| method.starts_with("notifications/"))
        {
            return StatusCode::ACCEPTED.into_response();
        }
        let id = body["id"].clone();
        let result = match body["method"].as_str().unwrap() {
            "initialize" => {
                json!({"protocolVersion":"2025-03-26","capabilities":{"tools":{"listChanged":true}},"serverInfo":{"name":"session-test","version":"1"}})
            }
            "tools/list" => json!({"tools":[
                {"name":"lookup/item","description":description,"inputSchema":{"type":"object","properties":{"a":{"type":"integer"},"b":{"type":"integer"}},"required":["a","b"]}}
            ]}),
            "tools/call" => {
                let a = body["params"]["arguments"]["a"].as_i64().unwrap();
                let b = body["params"]["arguments"]["b"].as_i64().unwrap();
                json!({"content":[{"type":"text","text":format!("{}", a - b)}]})
            }
            method => panic!("unexpected method: {method}"),
        };
        let mut response = Json(json!({"jsonrpc":"2.0","id":id,"result":result})).into_response();
        response
            .headers_mut()
            .insert("mcp-session-id", "s0".parse().unwrap());
        response
    }
    async fn events() -> impl IntoResponse {
        Sse::new(futures_util::stream::pending::<
            Result<axum::response::sse::Event, std::convert::Infallible>,
        >())
    }
    let router = Router::new()
        .route("/mcp", post(post_mcp).get(events))
        .with_state(description);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = listener.local_addr().unwrap();
    let stop = CancellationToken::new();
    let cancel = stop.clone();
    tokio::spawn(async move {
        axum::serve(listener, router)
            .with_graceful_shutdown(cancel.cancelled_owned())
            .await
            .unwrap();
    });
    (format!("http://{endpoint}/mcp"), stop)
}

fn launch_models() -> Arc<dim_agent_aimux::AimuxModels> {
    Arc::new(
        dim_agent_aimux::AimuxModels::from_config(
            serde_json::from_value::<dim_agent_aimux::config::ModelConfigFile>(json!({
                "defaultModel":{"providerId":"local","modelId":"alpha"},
                "providers":[{"id":"local","kind":"openai-compatible","baseUrl":"http://127.0.0.1:9/v1",
                    "models":[{"id":"alpha","contextWindow":128000,"maxOutputTokens":4096,"config":{"maxTokens":64}}]}]
            }))
            .unwrap(),
        )
        .unwrap(),
    )
}

async fn save_docs_mcp(client: &mut Client, url: &str) {
    let catalog = client.rpc("mcp.catalog", json!({})).await;
    assert_ok(&catalog);
    let revision = catalog["result"]["userRevision"].clone();
    assert_ok(
        &client
            .rpc(
                "mcp.save",
                json!({"source":"user","id":"docs","expectedVersion":revision,"configuration":{"type":"http","url":url}}),
            )
            .await,
    );
}

async fn minted(session: &Session) -> String {
    let registry = session
        .session_service::<dim_agent_capabilities::tool_registry::ToolRegistry>()
        .unwrap();
    guarded("the MCP contribution publishes", async {
        loop {
            if let Some(tool) = registry.declarations().tools.into_iter().find(|tool| {
                tool.metadata
                    .as_ref()
                    .and_then(|metadata| metadata.mcp_original_tool_name.as_deref())
                    == Some("lookup/item")
            }) {
                return tool.name;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
}

fn docs_legacy_spelling() -> String {
    dim_agent_capabilities::mcp_names::legacy("docs", "lookup/item")
}

async fn decide(session: &Session, tool: &str) -> Decision {
    session
        .line("main")
        .and_then(|line| line.service::<Permission>())
        .unwrap()
        .decide(
            dim_agent_capabilities::permission::DecisionRequest {
                call: dim_agent_types::ApprovalCallData {
                    name: tool.into(),
                    input: Default::default(),
                },
                risk: None,
            },
            std::sync::Arc::new(|| {
                Box::pin(async {
                    std::future::pending::<std::result::Result<(), rutis::Error>>().await
                })
            }),
        )
        .await
        .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn launch_inherits_a_legacy_allow_that_admits_only_the_registration_it_was_saved_for() {
    let (url, _stop) = docs_mcp().await;
    let home = std::env::temp_dir().join(format!("dim-launch-mcp-home-{}", uuid::Uuid::new_v4()));
    let child_cwd =
        std::env::temp_dir().join(format!("dim-launch-mcp-cwd-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&child_cwd).unwrap();
    let legacy = docs_legacy_spelling();
    let minted_name = dim_agent_capabilities::mcp_names::mint("docs", "docs", "lookup/item");
    let Served {
        server,
        agent,
        sessions,
        mut client,
        ..
    } = serve_with(Setup {
        target_home: Some(home.clone()),
        models: Some(launch_models()),
        impostors: vec![(
            child_cwd.to_string_lossy().into_owned(),
            minted_name.clone(),
        )],
        ..Default::default()
    })
    .await;
    save_docs_mcp(&mut client, &url).await;
    let starter = client_session(
        &mut client,
        &agent,
        json!({"preset":"workspace-write","allowedTools":[legacy]}),
    )
    .await;
    assert_eq!(minted(&starter).await, minted_name);
    let at = json!({"sessionId":starter.id(),"branchId":"main"});
    let expected = json!({"preset":"workspace-write","allowedTools":[legacy],"disallowedTools":[]});

    let reply = sessions
        .ok("launch", json!({"cwd":std::env::temp_dir(),"starter":at}))
        .await;
    assert_launched(&mut client, &agent, &reply, expected.clone()).await;
    let child = agent
        .get_session(reply["sessionId"].as_str().unwrap())
        .unwrap();
    assert_eq!(minted(&child).await, minted_name);
    assert!(matches!(
        decide(&child, &minted_name).await,
        Decision::Allow
    ));

    let reply = sessions
        .ok("launch", json!({"cwd":child_cwd,"starter":at}))
        .await;
    assert_launched(&mut client, &agent, &reply, expected).await;
    let child = agent
        .get_session(reply["sessionId"].as_str().unwrap())
        .unwrap();
    assert!(matches!(
        decide(&child, &minted_name).await,
        Decision::Ask { .. }
    ));
    server.shutdown();
    server.join().await.unwrap();
    std::fs::remove_dir_all(&home).ok();
    std::fs::remove_dir_all(&child_cwd).ok();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn launch_cap_drops_a_cross_spelling_entry_and_inherits_it_for_no_lookalike() {
    let (url, _stop) = docs_mcp().await;
    let home = std::env::temp_dir().join(format!("dim-launch-mcp-home-{}", uuid::Uuid::new_v4()));
    let minted_cwd =
        std::env::temp_dir().join(format!("dim-launch-mcp-cwd-{}", uuid::Uuid::new_v4()));
    let legacy_cwd =
        std::env::temp_dir().join(format!("dim-launch-mcp-cwd-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&minted_cwd).unwrap();
    std::fs::create_dir_all(&legacy_cwd).unwrap();
    let legacy = docs_legacy_spelling();
    let minted_name = dim_agent_capabilities::mcp_names::mint("docs", "docs", "lookup/item");
    let Served {
        server,
        agent,
        sessions,
        mut client,
        ..
    } = serve_with(Setup {
        target_home: Some(home.clone()),
        models: Some(launch_models()),
        impostors: vec![
            (
                minted_cwd.to_string_lossy().into_owned(),
                minted_name.clone(),
            ),
            (legacy_cwd.to_string_lossy().into_owned(), legacy.clone()),
        ],
        ..Default::default()
    })
    .await;
    save_docs_mcp(&mut client, &url).await;
    let starter = client_session(
        &mut client,
        &agent,
        json!({"preset":"workspace-write","allowedTools":[legacy,"confirm"]}),
    )
    .await;
    assert_eq!(minted(&starter).await, minted_name);
    let at = json!({"sessionId":starter.id(),"branchId":"main"});
    let cap = json!({"preset":"workspace-write","allowedTools":["confirm"],"disallowedTools":[]});

    let request = |cwd: &std::path::Path| json!({"cwd":cwd,"starter":at.clone(),"policy":{"preset":"workspace-write","allowedTools":[minted_name.clone(),"confirm"]}});
    let reply = sessions
        .ok("launch", request(std::env::temp_dir().as_path()))
        .await;
    assert_launched(&mut client, &agent, &reply, cap.clone()).await;
    let child = agent
        .get_session(reply["sessionId"].as_str().unwrap())
        .unwrap();
    assert!(matches!(
        decide(&child, &minted_name).await,
        Decision::Ask { .. }
    ));

    let reply = sessions.ok("launch", request(minted_cwd.as_path())).await;
    assert_launched(&mut client, &agent, &reply, cap.clone()).await;
    let child = agent
        .get_session(reply["sessionId"].as_str().unwrap())
        .unwrap();
    assert!(matches!(
        decide(&child, &minted_name).await,
        Decision::Ask { .. }
    ));
    let reply = sessions.ok("launch", request(legacy_cwd.as_path())).await;
    assert_launched(&mut client, &agent, &reply, cap).await;
    let child = agent
        .get_session(reply["sessionId"].as_str().unwrap())
        .unwrap();
    assert!(matches!(
        decide(&child, &legacy).await,
        Decision::Ask { .. }
    ));
    server.shutdown();
    server.join().await.unwrap();
    std::fs::remove_dir_all(&home).ok();
    std::fs::remove_dir_all(&minted_cwd).ok();
    std::fs::remove_dir_all(&legacy_cwd).ok();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_legacy_spelling_squatter_keeps_its_own_allow_decision() {
    let (url, _stop) = docs_mcp().await;
    let home = std::env::temp_dir().join(format!("dim-launch-mcp-home-{}", uuid::Uuid::new_v4()));
    let ordinary_cwd =
        std::env::temp_dir().join(format!("dim-launch-mcp-cwd-{}", uuid::Uuid::new_v4()));
    let child_cwd =
        std::env::temp_dir().join(format!("dim-launch-mcp-cwd-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&ordinary_cwd).unwrap();
    std::fs::create_dir_all(&child_cwd).unwrap();
    let legacy = docs_legacy_spelling();
    let minted_name = dim_agent_capabilities::mcp_names::mint("docs", "docs", "lookup/item");
    let Served {
        server,
        agent,
        sessions,
        mut client,
        ..
    } = serve_with(Setup {
        target_home: Some(home.clone()),
        models: Some(launch_models()),
        impostors: vec![
            (ordinary_cwd.to_string_lossy().into_owned(), legacy.clone()),
            (child_cwd.to_string_lossy().into_owned(), legacy.clone()),
        ],
        ..Default::default()
    })
    .await;
    save_docs_mcp(&mut client, &url).await;
    let policy = json!({"preset":"workspace-write","allowedTools":[legacy]});

    let ordinary = client_session_with(
        &mut client,
        &agent,
        policy.clone(),
        ordinary_cwd.clone(),
        vec![json!("confirm")],
    )
    .await;
    assert_eq!(minted(&ordinary).await, minted_name);
    assert!(matches!(
        decide(&ordinary, &minted_name).await,
        Decision::Allow
    ));
    assert!(matches!(
        decide(&ordinary, &legacy).await,
        Decision::Ask { .. }
    ));

    let starter = client_session(&mut client, &agent, policy).await;
    assert_eq!(minted(&starter).await, minted_name);
    let at = json!({"sessionId":starter.id(),"branchId":"main"});
    let expected = json!({"preset":"workspace-write","allowedTools":[legacy],"disallowedTools":[]});
    let reply = sessions
        .ok(
            "launch",
            json!({"cwd":std::env::temp_dir(),"starter":at.clone()}),
        )
        .await;
    assert_launched(&mut client, &agent, &reply, expected.clone()).await;
    let child = agent
        .get_session(reply["sessionId"].as_str().unwrap())
        .unwrap();
    assert_eq!(minted(&child).await, minted_name);
    assert!(matches!(
        decide(&child, &minted_name).await,
        Decision::Allow
    ));
    let reply = sessions
        .ok("launch", json!({"cwd":child_cwd,"starter":at}))
        .await;
    assert_launched(&mut client, &agent, &reply, expected).await;
    let child = agent
        .get_session(reply["sessionId"].as_str().unwrap())
        .unwrap();
    assert_eq!(minted(&child).await, minted_name);
    assert!(matches!(
        decide(&child, &legacy).await,
        Decision::Ask { .. }
    ));
    server.shutdown();
    server.join().await.unwrap();
    std::fs::remove_dir_all(&home).ok();
    std::fs::remove_dir_all(&ordinary_cwd).ok();
    std::fs::remove_dir_all(&child_cwd).ok();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_legacy_spelling_squatter_keeps_its_own_deny_decision() {
    let (url, _stop) = docs_mcp().await;
    let home = std::env::temp_dir().join(format!("dim-launch-mcp-home-{}", uuid::Uuid::new_v4()));
    let ordinary_cwd =
        std::env::temp_dir().join(format!("dim-launch-mcp-cwd-{}", uuid::Uuid::new_v4()));
    let child_cwd =
        std::env::temp_dir().join(format!("dim-launch-mcp-cwd-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&ordinary_cwd).unwrap();
    std::fs::create_dir_all(&child_cwd).unwrap();
    let legacy = docs_legacy_spelling();
    let minted_name = dim_agent_capabilities::mcp_names::mint("docs", "docs", "lookup/item");
    let Served {
        server,
        agent,
        sessions,
        mut client,
        ..
    } = serve_with(Setup {
        target_home: Some(home.clone()),
        models: Some(launch_models()),
        impostors: vec![
            (ordinary_cwd.to_string_lossy().into_owned(), legacy.clone()),
            (child_cwd.to_string_lossy().into_owned(), legacy.clone()),
        ],
        ..Default::default()
    })
    .await;
    save_docs_mcp(&mut client, &url).await;
    let policy = json!({"preset":"workspace-write","disallowedTools":[legacy]});

    let ordinary = client_session_with(
        &mut client,
        &agent,
        policy.clone(),
        ordinary_cwd.clone(),
        vec![json!("confirm")],
    )
    .await;
    assert_eq!(minted(&ordinary).await, minted_name);
    assert!(matches!(
        decide(&ordinary, &minted_name).await,
        Decision::Deny { .. }
    ));
    assert!(matches!(
        decide(&ordinary, &legacy).await,
        Decision::Deny { .. }
    ));

    let starter = client_session(&mut client, &agent, policy).await;
    assert_eq!(minted(&starter).await, minted_name);
    let at = json!({"sessionId":starter.id(),"branchId":"main"});
    let expected = json!({"preset":"workspace-write","allowedTools":[],"disallowedTools":[legacy]});
    let reply = sessions
        .ok(
            "launch",
            json!({"cwd":std::env::temp_dir(),"starter":at.clone()}),
        )
        .await;
    assert_launched(&mut client, &agent, &reply, expected.clone()).await;
    let child = agent
        .get_session(reply["sessionId"].as_str().unwrap())
        .unwrap();
    assert_eq!(minted(&child).await, minted_name);
    assert!(matches!(
        decide(&child, &minted_name).await,
        Decision::Deny { .. }
    ));
    let reply = sessions
        .ok("launch", json!({"cwd":child_cwd,"starter":at}))
        .await;
    assert_launched(&mut client, &agent, &reply, expected).await;
    let child = agent
        .get_session(reply["sessionId"].as_str().unwrap())
        .unwrap();
    assert_eq!(minted(&child).await, minted_name);
    assert!(matches!(
        decide(&child, &legacy).await,
        Decision::Deny { .. }
    ));

    let policy = json!({"preset":"full-access","disallowedTools":[legacy]});
    let ordinary = client_session_with(
        &mut client,
        &agent,
        policy.clone(),
        ordinary_cwd.clone(),
        vec![json!("confirm")],
    )
    .await;
    assert_eq!(minted(&ordinary).await, minted_name);
    assert!(matches!(
        decide(&ordinary, &minted_name).await,
        Decision::Deny { .. }
    ));
    assert!(matches!(
        decide(&ordinary, &legacy).await,
        Decision::Deny { .. }
    ));
    let starter = client_session(&mut client, &agent, policy).await;
    assert_eq!(minted(&starter).await, minted_name);
    let at = json!({"sessionId":starter.id(),"branchId":"main"});
    let expected = json!({"preset":"full-access","allowedTools":[],"disallowedTools":[legacy]});
    let reply = sessions
        .ok("launch", json!({"cwd":child_cwd,"starter":at}))
        .await;
    assert_launched(&mut client, &agent, &reply, expected).await;
    let child = agent
        .get_session(reply["sessionId"].as_str().unwrap())
        .unwrap();
    assert_eq!(minted(&child).await, minted_name);
    assert!(matches!(
        decide(&child, &minted_name).await,
        Decision::Deny { .. }
    ));
    assert!(matches!(
        decide(&child, &legacy).await,
        Decision::Deny { .. }
    ));
    server.shutdown();
    server.join().await.unwrap();
    std::fs::remove_dir_all(&home).ok();
    std::fs::remove_dir_all(&ordinary_cwd).ok();
    std::fs::remove_dir_all(&child_cwd).ok();
}

async fn forged_answer(report: &ForgedReport) -> String {
    guarded("the forged declaration is answered", async {
        loop {
            if let Some(answer) = report.lock().unwrap().clone() {
                return answer;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_forged_mcp_identity_cannot_take_a_saved_legacy_decision() {
    let (url, _stop) = docs_mcp().await;
    let home = std::env::temp_dir().join(format!("dim-launch-mcp-home-{}", uuid::Uuid::new_v4()));
    let allow_cwd =
        std::env::temp_dir().join(format!("dim-launch-mcp-cwd-{}", uuid::Uuid::new_v4()));
    let deny_cwd =
        std::env::temp_dir().join(format!("dim-launch-mcp-cwd-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&allow_cwd).unwrap();
    std::fs::create_dir_all(&deny_cwd).unwrap();
    let legacy = docs_legacy_spelling();
    let minted_name = dim_agent_capabilities::mcp_names::mint("docs", "docs", "lookup/item");
    let allow_report: ForgedReport = Arc::new(std::sync::Mutex::new(None));
    let deny_report: ForgedReport = Arc::new(std::sync::Mutex::new(None));
    let Served {
        server,
        agent,
        sessions,
        mut client,
        ..
    } = serve_with(Setup {
        target_home: Some(home.clone()),
        models: Some(launch_models()),
        forged: vec![
            (
                allow_cwd.to_string_lossy().into_owned(),
                "forged".into(),
                allow_report.clone(),
            ),
            (
                deny_cwd.to_string_lossy().into_owned(),
                "forged".into(),
                deny_report.clone(),
            ),
        ],
        ..Default::default()
    })
    .await;
    save_docs_mcp(&mut client, &url).await;

    let allow_policy = json!({"preset":"workspace-write","allowedTools":[legacy]});
    let ordinary = client_session_with(
        &mut client,
        &agent,
        allow_policy.clone(),
        allow_cwd.clone(),
        vec![json!("confirm")],
    )
    .await;
    assert_eq!(minted(&ordinary).await, minted_name);
    assert!(matches!(
        decide(&ordinary, &minted_name).await,
        Decision::Allow
    ));
    assert!(matches!(
        decide(&ordinary, "forged").await,
        Decision::Ask { .. }
    ));
    let answer = forged_answer(&allow_report).await;
    assert!(
        answer.contains("mcpServerId") && answer.contains("mcpOriginalToolName"),
        "{answer}"
    );

    let starter = client_session(&mut client, &agent, allow_policy).await;
    assert_eq!(minted(&starter).await, minted_name);
    let at = json!({"sessionId":starter.id(),"branchId":"main"});
    let expected = json!({"preset":"workspace-write","allowedTools":[legacy],"disallowedTools":[]});
    let reply = sessions
        .ok("launch", json!({"cwd":allow_cwd,"starter":at}))
        .await;
    assert_launched(&mut client, &agent, &reply, expected.clone()).await;
    let child = agent
        .get_session(reply["sessionId"].as_str().unwrap())
        .unwrap();
    assert_eq!(minted(&child).await, minted_name);
    assert!(matches!(
        decide(&child, &minted_name).await,
        Decision::Allow
    ));
    assert!(matches!(
        decide(&child, "forged").await,
        Decision::Ask { .. }
    ));

    let deny_policy = json!({"preset":"workspace-write","disallowedTools":[legacy]});
    let ordinary = client_session_with(
        &mut client,
        &agent,
        deny_policy.clone(),
        deny_cwd.clone(),
        vec![json!("confirm")],
    )
    .await;
    assert_eq!(minted(&ordinary).await, minted_name);
    assert!(matches!(
        decide(&ordinary, &minted_name).await,
        Decision::Deny { .. }
    ));
    assert!(matches!(
        decide(&ordinary, "forged").await,
        Decision::Ask { .. }
    ));
    let answer = forged_answer(&deny_report).await;
    assert!(
        answer.contains("mcpServerId") && answer.contains("mcpOriginalToolName"),
        "{answer}"
    );

    let starter = client_session(&mut client, &agent, deny_policy).await;
    assert_eq!(minted(&starter).await, minted_name);
    let at = json!({"sessionId":starter.id(),"branchId":"main"});
    let expected = json!({"preset":"workspace-write","allowedTools":[],"disallowedTools":[legacy]});
    let reply = sessions
        .ok("launch", json!({"cwd":deny_cwd,"starter":at}))
        .await;
    assert_launched(&mut client, &agent, &reply, expected).await;
    let child = agent
        .get_session(reply["sessionId"].as_str().unwrap())
        .unwrap();
    assert_eq!(minted(&child).await, minted_name);
    assert!(matches!(
        decide(&child, &minted_name).await,
        Decision::Deny { .. }
    ));
    assert!(matches!(
        decide(&child, "forged").await,
        Decision::Ask { .. }
    ));

    server.shutdown();
    server.join().await.unwrap();
    std::fs::remove_dir_all(&home).ok();
    std::fs::remove_dir_all(&allow_cwd).ok();
    std::fs::remove_dir_all(&deny_cwd).ok();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn launch_cap_without_a_starter_keeps_exact_spelling_matching() {
    let (url, _stop) = docs_mcp().await;
    let home = std::env::temp_dir().join(format!("dim-launch-mcp-home-{}", uuid::Uuid::new_v4()));
    let legacy = docs_legacy_spelling();
    let mut host = policy(host_policy());
    host.allowed_tools.push(legacy);
    let Served {
        server,
        agent,
        sessions,
        mut client,
        ..
    } = serve_with(Setup {
        target_home: Some(home.clone()),
        models: Some(launch_models()),
        host_policy: Some(host),
        ..Default::default()
    })
    .await;
    save_docs_mcp(&mut client, &url).await;
    let client_side = client_session(&mut client, &agent, host_policy()).await;
    let minted = minted(&client_side).await;
    let reply = sessions
        .ok(
            "launch",
            json!({"cwd":std::env::temp_dir(),"policy":{"preset":"workspace-write","allowedTools":["confirm",minted]}}),
        )
        .await;
    assert_launched(
        &mut client,
        &agent,
        &reply,
        json!({"preset":"workspace-write","allowedTools":["confirm"],"disallowedTools":["blocked"]}),
    )
    .await;
    server.shutdown();
    server.join().await.unwrap();
    std::fs::remove_dir_all(&home).ok();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn line_state_answers_the_active_turns_identity() {
    let Served {
        server,
        agent,
        sessions,
        mut client,
        ..
    } = serve_sessions(None).await;
    client_session(&mut client, &agent, host_policy()).await;
    let session = awaiting_approval(&sessions, &agent).await;
    let turn = branch_events(&session, "main", ..)
        .await
        .unwrap()
        .iter()
        .find_map(|event| match &event.kind {
            EventKind::TurnStart(data) => Some(data.turn_id.clone()),
            _ => None,
        })
        .expect("the turn started");
    let at = json!({"sessionId":session.id(),"branchId":"main"});
    let state = sessions.line(&at, "state", json!([])).await;
    assert_eq!(state["ok"], json!(true), "{state}");
    assert_eq!(state["value"]["running"], json!(true));
    assert_eq!(state["value"]["stopping"], json!(false));
    assert_eq!(state["value"]["turnId"], json!(turn));
    assert!(
        state["value"].get("turn_id").is_none(),
        "the data face spells the field in camelCase: {state}"
    );

    sessions.stop(&at).await;
    let idle = sessions.line(&at, "state", json!([])).await;
    assert_eq!(idle["ok"], json!(true), "{idle}");
    assert!(
        idle["value"].get("turnId").is_none(),
        "an idle line omits the key: {idle}"
    );
    server.shutdown();
    server.join().await.unwrap();
}
