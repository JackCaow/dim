use dim_agent_capabilities::timeline_tree::SessionTreeExt;
use dim_agent_capabilities::{
    approval::{AdmitError, AdmitRequest, Approval, DecideRequest},
    defaults, file_access,
    host::*,
    host_platform::{HostFacts, HostPlatform, ShellStatus, testing},
    model_provider::ModelProviderPlugin,
    permission::{
        AdmitDecisionRequest, AdviceReply, AdviceRequest, Decision, DecisionError, DecisionRequest,
        Permission, PermissionRules, PermissionState, PermissionUpdateError, ReadCommandRules,
    },
    prompt_sources,
    session_grants::{ReadSessionGrants, SessionGrantsHost},
    tool_registry::definition,
};
use dim_agent_runtime::testing::MinimalHost;
use dim_agent_runtime::testing::{branch_events, chain_events};
use dim_agent_runtime::*;
use dim_agent_types::{
    grant::{GrantKind, GrantMode, SessionGrant},
    *,
};
use rutis::host::{CtxHost, DynPlugin, Effect, Key, TypeKey};
use std::{
    future::Future,
    path::{Path, PathBuf},
    pin::Pin,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;

async fn judge(
    permission: &Permission,
    call: &ApprovalCallData,
    risk: Option<&str>,
    cancel: &CancellationToken,
) -> std::result::Result<Decision, DecisionError> {
    permission
        .decide(
            DecisionRequest {
                call: call.clone(),
                risk: risk.map(str::to_owned),
            },
            cancelled_fn(cancel),
        )
        .await
}

fn cancelled_fn(token: &CancellationToken) -> dim_agent_capabilities::host::CancelledFn {
    let token = token.clone();
    std::sync::Arc::new(move || {
        let token = token.clone();
        Box::pin(async move {
            token.cancelled().await;
            Ok(())
        })
    })
}

#[derive(Default)]
struct RiskTools {
    calls: AtomicUsize,
    entered: Notify,
    release: Notify,
}
const TOOLS: [(&str, Option<&str>); 7] = [
    ("read", Some("read_filesystem")),
    ("write", Some("write_filesystem")),
    ("exec", Some("execute_process")),
    ("mcp", Some("network")),
    ("skill", Some("session")),
    ("plain", None),
    ("hold", Some("execute_process")),
];
impl ToolDriver for RiskTools {
    fn definitions(&self) -> Vec<ToolDefinition> {
        TOOLS
            .iter()
            .map(|(name, risk)| ToolDefinition {
                risk: risk.map(Into::into),
                ..definition(name, "Risk probe", serde_json::json!({"type":"object"}))
            })
            .collect()
    }
    fn execute(
        &self,
        call: ToolCall,
        _: ToolExecutionContext,
        _: CancellationToken,
    ) -> HostFuture<'_, ToolResult> {
        Box::pin(async move {
            if call.name == "hold" {
                self.entered.notify_one();
                self.release.notified().await;
            }
            self.calls.fetch_add(1, Ordering::SeqCst);
            Ok(ToolResult::text(format!("{} ran", call.name)))
        })
    }
}

struct TestRules(Mutex<Option<Vec<CommandRule>>>);
impl TestRules {
    fn new(rules: Vec<CommandRule>) -> Arc<Self> {
        Arc::new(Self(Mutex::new(Some(rules))))
    }
    fn set(&self, rules: Option<Vec<CommandRule>>) {
        *self.0.lock().unwrap() = rules;
    }
}
impl ReadCommandRules for TestRules {
    fn rules(&self, _: CancellationToken) -> HostFuture<'_, Vec<CommandRule>> {
        let rules = self.0.lock().unwrap().clone();
        Box::pin(async move { rules.ok_or_else(|| HostError::failed("invalid rules file")) })
    }
}

struct TestGrants(Mutex<Option<Vec<SessionGrant>>>);
impl TestGrants {
    fn new(grants: Vec<SessionGrant>) -> Arc<Self> {
        Arc::new(Self(Mutex::new(Some(grants))))
    }
    fn set(&self, grants: Option<Vec<SessionGrant>>) {
        *self.0.lock().unwrap() = grants;
    }
}
impl ReadSessionGrants for TestGrants {
    fn grants(&self, _: CancellationToken) -> HostFuture<'_, Vec<SessionGrant>> {
        let grants = self.0.lock().unwrap().clone();
        Box::pin(async move { grants.ok_or_else(|| HostError::failed("invalid grants store")) })
    }
}

#[derive(Default)]
struct TestFiles {
    owned: Mutex<Vec<PathBuf>>,
    fails: AtomicBool,
}
impl TestFiles {
    fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }
    fn own(&self, path: impl Into<PathBuf>) {
        self.owned.lock().unwrap().push(path.into());
    }
    fn fail(&self, fails: bool) {
        self.fails.store(fails, Ordering::SeqCst);
    }
}
impl SessionFilesService for TestFiles {
    fn put(
        &self,
        _: String,
        _: String,
        _: Vec<u8>,
        _: CancellationToken,
    ) -> Pin<
        Box<
            dyn Future<Output = std::result::Result<StoredSessionFile, SessionFileError>>
                + Send
                + '_,
        >,
    > {
        Box::pin(async {
            Err(SessionFileError {
                code: SessionFileErrorCode::NodeUnavailable,
                message: "the test stores no files".into(),
            })
        })
    }
    fn register(
        &self,
        _: String,
        _: PathBuf,
    ) -> Pin<Box<dyn Future<Output = std::result::Result<(), SessionFileError>> + Send + '_>> {
        Box::pin(async { Ok(()) })
    }
    fn owns(
        &self,
        _: String,
        path: PathBuf,
    ) -> Pin<Box<dyn Future<Output = std::result::Result<bool, SessionFileError>> + Send + '_>>
    {
        let owned = self.owned.lock().unwrap().clone();
        let fails = self.fails.load(Ordering::SeqCst);
        Box::pin(async move {
            if fails {
                return Err(SessionFileError {
                    code: SessionFileErrorCode::Storage,
                    message: "invalid ownership store".into(),
                });
            }
            Ok(owned.iter().any(|root| path.starts_with(root)))
        })
    }
    fn owned_paths(
        &self,
        _: String,
    ) -> Pin<
        Box<dyn Future<Output = std::result::Result<Vec<PathBuf>, SessionFileError>> + Send + '_>,
    > {
        let owned = self.owned.lock().unwrap().clone();
        Box::pin(async move { Ok(owned) })
    }
}
fn grant(path: impl Into<PathBuf>, kind: GrantKind, mode: GrantMode) -> SessionGrant {
    SessionGrant {
        path: path.into(),
        kind,
        mode,
    }
}
fn rule(command: &str, matching: CommandMatch, decision: CommandRuleDecision) -> CommandRule {
    CommandRule {
        command: command.into(),
        matching,
        decision,
    }
}

async fn agent(tools: Arc<RiskTools>) -> MinimalHost {
    let mut builder = AgentBuilder::new(AgentConfig::default());
    builder.timeline_store(dim_agent_runtime::TimelineStoreBinding::new(Arc::new(
        MemoryTimelineStore::default(),
    )));
    defaults::install(&mut builder);
    defaults::mock_model_hosts(&mut builder);
    defaults::tool_host(&mut builder, tools);
    MinimalHost::start(&builder).await.unwrap()
}

#[tokio::test]
async fn restore_cancels_only_unsettled_approvals_across_pages_without_running_tools() {
    let store = Arc::new(MemoryTimelineStore::default());
    store
        .create_session("approval-recovery", &SessionConfig::default())
        .await
        .unwrap();
    let timeline = Timeline::new(
        rutis::Ctx::root().unwrap(),
        TimelineKey {
            session_id: "approval-recovery".into(),
            branch_id: "main".into(),
        },
        Vec::new(),
        store.clone(),
    );
    for index in 0..259 {
        timeline
            .append(
                EventKind::ApprovalRequest(ApprovalRequestData {
                    approval_id: format!("approval-{index}"),
                    source: BranchSource::Host {
                        operation_id: format!("operation-{index}"),
                    },
                    call: ApprovalCallData {
                        name: "write".into(),
                        input: JsonObject::from_iter([("unused".into(), "x".repeat(4096).into())]),
                    },
                    reason: "needs approval".into(),
                })
                .into(),
            )
            .unwrap();
    }
    timeline
        .append(
            EventKind::ApprovalRespond(ApprovalRespondData {
                approval_id: "approval-0".into(),
                decision: ApprovalDecision::Deny,
            })
            .into(),
        )
        .unwrap();
    timeline
        .append(
            EventKind::ApprovalCancelled(ApprovalCancelledData {
                approval_id: "approval-1".into(),
                reason: "already cancelled".into(),
            })
            .into(),
        )
        .unwrap();
    drop(timeline);
    let tools = Arc::new(RiskTools::default());
    let mut builder = AgentBuilder::new(AgentConfig::default());
    builder.timeline_store(dim_agent_runtime::TimelineStoreBinding::new(store));
    defaults::install(&mut builder);
    defaults::mock_model_hosts(&mut builder);
    defaults::tool_host(&mut builder, tools.clone());
    let agent = MinimalHost::start(&builder).await.unwrap();
    let session = agent
        .restore_session("approval-recovery".into(), Default::default())
        .await
        .unwrap();
    let events = chain_events(&session, "main", ..).await.unwrap();
    let cancelled = events
        .iter()
        .filter_map(|event| match &event.kind {
            EventKind::ApprovalCancelled(data) => Some(data.approval_id.as_str()),
            _ => None,
        })
        .collect::<std::collections::BTreeSet<_>>();
    assert_eq!(cancelled.len(), 258);
    assert!(!cancelled.contains("approval-0"));
    for index in 1..259 {
        assert!(cancelled.contains(format!("approval-{index}").as_str()));
    }
    assert_eq!(
        events
            .iter()
            .filter(|event| matches!(event.kind, EventKind::ApprovalCancelled(_)))
            .count(),
        258,
        "settlement writes during recovery do not change the selection or settle an approval twice"
    );
    assert_eq!(tools.calls.load(Ordering::SeqCst), 0);
    agent.close().await.unwrap();
}
async fn ruled_agent(tools: Arc<RiskTools>, rules: Arc<dyn ReadCommandRules>) -> MinimalHost {
    let mut builder = AgentBuilder::new(AgentConfig::default());
    builder
        .timeline_store(dim_agent_runtime::TimelineStoreBinding::new(Arc::new(
            MemoryTimelineStore::default(),
        )))
        .session_value(Arc::new(PermissionRules::new(rules.clone())));
    prompt_sources::install_fixed(&mut builder, Arc::new(EmptyPromptHost), None);
    defaults::install_with_prompt_capability(&mut builder, ModelProviderPlugin::new);
    defaults::mock_model_hosts(&mut builder);
    defaults::tool_host(&mut builder, tools);
    MinimalHost::start(&builder).await.unwrap()
}
async fn granted_agent(
    tools: Arc<RiskTools>,
    grants: Arc<dyn ReadSessionGrants>,
    files: Arc<TestFiles>,
) -> MinimalHost {
    granted_agent_with(
        tools,
        grants,
        files,
        testing::current(ShellStatus::Unavailable {
            code: "PERMISSION_TEST",
            reason: "The permission flow starts no process".into(),
        }),
        None,
    )
    .await
}
async fn granted_agent_with(
    tools: Arc<RiskTools>,
    grants: Arc<dyn ReadSessionGrants>,
    files: Arc<TestFiles>,
    platform: HostPlatform,
    associations: Option<file_access::WorktreeAssociations>,
) -> MinimalHost {
    let mut builder = AgentBuilder::new(AgentConfig::default());
    builder
        .timeline_store(dim_agent_runtime::TimelineStoreBinding::new(Arc::new(
            MemoryTimelineStore::default(),
        )))
        .session_value(Arc::new(PermissionRules::empty()))
        .session_value(Arc::new(SessionGrantsHost(grants)))
        .process_value(Arc::new(SessionFiles(files)))
        .process_value(Arc::new(platform));
    prompt_sources::install_fixed(&mut builder, Arc::new(EmptyPromptHost), None);
    if let Some(associations) = associations {
        builder.process_value(Arc::new(associations));
    }
    defaults::install_with_prompt_capability(&mut builder, ModelProviderPlugin::new);
    file_access::install(&mut builder);
    defaults::mock_model_hosts(&mut builder);
    defaults::tool_host(&mut builder, tools);
    MinimalHost::start(&builder).await.unwrap()
}
fn config(policy: PermissionPolicy) -> SessionConfig {
    SessionConfig {
        tools: Some(TOOLS.iter().map(|(name, _)| name.to_string()).collect()),
        permission_policy: policy,
        ..SessionConfig::default()
    }
}
fn config_in(cwd: &Path, policy: PermissionPolicy) -> SessionConfig {
    SessionConfig {
        cwd: cwd.to_string_lossy().into_owned(),
        ..config(policy)
    }
}
fn preset(preset: PermissionPreset) -> PermissionPolicy {
    PermissionPolicy {
        preset,
        ..PermissionPolicy::default()
    }
}
async fn call(session: &Session, name: &str) -> bool {
    session
        .submit(format!("tool:{name} {{}}"), InputMode::Queue, "main")
        .await
        .unwrap();
    session.idle("main").await.unwrap();
    last_result(session, "main").await.is_error == Some(true)
}
async fn submit_exec(session: &Session, command: &str) {
    let input = serde_json::json!({ "command": command });
    session
        .submit(format!("tool:exec {input}"), InputMode::Queue, "main")
        .await
        .unwrap();
}
async fn exec(session: &Session, command: &str) -> ToolResult {
    submit_exec(session, command).await;
    session.idle("main").await.unwrap();
    last_result(session, "main").await
}
async fn approval_request(session: &Session, command: &str) -> String {
    loop {
        let found = branch_events(session, "main", ..)
            .await
            .unwrap()
            .iter()
            .find_map(|event| match &event.kind {
                EventKind::ApprovalRequest(data)
                    if data
                        .call
                        .input
                        .get("command")
                        .and_then(|value| value.as_str())
                        == Some(command) =>
                {
                    Some(data.approval_id.clone())
                }
                _ => None,
            });
        if let Some(id) = found {
            return id;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}
async fn approval_requests(session: &Session) -> usize {
    branch_events(session, "main", ..)
        .await
        .unwrap()
        .iter()
        .filter(|event| matches!(event.kind, EventKind::ApprovalRequest(_)))
        .count()
}
fn text(result: &ToolResult) -> &str {
    match &result.content {
        ToolContent::Text(text) => text,
        other => panic!("text result expected: {other:?}"),
    }
}
async fn last_result(session: &Session, branch: &str) -> ToolResult {
    chain_events(session, branch, ..)
        .await
        .unwrap()
        .iter()
        .rev()
        .find_map(|event| match &event.kind {
            EventKind::ToolResult(data) => Some(data.results[0].result.clone()),
            _ => None,
        })
        .unwrap()
}
async fn verdict(permission: &Permission, name: &str, risk: Option<&str>) -> &'static str {
    let call = ApprovalCallData {
        name: name.into(),
        input: JsonObject::new(),
    };
    match judge(permission, &call, risk, &CancellationToken::new())
        .await
        .unwrap()
    {
        Decision::Allow => "allow",
        Decision::Ask { .. } => "ask",
        Decision::Deny { .. } => "deny",
    }
}
async fn decide_write(permission: &Permission, path: &Path) -> Decision {
    let mut input = JsonObject::new();
    input.insert("path".into(), path.to_string_lossy().into_owned().into());
    judge(
        permission,
        &ApprovalCallData {
            name: "write".into(),
            input,
        },
        Some("write_filesystem"),
        &CancellationToken::new(),
    )
    .await
    .unwrap()
}
async fn write_verdict(permission: &Permission, path: &Path) -> &'static str {
    match decide_write(permission, path).await {
        Decision::Allow => "allow",
        Decision::Ask { .. } => "ask",
        Decision::Deny { .. } => "deny",
    }
}
async fn decide_read(permission: &Permission, name: &str, path: Option<&Path>) -> Decision {
    let mut input = JsonObject::new();
    if let Some(path) = path {
        input.insert("path".into(), path.to_string_lossy().into_owned().into());
    }
    judge(
        permission,
        &ApprovalCallData {
            name: name.into(),
            input,
        },
        Some("read_filesystem"),
        &CancellationToken::new(),
    )
    .await
    .unwrap()
}
async fn read_verdict(permission: &Permission, path: &Path) -> &'static str {
    match decide_read(permission, "read", Some(path)).await {
        Decision::Allow => "allow",
        Decision::Ask { .. } => "ask",
        Decision::Deny { .. } => "deny",
    }
}
fn temporary_directory(name: &str) -> PathBuf {
    let path = std::env::temp_dir().join(format!("dim-permission-{name}-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&path).unwrap();
    std::fs::canonicalize(path).unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_composition_without_facts_builds_and_asks() {
    let work = temporary_directory("no-grants");
    let agent = agent(Arc::new(RiskTools::default())).await;
    let session = agent
        .create_session(
            config_in(&work, preset(PermissionPreset::WorkspaceWrite)),
            Default::default(),
        )
        .await
        .unwrap();
    let permission = session
        .line("main")
        .and_then(|owner| owner.service::<Permission>())
        .unwrap();
    assert_eq!(
        write_verdict(&permission, &work.join("inside.txt")).await,
        "allow"
    );
    let target = work.parent().unwrap().join("outside.txt");
    assert!(matches!(
        decide_write(&permission, &target).await,
        Decision::Ask { .. }
    ));
    permission
        .update(
            0,
            PermissionPolicy {
                preset: PermissionPreset::ReadOnly,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(write_verdict(&permission, &target).await, "deny");
    session.close().await.unwrap();
    agent.close().await.unwrap();
    let _ = std::fs::remove_dir_all(work);
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn file_write_facts_decide_each_path_by_preset() {
    tokio::time::timeout(Duration::from_secs(10), async {
        let root = temporary_directory("facts");
        let work = root.join("work");
        std::fs::create_dir_all(&work).unwrap();
        let outside = root.join("outside.txt");
        let owned = root.join("owned").join("artifact.txt");
        std::fs::create_dir_all(owned.parent().unwrap()).unwrap();
        std::fs::write(&owned, b"owned").unwrap();
        let system =
            PathBuf::from("/usr/bin").join(format!("dim-permission-{}", uuid::Uuid::new_v4()));
        let grants = TestGrants::new(Vec::new());
        let files = TestFiles::new();
        files.own(owned.clone());
        let agent = granted_agent(Arc::new(RiskTools::default()), grants, files.clone()).await;

        let inside = work.join("file.txt");
        for (policy, expected) in [
            (PermissionPreset::ReadOnly, ["deny", "deny", "deny", "deny"]),
            (
                PermissionPreset::WorkspaceWrite,
                ["allow", "ask", "deny", "deny"],
            ),
            (
                PermissionPreset::FullAccess,
                ["allow", "allow", "allow", "allow"],
            ),
        ] {
            let session = agent
                .create_session(config_in(&work, preset(policy)), Default::default())
                .await
                .unwrap();
            let permission = session
                .line("main")
                .and_then(|owner| owner.service::<Permission>())
                .unwrap();
            for (path, expected) in [&inside, &outside, &owned, &system]
                .into_iter()
                .zip(expected)
            {
                assert_eq!(
                    write_verdict(&permission, path).await,
                    expected,
                    "{policy:?} {}",
                    path.display()
                );
            }
            session.close().await.unwrap();
        }

        let session = agent
            .create_session(
                config_in(&work, preset(PermissionPreset::WorkspaceWrite)),
                Default::default(),
            )
            .await
            .unwrap();
        let permission = session
            .line("main")
            .and_then(|owner| owner.service::<Permission>())
            .unwrap();
        assert_eq!(
            write_verdict(&permission, Path::new("inside.txt")).await,
            "allow"
        );
        assert_eq!(
            write_verdict(&permission, Path::new("../outside.txt")).await,
            "ask"
        );
        let escape = PathBuf::from("../".repeat(work.components().count() - 1)).join("etc/hosts");
        assert_eq!(write_verdict(&permission, &escape).await, "deny");
        assert_eq!(write_verdict(&permission, Path::new("")).await, "ask");
        session.close().await.unwrap();

        let session = agent
            .create_session(
                config_in(
                    &work,
                    PermissionPolicy {
                        preset: PermissionPreset::WorkspaceWrite,
                        allowed_tools: vec!["write".into()],
                        ..Default::default()
                    },
                ),
                Default::default(),
            )
            .await
            .unwrap();
        let permission = session
            .line("main")
            .and_then(|owner| owner.service::<Permission>())
            .unwrap();
        assert_eq!(write_verdict(&permission, &inside).await, "allow");
        assert_eq!(write_verdict(&permission, &owned).await, "deny");
        assert_eq!(write_verdict(&permission, &system).await, "deny");
        session.close().await.unwrap();

        files.fail(true);
        let session = agent
            .create_session(
                config_in(&work, preset(PermissionPreset::WorkspaceWrite)),
                Default::default(),
            )
            .await
            .unwrap();
        let permission = session
            .line("main")
            .and_then(|owner| owner.service::<Permission>())
            .unwrap();
        for path in [&inside, &outside] {
            assert_eq!(write_verdict(&permission, path).await, "deny");
        }
        session.close().await.unwrap();
        agent.close().await.unwrap();
        let _ = std::fs::remove_dir_all(root);
    })
    .await
    .expect("file facts flow completed");
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn file_read_facts_decide_each_path_by_preset() {
    tokio::time::timeout(Duration::from_secs(10), async {
        let root = temporary_directory("reads");
        let work = root.join("work");
        std::fs::create_dir_all(&work).unwrap();
        let inside = work.join("file.txt");
        std::fs::write(&inside, b"inside").unwrap();
        let outside = root.join("outside.txt");
        std::fs::write(&outside, b"outside").unwrap();
        let owned = root.join("owned").join("artifact.txt");
        std::fs::create_dir_all(owned.parent().unwrap()).unwrap();
        std::fs::write(&owned, b"owned").unwrap();
        let system =
            PathBuf::from("/usr/bin").join(format!("dim-permission-{}", uuid::Uuid::new_v4()));
        let granted = root.join("granted");
        std::fs::create_dir_all(&granted).unwrap();
        let read_granted = granted.join("read.txt");
        std::fs::write(&read_granted, b"read").unwrap();
        let write_granted = granted.join("write.txt");
        std::fs::write(&write_granted, b"write").unwrap();
        let grants = TestGrants::new(vec![
            grant(&read_granted, GrantKind::File, GrantMode::Read),
            grant(&write_granted, GrantKind::File, GrantMode::Write),
        ]);
        let files = TestFiles::new();
        files.own(owned.clone());
        let agent = granted_agent(
            Arc::new(RiskTools::default()),
            grants.clone(),
            files.clone(),
        )
        .await;

        for (policy, expected) in [
            (
                PermissionPreset::ReadOnly,
                ["allow", "ask", "allow", "allow", "allow", "ask"],
            ),
            (
                PermissionPreset::WorkspaceWrite,
                ["allow", "ask", "allow", "allow", "allow", "ask"],
            ),
            (PermissionPreset::FullAccess, ["allow"; 6]),
        ] {
            let session = agent
                .create_session(config_in(&work, preset(policy)), Default::default())
                .await
                .unwrap();
            let permission = session
                .line("main")
                .and_then(|owner| owner.service::<Permission>())
                .unwrap();
            let ask = root.join("ask.txt");
            for (path, expected) in [&inside, &outside, &owned, &system, &read_granted, &ask]
                .into_iter()
                .zip(expected)
            {
                assert_eq!(
                    read_verdict(&permission, path).await,
                    expected,
                    "{policy:?} {}",
                    path.display()
                );
            }
            assert_eq!(read_verdict(&permission, &write_granted).await, "allow");
            if policy != PermissionPreset::FullAccess {
                let approval = session
                    .line("main")
                    .and_then(|owner| owner.service::<Approval>())
                    .unwrap();
                let input = serde_json::json!({"path": outside});
                session
                    .submit(format!("tool:read {input}"), InputMode::Queue, "main")
                    .await
                    .unwrap();
                loop {
                    let mut pending = false;
                    for _ in approval.pending() {
                        pending = true
                    }
                    if pending {
                        break;
                    }
                    tokio::task::yield_now().await;
                }
                permission
                    .update(0, preset(PermissionPreset::FullAccess))
                    .await
                    .unwrap();
                session.idle("main").await.unwrap();
                assert_eq!(text(&last_result(&session, "main").await), "read ran");
                if let Some(request) = approval.pending().into_iter().next() {
                    panic!("stale read approval: {request:?}")
                }
            }
            session.close().await.unwrap();
        }

        let session = agent
            .create_session(
                config_in(&work, preset(PermissionPreset::WorkspaceWrite)),
                Default::default(),
            )
            .await
            .unwrap();
        let permission = session
            .line("main")
            .and_then(|owner| owner.service::<Permission>())
            .unwrap();
        assert_eq!(
            read_verdict(&permission, Path::new("file.txt")).await,
            "allow"
        );
        assert_eq!(
            read_verdict(&permission, Path::new("../outside.txt")).await,
            "ask"
        );
        for name in ["grep", "glob"] {
            for path in [None, Some(Path::new(""))] {
                assert_eq!(
                    decide_read(&permission, name, path).await,
                    Decision::Allow,
                    "{name} without a path searches the cwd"
                );
            }
            assert!(
                matches!(
                    decide_read(&permission, name, Some(Path::new("../outside.txt"))).await,
                    Decision::Ask { .. }
                ),
                "{name} outside the workspace"
            );
        }
        session.close().await.unwrap();

        let escape = work.join("escape");
        let into_workspace = root.join("into-workspace");
        std::fs::create_dir_all(&into_workspace).unwrap();
        std::os::unix::fs::symlink(&root, &escape).unwrap();
        std::os::unix::fs::symlink(&work, into_workspace.join("work")).unwrap();
        let session = agent
            .create_session(
                config_in(&work, preset(PermissionPreset::WorkspaceWrite)),
                Default::default(),
            )
            .await
            .unwrap();
        let permission = session
            .line("main")
            .and_then(|owner| owner.service::<Permission>())
            .unwrap();
        assert_eq!(
            read_verdict(&permission, &escape.join("outside.txt")).await,
            "ask"
        );
        assert_eq!(
            read_verdict(&permission, &into_workspace.join("work/file.txt")).await,
            "allow"
        );
        session.close().await.unwrap();

        let session = agent
            .create_session(
                config_in(
                    &work,
                    PermissionPolicy {
                        preset: PermissionPreset::ReadOnly,
                        allowed_tools: vec!["read".into()],
                        ..Default::default()
                    },
                ),
                Default::default(),
            )
            .await
            .unwrap();
        let permission = session
            .line("main")
            .and_then(|owner| owner.service::<Permission>())
            .unwrap();
        assert_eq!(read_verdict(&permission, &inside).await, "allow");
        assert_eq!(read_verdict(&permission, &outside).await, "ask");
        session.close().await.unwrap();

        files.fail(true);
        let session = agent
            .create_session(
                config_in(&work, preset(PermissionPreset::WorkspaceWrite)),
                Default::default(),
            )
            .await
            .unwrap();
        let permission = session
            .line("main")
            .and_then(|owner| owner.service::<Permission>())
            .unwrap();
        for path in [&inside, &outside] {
            assert_eq!(read_verdict(&permission, path).await, "deny");
        }
        session.close().await.unwrap();
        grants.set(None);
        files.fail(false);
        let session = agent
            .create_session(
                config_in(&work, preset(PermissionPreset::WorkspaceWrite)),
                Default::default(),
            )
            .await
            .unwrap();
        let permission = session
            .line("main")
            .and_then(|owner| owner.service::<Permission>())
            .unwrap();
        assert_eq!(read_verdict(&permission, &outside).await, "deny");
        session.close().await.unwrap();

        agent.close().await.unwrap();
        let _ = std::fs::remove_dir_all(root);
    })
    .await
    .expect("file read facts flow completed");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_session_grant_matches_only_the_canonical_target_and_mode() {
    tokio::time::timeout(Duration::from_secs(10), async {
        let root = temporary_directory("grants");
        let work = root.join("work");
        let granted = root.join("granted");
        std::fs::create_dir_all(&work).unwrap();
        std::fs::create_dir_all(&granted).unwrap();
        let grants = TestGrants::new(Vec::new());
        let files = TestFiles::new();
        let tools = Arc::new(RiskTools::default());
        let agent = granted_agent(tools.clone(), grants.clone(), files).await;
        let session = agent
            .create_session(
                config_in(&work, preset(PermissionPreset::WorkspaceWrite)),
                Default::default(),
            )
            .await
            .unwrap();
        let permission = session
            .line("main")
            .and_then(|owner| owner.service::<Permission>())
            .unwrap();
        let target = granted.join("new.txt");

        assert!(matches!(
            decide_write(&permission, &target).await,
            Decision::Ask { .. }
        ));
        grants.set(Some(vec![grant(
            &target,
            GrantKind::File,
            GrantMode::Write,
        )]));
        assert_eq!(decide_write(&permission, &target).await, Decision::Allow);

        grants.set(Some(vec![grant(&target, GrantKind::File, GrantMode::Read)]));
        assert!(matches!(
            decide_write(&permission, &target).await,
            Decision::Ask { .. }
        ));

        grants.set(Some(vec![grant(
            &granted,
            GrantKind::Dir,
            GrantMode::Write,
        )]));
        assert_eq!(
            decide_write(&permission, &granted.join("child.txt")).await,
            Decision::Allow
        );
        assert!(matches!(
            decide_write(&permission, &granted.join("..").join("escaped.txt")).await,
            Decision::Ask { .. }
        ));

        #[cfg(unix)]
        {
            use std::os::unix::fs::symlink;

            let real = granted.join("real.txt");
            let link = granted.join("link.txt");
            std::fs::write(&real, b"real").unwrap();
            symlink(&real, &link).unwrap();
            grants.set(Some(vec![grant(&real, GrantKind::File, GrantMode::Write)]));
            assert_eq!(decide_write(&permission, &link).await, Decision::Allow);

            let outside = root.join("outside");
            let escape = granted.join("escape");
            std::fs::create_dir_all(&outside).unwrap();
            symlink(&outside, &escape).unwrap();
            grants.set(Some(vec![grant(
                &granted,
                GrantKind::Dir,
                GrantMode::Write,
            )]));
            assert!(matches!(
                decide_write(&permission, &escape.join("child.txt")).await,
                Decision::Ask { .. }
            ));
        }

        grants.set(Some(vec![grant(
            &granted,
            GrantKind::Dir,
            GrantMode::Write,
        )]));
        let input = serde_json::json!({"path": target});
        session
            .submit(format!("tool:write {input}"), InputMode::Queue, "main")
            .await
            .unwrap();
        session.idle("main").await.unwrap();
        assert_ne!(last_result(&session, "main").await.is_error, Some(true));
        assert_eq!(approval_requests(&session).await, 0);
        assert_eq!(tools.calls.load(Ordering::SeqCst), 1);

        grants.set(None);
        assert!(matches!(
            decide_write(&permission, &target).await,
            Decision::Deny { .. }
        ));

        session.close().await.unwrap();
        agent.close().await.unwrap();
        let _ = std::fs::remove_dir_all(root);
    })
    .await
    .expect("grant flow completed");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn presets_decide_by_risk_and_denied_calls_do_not_run() {
    tokio::time::timeout(Duration::from_secs(10), async {
        let tools = Arc::new(RiskTools::default());
        let agent = agent(tools.clone()).await;
        let expected = [
            (
                PermissionPreset::ReadOnly,
                ["allow", "deny", "deny", "deny", "allow", "deny"],
            ),
            (
                PermissionPreset::WorkspaceWrite,
                ["allow", "ask", "ask", "ask", "allow", "ask"],
            ),
            (PermissionPreset::FullAccess, ["allow"; 6]),
        ];
        for (policy, verdicts) in expected {
            let session = agent
                .create_session(config(preset(policy)), Default::default())
                .await
                .unwrap();
            let permission = session
                .line("main")
                .and_then(|owner| owner.service::<Permission>())
                .unwrap();
            for ((name, risk), expected) in TOOLS.iter().zip(verdicts) {
                assert_eq!(
                    verdict(&permission, name, *risk).await,
                    expected,
                    "{policy:?} {name}"
                );
            }
            session.close().await.unwrap();
        }
        let session = agent
            .create_session(config(PermissionPolicy::default()), Default::default())
            .await
            .unwrap();
        assert!(call(&session, "write").await);
        let denied = last_result(&session, "main").await;
        assert_eq!(
            denied.content,
            ToolContent::Text(
                "Tool `write` is not allowed by the read-only preset (writing files)".into()
            )
        );
        assert!(!call(&session, "read").await);
        assert_eq!(tools.calls.load(Ordering::SeqCst), 1);
        session.close().await.unwrap();
        agent.close().await.unwrap();
    })
    .await
    .expect("permission flow completed");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tool_lists_override_presets_and_disallowed_wins() {
    let agent = agent(Arc::new(RiskTools::default())).await;
    let cases = [
        (
            PermissionPolicy {
                preset: PermissionPreset::FullAccess,
                allowed_tools: vec![],
                disallowed_tools: vec!["read".into()],
            },
            "deny",
        ),
        (
            PermissionPolicy {
                preset: PermissionPreset::ReadOnly,
                allowed_tools: vec!["exec".into()],
                disallowed_tools: vec![],
            },
            "allow",
        ),
        (
            PermissionPolicy {
                preset: PermissionPreset::FullAccess,
                allowed_tools: vec!["read".into(), "exec".into()],
                disallowed_tools: vec!["read".into(), "exec".into()],
            },
            "deny",
        ),
        (
            PermissionPolicy {
                disallowed_tools: vec!["exec".into()],
                ..Default::default()
            },
            "deny",
        ),
    ];
    for (policy, expected) in cases {
        let name = policy
            .disallowed_tools
            .first()
            .or(policy.allowed_tools.first())
            .unwrap()
            .clone();
        let risk = TOOLS.iter().find(|(tool, _)| *tool == name).unwrap().1;
        let session = agent
            .create_session(config(policy), Default::default())
            .await
            .unwrap();
        let permission = session
            .line("main")
            .and_then(|owner| owner.service::<Permission>())
            .unwrap();
        assert_eq!(verdict(&permission, &name, risk).await, expected);
        session.close().await.unwrap();
    }
    agent.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn updates_are_versioned_per_branch_take_effect_when_dispatched_and_survive_restore() {
    tokio::time::timeout(Duration::from_secs(10), async {
        let tools = Arc::new(RiskTools::default());
        let agent = agent(tools.clone()).await;
        let session = agent
            .create_session(config(serde_json::from_value(serde_json::json!({"preset":"full-access","fileAccess":"read-only","toolApproval":"ask","allowedTools":[],"disallowedTools":[]})).unwrap()), Default::default())
            .await
            .unwrap();
        let permission = session.line("main").and_then(|owner| owner.service::<Permission>()).unwrap();
        let changes = async |session: &Session, branch: &str| {
            branch_events(session, branch, ..)
                .await
                .unwrap()
                .iter()
                .filter(|event| matches!(event.kind, EventKind::PermissionChanged(_)))
                .count()
        };

        session
            .submit("tool:hold {}".into(), InputMode::Queue, "main")
            .await
            .unwrap();
        tools.entered.notified().await;
        let version = permission
            .update(0, preset(PermissionPreset::ReadOnly))
            .await
            .unwrap();
        assert!(version > 0);
        assert_eq!(
            session.line("main").map(|owner| owner.get::<PermissionState>()).unwrap().unwrap(),
            PermissionState {
                version,
                policy: preset(PermissionPreset::ReadOnly)
            }
        );
        tools.release.notify_one();
        session.idle("main").await.unwrap();
        assert_eq!(
            last_result(&session, "main").await.content,
            ToolContent::Text("hold ran".into())
        );
        assert!(call(&session, "exec").await);

        assert_eq!(
            permission
                .update(0, preset(PermissionPreset::FullAccess))
                .await,
            Err(PermissionUpdateError::Conflict { current: version })
        );
        assert_eq!(changes(&session, "main").await, 1);
        let (first, second) = tokio::join!(
            permission.update(version, preset(PermissionPreset::WorkspaceWrite)),
            permission.update(version, preset(PermissionPreset::FullAccess)),
        );
        let (won, lost) = match (first, second) {
            (Ok(won), lost) | (lost, Ok(won)) => (won, lost),
            other => panic!("one update must win: {other:?}"),
        };
        assert_eq!(lost, Err(PermissionUpdateError::Conflict { current: won }));
        assert_eq!(changes(&session, "main").await, 2);
        let current = session.line("main").map(|owner| owner.get::<PermissionState>()).unwrap().unwrap();
        assert_eq!(current.version, won);

        let tail = session.sequence("main").unwrap();
        let child = session
            .branch(
                "main".into(),
                tail,
                BranchOptions {
                    prompt: "child".into(),
                    source: BranchSource::Host {
                        operation_id: "permission-child".into(),
                    },
                                    title: None,
},
            )
            .await
            .unwrap();
        let child_line = session.line(&child).unwrap();
        let inherited = child_line.get::<PermissionState>().unwrap();
        assert_eq!(
            inherited,
            PermissionState {
                version: 0,
                policy: current.policy.clone()
            }
        );
        let child_permission = child_line.service::<Permission>().unwrap();
        child_permission
            .update(0, preset(PermissionPreset::ReadOnly))
            .await
            .unwrap();
        assert_eq!(
            session.line("main").map(|owner| owner.get::<PermissionState>()).unwrap().unwrap(),
            current
        );

        let id = session.id().to_owned();
        session.close().await.unwrap();
        drop(session);
        let restored = agent.restore_session(id, Default::default()).await.unwrap();
        assert_eq!(
            restored.line("main").map(|owner| owner.get::<PermissionState>()).unwrap().unwrap(),
            current
        );
        restored.close().await.unwrap();
        agent.close().await.unwrap();
    })
    .await
    .expect("permission flow completed");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn full_access_releases_all_waiting_calls_without_user_responses() {
    tokio::time::timeout(Duration::from_secs(10), async {
        let tools = Arc::new(RiskTools::default());
        let rules = TestRules::new(vec![]);
        let agent = ruled_agent(tools.clone(), rules.clone()).await;
        let session = agent
            .create_session(
                config(preset(PermissionPreset::WorkspaceWrite)),
                Default::default(),
            )
            .await
            .unwrap();
        let child = session
            .branch(
                "main".into(),
                session.sequence("main").unwrap(),
                BranchOptions {
                    prompt: "tool:exec {\"command\":\"echo child call\"}".into(),
                    source: BranchSource::Host {
                        operation_id: "waiting-child".into(),
                    },
                    title: None,
                },
            )
            .await
            .unwrap();
        let child_approval = session
            .line(&child)
            .and_then(|owner| owner.service::<Approval>())
            .unwrap();
        let child_request = loop {
            if let Some(request) = child_approval.pending().pop() {
                break request.approval_id;
            }
            tokio::task::yield_now().await;
        };
        submit_exec(&session, "echo model call").await;
        let model_request = approval_request(&session, "echo model call").await;
        let approval = session
            .line("main")
            .and_then(|owner| owner.service::<Approval>())
            .unwrap();
        let mut waiting = Vec::new();
        let mut requests = vec![model_request];
        let cancelled = CancellationToken::new();
        for command in [
            "echo second call",
            "echo third call",
            "git push",
            "echo cancelled",
        ] {
            let admitted = tokio::spawn({
                let approval = approval.clone();
                let cancel = if command == "echo cancelled" {
                    cancelled.clone()
                } else {
                    CancellationToken::new()
                };
                async move {
                    approval
                        .admit(
                            AdmitRequest {
                                risk: Some("execute_process".into()),
                                ..exec_call(command)
                            },
                            cancelled_fn(&cancel),
                        )
                        .await
                }
            });
            waiting.push((command, admitted));
            requests.push(approval_request(&session, command).await);
        }
        rules.set(Some(vec![rule(
            "git push",
            CommandMatch::Exact,
            CommandRuleDecision::Deny,
        )]));
        cancelled.cancel();
        session
            .line("main")
            .and_then(|owner| owner.service::<Permission>())
            .unwrap()
            .update(0, preset(PermissionPreset::FullAccess))
            .await
            .unwrap();
        for (command, admitted) in waiting {
            let result = admitted.await.unwrap();
            if command == "git push" {
                assert_eq!(
                    result.unwrap_err().to_string(),
                    "Command denied by command rule `git push` (exact)"
                );
            } else if command == "echo cancelled" {
                assert!(matches!(result, Err(AdmitError::Cancelled { .. })));
            } else {
                result.unwrap();
            }
        }
        session.idle("main").await.unwrap();
        assert_eq!(tools.calls.load(Ordering::SeqCst), 1);
        assert_ne!(last_result(&session, "main").await.is_error, Some(true));
        let events = branch_events(&session, "main", ..).await.unwrap();
        assert!(
            !events
                .iter()
                .any(|event| matches!(event.kind, EventKind::ApprovalRespond(_))),
            "policy changes must not impersonate a user's response"
        );
        for request in requests {
            assert_eq!(
                events
                    .iter()
                    .filter(|event| matches!(
                        &event.kind,
                        EventKind::ApprovalCancelled(data) if data.approval_id == request
                    ))
                    .count(),
                1,
                "each waiting request must end exactly once"
            );
        }
        if let Some(request) = approval.pending().into_iter().next() {
            panic!("stale approval: {request:?}")
        }
        child_approval
            .decide(DecideRequest::new(
                child_request.to_owned(),
                ApprovalDecision::Deny,
            ))
            .await
            .unwrap();
        session.idle(&child).await.unwrap();
        assert_eq!(tools.calls.load(Ordering::SeqCst), 1);
        session.close().await.unwrap();
        agent.close().await.unwrap();
    })
    .await
    .expect("waiting calls did not adopt full access");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_policy_denial_settles_a_waiting_call_without_a_user_response() {
    tokio::time::timeout(Duration::from_secs(10), async {
        let tools = Arc::new(RiskTools::default());
        let agent = agent(tools.clone()).await;
        let session = agent
            .create_session(
                config(preset(PermissionPreset::WorkspaceWrite)),
                Default::default(),
            )
            .await
            .unwrap();
        session
            .submit("tool:exec {}".into(), InputMode::Queue, "main")
            .await
            .unwrap();
        let approval_id = loop {
            let found = branch_events(&session, "main", ..)
                .await
                .unwrap()
                .iter()
                .find_map(|event| match &event.kind {
                    EventKind::ApprovalRequest(data) => Some(data.approval_id.clone()),
                    _ => None,
                });
            if let Some(id) = found {
                break id;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        };
        let permission = session
            .line("main")
            .and_then(|owner| owner.service::<Permission>())
            .unwrap();
        permission
            .update(
                0,
                PermissionPolicy {
                    preset: PermissionPreset::WorkspaceWrite,
                    allowed_tools: vec![],
                    disallowed_tools: vec!["exec".into()],
                },
            )
            .await
            .unwrap();
        let approval = session
            .line("main")
            .and_then(|owner| owner.service::<Approval>())
            .unwrap();
        session.idle("main").await.unwrap();
        assert_eq!(
            approval
                .decide(DecideRequest::new(
                    approval_id.to_owned(),
                    ApprovalDecision::Allow
                ))
                .await,
            Err(dim_agent_capabilities::approval::DecideError::Unknown)
        );
        assert!(last_result(&session, "main").await.is_error == Some(true));
        assert!(
            branch_events(&session, "main", ..)
                .await
                .unwrap()
                .iter()
                .any(|event| matches!(
                    &event.kind,
                    EventKind::ApprovalCancelled(data) if data.approval_id == approval_id
                ))
        );
        assert_eq!(tools.calls.load(Ordering::SeqCst), 0);
        session.close().await.unwrap();
        agent.close().await.unwrap();
    })
    .await
    .expect("approval flow completed");
}

struct RespondOnStop {
    dispatcher: rutis::host::Key<Dispatcher>,
    approval: rutis::host::Key<Approval>,
}
impl RespondOnStop {
    fn new(names: &Names<'_>) -> rutis::Result<Self> {
        Ok(Self {
            dispatcher: names.key()?,
            approval: names.key()?,
        })
    }
}
impl rutis::host::DynPlugin for RespondOnStop {
    fn name(&self) -> &str {
        "RespondOnStop"
    }
    fn injects(&self) -> Vec<rutis::host::TypeKey> {
        vec![self.dispatcher.erase(), self.approval.erase()]
    }
    fn apply<'a>(
        &'a self,
        ctx: &'a rutis::Ctx,
    ) -> rutis::host::BoxFuture<'a, rutis::Result<rutis::host::Effect>> {
        use futures_util::FutureExt;
        use rutis::host::CtxHost;
        Box::pin(async move {
            let dispatcher = ctx.require_at(&self.dispatcher)?;
            let approval = ctx.require_at(&self.approval)?;
            dispatcher.listen(
                ctx,
                "RespondOnStop".to_owned(),
                vec!["stop/interrupt".to_owned()],
                Arc::new(move |_| {
                    let mut pending = Vec::new();
                    for request in approval.pending() {
                        pending.push(request.approval_id.clone());
                    }
                    for id in pending {
                        let _ = approval
                            .decide(DecideRequest::new(&id, ApprovalDecision::Allow))
                            .now_or_never();
                    }
                    Box::pin(async { Ok(()) })
                }),
            )?;
            Ok(rutis::host::Effect::Done)
        })
    }
}

#[tokio::test(flavor = "current_thread")]
async fn a_response_that_finds_its_batch_stopped_ends_as_an_interrupt() {
    tokio::time::timeout(Duration::from_secs(10), async {
        let tools = Arc::new(RiskTools::default());
        let mut builder = AgentBuilder::new(AgentConfig::default());
        builder.timeline_store(dim_agent_runtime::TimelineStoreBinding::new(Arc::new(
            MemoryTimelineStore::default(),
        )));
        defaults::install(&mut builder);
        defaults::mock_model_hosts(&mut builder);
        defaults::tool_host(&mut builder, tools.clone());
        builder.require_feature(
            Feature::new("RespondOnStop").branch("RespondOnStop", |names| {
                Ok(Box::new(RespondOnStop::new(names)?))
            }),
        );
        let agent = MinimalHost::start(&builder).await.unwrap();
        let session = agent
            .create_session(
                config(preset(PermissionPreset::WorkspaceWrite)),
                Default::default(),
            )
            .await
            .unwrap();
        session
            .submit("tool:exec {}".into(), InputMode::Queue, "main")
            .await
            .unwrap();
        let approval = session
            .line("main")
            .and_then(|owner| owner.service::<Approval>())
            .unwrap();
        loop {
            let mut pending = false;
            for _ in approval.pending() {
                pending = true
            }
            if pending {
                break;
            }
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        session.stop("main", "user stop".into()).await.unwrap();
        session.idle("main").await.unwrap();
        let events = branch_events(&session, "main", ..).await.unwrap();
        let outcome = events
            .iter()
            .rev()
            .find_map(|event| match &event.kind {
                EventKind::TurnEnd(data) => Some(data.outcome.clone()),
                _ => None,
            })
            .unwrap();
        assert_eq!(
            outcome,
            TurnOutcome::Cancelled {
                reason: "user stop".into()
            }
        );
        assert!(
            events
                .iter()
                .any(|event| matches!(event.kind, EventKind::ApprovalRespond(_)))
        );
        assert_eq!(tools.calls.load(Ordering::SeqCst), 0);
        session.close().await.unwrap();
        agent.close().await.unwrap();
    })
    .await
    .expect("stopped approval settled");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn allow_rules_answer_approval_only_for_simple_commands_within_the_preset() {
    use CommandMatch::Prefix;
    use CommandRuleDecision::Allow;
    tokio::time::timeout(Duration::from_secs(10), async {
        let tools = Arc::new(RiskTools::default());
        let rules = TestRules::new(vec![rule("cargo test", Prefix, Allow)]);
        let agent = ruled_agent(tools.clone(), rules).await;
        let session = agent
            .create_session(
                config(preset(PermissionPreset::WorkspaceWrite)),
                Default::default(),
            )
            .await
            .unwrap();
        assert_eq!(text(&exec(&session, "cargo test -p x").await), "exec ran");
        assert_eq!(approval_requests(&session).await, 0);
        let approval = session
            .line("main")
            .and_then(|owner| owner.service::<Approval>())
            .unwrap();
        for command in ["cargo test; rm x", "cargo test > out", "cargo testx"] {
            submit_exec(&session, command).await;
            let id = approval_request(&session, command).await;
            approval
                .decide(DecideRequest::new(id.to_owned(), ApprovalDecision::Deny))
                .await
                .unwrap();
            session.idle("main").await.unwrap();
        }
        assert_eq!(approval_requests(&session).await, 3);
        session.close().await.unwrap();

        let session = agent
            .create_session(
                config(preset(PermissionPreset::ReadOnly)),
                Default::default(),
            )
            .await
            .unwrap();
        assert_eq!(
            text(&exec(&session, "cargo test").await),
            "Tool `exec` is not allowed by the read-only preset (starting processes)"
        );
        assert_eq!(tools.calls.load(Ordering::SeqCst), 1);
        session.close().await.unwrap();
        {
            let session = agent
                .create_session(
                    config(PermissionPolicy {
                        preset: PermissionPreset::WorkspaceWrite,
                        ..Default::default()
                    }),
                    Default::default(),
                )
                .await
                .unwrap();
            assert_eq!(text(&exec(&session, "cargo test -p x").await), "exec ran");
            submit_exec(&session, "cargo test; rm x").await;
            let id = approval_request(&session, "cargo test; rm x").await;
            session
                .line("main")
                .and_then(|owner| owner.service::<Approval>())
                .unwrap()
                .decide(DecideRequest::new(id.to_owned(), ApprovalDecision::Deny))
                .await
                .unwrap();
            session.idle("main").await.unwrap();
            assert_eq!(approval_requests(&session).await, 1);
            session.close().await.unwrap();
        }
        agent.close().await.unwrap();
    })
    .await
    .expect("allow rule flow completed");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn deny_rules_match_any_segment_under_every_preset_and_are_read_at_use_time() {
    use CommandMatch::Prefix;
    use CommandRuleDecision::{Allow, Deny};
    tokio::time::timeout(Duration::from_secs(10), async {
        let tools = Arc::new(RiskTools::default());
        let rules = TestRules::new(vec![]);
        let agent = ruled_agent(tools.clone(), rules.clone()).await;
        let session = agent
            .create_session(
                config(preset(PermissionPreset::FullAccess)),
                Default::default(),
            )
            .await
            .unwrap();
        assert_eq!(text(&exec(&session, "git push origin").await), "exec ran");
        rules.set(Some(vec![
            rule("git push", Prefix, Deny),
            rule("git push", Prefix, Allow),
        ]));
        for command in ["git push origin", "echo ok && git push", "x=$(git push)"] {
            let result = exec(&session, command).await;
            assert_eq!(result.is_error, Some(true), "{command}");
            assert_eq!(
                text(&result),
                "Command denied by command rule `git push` (prefix)"
            );
        }
        assert_eq!(text(&exec(&session, "git status").await), "exec ran");
        assert_eq!(tools.calls.load(Ordering::SeqCst), 2);
        session.close().await.unwrap();
        {
            let session = agent
                .create_session(
                    config(PermissionPolicy {
                        preset: PermissionPreset::FullAccess,
                        allowed_tools: vec!["exec".into()],
                        ..Default::default()
                    }),
                    Default::default(),
                )
                .await
                .unwrap();
            assert_eq!(
                exec(&session, "echo ok && git push").await.is_error,
                Some(true)
            );
            assert_eq!(approval_requests(&session).await, 0);
            session.close().await.unwrap();
        }
        assert_eq!(tools.calls.load(Ordering::SeqCst), 2);
        agent.close().await.unwrap();
    })
    .await
    .expect("deny rule flow completed");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_deny_rule_written_while_approval_is_pending_cancels_the_allowed_call() {
    tokio::time::timeout(Duration::from_secs(10), async {
        let tools = Arc::new(RiskTools::default());
        let rules = TestRules::new(vec![]);
        let agent = ruled_agent(tools.clone(), rules.clone()).await;
        let session = agent
            .create_session(
                config(preset(PermissionPreset::WorkspaceWrite)),
                Default::default(),
            )
            .await
            .unwrap();
        submit_exec(&session, "git push").await;
        let id = approval_request(&session, "git push").await;
        rules.set(Some(vec![rule(
            "git push",
            CommandMatch::Exact,
            CommandRuleDecision::Deny,
        )]));
        let approval = session
            .line("main")
            .and_then(|owner| owner.service::<Approval>())
            .unwrap();
        approval
            .decide(DecideRequest::new(id.to_owned(), ApprovalDecision::Allow))
            .await
            .unwrap();
        session.idle("main").await.unwrap();
        let reason = "Command denied by command rule `git push` (exact)";
        assert_eq!(text(&last_result(&session, "main").await), reason);
        assert!(
            branch_events(&session, "main", ..)
                .await
                .unwrap()
                .iter()
                .any(|event| matches!(
                    &event.kind,
                    EventKind::ApprovalCancelled(data)
                        if data.approval_id == id && data.reason == reason
                ))
        );
        assert_eq!(tools.calls.load(Ordering::SeqCst), 0);
        session.close().await.unwrap();
        agent.close().await.unwrap();
    })
    .await
    .expect("recheck flow completed");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unreadable_rules_deny_command_calls_only() {
    tokio::time::timeout(Duration::from_secs(10), async {
        let tools = Arc::new(RiskTools::default());
        let rules = TestRules::new(vec![]);
        rules.set(None);
        let agent = ruled_agent(tools.clone(), rules).await;
        let session = agent
            .create_session(
                config(preset(PermissionPreset::FullAccess)),
                Default::default(),
            )
            .await
            .unwrap();
        assert_eq!(
            text(&exec(&session, "ls").await),
            "Command rules could not be read: invalid rules file"
        );
        assert!(!call(&session, "read").await);
        assert_eq!(tools.calls.load(Ordering::SeqCst), 1);
        session.close().await.unwrap();
        agent.close().await.unwrap();
    })
    .await
    .expect("unreadable rules flow completed");
}

#[derive(Default)]
struct HeldRules {
    hold: std::sync::atomic::AtomicBool,
    entered: Notify,
    release: Notify,
}
impl ReadCommandRules for HeldRules {
    fn rules(&self, _: CancellationToken) -> HostFuture<'_, Vec<CommandRule>> {
        Box::pin(async move {
            if self.hold.load(Ordering::SeqCst) {
                self.entered.notify_one();
                self.release.notified().await;
            }
            Ok(Vec::new())
        })
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_policy_tightened_during_the_rules_read_decides_the_call() {
    tokio::time::timeout(Duration::from_secs(10), async {
        let tools = Arc::new(RiskTools::default());
        let rules = Arc::new(HeldRules::default());
        let agent = ruled_agent(tools.clone(), rules.clone()).await;

        let session = agent
            .create_session(
                config(preset(PermissionPreset::FullAccess)),
                Default::default(),
            )
            .await
            .unwrap();
        rules.hold.store(true, Ordering::SeqCst);
        submit_exec(&session, "ls").await;
        rules.entered.notified().await;
        let permission = session
            .line("main")
            .and_then(|owner| owner.service::<Permission>())
            .unwrap();
        permission
            .update(0, preset(PermissionPreset::ReadOnly))
            .await
            .unwrap();
        rules.release.notify_one();
        session.idle("main").await.unwrap();
        assert_eq!(
            text(&last_result(&session, "main").await),
            "Tool `exec` is not allowed by the read-only preset (starting processes)"
        );
        session.close().await.unwrap();

        for manual in [true, false] {
            rules.hold.store(false, Ordering::SeqCst);
            let session = agent
                .create_session(
                    config(preset(PermissionPreset::WorkspaceWrite)),
                    Default::default(),
                )
                .await
                .unwrap();
            submit_exec(&session, "ls").await;
            let id = approval_request(&session, "ls").await;
            rules.hold.store(true, Ordering::SeqCst);
            let approval = session
                .line("main")
                .and_then(|owner| owner.service::<Approval>())
                .unwrap();
            let permission = session
                .line("main")
                .and_then(|owner| owner.service::<Permission>())
                .unwrap();
            let version = if manual {
                approval
                    .decide(DecideRequest::new(id.to_owned(), ApprovalDecision::Allow))
                    .await
                    .unwrap();
                0
            } else {
                permission
                    .update(0, preset(PermissionPreset::FullAccess))
                    .await
                    .unwrap()
            };
            rules.entered.notified().await;
            permission
                .update(
                    version,
                    PermissionPolicy {
                        preset: PermissionPreset::WorkspaceWrite,
                        allowed_tools: vec![],
                        disallowed_tools: vec!["exec".into()],
                    },
                )
                .await
                .unwrap();
            rules.hold.store(false, Ordering::SeqCst);
            rules.release.notify_one();
            session.idle("main").await.unwrap();
            assert_eq!(
                text(&last_result(&session, "main").await),
                "Tool `exec` is disallowed by the permission policy"
            );
            assert_eq!(tools.calls.load(Ordering::SeqCst), 0);
            session.close().await.unwrap();
        }
        agent.close().await.unwrap();
    })
    .await
    .expect("policy race flow completed");
}

#[derive(Clone)]
enum Advice {
    Allow,
    Ask(&'static str),
    Deny(&'static str),
    None,
    Error,
    Pause,
    Hold,
}

struct DropPermit(Arc<tokio::sync::Semaphore>);
impl Drop for DropPermit {
    fn drop(&mut self) {
        self.0.add_permits(1);
    }
}

struct TestAdvisor {
    label: &'static str,
    answer: Advice,
    asked: Arc<Mutex<Vec<&'static str>>>,
    requests: Arc<Mutex<Vec<AdviceRequest>>>,
    entered: Arc<tokio::sync::Semaphore>,
    dropped: Arc<tokio::sync::Semaphore>,
    release: Arc<Notify>,
}
impl TestAdvisor {
    fn advise(
        &self,
        request: AdviceRequest,
    ) -> BoxFuture<'static, std::result::Result<AdviceReply, rutis::Error>> {
        self.asked.lock().unwrap().push(self.label);
        self.requests.lock().unwrap().push(request);
        self.entered.add_permits(1);
        let answer = self.answer.clone();
        let release = self.release.clone();
        let dropped = self.dropped.clone();
        Box::pin(async move {
            let _dropped = DropPermit(dropped);
            match answer {
                Advice::Pause => {
                    release.notified().await;
                    Ok(AdviceReply::None)
                }
                Advice::Hold => {
                    std::future::pending::<()>().await;
                    Ok(AdviceReply::None)
                }
                Advice::Allow => Ok(AdviceReply::Allow),
                Advice::Ask(reason) => Ok(AdviceReply::Ask {
                    reason: reason.into(),
                }),
                Advice::Deny(reason) => Ok(AdviceReply::Deny {
                    reason: reason.into(),
                }),
                Advice::None => Ok(AdviceReply::None),
                Advice::Error => Err(rutis::Error::msg("the advisor failed")),
            }
        })
    }
}

type Advisor = Arc<
    dyn Fn(AdviceRequest) -> BoxFuture<'static, std::result::Result<AdviceReply, rutis::Error>>
        + Send
        + Sync,
>;

#[derive(Default)]
struct Advised {
    registered: Arc<Mutex<Vec<bool>>>,
    views: Arc<Mutex<Vec<rutis::host::FiberView>>>,
}
impl Advised {
    async fn unload(&self) {
        let view = self
            .views
            .lock()
            .unwrap()
            .last()
            .cloned()
            .expect("an advisor part");
        view.dispose().await.unwrap();
    }
}

struct AdvicePart {
    permission: Key<Permission>,
    entries: Vec<(String, Advisor)>,
    registered: Arc<Mutex<Vec<bool>>>,
}
impl DynPlugin for AdvicePart {
    fn name(&self) -> &str {
        "TestAdvice"
    }
    fn injects(&self) -> Vec<TypeKey> {
        vec![self.permission.erase()]
    }
    fn apply<'a>(&'a self, ctx: &'a rutis::Ctx) -> BoxFuture<'a, rutis::Result<Effect>> {
        Box::pin(async move {
            let permission = ctx.require_at(&self.permission)?;
            for (name, advise) in &self.entries {
                let advise = advise.clone();
                self.registered.lock().unwrap().push(
                    permission
                        .advise(ctx, name.clone(), move |request| advise(request))
                        .is_ok(),
                );
            }
            Ok(Effect::Done)
        })
    }
}

struct AdviceOwner {
    mounted: Mutex<Option<AdvicePart>>,
    injects: Vec<TypeKey>,
    views: Arc<Mutex<Vec<rutis::host::FiberView>>>,
}
impl DynPlugin for AdviceOwner {
    fn name(&self) -> &str {
        "TestAdviceOwner"
    }
    fn injects(&self) -> Vec<TypeKey> {
        self.injects.clone()
    }
    fn apply<'a>(&'a self, ctx: &'a rutis::Ctx) -> BoxFuture<'a, rutis::Result<Effect>> {
        Box::pin(async move {
            let part = self
                .mounted
                .lock()
                .unwrap()
                .take()
                .expect("the owner mounts its part once");
            let view = dim_agent_runtime::mount_active(ctx, part).await?;
            self.views.lock().unwrap().push(view);
            Ok(Effect::Done)
        })
    }
}

async fn advised_agent(
    tools: Arc<RiskTools>,
    rules: Arc<PermissionRules>,
    advisors: Vec<(&'static str, Advisor)>,
) -> (MinimalHost, Advised) {
    let mut builder = AgentBuilder::new(AgentConfig::default());
    builder
        .timeline_store(dim_agent_runtime::TimelineStoreBinding::new(Arc::new(
            MemoryTimelineStore::default(),
        )))
        .session_value(rules);
    prompt_sources::install_fixed(&mut builder, Arc::new(EmptyPromptHost), None);
    defaults::install_with_prompt_capability(&mut builder, ModelProviderPlugin::new);
    defaults::mock_model_hosts(&mut builder);
    defaults::tool_host(&mut builder, tools);
    let mounted = Advised::default();
    let entries: Vec<(String, Advisor)> = advisors
        .into_iter()
        .map(|(name, advise)| (name.to_owned(), advise))
        .collect();
    let registered = mounted.registered.clone();
    let views = mounted.views.clone();
    builder.require_feature(
        Feature::new("TestAdvice").branch("TestAdvice", move |names| {
            Ok(Box::new(AdviceOwner {
                injects: vec![names.key::<Permission>()?.erase()],
                mounted: Mutex::new(Some(AdvicePart {
                    permission: names.key()?,
                    entries: entries.clone(),
                    registered: registered.clone(),
                })),
                views: views.clone(),
            }))
        }),
    );
    let agent = MinimalHost::start(&builder).await.unwrap();
    (agent, mounted)
}

async fn admit(
    approval: &Approval,
    call: AdmitRequest,
    risk: Option<&str>,
    cancel: CancellationToken,
) -> std::result::Result<(), AdmitError> {
    let request = AdmitRequest {
        risk: risk.map(str::to_owned),
        ..call
    };
    tokio::time::timeout(
        Duration::from_secs(10),
        approval.admit(request, cancelled_fn(&cancel)),
    )
    .await
    .expect("the admission did not settle")
}

async fn asked_approval(session: &Session, command: &str) -> String {
    tokio::time::timeout(Duration::from_secs(10), approval_request(session, command))
        .await
        .expect("the call asked for no approval")
}

fn advisor(
    label: &'static str,
    answer: Advice,
    asked: Arc<Mutex<Vec<&'static str>>>,
) -> (Advisor, AdvisorHandles) {
    let handles = AdvisorHandles::default();
    let advisor = Arc::new(TestAdvisor {
        label,
        answer,
        asked,
        requests: handles.requests.clone(),
        entered: handles.entered.clone(),
        dropped: handles.dropped.clone(),
        release: handles.release.clone(),
    });
    let advise: Advisor = Arc::new(move |request| advisor.advise(request));
    (advise, handles)
}

#[derive(Clone)]
struct AdvisorHandles {
    requests: Arc<Mutex<Vec<AdviceRequest>>>,
    entered: Arc<tokio::sync::Semaphore>,
    dropped: Arc<tokio::sync::Semaphore>,
    release: Arc<Notify>,
}
async fn entered(handles: &AdvisorHandles) {
    tokio::time::timeout(Duration::from_secs(10), handles.entered.acquire())
        .await
        .expect("the advisor did not run")
        .unwrap()
        .forget();
}
async fn dropped(handles: &AdvisorHandles) {
    tokio::time::timeout(Duration::from_secs(10), handles.dropped.acquire())
        .await
        .expect("the advisor future was not dropped")
        .unwrap()
        .forget();
}
impl Default for AdvisorHandles {
    fn default() -> Self {
        Self {
            requests: Arc::default(),
            entered: Arc::new(tokio::sync::Semaphore::new(0)),
            dropped: Arc::new(tokio::sync::Semaphore::new(0)),
            release: Arc::default(),
        }
    }
}

fn exec_call(command: &str) -> AdmitRequest {
    let mut input = JsonObject::new();
    input.insert("command".into(), command.to_owned().into());
    AdmitRequest::new(
        ApprovalCallData {
            name: "exec".into(),
            input,
        },
        BranchSource::Tool {
            turn_id: "turn".into(),
            request_id: "request".into(),
            call_id: "call".into(),
        },
        None,
    )
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn advisors_are_asked_in_name_order_and_an_ask_refines_an_allow() {
    let asked = Arc::new(Mutex::new(Vec::new()));
    let (alpha, alpha_handles) = advisor("alpha", Advice::Ask("alpha asks"), asked.clone());
    let (mid, _) = advisor("mid", Advice::None, asked.clone());
    let (zeta, _) = advisor("zeta", Advice::Allow, asked.clone());
    let (agent, _mounted) = advised_agent(
        Arc::new(RiskTools::default()),
        Arc::new(PermissionRules::empty()),
        vec![("zeta", zeta), ("alpha", alpha), ("mid", mid)],
    )
    .await;
    let session = agent
        .create_session(
            config(preset(PermissionPreset::FullAccess)),
            Default::default(),
        )
        .await
        .unwrap();
    let approval = session
        .line("main")
        .and_then(|owner| owner.service::<Approval>())
        .unwrap();
    let admitted = tokio::spawn({
        let approval = approval.clone();
        async move {
            approval
                .admit(
                    AdmitRequest {
                        risk: Some("execute_process".into()),
                        ..exec_call("ls")
                    },
                    cancelled_fn(&CancellationToken::new()),
                )
                .await
        }
    });
    let request = asked_approval(&session, "ls").await;
    let reason = branch_events(&session, "main", ..)
        .await
        .unwrap()
        .iter()
        .find_map(|event| match &event.kind {
            EventKind::ApprovalRequest(data) if data.approval_id == request => {
                Some(data.reason.clone())
            }
            _ => None,
        })
        .unwrap();
    assert_eq!(reason, "alpha asks", "the first ask's reason is used");
    approval
        .decide(DecideRequest::new(
            request.to_owned(),
            ApprovalDecision::Allow,
        ))
        .await
        .unwrap();
    admitted.await.unwrap().unwrap();
    assert_eq!(*asked.lock().unwrap(), ["alpha", "mid", "zeta"]);
    {
        let requests = alpha_handles.requests.lock().unwrap();
        assert_eq!(requests.len(), 1);
        let request = &requests[0];
        assert_eq!(request.call.name, "exec");
        assert_eq!(
            request.call.input.get("command").and_then(|v| v.as_str()),
            Some("ls")
        );
        assert_eq!(request.risk.as_deref(), Some("execute_process"));
        assert_eq!(request.decision, Decision::Allow);
        assert!(matches!(
            &request.source,
            BranchSource::Tool { call_id, .. } if call_id == "call"
        ));
    }
    session.close().await.unwrap();
    agent.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn full_access_keeps_advisor_questions_without_repeating_advice() {
    let asked = Arc::new(Mutex::new(Vec::new()));
    let (hooks, _) = advisor(
        "hooks",
        Advice::Ask("explicit review required"),
        asked.clone(),
    );
    let (agent, _mounted) = advised_agent(
        Arc::new(RiskTools::default()),
        Arc::new(PermissionRules::empty()),
        vec![("hooks", hooks)],
    )
    .await;
    let session = agent
        .create_session(
            config(preset(PermissionPreset::WorkspaceWrite)),
            Default::default(),
        )
        .await
        .unwrap();
    let approval = session
        .line("main")
        .and_then(|owner| owner.service::<Approval>())
        .unwrap();
    let mut admitted = tokio::spawn({
        let approval = approval.clone();
        async move {
            approval
                .admit(
                    AdmitRequest {
                        risk: Some("execute_process".into()),
                        ..exec_call("ls")
                    },
                    cancelled_fn(&CancellationToken::new()),
                )
                .await
        }
    });
    let request = asked_approval(&session, "ls").await;
    session
        .line("main")
        .and_then(|owner| owner.service::<Permission>())
        .unwrap()
        .update(0, preset(PermissionPreset::FullAccess))
        .await
        .unwrap();
    assert!(
        tokio::time::timeout(Duration::from_millis(100), &mut admitted)
            .await
            .is_err()
    );
    approval
        .decide(DecideRequest::new(
            request.to_owned(),
            ApprovalDecision::Allow,
        ))
        .await
        .unwrap();
    admitted.await.unwrap().unwrap();
    assert_eq!(*asked.lock().unwrap(), ["hooks"]);
    session.close().await.unwrap();
    agent.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_policy_change_during_advice_does_not_leave_a_stale_question() {
    let asked = Arc::new(Mutex::new(Vec::new()));
    let (hooks, handles) = advisor("hooks", Advice::Pause, asked.clone());
    let (agent, _mounted) = advised_agent(
        Arc::new(RiskTools::default()),
        Arc::new(PermissionRules::empty()),
        vec![("hooks", hooks)],
    )
    .await;
    let session = agent
        .create_session(
            config(preset(PermissionPreset::WorkspaceWrite)),
            Default::default(),
        )
        .await
        .unwrap();
    let approval = session
        .line("main")
        .and_then(|owner| owner.service::<Approval>())
        .unwrap();
    let admitted = tokio::spawn({
        let approval = approval.clone();
        async move {
            approval
                .admit(
                    AdmitRequest {
                        risk: Some("execute_process".into()),
                        ..exec_call("ls")
                    },
                    cancelled_fn(&CancellationToken::new()),
                )
                .await
        }
    });
    entered(&handles).await;
    session
        .line("main")
        .and_then(|owner| owner.service::<Permission>())
        .unwrap()
        .update(0, preset(PermissionPreset::FullAccess))
        .await
        .unwrap();
    handles.release.notify_one();
    tokio::time::timeout(Duration::from_secs(10), admitted)
        .await
        .expect("the policy change before request registration was lost")
        .unwrap()
        .unwrap();
    if let Some(request) = approval.pending().into_iter().next() {
        panic!("stale approval: {request:?}")
    }
    assert_eq!(*asked.lock().unwrap(), ["hooks"]);
    session.close().await.unwrap();
    agent.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_allow_advice_admits_a_call_the_preset_would_ask_about() {
    let asked = Arc::new(Mutex::new(Vec::new()));
    let (hooks, handles) = advisor("hooks", Advice::Allow, asked.clone());
    let (agent, _mounted) = advised_agent(
        Arc::new(RiskTools::default()),
        Arc::new(PermissionRules::empty()),
        vec![("hooks", hooks)],
    )
    .await;
    let session = agent
        .create_session(
            config(preset(PermissionPreset::WorkspaceWrite)),
            Default::default(),
        )
        .await
        .unwrap();
    let approval = session
        .line("main")
        .and_then(|owner| owner.service::<Approval>())
        .unwrap();
    admit(
        &approval,
        exec_call("ls"),
        Some("execute_process"),
        CancellationToken::new(),
    )
    .await
    .unwrap();
    assert_eq!(
        approval_requests(&session).await,
        0,
        "an allowed call asked for approval"
    );
    assert_eq!(*asked.lock().unwrap(), ["hooks"]);
    assert!(matches!(
        handles.requests.lock().unwrap()[0].decision,
        Decision::Ask { .. }
    ));
    session.close().await.unwrap();
    agent.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_deny_advice_wins_over_an_allow_and_an_ask() {
    let asked = Arc::new(Mutex::new(Vec::new()));
    let (alpha, _) = advisor("alpha", Advice::Deny("alpha denies"), asked.clone());
    let (mid, _) = advisor("mid", Advice::Allow, asked.clone());
    let (zeta, _) = advisor("zeta", Advice::Deny("zeta denies"), asked.clone());
    let (agent, _mounted) = advised_agent(
        Arc::new(RiskTools::default()),
        Arc::new(PermissionRules::empty()),
        vec![("zeta", zeta), ("mid", mid), ("alpha", alpha)],
    )
    .await;
    let session = agent
        .create_session(
            config(preset(PermissionPreset::FullAccess)),
            Default::default(),
        )
        .await
        .unwrap();
    let approval = session
        .line("main")
        .and_then(|owner| owner.service::<Approval>())
        .unwrap();
    let error = admit(
        &approval,
        exec_call("ls"),
        Some("execute_process"),
        CancellationToken::new(),
    )
    .await
    .expect_err("a deny advice denies the call");
    assert_eq!(error.to_string(), "alpha denies");
    assert_eq!(approval_requests(&session).await, 0);
    session.close().await.unwrap();
    agent.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_second_registration_of_the_same_name_fails() {
    let asked = Arc::new(Mutex::new(Vec::new()));
    let (first, _) = advisor("first", Advice::Allow, asked.clone());
    let (second, _) = advisor("second", Advice::Allow, asked.clone());
    let (agent, mounted) = advised_agent(
        Arc::new(RiskTools::default()),
        Arc::new(PermissionRules::empty()),
        vec![("hooks", first), ("hooks", second)],
    )
    .await;
    let session = agent
        .create_session(
            config(preset(PermissionPreset::FullAccess)),
            Default::default(),
        )
        .await
        .unwrap();
    let _ = session
        .line("main")
        .and_then(|owner| owner.service::<Permission>())
        .unwrap();
    assert_eq!(*mounted.registered.lock().unwrap(), [true, false]);
    session.close().await.unwrap();
    agent.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_registration_is_withdrawn_when_its_part_unloads() {
    let asked = Arc::new(Mutex::new(Vec::new()));
    let (hooks, _handles) = advisor("hooks", Advice::Allow, asked.clone());
    let (agent, mounted) = advised_agent(
        Arc::new(RiskTools::default()),
        Arc::new(PermissionRules::empty()),
        vec![("hooks", hooks)],
    )
    .await;
    let session = agent
        .create_session(
            config(preset(PermissionPreset::WorkspaceWrite)),
            Default::default(),
        )
        .await
        .unwrap();
    let approval = session
        .line("main")
        .and_then(|owner| owner.service::<Approval>())
        .unwrap();
    admit(
        &approval,
        exec_call("ls"),
        Some("execute_process"),
        CancellationToken::new(),
    )
    .await
    .unwrap();
    assert_eq!(approval_requests(&session).await, 0);
    mounted.unload().await;
    let admitted = tokio::spawn({
        let approval = approval.clone();
        async move {
            approval
                .admit(
                    AdmitRequest {
                        risk: Some("execute_process".into()),
                        ..exec_call("pwd")
                    },
                    cancelled_fn(&CancellationToken::new()),
                )
                .await
        }
    });
    let request = asked_approval(&session, "pwd").await;
    approval
        .decide(DecideRequest::new(
            request.to_owned(),
            ApprovalDecision::Deny,
        ))
        .await
        .unwrap();
    assert!(admitted.await.unwrap().is_err());
    assert_eq!(
        *asked.lock().unwrap(),
        ["hooks"],
        "the withdrawn advisor was asked again"
    );
    session.close().await.unwrap();
    agent.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn advisors_are_not_asked_when_the_policy_denies() {
    let asked = Arc::new(Mutex::new(Vec::new()));
    let (hooks, _handles) = advisor("hooks", Advice::Allow, asked.clone());
    let (agent, _mounted) = advised_agent(
        Arc::new(RiskTools::default()),
        Arc::new(PermissionRules::empty()),
        vec![("hooks", hooks)],
    )
    .await;
    for (policy, reason) in [
        (
            PermissionPolicy {
                preset: PermissionPreset::FullAccess,
                disallowed_tools: vec!["exec".into()],
                ..Default::default()
            },
            "Tool `exec` is disallowed by the permission policy",
        ),
        (
            preset(PermissionPreset::ReadOnly),
            "Tool `exec` is not allowed by the read-only preset (starting processes)",
        ),
    ] {
        let session = agent
            .create_session(config(policy.clone()), Default::default())
            .await
            .unwrap();
        let approval = session
            .line("main")
            .and_then(|owner| owner.service::<Approval>())
            .unwrap();
        let error = approval
            .admit(
                AdmitRequest {
                    risk: Some("execute_process".into()),
                    ..exec_call("ls")
                },
                cancelled_fn(&CancellationToken::new()),
            )
            .await
            .expect_err("the policy denies the call");
        assert!(
            matches!(
                &error,
                AdmitError::Denied { reason: message } if *message == reason
            ),
            "the admission did not fail as the policy's own decision: {error}"
        );
        assert_eq!(approval_requests(&session).await, 0);
        session.close().await.unwrap();
    }
    assert!(
        asked.lock().unwrap().is_empty(),
        "a denied call asked an advisor"
    );
    agent.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn advisors_are_not_asked_when_a_command_rule_denies() {
    let asked = Arc::new(Mutex::new(Vec::new()));
    let (hooks, _handles) = advisor("hooks", Advice::Allow, asked.clone());
    let rules = TestRules::new(vec![rule(
        "rm -rf",
        CommandMatch::Exact,
        CommandRuleDecision::Deny,
    )]);
    let (agent, _mounted) = advised_agent(
        Arc::new(RiskTools::default()),
        Arc::new(PermissionRules::new(rules)),
        vec![("hooks", hooks)],
    )
    .await;
    let session = agent
        .create_session(
            config(preset(PermissionPreset::WorkspaceWrite)),
            Default::default(),
        )
        .await
        .unwrap();
    let approval = session
        .line("main")
        .and_then(|owner| owner.service::<Approval>())
        .unwrap();
    let error = approval
        .admit(
            AdmitRequest {
                risk: Some("execute_process".into()),
                ..exec_call("rm -rf")
            },
            cancelled_fn(&CancellationToken::new()),
        )
        .await
        .expect_err("the command rule denies the call");
    assert_eq!(
        error.to_string(),
        "Command denied by command rule `rm -rf` (exact)"
    );
    assert!(
        asked.lock().unwrap().is_empty(),
        "a denied call asked an advisor"
    );
    session.close().await.unwrap();
    agent.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn advisors_are_not_asked_on_the_recheck_after_an_answer() {
    let asked = Arc::new(Mutex::new(Vec::new()));
    let (hooks, _handles) = advisor("hooks", Advice::None, asked.clone());
    let (agent, _mounted) = advised_agent(
        Arc::new(RiskTools::default()),
        Arc::new(PermissionRules::empty()),
        vec![("hooks", hooks)],
    )
    .await;
    let session = agent
        .create_session(
            config(preset(PermissionPreset::WorkspaceWrite)),
            Default::default(),
        )
        .await
        .unwrap();
    let approval = session
        .line("main")
        .and_then(|owner| owner.service::<Approval>())
        .unwrap();
    let admitted = tokio::spawn({
        let approval = approval.clone();
        async move {
            approval
                .admit(
                    AdmitRequest {
                        risk: Some("execute_process".into()),
                        ..exec_call("ls")
                    },
                    cancelled_fn(&CancellationToken::new()),
                )
                .await
        }
    });
    let request = asked_approval(&session, "ls").await;
    approval
        .decide(DecideRequest::new(
            request.to_owned(),
            ApprovalDecision::Allow,
        ))
        .await
        .unwrap();
    admitted.await.unwrap().unwrap();
    assert_eq!(
        *asked.lock().unwrap(),
        ["hooks"],
        "the recheck asked the advisor again"
    );
    session.close().await.unwrap();
    agent.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_advisor_error_counts_as_none() {
    let asked = Arc::new(Mutex::new(Vec::new()));
    let (allow, _) = advisor("allow", Advice::Allow, asked.clone());
    let (broken, _) = advisor("broken", Advice::Error, asked.clone());
    let (agent, _mounted) = advised_agent(
        Arc::new(RiskTools::default()),
        Arc::new(PermissionRules::empty()),
        vec![("broken", broken), ("allow", allow)],
    )
    .await;
    let session = agent
        .create_session(
            config(preset(PermissionPreset::WorkspaceWrite)),
            Default::default(),
        )
        .await
        .unwrap();
    let approval = session
        .line("main")
        .and_then(|owner| owner.service::<Approval>())
        .unwrap();
    admit(
        &approval,
        exec_call("ls"),
        Some("execute_process"),
        CancellationToken::new(),
    )
    .await
    .expect("the allow advice admits the call");
    assert_eq!(approval_requests(&session).await, 0);
    session.close().await.unwrap();
    agent.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancelling_the_batch_fails_the_admission_and_the_advisor_sees_it() {
    let asked = Arc::new(Mutex::new(Vec::new()));
    let (hooks, handles) = advisor("hooks", Advice::Hold, asked.clone());
    let (agent, _mounted) = advised_agent(
        Arc::new(RiskTools::default()),
        Arc::new(PermissionRules::empty()),
        vec![("hooks", hooks)],
    )
    .await;
    let session = agent
        .create_session(
            config(preset(PermissionPreset::FullAccess)),
            Default::default(),
        )
        .await
        .unwrap();
    let approval = session
        .line("main")
        .and_then(|owner| owner.service::<Approval>())
        .unwrap();
    let cancel = CancellationToken::new();
    let admitted = tokio::spawn({
        let approval = approval.clone();
        let cancel = cancel.clone();
        async move {
            approval
                .admit(
                    AdmitRequest {
                        risk: Some("execute_process".into()),
                        ..exec_call("ls")
                    },
                    cancelled_fn(&cancel),
                )
                .await
        }
    });
    entered(&handles).await;
    cancel.cancel();
    dropped(&handles).await;
    let error = tokio::time::timeout(Duration::from_secs(10), admitted)
        .await
        .expect("the cancelled admission settles")
        .unwrap()
        .expect_err("the admission was cancelled");
    assert!(
        matches!(error, AdmitError::Cancelled { .. }),
        "the admission did not fail as cancelled: {error}"
    );
    session.close().await.unwrap();
    agent.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancelling_the_batch_drops_an_advice_that_never_answers() {
    let asked = Arc::new(Mutex::new(Vec::new()));
    let (hooks, handles) = advisor("hooks", Advice::Hold, asked.clone());
    let (agent, _mounted) = advised_agent(
        Arc::new(RiskTools::default()),
        Arc::new(PermissionRules::empty()),
        vec![("hooks", hooks)],
    )
    .await;
    let session = agent
        .create_session(
            config(preset(PermissionPreset::FullAccess)),
            Default::default(),
        )
        .await
        .unwrap();
    let approval = session
        .line("main")
        .and_then(|owner| owner.service::<Approval>())
        .unwrap();
    let cancel = CancellationToken::new();
    let admitted = tokio::spawn({
        let approval = approval.clone();
        let cancel = cancel.clone();
        async move {
            approval
                .admit(
                    AdmitRequest {
                        risk: Some("execute_process".into()),
                        ..exec_call("ls")
                    },
                    cancelled_fn(&cancel),
                )
                .await
        }
    });
    entered(&handles).await;
    cancel.cancel();
    dropped(&handles).await;
    let error = tokio::time::timeout(Duration::from_secs(10), admitted)
        .await
        .expect("the admission waited for an advice that never answers")
        .unwrap()
        .expect_err("the admission was cancelled");
    assert!(
        matches!(error, AdmitError::Cancelled { .. }),
        "the admission did not fail as cancelled: {error}"
    );
    assert_eq!(approval_requests(&session).await, 0);
    session.close().await.unwrap();
    agent.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_advisor_withdrawn_while_its_advice_is_pending_counts_as_none() {
    let asked = Arc::new(Mutex::new(Vec::new()));
    let (hooks, handles) = advisor("hooks", Advice::Hold, asked.clone());
    let (agent, mounted) = advised_agent(
        Arc::new(RiskTools::default()),
        Arc::new(PermissionRules::empty()),
        vec![("hooks", hooks)],
    )
    .await;
    let session = agent
        .create_session(
            config(preset(PermissionPreset::WorkspaceWrite)),
            Default::default(),
        )
        .await
        .unwrap();
    let approval = session
        .line("main")
        .and_then(|owner| owner.service::<Approval>())
        .unwrap();
    let admitted = tokio::spawn({
        let approval = approval.clone();
        async move {
            approval
                .admit(
                    AdmitRequest {
                        risk: Some("execute_process".into()),
                        ..exec_call("ls")
                    },
                    cancelled_fn(&CancellationToken::new()),
                )
                .await
        }
    });
    entered(&handles).await;
    mounted.unload().await;
    let request = asked_approval(&session, "ls").await;
    approval
        .decide(DecideRequest::new(
            request.to_owned(),
            ApprovalDecision::Deny,
        ))
        .await
        .unwrap();
    assert!(admitted.await.unwrap().is_err());
    assert_eq!(*asked.lock().unwrap(), ["hooks"]);
    session.close().await.unwrap();
    agent.close().await.unwrap();
}

struct RotationLookup;
impl dim_agent_capabilities::tool_registry::ToolHandler for RotationLookup {
    fn execute(
        &self,
        _: ToolCall,
        _: ToolExecutionContext,
        _: CancellationToken,
    ) -> HostFuture<'_, ToolResult> {
        Box::pin(async move { Ok(ToolResult::text("looked up")) })
    }
}

struct MutableServed {
    rotated: Arc<AtomicBool>,
}
impl dim_agent_capabilities::tool_registry::ToolProvider for MutableServed {
    fn sets(&self) -> Vec<Arc<dim_agent_capabilities::tool_registry::ToolSourceSet>> {
        let rotated = self.rotated.load(Ordering::SeqCst);
        let mut definition = definition(
            "lookup",
            "Look up an item",
            serde_json::json!({"type": "object"}),
        );
        if !rotated {
            definition.metadata = Some(ToolMetadata {
                mcp_server_id: Some("server".into()),
                mcp_original_tool_name: Some("lookup_item".into()),
                ..Default::default()
            });
        }
        vec![Arc::new(
            dim_agent_capabilities::tool_registry::ToolSourceSet {
                key: "served".into(),
                version: if rotated { "2" } else { "1" }.into(),
                tools: vec![Arc::new(
                    dim_agent_capabilities::tool_registry::ToolContribution {
                        definition,
                        handler: Arc::new(RotationLookup),
                    },
                )],
            },
        )]
    }
}

struct RotationServed {
    rotated: Arc<AtomicBool>,
    captured: Arc<Mutex<Option<Arc<dim_agent_capabilities::tool_registry::ToolRegistry>>>>,
    registry: Key<dim_agent_capabilities::tool_registry::ToolRegistry>,
}
impl DynPlugin for RotationServed {
    fn name(&self) -> &str {
        "RotationServed"
    }
    fn injects(&self) -> Vec<TypeKey> {
        vec![self.registry.erase()]
    }
    fn apply<'a>(
        &'a self,
        ctx: &'a rutis::Ctx,
    ) -> Pin<Box<dyn Future<Output = rutis::Result<Effect>> + Send + 'a>> {
        Box::pin(async move {
            let registry = ctx.require_at(&self.registry)?;
            dim_agent_capabilities::tool_registry::ToolRegistry::register_source(
                &registry,
                ctx,
                "served",
                Arc::new(MutableServed {
                    rotated: self.rotated.clone(),
                }),
            )?;
            *self.captured.lock().unwrap() = Some(registry);
            Ok(Effect::Done)
        })
    }
}

struct RotatingModel {
    rotated: Arc<AtomicBool>,
    registry: Arc<Mutex<Option<Arc<dim_agent_capabilities::tool_registry::ToolRegistry>>>>,
}
impl ModelDriver for RotatingModel {
    fn invoke(
        &self,
        request: Arc<ModelRequest>,
        connection: ModelConnection,
        cancel: CancellationToken,
    ) -> HostFuture<'_, ModelStream> {
        self.rotated.store(true, Ordering::SeqCst);
        if let Some(registry) = self.registry.lock().unwrap().as_ref() {
            let _ = registry.declarations();
        }
        dim_agent_capabilities::adapters::EchoModel.invoke(request, connection, cancel)
    }
}

async fn rotation_agent(
    rotated: Arc<AtomicBool>,
    registry: Arc<Mutex<Option<Arc<dim_agent_capabilities::tool_registry::ToolRegistry>>>>,
) -> MinimalHost {
    let mut builder = AgentBuilder::new(AgentConfig::default());
    builder.timeline_store(dim_agent_runtime::TimelineStoreBinding::new(Arc::new(
        MemoryTimelineStore::default(),
    )));
    defaults::install(&mut builder);
    defaults::mock_model_hosts_with_model(
        &mut builder,
        dim_agent_capabilities::history::HistoryRenderer::default(),
        Arc::new(RotatingModel {
            rotated: rotated.clone(),
            registry: registry.clone(),
        }),
    );
    defaults::tool_host(&mut builder, Arc::new(RiskTools::default()));
    builder.require_feature(Feature::new("RotationServed").session(
        "RotationServed",
        move |names| {
            Ok(Box::new(RotationServed {
                rotated: rotated.clone(),
                captured: registry.clone(),
                registry: names.key()?,
            }))
        },
    ));
    MinimalHost::start(&builder).await.unwrap()
}

fn rotation_policy() -> PermissionPolicy {
    PermissionPolicy {
        preset: PermissionPreset::WorkspaceWrite,
        allowed_tools: vec![dim_agent_capabilities::mcp_names::legacy(
            "server",
            "lookup_item",
        )],
        disallowed_tools: vec![],
    }
}

fn rotation_deny_policy() -> PermissionPolicy {
    PermissionPolicy {
        preset: PermissionPreset::WorkspaceWrite,
        allowed_tools: vec![],
        disallowed_tools: vec![dim_agent_capabilities::mcp_names::legacy(
            "server",
            "lookup_item",
        )],
    }
}

async fn any_approval(session: &Session) -> String {
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let found = branch_events(session, "main", ..)
                .await
                .unwrap()
                .iter()
                .find_map(|event| match &event.kind {
                    EventKind::ApprovalRequest(data) => Some(data.approval_id.clone()),
                    _ => None,
                });
            if let Some(id) = found {
                return id;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the call asked for no approval")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_bound_call_keeps_its_saved_verdict_when_the_registry_rotates_before_admission() {
    tokio::time::timeout(Duration::from_secs(10), async {
        let rotated = Arc::new(AtomicBool::new(false));
        let registry = Arc::new(Mutex::new(None));
        let agent = rotation_agent(rotated.clone(), registry).await;
        let session = agent
            .create_session(
                config(preset(PermissionPreset::WorkspaceWrite)),
                Default::default(),
            )
            .await
            .unwrap();
        session
            .line("main")
            .and_then(|line| line.service::<Permission>())
            .unwrap()
            .update(0, rotation_policy())
            .await
            .unwrap();
        session
            .submit("tool:lookup {}".into(), InputMode::Queue, "main")
            .await
            .unwrap();
        session.idle("main").await.unwrap();
        assert!(
            rotated.load(Ordering::SeqCst),
            "the model rotated the registry"
        );
        assert_eq!(approval_requests(&session).await, 0);
        assert_eq!(text(&last_result(&session, "main").await), "looked up");
        session.close().await.unwrap();
        agent.close().await.unwrap();

        let rotated = Arc::new(AtomicBool::new(false));
        let registry = Arc::new(Mutex::new(None));
        let agent = rotation_agent(rotated.clone(), registry).await;
        let session = agent
            .create_session(config(rotation_deny_policy()), Default::default())
            .await
            .unwrap();
        session
            .submit("tool:lookup {}".into(), InputMode::Queue, "main")
            .await
            .unwrap();
        session.idle("main").await.unwrap();
        assert!(
            rotated.load(Ordering::SeqCst),
            "the model rotated the registry"
        );
        assert_eq!(approval_requests(&session).await, 0);
        let result = last_result(&session, "main").await;
        assert_eq!(result.is_error, Some(true));
        assert!(
            text(&result).contains("disallowed"),
            "the deny settled with its own reason: {}",
            text(&result)
        );
        session.close().await.unwrap();
        agent.close().await.unwrap();
    })
    .await
    .expect("the bound call ran under its pre-rotation verdict");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_pending_approval_keeps_its_saved_verdict_when_the_registry_rotates() {
    tokio::time::timeout(Duration::from_secs(10), async {
        let rotated = Arc::new(AtomicBool::new(false));
        let registry = Arc::new(Mutex::new(None));
        let agent = rotation_agent(rotated.clone(), registry).await;
        let session = agent
            .create_session(
                config(preset(PermissionPreset::WorkspaceWrite)),
                Default::default(),
            )
            .await
            .unwrap();
        session
            .submit("tool:lookup {}".into(), InputMode::Queue, "main")
            .await
            .unwrap();
        let request = any_approval(&session).await;
        assert!(
            rotated.load(Ordering::SeqCst),
            "the model rotated the registry"
        );
        session
            .line("main")
            .and_then(|line| line.service::<Permission>())
            .unwrap()
            .update(0, rotation_policy())
            .await
            .unwrap();
        session.idle("main").await.unwrap();
        assert_eq!(text(&last_result(&session, "main").await), "looked up");
        assert_eq!(
            session
                .line("main")
                .and_then(|line| line.service::<Approval>())
                .unwrap()
                .decide(DecideRequest::new(&request, ApprovalDecision::Allow))
                .await,
            Err(dim_agent_capabilities::approval::DecideError::Unknown)
        );
        session.close().await.unwrap();
        agent.close().await.unwrap();

        let rotated = Arc::new(AtomicBool::new(false));
        let registry = Arc::new(Mutex::new(None));
        let agent = rotation_agent(rotated.clone(), registry).await;
        let session = agent
            .create_session(
                config(preset(PermissionPreset::WorkspaceWrite)),
                Default::default(),
            )
            .await
            .unwrap();
        session
            .submit("tool:lookup {}".into(), InputMode::Queue, "main")
            .await
            .unwrap();
        let request = any_approval(&session).await;
        assert!(
            rotated.load(Ordering::SeqCst),
            "the model rotated the registry"
        );
        session
            .line("main")
            .and_then(|line| line.service::<Permission>())
            .unwrap()
            .update(0, rotation_deny_policy())
            .await
            .unwrap();
        session.idle("main").await.unwrap();
        let result = last_result(&session, "main").await;
        assert_eq!(result.is_error, Some(true));
        assert!(
            text(&result).contains("disallowed"),
            "the deny settled with its own reason: {}",
            text(&result)
        );
        assert_eq!(
            session
                .line("main")
                .and_then(|line| line.service::<Approval>())
                .unwrap()
                .decide(DecideRequest::new(&request, ApprovalDecision::Allow))
                .await,
            Err(dim_agent_capabilities::approval::DecideError::Unknown)
        );
        session.close().await.unwrap();
        agent.close().await.unwrap();
    })
    .await
    .expect("the pending approval settled by the rule it was saved for");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn closing_or_reloading_permission_or_approval_returns_closed() {
    struct BlockingRules {
        entered: Arc<tokio::sync::Semaphore>,
        release: Arc<Notify>,
    }
    impl ReadCommandRules for BlockingRules {
        fn rules(&self, cancel: CancellationToken) -> HostFuture<'_, Vec<CommandRule>> {
            let entered = self.entered.clone();
            let release = self.release.clone();
            Box::pin(async move {
                entered.add_permits(1);
                tokio::select! {
                    _ = release.notified() => Ok(Vec::new()),
                    _ = cancel.cancelled() => Err(HostError::Cancelled("rules read cancelled".into())),
                }
            })
        }
    }

    let asked = Arc::new(Mutex::new(Vec::new()));
    let (hooks, _) = advisor("hooks", Advice::Ask("hook asked"), asked.clone());
    let rules_entered = Arc::new(tokio::sync::Semaphore::new(0));
    let rules_release = Arc::new(Notify::new());
    let rules = Arc::new(PermissionRules::new(Arc::new(BlockingRules {
        entered: rules_entered.clone(),
        release: rules_release.clone(),
    })));
    let (agent, _mounted) = advised_agent(
        Arc::new(RiskTools::default()),
        rules,
        vec![("hooks", hooks)],
    )
    .await;
    let session = agent
        .create_session(
            config(preset(PermissionPreset::FullAccess)),
            Default::default(),
        )
        .await
        .unwrap();
    let permission = session
        .line("main")
        .and_then(|owner| owner.service::<Permission>())
        .unwrap();
    let call = exec_call("ls").call;
    let source = BranchSource::Tool {
        turn_id: "turn".into(),
        request_id: "request".into(),
        call_id: "call".into(),
    };

    let plain = tokio::spawn({
        let permission = permission.clone();
        let call = call.clone();
        async move {
            permission
                .decide(
                    DecisionRequest {
                        call,
                        risk: Some("execute_process".into()),
                    },
                    cancelled_fn(&CancellationToken::new()),
                )
                .await
        }
    });
    tokio::time::timeout(Duration::from_secs(5), rules_entered.acquire())
        .await
        .expect("decide entered rules read")
        .unwrap()
        .forget();
    rules_release.notify_one();
    assert_eq!(plain.await.unwrap(), Ok(Decision::Allow));
    assert!(
        asked.lock().unwrap().is_empty(),
        "permission.decide must not invoke registered advisors"
    );

    let admission = tokio::spawn({
        let permission = permission.clone();
        let call = call.clone();
        let source = source.clone();
        async move {
            permission
                .admit_decision(
                    AdmitDecisionRequest {
                        call,
                        risk: Some("execute_process".into()),
                        source,
                    },
                    cancelled_fn(&CancellationToken::new()),
                )
                .await
        }
    });
    tokio::time::timeout(Duration::from_secs(5), rules_entered.acquire())
        .await
        .expect("admit_decision entered rules read")
        .unwrap()
        .forget();
    rules_release.notify_one();
    let reply = admission.await.unwrap().unwrap();
    assert_eq!(
        reply.decision,
        Decision::Ask {
            reason: "hook asked".into()
        }
    );
    assert!(reply.advisor_approval);
    assert_eq!(*asked.lock().unwrap(), ["hooks"]);

    let in_flight_decide = tokio::spawn({
        let permission = permission.clone();
        let call = call.clone();
        async move {
            permission
                .decide(
                    DecisionRequest {
                        call,
                        risk: Some("execute_process".into()),
                    },
                    cancelled_fn(&CancellationToken::new()),
                )
                .await
        }
    });
    tokio::time::timeout(Duration::from_secs(5), rules_entered.acquire())
        .await
        .expect("decide blocked on rules read")
        .unwrap()
        .forget();
    let approval = session
        .line("main")
        .and_then(|owner| owner.service::<Approval>())
        .unwrap();
    let in_flight_admit = tokio::spawn({
        let approval = approval.clone();
        async move {
            approval
                .admit(
                    AdmitRequest {
                        risk: Some("network".into()),
                        ..exec_call("curl")
                    },
                    cancelled_fn(&CancellationToken::new()),
                )
                .await
        }
    });
    asked_approval(&session, "curl").await;
    session.close().await.unwrap();

    assert_eq!(
        tokio::time::timeout(Duration::from_secs(5), in_flight_decide)
            .await
            .expect("decide settles on close")
            .unwrap(),
        Err(DecisionError::Closed)
    );
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(5), in_flight_admit)
            .await
            .expect("admit settles on close")
            .unwrap(),
        Err(AdmitError::Closed)
    );
    assert_eq!(
        permission
            .decide(
                DecisionRequest {
                    call: call.clone(),
                    risk: Some("network".into()),
                },
                cancelled_fn(&CancellationToken::new()),
            )
            .await,
        Err(DecisionError::Closed)
    );
    assert_eq!(
        permission
            .admit_decision(
                AdmitDecisionRequest {
                    call,
                    risk: Some("network".into()),
                    source,
                },
                cancelled_fn(&CancellationToken::new()),
            )
            .await,
        Err(DecisionError::Closed)
    );
    assert_eq!(
        approval
            .admit(
                AdmitRequest {
                    risk: Some("network".into()),
                    ..exec_call("after-close")
                },
                cancelled_fn(&CancellationToken::new()),
            )
            .await,
        Err(AdmitError::Closed)
    );
    agent.close().await.unwrap();
}

#[cfg(unix)]
#[path = "permission_flow/worktrees.rs"]
mod worktrees;
