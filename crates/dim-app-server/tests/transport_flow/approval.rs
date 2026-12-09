use super::*;
use dim_agent_capabilities::approval::{AdmitRequest, Approval, DecideRequest};
use dim_agent_capabilities::permission::{PermissionRules, ReadCommandRules};

fn never_cancelled() -> dim_agent_capabilities::host::CancelledFn {
    std::sync::Arc::new(|| Box::pin(std::future::pending()))
}
use dim_agent_capabilities::timeline_tree::SessionTreeExt;
use dim_agent_capabilities::tool_executor::ToolExecutor;
use dim_agent_runtime::SessionLines;
use dim_agent_runtime::testing::{branch_events, chain_events};
use dim_agent_runtime::{Dispatcher, Session, Timeline, TimelineKey, TimelineStore};
use dim_agent_types::{
    AgentEvent, ApprovalDecision, ContentBlock, EventKind, InputMode, InterruptScope,
    StopInterruptData, TurnOutcome,
};
use rutis::host::CtxHost;
use std::sync::{Mutex as StdMutex, atomic::AtomicBool};
use tokio::sync::Notify;

const GATE_INPUT: &str = "approval dispatch gate";

const SETTLE: Duration = Duration::from_secs(30);

async fn reached(notify: &Notify, what: &str) {
    tokio::time::timeout(SETTLE, notify.notified())
        .await
        .unwrap_or_else(|_| panic!("the flow never reached {what}"));
}

#[derive(Default)]
struct Probe {
    dispatcher: StdMutex<Option<Arc<Dispatcher>>>,
    timeline: StdMutex<Option<Arc<Timeline>>>,
    entered: Notify,
    release: Notify,
    stop_before_request: AtomicBool,
    decision: StdMutex<Option<ApprovalDecision>>,
    invalid_request: AtomicBool,
    invalid_response: AtomicBool,
    tools: ToolReload,
    deny_on_policy_change: StdMutex<Option<String>>,
    cancel_gate: StdMutex<Option<std::sync::mpsc::Receiver<()>>>,
    cancel_entered: Notify,
    command_rules: StdMutex<Vec<dim_agent_types::CommandRule>>,
}
impl ReadCommandRules for Probe {
    fn rules(&self, _: CancellationToken) -> HostFuture<'_, Vec<dim_agent_types::CommandRule>> {
        let rules = self.command_rules.lock().unwrap().clone();
        Box::pin(async move { Ok(rules) })
    }
}
struct ProbePlugin(
    Arc<Probe>,
    rutis::host::Key<Timeline>,
    rutis::host::Key<Dispatcher>,
    rutis::host::Key<ToolExecutor>,
);
impl ProbePlugin {
    fn new(names: &dim_agent_runtime::Names<'_>, a0: Arc<Probe>) -> rutis::Result<Self> {
        Ok(Self(a0, names.key()?, names.key()?, names.key()?))
    }
}
impl rutis::host::DynPlugin for ProbePlugin {
    fn name(&self) -> &str {
        "approval-transport-probe"
    }
    fn injects(&self) -> Vec<rutis::host::TypeKey> {
        vec![self.1.erase(), self.2.erase(), self.3.erase()]
    }
    fn apply<'a>(
        &'a self,
        ctx: &'a rutis::Ctx,
    ) -> rutis::host::BoxFuture<'a, rutis::Result<rutis::host::Effect>> {
        Box::pin(async move {
            let timeline = ctx.require_at(&self.1)?;
            let dispatcher = ctx.require_at(&self.2)?;
            *self.0.timeline.lock().unwrap() = Some(timeline.clone());
            *self.0.dispatcher.lock().unwrap() = Some(dispatcher.clone());
            let probe = self.0.clone();
            timeline.before(
                ctx,
                "approval-test-final-fields",
                &["approval/request", "approval/respond", "approval/cancelled"],
                move |mut draft| {
                    match &mut draft.kind {
                        EventKind::ApprovalCancelled(_) => {
                            let gate = probe.cancel_gate.lock().unwrap().take();
                            if let Some(release) = gate {
                                probe.cancel_entered.notify_one();
                                tokio::task::block_in_place(|| release.recv()).ok();
                            }
                        }
                        EventKind::ApprovalRequest(data) => {
                            data.reason = "Reviewed approval reason".into();
                            if probe.invalid_request.load(Ordering::SeqCst) {
                                data.call.input.insert("rewritten".into(), json!(true));
                            }
                        }
                        EventKind::ApprovalRespond(data) => {
                            if let Some(decision) = *probe.decision.lock().unwrap() {
                                data.decision = decision;
                            }
                            if probe.invalid_response.load(Ordering::SeqCst) {
                                data.approval_id = "another-approval".into();
                            }
                        }
                        _ => {}
                    }
                    Ok(draft)
                },
            )?;
            let probe = self.0.clone();
            dispatcher.listen(
                ctx,
                "approval-test-gate".to_owned(),
                vec![
                    "input/message".to_owned(),
                    "step/tool-call".to_owned(),
                    "permission/changed".to_owned(),
                ],
                Arc::new(move |event| {
                    let gate = match &event.kind {
                        EventKind::InputMessage(data) => matches!(
                            data.user.as_ref().map(|user| user.content.as_slice()),
                            Some([ContentBlock::Text { text }]) if text == GATE_INPUT
                        ),
                        EventKind::ToolCall(_) => {
                            probe.stop_before_request.swap(false, Ordering::SeqCst)
                        }
                        EventKind::PermissionChanged(_) => {
                            if let Some(approval_id) =
                                probe.deny_on_policy_change.lock().unwrap().take()
                            {
                                timeline
                                    .append(
                                        EventKind::ApprovalRespond(
                                            dim_agent_types::ApprovalRespondData {
                                                approval_id,
                                                decision: ApprovalDecision::Deny,
                                            },
                                        )
                                        .into(),
                                    )
                                    .unwrap();
                                true
                            } else {
                                false
                            }
                        }
                        _ => false,
                    };
                    if gate && matches!(event.kind, EventKind::ToolCall(_)) {
                        timeline
                            .append(
                                EventKind::StopInterrupt(StopInterruptData {
                                    reason: "Stop before the approval request".into(),
                                    scope: InterruptScope::Turn,
                                })
                                .into(),
                            )
                            .unwrap();
                    }
                    let probe = probe.clone();
                    Box::pin(async move {
                        if gate {
                            probe.entered.notify_one();
                            probe.release.notified().await;
                        }
                        Ok(())
                    })
                }),
            )?;
            Ok(rutis::host::Effect::Done)
        })
    }
}

async fn setup(ws: bool, probe: Arc<Probe>) -> (RunningServer, Session, Client, Arc<AtomicUsize>) {
    setup_version(ws, probe, 1).await
}
async fn setup_version(
    ws: bool,
    probe: Arc<Probe>,
    version: u32,
) -> (RunningServer, Session, Client, Arc<AtomicUsize>) {
    setup_store(
        ws,
        probe,
        version,
        Arc::new(dim_agent_runtime::MemoryTimelineStore::default()),
    )
    .await
}
async fn setup_store(
    ws: bool,
    probe: Arc<Probe>,
    version: u32,
    store: Arc<dyn dim_agent_runtime::TimelineStore>,
) -> (RunningServer, Session, Client, Arc<AtomicUsize>) {
    let calls = Arc::new(AtomicUsize::new(0));
    let rules = Arc::new(PermissionRules::new(probe.clone()));
    let mut builder = AgentBuilder::new(AgentConfig::default());
    builder.timeline_store(dim_agent_runtime::TimelineStoreBinding::new(store));
    builder.session_value(rules.clone());
    dim_agent_capabilities::prompt_sources::install_fixed(
        &mut builder,
        Arc::new(dim_agent_capabilities::host::EmptyPromptHost),
        None,
    );
    defaults::install_with_prompt_capability(
        &mut builder,
        dim_agent_capabilities::model_provider::ModelProviderPlugin::new,
    );
    defaults::mock_model_hosts(&mut builder);
    probe.tools.install(
        &mut builder,
        Arc::new(ConfirmTool {
            calls: calls.clone(),
            seen: Arc::new(Mutex::new(vec![])),
        }),
    );
    builder.require_feature(
        Feature::new("approval-transport-probe").branch("approval-transport-probe", move |names| {
            Ok(Box::new(ProbePlugin::new(names, probe.clone())?))
        }),
    );
    use std::os::unix::fs::PermissionsExt;
    let socket_dir = tempfile::Builder::new()
        .prefix("dim-approval-")
        .permissions(std::fs::Permissions::from_mode(0o700))
        .tempdir_in("/tmp")
        .expect("a socket directory under /tmp");
    let server = serve(
        builder,
        ServerConfig {
            unix_path: Some(socket_dir.path().join("s")),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    tokio::spawn(async move {
        let _socket_dir = socket_dir;
        std::future::pending::<()>().await;
    });
    let agent = server.agent().unwrap();
    let mut client = Client::new_version(&server, ws, version).await;
    let mut params = create(json!(["confirm"]));
    params["permissionPolicy"] = json!({"preset":"workspace-write"});
    let created = client.rpc("session.create", params).await;
    assert_ok(&created);
    let session = agent
        .get_session(created["result"]["sessionId"].as_str().unwrap())
        .unwrap();
    assert_ok(
        &client
            .rpc("session.attach", json!({"sessionId":session.id()}))
            .await,
    );
    (server, session, client, calls)
}
async fn setup_store_offering(
    ws: bool,
    probe: Arc<Probe>,
    version: u32,
    store: Arc<dyn dim_agent_runtime::TimelineStore>,
    offered: &[&str],
) -> (RunningServer, Session, Client, Arc<AtomicUsize>) {
    let calls = Arc::new(AtomicUsize::new(0));
    let tools = Arc::new(ConfirmTool {
        calls: calls.clone(),
        seen: Arc::new(Mutex::new(vec![])),
    });
    setup_store_tools(ws, probe, version, store, offered, tools, calls).await
}
async fn setup_store_tools(
    ws: bool,
    probe: Arc<Probe>,
    version: u32,
    store: Arc<dyn dim_agent_runtime::TimelineStore>,
    offered: &[&str],
    tools: Arc<dyn dim_agent_capabilities::host::ToolDriver>,
    calls: Arc<AtomicUsize>,
) -> (RunningServer, Session, Client, Arc<AtomicUsize>) {
    let mut builder = AgentBuilder::new(AgentConfig::default());
    builder.timeline_store(dim_agent_runtime::TimelineStoreBinding::new(store));
    builder.session_value(Arc::new(PermissionRules::new(probe.clone())));
    dim_agent_capabilities::prompt_sources::install_fixed(
        &mut builder,
        Arc::new(dim_agent_capabilities::host::EmptyPromptHost),
        None,
    );
    defaults::install_with_prompt_capability(
        &mut builder,
        dim_agent_capabilities::model_provider::ModelProviderPlugin::new,
    );
    defaults::mock_model_hosts(&mut builder);
    probe.tools.install(&mut builder, tools);
    builder.require_feature(
        Feature::new("approval-transport-probe").branch("approval-transport-probe", move |names| {
            Ok(Box::new(ProbePlugin::new(names, probe.clone())?))
        }),
    );
    let server = serve(
        builder,
        ServerConfig {
            unix_path: Some(
                std::path::PathBuf::from("/tmp")
                    .join(format!("dim-approval-{}/s", uuid::Uuid::new_v4())),
            ),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let agent = server.agent().unwrap();
    let mut client = Client::new_version_offering(&server, ws, version, offered).await;
    let mut params = create(json!(["confirm"]));
    params["permissionPolicy"] = json!({"preset":"workspace-write"});
    let created = client.rpc("session.create", params).await;
    assert_ok(&created);
    let session = agent
        .get_session(created["result"]["sessionId"].as_str().unwrap())
        .unwrap();
    assert_ok(
        &client
            .rpc("session.attach", json!({"sessionId":session.id()}))
            .await,
    );
    (server, session, client, calls)
}
#[tokio::test]
async fn v2_approval_replays_committed_fields_and_ends_a_request_stopped_before_dispatch() {
    for ws in [false, true] {
        let probe = Arc::new(Probe::default());
        probe.stop_before_request.store(true, Ordering::SeqCst);
        probe.invalid_request.store(true, Ordering::SeqCst);
        let (server, session, mut client, calls) = setup_version(ws, probe.clone(), 2).await;
        session
            .submit("tool:confirm {}".into(), InputMode::Queue, "main")
            .await
            .unwrap();
        reached(&probe.entered, "the approval dispatch gate").await;
        wait_events(&session, "approval/request", 1).await;
        probe.release.notify_one();
        session.idle("main").await.unwrap();
        session.close().await.unwrap();
        client.notice("session.closed").await;
        let approvals: Vec<_> = client
            .notices
            .iter()
            .filter(|notice| {
                matches!(
                    notice["method"].as_str(),
                    Some("approval.request" | "approval.cancelled")
                )
            })
            .collect();
        assert_eq!(approvals.len(), 2, "{approvals:?}");
        assert_eq!(approvals[0]["method"], "approval.request");
        assert_eq!(approvals[1]["method"], "approval.cancelled");
        assert_eq!(
            approvals[0]["params"]["requestId"],
            approvals[1]["params"]["requestId"]
        );
        assert_eq!(calls.load(Ordering::SeqCst), 0);
        server.shutdown();
        server.join().await.unwrap();

        let probe = Arc::new(Probe::default());
        probe.invalid_request.store(true, Ordering::SeqCst);
        let (server, session, mut client, _) = setup_version(ws, probe, 2).await;
        session
            .submit("tool:confirm {}".into(), InputMode::Queue, "main")
            .await
            .unwrap();
        let live = client.notice("approval.request").await;
        assert_eq!(live["params"]["reason"], "Reviewed approval reason");
        assert_eq!(live["params"]["call"]["input"]["rewritten"], true);
        let mut reconnect = Client::new_version(&server, !ws, 2).await;
        assert_ok(
            &reconnect
                .rpc("session.attach", json!({"sessionId":session.id()}))
                .await,
        );
        assert_eq!(reconnect.notice("approval.request").await, live);
        session.close().await.unwrap();
        server.shutdown();
        server.join().await.unwrap();
    }
}

async fn request(client: &mut Client, session: &Session) -> Value {
    assert_ok(
        &client
            .rpc(
                "session.submit",
                json!({"sessionId":session.id(),"text":"tool:confirm {}"}),
            )
            .await,
    );
    let notice = client.notice("approval.request").await;
    assert_eq!(notice["params"]["reason"], "Reviewed approval reason");
    notice["params"]["requestId"].clone()
}
async fn request_v2(client: &mut Client, session: &Session) -> Value {
    assert_ok(
        &client
            .rpc(
                "session.submit",
                json!({"sessionId":session.id(),"branchId":"main","text":"tool:confirm {}"}),
            )
            .await,
    );
    let notice = client.notice("approval.request").await;
    assert_eq!(notice["params"]["branchId"], "main");
    notice["params"]["requestId"].clone()
}
async fn gate(session: &Session, probe: &Probe) {
    session
        .submit(GATE_INPUT.into(), InputMode::Append, "main")
        .await
        .unwrap();
    reached(&probe.entered, "the approval dispatch gate").await;
}
async fn wait_events(session: &Session, key: &str, count: usize) {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if chain_events(session, "main", ..)
                .await
                .unwrap()
                .iter()
                .filter(|e| e.kind.key() == key)
                .count()
                >= count
            {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("event was submitted");
}
async fn result_count(session: &Session) -> usize {
    chain_events(session, "main", ..)
        .await
        .unwrap()
        .iter()
        .filter(|event| matches!(event.kind, EventKind::ToolResult(_)))
        .count()
}

#[tokio::test]
async fn history_waits_for_its_fixed_batch_boundary_without_following_new_input() {
    let probe = Arc::new(Probe::default());
    let (server, session, mut client, _) = setup_version(false, probe.clone(), 3).await;
    let timeline = probe.timeline.lock().unwrap().clone().unwrap();
    let batch = timeline
        .append_batch_registered(
            ["first in batch", GATE_INPUT]
                .into_iter()
                .map(|text| {
                    EventKind::InputMessage(dim_agent_types::InputMessageData::text(
                        text,
                        Some(InputMode::Append),
                    ))
                    .into()
                })
                .collect(),
            |_| Ok(()),
        )
        .unwrap();
    reached(&probe.entered, "the approval dispatch gate").await;
    let partial = client.rpc("session.history", json!({
        "sessionId":session.id(),"branchId":"main","after":0,"limit":1,"through":batch[0].sequence
    })).await;
    assert_eq!(partial["error"]["code"], -32602);
    let head = session.sequence("main").unwrap();
    let request = client
        .send(
            "session.history",
            json!({
                "sessionId":session.id(),"branchId":"main","after":batch[0].sequence-1,"limit":1
            }),
        )
        .await;
    let early = tokio::time::timeout(Duration::from_millis(100), client.response(request)).await;
    let later = session
        .submit("later input".into(), InputMode::Append, "main")
        .await
        .unwrap();
    probe.release.notify_one();
    assert!(
        early.is_err(),
        "history must wait for its published snapshot to dispatch within 100 ms"
    );
    let reply = client.response(request).await;
    assert_ok(&reply);
    let result = &reply["result"];
    assert_eq!(result["through"], head);
    assert_eq!(result["nextAfter"], batch[1].sequence);
    assert_eq!(
        result["events"].as_array().unwrap().len(),
        2,
        "a page retains the complete batch"
    );
    assert!(result["through"].as_u64().unwrap() < later.sequence);
    let partial_after = client.rpc("session.history", json!({
        "sessionId":session.id(),"branchId":"main","after":batch[0].sequence,"limit":1,"through":head
    })).await;
    assert_eq!(partial_after["error"]["code"], -32602);
    server.shutdown();
    server.join().await.unwrap();
}

#[tokio::test]
async fn decisions_are_consumed_in_order_on_both_transports_and_survive_disconnect() {
    for ws in [false, true] {
        let probe = Arc::new(Probe::default());
        let (server, session, mut a, calls) = setup(ws, probe.clone()).await;
        let request_id = request(&mut a, &session).await;
        let event = chain_events(&session, "main", ..)
            .await
            .unwrap()
            .into_iter()
            .find(|event| matches!(event.kind, EventKind::ApprovalRequest(_)))
            .unwrap();
        let EventKind::ApprovalRequest(data) = &event.kind else {
            unreachable!()
        };
        assert_eq!(data.approval_id, request_id.as_str().unwrap());
        assert!(matches!(
            &data.source,
            dim_agent_types::BranchSource::Tool { request_id, .. }
                if data.approval_id != *request_id
        ));
        assert_eq!(data.reason, "Reviewed approval reason");
        let mut b = Client::new(&server, !ws).await;
        assert_ok(
            &b.rpc("session.attach", json!({"sessionId":session.id()}))
                .await,
        );
        assert_eq!(
            b.notice("approval.request").await["params"]["requestId"],
            request_id
        );
        gate(&session, &probe).await;
        let first = a
            .send(
                "approval.respond",
                json!({"sessionId":session.id(),"requestId":request_id,"decision":"deny"}),
            )
            .await;
        wait_events(&session, "approval/respond", 1).await;
        let second = b
            .send(
                "approval.respond",
                json!({"sessionId":session.id(),"requestId":request_id,"decision":"allow"}),
            )
            .await;
        wait_events(&session, "approval/respond", 2).await;
        assert_eq!(calls.load(Ordering::SeqCst), 0);
        assert!(
            tokio::time::timeout(Duration::from_millis(30), a.response(first))
                .await
                .is_err(),
            "RPC cannot succeed before its event is consumed within 30 ms"
        );
        probe.release.notify_one();
        assert_ok(&a.response(first).await);
        assert_eq!(b.response(second).await["error"]["code"], -32602);
        session.idle("main").await.unwrap();
        assert_eq!(calls.load(Ordering::SeqCst), 0);
        assert_eq!(result_count(&session).await, 1);

        *probe.decision.lock().unwrap() = Some(ApprovalDecision::Allow);
        let request_id = request(&mut a, &session).await;
        assert_eq!(
            b.notice("approval.request").await["params"]["requestId"],
            request_id
        );
        gate(&session, &probe).await;
        a.send(
            "approval.respond",
            json!({"sessionId":session.id(),"requestId":request_id,"decision":"deny"}),
        )
        .await;
        wait_events(&session, "approval/respond", 3).await;
        drop(a);
        assert_eq!(calls.load(Ordering::SeqCst), 0);
        probe.release.notify_one();
        session.idle("main").await.unwrap();
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert_eq!(result_count(&session).await, 2);
        let history = chain_events(&session, "main", ..).await.unwrap();
        assert!(
            matches!(history.iter().rev().find(|e| matches!(e.kind, EventKind::ApprovalRespond(_))).unwrap().kind,
            EventKind::ApprovalRespond(ref data) if data.decision == ApprovalDecision::Allow)
        );
        let attached = b
            .rpc("session.attach", json!({"sessionId":session.id()}))
            .await;
        assert_eq!(attached["result"]["sessionId"], session.id());
        *probe.decision.lock().unwrap() = Some(ApprovalDecision::Deny);
        let request_id = request(&mut b, &session).await;
        assert_ok(
            &b.rpc(
                "approval.respond",
                json!({"sessionId":session.id(),"requestId":request_id,"decision":"allow"}),
            )
            .await,
        );
        session.idle("main").await.unwrap();
        assert_eq!(
            calls.load(Ordering::SeqCst),
            1,
            "the committed deny must override the original allow"
        );
        assert_eq!(result_count(&session).await, 3);
        session.close().await.unwrap();
        server.shutdown();
        server.join().await.unwrap();
    }
}

#[tokio::test]
async fn another_client_learns_each_committed_response_on_both_transports() {
    for ws in [false, true] {
        let probe = Arc::new(Probe::default());
        let (server, session, mut a, calls) = setup_version(ws, probe.clone(), 3).await;
        let mut b = Client::new_version(&server, !ws, 3).await;
        assert_ok(
            &b.rpc("session.attach", json!({"sessionId":session.id()}))
                .await,
        );
        let request_id = request_v2(&mut a, &session).await;
        assert_eq!(
            b.notice("approval.request").await["params"]["requestId"],
            request_id
        );
        assert_ok(
            &a.rpc(
                "approval.respond",
                json!({"sessionId":session.id(),"branchId":"main","requestId":request_id,"decision":"allow"}),
            )
            .await,
        );
        let resolved = b.notice("approval.resolved").await;
        assert_eq!(
            resolved["params"],
            json!({"sessionId":session.id(),"branchId":"main","requestId":request_id,"decision":"allow"})
        );
        assert_eq!(a.notice("approval.resolved").await, resolved);
        session.idle("main").await.unwrap();
        assert_eq!(calls.load(Ordering::SeqCst), 1);

        let request_id = request_v2(&mut a, &session).await;
        b.notice("approval.request").await;
        gate(&session, &probe).await;
        let first = a
            .send(
                "approval.respond",
                json!({"sessionId":session.id(),"branchId":"main","requestId":request_id,"decision":"deny"}),
            )
            .await;
        wait_events(&session, "approval/respond", 2).await;
        let second = b
            .send(
                "approval.respond",
                json!({"sessionId":session.id(),"branchId":"main","requestId":request_id,"decision":"allow"}),
            )
            .await;
        wait_events(&session, "approval/respond", 3).await;
        probe.release.notify_one();
        assert_ok(&a.response(first).await);
        assert_eq!(b.response(second).await["error"]["code"], -32602);
        let decisions = [
            b.notice("approval.resolved").await,
            b.notice("approval.resolved").await,
        ]
        .map(|notice| {
            assert_eq!(notice["params"]["requestId"], request_id);
            notice["params"]["decision"].clone()
        });
        assert_eq!(decisions, [json!("deny"), json!("allow")]);
        session.idle("main").await.unwrap();
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert!(b.notices.iter().all(|notice| {
            notice["method"] != "session.event" || notice["params"]["event"]["type"] != "approval"
        }));
        session.close().await.unwrap();
        server.shutdown();
        server.join().await.unwrap();
    }
}

#[tokio::test]
async fn a_policy_change_ends_pending_questions_for_every_attached_client() {
    for ws in [false, true] {
        let probe = Arc::new(Probe::default());
        let (server, session, mut owner, calls) = setup_version(ws, probe.clone(), 3).await;
        let mut observer = Client::new_version(&server, !ws, 3).await;
        assert_ok(
            &observer
                .rpc("session.attach", json!({"sessionId":session.id()}))
                .await,
        );
        let request_id = request_v2(&mut owner, &session).await;
        assert_eq!(
            observer.notice("approval.request").await["params"]["requestId"],
            request_id
        );
        session
            .line("main")
            .and_then(|owner| owner.service::<dim_agent_capabilities::permission::Permission>())
            .unwrap()
            .update(
                0,
                serde_json::from_value(json!({"preset":"full-access"})).unwrap(),
            )
            .await
            .unwrap();
        session.idle("main").await.unwrap();
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        for client in [&mut owner, &mut observer] {
            let ended = client.notice("approval.cancelled").await;
            assert_eq!(ended["params"]["requestId"], request_id);
            assert_eq!(
                ended["params"]["reason"],
                "Approval no longer required by the permission policy"
            );
            assert!(
                client
                    .notices
                    .iter()
                    .all(|notice| notice["method"] != "approval.resolved")
            );
        }
        let rejected = owner
            .rpc(
                "approval.respond",
                json!({"sessionId":session.id(),"branchId":"main","requestId":request_id,"decision":"deny"}),
            )
            .await;
        assert_eq!(rejected["error"]["code"], -32602);
        let timeline = probe.timeline.lock().unwrap().clone().unwrap();
        timeline
            .append(
                EventKind::ApprovalRespond(dim_agent_types::ApprovalRespondData {
                    approval_id: request_id.as_str().unwrap().into(),
                    decision: ApprovalDecision::Deny,
                })
                .into(),
            )
            .unwrap();
        for client in [&mut owner, &mut observer] {
            let losing = client.notice("approval.resolved").await;
            assert_eq!(losing["params"]["requestId"], request_id);
            assert_eq!(losing["params"]["decision"], "deny");
        }
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert_eq!(
            session
                .line("main")
                .and_then(|owner| owner.service::<Approval>())
                .unwrap()
                .decide(DecideRequest::new(
                    request_id.as_str().unwrap().to_owned(),
                    ApprovalDecision::Allow
                ))
                .await,
            Err(dim_agent_capabilities::approval::DecideError::Unknown)
        );
        let mut attached = Client::new_version(&server, ws, 3).await;
        assert_ok(
            &attached
                .rpc("session.attach", json!({"sessionId":session.id()}))
                .await,
        );
        settle_notices(&mut attached).await;
        assert!(
            attached
                .notices
                .iter()
                .all(|notice| notice["method"] != "approval.request")
        );
        session.close().await.unwrap();
        server.shutdown();
        server.join().await.unwrap();
    }
}

#[tokio::test]
async fn automatic_permission_settlement_cannot_overtake_a_committed_denial() {
    for ws in [false, true] {
        let probe = Arc::new(Probe::default());
        let (server, session, mut owner, calls) = setup_version(ws, probe.clone(), 3).await;
        let request_id = request_v2(&mut owner, &session).await;
        *probe.deny_on_policy_change.lock().unwrap() = Some(request_id.as_str().unwrap().into());
        let permission = session
            .line("main")
            .and_then(|owner| owner.service::<dim_agent_capabilities::permission::Permission>())
            .unwrap();
        let update = tokio::spawn(async move {
            permission
                .update(
                    0,
                    serde_json::from_value(json!({"preset":"full-access"})).unwrap(),
                )
                .await
        });
        reached(&probe.entered, "the approval dispatch gate").await;
        wait_events(&session, "approval/respond", 1).await;
        assert_eq!(
            session
                .line("main")
                .map(|owner| owner.get::<dim_agent_capabilities::permission::PermissionState>())
                .unwrap()
                .unwrap()
                .policy
                .preset,
            dim_agent_types::PermissionPreset::FullAccess,
        );
        probe.release.notify_one();
        update.await.unwrap().unwrap();
        session.idle("main").await.unwrap();
        assert_eq!(calls.load(Ordering::SeqCst), 0);
        let ended = owner.notice("approval.resolved").await;
        assert_eq!(ended["params"]["requestId"], request_id);
        assert_eq!(ended["params"]["decision"], "deny");
        assert!(!chain_events(&session, "main", ..).await.unwrap().iter().any(|event| {
            matches!(&event.kind, EventKind::ApprovalCancelled(data) if data.approval_id == request_id.as_str().unwrap())
        }));
        session.close().await.unwrap();
        server.shutdown();
        server.join().await.unwrap();
    }
}

#[tokio::test]
async fn v2_clients_receive_no_approval_resolved_on_both_transports() {
    for ws in [false, true] {
        let probe = Arc::new(Probe::default());
        let (server, session, mut a, calls) = setup_version(ws, probe, 2).await;
        let mut b = Client::new_version(&server, !ws, 2).await;
        assert_ok(
            &b.rpc("session.attach", json!({"sessionId":session.id()}))
                .await,
        );
        let request_id = request_v2(&mut a, &session).await;
        assert_eq!(
            b.notice("approval.request").await["params"]["requestId"],
            request_id
        );
        assert_ok(
            &a.rpc(
                "approval.respond",
                json!({"sessionId":session.id(),"branchId":"main","requestId":request_id,"decision":"allow"}),
            )
            .await,
        );
        session.idle("main").await.unwrap();
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        session.close().await.unwrap();
        for client in [&mut a, &mut b] {
            client.notice("session.closed").await;
            assert!(
                client
                    .notices
                    .iter()
                    .all(|notice| notice["method"] != "approval.resolved"),
                "{:?}",
                client.notices
            );
        }
        server.shutdown();
        server.join().await.unwrap();
    }
}

#[tokio::test]
async fn attention_lists_and_announces_only_published_approval_requests() {
    let directory = super::deletion::Store::new();
    let db = dim_app_server::storage::SqliteStorage::open(directory.database()).unwrap();
    let store = dim_app_server::storage::SqliteTimelineStore::new(db.clone());
    let (server, session, mut worker, _) =
        setup_store(false, Arc::new(Probe::default()), 3, store.clone()).await;
    let mut observer = Client::new_version(&server, false, 3).await;
    assert_ok(&observer.rpc("session.attention.watch", json!({})).await);
    let submit = json!({"sessionId":session.id(),"branchId":"main","text":"tool:confirm {}"});
    let mut held = dim_app_server::storage::timeline_testing::hold_publication(
        session.id(),
        "main",
        "approval/request",
    );
    assert_ok(&worker.rpc("session.submit", submit.clone()).await);
    tokio::time::timeout(SETTLE, held.arrived()).await.unwrap();
    assert_eq!(
        observer.rpc("session.attention.list", json!({})).await["result"]["branches"],
        json!([])
    );
    assert!(
        observer
            .notices
            .iter()
            .all(|notice| notice["method"] != "session.attention.changed")
    );

    held.release();
    let notice = observer.notice("session.attention.changed").await;
    assert_eq!(notice["params"]["pendingApprovalCount"], 1);
    let rows = observer.rpc("session.attention.list", json!({})).await;
    assert_eq!(
        rows["result"]["branches"],
        json!([{
            "sessionId":session.id(), "branchId":"main", "pendingApprovalCount":1,
            "pendingQuestionCount":0, "lastAttentionAt":notice["params"]["lastAttentionAt"]
        }])
    );
    let request = worker.notice("approval.request").await;
    assert_ok(
        &worker
            .rpc(
                "approval.respond",
                json!({
                    "sessionId":session.id(), "branchId":"main",
                    "requestId":request["params"]["requestId"], "decision":"allow"
                }),
            )
            .await,
    );
    assert_eq!(
        observer.notice("session.attention.changed").await["params"],
        json!({
            "sessionId":session.id(),"pendingApprovalCount":0,"pendingQuestionCount":0
        })
    );
    assert_eq!(
        observer.rpc("session.attention.list", json!({})).await["result"]["branches"],
        json!([])
    );
    session.idle("main").await.unwrap();

    directory.connection().execute_batch(
        "CREATE TRIGGER refuse_approval BEFORE INSERT ON timeline_events
         WHEN NEW.kind = 'approval/request' BEGIN SELECT RAISE(ABORT, 'approval write failed'); END"
    ).unwrap();
    assert_ok(&worker.rpc("session.submit", submit).await);
    tokio::time::timeout(SETTLE, session.closing())
        .await
        .unwrap();
    assert!(
        session
            .failure()
            .unwrap()
            .to_string()
            .contains("approval write failed")
    );
    assert_eq!(
        observer.rpc("session.attention.list", json!({})).await["result"]["branches"],
        json!([])
    );
    assert!(
        observer
            .notices
            .iter()
            .all(|notice| notice["method"] != "session.attention.changed")
    );
    server.shutdown();
    let _ = server.join().await;
    store.close().await.unwrap();
    db.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn automatic_admission_waits_for_its_terminal_to_be_stored() {
    for (deny_during_publication, close_store) in [(false, false), (true, false), (false, true)] {
        let dir =
            std::env::temp_dir().join(format!("dim-approval-publication-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("db.sqlite");
        let db = dim_app_server::storage::SqliteStorage::open(path.clone()).unwrap();
        let store = dim_app_server::storage::SqliteTimelineStore::new(db.clone());
        let probe = Arc::new(Probe::default());
        let (server, session, mut client, _) =
            setup_store(false, probe.clone(), 3, store.clone()).await;
        let approval = session
            .line("main")
            .and_then(|owner| owner.service::<Approval>())
            .unwrap();
        let admission = tokio::spawn(async move {
            approval
                .admit(
                    AdmitRequest::new(
                        dim_agent_types::ApprovalCallData {
                            name: "exec".into(),
                            input: serde_json::from_value(json!({"command":"git push"})).unwrap(),
                        },
                        dim_agent_types::BranchSource::Tool {
                            turn_id: "turn".into(),
                            request_id: "request".into(),
                            call_id: "call".into(),
                        },
                        Some("execute_process"),
                    ),
                    never_cancelled(),
                )
                .await
        });
        let request = client.notice("approval.request").await;
        let (release, gate) = std::sync::mpsc::channel();
        *probe.cancel_gate.lock().unwrap() = Some(gate);
        let permission = session
            .line("main")
            .and_then(|owner| owner.service::<dim_agent_capabilities::permission::Permission>())
            .unwrap();
        permission
            .update(
                0,
                serde_json::from_value(json!({"preset":"full-access"})).unwrap(),
            )
            .await
            .unwrap();
        reached(&probe.cancel_entered, "the cancellation commit").await;
        if close_store {
            store.close().await.unwrap();
            release.send(()).unwrap();
            let error = tokio::time::timeout(SETTLE, admission)
                .await
                .unwrap()
                .unwrap()
                .unwrap_err();
            assert!(
                error.to_string().contains("Timeline storage is closed"),
                "{error}"
            );
            let timeline = probe.timeline.lock().unwrap().clone().unwrap();
            assert!(timeline.failure().is_some());
            assert!(
                timeline
                    .append(
                        EventKind::ApprovalCancelled(dim_agent_types::ApprovalCancelledData {
                            approval_id: request["params"]["requestId"].as_str().unwrap().into(),
                            reason: error.to_string(),
                        })
                        .into()
                    )
                    .is_err(),
                "a failed Timeline cannot record a replacement terminal"
            );
            let key = TimelineKey {
                session_id: session.id().into(),
                branch_id: "main".into(),
            };
            let head = store.head(&key).await.unwrap();
            let events = dim_agent_runtime::testing::store_events(store.as_ref(), &key, 1..=head)
                .await
                .unwrap();
            assert!(
                events
                    .iter()
                    .any(|event| matches!(event.kind, EventKind::ApprovalRequest(_)))
            );
            assert!(
                !events
                    .iter()
                    .any(|event| matches!(event.kind, EventKind::ApprovalCancelled(_)))
            );
            assert!(session.close().await.is_err());
            server.shutdown();
            let _ = server.join().await;
            db.close().await.unwrap();
            std::fs::remove_dir_all(dir).unwrap();
            continue;
        }
        let lock = rusqlite::Connection::open(&path).unwrap();
        lock.execute_batch("BEGIN IMMEDIATE").unwrap();
        release.send(()).unwrap();
        let timeline = probe.timeline.lock().unwrap().clone().unwrap();
        tokio::time::timeout(Duration::from_secs(5), async {
            while !timeline.has_pending() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("the terminal must be queued while its storage commit is blocked");
        if deny_during_publication {
            *probe.command_rules.lock().unwrap() = serde_json::from_value(json!([
                {"command":"git push", "match":"exact", "decision":"deny"}
            ]))
            .unwrap();
        }
        assert!(
            tokio::time::timeout(Duration::from_millis(100), async {
                while !admission.is_finished() {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .is_err(),
            "the tool cannot start before its terminal is durable"
        );
        lock.execute_batch("ROLLBACK").unwrap();
        let result = tokio::time::timeout(SETTLE, admission)
            .await
            .unwrap()
            .unwrap();
        if deny_during_publication {
            assert_eq!(
                result.unwrap_err().to_string(),
                "Command denied by command rule `git push` (exact)"
            );
        } else {
            result.unwrap();
        }
        assert_eq!(
            client.notice("approval.cancelled").await["params"]["requestId"],
            request["params"]["requestId"]
        );
        let events = chain_events(&session, "main", ..).await.unwrap();
        assert_eq!(
            events
                .iter()
                .filter(|event| matches!(event.kind, EventKind::ApprovalCancelled(_)))
                .count(),
            1
        );
        assert!(
            !events
                .iter()
                .any(|event| matches!(event.kind, EventKind::ApprovalRespond(_)))
        );
        session.close().await.unwrap();
        server.shutdown();
        server.join().await.unwrap();
        drop(lock);
        store.close().await.unwrap();
        db.close().await.unwrap();
        std::fs::remove_dir_all(dir).unwrap();
    }
}

#[tokio::test]
async fn stop_before_request_and_after_allow_prevent_tool_start_on_both_transports() {
    for ws in [false, true] {
        let probe = Arc::new(Probe::default());
        probe.stop_before_request.store(true, Ordering::SeqCst);
        let (server, session, mut client, calls) = setup(ws, probe.clone()).await;
        assert_ok(
            &client
                .rpc(
                    "session.submit",
                    json!({"sessionId":session.id(),"text":"tool:confirm {}"}),
                )
                .await,
        );
        reached(&probe.entered, "the approval dispatch gate").await;
        wait_events(&session, "approval/request", 1).await;
        let snapshot = chain_events(&session, "main", ..).await.unwrap();
        let stop = snapshot
            .iter()
            .find(|e| matches!(e.kind, EventKind::StopInterrupt(_)))
            .unwrap();
        let late = snapshot
            .iter()
            .find(|e| matches!(e.kind, EventKind::ApprovalRequest(_)))
            .unwrap();
        assert!(stop.sequence < late.sequence);
        let attached = client
            .rpc("session.attach", json!({"sessionId":session.id()}))
            .await;
        assert_eq!(attached["result"]["sessionId"], session.id());
        let replayed = client.notice("approval.request").await;
        probe.release.notify_one();
        session.idle("main").await.unwrap();
        assert_eq!(calls.load(Ordering::SeqCst), 0);
        assert_eq!(result_count(&session).await, 1);
        assert_eq!(
            client.notice("approval.cancelled").await["params"]["requestId"],
            replayed["params"]["requestId"]
        );
        client.notices.clear();

        let request_id = request(&mut client, &session).await;
        gate(&session, &probe).await;
        let accepted = client
            .send(
                "approval.respond",
                json!({"sessionId":session.id(),"requestId":request_id,"decision":"allow"}),
            )
            .await;
        wait_events(&session, "approval/respond", 1).await;
        let stopped = client
            .send("session.stop", json!({"sessionId":session.id()}))
            .await;
        wait_events(&session, "stop/interrupt", 2).await;
        probe.release.notify_one();
        assert_ok(&client.response(accepted).await);
        assert_ok(&client.response(stopped).await);
        assert_eq!(
            client.notice("approval.cancelled").await["params"]["requestId"],
            request_id
        );
        assert_eq!(
            calls.load(Ordering::SeqCst),
            0,
            "stop consumed before the tool task resumes must prevent execution"
        );
        assert_eq!(result_count(&session).await, 2);
        let duplicate = client
            .rpc(
                "approval.respond",
                json!({"sessionId":session.id(),"requestId":request_id,"decision":"allow"}),
            )
            .await;
        assert_eq!(duplicate["error"]["code"], -32602);
        session.close().await.unwrap();
        server.shutdown();
        server.join().await.unwrap();
    }
}

#[tokio::test]
async fn stop_and_close_reject_queued_responses_on_both_transports() {
    for ws in [false, true] {
        for close in [false, true] {
            let probe = Arc::new(Probe::default());
            let (server, session, mut client, calls) = setup(ws, probe.clone()).await;
            let request_id = request(&mut client, &session).await;
            gate(&session, &probe).await;
            let stopped = client
                .send(
                    if close {
                        "session.close"
                    } else {
                        "session.stop"
                    },
                    json!({"sessionId":session.id()}),
                )
                .await;
            wait_events(&session, "stop/interrupt", 1).await;
            let response = client
                .send(
                    "approval.respond",
                    json!({"sessionId":session.id(),"requestId":request_id,"decision":"allow"}),
                )
                .await;
            if close {
                let reply = client.response(response).await;
                assert_eq!(reply["error"]["code"], -32000, "{reply}");
                assert_eq!(
                    reply["error"]["data"]["appError"], "session_closed",
                    "{reply}"
                );
                probe.release.notify_one();
            } else {
                wait_events(&session, "approval/respond", 1).await;
                probe.release.notify_one();
                assert_eq!(client.response(response).await["error"]["code"], -32602);
            }
            assert_ok(&client.response(stopped).await);
            assert_eq!(
                client.notice("approval.cancelled").await["params"]["requestId"],
                request_id
            );
            assert_eq!(calls.load(Ordering::SeqCst), 0);
            assert_eq!(result_count(&session).await, 1);
            session.close().await.unwrap();
            server.shutdown();
            server.join().await.unwrap();
        }
    }
}
#[tokio::test]
async fn dispatcher_failure_releases_an_accepted_response_waiter() {
    for ws in [false, true] {
        let probe = Arc::new(Probe::default());
        let (server, session, mut client, calls) = setup(ws, probe.clone()).await;
        let request_id = request(&mut client, &session).await;
        gate(&session, &probe).await;
        let response = client
            .send(
                "approval.respond",
                json!({"sessionId":session.id(),"requestId":request_id,"decision":"allow"}),
            )
            .await;
        wait_events(&session, "approval/respond", 1).await;
        probe.dispatcher.lock().unwrap().as_ref().unwrap().fail(
            dim_agent_runtime::SessionFault::from(dim_agent_runtime::AgentError::fault(
                "approval test",
                "dispatch failed",
            )),
        );
        probe.release.notify_one();
        assert!(client.response(response).await.get("error").is_some());
        assert_eq!(calls.load(Ordering::SeqCst), 0);
        assert!(session.close().await.is_err());
        server.shutdown();
        let _ = server.join().await;
    }
}

#[tokio::test]
async fn responses_and_interrupts_follow_the_owning_branch_on_both_transports() {
    for ws in [false, true] {
        let probe = Arc::new(Probe::default());
        let (server, session, mut client, calls) = setup_version(ws, probe, 2).await;
        assert!(
            client
                .rpc("session.attention.watch", json!({}))
                .await
                .get("error")
                .is_some()
        );
        let mut observer = Client::new_version(&server, ws, 3).await;
        assert_ok(&observer.rpc("session.attention.watch", json!({})).await);
        let main_request = request_v2(&mut client, &session).await;
        let first = observer.notice("session.attention.changed").await;
        assert_eq!(first["params"]["pendingApprovalCount"], 1);
        let child = session
            .branch(
                "main".into(),
                0,
                dim_agent_runtime::BranchOptions {
                    prompt: "tool:confirm {}".into(),
                    source: dim_agent_types::BranchSource::Host {
                        operation_id: "branch-parent".into(),
                    },
                    title: None,
                },
            )
            .await
            .unwrap();
        let child_request = client.notice("approval.request").await["params"]["requestId"].clone();
        assert_ne!(main_request, child_request);
        let second = observer.notice("session.attention.changed").await;
        assert_eq!(second["params"]["pendingApprovalCount"], 2);
        let summaries = observer.rpc("session.summaries", json!({})).await;
        let row = &summaries["result"][0];
        assert_eq!(row["sessionId"], session.id());
        assert_eq!(row["pendingApprovalCount"], 2);
        assert_eq!(row["pendingQuestionCount"], 0);
        let request_time = |events: Vec<Arc<AgentEvent>>| {
            events
                .into_iter()
                .find(|e| matches!(e.kind, EventKind::ApprovalRequest(_)))
                .unwrap()
                .create_at
        };
        let main_time = request_time(branch_events(&session, "main", ..).await.unwrap());
        let child_time = request_time(branch_events(&session, &child, ..).await.unwrap());
        assert_eq!(row["lastAttentionAt"], main_time.min(child_time));
        let first = observer
            .rpc("session.attention.list", json!({"limit":1}))
            .await;
        let cursor = &first["result"]["nextCursor"];
        let next = observer
            .rpc("session.attention.list", json!({"limit":1,"cursor":cursor}))
            .await;
        assert!(next["result"].get("nextCursor").is_none());
        let mut ids = vec![(child.as_str(), child_time), ("main", main_time)];
        ids.sort_unstable();
        for (page, (id, time)) in [first, next].iter().zip(ids) {
            assert_eq!(
                page["result"]["branches"],
                json!([{
                    "sessionId":session.id(),"branchId":id,"pendingApprovalCount":1,"pendingQuestionCount":0,"lastAttentionAt":time
                }])
            );
        }
        assert_ok(
            &client
                .rpc(
                    "session.stop",
                    json!({"sessionId":session.id(),"branchId":"main"}),
                )
                .await,
        );
        assert_eq!(
            client.notice("approval.cancelled").await["params"]["requestId"],
            main_request
        );
        let summaries = observer.rpc("session.summaries", json!({})).await;
        assert_eq!(
            observer.notice("session.attention.changed").await["params"],
            json!({
                "sessionId":session.id(),"pendingApprovalCount":1,"pendingQuestionCount":0,"lastAttentionAt":child_time
            })
        );
        assert_eq!(summaries["result"][0]["pendingApprovalCount"], 1);
        assert_eq!(summaries["result"][0]["lastAttentionAt"], child_time);
        assert_eq!(
            client
                .rpc(
                    "approval.respond",
                    json!({"sessionId":session.id(),"branchId":"main","requestId":child_request,"decision":"allow"}),
                )
                .await["error"]["code"],
            -32602
        );
        assert_ok(
            &client
                .rpc(
                    "approval.respond",
                    json!({"sessionId":session.id(),"branchId":child,"requestId":child_request,"decision":"allow"}),
                )
                .await,
        );
        session.idle(&child).await.unwrap();
        let summaries = observer.rpc("session.summaries", json!({})).await;
        assert_eq!(
            observer.notice("session.attention.changed").await["params"],
            json!({
                "sessionId":session.id(),"pendingApprovalCount":0,"pendingQuestionCount":0
            })
        );
        assert_eq!(summaries["result"][0]["pendingApprovalCount"], 0);
        assert!(summaries["result"][0].get("lastAttentionAt").is_none());
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        let child_events = branch_events(&session, &child, ..).await.unwrap();
        assert!(child_events.iter().any(|e| matches!(&e.kind, EventKind::ApprovalRequest(data) if data.approval_id == child_request.as_str().unwrap())));
        assert!(child_events.iter().any(|e| matches!(&e.kind, EventKind::ApprovalRespond(data) if data.approval_id == child_request.as_str().unwrap())));
        assert!(
            !branch_events(&session, "main", ..)
                .await
                .unwrap()
                .iter()
                .any(|e| matches!(e.kind, EventKind::ApprovalRespond(_)))
        );
        assert_eq!(
            child_events
                .iter()
                .filter(|e| matches!(e.kind, EventKind::ToolResult(_)))
                .count(),
            1
        );
        assert_eq!(result_count(&session).await, 1);
        session.close().await.unwrap();
        server.shutdown();
        server.join().await.unwrap();
    }
}

#[tokio::test]
async fn rpc_reload_ends_idle_waiting_on_approval_and_keeps_the_request_answerable() {
    let probe = Arc::new(Probe::default());
    let (server, session, mut client, calls) = setup(false, probe).await;
    let mut watcher = Client::new_version(&server, false, 3).await;
    assert_ok(&watcher.rpc("session.attention.watch", json!({})).await);
    let request_id = request(&mut client, &session).await;
    assert_eq!(
        watcher.notice("session.attention.changed").await["params"]["pendingApprovalCount"],
        1
    );
    let idle = client
        .send("session.idle", json!({"sessionId":session.id()}))
        .await;
    assert_ok(&client.rpc("daemon.ping", json!({})).await);
    tokio::time::timeout(SETTLE, server.restart("Rpc"))
        .await
        .expect("reload does not wait on client input")
        .unwrap();
    assert_eq!(
        client.response(idle).await["error"]["data"]["appError"],
        "service_reloading"
    );
    assert_ok(
        &client
            .rpc(
                "approval.respond",
                json!({"sessionId":session.id(),"requestId":request_id,"decision":"allow"}),
            )
            .await,
    );
    assert_ok(
        &client
            .rpc("session.idle", json!({"sessionId":session.id()}))
            .await,
    );
    assert_eq!(
        watcher.notice("session.attention.changed").await["params"]["pendingApprovalCount"],
        0
    );
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    server.shutdown();
    server.join().await.unwrap();
}

#[tokio::test]
async fn tool_reload_cancels_a_pending_approval_fails_the_turn_and_the_session_continues() {
    for (version, sqlite) in [(1, false), (2, false), (1, true), (2, true)] {
        let dir = std::env::temp_dir().join(format!("dim-tool-reload-{}", uuid::Uuid::new_v4()));
        let store: Arc<dyn dim_agent_runtime::TimelineStore> = if sqlite {
            std::fs::create_dir_all(&dir).unwrap();
            let db = dim_app_server::storage::SqliteStorage::open(dir.join("db.sqlite")).unwrap();
            dim_app_server::storage::SqliteTimelineStore::new(db)
        } else {
            Arc::new(dim_agent_runtime::MemoryTimelineStore::default())
        };
        let probe = Arc::new(Probe::default());
        let (server, session, mut client, calls) =
            setup_store(false, probe.clone(), version, store).await;
        let branch = if version == 2 {
            json!("main")
        } else {
            Value::Null
        };
        let mut submit = json!({"sessionId":session.id(),"text":"tool:confirm {}"});
        if version == 2 {
            submit["branchId"] = branch.clone();
        }
        assert_ok(&client.rpc("session.submit", submit.clone()).await);
        let request = client.notice("approval.request").await;
        let stale = request["params"]["requestId"].clone();
        tokio::time::timeout(SETTLE, probe.tools.restart())
            .await
            .expect("reload settles in-flight work");
        let cancelled = client.notice("approval.cancelled").await;
        assert_eq!(cancelled["params"]["requestId"], stale);
        wait_events(&session, "turn/end", 1).await;
        let events = chain_events(&session, "main", ..).await.unwrap();
        assert_eq!(
            events
                .iter()
                .filter(|event| {
                    matches!(
                        &event.kind,
                        EventKind::ToolResult(data)
                            if data.results.iter().all(|r| r.result.is_error == Some(true))
                    )
                })
                .count(),
            1,
            "exactly one terminal for the reloaded batch"
        );
        assert!(events.iter().any(|event| matches!(
            &event.kind,
            EventKind::TurnEnd(data)
                if data.outcome == TurnOutcome::Failed { error: "capability reloading".into() }
        )));
        assert_eq!(
            events
                .iter()
                .filter(|event| matches!(event.kind, EventKind::ModelStart(_)))
                .count(),
            1,
            "no model request after the reload settled the call"
        );
        let mut respond = json!({"sessionId":session.id(),"requestId":stale,"decision":"allow"});
        if version == 2 {
            respond["branchId"] = branch.clone();
        }
        assert!(
            client.rpc("approval.respond", respond.clone()).await["error"].is_object(),
            "a settled approval cannot be answered"
        );

        assert_ok(&client.rpc("session.submit", submit).await);
        let request = client.notice("approval.request").await;
        respond["requestId"] = request["params"]["requestId"].clone();
        assert_ok(&client.rpc("approval.respond", respond).await);
        let mut idle = json!({"sessionId":session.id()});
        if version == 2 {
            idle["branchId"] = branch;
        }
        assert_ok(&client.rpc("session.idle", idle).await);
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert!(session.failure().is_none());
        server.shutdown();
        server.join().await.unwrap();
        let _ = std::fs::remove_dir_all(&dir);
    }
}

async fn settle_notices(client: &mut Client) {
    assert_ok(&client.rpc("daemon.ping", json!({})).await);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn attach_replay_and_cancellation_leave_no_pending_approval_on_both_transports() {
    for ws in [false, true] {
        let probe = Arc::new(Probe::default());
        let (server, session, mut owner, calls) = setup_version(ws, probe.clone(), 2).await;

        request_v2(&mut owner, &session).await;
        let (release, gate) = std::sync::mpsc::channel();
        *probe.cancel_gate.lock().unwrap() = Some(gate);
        let stopped = owner
            .send(
                "session.stop",
                json!({"sessionId":session.id(),"branchId":"main"}),
            )
            .await;
        reached(&probe.cancel_entered, "the cancellation commit").await;
        let mut late = Client::new_version(&server, !ws, 2).await;
        let attaching = late
            .send("session.attach", json!({"sessionId":session.id()}))
            .await;
        release.send(()).unwrap();
        assert_ok(&late.response(attaching).await);
        assert_ok(&owner.response(stopped).await);
        settle_notices(&mut late).await;
        assert!(
            late.notices
                .iter()
                .all(|notice| notice["method"] != "approval.request"),
            "a removed request is not replayed"
        );

        let replayed = request_v2(&mut owner, &session).await;
        let mut attached = Client::new_version(&server, ws, 2).await;
        assert_ok(
            &attached
                .rpc("session.attach", json!({"sessionId":session.id()}))
                .await,
        );
        assert_eq!(
            attached.notice("approval.request").await["params"]["requestId"],
            replayed
        );
        assert!(
            attached
                .notices
                .iter()
                .all(|notice| notice["method"] != "approval.cancelled"),
            "the end of a replayed request follows the replay"
        );
        assert_ok(
            &owner
                .rpc(
                    "session.stop",
                    json!({"sessionId":session.id(),"branchId":"main"}),
                )
                .await,
        );
        assert_eq!(
            attached.notice("approval.cancelled").await["params"]["requestId"],
            replayed
        );
        assert_eq!(calls.load(Ordering::SeqCst), 0);
        session.close().await.unwrap();
        server.shutdown();
        server.join().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn attach_delivers_pending_approval_requests_before_live_approval_resolutions() {
    for ws in [false, true] {
        let probe = Arc::new(Probe::default());
        let (server, session, mut owner, calls) = setup_version(ws, probe.clone(), 4).await;
        let offered = [dim_agent_types::APPROVAL_TOOL_FEATURE];
        session
            .submit("tool:confirm {}".into(), InputMode::Queue, "main")
            .await
            .unwrap();
        let live = owner.notice("approval.request").await;
        let request_id = live["params"]["requestId"].as_str().unwrap().to_owned();

        gate(&session, &probe).await;
        let responded = owner
            .send(
                "approval.respond",
                json!({
                    "sessionId": session.id(),
                    "branchId": "main",
                    "requestId": request_id,
                    "decision": "allow",
                }),
            )
            .await;
        tokio::time::timeout(SETTLE, async {
            loop {
                let events = branch_events(&session, "main", ..).await.unwrap();
                if events
                    .iter()
                    .any(|event| matches!(event.kind, EventKind::ApprovalRespond(_)))
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("approval/respond committed while dispatch is gated");

        let mut attached = Client::new_version_offering(&server, !ws, 4, &offered).await;
        assert_ok(
            &attached
                .rpc("session.attach", json!({"sessionId": session.id()}))
                .await,
        );
        probe.release.notify_one();
        assert_ok(&owner.response(responded).await);

        let mut ordered = Vec::new();
        for frame in std::mem::take(&mut attached.notices) {
            let method = frame["method"].as_str().unwrap_or_default();
            if matches!(method, "approval.request" | "approval.resolved")
                && frame["params"]["requestId"] == request_id
            {
                ordered.push(frame);
            }
        }
        tokio::time::timeout(SETTLE, async {
            while ordered.len() < 2 {
                let frame = attached.read("approval notice").await;
                let method = frame["method"].as_str().unwrap_or_default();
                if matches!(method, "approval.request" | "approval.resolved")
                    && frame["params"]["requestId"] == request_id
                {
                    ordered.push(frame);
                }
            }
        })
        .await
        .expect("attached client received pending request and live resolution");
        assert_eq!(
            ordered[0]["method"], "approval.request",
            "pending approval.request must precede live approval.resolved: {ordered:?}"
        );
        assert_eq!(
            ordered[0]["params"]["tool"],
            json!({"name": "confirm", "risk": "unclassified"}),
            "attach projection must carry the approval tool identity: {}",
            ordered[0]
        );
        assert_eq!(
            ordered[1]["method"], "approval.resolved",
            "live approval.resolved must follow pending approval.request: {ordered:?}"
        );
        session.idle("main").await.unwrap();
        assert_eq!(calls.load(Ordering::SeqCst), 1);

        session
            .submit("tool:confirm {}".into(), InputMode::Queue, "main")
            .await
            .unwrap();
        let second_live = owner.notice("approval.request").await;
        let second_id = second_live["params"]["requestId"]
            .as_str()
            .unwrap()
            .to_owned();
        gate(&session, &probe).await;
        let second_responded = owner
            .send(
                "approval.respond",
                json!({
                    "sessionId": session.id(),
                    "branchId": "main",
                    "requestId": second_id,
                    "decision": "allow",
                }),
            )
            .await;
        tokio::time::timeout(SETTLE, async {
            loop {
                let events = branch_events(&session, "main", ..).await.unwrap();
                if events.iter().any(|event| {
                    matches!(
                        &event.kind,
                        EventKind::ApprovalRespond(data) if data.approval_id == second_id
                    )
                }) {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("second approval/respond committed while dispatch is gated");

        let mut concurrent = Client::new_version_offering(&server, ws, 4, &offered).await;
        let attaching = concurrent
            .send("session.attach", json!({"sessionId": session.id()}))
            .await;
        probe.release.notify_one();
        assert_ok(&concurrent.response(attaching).await);
        assert_ok(&owner.response(second_responded).await);
        settle_notices(&mut concurrent).await;
        let second_frames: Vec<_> = concurrent
            .notices
            .iter()
            .filter(|frame| {
                matches!(
                    frame["method"].as_str(),
                    Some("approval.request" | "approval.resolved")
                ) && frame["params"]["requestId"] == second_id
            })
            .collect();
        let request_count = second_frames
            .iter()
            .filter(|frame| frame["method"] == "approval.request")
            .count();
        assert!(
            request_count <= 1,
            "pending approval.request must not be duplicated: {second_frames:?}"
        );
        if let Some(request_pos) = second_frames
            .iter()
            .position(|frame| frame["method"] == "approval.request")
        {
            assert!(
                second_frames[..request_pos]
                    .iter()
                    .all(|frame| frame["method"] != "approval.resolved"),
                "approval.resolved must never precede approval.request: {second_frames:?}"
            );
        }
        session.idle("main").await.unwrap();
        assert_eq!(calls.load(Ordering::SeqCst), 2);
        session.close().await.unwrap();
        server.shutdown();
        server.join().await.unwrap();
    }
}

struct PersistentApprovalTool(Arc<AtomicUsize>);
impl ToolDriver for PersistentApprovalTool {
    fn definitions(&self) -> Vec<ToolDefinition> {
        let mut definition = dim_agent_capabilities::tool_registry::definition(
            "confirm",
            "Approval test",
            json!({"type":"object"}),
        );
        definition.risk = Some("persistent_configuration".into());
        vec![definition]
    }
    fn execute(
        &self,
        _: ToolCall,
        _: ToolExecutionContext,
        _: CancellationToken,
    ) -> HostFuture<'_, ToolResult> {
        Box::pin(async move {
            self.0.fetch_add(1, Ordering::SeqCst);
            Ok(ToolResult::text("confirmed"))
        })
    }
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct StrictApproval {
    session_id: String,
    branch_id: String,
    request_id: String,
    source: dim_agent_types::BranchSource,
    call: dim_agent_types::ApprovalCallView,
    reason: String,
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_negotiated_approval_carries_the_tool_identity_and_replays_it() {
    const APPROVAL_TOOL: &str = "session.approval.tool";
    let offered = ["session.mcp.identity", APPROVAL_TOOL];
    let (server, session, mut client, calls) = setup_store_offering(
        false,
        Arc::new(Probe::default()),
        4,
        Arc::new(dim_agent_runtime::MemoryTimelineStore::default()),
        &offered,
    )
    .await;
    assert!(
        client
            .features
            .as_array()
            .is_some_and(|features| features.contains(&json!(APPROVAL_TOOL))),
        "the daemon must advertise the approval tool feature: {}",
        client.features
    );
    session
        .submit("tool:confirm {}".into(), InputMode::Queue, "main")
        .await
        .unwrap();
    let live = client.notice("approval.request").await;
    assert_eq!(
        live["params"]["tool"],
        json!({"name":"confirm","risk":"unclassified"}),
        "{live}"
    );
    assert!(live["params"]["call"].get("mcp").is_none(), "{live}");
    let mut plain_live = Client::new_version_without_features(&server, false, 4).await;
    assert_ok(
        &plain_live
            .rpc("session.attach", json!({"sessionId":session.id()}))
            .await,
    );
    let plain_live = plain_live.notice("approval.request").await;
    assert!(
        plain_live["params"].get("tool").is_none(),
        "a v4 client that did not declare the feature must keep the old live frame: {plain_live}"
    );
    let mut reconnect = Client::new_version_offering(&server, true, 4, &offered).await;
    assert_ok(
        &reconnect
            .rpc("session.attach", json!({"sessionId":session.id()}))
            .await,
    );
    assert_eq!(reconnect.notice("approval.request").await, live);
    let mut plain = Client::new_version_without_features(&server, false, 4).await;
    assert_ok(
        &plain
            .rpc("session.attach", json!({"sessionId":session.id()}))
            .await,
    );
    let unnegotiated = plain.notice("approval.request").await;
    assert!(
        unnegotiated["params"].get("tool").is_none(),
        "a client that did not declare the feature must keep the old frame: {unnegotiated}"
    );
    let strict: StrictApproval = serde_json::from_value(unnegotiated["params"].clone()).unwrap();
    assert_eq!(strict.session_id, session.id());
    assert_eq!(strict.branch_id, "main");
    assert_eq!(
        strict.request_id,
        unnegotiated["params"]["requestId"].as_str().unwrap()
    );
    assert_eq!(strict.call.name, "confirm");
    assert_eq!(strict.reason, "Reviewed approval reason");
    assert_eq!(
        strict.source,
        serde_json::from_value(live["params"]["source"].clone()).unwrap()
    );
    assert_ok(
        &client
            .rpc(
                "approval.respond",
                json!({"sessionId":session.id(),"branchId":"main","requestId":live["params"]["requestId"],"decision":"allow"}),
            )
            .await,
    );
    session.idle("main").await.unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    session.close().await.unwrap();
    server.shutdown();
    server.join().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_v3_approval_without_the_feature_keeps_the_old_frame() {
    let (server, session, mut client, _) = setup_store_offering(
        false,
        Arc::new(Probe::default()),
        3,
        Arc::new(dim_agent_runtime::MemoryTimelineStore::default()),
        &[],
    )
    .await;
    session
        .submit("tool:confirm {}".into(), InputMode::Queue, "main")
        .await
        .unwrap();
    let notice = client.notice("approval.request").await;
    assert!(
        notice["params"].get("tool").is_none(),
        "a v3 client that did not declare the feature keeps the old frame: {notice}"
    );
    let strict: StrictApproval = serde_json::from_value(notice["params"].clone()).unwrap();
    assert_eq!(strict.session_id, session.id());
    assert_eq!(strict.call.name, "confirm");
    assert_ok(
        &client
            .rpc(
                "approval.respond",
                json!({"sessionId":session.id(),"branchId":"main","requestId":notice["params"]["requestId"],"decision":"allow"}),
            )
            .await,
    );
    session.idle("main").await.unwrap();
    server.shutdown();
    server.join().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_unclassified_tool_description_reports_unclassified() {
    let calls = Arc::new(AtomicUsize::new(0));
    let tools = Arc::new(PersistentApprovalTool(calls.clone()));
    let (server, session, mut client, _) = setup_store_tools(
        false,
        Arc::new(Probe::default()),
        4,
        Arc::new(dim_agent_runtime::MemoryTimelineStore::default()),
        &["session.mcp.identity", "session.approval.tool"],
        tools,
        calls.clone(),
    )
    .await;
    session
        .submit("tool:confirm {}".into(), InputMode::Queue, "main")
        .await
        .unwrap();
    let notice = client.notice("approval.request").await;
    assert_eq!(
        notice["params"]["tool"],
        json!({"name":"confirm","risk":"unclassified"}),
        "{notice}"
    );
    assert_ok(
        &client
            .rpc(
                "approval.respond",
                json!({"sessionId":session.id(),"branchId":"main","requestId":notice["params"]["requestId"],"decision":"allow"}),
            )
            .await,
    );
    session.idle("main").await.unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    session.close().await.unwrap();
    server.shutdown();
    server.join().await.unwrap();
}

struct OwnerTestPart {
    methods: rutis::host::Key<dim_agent_capabilities::methods::SessionMethods>,
    tools: rutis::host::Key<dim_agent_capabilities::tool_registry::ToolRegistry>,
    registry: Arc<std::sync::OnceLock<Arc<dim_agent_capabilities::tool_registry::ToolRegistry>>>,
    closed: Arc<Notify>,
}
impl OwnerTestPart {
    fn new(
        names: &dim_agent_runtime::Names<'_>,
        registry: Arc<
            std::sync::OnceLock<Arc<dim_agent_capabilities::tool_registry::ToolRegistry>>,
        >,
        closed: Arc<Notify>,
    ) -> rutis::Result<Self> {
        Ok(Self {
            methods: names.key()?,
            tools: names.key()?,
            registry,
            closed,
        })
    }
}
impl rutis::host::DynPlugin for OwnerTestPart {
    fn name(&self) -> &str {
        "approval-owner-test"
    }
    fn injects(&self) -> Vec<rutis::host::TypeKey> {
        vec![self.methods.erase(), self.tools.erase()]
    }
    fn apply<'a>(
        &'a self,
        ctx: &'a rutis::Ctx,
    ) -> rutis::host::BoxFuture<'a, rutis::Result<rutis::host::Effect>> {
        Box::pin(async move {
            use dim_agent_capabilities::methods::{Interruption, MethodDecl};
            let methods = ctx.require_at(&self.methods)?;
            let tools = ctx.require_at(&self.tools)?;
            let _ = self.registry.set(tools);
            let closed = self.closed.clone();
            dim_agent_capabilities::methods::SessionMethods::register_handler(
                &methods,
                ctx,
                "session.owner_probe",
                vec![MethodDecl::new(
                    "session.owner_probe.hold",
                    false,
                    Interruption::Drain,
                )],
                Arc::new(move |call, _, _| {
                    let closed = closed.clone();
                    Box::pin(async move {
                        if let Some(caller) = call.origin.caller {
                            tokio::spawn(async move {
                                caller.closed().await;
                                closed.notify_one();
                            });
                        }
                        Ok(json!({}))
                    })
                }),
            )?;
            Ok(rutis::host::Effect::Done)
        })
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_temporary_mcp_approval_names_its_owner_per_receiving_connection() {
    use dim_app_server::mcp::{McpSession, McpSourceState};
    let root = tempfile::tempdir().unwrap();
    let state = root.path().join("state");
    std::fs::create_dir_all(&state).unwrap();
    let fixture =
        std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/mcp-minimal.cjs");
    let fixture = fixture.to_str().unwrap().to_owned();
    std::fs::write(
        state.join("mcp.json"),
        json!({"mcpServers":{"docs":{"command":"node","args":[fixture],"cwd":root.path().to_str().unwrap()}}})
            .to_string(),
    )
    .unwrap();
    let registry = Arc::new(std::sync::OnceLock::new());
    let closed = Arc::new(Notify::new());
    let mut builder = AgentBuilder::new(AgentConfig::default());
    defaults::install(&mut builder);
    defaults::mock_model_hosts(&mut builder);
    dim_agent_capabilities::defaults::tool_host(&mut builder, Arc::new(MockTools));
    builder.require_feature(
        Feature::new("approval-owner-test").session("approval-owner-test", {
            let registry = registry.clone();
            let closed = closed.clone();
            move |names| {
                Ok(Box::new(OwnerTestPart::new(
                    names,
                    registry.clone(),
                    closed.clone(),
                )?))
            }
        }),
    );
    let server = serve(
        builder,
        ServerConfig {
            unix_path: Some(
                std::path::PathBuf::from("/tmp")
                    .join(format!("dim-approval-owner-{}/s", uuid::Uuid::new_v4())),
            ),
            target_home: Some(state.clone()),
            model_catalog: Some(Arc::new(
                dim_agent_aimux::AimuxModels::from_config(
                    serde_json::from_value(json!({
                        "defaultModel": {"providerId":"local","modelId":"fixture"},
                        "providers": [{
                            "id": "local",
                            "kind": "openai-compatible",
                            "apiKeyEnv": null,
                            "baseUrl": "http://127.0.0.1:1/v1",
                            "compatible": null,
                            "models": [{
                                "id": "fixture",
                                "contextWindow": 128000,
                                "maxOutputTokens": 16384,
                                "config": {"maxTokens": 16384}
                            }]
                        }]
                    }))
                    .unwrap(),
                )
                .unwrap(),
            )),
            file_roots: vec![root.path().to_path_buf()],
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let agent = server.agent().unwrap();
    const FEATURES: [&str; 2] = ["session.mcp.identity", "session.approval.tool"];
    let mut a = Client::new_version_offering(&server, false, 4, &FEATURES).await;
    let created = a
        .rpc(
            "session.create",
            json!({"cwd":root.path().to_str().unwrap(),"permissionPolicy":{"preset":"workspace-write"}}),
        )
        .await;
    assert_ok(&created);
    let session = agent
        .get_session(created["result"]["sessionId"].as_str().unwrap())
        .unwrap();
    assert_ok(
        &a.rpc("session.attach", json!({"sessionId":session.id()}))
            .await,
    );
    let mut b = Client::new_version_offering(&server, false, 4, &FEATURES).await;
    assert_ok(
        &b.rpc("session.attach", json!({"sessionId":session.id()}))
            .await,
    );
    let mcp = settled("the MCP Session service is published", async {
        loop {
            if let Ok(mcp) = session.session_service::<McpSession>() {
                return mcp;
            }
            tokio::task::yield_now().await;
        }
    })
    .await;
    settled("the configured MCP entry is ready", async move {
        loop {
            if matches!(
                mcp.state().servers.get("docs"),
                Some(McpSourceState::Ready { .. })
            ) {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    let servers =
        json!({"ops":{"command":"node","args":[fixture],"cwd":root.path().to_str().unwrap()}});
    let a_binding = uuid::Uuid::new_v4().to_string();
    assert_ok(
        &a.rpc(
            "session.mcp_temporary.attach",
            json!({"sessionId":session.id(),"bindingId":a_binding,"servers":servers}),
        )
        .await,
    );
    let b_binding = uuid::Uuid::new_v4().to_string();
    assert_ok(
        &b.rpc(
            "session.mcp_temporary.attach",
            json!({"sessionId":session.id(),"bindingId":b_binding,"servers":servers}),
        )
        .await,
    );
    let registry = registry.get().expect("the Session mounts a ToolRegistry");
    let named = |server_id: &str| {
        registry
            .declarations()
            .tools
            .into_iter()
            .find(|definition| {
                definition.metadata.as_ref().is_some_and(|metadata| {
                    metadata.mcp_server_id.as_deref() == Some(server_id)
                        && metadata.mcp_original_tool_name.as_deref() == Some("fixture_tool")
                })
            })
            .unwrap_or_else(|| panic!("{server_id}/fixture_tool was not declared"))
            .name
    };
    let a_tool = named(&format!("temporary:{a_binding}:ops"));
    let user_tool = named("docs");
    session
        .submit(format!("tool:{a_tool} {{}}"), InputMode::Queue, "main")
        .await
        .unwrap();
    let live_a = a.notice("approval.request").await;
    assert_eq!(
        live_a["params"]["tool"]["mcp"]["source"], "temporary",
        "{live_a}"
    );
    assert_eq!(
        live_a["params"]["tool"]["mcp"],
        json!({"source":"temporary","server":"ops","tool":"fixture_tool","owner":"self"}),
        "{live_a}"
    );
    let live_b = b.notice("approval.request").await;
    assert_eq!(
        live_b["params"]["tool"]["mcp"],
        json!({"source":"temporary","server":"ops","tool":"fixture_tool","owner":"other"}),
        "{live_b}"
    );
    assert_eq!(
        live_b["params"]["requestId"], live_a["params"]["requestId"],
        "{live_b}"
    );
    assert_ok(
        &a.rpc("session.attach", json!({"sessionId":session.id()}))
            .await,
    );
    let replay_a = a.notice("approval.request").await;
    assert_eq!(
        replay_a["params"]["tool"]["mcp"]["owner"], "self",
        "{replay_a}"
    );
    assert_eq!(
        replay_a["params"]["requestId"], live_a["params"]["requestId"],
        "{replay_a}"
    );
    assert_ok(
        &b.rpc("session.attach", json!({"sessionId":session.id()}))
            .await,
    );
    let replay_b = b.notice("approval.request").await;
    assert_eq!(
        replay_b["params"]["tool"]["mcp"]["owner"], "other",
        "{replay_b}"
    );
    let mut plain = Client::new_version_without_features(&server, false, 4).await;
    assert_ok(
        &plain
            .rpc("session.attach", json!({"sessionId":session.id()}))
            .await,
    );
    let unnegotiated = plain.notice("approval.request").await;
    assert!(
        unnegotiated["params"].get("tool").is_none(),
        "a client that did not declare the feature keeps the old frame: {unnegotiated}"
    );
    assert_ok(
        &a.rpc(
            "session.owner_probe.hold",
            json!({"sessionId":session.id()}),
        )
        .await,
    );
    drop(a);
    settled("the first connection closed", closed.notified()).await;
    assert_ok(
        &b.rpc("session.attach", json!({"sessionId":session.id()}))
            .await,
    );
    let unowned = b.notice("approval.request").await;
    assert_eq!(
        unowned["params"]["tool"]["mcp"]["owner"], "unknown",
        "{unowned}"
    );
    assert_eq!(
        unowned["params"]["requestId"], live_a["params"]["requestId"],
        "{unowned}"
    );
    let mut reconnected = Client::new_version_offering(&server, false, 4, &FEATURES).await;
    assert_ok(
        &reconnected
            .rpc("session.attach", json!({"sessionId":session.id()}))
            .await,
    );
    let before_rebind = reconnected.notice("approval.request").await;
    assert_eq!(
        before_rebind["params"]["tool"]["mcp"]["owner"], "unknown",
        "{before_rebind}"
    );
    assert_ok(
        &reconnected
            .rpc(
                "session.mcp_temporary.attach",
                json!({"sessionId":session.id(),"bindingId":a_binding,"servers":servers}),
            )
            .await,
    );
    assert_ok(
        &reconnected
            .rpc("session.attach", json!({"sessionId":session.id()}))
            .await,
    );
    let restored = reconnected.notice("approval.request").await;
    assert_eq!(
        restored["params"]["tool"]["mcp"]["owner"], "self",
        "{restored}"
    );
    assert_ok(
        &b.rpc(
            "session.mcp_temporary.attach",
            json!({"sessionId":session.id(),"bindingId":a_binding,"servers":servers}),
        )
        .await,
    );
    assert_ok(
        &reconnected
            .rpc("session.attach", json!({"sessionId":session.id()}))
            .await,
    );
    let kept = reconnected.notice("approval.request").await;
    assert_eq!(kept["params"]["tool"]["mcp"]["owner"], "self", "{kept}");
    assert_ok(
        &b.rpc("session.attach", json!({"sessionId":session.id()}))
            .await,
    );
    let still_other = b.notice("approval.request").await;
    assert_eq!(
        still_other["params"]["tool"]["mcp"]["owner"], "other",
        "{still_other}"
    );
    assert_ok(
        &b.rpc(
            "approval.respond",
            json!({"sessionId":session.id(),"branchId":"main","requestId":live_a["params"]["requestId"],"decision":"deny"}),
        )
        .await,
    );
    session.idle("main").await.unwrap();
    session
        .submit(format!("tool:{user_tool} {{}}"), InputMode::Queue, "main")
        .await
        .unwrap();
    let user_a = reconnected.notice("approval.request").await;
    assert_eq!(
        user_a["params"]["tool"]["mcp"]["source"], "user",
        "{user_a}"
    );
    assert!(
        user_a["params"]["tool"]["mcp"].get("owner").is_none(),
        "a configured entry carries no owner: {user_a}"
    );
    let user_b = b.notice("approval.request").await;
    assert!(
        user_b["params"]["tool"]["mcp"].get("owner").is_none(),
        "a configured entry carries no owner: {user_b}"
    );
    assert_ok(
        &b.rpc(
            "approval.respond",
            json!({"sessionId":session.id(),"branchId":"main","requestId":user_a["params"]["requestId"],"decision":"deny"}),
        )
        .await,
    );
    session.idle("main").await.unwrap();
    session.close().await.unwrap();
    server.shutdown();
    server.join().await.unwrap();
}
