//! Questions through the public RPC interface (design Appendix D): Rpc
//! routes `session.question.respond` to the Session it names, the answer
//! arrives as the batch's `step/tool-result`, a fork cannot cut a pending
//! question, and an answer names its call by request as well as call id.
use super::deletion::Store;
use super::*;
use dim_agent_capabilities::host::{ModelChunk, ModelConnection, ModelDriver, ModelStream};
use dim_agent_types::{MessageContent, MessagePart, ModelRequest, ToolContent};

const ASK: &str = r#"tool:ask_user {"questions":[{"header":"Database","question":"Which database?","options":[{"label":"PostgreSQL","description":"managed"},{"label":"SQLite"}]}]}"#;

async fn launch_questions(store: &Store) -> RunningServer {
    launch_with(
        Arc::new(MockTools),
        store.config(),
        dim_agent_questions::install,
    )
    .await
    .0
}
async fn session(client: &mut Client, interactive: bool) -> String {
    let mut params = create(json!(["ask_user"]));
    params["interactive"] = json!(interactive);
    let created = client.rpc("session.create", params).await;
    assert_ok(&created);
    let sid = created["result"]["sessionId"].as_str().unwrap().to_owned();
    assert_ok(&client.rpc("session.attach", json!({"sessionId":sid})).await);
    sid
}
async fn submit(client: &mut Client, sid: &str, text: &str) {
    assert_ok(
        &client
            .rpc(
                "session.submit",
                json!({"sessionId":sid,"branchId":"main","text":text}),
            )
            .await,
    );
}
/// The next `session.event` step named `name`, as its notice params.
async fn step(client: &mut Client, name: &str) -> Value {
    loop {
        let notice = client.notice("session.event").await;
        let event = &notice["params"]["event"];
        if event["type"] == "step" && event["name"] == name {
            return notice["params"].clone();
        }
    }
}
fn respond(sid: &str, request: &str, call: &str, answers: Value) -> Value {
    json!({"sessionId":sid,"branchId":"main","requestId":request,"callId":call,"answers":answers})
}
/// The `request_id` of a `step/tool-call` notice: with the call id, the name
/// a client answers the call by.
fn request(asked: &Value) -> String {
    asked["event"]["data"]["request_id"]
        .as_str()
        .unwrap()
        .to_owned()
}
fn app_error(reply: &Value) -> &str {
    reply["error"]["data"]["appError"]
        .as_str()
        .unwrap_or_else(|| panic!("expected an error reply: {reply}"))
}
/// Waits until the handler registered `call` of `request`: an empty answer
/// list is refused as invalid only while the call waits.
async fn waiting(client: &mut Client, sid: &str, request: &str, call: &str) {
    for _ in 0..500 {
        let reply = client
            .rpc(
                "session.question.respond",
                respond(sid, request, call, json!([])),
            )
            .await;
        match app_error(&reply) {
            "invalid_params" => return,
            "question_not_pending" => tokio::time::sleep(Duration::from_millis(20)).await,
            other => panic!("{other}: {reply}"),
        }
    }
    panic!("{call} never waited");
}

#[tokio::test]
async fn an_unattached_client_discovers_and_clears_question_attention() {
    let store = Store::new();
    let server = launch_questions(&store).await;
    let mut worker = Client::new_version(&server, false, 4).await;
    let sid = session(&mut worker, true).await;
    let mut watcher = Client::new_version(&server, false, 4).await;
    assert_ok(&watcher.rpc("session.attention.watch", json!({})).await);
    assert_ok(&watcher.rpc("session.attention.watch", json!({})).await);
    let mut older = Client::new_version(&server, false, 3).await;
    assert_ok(&older.rpc("session.attention.watch", json!({})).await);
    let mut held =
        dim_app_server::storage::timeline_testing::hold_publication(&sid, "main", "step/tool-call");
    submit(&mut worker, &sid, ASK).await;
    tokio::time::timeout(Duration::from_secs(10), held.arrived())
        .await
        .expect("the question reached the store");
    let summaries = worker.rpc("session.summaries", json!({})).await;
    let row = &summaries["result"][0];
    assert_eq!(row["sessionId"], sid);
    assert_eq!(row["pendingQuestionCount"], 0);
    assert!(row.get("lastAttentionAt").is_none());
    let pending = worker
        .rpc(
            "session.question.pending",
            json!({"sessionId":sid,"branchId":"main"}),
        )
        .await;
    assert_eq!(pending["result"]["batches"], json!([]));
    assert_eq!(
        watcher.rpc("session.attention.list", json!({})).await["result"]["branches"],
        json!([])
    );
    assert!(
        watcher
            .notices
            .iter()
            .all(|notice| notice["method"] != "session.attention.changed")
    );
    held.release();
    let change = watcher.notice("session.attention.changed").await;
    assert_eq!(change["params"]["sessionId"], sid);
    assert_eq!(change["params"]["pendingQuestionCount"], 1);
    assert_eq!(
        older.rpc("session.attention.list", json!({})).await["result"]["branches"],
        json!([])
    );
    assert!(
        older
            .notices
            .iter()
            .all(|notice| notice["method"] != "session.attention.changed")
    );
    drop(watcher);
    let asked = step(&mut worker, "tool-call").await;
    let request_id = request(&asked);
    let call_id = asked["event"]["data"]["calls"][0]["id"].as_str().unwrap();
    assert_ok(&worker.rpc("session.detach", json!({"sessionId":sid})).await);
    drop(worker);

    let mut observer = Client::new_version(&server, false, 4).await;
    for feature in [
        "session.summaries.attention",
        "session.attention.watch",
        "session.attention.list",
    ] {
        assert!(
            observer
                .features
                .as_array()
                .unwrap()
                .contains(&json!(feature))
        );
    }
    assert_ok(&observer.rpc("session.attention.watch", json!({})).await);
    let summaries = observer.rpc("session.summaries", json!({})).await;
    let page = observer.rpc("session.catalog", json!({"limit":1})).await;
    let oldest = summaries["result"][0]["lastAttentionAt"].as_u64().unwrap();
    for row in [&summaries["result"][0], &page["result"]["sessions"][0]] {
        assert_eq!(row["sessionId"], sid);
        assert_eq!(row["attachedClients"], 0);
        assert_eq!(row["pendingQuestionCount"], 1);
        assert_eq!(row["pendingApprovalCount"], 0);
        assert_eq!(row["lastAttentionAt"], oldest);
    }
    for limit in [0, 201] {
        assert_eq!(
            app_error(
                &observer
                    .rpc("session.attention.list", json!({"limit":limit}))
                    .await
            ),
            "invalid_params"
        );
    }
    let listing = observer.rpc("session.attention.list", json!({})).await;
    assert_eq!(
        listing["result"],
        json!({"branches":[{
            "sessionId":sid,"branchId":"main","pendingApprovalCount":0,"pendingQuestionCount":1,"lastAttentionAt":oldest
        }]})
    );
    assert_eq!(
        change["params"],
        json!({
            "sessionId":sid,"pendingApprovalCount":0,"pendingQuestionCount":1,"lastAttentionAt":oldest
        })
    );
    let routed = server.agent().unwrap().routed_session(&sid).unwrap();
    assert_eq!(
        routed
            .scope()
            .call(dim_agent_runtime::SessionCall::new(
                "questions",
                "pendingSummary",
                vec![]
            ))
            .await
            .unwrap(),
        Some(json!({"count": 1, "oldestAt": oldest}))
    );

    assert_eq!(
        routed
            .scope()
            .call(dim_agent_runtime::SessionCall::new(
                "questions",
                "pendingByBranch",
                vec![]
            ))
            .await
            .unwrap(),
        Some(json!({"main":{"count":1,"oldestAt":oldest}}))
    );

    assert_ok(
        &observer
            .rpc("session.attach", json!({"sessionId":sid}))
            .await,
    );
    assert_ok(&observer.rpc("session.question.respond", json!({
        "sessionId":sid,"branchId":"main","requestId":request_id,"callId":call_id,"declined":true
    })).await);
    assert_eq!(
        observer.notice("session.attention.changed").await["params"],
        json!({
            "sessionId":sid,"pendingApprovalCount":0,"pendingQuestionCount":0
        })
    );
    let page = observer.rpc("session.catalog", json!({})).await;
    let row = &page["result"]["sessions"][0];
    assert_eq!(row["pendingQuestionCount"], 0);
    assert!(row.get("lastAttentionAt").is_none());
    let second = session(&mut observer, true).await;
    let mut detached = Client::new_version(&server, false, 4).await;
    assert_ok(&detached.rpc("session.attention.watch", json!({})).await);
    submit(&mut observer, &second, ASK).await;
    assert_eq!(
        detached.notice("session.attention.changed").await["params"]["pendingQuestionCount"],
        1
    );
    assert_ok(
        &observer
            .rpc("session.close", json!({"sessionId":second}))
            .await,
    );
    assert_eq!(
        detached.notice("session.attention.changed").await["params"],
        json!({
            "sessionId":second,"pendingApprovalCount":0,"pendingQuestionCount":0
        })
    );
    server.shutdown();
    server.join().await.unwrap();
}

/// Acceptance 1, 4 and 8 on the wire: the method is listed for the Session,
/// rejected answers keep the call waiting, the first answer is the call's
/// result and a second finds nothing; the batch's `step/tool-result` carries
/// the answer and a fork at the pending call is refused.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_client_answers_a_waiting_question_through_rpc() {
    let store = Store::new();
    let server = launch_questions(&store).await;
    let mut client = Client::new_version(&server, false, 3).await;
    let sid = session(&mut client, true).await;
    let mut mobile = Client::new_version(&server, false, 4).await;
    assert!(
        mobile
            .features
            .as_array()
            .unwrap()
            .contains(&json!("session.attach.mobile.questions"))
    );
    assert_ok(
        &mobile
            .rpc("session.attach", json!({"sessionId":sid,"mobile":true}))
            .await,
    );
    let methods = client
        .rpc("session.methods", json!({"sessionId":sid}))
        .await;
    assert!(
        methods["result"]["methods"]
            .as_array()
            .unwrap()
            .contains(&json!({"name":"session.question.respond","mutating":true})),
        "{methods}"
    );

    assert!(
        methods["result"]["methods"]
            .as_array()
            .unwrap()
            .contains(&json!({"name":"session.question.pending","mutating":false}))
    );

    let submitted = client
        .rpc(
            "session.submit",
            json!({"sessionId":sid,"branchId":"main","text":ASK}),
        )
        .await;
    assert_ok(&submitted);
    let submitted_input = submitted["result"]["event"]["id"].clone();
    let asked = step(&mut client, "tool-call").await;
    assert_eq!(asked["branchId"], "main");
    let call = &asked["event"]["data"]["calls"][0];
    assert_eq!(call["name"], "ask_user");
    let call_id = call["id"].as_str().unwrap().to_owned();
    let request_id = request(&asked);
    let call_sequence = asked["event"]["sequence"].as_u64().unwrap();
    loop {
        let notice = mobile.notice("session.mobile.event").await;
        let event = &notice["params"]["event"];
        if event["sequence"] == call_sequence {
            assert_eq!(event["kind"], "tool_calls");
            assert_eq!(event["dispatched"], true);
            assert_eq!(&event["calls"][0], call);
            break;
        }
        assert!(event["sequence"].as_u64().unwrap() < call_sequence);
        assert_ne!(event["kind"], "incomplete");
    }
    waiting(&mut client, &sid, &request_id, &call_id).await;

    let pending = client
        .rpc(
            "session.question.pending",
            json!({"sessionId":sid,"branchId":"main"}),
        )
        .await;
    assert_ok(&pending);
    assert_eq!(
        pending["result"]["batches"],
        json!([{
            "eventId":asked["event"]["id"], "sequence":call_sequence,
            "requestId":request_id, "calls":[call]
        }])
    );
    assert!(pending["result"]["next"].is_null());
    let through = pending["result"]["through"].clone();

    let active = client
        .rpc(
            "session.turn.get",
            json!({"sessionId":sid,"branchId":"main"}),
        )
        .await;
    assert_ok(&active);
    assert_eq!(
        active["result"]["turn"]["turnId"],
        asked["event"]["data"]["turn_id"]
    );
    assert_eq!(active["result"]["turn"]["ended"], false);
    let identified = client.rpc("session.turn.get",json!({"sessionId":sid,"branchId":"main","inputId":submitted_input,"through":active["result"]["through"]})).await;
    assert_ok(&identified);
    assert_eq!(identified["result"]["turn"], active["result"]["turn"]);
    assert!(identified["result"]["output"].is_null());
    let ambiguous = client.rpc("session.turn.get",json!({"sessionId":sid,"branchId":"main","inputId":submitted_input,"turnId":active["result"]["turn"]["turnId"]})).await;
    assert_eq!(app_error(&ambiguous), "invalid_params");
    let queued = client.rpc("session.submit", json!({"sessionId":sid,"branchId":"main","text":"queued outside the transcript window","mode":"queue"})).await;
    assert_ok(&queued);
    let input_id = queued["result"]["event"]["id"].clone();
    let unconsumed = client
        .rpc(
            "session.turn.get",
            json!({"sessionId":sid,"branchId":"main","inputId":input_id}),
        )
        .await;
    assert_ok(&unconsumed);
    assert!(unconsumed["result"]["turn"].is_null());
    let inputs = client
        .rpc(
            "session.input.pending",
            json!({"sessionId":sid,"branchId":"main"}),
        )
        .await;
    assert_ok(&inputs);
    assert_eq!(
        inputs["result"]["inputs"].as_array().unwrap().len(),
        1,
        "{inputs}"
    );
    assert_eq!(inputs["result"]["inputs"][0]["inputId"], input_id);
    assert_eq!(inputs["result"]["inputs"][0]["applied"], false);
    assert!(inputs["result"]["inputs"][0].get("blocks").is_none());
    let withdrawn = client
        .rpc(
            "session.input.withdraw",
            json!({"sessionId":sid,"branchId":"main","inputId":input_id}),
        )
        .await;
    assert_ok(&withdrawn);
    loop {
        let notice = client.notice("session.event").await;
        if notice["params"]["event"]["sequence"] == withdrawn["result"]["sequence"] {
            break;
        }
    }
    let empty_inputs = client
        .rpc(
            "session.input.pending",
            json!({"sessionId":sid,"branchId":"main"}),
        )
        .await;
    assert_eq!(
        empty_inputs["result"]["inputs"],
        json!([]),
        "{empty_inputs}"
    );
    let deleted_turn = client
        .rpc(
            "session.turn.get",
            json!({"sessionId":sid,"branchId":"main","inputId":input_id}),
        )
        .await;
    assert_ok(&deleted_turn);
    assert!(deleted_turn["result"]["turn"].is_null());
    assert_eq!(deleted_turn["result"]["inputDeleted"], true);
    let old_inputs = client
        .rpc(
            "session.input.pending",
            json!({"sessionId":sid,"branchId":"main","through":inputs["result"]["through"]}),
        )
        .await;
    assert_eq!(old_inputs["result"], inputs["result"]);

    let fork = client
        .rpc("session.fork", json!({"sessionId":sid,"at":call_sequence}))
        .await;
    assert_eq!(app_error(&fork), "session_invalid_input");
    assert!(
        fork["error"]["message"]
            .as_str()
            .unwrap()
            .contains("without results"),
        "{fork}"
    );

    let sqlite = json!([{"questionId":"1","selected":["SQLite"]}]);
    for (params, code) in [
        (
            json!({"sessionId":sid,"branchId":"main","requestId":request_id,"callId":call_id}),
            "invalid_params",
        ),
        (
            json!({"sessionId":sid,"branchId":"main","callId":call_id,"answers":sqlite}),
            "invalid_params",
        ),
        (
            respond(
                &sid,
                &request_id,
                &call_id,
                json!([{"questionId":"1","selected":["MySQL"]}]),
            ),
            "invalid_params",
        ),
        (
            json!({"sessionId":sid,"branchId":"main","requestId":request_id,"callId":call_id,"declined":true,"extra":1}),
            "invalid_params",
        ),
        (
            respond(&sid, &request_id, "other", sqlite.clone()),
            "question_not_pending",
        ),
        (
            respond(&sid, "other", &call_id, sqlite.clone()),
            "question_not_pending",
        ),
        (
            json!({"sessionId":sid,"branchId":"child","requestId":request_id,"callId":call_id,"declined":true}),
            "question_not_pending",
        ),
    ] {
        let reply = client.rpc("session.question.respond", params).await;
        assert_eq!(app_error(&reply), code, "{reply}");
    }
    let answer = respond(&sid, &request_id, &call_id, sqlite);
    let accepted = client.rpc("session.question.respond", answer.clone()).await;
    assert_eq!(accepted["result"], json!({}), "{accepted}");
    let again = client.rpc("session.question.respond", answer).await;
    assert_eq!(app_error(&again), "question_not_pending");
    assert_eq!(again["error"]["code"], -32000);

    let settled = step(&mut client, "tool-result").await;
    let data = &settled["event"]["data"];
    assert_eq!(data["call_event_id"], asked["event"]["id"]);
    assert_eq!(data["results"][0]["call_id"], call_id.as_str());
    assert_eq!(
        data["results"][0]["result"],
        json!({
            "content": "User answered:\n1. Which database?\n   -> SQLite",
            "structuredContent": {"answers":[{"questionId":"1","selected":["SQLite"]}],"declined":false}
        })
    );
    loop {
        let notice = mobile.notice("session.mobile.event").await;
        let event = &notice["params"]["event"];
        assert_ne!(event["kind"], "incomplete", "{event}");
        if event["kind"] == "tool_results" {
            assert_eq!(event["callEventId"], asked["event"]["id"]);
            assert_eq!(event["results"][0]["callId"], call_id);
            assert_eq!(
                event["results"][0]["structuredContent"],
                data["results"][0]["result"]["structuredContent"]
            );
            break;
        }
    }
    assert_ok(
        &client
            .rpc("session.idle", json!({"sessionId":sid,"branchId":"main"}))
            .await,
    );
    let ended = client
        .rpc(
            "session.turn.get",
            json!({"sessionId":sid,"branchId":"main","turnId":active["result"]["turn"]["turnId"]}),
        )
        .await;
    assert_ok(&ended);
    assert_eq!(ended["result"]["turn"]["ended"], true);
    assert_eq!(ended["result"]["turn"]["outcome"]["status"], "completed");
    let ended_input = client.rpc("session.turn.get",json!({"sessionId":sid,"branchId":"main","inputId":submitted_input,"through":ended["result"]["through"]})).await;
    assert_ok(&ended_input);
    assert_eq!(ended_input["result"]["turn"], ended["result"]["turn"]);
    assert!(ended_input["result"]["output"].is_null());
    let old_turn = client
        .rpc(
            "session.turn.get",
            json!({"sessionId":sid,"branchId":"main","through":active["result"]["through"]}),
        )
        .await;
    assert_eq!(old_turn["result"], active["result"]);
    let empty = client
        .rpc(
            "session.question.pending",
            json!({"sessionId":sid,"branchId":"main"}),
        )
        .await;
    assert_ok(&empty);
    assert_eq!(empty["result"]["batches"], json!([]));
    let old = client
        .rpc(
            "session.question.pending",
            json!({"sessionId":sid,"branchId":"main","through":through}),
        )
        .await;
    assert_eq!(old["result"], pending["result"]);
    server.shutdown();
    server.join().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mobile_child_questions_replay_and_settle_on_the_original_batch() {
    let store = Store::new();
    let (server, _) = launch_with(Arc::new(MockTools), store.config(), |builder| {
        dim_agent_questions::install(builder);
        dim_codemode::install(builder);
    })
    .await;
    let mut desktop = Client::new_version(&server, false, 4).await;
    let mut params = create(json!(["codemode", "ask_user"]));
    params["toolMode"] = json!("codemode");
    params["interactive"] = json!(true);
    let created = desktop.rpc("session.create", params).await;
    assert_ok(&created);
    let sid = created["result"]["sessionId"].as_str().unwrap();
    let mut mobile = Client::new_version(&server, false, 4).await;
    let attach = json!({"sessionId":sid,"mobile":true});
    assert_ok(&mobile.rpc("session.attach", attach.clone()).await);
    let code = r#"const answer = await tools.call("ask_user", {questions:[{question:"Pick a label",options:[{label:"A"},{label:"B"}]}]}); return answer.structuredContent.answers[0].selected[0];"#;
    submit(
        &mut desktop,
        sid,
        &format!("tool:codemode {}", json!({"code":code})),
    )
    .await;

    let requested = mobile.notice("session.mobile.question").await;
    let asked = &requested["params"];
    assert_eq!(asked["kind"], "requested");
    assert_eq!(asked["sessionId"], sid);
    assert_eq!(asked["branchId"], "main");
    assert_eq!(asked["calls"].as_array().unwrap().len(), 1);
    assert_eq!(asked["calls"][0]["name"], "ask_user");

    let pending_params = json!({"sessionId":sid,"branchId":"main"});
    let mut reconnected = Client::new_version(&server, false, 4).await;
    assert_ok(&reconnected.rpc("session.attach", attach).await);
    let pending = reconnected
        .rpc("session.question.pending", pending_params.clone())
        .await;
    assert_ok(&pending);
    assert_eq!(
        pending["result"]["batches"],
        json!([{
            "eventId":asked["eventId"], "sequence":asked["sequence"],
            "requestId":asked["requestId"], "calls":asked["calls"]
        }])
    );

    let answered = reconnected
        .rpc(
            "session.question.respond",
            respond(
                sid,
                asked["requestId"].as_str().unwrap(),
                asked["calls"][0]["id"].as_str().unwrap(),
                json!([{"questionId":"1","selected":["B"]}]),
            ),
        )
        .await;
    assert_ok(&answered);
    for client in [&mut mobile, &mut reconnected] {
        let ended = client.notice("session.mobile.question").await;
        let terminal = &ended["params"];
        assert_eq!(terminal["kind"], "settled");
        assert_eq!(terminal["sessionId"], sid);
        assert_eq!(terminal["branchId"], "main");
        assert_eq!(terminal["requestId"], asked["requestId"]);
        assert_eq!(terminal["callEventId"], asked["eventId"]);
        assert!(terminal.get("calls").is_none());
        assert!(terminal.get("results").is_none());
    }
    let pending = reconnected
        .rpc("session.question.pending", pending_params.clone())
        .await;
    assert_eq!(pending["result"]["batches"], json!([]));
    assert_ok(&desktop.rpc("session.idle", pending_params.clone()).await);
    let history = reconnected
        .rpc("session.history.mobile", pending_params)
        .await;
    assert_ok(&history);
    let items = history["result"]["items"].as_array().unwrap();
    assert!(
        items
            .iter()
            .any(|event| event["calls"][0]["name"] == "codemode")
    );
    assert!(
        items
            .iter()
            .all(|event| event["kind"] != "incomplete" && event["calls"][0]["name"] != "ask_user")
    );
    server.shutdown();
    server.join().await.unwrap();
}

/// Echoes like the mock model, but names every tool call it proposes `c1`,
/// as a provider whose call ids restart in each response; keeps every
/// request.
#[derive(Default)]
struct ReusedCallIds(std::sync::Mutex<Vec<Arc<ModelRequest>>>);
impl ModelDriver for ReusedCallIds {
    fn invoke(
        &self,
        request: Arc<ModelRequest>,
        connection: ModelConnection,
        cancel: CancellationToken,
    ) -> HostFuture<'_, ModelStream> {
        self.0.lock().unwrap().push(request.clone());
        Box::pin(async move {
            let stream = dim_agent_capabilities::adapters::EchoModel
                .invoke(request, connection, cancel)
                .await?;
            Ok(Box::pin(stream.map(|chunk| {
                chunk.map(|chunk| match chunk {
                    ModelChunk::ToolStart { name, .. } => ModelChunk::ToolStart {
                        id: "c1".into(),
                        name,
                    },
                    ModelChunk::ToolUse(call) => ModelChunk::ToolUse(ToolCall {
                        id: "c1".into(),
                        ..call
                    }),
                    chunk => chunk,
                })
            })) as ModelStream)
        })
    }
}

/// §4.3 and acceptance 10 on the wire: the model reuses `c1` in a later
/// turn. Client B's late answer and late decline to turn 1's call return
/// `question_not_pending`, turn 2's call still takes client A's answer, and
/// the model reads that answer as turn 2's result.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_late_answer_from_another_client_never_reaches_a_reused_call_id() {
    use dim_agent_capabilities::{
        adapters::DefaultPrepareModelPlugin,
        history::HistoryRenderer,
        host::{
            CompactionStrategyHost, ContextModelHost, IdentityContext, ModelHost,
            PrepareContextHost,
        },
    };
    let store = Store::new();
    let model = Arc::new(ReusedCallIds::default());
    let mut builder = AgentBuilder::new(AgentConfig::default());
    builder.timeline_store(dim_agent_runtime::TimelineStoreBinding::new(Arc::new(
        dim_agent_runtime::MemoryTimelineStore::default(),
    )));
    defaults::install(&mut builder);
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
    dim_agent_questions::install(&mut builder);
    let mut config = store.config();
    config.unix_path = Some(std::path::PathBuf::from("/tmp").join(format!(
        "dim-questions-test-{}/server.sock",
        uuid::Uuid::new_v4()
    )));
    let server = serve(builder, config).await.unwrap();
    let mut a = Client::new_version(&server, false, 3).await;
    let sid = session(&mut a, true).await;
    let mut b = Client::new_version(&server, false, 3).await;
    assert_ok(&b.rpc("session.attach", json!({"sessionId":sid})).await);
    let ask = |question: &str| {
        format!(
            r#"tool:ask_user {{"questions":[{{"id":"decision","question":"{question}","allowCustom":false,"options":[{{"label":"Yes"}},{{"label":"No"}}]}}]}}"#
        )
    };
    let choose = |label: &str| json!([{"questionId":"decision","selected":[label]}]);
    let idle = json!({"sessionId":sid,"branchId":"main"});

    submit(&mut a, &sid, &ask("Deploy staging?")).await;
    let first = step(&mut a, "tool-call").await;
    assert_eq!(first["event"]["data"]["calls"][0]["id"], "c1");
    assert_eq!(step(&mut b, "tool-call").await["event"], first["event"]);
    let r1 = request(&first);
    waiting(&mut a, &sid, &r1, "c1").await;
    let accepted = a
        .rpc(
            "session.question.respond",
            respond(&sid, &r1, "c1", choose("Yes")),
        )
        .await;
    assert_eq!(accepted["result"], json!({}), "{accepted}");
    assert_ok(&a.rpc("session.idle", idle.clone()).await);

    submit(&mut a, &sid, &ask("Delete production data?")).await;
    let second = step(&mut a, "tool-call").await;
    assert_eq!(second["event"]["data"]["calls"][0]["id"], "c1");
    let r2 = request(&second);
    assert_ne!(r1, r2, "each model request has its own id");
    waiting(&mut a, &sid, &r2, "c1").await;
    for late in [
        respond(&sid, &r1, "c1", choose("Yes")),
        json!({"sessionId":sid,"branchId":"main","requestId":r1,"callId":"c1","declined":true}),
    ] {
        let reply = b.rpc("session.question.respond", late).await;
        assert_eq!(app_error(&reply), "question_not_pending", "{reply}");
    }
    let accepted = a
        .rpc(
            "session.question.respond",
            respond(&sid, &r2, "c1", choose("No")),
        )
        .await;
    assert_eq!(accepted["result"], json!({}), "{accepted}");
    let settled = loop {
        let settled = step(&mut a, "tool-result").await;
        if settled["event"]["data"]["request_id"] == r2.as_str() {
            break settled;
        }
    };
    let expected = "User answered:\n1. Delete production data?\n   -> No";
    assert_eq!(
        settled["event"]["data"]["results"][0]["result"]["content"],
        expected
    );
    assert_ok(&a.rpc("session.idle", idle).await);
    let request = model.0.lock().unwrap().last().unwrap().clone();
    let read: Vec<_> = request
        .messages
        .iter()
        .flat_map(|message| match &message.content {
            MessageContent::Parts(parts) => parts
                .iter()
                .filter_map(|part| match part {
                    MessagePart::ToolResult {
                        tool_use_id,
                        content,
                        ..
                    } if tool_use_id == "c1" => Some(content.clone()),
                    _ => None,
                })
                .collect(),
            MessageContent::Text(_) => Vec::new(),
        })
        .collect();
    assert_eq!(
        read,
        [
            ToolContent::Text("User answered:\n1. Deploy staging?\n   -> Yes".into()),
            ToolContent::Text(expected.into()),
        ]
    );
    server.shutdown();
    server.join().await.unwrap();
}
