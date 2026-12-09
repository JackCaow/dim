use super::*;
use dim_agent_capabilities::timeline_tree::SessionTreeExt;
use dim_agent_capabilities::{
    adapters::EchoModel,
    host::{HostError, HostFuture, ModelConnection, ModelDriver, ModelStream},
    input_queue::{CheckCancelled, SubmitCheckReply, SubmitCheckRequest, SubmitChecks},
};
use dim_agent_runtime::SessionLines;
use dim_agent_runtime::testing::branch_events;
use dim_agent_runtime::{Feature, Names};
use dim_agent_types::{ContentBlock, InputMessageData, MessageContent, MessagePart, ModelRequest};
use rutis::Ctx;
use rutis::host::{BoxFuture, CtxHost, DynPlugin, Effect, Key, TypeKey};
use std::sync::Mutex;
use tokio_util::sync::CancellationToken;

const CONTEXT: &str = "<dim-hooks kind=\"prompt-submit\">check context</dim-hooks>";

#[derive(Clone, Default)]
enum Answer {
    #[default]
    Proceed,
    ProceedWith(Vec<String>),
    ProceedWithWarnings(Vec<String>),
    Block(String),
}

#[derive(Default)]
struct TestCheck {
    answer: Mutex<Answer>,
    requests: Mutex<Vec<SubmitCheckRequest>>,
    entered: Mutex<Option<tokio::sync::mpsc::UnboundedSender<()>>>,
    gate: Mutex<Option<Arc<tokio::sync::Semaphore>>>,
    together: Mutex<Option<Arc<tokio::sync::Barrier>>>,
}
impl TestCheck {
    fn answer(&self) -> Answer {
        self.answer.lock().unwrap().clone()
    }
    fn set(&self, answer: Answer) {
        *self.answer.lock().unwrap() = answer;
    }
    fn entries(&self) -> Vec<&'static str> {
        self.requests
            .lock()
            .unwrap()
            .iter()
            .map(|request| request.entry.name())
            .collect()
    }
}
impl TestCheck {
    async fn check(
        self: Arc<Self>,
        request: SubmitCheckRequest,
        _: CheckCancelled,
    ) -> Result<SubmitCheckReply, HostError> {
        self.requests.lock().unwrap().push(request);
        let gate = self.gate.lock().unwrap().clone();
        let together = self.together.lock().unwrap().clone();
        if let Some(entered) = self.entered.lock().unwrap().take() {
            let _ = entered.send(());
        }
        if let Some(together) = together {
            together.wait().await;
        }
        if let Some(gate) = gate {
            let _ = gate.acquire().await;
        }
        Ok(match self.answer() {
            Answer::Proceed => SubmitCheckReply::Proceed {
                blocks: Vec::new(),
                warnings: Vec::new(),
            },
            Answer::ProceedWith(blocks) => SubmitCheckReply::Proceed {
                blocks,
                warnings: Vec::new(),
            },
            Answer::ProceedWithWarnings(warnings) => SubmitCheckReply::Proceed {
                blocks: Vec::new(),
                warnings,
            },
            Answer::Block(message) => SubmitCheckReply::Block { message },
        })
    }
}

struct CheckPart {
    checks: Key<SubmitChecks>,
    check: Arc<TestCheck>,
}
impl DynPlugin for CheckPart {
    fn name(&self) -> &str {
        "SubmitCheckTest"
    }
    fn injects(&self) -> Vec<TypeKey> {
        vec![self.checks.erase()]
    }
    fn apply<'a>(&'a self, ctx: &'a Ctx) -> BoxFuture<'a, rutis::Result<Effect>> {
        Box::pin(async move {
            let checks = ctx.require_at(&self.checks)?;
            let check = self.check.clone();
            checks.register(ctx, "test".to_owned(), move |request, cancelled| {
                let check = check.clone();
                Box::pin(async move { check.check(request, cancelled).await })
            })?;
            Ok(Effect::Done)
        })
    }
}

#[derive(Default)]
struct Recording(Mutex<Vec<Arc<ModelRequest>>>);
impl ModelDriver for Recording {
    fn invoke(
        &self,
        request: Arc<ModelRequest>,
        _: ModelConnection,
        cancel: CancellationToken,
    ) -> HostFuture<'_, ModelStream> {
        self.0.lock().unwrap().push(request.clone());
        dim_agent_capabilities::adapters::EchoModel.invoke(request, ModelConnection::Local, cancel)
    }
}
impl Recording {
    fn last_user_texts(&self) -> Vec<String> {
        let requests = self.0.lock().unwrap();
        let request = requests.last().expect("a model request");
        let message = EchoModel::last_message(request).expect("an input message");
        match &message.content {
            MessageContent::Text(text) => vec![text.clone()],
            MessageContent::Parts(parts) => parts
                .iter()
                .filter_map(|part| match part {
                    MessagePart::Text { text, .. } => Some(text.clone()),
                    _ => None,
                })
                .collect(),
        }
    }
}

async fn launch(
    check: Arc<TestCheck>,
) -> (RunningServer, dim_agent_runtime::Agent, Arc<Recording>) {
    let model = Arc::new(Recording::default());
    let mut builder = AgentBuilder::new(AgentConfig::default());
    builder.timeline_store(dim_agent_runtime::TimelineStoreBinding::new(Arc::new(
        dim_agent_runtime::MemoryTimelineStore::default(),
    )));
    defaults::install(&mut builder);
    defaults::mock_model_hosts_with_model(
        &mut builder,
        dim_agent_capabilities::history::HistoryRenderer::default(),
        model.clone(),
    );
    defaults::tool_host(&mut builder, Arc::new(MockTools));
    dim_app_server::collaboration::install(&mut builder);
    builder.require_feature(Feature::new("SubmitCheckTest").session(
        "SubmitCheckTest",
        move |names: &Names<'_>| {
            Ok(Box::new(CheckPart {
                checks: names.key()?,
                check: check.clone(),
            }))
        },
    ));
    use std::os::unix::fs::PermissionsExt;
    let socket_dir = tempfile::Builder::new()
        .prefix("dim-server-test-")
        .permissions(std::fs::Permissions::from_mode(0o700))
        .tempdir_in("/tmp")
        .expect("a socket directory under /tmp");
    let server = serve(
        builder,
        ServerConfig {
            unix_path: Some(socket_dir.path().join("server.sock")),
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
    (server, agent, model)
}

async fn inputs(session: &dim_agent_runtime::Session) -> Vec<InputMessageData> {
    branch_events(session, "main", ..)
        .await
        .unwrap()
        .iter()
        .filter_map(|event| match &event.kind {
            EventKind::InputMessage(data) if data.user.is_some() => Some(data.clone()),
            _ => None,
        })
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_block_fails_the_operator_entries_and_writes_nothing() {
    let check = Arc::new(TestCheck::default());
    check.set(Answer::Block("Hook test: no prompts today".into()));
    let (server, agent, _) = launch(check.clone()).await;
    let mut client = Client::new_version(&server, false, 3).await;
    let created = client
        .rpc(
            "session.create",
            json!({"cwd": std::env::temp_dir(), "tools": ["branch"]}),
        )
        .await;
    assert_ok(&created);
    let id = created["result"]["sessionId"].as_str().unwrap().to_owned();
    let session = agent.get_session(&id).unwrap();

    let submission = uuid::Uuid::new_v4().to_string();
    let refused = client
        .rpc(
            "session.submit",
            json!({"sessionId": id, "branchId": "main", "submissionId": submission.clone(),
                "text": "delete everything"}),
        )
        .await;
    assert_eq!(refused["error"]["code"], -32000);
    assert_eq!(refused["error"]["data"]["appError"], "input_blocked");
    assert_eq!(refused["error"]["message"], "Hook test: no prompts today");
    assert!(inputs(&session).await.is_empty(), "a block wrote an input");
    let looked_up = client
        .rpc(
            "session.input_lookup",
            json!({"sessionId": id, "branchId": "main", "submissionId": submission.clone()}),
        )
        .await;
    assert_ok(&looked_up);
    assert_eq!(
        looked_up["result"],
        json!({"status": "unknown"}),
        "a blocked submission stays unknown to session.input_lookup"
    );
    let refused = client
        .rpc(
            "session.submit",
            json!({"sessionId": id, "branchId": "main", "submissionId": submission.clone(),
                "text": "delete everything"}),
        )
        .await;
    assert_eq!(refused["error"]["data"]["appError"], "input_blocked");
    assert!(inputs(&session).await.is_empty(), "a block wrote an input");

    let branches = session.branches().len();
    let refused = client
        .rpc(
            "session.branch_create",
            json!({"sessionId": id, "parentBranchId": "main",
                "at": session.sequence("main").unwrap(), "prompt": "child work"}),
        )
        .await;
    assert_eq!(refused["error"]["data"]["appError"], "input_blocked");
    assert_eq!(
        session.branches().len(),
        branches,
        "a block created a branch"
    );

    assert_eq!(check.entries(), ["submit", "submit", "branch"]);
    server.shutdown();
    server.join().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_allowed_prompt_carries_the_checks_context_after_the_operator_text() {
    let check = Arc::new(TestCheck::default());
    check.set(Answer::ProceedWith(vec![CONTEXT.into()]));
    let (server, agent, model) = launch(check.clone()).await;
    let mut client = Client::new_version(&server, false, 3).await;
    let created = client
        .rpc(
            "session.create",
            json!({"cwd": std::env::temp_dir(), "tools": []}),
        )
        .await;
    assert_ok(&created);
    let id = created["result"]["sessionId"].as_str().unwrap().to_owned();
    let session = agent.get_session(&id).unwrap();

    let submitted = client
        .rpc(
            "session.submit",
            json!({"sessionId": id, "branchId": "main", "text": "hello"}),
        )
        .await;
    assert_ok(&submitted);
    let input = inputs(&session).await.pop().expect("the input was written");
    let user = input.user.expect("the input is operator input");
    assert_eq!(
        user.content,
        vec![
            ContentBlock::Text {
                text: "hello".into()
            },
            ContentBlock::Text {
                text: CONTEXT.into()
            },
        ],
        "the context follows the operator's own content"
    );
    assert!(
        input.blocks.is_empty(),
        "the input carries no raw block, so it stays operator input"
    );

    let idle = client
        .rpc("session.idle", json!({"sessionId": id, "branchId": "main"}))
        .await;
    assert_ok(&idle);
    assert_eq!(model.last_user_texts(), ["hello", CONTEXT]);
    server.shutdown();
    server.join().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_block_that_is_not_a_runtime_marker_is_dropped() {
    let check = Arc::new(TestCheck::default());
    check.set(Answer::ProceedWith(vec![
        "bare text".into(),
        CONTEXT.into(),
    ]));
    let (server, agent, model) = launch(check.clone()).await;
    let mut client = Client::new_version(&server, false, 3).await;
    let created = client
        .rpc(
            "session.create",
            json!({"cwd": std::env::temp_dir(), "tools": []}),
        )
        .await;
    assert_ok(&created);
    let id = created["result"]["sessionId"].as_str().unwrap().to_owned();
    let session = agent.get_session(&id).unwrap();

    let submitted = client
        .rpc(
            "session.submit",
            json!({"sessionId": id, "branchId": "main", "text": "hello"}),
        )
        .await;
    assert_ok(&submitted);
    let user = inputs(&session)
        .await
        .pop()
        .expect("the input was written")
        .user
        .expect("the input is operator input");
    assert_eq!(
        user.content,
        vec![
            ContentBlock::Text {
                text: "hello".into()
            },
            ContentBlock::Text {
                text: CONTEXT.into()
            },
        ],
        "the bare block is not appended"
    );

    let idle = client
        .rpc("session.idle", json!({"sessionId": id, "branchId": "main"}))
        .await;
    assert_ok(&idle);
    assert_eq!(model.last_user_texts(), ["hello", CONTEXT]);
    server.shutdown();
    server.join().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_proceeding_check_reports_its_warnings_in_the_submit_reply() {
    let check = Arc::new(TestCheck::default());
    check.set(Answer::ProceedWithWarnings(vec![
        "Hook user did not finish: exited with 3".into(),
    ]));
    let (server, agent, _) = launch(check.clone()).await;
    let mut client = Client::new_version(&server, false, 3).await;
    let created = client
        .rpc(
            "session.create",
            json!({"cwd": std::env::temp_dir(), "tools": []}),
        )
        .await;
    assert_ok(&created);
    let id = created["result"]["sessionId"].as_str().unwrap().to_owned();
    let session = agent.get_session(&id).unwrap();

    let submitted = client
        .rpc(
            "session.submit",
            json!({"sessionId": id, "branchId": "main", "text": "hello"}),
        )
        .await;
    assert_ok(&submitted);
    assert_eq!(
        submitted["result"]["warnings"],
        json!([{"check": "test", "message": "Hook user did not finish: exited with 3"}]),
        "the reply names the check that raised the warning"
    );
    let user = inputs(&session)
        .await
        .pop()
        .expect("the input was written")
        .user
        .expect("the input is operator input");
    assert_eq!(
        user.content,
        vec![ContentBlock::Text {
            text: "hello".into()
        }],
        "a warning is not model context"
    );

    let idle = client
        .rpc("session.idle", json!({"sessionId": id, "branchId": "main"}))
        .await;
    assert_ok(&idle);
    server.shutdown();
    server.join().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_submit_reply_without_warnings_carries_no_key() {
    let check = Arc::new(TestCheck::default());
    let (server, _agent, _) = launch(check).await;
    let mut client = Client::new_version(&server, false, 3).await;
    let created = client
        .rpc(
            "session.create",
            json!({"cwd": std::env::temp_dir(), "tools": []}),
        )
        .await;
    assert_ok(&created);
    let id = created["result"]["sessionId"].as_str().unwrap().to_owned();

    let submitted = client
        .rpc(
            "session.submit",
            json!({"sessionId": id, "branchId": "main", "text": "hello"}),
        )
        .await;
    assert_ok(&submitted);
    assert!(
        submitted["result"].get("warnings").is_none(),
        "an empty warning list is absent from the reply: {submitted}"
    );
    server.shutdown();
    server.join().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_block_discards_the_other_checks_warnings() {
    let check = Arc::new(TestCheck::default());
    check.set(Answer::Block("Hook test: no prompts today".into()));
    let (server, _agent, _) = launch(check).await;
    let mut client = Client::new_version(&server, false, 3).await;
    let created = client
        .rpc(
            "session.create",
            json!({"cwd": std::env::temp_dir(), "tools": []}),
        )
        .await;
    assert_ok(&created);
    let id = created["result"]["sessionId"].as_str().unwrap().to_owned();

    let refused = client
        .rpc(
            "session.submit",
            json!({"sessionId": id, "branchId": "main", "text": "hello"}),
        )
        .await;
    assert_eq!(refused["error"]["data"]["appError"], "input_blocked");
    assert!(
        refused.get("warnings").is_none() && refused["error"].get("warnings").is_none(),
        "a block carries no warnings: {refused}"
    );
    server.shutdown();
    server.join().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_branch_create_reply_reports_the_checks_warnings() {
    let check = Arc::new(TestCheck::default());
    check.set(Answer::ProceedWithWarnings(vec![
        "Hook user did not finish: exited with 3".into(),
    ]));
    let (server, agent, _) = launch(check.clone()).await;
    let mut client = Client::new_version(&server, false, 3).await;
    let created = client
        .rpc(
            "session.create",
            json!({"cwd": std::env::temp_dir(), "tools": ["branch"]}),
        )
        .await;
    assert_ok(&created);
    let id = created["result"]["sessionId"].as_str().unwrap().to_owned();
    let session = agent.get_session(&id).unwrap();

    let opened = client
        .rpc(
            "session.branch_create",
            json!({"sessionId": id, "parentBranchId": "main",
                "at": session.sequence("main").unwrap(), "prompt": "child work"}),
        )
        .await;
    assert_ok(&opened);
    assert_eq!(
        opened["result"]["warnings"],
        json!([{"check": "test", "message": "Hook user did not finish: exited with 3"}]),
        "the branch's reply names the check that raised the warning"
    );
    let child = opened["result"]["branch"]["branchId"]
        .as_str()
        .unwrap()
        .to_owned();
    let first = branch_events(&session, &child, ..)
        .await
        .unwrap()
        .into_iter()
        .find_map(|event| match &event.kind {
            EventKind::InputMessage(data) => data.user.clone(),
            _ => None,
        })
        .expect("the branch's first input");
    assert_eq!(
        first.content,
        vec![ContentBlock::Text {
            text: "child work".into()
        }],
        "a branch's first input is its prompt alone"
    );
    server.shutdown();
    server.join().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_v2_branch_create_reply_carries_no_warnings() {
    let check = Arc::new(TestCheck::default());
    check.set(Answer::ProceedWithWarnings(vec![
        "Hook user did not finish: exited with 3".into(),
    ]));
    let (server, agent, _) = launch(check.clone()).await;
    let mut client = Client::new_version(&server, false, 2).await;
    let created = client
        .rpc(
            "session.create",
            json!({"cwd": std::env::temp_dir(), "tools": ["branch"]}),
        )
        .await;
    assert_ok(&created);
    let id = created["result"]["sessionId"].as_str().unwrap().to_owned();
    let session = agent.get_session(&id).unwrap();

    let opened = client
        .rpc(
            "session.branch_create",
            json!({"sessionId": id, "parentBranchId": "main",
                "at": session.sequence("main").unwrap(), "prompt": "child work"}),
        )
        .await;
    assert_ok(&opened);
    assert!(
        opened["result"].get("warnings").is_none(),
        "a frozen v2 reply carries no warnings: {opened}"
    );
    server.shutdown();
    server.join().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_proceeding_branch_create_drops_the_checks_context() {
    let check = Arc::new(TestCheck::default());
    check.set(Answer::ProceedWith(vec![CONTEXT.into()]));
    let (server, agent, _) = launch(check.clone()).await;
    let mut client = Client::new_version(&server, false, 3).await;
    let created = client
        .rpc(
            "session.create",
            json!({"cwd": std::env::temp_dir(), "tools": ["branch"]}),
        )
        .await;
    assert_ok(&created);
    let id = created["result"]["sessionId"].as_str().unwrap().to_owned();
    let session = agent.get_session(&id).unwrap();

    let created = client
        .rpc(
            "session.branch_create",
            json!({"sessionId": id, "parentBranchId": "main",
                "at": session.sequence("main").unwrap(), "prompt": "child work"}),
        )
        .await;
    assert_ok(&created);
    let child = created["result"]["branch"]["branchId"]
        .as_str()
        .unwrap()
        .to_owned();
    let first = branch_events(&session, &child, ..)
        .await
        .unwrap()
        .into_iter()
        .find_map(|event| match &event.kind {
            EventKind::InputMessage(data) => data.user.clone(),
            _ => None,
        })
        .expect("the branch's first input");
    assert_eq!(
        first.content,
        vec![ContentBlock::Text {
            text: "child work".into()
        }],
        "a branch's first input is its prompt alone"
    );
    server.shutdown();
    server.join().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_client_that_disconnects_during_a_check_still_gets_its_input_written() {
    let check = Arc::new(TestCheck::default());
    let gate = Arc::new(tokio::sync::Semaphore::new(0));
    let (entered, mut entering) = tokio::sync::mpsc::unbounded_channel();
    *check.gate.lock().unwrap() = Some(gate.clone());
    *check.entered.lock().unwrap() = Some(entered);
    let (server, agent, _) = launch(check.clone()).await;
    let mut client = Client::new_version(&server, false, 3).await;
    let created = client
        .rpc(
            "session.create",
            json!({"cwd": std::env::temp_dir(), "tools": []}),
        )
        .await;
    assert_ok(&created);
    let id = created["result"]["sessionId"].as_str().unwrap().to_owned();
    let session = agent.get_session(&id).unwrap();

    client
        .send(
            "session.submit",
            json!({"sessionId": id, "branchId": "main", "text": "still here"}),
        )
        .await;
    entering.recv().await.expect("the check started");
    drop(client);
    gate.add_permits(1);
    for _ in 0..500 {
        if !inputs(&session).await.is_empty() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(
        inputs(&session).await.len(),
        1,
        "a client's disconnect cancels nothing; the input is written"
    );
    server.shutdown();
    server.join().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_duplicate_submission_carries_none_of_its_own_warnings() {
    let check = Arc::new(TestCheck::default());
    check.set(Answer::ProceedWith(vec![CONTEXT.into()]));
    let (server, agent, _) = launch(check.clone()).await;
    let mut client = Client::new_version(&server, false, 3).await;
    let created = client
        .rpc(
            "session.create",
            json!({"cwd": std::env::temp_dir(), "tools": []}),
        )
        .await;
    assert_ok(&created);
    let id = created["result"]["sessionId"].as_str().unwrap().to_owned();
    let session = agent.get_session(&id).unwrap();

    let submission = uuid::Uuid::new_v4().to_string();
    let first = client
        .rpc(
            "session.submit",
            json!({"sessionId": id, "branchId": "main", "submissionId": submission,
                "text": "ship it"}),
        )
        .await;
    assert_ok(&first);
    let first_id = first["result"]["event"]["id"].as_str().unwrap().to_owned();

    check.set(Answer::ProceedWithWarnings(vec![
        "Hook user did not finish: exited with 3".into(),
    ]));
    let mut retry = Client::new_version(&server, false, 3).await;
    let repeated = retry
        .rpc(
            "session.submit",
            json!({"sessionId": id, "branchId": "main", "submissionId": submission,
                "text": "ship it"}),
        )
        .await;
    assert_ok(&repeated);
    assert_eq!(
        repeated["result"]["event"]["id"], first_id,
        "a duplicate returns the input the branch already holds"
    );
    let written = inputs(&session).await;
    assert_eq!(written.len(), 1, "a duplicate writes no second input");
    let user = written[0]
        .user
        .as_ref()
        .expect("the input is operator input");
    assert_eq!(
        user.content,
        vec![
            ContentBlock::Text {
                text: "ship it".into()
            },
            ContentBlock::Text {
                text: CONTEXT.into()
            },
        ],
        "the receipt keeps the context of the write that committed it"
    );
    assert!(
        repeated["result"].get("warnings").is_none(),
        "a duplicate did not write an input, so it carries no warnings: {repeated}"
    );
    server.shutdown();
    server.join().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn concurrent_duplicates_report_warnings_once_for_the_committed_write() {
    let check = Arc::new(TestCheck::default());
    check.set(Answer::ProceedWithWarnings(vec![
        "Hook user did not finish: exited with 3".into(),
    ]));
    let (server, agent, _) = launch(check.clone()).await;
    let mut client = Client::new_version(&server, false, 3).await;
    let created = client
        .rpc(
            "session.create",
            json!({"cwd": std::env::temp_dir(), "tools": []}),
        )
        .await;
    assert_ok(&created);
    let id = created["result"]["sessionId"].as_str().unwrap().to_owned();
    let session = agent.get_session(&id).unwrap();
    let submission = uuid::Uuid::new_v4().to_string();
    *check.together.lock().unwrap() = Some(Arc::new(tokio::sync::Barrier::new(2)));

    let params = json!({"sessionId": id, "branchId": "main",
        "submissionId": submission, "text": "ship it"});
    let mut other = Client::new_version(&server, false, 3).await;
    let first_id = client.send("session.submit", params.clone()).await;
    let second_id = other.send("session.submit", params.clone()).await;
    let first = client.response(first_id).await;
    let second = other.response(second_id).await;
    for reply in [&first, &second] {
        assert_ok(reply);
    }
    assert_eq!(
        first["result"]["event"]["id"], second["result"]["event"]["id"],
        "both callers answer the one committed input"
    );
    assert_eq!(
        inputs(&session).await.len(),
        1,
        "concurrent duplicates write one input"
    );
    let warned = [&first, &second]
        .iter()
        .filter(|reply| reply["result"].get("warnings").is_some())
        .count();
    assert_eq!(
        warned, 1,
        "exactly the reply whose write committed carries warnings: {first} {second}"
    );
    server.shutdown();
    server.join().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires DIM_TEST_NODE and DIM_TEST_JS_RUNTIME"]
async fn node_submit_check_registers_on_the_native_admission_table() {
    let mut parts = super::session_typescript::fixture();
    parts.rows = vec![json!({
        "id": "submit-check",
        "name": parts.anchor.parent().unwrap().join("fixtures/submit-check.ts"),
        "provides": {},
    })];
    let (server, agent) = super::launch_with(
        Arc::new(MockTools),
        ServerConfig {
            session_typescript: Some(parts),
            ..Default::default()
        },
        |builder| {
            builder.require_part("SubmitCheckFixture");
        },
    )
    .await;
    let mut client = Client::new_version(&server, false, 3).await;
    let created = client.rpc("session.create", create(json!([]))).await;
    assert_ok(&created);
    let id = created["result"]["sessionId"].as_str().unwrap();
    let probe = client
        .rpc("session.checkfixture.probe", json!({"sessionId":id}))
        .await;
    assert_ok(&probe);
    assert_eq!(
        probe["result"],
        json!({"user":null,"warnings":[{"check":"fixture","message":"foreign check ran"}]})
    );
    let cancel_probe = client
        .rpc("session.checkfixture.probe_cancel", json!({"sessionId":id}))
        .await;
    assert_ok(&cancel_probe);
    assert_eq!(
        cancel_probe["result"],
        json!({"code":"interrupted","cancelObserved":true})
    );
    let refused = client
        .rpc(
            "session.submit",
            json!({"sessionId":id,"branchId":"main","text":"refuse this input"}),
        )
        .await;
    assert_eq!(
        refused["error"]["data"]["appError"], "input_blocked",
        "{refused}"
    );
    assert_eq!(refused["error"]["message"], "foreign check refused");
    assert!(inputs(&agent.get_session(id).unwrap()).await.is_empty());
    server.shutdown();
    server.join().await.unwrap();
}
