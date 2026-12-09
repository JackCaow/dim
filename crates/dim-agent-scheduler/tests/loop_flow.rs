use dim_agent_capabilities::{defaults, history::HistoryRenderer, host::*};
use dim_agent_runtime::SessionLines;
use dim_agent_runtime::{AgentBuilder, AgentConfig};
use dim_agent_types::*;
use dim_app_server::{RunningServer, ServerConfig, serve};
use dim_client::{Client, ConnectionConfig, Server};
use serde_json::{Value, json};
use std::{
    collections::VecDeque,
    os::unix::fs::PermissionsExt,
    path::Path,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio_util::sync::CancellationToken;

#[derive(Default)]
struct Script {
    batches: Mutex<VecDeque<Vec<ToolCall>>>,
    requests: Mutex<Vec<Arc<ModelRequest>>>,
    held: Mutex<Option<String>>,
    release: tokio::sync::Notify,
}

impl Script {
    fn push(&self, calls: Vec<ToolCall>) {
        self.batches.lock().unwrap().push_back(calls);
    }
    fn count(&self) -> usize {
        self.requests.lock().unwrap().len()
    }
    fn hold(&self, marker: &str) {
        *self.held.lock().unwrap() = Some(marker.to_owned());
    }
    fn release(&self) {
        *self.held.lock().unwrap() = None;
        self.release.notify_waiters();
    }
    fn tool_result(&self, id: &str) -> Option<(String, bool)> {
        self.requests.lock().unwrap().iter().find_map(|request| {
            request.messages.iter().find_map(|message| {
                let MessageContent::Parts(parts) = &message.content else {
                    return None;
                };
                parts.iter().find_map(|part| match part {
                    MessagePart::ToolResult {
                        tool_use_id,
                        content: ToolContent::Text(text),
                        is_error,
                        ..
                    } if tool_use_id == id => Some((text.clone(), is_error == &Some(true))),
                    _ => None,
                })
            })
        })
    }
}

impl ModelDriver for Script {
    fn invoke(
        &self,
        request: Arc<ModelRequest>,
        _: ModelConnection,
        cancel: CancellationToken,
    ) -> HostFuture<'_, ModelStream> {
        Box::pin(async move {
            let rendered = format!("{request:?}");
            self.requests.lock().unwrap().push(request);
            loop {
                let released = self.release.notified();
                let held = self
                    .held
                    .lock()
                    .unwrap()
                    .as_ref()
                    .is_some_and(|marker| rendered.contains(marker.as_str()));
                if !held {
                    break;
                }
                tokio::select! {
                    _ = released => {}
                    _ = cancel.cancelled() => break,
                }
            }
            let id = format!("m{}", self.count());
            let mut chunks = vec![Ok(ModelChunk::MessageStart {
                message_id: id.clone(),
            })];
            let reason = match self.batches.lock().unwrap().pop_front() {
                Some(calls) => {
                    for call in calls {
                        chunks.push(Ok(ModelChunk::ToolStart {
                            id: call.id.clone(),
                            name: call.name.clone(),
                        }));
                        chunks.push(Ok(ModelChunk::ToolUse(call)));
                    }
                    ModelStopReason::ToolUse
                }
                None => {
                    chunks.push(Ok(ModelChunk::Text("done".into())));
                    chunks.push(Ok(ModelChunk::TextEnd));
                    ModelStopReason::EndTurn
                }
            };
            chunks.push(Ok(ModelChunk::MessageStop {
                message_id: id,
                reason,
            }));
            Ok(Box::pin(futures_util::stream::iter(chunks)) as ModelStream)
        })
    }
}

fn home() -> tempfile::TempDir {
    let home = tempfile::tempdir().unwrap();
    std::fs::set_permissions(home.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
    std::fs::create_dir_all(home.path().join("scheduler")).unwrap();
    home
}

async fn start(home: &Path, model: Arc<Script>) -> RunningServer {
    start_armed(home, model, |_| {}).await
}

async fn start_armed(
    home: &Path,
    model: Arc<Script>,
    arm: impl FnOnce(&dim_agent_scheduler::testing::Holds),
) -> RunningServer {
    let mut builder = AgentBuilder::new(AgentConfig::default());
    defaults::install(&mut builder);
    defaults::mock_hosts_with_model(&mut builder, HistoryRenderer::default(), model);
    let holds = Arc::new(dim_agent_scheduler::testing::Holds::default());
    arm(&holds);
    dim_agent_scheduler::install_with_testing(
        &mut builder,
        dim_agent_scheduler::SchedulerTexts::default(),
        dim_agent_scheduler::testing::TestingOptions {
            holds,
            clock: dim_agent_scheduler::testing::clock(home),
            signals: dim_agent_scheduler::testing::signals(home),
        },
    )
    .expect("the built-in texts are valid");
    serve(
        builder,
        ServerConfig {
            startup_timeout: Duration::from_secs(60),
            database_path: Some(home.join("dimcode.sqlite")),
            product_home: Some(home.to_owned()),
            unix_path: Some(home.join("native.sock")),
            ..Default::default()
        },
    )
    .await
    .unwrap()
}

async fn connect(server: &RunningServer) -> Client {
    let config = ConnectionConfig {
        endpoint: server.unix_path.clone().unwrap(),
        server: Server {
            program: std::env::current_exe().unwrap(),
            embedded: false,
        },
        profile: None,
        client_kind: "cli",
        client_name: "loop-test",
        protocol_version: 4,
    };
    let mut client = Client::connect(&config).await.unwrap();
    let created = client
        .rpc(
            "provider.create",
            json!({"providerId": "018ec73f-0000-7000-8000-000000000008", "displayName": "Fixture",
                "connection": {"driverKind": "openai-compatible", "baseUrl": "http://localhost/v1",
                    "auth": {"type": "anonymous"}},
                "models": [{"modelId": "fixture", "displayName": "Fixture", "status": "active",
                    "capabilities": dim_agent_types::CatalogCapabilities::with_limits(128_000, 16_384)}],
                "enabled": true}),
        )
        .await;
    if created.is_ok() {
        client
            .rpc(
                "provider.select",
                json!({"providerId": "018ec73f-0000-7000-8000-000000000008", "modelId": "fixture"}),
            )
            .await
            .unwrap();
    }
    client
}

async fn create_session(
    client: &mut Client,
    cwd: &Path,
    tools: &[&str],
    interactive: bool,
) -> String {
    let created = client
        .rpc(
            "session.create",
            json!({
                "cwd": cwd,
                "tools": tools,
                "interactive": interactive,
                "permissionPolicy": {"preset": "full-access", "allowedTools": [], "disallowedTools": []}
            }),
        )
        .await
        .unwrap();
    created["sessionId"].as_str().unwrap().to_owned()
}

async fn history(client: &mut Client, session_id: &str) -> Vec<Value> {
    history_on(client, session_id, "main").await
}

async fn history_on(client: &mut Client, session_id: &str, branch_id: &str) -> Vec<Value> {
    let page: Value = client
        .rpc(
            "session.history",
            json!({"sessionId": session_id, "branchId": branch_id, "after": 0, "limit": 256}),
        )
        .await
        .unwrap();
    page["events"].as_array().cloned().unwrap_or_default()
}

fn loop_rounds(events: &[Value]) -> Vec<Value> {
    events
        .iter()
        .filter(|event| {
            event["type"] == "input"
                && event["name"] == "message"
                && event["data"]["blocks"].as_array().is_some_and(|blocks| {
                    blocks.iter().any(|block| {
                        block["text"]
                            .as_str()
                            .is_some_and(|text| text.contains("dim-scheduler kind=\"loop\""))
                    })
                })
        })
        .cloned()
        .collect()
}

fn marker_of(event: &Value) -> String {
    event["data"]["blocks"]
        .as_array()
        .unwrap()
        .iter()
        .find_map(|block| block["text"].as_str())
        .expect("an input carries a text block")
        .to_owned()
}

fn stored_loops(home: &Path) -> Vec<Value> {
    let path = home.join("scheduler/loops.json");
    let Ok(bytes) = std::fs::read(&path) else {
        return Vec::new();
    };
    let envelope: Value = serde_json::from_slice(&bytes).unwrap();
    let inner: Value = serde_json::from_str(envelope["text"].as_str().unwrap()).unwrap();
    inner["loops"].as_array().cloned().unwrap_or_default()
}

fn edit_loops(home: &Path, change: impl FnOnce(&mut Vec<Value>)) {
    let path = home.join("scheduler/loops.json");
    let mut inner: Value = match std::fs::read(&path) {
        Ok(bytes) => {
            let envelope: Value = serde_json::from_slice(&bytes).unwrap();
            serde_json::from_str(envelope["text"].as_str().unwrap()).unwrap()
        }
        Err(_) => json!({"version": 1, "loops": []}),
    };
    change(inner["loops"].as_array_mut().unwrap());
    let text = serde_json::to_string(&inner).unwrap();
    std::fs::write(
        &path,
        serde_json::to_vec(&json!({"version": 1, "text": text})).unwrap(),
    )
    .unwrap();
}

async fn wait_for(description: &str, mut check: impl FnMut() -> bool) {
    tokio::time::timeout(Duration::from_secs(30), async {
        while !check() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("timed out waiting for {description}"));
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn start_delivers_round_one_with_the_loop_marker() {
    let home = home();
    let server = start(home.path(), Arc::new(Script::default())).await;
    let mut client = connect(&server).await;
    let session = create_session(&mut client, home.path(), &[], true).await;

    let created: Value = client
        .rpc(
            "session.loop.start",
            json!({"sessionId": session, "branchId": "main", "prompt": "check the deploy"}),
        )
        .await
        .unwrap();
    let loop_id = created["loop"]["loopId"].as_str().unwrap().to_owned();
    assert_eq!(created["loop"]["state"], "running");

    wait_for("round 1 to settle", || {
        stored_loops(home.path())
            .first()
            .is_some_and(|record| record["round"] == json!(2))
    })
    .await;

    let rounds = loop_rounds(&history(&mut client, &session).await);
    assert_eq!(rounds.len(), 1, "round 1 is delivered exactly once");
    let marker = marker_of(&rounds[0]);
    assert!(
        marker.contains(&format!("loop=\"{loop_id}\"")) && marker.contains("round=\"1\""),
        "the marker names the loop and its round: {marker}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_round_without_next_waits_and_stop_is_idempotent() {
    let home = home();
    let server = start(home.path(), Arc::new(Script::default())).await;
    let mut client = connect(&server).await;
    let session = create_session(&mut client, home.path(), &[], true).await;

    let created: Value = client
        .rpc(
            "session.loop.start",
            json!({"sessionId": session, "prompt": "poll the build"}),
        )
        .await
        .unwrap();
    let loop_id = created["loop"]["loopId"].as_str().unwrap().to_owned();

    wait_for("the loop to wait after round 1", || {
        stored_loops(home.path())
            .first()
            .is_some_and(|record| record["state"] == json!("waiting"))
    })
    .await;
    let delivered = loop_rounds(&history(&mut client, &session).await).len();
    assert_eq!(delivered, 1, "a waiting loop delivers nothing more");
    assert!(
        stored_loops(home.path())[0]["next_at"].is_null(),
        "a waiting loop holds no next_at"
    );

    let first: Value = client
        .rpc(
            "session.loop.stop",
            json!({"sessionId": session, "loopId": loop_id}),
        )
        .await
        .unwrap();
    assert_eq!(first["loop"]["state"], "stopped");
    assert!(
        first["loop"]["settledAt"].is_string(),
        "a terminal loop carries settledAt"
    );
    let settled_at = first["loop"]["settledAt"].clone();

    let second: Value = client
        .rpc(
            "session.loop.stop",
            json!({"sessionId": session, "loopId": loop_id}),
        )
        .await
        .unwrap();
    assert_eq!(second["loop"]["state"], "stopped");
    assert_eq!(
        second["loop"]["settledAt"], settled_at,
        "a second stop rewrites nothing"
    );
    assert_eq!(second["settled"], json!(false));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn next_clamps_its_delay_to_the_ceiling() {
    let home = home();
    let model = Arc::new(Script::default());
    let server = start(home.path(), model.clone()).await;
    let mut client = connect(&server).await;
    let session = create_session(&mut client, home.path(), &["loop"], true).await;

    client
        .rpc(
            "session.loop.start",
            json!({"sessionId": session, "prompt": "poll the build"}),
        )
        .await
        .unwrap();
    wait_for("the loop to wait", || {
        stored_loops(home.path())
            .first()
            .is_some_and(|record| record["state"] == json!("waiting"))
    })
    .await;
    let loop_id = stored_loops(home.path())[0]["loop_id"]
        .as_str()
        .unwrap()
        .to_owned();

    model.push(vec![ToolCall {
        id: "call-1".into(),
        name: "loop".into(),
        input: json!({"action": "next", "delay_seconds": 100_000})
            .as_object()
            .cloned()
            .unwrap(),
    }]);
    let before = dim_agent_scheduler::testing::clock(home.path()).now();
    client
        .rpc(
            "session.submit",
            json!({"sessionId": session, "branchId": "main", "text": "keep going"}),
        )
        .await
        .unwrap();

    wait_for("the armed round", || {
        stored_loops(home.path())
            .first()
            .is_some_and(|record| record["state"] == json!("running"))
    })
    .await;
    let record = &stored_loops(home.path())[0];
    assert_eq!(record["loop_id"], json!(loop_id));
    let next_at = record["next_at"].as_str().expect("an armed round");
    let at = next_at.parse::<jiff::Timestamp>().unwrap();
    let delta = at.duration_since(before).as_secs();
    assert!(
        (3590..=3610).contains(&delta),
        "100000 s is clamped to 3600 s, got {delta}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_expired_loop_settles_expired() {
    let home = home();
    let server = start(home.path(), Arc::new(Script::default())).await;
    let mut client = connect(&server).await;
    let session = create_session(&mut client, home.path(), &[], true).await;

    client
        .rpc(
            "session.loop.start",
            json!({"sessionId": session, "prompt": "watch"}),
        )
        .await
        .unwrap();
    wait_for("the loop file", || !stored_loops(home.path()).is_empty()).await;

    let past = (dim_agent_scheduler::testing::clock(home.path()).now()
        + jiff::SignedDuration::from_secs(3600))
    .strftime("%Y-%m-%dT%H:%M:%S%.3fZ")
    .to_string();
    edit_loops(home.path(), |loops| {
        loops[0]["expires_at"] = json!(past);
    });
    dim_agent_scheduler::testing::clock(home.path()).advance(jiff::SignedDuration::from_secs(3610));
    dim_agent_scheduler::testing::step(home.path(), 1).await;
    wait_for("expiry", || {
        stored_loops(home.path())
            .first()
            .is_some_and(|record| record["state"] == json!("expired"))
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_gone_branch_settles_stopped() {
    let home = home();
    let server = start(home.path(), Arc::new(Script::default())).await;
    let mut client = connect(&server).await;
    let session = create_session(&mut client, home.path(), &[], true).await;

    client
        .rpc(
            "session.loop.start",
            json!({"sessionId": session, "prompt": "watch"}),
        )
        .await
        .unwrap();
    wait_for("the loop to wait", || {
        stored_loops(home.path())
            .first()
            .is_some_and(|record| record["state"] == json!("waiting"))
    })
    .await;

    let at = (dim_agent_scheduler::testing::clock(home.path()).now()
        + jiff::SignedDuration::from_secs(3600))
    .strftime("%Y-%m-%dT%H:%M:%S%.3fZ")
    .to_string();
    edit_loops(home.path(), |loops| {
        loops[0]["branch_id"] = json!("gone-branch");
        loops[0]["state"] = json!("running");
        loops[0]["next_at"] = json!(at);
        loops[0]["delivering_round"] = Value::Null;
    });
    dim_agent_scheduler::testing::clock(home.path()).advance(jiff::SignedDuration::from_secs(3610));
    dim_agent_scheduler::testing::step(home.path(), 1).await;
    wait_for("a stopped loop", || {
        stored_loops(home.path())
            .first()
            .is_some_and(|record| record["state"] == json!("stopped"))
    })
    .await;
    let record = &stored_loops(home.path())[0];
    assert!(
        record["stopped_reason"]
            .as_str()
            .is_some_and(|reason| !reason.is_empty()),
        "the code that stopped it is recorded: {record}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_restart_settles_a_delivering_round_by_lookup() {
    let home = home();
    let server = start(home.path(), Arc::new(Script::default())).await;
    let mut client = connect(&server).await;
    let session = create_session(&mut client, home.path(), &[], true).await;

    client
        .rpc(
            "session.loop.start",
            json!({"sessionId": session, "prompt": "watch"}),
        )
        .await
        .unwrap();
    wait_for("round 1", || {
        stored_loops(home.path())
            .first()
            .is_some_and(|record| record["round"] == json!(2))
    })
    .await;
    let delivered = loop_rounds(&history(&mut client, &session).await).len();
    assert_eq!(delivered, 1);

    edit_loops(home.path(), |loops| {
        loops[0]["round"] = json!(1);
        loops[0]["delivering_round"] = json!(1);
        loops[0]["state"] = json!("running");
        loops[0]["next_at"] = Value::Null;
        loops[0]["last_round_at"] = Value::Null;
    });
    drop(client);
    server.shutdown();
    server.join().await.unwrap();

    let server = start(home.path(), Arc::new(Script::default())).await;
    let mut client = connect(&server).await;
    wait_for("the lookup pass to settle the round", || {
        stored_loops(home.path())
            .first()
            .is_some_and(|record| record["delivering_round"].is_null())
    })
    .await;
    let after = loop_rounds(&history(&mut client, &session).await).len();
    assert_eq!(
        after, delivered,
        "the accepted round found by lookup settles it; nothing is written again"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_restart_retries_an_unanswered_lookup_on_the_next_tick() {
    let home = home();
    let server = start(home.path(), Arc::new(Script::default())).await;
    let mut client = connect(&server).await;
    let session = create_session(&mut client, home.path(), &[], true).await;

    client
        .rpc(
            "session.loop.start",
            json!({"sessionId": session, "prompt": "watch"}),
        )
        .await
        .unwrap();
    wait_for("round 1", || {
        stored_loops(home.path())
            .first()
            .is_some_and(|record| record["round"] == json!(2))
    })
    .await;
    let delivered = loop_rounds(&history(&mut client, &session).await).len();
    assert_eq!(delivered, 1);

    edit_loops(home.path(), |loops| {
        loops[0]["round"] = json!(1);
        loops[0]["delivering_round"] = json!(1);
        loops[0]["state"] = json!("running");
        loops[0]["next_at"] = Value::Null;
        loops[0]["last_round_at"] = Value::Null;
    });
    drop(client);
    server.shutdown();
    server.join().await.unwrap();

    let lookups = dim_agent_scheduler::testing::signals(home.path()).loop_lookups();
    let server = start_armed(home.path(), Arc::new(Script::default()), |holds| {
        holds.fail_lookups(1);
    })
    .await;
    let mut client = connect(&server).await;
    dim_agent_scheduler::testing::loop_lookup(home.path(), lookups).await;

    dim_agent_scheduler::testing::step(home.path(), 1).await;
    assert!(
        stored_loops(home.path())
            .first()
            .is_some_and(|record| record["delivering_round"].is_null()),
        "the per-tick pass settles the round after the unanswered startup lookup"
    );

    let after = loop_rounds(&history(&mut client, &session).await).len();
    assert_eq!(
        after, delivered,
        "the accepted round is settled by lookup; nothing is written again"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn list_works_on_a_cold_session() {
    let home = home();
    let server = start(home.path(), Arc::new(Script::default())).await;
    let mut client = connect(&server).await;
    let session = create_session(&mut client, home.path(), &[], true).await;

    client
        .rpc(
            "session.loop.start",
            json!({"sessionId": session, "prompt": "cold"}),
        )
        .await
        .unwrap();
    client
        .rpc(
            "session.idle",
            json!({"sessionId": session, "branchId": "main"}),
        )
        .await
        .unwrap();

    let listed: Value = client
        .rpc("session.loop.list", json!({"sessionId": session}))
        .await
        .unwrap();
    assert_eq!(
        listed["loops"].as_array().map(Vec::len),
        Some(1),
        "the read restores the Session and answers"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_fixed_loop_skips_a_window_while_its_round_is_pending() {
    let home = home();
    let model = Arc::new(Script::default());
    model.hold("busy-marker");
    let server = start(home.path(), model.clone()).await;
    let mut client = connect(&server).await;
    let session = create_session(&mut client, home.path(), &[], true).await;

    client
        .rpc(
            "session.submit",
            json!({"sessionId": session, "branchId": "main", "text": "busy-marker"}),
        )
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            if model.count() >= 1 {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the first turn's request is held");

    client
        .rpc(
            "session.loop.start",
            json!({"sessionId": session, "prompt": "poll the build", "everySeconds": 60}),
        )
        .await
        .unwrap();
    wait_for("round one to be delivered", || {
        stored_loops(home.path())
            .first()
            .is_some_and(|record| record["last_input_id"].is_string())
    })
    .await;
    let rounds = loop_rounds(&history(&mut client, &session).await).len();
    assert_eq!(rounds, 1, "round one is delivered");

    let due = (dim_agent_scheduler::testing::clock(home.path()).now()
        + jiff::SignedDuration::from_secs(3600))
    .strftime("%Y-%m-%dT%H:%M:%S%.3fZ")
    .to_string();
    edit_loops(home.path(), |loops| {
        loops[0]["next_at"] = json!(due);
    });
    dim_agent_scheduler::testing::clock(home.path()).advance(jiff::SignedDuration::from_secs(3610));
    wait_for("the skipped window", || {
        stored_loops(home.path()).first().is_some_and(|record| {
            record["next_at"]
                .as_str()
                .is_some_and(|at| at.as_bytes() > due.as_bytes())
        })
    })
    .await;
    assert_eq!(
        loop_rounds(&history(&mut client, &session).await).len(),
        rounds,
        "a skipped window writes nothing"
    );

    model.release();
    let clock = dim_agent_scheduler::testing::clock(home.path());
    let mut delivered = false;
    for _ in 0..10 {
        let due = clock.now().strftime("%Y-%m-%dT%H:%M:%S%.3fZ").to_string();
        edit_loops(home.path(), |loops| {
            loops[0]["next_at"] = json!(due);
        });
        dim_agent_scheduler::testing::step(home.path(), 1).await;
        if loop_rounds(&history(&mut client, &session).await).len() == 2 {
            delivered = true;
            break;
        }
    }
    assert!(delivered, "round two is delivered");
    wait_for("the round to settle", || {
        stored_loops(home.path())[0]["round"] == json!(3)
    })
    .await;
    assert_eq!(
        loop_rounds(&history(&mut client, &session).await).len(),
        2,
        "round two is the second delivery"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_next_accepted_while_the_pass_holds_the_lock_keeps_its_deadline() {
    let home = home();
    let server = start(home.path(), Arc::new(Script::default())).await;
    let mut client = connect(&server).await;
    let session = create_session(&mut client, home.path(), &[], true).await;

    let created: Value = client
        .rpc(
            "session.loop.start",
            json!({"sessionId": session, "prompt": "watch the deploy"}),
        )
        .await
        .unwrap();
    let loop_id = created["loop"]["loopId"].as_str().unwrap().to_owned();
    wait_for("the loop to wait after round 1", || {
        stored_loops(home.path())
            .first()
            .is_some_and(|record| record["state"] == json!("waiting"))
    })
    .await;

    let clock = dim_agent_scheduler::testing::clock(home.path());
    let due = (clock.now() + jiff::SignedDuration::from_secs(3600))
        .strftime("%Y-%m-%dT%H:%M:%S%.3fZ")
        .to_string();
    edit_loops(home.path(), |loops| {
        loops[0]["state"] = json!("running");
        loops[0]["next_at"] = json!(due);
        loops[0]["delivering_round"] = Value::Null;
    });

    let lock = rusqlite::Connection::open(home.path().join("dimcode.sqlite")).unwrap();
    lock.busy_timeout(std::time::Duration::from_secs(30))
        .unwrap();
    lock.execute_batch("BEGIN IMMEDIATE").unwrap();
    clock.advance(jiff::SignedDuration::from_secs(3610));

    wait_for("the pass to reach its input write", || {
        stored_loops(home.path())
            .first()
            .is_some_and(|record| record["delivering_round"] == json!(2))
    })
    .await;

    let loops = server
        .service::<dim_agent_scheduler::Loops>()
        .expect("the Scheduler process part provides its loop service");
    let before = dim_agent_scheduler::testing::clock(home.path()).now();
    let mut arming = Box::pin(loops.next(&session, &loop_id, 600));
    assert!(
        tokio::time::timeout(Duration::from_secs(1), &mut arming)
            .await
            .is_err(),
        "the next waits for the pass's loop lock"
    );

    lock.execute_batch("COMMIT").unwrap();
    drop(lock);
    let armed = arming.await.unwrap();
    assert_eq!(armed.state.name(), "running", "{armed:?}");

    let record = &stored_loops(home.path())[0];
    assert_eq!(record["state"], json!("running"), "{record}");
    let at = record["next_at"]
        .as_str()
        .expect("an armed deadline")
        .parse::<jiff::Timestamp>()
        .unwrap();
    let delta = at.duration_since(before).as_secs();
    assert!(
        (590..=610).contains(&delta),
        "the deadline is the 600 seconds the next chose, got {delta}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_start_racing_an_expiry_pass_waits_and_delivers_round_one() {
    let home = home();
    let server = start(home.path(), Arc::new(Script::default())).await;
    let mut client = connect(&server).await;
    let session = create_session(&mut client, home.path(), &[], true).await;
    let other = create_session(&mut client, home.path(), &[], true).await;

    let created: Value = client
        .rpc(
            "session.loop.start",
            json!({"sessionId": session, "prompt": "old"}),
        )
        .await
        .unwrap();
    let old = created["loop"]["loopId"].as_str().unwrap().to_owned();
    wait_for("the first loop to wait after round 1", || {
        stored_loops(home.path())
            .iter()
            .any(|record| record["loop_id"] == json!(old) && record["state"] == json!("waiting"))
    })
    .await;

    client
        .rpc(
            "session.loop.start",
            json!({"sessionId": other, "prompt": "other"}),
        )
        .await
        .unwrap();
    wait_for("the second loop's round 1", || {
        stored_loops(home.path())
            .iter()
            .any(|record| record["session_id"] == json!(other) && record["round"] == json!(2))
    })
    .await;

    let clock = dim_agent_scheduler::testing::clock(home.path());
    let past = (clock.now() - jiff::SignedDuration::from_secs(5))
        .strftime("%Y-%m-%dT%H:%M:%S%.3fZ")
        .to_string();
    let due = (clock.now() + jiff::SignedDuration::from_secs(3600))
        .strftime("%Y-%m-%dT%H:%M:%S%.3fZ")
        .to_string();
    edit_loops(home.path(), |loops| {
        for record in loops.iter_mut() {
            if record["loop_id"] == json!(old) {
                record["expires_at"] = json!(past);
            }
            if record["session_id"] == json!(other) {
                record["state"] = json!("running");
                record["next_at"] = json!(due);
                record["delivering_round"] = Value::Null;
            }
        }
    });

    let lock = rusqlite::Connection::open(home.path().join("dimcode.sqlite")).unwrap();
    lock.busy_timeout(std::time::Duration::from_secs(30))
        .unwrap();
    lock.execute_batch("BEGIN IMMEDIATE").unwrap();
    clock.advance(jiff::SignedDuration::from_secs(3610));

    wait_for("the pass to reach its input write", || {
        stored_loops(home.path()).iter().any(|record| {
            record["session_id"] == json!(other) && record["delivering_round"] == json!(2)
        })
    })
    .await;

    let id = client
        .send(
            "session.loop.start",
            json!({"sessionId": session, "branchId": "main", "prompt": "new"}),
        )
        .await
        .unwrap();
    assert!(
        tokio::time::timeout(Duration::from_secs(1), client.response(id))
            .await
            .is_err(),
        "the start waits for the pass's loop lock"
    );

    lock.execute_batch("COMMIT").unwrap();
    drop(lock);
    let started: Value = client.response(id).await.unwrap();
    let started = &started["loop"];
    assert_eq!(started["state"], json!("running"), "{started}");
    let new_id = started["loopId"].as_str().unwrap().to_owned();

    let records = stored_loops(home.path());
    assert!(
        records
            .iter()
            .any(|record| record["loop_id"] == json!(old) && record["state"] == json!("expired")),
        "the pass settled the expired loop: {records:?}"
    );
    assert!(
        records
            .iter()
            .any(|record| record["loop_id"] == json!(new_id)),
        "the start stored its record after the settle: {records:?}"
    );

    let marker =
        format!("<dim-scheduler kind=\"loop\" loop=\"{new_id}\" round=\"1\"></dim-scheduler>");
    wait_for("the new loop's round 1", || {
        stored_loops(home.path())
            .iter()
            .any(|record| record["loop_id"] == json!(new_id) && record["round"] == json!(2))
    })
    .await;
    let rounds = loop_rounds(&history(&mut client, &session).await);
    assert!(
        rounds.iter().any(|event| marker_of(event) == marker),
        "the next pass delivered the new loop's round 1: {rounds:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_loop_started_without_a_branch_follows_the_default_branch() {
    let home = home();
    let server = start(home.path(), Arc::new(Script::default())).await;
    let mut client = connect(&server).await;
    let session = create_session(&mut client, home.path(), &["branch"], true).await;
    let agent = server.agent().expect("the default Agent");
    let at = agent
        .get_session(&session)
        .unwrap()
        .sequence("main")
        .unwrap();
    let branch = client
        .rpc(
            "session.branch_create",
            json!({"sessionId": session, "parentBranchId": "main", "at": at,
                "prompt": "Child work."}),
        )
        .await
        .unwrap()["branch"]["branchId"]
        .as_str()
        .unwrap()
        .to_owned();
    client
        .rpc(
            "session.branch_set_default",
            json!({"sessionId": session, "branchId": branch}),
        )
        .await
        .unwrap();

    let created: Value = client
        .rpc(
            "session.loop.start",
            json!({"sessionId": session, "prompt": "check the deploy"}),
        )
        .await
        .unwrap();
    let loop_id = created["loop"]["loopId"].as_str().unwrap().to_owned();
    assert_eq!(created["loop"]["state"], "running");
    assert_eq!(created["loop"]["branchId"], json!(branch), "{created}");

    wait_for("round 1 to settle", || {
        stored_loops(home.path())
            .first()
            .is_some_and(|record| record["round"] == json!(2))
    })
    .await;
    let rounds = loop_rounds(&history_on(&mut client, &session, &branch).await);
    assert_eq!(rounds.len(), 1, "the default branch takes the round");
    let marker = marker_of(&rounds[0]);
    assert!(
        marker.contains(&format!("loop=\"{loop_id}\"")) && marker.contains("round=\"1\""),
        "the marker names the loop and its round: {marker}"
    );
    assert!(
        loop_rounds(&history(&mut client, &session).await).is_empty(),
        "the root takes nothing"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_tool_start_waits_its_delay_and_delivers_one_round() {
    let home = home();
    let model = Arc::new(Script::default());
    let server = start(home.path(), model.clone()).await;
    let mut client = connect(&server).await;
    let session = create_session(&mut client, home.path(), &["loop"], true).await;

    model.push(vec![ToolCall {
        id: "call-1".into(),
        name: "loop".into(),
        input: json!({"action": "start", "delay_seconds": 600, "prompt": "check the deploy"})
            .as_object()
            .cloned()
            .unwrap(),
    }]);
    let before = dim_agent_scheduler::testing::clock(home.path()).now();
    client
        .rpc(
            "session.submit",
            json!({"sessionId": session, "branchId": "main", "text": "set the loop"}),
        )
        .await
        .unwrap();

    wait_for("the loop record", || !stored_loops(home.path()).is_empty()).await;
    let record = stored_loops(home.path())[0].clone();
    let due = record["next_at"]
        .as_str()
        .expect("round 1 is due after the delay")
        .parse::<jiff::Timestamp>()
        .unwrap();
    let delay = due.duration_since(before).as_secs();
    assert!(
        (600..=605).contains(&delay),
        "the first round is 600 s after the call, got {delay}: {record}"
    );

    let clock = dim_agent_scheduler::testing::clock(home.path());
    clock.advance_to(due - jiff::SignedDuration::from_secs(2));
    dim_agent_scheduler::testing::step(home.path(), 1).await;
    assert!(
        loop_rounds(&history(&mut client, &session).await).is_empty(),
        "nothing is delivered at the call or before the delay"
    );

    clock.advance_to(due);
    dim_agent_scheduler::testing::step(home.path(), 1).await;
    tokio::time::timeout(Duration::from_secs(30), async {
        while loop_rounds(&history(&mut client, &session).await).is_empty() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("round 1 is delivered at the due time");
    let rounds = loop_rounds(&history(&mut client, &session).await);
    assert_eq!(rounds.len(), 1, "exactly one round is delivered");
    assert!(
        marker_of(&rounds[0]).contains("round=\"1\""),
        "the round is round 1: {}",
        marker_of(&rounds[0])
    );

    wait_for("the tool result", || model.tool_result("call-1").is_some()).await;
    let (text, is_error) = model.tool_result("call-1").unwrap();
    assert!(!is_error, "{text}");
    let stamp = due.strftime("%Y-%m-%dT%H:%M:%S%.3fZ").to_string();
    assert!(
        text.contains(&stamp),
        "the result names the due time {stamp}: {text}"
    );
    assert!(text.contains("in 600 seconds"), "{text}");
    assert!(text.contains("not delivered now"), "{text}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_tool_start_without_a_delay_is_refused_and_writes_nothing() {
    let home = home();
    let model = Arc::new(Script::default());
    let server = start(home.path(), model.clone()).await;
    let mut client = connect(&server).await;
    let session = create_session(&mut client, home.path(), &["loop"], true).await;

    model.push(vec![ToolCall {
        id: "call-1".into(),
        name: "loop".into(),
        input: json!({"action": "start", "prompt": "check the deploy"})
            .as_object()
            .cloned()
            .unwrap(),
    }]);
    client
        .rpc(
            "session.submit",
            json!({"sessionId": session, "branchId": "main", "text": "set the loop"}),
        )
        .await
        .unwrap();

    wait_for("the tool result", || model.tool_result("call-1").is_some()).await;
    let (text, is_error) = model.tool_result("call-1").unwrap();
    assert!(is_error, "{text}");
    assert!(text.contains("loop_invalid"), "{text}");
    assert!(text.contains("delay_seconds between 60 and 3600"), "{text}");
    assert!(
        stored_loops(home.path()).is_empty(),
        "a refused start writes no record"
    );
    assert!(loop_rounds(&history(&mut client, &session).await).is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_next_before_the_first_round_replaces_its_due_time() {
    let home = home();
    let model = Arc::new(Script::default());
    let server = start(home.path(), model.clone()).await;
    let mut client = connect(&server).await;
    let session = create_session(&mut client, home.path(), &["loop"], true).await;

    model.push(vec![ToolCall {
        id: "call-1".into(),
        name: "loop".into(),
        input: json!({"action": "start", "delay_seconds": 600, "prompt": "check the deploy"})
            .as_object()
            .cloned()
            .unwrap(),
    }]);
    client
        .rpc(
            "session.submit",
            json!({"sessionId": session, "branchId": "main", "text": "set the loop"}),
        )
        .await
        .unwrap();
    wait_for("the loop record", || !stored_loops(home.path()).is_empty()).await;
    let first = stored_loops(home.path())[0]["next_at"]
        .as_str()
        .unwrap()
        .parse::<jiff::Timestamp>()
        .unwrap();

    model.push(vec![ToolCall {
        id: "call-2".into(),
        name: "loop".into(),
        input: json!({"action": "next", "delay_seconds": 120})
            .as_object()
            .cloned()
            .unwrap(),
    }]);
    let armed = dim_agent_scheduler::testing::clock(home.path()).now();
    client
        .rpc(
            "session.submit",
            json!({"sessionId": session, "branchId": "main", "text": "run it sooner"}),
        )
        .await
        .unwrap();

    wait_for("the replaced due time", || {
        stored_loops(home.path()).first().is_some_and(|record| {
            record["next_at"]
                .as_str()
                .is_some_and(|at| at.parse::<jiff::Timestamp>().ok() != Some(first))
        })
    })
    .await;
    let record = stored_loops(home.path())[0].clone();
    let due = record["next_at"]
        .as_str()
        .expect("the armed round is due")
        .parse::<jiff::Timestamp>()
        .unwrap();
    let delay = due.duration_since(armed).as_secs();
    assert!(
        (120..=125).contains(&delay),
        "the next's 120 s replaces the pending due time, got {delay}: {record}"
    );
    assert!(due < first, "the pending 600 s round is replaced: {record}");

    let clock = dim_agent_scheduler::testing::clock(home.path());
    clock.advance_to(due - jiff::SignedDuration::from_secs(2));
    dim_agent_scheduler::testing::step(home.path(), 1).await;
    assert!(
        loop_rounds(&history(&mut client, &session).await).is_empty(),
        "nothing is delivered before the replaced due time"
    );
    clock.advance_to(due);
    dim_agent_scheduler::testing::step(home.path(), 1).await;
    tokio::time::timeout(Duration::from_secs(30), async {
        while loop_rounds(&history(&mut client, &session).await).is_empty() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("round 1 is delivered at the replaced due time");
    assert_eq!(
        loop_rounds(&history(&mut client, &session).await).len(),
        1,
        "one round is delivered"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_tool_start_keeps_its_round_across_a_restart() {
    let home = home();
    let model = Arc::new(Script::default());
    let server = start(home.path(), model.clone()).await;
    let mut client = connect(&server).await;
    let session = create_session(&mut client, home.path(), &["loop"], true).await;

    model.push(vec![ToolCall {
        id: "call-1".into(),
        name: "loop".into(),
        input: json!({"action": "start", "delay_seconds": 600, "prompt": "check the deploy"})
            .as_object()
            .cloned()
            .unwrap(),
    }]);
    client
        .rpc(
            "session.submit",
            json!({"sessionId": session, "branchId": "main", "text": "set the loop"}),
        )
        .await
        .unwrap();
    wait_for("the loop record", || !stored_loops(home.path()).is_empty()).await;
    let due = stored_loops(home.path())[0]["next_at"]
        .as_str()
        .unwrap()
        .parse::<jiff::Timestamp>()
        .unwrap();
    drop(client);
    server.shutdown();
    server.join().await.unwrap();

    let server = start(home.path(), Arc::new(Script::default())).await;
    let mut client = connect(&server).await;
    let clock = dim_agent_scheduler::testing::clock(home.path());

    clock.advance_to(due - jiff::SignedDuration::from_secs(2));
    dim_agent_scheduler::testing::step(home.path(), 1).await;
    assert!(
        loop_rounds(&history(&mut client, &session).await).is_empty(),
        "a restart before the delay does not fire the round"
    );

    clock.advance_to(due);
    dim_agent_scheduler::testing::step(home.path(), 1).await;
    tokio::time::timeout(Duration::from_secs(30), async {
        while loop_rounds(&history(&mut client, &session).await).is_empty() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the restored round is delivered at its due time");
    assert_eq!(
        loop_rounds(&history(&mut client, &session).await).len(),
        1,
        "the round is delivered once"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn list_carries_the_whole_prompt() {
    let home = home();
    let server = start(home.path(), Arc::new(Script::default())).await;
    let mut client = connect(&server).await;
    let session = create_session(&mut client, home.path(), &[], true).await;
    let prompt = format!("first line\n{}", "p".repeat(8_000));

    let created: Value = client
        .rpc(
            "session.loop.start",
            json!({"sessionId": session, "prompt": prompt}),
        )
        .await
        .unwrap();
    assert_eq!(created["loop"]["prompt"], json!(prompt), "{created}");

    let listed: Value = client
        .rpc("session.loop.list", json!({"sessionId": session}))
        .await
        .unwrap();
    let records = listed["loops"].as_array().unwrap();
    assert_eq!(records.len(), 1, "{listed}");
    assert_eq!(
        records[0]["prompt"],
        json!(prompt),
        "the wire keeps the whole prompt: {listed}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tool_replies_bound_the_loop_prompt() {
    let home = home();
    let model = Arc::new(Script::default());
    let server = start(home.path(), model.clone()).await;
    let mut client = connect(&server).await;
    let session = create_session(&mut client, home.path(), &["loop"], true).await;
    let prompt = "x".repeat(5_000);
    let preview = "x".repeat(4_096);

    let check = |id: &str| {
        let (text, is_error) = model.tool_result(id).expect("the tool replied");
        assert!(!is_error, "{text}");
        assert!(text.contains("\"prompt_truncated\":true"), "{text}");
        assert!(
            !text.contains(&prompt),
            "the whole prompt is not repeated: {text}"
        );
        assert!(
            text.contains(&preview),
            "the preview keeps the first 4 KiB: {text}"
        );
    };

    model.push(vec![ToolCall {
        id: "call-1".into(),
        name: "loop".into(),
        input: json!({"action":"start","delay_seconds":600,"prompt":prompt})
            .as_object()
            .cloned()
            .unwrap(),
    }]);
    client
        .rpc(
            "session.submit",
            json!({"sessionId": session, "branchId": "main", "text": "set the loop"}),
        )
        .await
        .unwrap();
    wait_for("the start result", || model.tool_result("call-1").is_some()).await;
    check("call-1");

    model.push(vec![ToolCall {
        id: "call-2".into(),
        name: "loop".into(),
        input: json!({"action":"next","delay_seconds":120})
            .as_object()
            .cloned()
            .unwrap(),
    }]);
    client
        .rpc(
            "session.submit",
            json!({"sessionId": session, "branchId": "main", "text": "run it sooner"}),
        )
        .await
        .unwrap();
    wait_for("the next result", || model.tool_result("call-2").is_some()).await;
    check("call-2");

    model.push(vec![ToolCall {
        id: "call-3".into(),
        name: "loop".into(),
        input: json!({"action":"stop"}).as_object().cloned().unwrap(),
    }]);
    client
        .rpc(
            "session.submit",
            json!({"sessionId": session, "branchId": "main", "text": "stop it"}),
        )
        .await
        .unwrap();
    wait_for("the stop result", || model.tool_result("call-3").is_some()).await;
    check("call-3");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_tool_reply_carries_the_prompt_of_the_calling_branch_only() {
    let home = home();
    let model = Arc::new(Script::default());
    let server = start(home.path(), model.clone()).await;
    let mut client = connect(&server).await;
    let session = create_session(&mut client, home.path(), &["loop", "branch"], true).await;

    model.hold("Child work.");
    let agent = server.agent().expect("the default Agent");
    let at = agent
        .get_session(&session)
        .unwrap()
        .sequence("main")
        .unwrap();
    let child = client
        .rpc(
            "session.branch_create",
            json!({"sessionId": session, "parentBranchId": "main", "at": at,
                "prompt": "Child work."}),
        )
        .await
        .unwrap()["branch"]["branchId"]
        .as_str()
        .unwrap()
        .to_owned();
    let foreign_prompt = "inspect the child branch";
    let foreign: Value = client
        .rpc(
            "session.loop.start",
            json!({"sessionId": session, "branchId": child, "prompt": foreign_prompt}),
        )
        .await
        .unwrap();
    let foreign_id = foreign["loop"]["loopId"].as_str().unwrap().to_owned();

    for (id, input) in [
        ("call-1", json!({"action": "next", "loop_id": foreign_id})),
        ("call-2", json!({"action": "stop", "loop_id": foreign_id})),
        ("call-3", json!({"action": "next"})),
        ("call-4", json!({"action": "stop"})),
        ("call-5", json!({"action": "list"})),
    ] {
        model.push(vec![ToolCall {
            id: id.into(),
            name: "loop".into(),
            input: input.as_object().cloned().unwrap(),
        }]);
    }

    let own_prompt = "inspect the main branch";
    let own: Value = client
        .rpc(
            "session.loop.start",
            json!({"sessionId": session, "prompt": own_prompt}),
        )
        .await
        .unwrap();
    let own_id = own["loop"]["loopId"].as_str().unwrap().to_owned();
    wait_for("the loop tool results", || {
        (1..=5).all(|n| model.tool_result(&format!("call-{n}")).is_some())
    })
    .await;

    let reply = |id: &str| {
        let (text, is_error) = model.tool_result(id).expect("the tool replied");
        assert!(!is_error, "{text}");
        text
    };
    for id in ["call-1", "call-2"] {
        let text = reply(id);
        assert!(
            !text.contains(foreign_prompt),
            "another branch's prompt never reaches {id}: {text}"
        );
        let record: Value = serde_json::from_str(text.split_once('\n').unwrap().1).unwrap();
        assert_eq!(record["loopId"], json!(foreign_id), "{text}");
        assert_eq!(record["branchId"], json!(child), "{text}");
        assert!(
            record.get("prompt").is_none(),
            "a foreign loop answers without its prompt: {text}"
        );
        assert!(
            record.get("prompt_truncated").is_none(),
            "a foreign loop says nothing about a prompt it does not carry: {text}"
        );
    }
    for id in ["call-3", "call-4"] {
        let text = reply(id);
        assert!(
            text.contains(own_prompt),
            "the owning branch reads its prompt in {id}: {text}"
        );
        let record: Value = serde_json::from_str(text.split_once('\n').unwrap().1).unwrap();
        assert_eq!(record["branchId"], json!("main"), "{text}");
        assert_eq!(record["prompt"], json!(own_prompt), "{text}");
        assert_eq!(record["prompt_truncated"], json!(false), "{text}");
    }
    let listed = reply("call-5");
    assert!(
        !listed.contains(foreign_prompt) && !listed.contains(&foreign_id),
        "list names no loop of another branch: {listed}"
    );
    assert!(
        listed.contains(&format!("- {own_id} ")) && listed.contains(own_prompt),
        "list names the calling branch's loop and its prompt: {listed}"
    );
    model.release();
    drop(client);
    server.shutdown();
    server.join().await.unwrap();
}

async fn next_loop_notice(client: &mut Client, session_id: &str) -> Value {
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if let dim_client::Message::Notice { method, params } = client.next().await.unwrap()
                && method == "session.notice"
                && params["sessionId"] == session_id
                && params["source"] == "Scheduler"
                && params["kind"] == "loop"
            {
                break params["data"].clone();
            }
        }
    })
    .await
    .expect("timed out waiting for a Scheduler loop notice")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn loop_state_changes_emit_scheduler_session_notices() {
    let home = home();
    let model = Arc::new(Script::default());
    let server = start(home.path(), model.clone()).await;
    let mut client = connect(&server).await;
    let session = create_session(&mut client, home.path(), &["loop"], true).await;
    client
        .rpc("session.attach", json!({"sessionId": session}))
        .await
        .unwrap();

    model.push(vec![ToolCall {
        id: "call-start".into(),
        name: "loop".into(),
        input: json!({"action": "start", "delay_seconds": 600, "prompt": "check the deploy"})
            .as_object()
            .cloned()
            .unwrap(),
    }]);
    client
        .rpc(
            "session.submit",
            json!({"sessionId": session, "branchId": "main", "text": "start the loop"}),
        )
        .await
        .unwrap();
    let started = next_loop_notice(&mut client, &session).await;
    let loop_id = started["loopId"].as_str().unwrap().to_owned();
    assert_eq!(started["branchId"], json!("main"), "{started}");
    assert_eq!(started["state"], json!("running"), "{started}");
    assert_eq!(started["round"], json!(1), "{started}");
    let first_due = started["nextAt"]
        .as_str()
        .expect("start notice carries nextAt")
        .parse::<jiff::Timestamp>()
        .unwrap();
    client
        .rpc(
            "session.idle",
            json!({"sessionId": session, "branchId": "main"}),
        )
        .await
        .unwrap();

    model.push(vec![ToolCall {
        id: "call-next".into(),
        name: "loop".into(),
        input: json!({"action": "next", "delay_seconds": 120})
            .as_object()
            .cloned()
            .unwrap(),
    }]);
    client
        .rpc(
            "session.submit",
            json!({"sessionId": session, "branchId": "main", "text": "run it sooner"}),
        )
        .await
        .unwrap();
    let updated = next_loop_notice(&mut client, &session).await;
    assert_eq!(updated["branchId"], json!("main"), "{updated}");
    assert_eq!(updated["loopId"], json!(loop_id), "{updated}");
    assert_eq!(updated["state"], json!("running"), "{updated}");
    assert_eq!(updated["round"], json!(1), "{updated}");
    let updated_due = updated["nextAt"]
        .as_str()
        .expect("next notice carries nextAt")
        .parse::<jiff::Timestamp>()
        .unwrap();
    assert!(
        updated_due < first_due,
        "next notice moves nextAt earlier: {updated}"
    );
    client
        .rpc(
            "session.idle",
            json!({"sessionId": session, "branchId": "main"}),
        )
        .await
        .unwrap();

    let clock = dim_agent_scheduler::testing::clock(home.path());
    clock.advance_to(updated_due);
    dim_agent_scheduler::testing::step(home.path(), 1).await;
    let delivered = next_loop_notice(&mut client, &session).await;
    assert_eq!(
        delivered,
        json!({
            "branchId": "main",
            "loopId": loop_id,
            "state": "waiting",
            "round": 2,
            "nextAt": Value::Null,
        })
    );
    client
        .rpc(
            "session.idle",
            json!({"sessionId": session, "branchId": "main"}),
        )
        .await
        .unwrap();

    client
        .rpc(
            "session.loop.stop",
            json!({"sessionId": session, "loopId": loop_id}),
        )
        .await
        .unwrap();
    let stopped = next_loop_notice(&mut client, &session).await;
    assert_eq!(
        stopped,
        json!({
            "branchId": "main",
            "loopId": loop_id,
            "state": "stopped",
            "round": 2,
            "nextAt": Value::Null,
        })
    );

    model.push(vec![ToolCall {
        id: "call-expire".into(),
        name: "loop".into(),
        input: json!({"action": "start", "delay_seconds": 600, "prompt": "expire check"})
            .as_object()
            .cloned()
            .unwrap(),
    }]);
    client
        .rpc(
            "session.submit",
            json!({"sessionId": session, "branchId": "main", "text": "start expiring loop"}),
        )
        .await
        .unwrap();
    let expiring = next_loop_notice(&mut client, &session).await;
    let expiring_id = expiring["loopId"].as_str().unwrap().to_owned();
    assert_eq!(expiring["state"], json!("running"), "{expiring}");
    client
        .rpc(
            "session.idle",
            json!({"sessionId": session, "branchId": "main"}),
        )
        .await
        .unwrap();
    let expires_at = stored_loops(home.path())
        .into_iter()
        .find(|record| record["loop_id"] == json!(expiring_id))
        .expect("expiring loop is persisted")["expires_at"]
        .as_str()
        .unwrap()
        .parse::<jiff::Timestamp>()
        .unwrap();
    clock.advance_to(expires_at);
    dim_agent_scheduler::testing::step(home.path(), 1).await;
    let expired = next_loop_notice(&mut client, &session).await;
    assert_eq!(
        expired,
        json!({
            "branchId": "main",
            "loopId": expiring_id,
            "state": "expired",
            "round": 1,
            "nextAt": Value::Null,
        })
    );

    drop(client);
    server.shutdown();
    server.join().await.unwrap();
}
