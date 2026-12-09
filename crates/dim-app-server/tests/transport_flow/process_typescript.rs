use super::*;
use dim_agent_runtime::{TimelineStore, testing::chain_events};
use dim_app_server::session_typescript::SessionTypeScriptConfig;
use std::path::PathBuf;

fn parts() -> SessionTypeScriptConfig {
    let mut parts = session_typescript::fixture();
    parts.rows.push(json!({
        "id":"process-example", "name":parts.anchor.parent().unwrap().join("fixtures/process-part.ts"),
        "provides":serde_json::from_str::<Value>(include_str!("../../../../runtime/fixtures/process-part.json")).unwrap(),
        "config":{},
    }));
    parts
}

pub(super) fn file_parts() -> SessionTypeScriptConfig {
    let mut parts = session_typescript::fixture();
    parts.rows = vec![json!({
        "id":"files-process", "name":parts.anchor.parent().unwrap().join("fixtures/files-process.ts"),
        "provides":{},
        "config":{},
    })];
    parts
}

pub(super) async fn files_available(client: &mut Client, method: &str, params: Value) -> Value {
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let reply = client.rpc(method, params.clone()).await;
            if let Some(result) = reply.get("result") {
                return result.clone();
            }
            assert!(session_typescript::waiting(&reply), "{reply}");
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap()
}

fn config(home: &std::path::Path, parts: SessionTypeScriptConfig) -> ServerConfig {
    ServerConfig {
        product_home: Some(home.to_owned()),
        target_home: Some(home.join("rust")),
        session_typescript: Some(parts),
        ..Default::default()
    }
}

fn home() -> PathBuf {
    PathBuf::from("/tmp").join(format!("dm-proc-{}", uuid::Uuid::new_v4()))
}

async fn available(client: &mut Client, server: &RunningServer) -> Value {
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let reply = client
                .rpc("example.status", json!({"original":[1,true]}))
                .await;
            if reply.get("result").is_some() {
                return reply["result"].clone();
            }
            assert!(
                session_typescript::waiting(&reply),
                "{reply}: {:?}",
                server
                    .diagnostics()
                    .plugins
                    .iter()
                    .filter(|plugin| plugin.error.is_some())
                    .collect::<Vec<_>>()
            );
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap()
}

pub(super) async fn select_model(client: &mut Client) {
    assert_ok(&client.rpc("provider.create", json!({"providerId":"018ec73f-0000-7000-8000-000000000007","displayName":"Fixture","connection":{"driverKind":"openai-compatible","baseUrl":"http://localhost/v1","auth":{"type":"anonymous"}},"models":[{
            "modelId":"fixture", "displayName":"Fixture", "status":"active",
            "capabilities":dim_agent_types::CatalogCapabilities::with_limits(128_000, 16_384)
        }],"enabled":true})).await);
    assert_ok(
        &client
            .rpc(
                "provider.select",
                json!({"providerId":"018ec73f-0000-7000-8000-000000000007","modelId":"fixture"}),
            )
            .await,
    );
}

async fn started(client: &mut Client, id: u64) {
    loop {
        let notice = client.notice("management.progress").await;
        if notice["params"]["id"] == id && notice["params"]["data"]["phase"] == "started" {
            return;
        }
    }
}

fn managed_config(home: &std::path::Path, parts: SessionTypeScriptConfig) -> ServerConfig {
    ServerConfig {
        product_home: Some(home.to_owned()),
        database_path: Some(home.join("store.sqlite")),
        session_typescript: Some(parts),
        ..Default::default()
    }
}

fn source_repository(home: &std::path::Path) -> PathBuf {
    let repo = home.join("source");
    std::fs::create_dir_all(&repo).unwrap();
    let git = |args: &[&str]| {
        let status = std::process::Command::new("git")
            .arg("-C")
            .arg(&repo)
            .args(args)
            .status()
            .unwrap();
        assert!(status.success(), "git {args:?}");
    };
    git(&["init", "-q", "-b", "main"]);
    git(&[
        "-c",
        "user.name=Fixture",
        "-c",
        "user.email=fixture@example.invalid",
        "commit",
        "--allow-empty",
        "-qm",
        "base",
    ]);
    repo
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires DIM_TEST_NODE and DIM_TEST_JS_RUNTIME"]
async fn node_storage_report_matches_the_plugin_face() {
    let home = home();
    std::fs::create_dir_all(&home).unwrap();
    let mut parts = session_typescript::fixture();
    parts.rows = vec![json!({
        "id": "storage-report",
        "name": parts.anchor.parent().unwrap().join("fixtures/storage-report.ts"),
        "provides": {},
        "config": {},
    })];
    let (server, _, _) = session_typescript::start(managed_config(&home, parts)).await;
    let mut client = Client::new_version(&server, false, 3).await;
    let plugin = files_available(&mut client, "storagereportprobe.report", json!({})).await;
    let native = client.rpc("storage.report", json!({})).await;
    assert_ok(&native);
    assert_eq!(plugin, native["result"]);
    server.shutdown();
    server.join().await.unwrap();
    std::fs::remove_dir_all(home).unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires DIM_TEST_NODE and DIM_TEST_JS_RUNTIME"]
async fn node_managed_worktree_callback_returns_result() {
    let home = home();
    std::fs::create_dir_all(&home).unwrap();
    let repo = source_repository(&home);
    let mut parts = session_typescript::fixture();
    parts.rows = vec![json!({
        "id": "managed",
        "name": parts.anchor.parent().unwrap().join("fixtures/managed-worktrees.ts"),
        "provides": {},
        "config": {"source": repo},
    })];
    let (server, _, _) = session_typescript::start(managed_config(&home, parts)).await;
    let mut client = Client::new_version(&server, false, 3).await;
    let created = files_available(&mut client, "managedprobe.create", json!({})).await;
    assert_eq!(created["result"], "fixture-ok");
    assert!(
        created["branch"]
            .as_str()
            .is_some_and(|branch| branch.starts_with("dim/")),
        "{created}"
    );
    let discards = files_available(&mut client, "managedprobe.discards", json!({})).await;
    assert_eq!(discards, 0);
    server.shutdown();
    server.join().await.unwrap();
    std::fs::remove_dir_all(home).unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires DIM_TEST_NODE and DIM_TEST_JS_RUNTIME"]
async fn node_managed_worktree_discard_runs_when_the_caller_leaves() {
    let home = home();
    std::fs::create_dir_all(&home).unwrap();
    let repo = source_repository(&home);
    let mut parts = session_typescript::fixture();
    parts.rows = vec![json!({
        "id": "managed",
        "name": parts.anchor.parent().unwrap().join("fixtures/managed-worktrees.ts"),
        "provides": {},
        "config": {"source": repo},
    })];
    let (server, _, _) = session_typescript::start(managed_config(&home, parts)).await;
    let mut client = Client::new_version(&server, false, 3).await;
    assert_eq!(
        files_available(&mut client, "managedprobe.discards", json!({})).await,
        0
    );
    assert!(server.prefer_next_worktree_task_id("aaaaaa"));
    let hold = server.hold_next_worktree_handoff().unwrap();
    hold.abandon
        .store(true, std::sync::atomic::Ordering::Release);
    let id = client.send("managedprobe.create", json!({})).await;
    tokio::time::timeout(Duration::from_secs(30), hold.reached.notified())
        .await
        .expect("the Node callback returns and the creation reaches the handoff");
    hold.release.notify_one();
    let reply = client.response(id).await;
    assert_ok(&reply);
    assert_eq!(reply["result"]["left"], true, "{reply}");
    assert_eq!(
        files_available(&mut client, "managedprobe.discards", json!({})).await,
        1
    );
    let root = home.join("worktrees/aaaaaa/source");
    let branch = std::process::Command::new("git")
        .arg("-C")
        .arg(&repo)
        .args(["rev-parse", "--verify", "--quiet", "refs/heads/dim/aaaaaa"])
        .status()
        .unwrap();
    assert!(!root.exists(), "the checkout is removed");
    assert!(!branch.success(), "the branch is removed");
    server.shutdown();
    server.join().await.unwrap();
    std::fs::remove_dir_all(home).unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires DIM_TEST_NODE and DIM_TEST_JS_RUNTIME"]
async fn node_store_calls_the_generated_service() {
    use dim_agent_runtime::SessionConfig;
    use dim_app_server::{
        protocol::SessionOrigin,
        storage::{SessionStore, WorktreeDirectory},
    };
    let home = std::fs::canonicalize(std::env::temp_dir())
        .unwrap()
        .join(format!("dim-store-{}", uuid::Uuid::new_v4()));
    let workspace = home.join("worktree");
    std::fs::create_dir_all(&workspace).unwrap();
    let directory = WorktreeDirectory {
        repository: home.join("repo/.git"),
        root: workspace.clone(),
    };
    let mut parts = session_typescript::fixture();
    parts.rows = vec![json!({
        "id": "store",
        "name": parts.anchor.parent().unwrap().join("fixtures/store.ts"),
        "provides": {},
        "config": {},
    })];
    let (server, _, _) = session_typescript::start(managed_config(&home, parts)).await;
    let mut client = Client::new_version(&server, false, 3).await;
    files_available(&mut client, "storeprobe.status", json!({})).await;
    let store = server.service::<SessionStore>().unwrap();
    let listed = client.rpc("agent.list", json!({})).await;
    assert_ok(&listed);
    let agent = listed["result"][0]["agentId"].as_str().unwrap().to_owned();
    let config = SessionConfig {
        cwd: workspace.to_string_lossy().into_owned(),
        ..Default::default()
    };
    store
        .create_owned_session(
            "store-user",
            &config,
            &agent,
            3,
            None,
            SessionOrigin::Client,
            None,
        )
        .await
        .unwrap();
    store
        .associate_worktree("store-user", directory.clone(), workspace.clone())
        .await
        .unwrap();

    let catalog = client
        .rpc(
            "storeprobe.catalog",
            json!({"cwd": workspace, "hosts": [agent]}),
        )
        .await;
    assert_ok(&catalog);
    assert_eq!(
        catalog["result"]["rows"],
        json!([["store-user", workspace]])
    );
    let native = store
        .catalog(
            serde_json::from_value(json!({"cwd": workspace})).unwrap(),
            None,
            3,
            vec![agent.clone()],
            Vec::new(),
            std::sync::Arc::new(|| Box::pin(std::future::pending())),
        )
        .await
        .unwrap();
    assert_eq!(
        catalog["result"]["page"],
        serde_json::to_value(native).unwrap()
    );

    let refused = client
        .rpc("storeprobe.refuse", json!({"directory": directory}))
        .await;
    assert_ok(&refused);
    assert_eq!(refused["result"]["called"], false, "{refused}");
    assert_eq!(refused["result"]["code"], "InUse", "{refused}");
    assert!(workspace.is_dir());

    assert!(store.delete_session("store-user").await.unwrap());
    let removed = client
        .rpc("storeprobe.remove", json!({"directory": directory}))
        .await;
    assert_ok(&removed);
    assert_eq!(
        removed["result"],
        json!({"removed": true, "received": workspace})
    );
    assert!(!workspace.exists());
    assert!(store.worktree_directories().await.unwrap().is_empty());
    server.shutdown();
    server.join().await.unwrap();
    std::fs::remove_dir_all(home).unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires DIM_TEST_NODE and DIM_TEST_JS_RUNTIME"]
async fn node_public_plugin_files_process_storage_and_caller_cancel() {
    let home = home();
    std::fs::create_dir_all(home.join("public-files")).unwrap();
    let gate = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut parts = file_parts();
    parts.rows[0]["config"]["gate"] = json!({
        "host":"127.0.0.1", "port":gate.local_addr().unwrap().port()
    });
    let (server, _, _) = session_typescript::start(config(&home, parts)).await;
    let mut client = Client::new_version(&server, false, 3).await;
    assert_eq!(
        files_available(&mut client, "files.read", json!({})).await,
        json!({"ok":true,"value":{"ok":true,"value":null}})
    );
    assert_eq!(
        client.rpc("files.write", json!({})).await["result"],
        json!({"ok":true,"value":{"ok":true,"value":null}})
    );
    assert_eq!(
        client.rpc("files.read", json!({})).await["result"],
        json!({"ok":true,"value":{"ok":true,"value":"public process text"}})
    );
    let stored = home.join("public-files/state.json");
    assert_eq!(
        serde_json::from_slice::<Value>(&std::fs::read(&stored).unwrap()).unwrap(),
        json!({"version":1,"text":"public process text"})
    );
    assert_eq!(
        client.rpc("files.missing", json!({})).await["result"],
        json!({"ok":false,"error":"io"})
    );
    assert_eq!(
        client.rpc("files.large_text", json!({})).await["result"],
        json!({"ok":true,"value":{"length":16777216}})
    );
    assert!(!home.join("unprovisioned").exists());
    let invalid = home.join("public-files/invalid.json");
    let bytes = b"unversioned original text";
    std::fs::write(&invalid, bytes).unwrap();
    assert_eq!(
        client.rpc("files.invalid", json!({})).await["result"],
        json!({"ok":true,"value":{"ok":false,"error":"invalid_data"}})
    );
    assert_eq!(std::fs::read(invalid).unwrap(), bytes);

    assert_eq!(
        client.rpc("files.bytes", json!({})).await["result"],
        json!({"ok":true,"value":{"ok":true,"value":[0,1,2,250,255,128]}})
    );
    assert_eq!(
        std::fs::read(home.join("public-files/blob.bin")).unwrap(),
        vec![0, 1, 2, 250, 255, 128]
    );
    let directory = client.rpc("files.directory", json!({})).await;
    assert_eq!(directory["result"]["ok"], true);
    let work = std::path::Path::new(directory["result"]["value"].as_str().unwrap());
    assert!(work.is_absolute());
    assert_eq!(
        work.canonicalize().unwrap(),
        home.join("media/work").canonicalize().unwrap()
    );
    assert_eq!(
        client.rpc("files.stream", json!({})).await["result"],
        json!({"ok":true,"value":null})
    );
    assert_eq!(
        client.rpc("files.failed_stream", json!({})).await["result"],
        json!({"ok":false,"error":"rejected"})
    );
    let cancel = client.send("files.cancel_stream", json!({})).await;
    started(&mut client, cancel).await;
    let restart = tokio::time::timeout(Duration::from_secs(10), server.restart("Rpc")).await;
    assert!(
        restart.is_ok(),
        "Rpc restart waited for the cancelled write"
    );
    restart.unwrap().unwrap();
    drop(client);
    let mut client = Client::new_version(&server, false, 3).await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    let contents = std::fs::read(work.join("input.bin")).unwrap();
    assert_eq!(contents.len(), 17 * 1024 * 1024);
    for (index, chunk) in contents.chunks(1024 * 1024).enumerate() {
        assert!(chunk.iter().all(|&byte| byte as usize == index + 1));
    }
    assert_eq!(
        client.rpc("files.absent", json!({})).await["result"],
        json!({"ok":true,"value":null})
    );
    assert_eq!(
        client.rpc("files.pinned", json!({})).await["result"],
        json!({"bytes":"AQL6","size":6})
    );
    assert_eq!(
        client.rpc("files.envelope", json!({})).await["result"],
        json!({"ok":true,"value":{"ok":true,"value":"{\"version\":1,\"text\":\"public process text\"}"}})
    );
    assert_eq!(
        client.rpc("files.list", json!({})).await["result"],
        json!({"ok":true,"value":[
            {"name":"public-files/blob.bin","kind":"file"},
            {"name":"public-files/invalid.json","kind":"file"},
            {"name":"public-files/large.json","kind":"file"},
            {"name":"public-files/state.json","kind":"file"},
        ]})
    );
    assert_eq!(
        client.rpc("files.invalid_names", json!({})).await["result"],
        json!([
            {"ok":false,"error":"invalid_path"},
            {"ok":false,"error":"invalid_path"},
            {"ok":false,"error":"invalid_path"},
        ])
    );
    assert_eq!(
        client.rpc("files.remove", json!({})).await["result"],
        json!({"ok":true,"value":null})
    );
    assert!(!home.join("public-files/blob.bin").exists());
    assert_eq!(
        client.rpc("files.list", json!({})).await["result"],
        json!({"ok":true,"value":[
            {"name":"public-files/invalid.json","kind":"file"},
            {"name":"public-files/large.json","kind":"file"},
            {"name":"public-files/state.json","kind":"file"},
        ]})
    );

    let held = client.send("files.hold", json!({})).await;
    let (mut release, _) = tokio::time::timeout(Duration::from_secs(10), gate.accept())
        .await
        .unwrap()
        .unwrap();
    started(&mut client, held).await;
    release.write_all(b"settle").await.unwrap();
    assert_ok(&client.response(held).await);
    assert_eq!(
        serde_json::from_slice::<Value>(&std::fs::read(stored).unwrap()).unwrap(),
        json!({"version":1,"text":"settled public process text"})
    );
    server.shutdown();
    server.join().await.unwrap();
    std::fs::remove_dir_all(home).unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires DIM_TEST_NODE and DIM_TEST_JS_RUNTIME"]
async fn node_public_plugin_files_session_only_configuration() {
    let home = home();
    std::fs::create_dir_all(home.join("public-files")).unwrap();
    let gate = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut parts = session_typescript::fixture();
    parts.rows = vec![json!({
        "id":"files-session", "name":parts.anchor.parent().unwrap().join("fixtures/files-session.ts"),
        "provides":{},
        "config":{"gate":{"host":"127.0.0.1", "port":gate.local_addr().unwrap().port()}},
    })];
    let (server, _, _) = session_typescript::start(config(&home, parts)).await;
    let mut client = Client::new_version(&server, false, 3).await;
    select_model(&mut client).await;
    let mut expected = json!(null);
    for _ in 0..2 {
        let session = session_typescript::new_session(&mut client, json!([])).await;
        let params = json!({"sessionId":session});
        assert_eq!(
            files_available(&mut client, "session.files.read", params.clone()).await,
            json!({"ok":true,"value":{"ok":true,"value":expected}})
        );
        assert_eq!(
            client.rpc("session.files.write", params.clone()).await["result"],
            json!({"ok":true,"value":{"ok":true,"value":null}})
        );
        let refused = client.rpc("session.files.too_large", params.clone()).await;
        assert_eq!(refused["result"]["ok"], false, "{refused}");
        assert_eq!(refused["result"]["name"], "PluginFileError", "{refused}");
        assert_eq!(refused["result"]["code"], "invalid_data", "{refused}");
        assert!(
            refused["result"]["message"]
                .as_str()
                .is_some_and(|message| message.contains("left unchanged")),
            "{refused}"
        );
        assert_eq!(
            files_available(&mut client, "session.files.read", params.clone()).await,
            json!({"ok":true,"value":{"ok":true,"value":"public Session text"}})
        );
        let held = client.send("session.files.hold", params.clone()).await;
        let (mut release, _) = tokio::time::timeout(Duration::from_secs(10), gate.accept())
            .await
            .unwrap()
            .unwrap();
        let held = client.response(held).await;
        assert_ok(&held);
        assert_eq!(held["result"], Value::Null);
        let close = client.send("session.close", params).await;
        {
            let closed = client.response(close);
            tokio::pin!(closed);
            assert!(
                tokio::time::timeout(Duration::from_millis(50), &mut closed)
                    .await
                    .is_err()
            );
            release.write_all(b"settle").await.unwrap();
            assert_ok(&closed.await);
        }
        expected = json!("settled public Session text");
        assert_eq!(
            serde_json::from_slice::<Value>(
                &std::fs::read(home.join("public-files/state.json")).unwrap()
            )
            .unwrap(),
            json!({"version":1,"text":expected})
        );
    }
    server.shutdown();
    server.join().await.unwrap();
    std::fs::remove_dir_all(home).unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires DIM_TEST_NODE and DIM_TEST_JS_RUNTIME"]
async fn node_public_plugin_files_without_product_root_stays_optional() {
    let (server, _, _) = session_typescript::start(ServerConfig {
        session_typescript: Some(file_parts()),
        ..Default::default()
    })
    .await;
    let mut client = Client::new_version(&server, false, 3).await;
    assert_eq!(
        client.rpc("files.read", json!({})).await["error"]["data"]["appError"],
        "unknown_method"
    );
    let session = session_typescript::new_session(&mut client, json!([])).await;
    assert_ok(
        &client
            .rpc("session.close", json!({"sessionId":session}))
            .await,
    );
    server.shutdown();
    server.join().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn process_typescript_rejects_invalid_embedding_before_runtime_start() {
    let process = json!({"id":"example", "name":"/fixture/process.ts", "provides":{}});
    let mut cases = vec![vec![process.clone(), process.clone()]];
    for field in ["id", "name"] {
        let mut row = process.clone();
        row[field] = json!("Rpc");
        cases.push(vec![row]);
    }
    cases.push(vec![
        json!({"id":"python", "name":"py:module", "provides":{}}),
    ]);
    for group in [json!("process"), json!(true), json!("session")] {
        let mut row = process.clone();
        row["group"] = group;
        cases.push(vec![row]);
    }
    for names in [
        json!(["exampleName"]),
        json!({"exampleName": "process"}),
        json!({"toolRegistry": "session"}),
    ] {
        let mut row = process.clone();
        row["instanceNames"] = names;
        cases.push(vec![row]);
    }
    let mut first = process.clone();
    first["instanceNames"] = json!({"exampleName": "session"});
    let mut second = first.clone();
    second["id"] = json!("other");
    cases.push(vec![first, second]);
    for rows in cases {
        let mut builder = AgentBuilder::new(AgentConfig::default());
        defaults::install(&mut builder);
        defaults::mock_hosts(&mut builder);
        let result = serve(
            builder,
            ServerConfig {
                unix_path: Some(
                    std::env::temp_dir()
                        .join(format!("dm-invalid-{}/server.sock", uuid::Uuid::new_v4())),
                ),
                session_typescript: Some(SessionTypeScriptConfig {
                    node: "/unstarted/node".into(),
                    js_runtime: "/unstarted/runtime".into(),
                    anchor: "/unstarted/package.json".into(),
                    python: None,
                    acquire: None,
                    rows: rows.clone(),
                }),
                ..Default::default()
            },
        )
        .await;
        let error = result.err().expect("invalid embedding must fail");
        assert!(
            matches!(error, dim_app_server::ServerError::Configuration(_)),
            "{rows:?}: {error}"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires DIM_TEST_NODE and DIM_TEST_JS_RUNTIME"]
async fn node_process_typescript_shared_owner_and_local_management_boundary() {
    let home = home();
    let (server, _, _) = session_typescript::start(config(&home, parts())).await;
    let mut client = Client::new_version(&server, false, 3).await;
    select_model(&mut client).await;
    let before = available(&mut client, &server).await;
    assert_eq!(before["params"], json!({"original":[1,true]}));
    assert!(!before["callId"].as_str().unwrap().is_empty());
    let features = Client::new_version(&server, false, 3).await.features;
    assert!(
        features
            .as_array()
            .unwrap()
            .contains(&json!("example.status"))
    );
    let mut sessions = Vec::new();
    for _ in 0..2 {
        let created = client
            .rpc("session.create", create(json!(["echo", "ts_echo"])))
            .await;
        assert_ok(&created);
        let id = created["result"]["sessionId"].as_str().unwrap().to_owned();
        let status = client
            .rpc("session.typescript.status", json!({"sessionId":id}))
            .await;
        assert_ok(&status);
        assert_eq!(
            status["result"]["pid"], before["pid"],
            "one shared Node runtime"
        );
        sessions.push(id);
    }
    for id in sessions {
        assert_ok(&client.rpc("session.close", json!({"sessionId":id})).await);
        assert_eq!(
            available(&mut client, &server).await["generation"],
            before["generation"]
        );
    }
    assert_eq!(
        client.rpc("example.read", json!({})).await["result"]["maxResults"],
        5
    );
    let error = client.rpc("example.error", json!({})).await;
    assert_eq!(error["error"]["code"], -32000);
    assert_eq!(error["error"]["data"]["appError"], "fixture_error");
    let malformed = client.rpc("example.malformed", json!({})).await;
    assert_eq!(malformed["error"]["code"], -32603);
    assert!(!malformed.to_string().contains("extra"));
    let empty = client.rpc("example.undefined", json!({})).await;
    assert_ok(&empty);
    assert_eq!(empty["result"], Value::Null);

    let mut remote = Client::new_version(&server, true, 3).await;
    let mut legacy = Client::new_version(&server, false, 2).await;
    assert_eq!(
        remote.rpc("example.status", json!({})).await["error"]["data"]["appError"],
        "local_transport_required"
    );
    assert_eq!(
        legacy.rpc("example.status", json!({})).await["error"]["data"]["appError"],
        "unknown_method"
    );
    assert!(server.restart("process-example").await.is_err());

    let report = client.send("example.report", json!({})).await;
    started(&mut client, report).await;
    let drain = client.send("example.drain", json!({})).await;
    started(&mut client, drain).await;
    server.restart("Rpc").await.unwrap();
    assert_eq!(
        client.response(report).await["error"]["data"]["appError"],
        "operation_interrupted"
    );
    let settled = client.response(drain).await;
    assert_ok(&settled);
    assert_eq!(settled["result"]["generation"], before["generation"]);
    assert_eq!(settled["result"]["alive"], true);
    assert_eq!(settled["result"]["cancelled"], true);
    client = Client::new_version(&server, false, 3).await;
    assert_eq!(
        available(&mut client, &server).await["generation"],
        before["generation"]
    );
    server.shutdown();
    server.join().await.unwrap();
    std::fs::remove_dir_all(home).unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires DIM_TEST_NODE and DIM_TEST_JS_RUNTIME"]
async fn node_process_typescript_owner_reload_keeps_native_session_work_running() {
    let home = home();
    let mut parts = parts();
    parts.rows[0]["name"] = json!(
        parts
            .anchor
            .parent()
            .unwrap()
            .join("fixtures/session-process-part.ts")
    );
    parts.rows[0]["config"] = json!({"processOwner":true});
    let (mut builder, _requests, release) = session_typescript::setup();
    let (send, mut controls) = tokio::sync::mpsc::unbounded_channel();
    builder.require_feature(session_typescript::ControlledGate::feature(send));
    let mut config = config(&home, parts);
    config.unix_path = Some(home.join("server.sock"));
    let server = serve(builder, config).await.unwrap();
    let mut client = Client::new_version(&server, false, 3).await;
    select_model(&mut client).await;
    let process = available(&mut client, &server).await;
    let mut sessions = Vec::new();
    for _ in 0..2 {
        sessions.push(
            session_typescript::new_session(&mut client, json!(["ts_echo", "native_slow", "echo"]))
                .await,
        );
    }
    let (_, ctx, loader, registry) = controls.recv().await.unwrap();
    let declarations = registry.declarations();
    let retained = registry
        .adopt(&ctx, declarations.tools, declarations.sources)
        .unwrap()
        .adoption;
    assert_ok(
        &client
            .rpc(
                "session.submit",
                json!({"sessionId":sessions[0],"branchId":"main","text":"batch"}),
            )
            .await,
    );
    assert_ok(
        &client
            .rpc(
                "session.typescript.wait_fast",
                json!({"sessionId":sessions[0]}),
            )
            .await,
    );
    loader.restart("process-example").await.unwrap();
    let current = available(&mut client, &server).await;
    assert_ne!(current["generation"], process["generation"]);
    let retired_error = "tool provider generation is unloading; this call was not made. The tool is offered again once its provider is active; a later request uses the current provider.";
    assert_eq!(
        registry
            .run(
                dim_agent_capabilities::tool_registry::RunCall {
                    adoption: retained,
                    call: ToolCall {
                        id: "retained".into(),
                        name: "ts_echo".into(),
                        input: serde_json::from_value(json!({"text":"must not execute"})).unwrap(),
                    },
                    caller: ToolExecutionContext {
                        turn_id: "retained".into(),
                        request_id: "retained".into(),
                        branch_id: "main".into(),
                    },
                },
                dim_agent_capabilities::host::cancelled_on(&CancellationToken::new()),
            )
            .await
            .unwrap_err()
            .to_string(),
        retired_error,
    );
    let fresh = session_typescript::new_session(&mut client, json!(["ts_echo", "echo"])).await;
    session_typescript::submit(&mut client, &fresh, r#"tool:ts_echo {"text":"new owner"}"#).await;
    let fresh = server.agent().unwrap().get_session(&fresh).unwrap();
    let history = chain_events(&fresh, "main", ..).await.unwrap();
    let result = history
        .iter()
        .rev()
        .find_map(|event| match &event.kind {
            EventKind::ToolResult(batch) => batch.results.first(),
            _ => None,
        })
        .unwrap();
    assert_ne!(result.result.is_error, Some(true));
    let dim_agent_types::ToolContent::Text(content) = &result.result.content else {
        panic!("text result")
    };
    assert_eq!(
        serde_json::from_str::<Value>(content).unwrap()["processGeneration"],
        current["generation"]
    );
    release.notify_one();
    assert_ok(
        &client
            .rpc(
                "session.idle",
                json!({"sessionId":sessions[0],"branchId":"main"}),
            )
            .await,
    );
    let session = server.agent().unwrap().get_session(&sessions[0]).unwrap();
    assert!(chain_events(&session, "main", ..).await.unwrap().iter().any(|event| {
        matches!(&event.kind, EventKind::ToolResult(batch) if batch.results.iter().any(|result| {
            result.call_id == "slow"
                && result.result.content == dim_agent_types::ToolContent::Text("native slow completed".into())
                && result.result.is_error != Some(true)
        }))
    }), "the admitted native tool must finish across the optional owner's reload");
    session_typescript::submit(
        &mut client,
        &sessions[0],
        r#"tool:ts_echo {"text":"existing session"}"#,
    )
    .await;
    let history = chain_events(&session, "main", ..).await.unwrap();
    let result = history
        .iter()
        .rev()
        .find_map(|event| match &event.kind {
            EventKind::ToolResult(batch) => batch.results.first(),
            _ => None,
        })
        .unwrap();
    assert_ne!(result.result.is_error, Some(true), "{result:?}");
    let dim_agent_types::ToolContent::Text(content) = &result.result.content else {
        panic!("text result")
    };
    assert_eq!(
        serde_json::from_str::<Value>(content).unwrap()["processGeneration"],
        current["generation"]
    );
    for id in sessions {
        session_typescript::submit(
            &mut client,
            &id,
            r#"tool:echo {"text":"native survives owner reload"}"#,
        )
        .await;
        let session = server.agent().unwrap().get_session(&id).unwrap();
        assert!(chain_events(&session, "main", ..).await.unwrap().iter().any(|event| {
            matches!(&event.kind, EventKind::ToolResult(batch)
                if batch.results.iter().any(|result| {
                    result.result.content
                        == dim_agent_types::ToolContent::Text("native survives owner reload".into())
                        && result.result.is_error != Some(true)
                }))
        }));
    }
    server.shutdown();
    server.join().await.unwrap();
    std::fs::remove_dir_all(home).unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires DIM_TEST_NODE and DIM_TEST_JS_RUNTIME"]
async fn node_process_typescript_dependency_reload_settles_calls_and_keeps_failures_local() {
    async fn unavailable(client: &mut Client) {
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                let reply = client.rpc("example.status", json!({})).await;
                let code = &reply["error"]["data"]["appError"];
                if code == "service_unavailable" {
                    break;
                }
                assert_eq!(code, "service_reloading", "{reply}");
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
    }
    let home = home();
    let mut parts = parts();
    parts.rows[1]["config"] = json!({"failAfter":2});
    let (mut builder, _, _) = session_typescript::setup();
    let (send, mut controls) = tokio::sync::mpsc::unbounded_channel();
    builder.require_feature(session_typescript::ControlledGate::feature(send));
    let mut config = config(&home, parts);
    config.unix_path = Some(home.join("server.sock"));
    let server = serve(builder, config).await.unwrap();
    let mut client = Client::new_version(&server, false, 3).await;
    select_model(&mut client).await;
    let before = available(&mut client, &server).await;
    let created = client.rpc("session.create", create(json!([]))).await;
    assert_ok(&created);
    let (_, _, loader, _) = controls.recv().await.unwrap();
    let report = client.send("example.report", json!({})).await;
    started(&mut client, report).await;
    let drain = client.send("example.drain", json!({})).await;
    started(&mut client, drain).await;
    let disconnected = {
        let mut disconnected = Client::new_version(&server, false, 3).await;
        let call = disconnected.send("example.drain", json!({})).await;
        started(&mut disconnected, call).await;
        disconnected
    };
    drop(disconnected);
    let settings = loader
        .entries()
        .into_iter()
        .find(|entry| entry.options["name"] == "Settings")
        .expect("Settings row");
    loader.restart(&settings.id).await.unwrap();
    assert_eq!(
        client.response(report).await["error"]["data"]["appError"],
        "operation_interrupted"
    );
    let settled = client.response(drain).await;
    assert_ok(&settled);
    assert_eq!(settled["result"]["generation"], before["generation"]);
    assert_eq!(settled["result"]["alive"], true);
    unavailable(&mut client).await;
    assert!(matches!(loader.get("process-example").unwrap().status,
        rutis_loader::report::EntryStatus::Running(ref state) if state.state == rutis::host::FiberState::Failed));
    for plugin in ["Rpc", "Agents"] {
        tokio::time::timeout(Duration::from_secs(10), server.restart(plugin))
            .await
            .unwrap()
            .unwrap();
        client = Client::new_version(&server, false, 3).await;
        unavailable(&mut client).await;
    }
    server.shutdown();
    server.join().await.unwrap();
    std::fs::remove_dir_all(home).unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires DIM_TEST_NODE and DIM_TEST_JS_RUNTIME"]
async fn node_process_typescript_optional_pending_failed_unresolved_and_disabled_owners() {
    use rutis::host::FiberState;
    use rutis_loader::report::EntryStatus;
    for mode in ["pending", "failed", "unresolved", "disabled", "bad_methods"] {
        let home = home();
        let mut parts = parts();
        parts.rows[0]["name"] = json!(
            parts
                .anchor
                .parent()
                .unwrap()
                .join("fixtures/session-process-part.ts")
        );
        parts.rows[0]["config"] = json!({"processOwner":true});
        let row = &mut parts.rows[1];
        match mode {
            "pending" => row["inject"] = json!(["missingProcessDependency"]),
            "failed" => row["config"] = json!({"failAfter":1}),
            "unresolved" => row["provides"]["extra"] = json!({"read":"sync"}),
            "disabled" => row["disabled"] = json!(true),
            "bad_methods" => row["config"] = json!({"badMethods":true}),
            _ => unreachable!(),
        }
        let (mut builder, mut requests, _) = session_typescript::setup();
        let (send, mut controls) = tokio::sync::mpsc::unbounded_channel();
        builder.require_feature(session_typescript::ControlledGate::feature(send));
        let mut config = config(&home, parts);
        config.unix_path = Some(home.join("server.sock"));
        let server = serve(builder, config).await.unwrap();
        let mut client = Client::new_version(&server, false, 3).await;
        select_model(&mut client).await;
        assert_ok(&client.rpc("session.create", create(json!([]))).await);
        let (_, _, loader, _) = controls.recv().await.unwrap();
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                let settled = match loader.get("process-example").unwrap().status {
                    _ if mode == "pending" => true,
                    EntryStatus::Running(state) => {
                        matches!(mode, "failed" | "bad_methods")
                            && state.state == FiberState::Failed
                    }
                    EntryStatus::Unresolved(_) => mode == "unresolved",
                    EntryStatus::Disabled => mode == "disabled",
                    _ => false,
                };
                assert_eq!(
                    client.rpc("example.status", json!({})).await["error"]["data"]["appError"],
                    "unknown_method",
                    "{mode}"
                );
                if settled {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap_or_else(|_| {
            panic!(
                "{mode}: {:?}",
                loader.get("process-example").unwrap().status
            )
        });
        for plugin in ["Rpc", "Agents"] {
            server.restart(plugin).await.unwrap();
            client = Client::new_version(&server, false, 3).await;
            assert_eq!(
                client.rpc("example.status", json!({})).await["error"]["data"]["appError"],
                "unknown_method"
            );
        }
        let created = client
            .rpc("session.create", create(json!(["echo", "ts_echo"])))
            .await;
        assert_ok(&created);
        let session = &created["result"]["sessionId"];
        assert_ok(&client.rpc("session.submit", json!({"sessionId":session,"branchId":"main","text":"native remains available"})).await);
        assert_ok(
            &client
                .rpc(
                    "session.idle",
                    json!({"sessionId":session,"branchId":"main"}),
                )
                .await,
        );
        let tools = requests.recv().await.unwrap();
        assert!(tools.contains(&"echo".into()));
        assert!(!tools.contains(&"ts_echo".into()), "{mode}: {tools:?}");
        server.shutdown();
        server.join().await.unwrap();
        std::fs::remove_dir_all(home).unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires DIM_TEST_NODE and DIM_TEST_JS_RUNTIME"]
async fn node_process_typescript_held_apply_does_not_hold_native_startup() {
    let home = home();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut parts = parts();
    parts.rows[1]["config"] =
        json!({"holdApply":{"host":"127.0.0.1","port":listener.local_addr().unwrap().port()}});
    let (server, _, _) = tokio::time::timeout(
        Duration::from_secs(10),
        session_typescript::start(config(&home, parts)),
    )
    .await
    .unwrap();
    let (mut socket, _) = tokio::time::timeout(Duration::from_secs(10), listener.accept())
        .await
        .unwrap()
        .unwrap();
    let mut client = Client::new_version(&server, false, 3).await;
    select_model(&mut client).await;
    assert_eq!(
        client.rpc("example.status", json!({})).await["error"]["data"]["appError"],
        "unknown_method"
    );
    assert_ok(&client.rpc("session.create", create(json!(["echo"]))).await);
    socket.write_all(b"release").await.unwrap();
    assert_eq!(available(&mut client, &server).await["alive"], true);
    server.shutdown();
    server.join().await.unwrap();
    let mut byte = [0];
    assert_eq!(
        tokio::time::timeout(
            Duration::from_secs(10),
            tokio::io::AsyncReadExt::read(&mut socket, &mut byte)
        )
        .await
        .unwrap()
        .unwrap(),
        0
    );
    std::fs::remove_dir_all(home).unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires DIM_TEST_NODE and DIM_TEST_JS_RUNTIME"]
async fn node_reads_the_five_host_ports_through_the_product_owners() {
    use dim_agent_capabilities::{
        execution_settings::ExecutionSettings,
        host::cancelled_on,
        prompt_suggestion::PromptSuggestionSettings,
        provider_service::{ProviderService, ResolveRequest, SelectableRequest},
        toolchain::ToolchainSourceHost,
    };
    let home = home();
    let mut parts = session_typescript::fixture();
    parts.rows = vec![json!({
        "id":"host-port-reads",
        "name":parts.anchor.parent().unwrap().join("fixtures/host-port-reads.ts"),
        "provides":{}, "config":{}
    })];
    let (server, _, _) = session_typescript::start(config(&home, parts)).await;
    let mut client = Client::new_version(&server, false, 3).await;
    select_model(&mut client).await;
    let model = dim_agent_types::ModelId {
        provider_id: "018ec73f-0000-7000-8000-000000000007".into(),
        model_id: "fixture".into(),
    };
    let mut reply = files_available(&mut client, "hostports.read", json!({"model":model})).await;
    let cancel = CancellationToken::new();
    let models = server.service::<ProviderService>().unwrap();
    let selection: dim_agent_types::ModelSelection =
        serde_json::from_value(reply.as_object_mut().unwrap().remove("selection").unwrap())
            .unwrap();
    assert_eq!(
        selection,
        server
            .service::<ProviderService>()
            .unwrap()
            .resolve(ResolveRequest {
                explicit: Some(model),
                cwd: None,
                reasoning_effort: None,
            })
            .await
            .unwrap()
    );
    assert_eq!(
        reply,
        json!({
            "execution": server.service::<ExecutionSettings>().unwrap().read(cancelled_on(&cancel)).await.unwrap(),
            "toolchains": server.service::<ToolchainSourceHost>().unwrap().list(dim_agent_capabilities::Empty {}).unwrap(),
            "suggestions": server.service::<PromptSuggestionSettings>().unwrap().read(cancelled_on(&cancel)).await.unwrap(),
            "models": models.selectable(SelectableRequest {}).await.unwrap().models,
            "modalities": models.selectable(SelectableRequest {}).await.unwrap().modality
        })
    );
    drop(client);
    server.shutdown();
    server.join().await.unwrap();
    std::fs::remove_dir_all(home).unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires DIM_TEST_NODE and DIM_TEST_JS_RUNTIME"]
async fn node_session_files_reuses_native_storage_and_ownership() {
    use base64::{Engine, engine::general_purpose::STANDARD};
    use dim_agent_capabilities::host::{SessionFiles, StoredSessionFile};
    let home = std::fs::canonicalize("/tmp")
        .unwrap()
        .join(format!("dsf-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&home).unwrap();
    let source = home.join("source.bin");
    let bytes = vec![0x5a; 16 * 1024 * 1024];
    std::fs::write(&source, &bytes).unwrap();
    let output = home.join("output.txt");
    std::fs::write(&output, b"owned output").unwrap();
    let mut parts = session_typescript::fixture();
    parts.rows = vec![json!({
        "id":"session-files", "name":parts.anchor.parent().unwrap().join("fixtures/session-files.ts"),
        "provides":{}, "config":{}
    })];
    let (server, _, _) = session_typescript::start(config(&home, parts)).await;
    let mut client = Client::new_version(&server, false, 3).await;
    select_model(&mut client).await;
    let owner = client
        .rpc("session.create", json!({"cwd":home,"tools":[]}))
        .await;
    assert_ok(&owner);
    let owner = owner["result"]["sessionId"].as_str().unwrap();
    let other = client
        .rpc("session.create", json!({"cwd":home,"tools":[]}))
        .await;
    assert_ok(&other);
    let other = other["result"]["sessionId"].as_str().unwrap();
    let reply = files_available(
        &mut client,
        "sessionfilesprobe.exercise",
        json!({
            "sessionId":owner, "otherSessionId":other, "source":source, "output":output
        }),
    )
    .await;
    let put: StoredSessionFile = serde_json::from_value(reply["put"].clone()).unwrap();
    let imported: StoredSessionFile = serde_json::from_value(reply["imported"].clone()).unwrap();
    assert_eq!(std::fs::read(&put.path).unwrap(), b"wire text");
    assert_eq!(imported.bytes, bytes.len() as u64);
    assert_eq!(std::fs::read(&imported.path).unwrap(), bytes);
    let files = server.service::<SessionFiles>().unwrap();
    let chunk = files
        .0
        .read(
            owner.into(),
            imported.file_id.clone(),
            0,
            CancellationToken::new(),
        )
        .await
        .unwrap();
    assert_eq!(chunk, bytes[..64 * 1024]);
    assert_eq!(
        reply["first"],
        json!({"data":STANDARD.encode(chunk),"eof":false})
    );
    assert_eq!(reply["end"], json!({"data":"","eof":true}));
    assert_eq!(reply["size"], reply["imported"]["bytes"]);
    assert_eq!(reply["owned"], json!({"owned":true}));
    assert!(files.0.owns(owner.into(), output.clone()).await.unwrap());
    let native_paths = files.0.owned_paths(owner.into()).await.unwrap();
    assert_eq!(reply["paths"], json!({"paths":native_paths}));
    assert_eq!(reply["foreignError"], "not_found");
    let denied = files
        .0
        .read(other.into(), imported.file_id, 0, CancellationToken::new())
        .await
        .unwrap_err();
    assert_eq!(
        denied.code,
        dim_agent_capabilities::host::SessionFileErrorCode::NotFound
    );
    server.shutdown();
    server.join().await.unwrap();
    std::fs::remove_dir_all(home).unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires DIM_TEST_NODE and DIM_TEST_JS_RUNTIME"]
async fn node_timeline_store_observes_native_commits_without_blocking_other_sessions() {
    let home = std::env::temp_dir().join(format!("dim-timeline-store-{}", uuid::Uuid::new_v4()));
    let mut parts = session_typescript::fixture();
    parts.rows = vec![json!({
        "id":"timeline-store", "name":parts.anchor.parent().unwrap().join("fixtures/timeline-store.ts"),
        "provides":{}, "config":{},
    })];
    let database = home.join("timeline.sqlite");
    let mut options = config(&home, parts);
    options.target_home = None;
    options.database_path = Some(database.clone());
    let (server, _requests, _) = session_typescript::start(options).await;
    let mut client = Client::new_version(&server, false, 3).await;
    select_model(&mut client).await;
    let mut sessions = Vec::new();
    let mut agents = Vec::new();
    for mode in ["slow", "throw"] {
        let agent = client.rpc("agent.create", json!({})).await;
        assert_ok(&agent);
        let agent_id = agent["result"]["agentId"].clone();
        let mut params = create(json!([]));
        params["agentId"] = agent_id.clone();
        agents.push(agent_id);
        let created = client.rpc("session.create", params).await;
        assert_ok(&created);
        let id = created["result"]["sessionId"].as_str().unwrap().to_owned();
        files_available(
            &mut client,
            "session.timeline_store_fixture.subscribe",
            json!({"sessionId":id,"target":id,"mode":mode}),
        )
        .await;
        sessions.push(id);
    }
    let mut observed_sessions = Vec::new();
    for (index, id) in sessions.iter().enumerate() {
        assert_ok(
            &client
                .rpc(
                    "session.submit",
                    json!({"sessionId":id,"branchId":"main","text":format!("observer {index}")}),
                )
                .await,
        );
        assert_ok(
            &client
                .rpc("session.idle", json!({"sessionId":id,"branchId":"main"}))
                .await,
        );
        let native = server
            .service::<dim_app_server::storage::SessionStore>()
            .unwrap()
            .timeline_store();
        let key = dim_agent_runtime::TimelineKey {
            session_id: id.clone(),
            branch_id: "main".into(),
        };
        let completed_through = native.head(&key).await.unwrap();
        let observed = tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                let reply = client
                    .rpc(
                        "session.timeline_store_fixture.status",
                        json!({"sessionId":id}),
                    )
                    .await;
                assert_ok(&reply);
                let completions = reply["result"]["completions"].as_array().unwrap();
                if completions
                    .last()
                    .is_some_and(|item| item["through"] == completed_through)
                {
                    break completions.clone();
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert!(
            observed.iter().all(|item| item["failure"].is_null()),
            "{observed:?}"
        );
        observed_sessions.push(json!(observed));
        let through: Vec<_> = observed
            .iter()
            .map(|item| item["through"].as_u64().unwrap())
            .collect();
        assert!(
            through.windows(2).all(|pair| pair[0] < pair[1]),
            "{observed:?}"
        );
        for item in &observed {
            assert_eq!(
                item["batchId"],
                json!(["main", item["through"]]).to_string()
            );
        }
        let read = client
            .rpc(
                "session.timeline_store_fixture.read",
                json!({"sessionId":id,"target":id}),
            )
            .await;
        assert_ok(&read);
        let native = server
            .service::<dim_app_server::storage::SessionStore>()
            .unwrap()
            .timeline_store();
        let key = dim_agent_runtime::TimelineKey {
            session_id: id.clone(),
            branch_id: "main".into(),
        };
        let end = read["result"]["batchEnd"].as_u64().unwrap();
        let expected = dim_agent_runtime::testing::store_events(native.as_ref(), &key, 1..=end)
            .await
            .unwrap();
        assert_eq!(
            read["result"]["events"],
            serde_json::to_value(expected).unwrap()
        );
        let released = tokio::time::timeout(
            Duration::from_secs(5),
            client.rpc(
                "session.timeline_store_fixture.release",
                json!({"sessionId":id,"target":id}),
            ),
        )
        .await
        .expect("observers must not gate durable release");
        assert_ok(&released);
    }
    let first_after_second = client
        .rpc(
            "session.timeline_store_fixture.status",
            json!({"sessionId":sessions[0]}),
        )
        .await;
    assert_ok(&first_after_second);
    assert_eq!(
        first_after_second["result"]["completions"], observed_sessions[0],
        "Session A must not observe Session B commits"
    );
    for id in &sessions {
        let closed = tokio::time::timeout(
            Duration::from_secs(5),
            client.rpc(
                "session.timeline_store_fixture.close",
                json!({"sessionId":id}),
            ),
        )
        .await
        .expect("closing observation must not wait for the observer business promise");
        assert_ok(&closed);
        assert_ok(
            &client
                .rpc(
                    "session.timeline_store_fixture.unblock",
                    json!({"sessionId":id}),
                )
                .await,
        );
        let before = client
            .rpc(
                "session.timeline_store_fixture.status",
                json!({"sessionId":id}),
            )
            .await;
        assert_ok(&before);
        assert_ok(
            &client
                .rpc(
                    "session.submit",
                    json!({"sessionId":id,"branchId":"main","text":"after observer close"}),
                )
                .await,
        );
        assert_ok(
            &client
                .rpc("session.idle", json!({"sessionId":id,"branchId":"main"}))
                .await,
        );
        let after = client
            .rpc(
                "session.timeline_store_fixture.status",
                json!({"sessionId":id}),
            )
            .await;
        assert_ok(&after);
        assert_eq!(
            after["result"], before["result"],
            "closed observer received another completion"
        );
    }
    let mut subscriptions = Vec::new();
    for id in &sessions {
        let subscribed = client
            .rpc(
                "session.timeline_store_fixture.subscribe",
                json!({
                    "sessionId":id,"target":sessions[1],"mode":"normal"
                }),
            )
            .await;
        assert_ok(&subscribed);
        subscriptions.push(subscribed["result"]["subscriptionId"].clone());
    }
    for round in 0..2 {
        assert_ok(&client.rpc("session.submit", json!({
            "sessionId":sessions[1],"branchId":"main","text":format!("shared backend {round}")
        })).await);
        assert_ok(
            &client
                .rpc(
                    "session.idle",
                    json!({"sessionId":sessions[1],"branchId":"main"}),
                )
                .await,
        );
        let native = server
            .service::<dim_app_server::storage::SessionStore>()
            .unwrap()
            .timeline_store();
        let through = native
            .head(&dim_agent_runtime::TimelineKey {
                session_id: sessions[1].clone(),
                branch_id: "main".into(),
            })
            .await
            .unwrap();
        let mut shared = Vec::new();
        for index in round..2 {
            let observed = tokio::time::timeout(Duration::from_secs(10), async {
                loop {
                    let status = client
                        .rpc(
                            "session.timeline_store_fixture.status",
                            json!({"sessionId":sessions[index]}),
                        )
                        .await;
                    assert_ok(&status);
                    let completions: Vec<_> = status["result"]["completions"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .filter(|value| value["subscriptionId"] == subscriptions[index])
                        .cloned()
                        .collect();
                    if completions
                        .last()
                        .is_some_and(|value| value["through"] == through)
                    {
                        break completions;
                    }
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("shared backend notifications survive another Agent closing");
            shared.push(
                observed
                    .into_iter()
                    .map(|mut value| {
                        value.as_object_mut().unwrap().remove("subscriptionId");
                        value
                    })
                    .collect::<Vec<_>>(),
            );
        }
        if round == 0 {
            assert_eq!(
                shared[0], shared[1],
                "one backend must notify observers across Agents"
            );
            assert_ok(
                &client
                    .rpc("agent.close", json!({"agentId":agents[0]}))
                    .await,
            );
        }
    }
    let native = server
        .service::<dim_app_server::storage::SessionStore>()
        .unwrap()
        .timeline_store();
    let mut terminal_subscriptions = Vec::new();
    for failed in [true, false] {
        let id = if failed {
            "notice-failed"
        } else {
            "notice-panic"
        };
        native
            .create_session(id, &dim_agent_runtime::SessionConfig::default())
            .await
            .unwrap();
        let subscribed = client
            .rpc(
                "session.timeline_store_fixture.subscribe",
                json!({
                    "sessionId":sessions[1],"target":id,"mode":"normal"
                }),
            )
            .await;
        assert_ok(&subscribed);
        let subscription = subscribed["result"]["subscriptionId"].clone();
        terminal_subscriptions.push(subscription.clone());
        if failed {
            let connection = rusqlite::Connection::open(&database).unwrap();
            connection.execute_batch("CREATE TRIGGER fail_notice BEFORE INSERT ON timeline_events WHEN NEW.session_id = 'notice-failed' BEGIN SELECT RAISE(ABORT, 'injected notice failure'); END").unwrap();
        }
        let key = dim_agent_runtime::TimelineKey {
            session_id: id.into(),
            branch_id: "main".into(),
        };
        let record = dim_agent_runtime::StoredEvent {
            event: Arc::new(dim_agent_types::AgentEvent {
                id: uuid::Uuid::new_v4().to_string(),
                sequence: 1,
                create_at: 1,
                tags: None,
                parent_call_id: None,
                kind: dim_agent_types::EventKind::InputMessage(
                    dim_agent_types::InputMessageData::text("notice", None),
                ),
            }),
            trace: None,
            batch_end: 1,
        };
        let (published, publication) = tokio::sync::oneshot::channel();
        native
            .append(
                key.clone(),
                vec![record.clone()],
                Box::new(move |result| {
                    published.send(result).unwrap();
                    assert!(failed, "injected publication callback panic");
                }),
            )
            .unwrap();
        let result = tokio::time::timeout(Duration::from_secs(5), publication)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(result.is_err(), failed);
        if failed {
            assert!(
                native
                    .append(
                        key.clone(),
                        vec![record],
                        Box::new(|_| panic!("synchronous refusal must not publish"))
                    )
                    .is_err()
            );
        }
        native.release_session(id).await.unwrap();
        let observed = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let status = client
                    .rpc(
                        "session.timeline_store_fixture.status",
                        json!({"sessionId":sessions[1]}),
                    )
                    .await;
                assert_ok(&status);
                let completions: Vec<_> = status["result"]["completions"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .filter(|value| value["subscriptionId"] == subscription)
                    .cloned()
                    .collect();
                if !completions.is_empty() {
                    break completions;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("original publication must not suppress its storage completion");
        assert_eq!(observed.len(), 1, "a batch produces one completion");
        assert_eq!(observed[0]["through"], 1);
        if let Err(error) = result {
            assert_eq!(
                observed[0]["failure"],
                json!({"storage": error.to_string()})
            );
            assert_eq!(native.head(&key).await.unwrap(), 0);
        } else {
            assert!(observed[0]["failure"].is_null(), "{observed:?}");
            assert_eq!(native.head(&key).await.unwrap(), 1);
        }
        native.rollback_session(id).await.unwrap();
    }
    let terminal = client
        .rpc(
            "session.timeline_store_fixture.status",
            json!({"sessionId":sessions[1]}),
        )
        .await;
    assert_ok(&terminal);
    for subscription in terminal_subscriptions {
        assert_eq!(
            terminal["result"]["completions"]
                .as_array()
                .unwrap()
                .iter()
                .filter(|value| value["subscriptionId"] == subscription)
                .count(),
            1,
            "the later committed batch fences observation of the earlier synchronous refusal"
        );
    }
    server.shutdown();
    server.join().await.unwrap();
    std::fs::remove_dir_all(home).unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires DIM_TEST_NODE and DIM_TEST_JS_RUNTIME"]
async fn node_mcp_registration_uses_the_native_content_owner() {
    use dim_app_server::mcp::{McpFaceError, McpPluginRequest, McpService};
    let home = home();
    let mut parts = session_typescript::fixture();
    parts.rows = vec![json!({
        "id":"mcp-service", "name":parts.anchor.parent().unwrap().join("fixtures/mcp-service.ts"),
        "provides":{}, "config":{}
    })];
    let (server, _, _) = session_typescript::start(config(&home, parts)).await;
    let mut client = Client::new_version(&server, false, 3).await;
    assert_eq!(
        files_available(&mut client, "mcpprobe.read", json!({})).await,
        json!({"plugins":[], "refusal":null})
    );
    let mcp = server.service::<McpService>().unwrap();
    let mcp_face = server.host_dispatch("mcpService").unwrap();
    for method in ["resolved", "server", "catalog", "editable"] {
        assert!(
            mcp_face
                .invoke(
                    method,
                    rutis_bridge::session::Value::List(vec![json!({}).into()]),
                )
                .is_err()
        );
    }
    let malformed = mcp_face
        .invoke(
            "refusal",
            rutis_bridge::session::Value::List(vec![json!({"extra":true}).into()]),
        )
        .unwrap_err();
    assert!(malformed.to_string().contains("plugin"), "{malformed}");
    let document = json!({"mcpServers":{"fixture":{"command":"fixture-command"}}});
    let registered = client
        .rpc(
            "mcpprobe.register",
            json!({"dir":home, "document":document}),
        )
        .await;
    assert_ok(&registered);
    assert_eq!(
        registered["result"]["plugins"],
        json!(mcp.plugins().await.unwrap())
    );
    let refused = client
        .rpc(
            "mcpprobe.register",
            json!({"dir":home, "document":{"mcpServers":{"fixture":{"command":"fixture-command","cwd":"../outside"}}}}),
        )
        .await;
    assert_eq!(
        refused["error"]["data"]["appError"], "mcp_invalid_config",
        "{refused}"
    );
    assert!(
        refused["error"]["message"]
            .as_str()
            .is_some_and(|message| message.contains("MCP plugin cwd")),
        "{refused}"
    );
    let read = files_available(&mut client, "mcpprobe.read", json!({})).await;
    assert_eq!(
        read,
        json!({"plugins":[], "refusal":mcp.refusal(McpPluginRequest { plugin: "foreign-kit".into() })})
    );
    assert!(
        mcp.refusal(McpPluginRequest {
            plugin: "foreign-kit".into()
        })
        .is_some()
    );
    mcp.register(dim_app_server::mcp::RegisterMcpPlugin {
        plugin: "foreign-kit".into(),
        dir: home.to_string_lossy().into_owned(),
        document,
    })
    .await
    .unwrap();
    assert_eq!(
        files_available(&mut client, "mcpprobe.read", json!({})).await,
        json!({"plugins":["foreign-kit"], "refusal":null})
    );
    server.restart("Mcp").await.unwrap();
    assert_eq!(
        files_available(&mut client, "mcpprobe.read", json!({})).await,
        json!({"plugins":["foreign-kit"], "refusal":null})
    );
    assert!(matches!(
        mcp.plugins().await,
        Err(McpFaceError::ServiceReloading)
    ));
    let retired_wire = mcp_face
        .invoke("plugins", rutis_bridge::session::Value::List(vec![]))
        .unwrap_err();
    assert_eq!(retired_wire.code(), Some("unavailable"), "{retired_wire}");
    let mcp = server.service::<McpService>().unwrap();
    assert_ok(&client.rpc("mcpprobe.withdraw", json!({})).await);
    assert!(mcp.plugins().await.unwrap().is_empty());
    drop(client);
    server.shutdown();
    server.join().await.unwrap();
    std::fs::remove_dir_all(home).unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires DIM_TEST_NODE and DIM_TEST_JS_RUNTIME"]
async fn node_skills_registration_uses_the_native_catalog_owner() {
    use dim_agent_capabilities::skills::{PluginRoot, SkillRoot, SkillsCatalog, SkillsFaceError};
    let home = home();
    let package = home.join("foreign-kit");
    let root = package.join("skills");
    std::fs::create_dir_all(root.join("valid")).unwrap();
    let root = root.canonicalize().unwrap();
    #[cfg(target_os = "linux")]
    let invalid = {
        use std::os::unix::ffi::OsStringExt;
        root.join(std::ffi::OsString::from_vec(b"invalid-\xff".to_vec()))
    };
    #[cfg(not(target_os = "linux"))]
    let invalid = root.join("invalid-診断");
    std::fs::create_dir_all(&invalid).unwrap();
    std::fs::write(
        root.join("valid/SKILL.md"),
        "---\nname: valid\ndescription: fixture\n---\nValid body",
    )
    .unwrap();
    std::fs::write(invalid.join("SKILL.md"), "---\nname: [\n---\nInvalid body").unwrap();
    std::fs::write(
        package.join("dim-plugin.json"),
        json!({"name":"foreign-kit","skills":"skills"}).to_string(),
    )
    .unwrap();
    let mut parts = session_typescript::fixture();
    parts.rows = vec![json!({
        "id":"skills-catalog", "name":parts.anchor.parent().unwrap().join("fixtures/skills-catalog.ts"),
        "provides":{}, "config":{}
    })];
    let mut configuration = config(&home, parts);
    configuration.platform_home = Some(home.join("user"));
    let (server, _, _) = session_typescript::start(configuration.clone()).await;
    let mut client = Client::new_version(&server, false, 3).await;
    assert_eq!(
        files_available(&mut client, "skillprobe.read", json!({})).await,
        json!({"plugins":[],"issues":[]})
    );
    let catalog = server.service::<SkillsCatalog>().unwrap();
    let catalog_face = server.host_dispatch("skillsCatalog").unwrap();
    for method in ["query", "install", "preview", "refresh"] {
        assert!(
            catalog_face
                .invoke(
                    method,
                    rutis_bridge::session::Value::List(vec![json!({}).into()]),
                )
                .is_err()
        );
    }
    let registered = client
        .rpc("skillprobe.register", json!({"root":root}))
        .await;
    assert_ok(&registered);
    let issues = catalog
        .issues(PluginRoot {
            plugin: "foreign-kit".into(),
        })
        .await
        .unwrap();
    assert_eq!(issues.len(), 1);
    assert_eq!(registered["result"], json!(issues));
    assert_eq!(registered["result"][0]["kind"], "invalidManifest");
    assert_eq!(
        registered["result"][0]["path"],
        invalid.join("SKILL.md").display().to_string()
    );
    assert_eq!(
        files_available(&mut client, "skillprobe.read", json!({})).await,
        json!({"plugins":catalog.plugins().await.unwrap(),"issues":issues})
    );
    catalog
        .withdraw(PluginRoot {
            plugin: "foreign-kit".into(),
        })
        .await
        .unwrap();
    assert_eq!(
        files_available(&mut client, "skillprobe.read", json!({})).await,
        json!({"plugins":[],"issues":[]})
    );
    catalog
        .register(SkillRoot {
            plugin: "foreign-kit".into(),
            root: root.display().to_string(),
        })
        .await
        .unwrap();
    assert_eq!(
        files_available(&mut client, "skillprobe.instructions", json!({})).await,
        json!(catalog.instructions().await)
    );
    let prompts_read = client
        .rpc("settings.read", json!({"source":"prompts","scope":"user"}))
        .await;
    assert_ok(&prompts_read);
    assert_ok(
        &client
            .rpc(
                "settings.update",
                json!({
                    "source":"prompts", "scope":"user",
                    "expectedRevision":prompts_read["result"]["revision"],
                    "document":{"skills":"NODE-SKILLS-OVERRIDE"}
                }),
            )
            .await,
    );
    assert_eq!(
        catalog.instructions().await.as_deref(),
        Some("NODE-SKILLS-OVERRIDE")
    );
    assert_eq!(
        files_available(&mut client, "skillprobe.instructions", json!({})).await,
        json!("NODE-SKILLS-OVERRIDE")
    );
    assert_ok(
        &client
            .rpc("plugin.install", json!({"source":{"path":package}}))
            .await,
    );
    drop(client);
    server.shutdown();
    server.join().await.unwrap();
    let (server, _, _) = session_typescript::start(configuration).await;
    let mut client = Client::new_version(&server, false, 3).await;
    assert_eq!(
        files_available(&mut client, "skillprobe.read", json!({})).await,
        json!({"plugins":["foreign-kit"],"issues":issues})
    );
    assert!(matches!(
        catalog.plugins().await,
        Err(SkillsFaceError::Closed)
    ));
    let retired_wire = catalog_face
        .invoke("plugins", rutis_bridge::session::Value::List(vec![]))
        .unwrap_err();
    assert_eq!(retired_wire.code(), Some("unavailable"), "{retired_wire}");
    assert_ok(&client.rpc("skillprobe.withdraw", json!({})).await);
    assert!(
        server
            .service::<SkillsCatalog>()
            .unwrap()
            .plugins()
            .await
            .unwrap()
            .is_empty()
    );
    drop(client);
    server.shutdown();
    server.join().await.unwrap();
    std::fs::remove_dir_all(home).unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires DIM_TEST_NODE and DIM_TEST_JS_RUNTIME"]
async fn node_reads_prompt_overrides_from_the_same_owner_as_native_consumers() {
    use dim_agent_capabilities::{host::cancelled_on, prompt_settings::PromptSettings};
    let home = home();
    let mut parts = session_typescript::fixture();
    parts.rows = vec![json!({
        "id":"prompt-settings",
        "name":parts.anchor.parent().unwrap().join("fixtures/prompt-settings.ts"),
        "provides":{}, "config":{}
    })];
    let (server, _, _) = session_typescript::start(config(&home, parts)).await;
    let mut client = Client::new_version(&server, false, 3).await;
    assert_eq!(
        files_available(&mut client, "promptsettingsprobe.read", json!({})).await,
        json!({"base":{"text":null},"skills":{"text":null},"summary":{"text":null}})
    );
    for document in [json!({"base":"B","skills":"K","summary":"S"}), json!({})] {
        let current = client
            .rpc("settings.read", json!({"source":"prompts","scope":"user"}))
            .await;
        assert_ok(&current);
        assert_ok(
            &client
                .rpc(
                    "settings.update",
                    json!({
                        "source":"prompts", "scope":"user",
                        "expectedRevision":current["result"]["revision"], "document":document
                    }),
                )
                .await,
        );
        let read = files_available(&mut client, "promptsettingsprobe.read", json!({})).await;
        let prompts = server.service::<PromptSettings>().unwrap();
        let cancel = CancellationToken::new();
        assert_eq!(
            read,
            json!({
                "base": prompts.base(cancelled_on(&cancel)).await.unwrap(),
                "skills": prompts.skills(cancelled_on(&cancel)).await.unwrap(),
                "summary": prompts.summary(cancelled_on(&cancel)).await.unwrap()
            })
        );
        assert_eq!(
            read,
            json!({
                "base": { "text": document["base"] },
                "skills": { "text": document["skills"] },
                "summary": { "text": document["summary"] }
            })
        );
    }
    drop(client);
    server.shutdown();
    server.join().await.unwrap();
    std::fs::remove_dir_all(home).unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires DIM_TEST_NODE and DIM_TEST_JS_RUNTIME"]
async fn node_hooks_registration_uses_the_native_content_owner() {
    use dim_app_server::hooks_settings::{HooksPluginRequest as HooksPlugin, HooksService};

    fn hooks_plugin(name: &str) -> HooksPlugin {
        HooksPlugin {
            plugin: name.into(),
        }
    }
    let home = home();
    let mut parts = session_typescript::fixture();
    parts.rows = vec![json!({
        "id":"hooks-service", "name":parts.anchor.parent().unwrap().join("fixtures/hooks-service.ts"),
        "provides":{}, "config":{}
    })];
    let (server, _, _) = session_typescript::start(config(&home, parts)).await;
    let mut client = Client::new_version(&server, false, 3).await;
    assert_eq!(
        files_available(&mut client, "hooksprobe.read", json!({})).await,
        json!({"plugins":[], "refusal":null})
    );
    let hooks = server.service::<HooksService>().unwrap();
    let document =
        json!({"hooks":{"Stop":[{"hooks":[{"type":"command", "command":"fixture-guard"}]}]}});
    let registered = client
        .rpc(
            "hooksprobe.register",
            json!({"dir":home, "document":document}),
        )
        .await;
    assert_ok(&registered);
    assert_eq!(
        registered["result"]["plugins"],
        json!(hooks.plugins().await.unwrap())
    );
    let catalog = client.rpc("hooks.catalog", json!({})).await;
    assert_ok(&catalog);
    assert!(
        catalog["result"]["hooks"]
            .as_array()
            .unwrap()
            .iter()
            .any(
                |hook| hook["source"] == "plugin:foreign-kit" && hook["command"] == "fixture-guard"
            )
    );
    let refused = client
        .rpc(
            "hooksprobe.register",
            json!({"dir":home, "document":{"hooks":[]}}),
        )
        .await;
    assert_eq!(
        refused["error"]["data"]["appError"], "invalid_document",
        "{refused}"
    );
    let read = files_available(&mut client, "hooksprobe.read", json!({})).await;
    assert_eq!(
        read,
        json!({"plugins":[], "refusal":hooks.refusal(hooks_plugin("foreign-kit"))})
    );
    assert!(hooks.refusal(hooks_plugin("foreign-kit")).is_some());
    hooks
        .register(dim_app_server::hooks_settings::RegisterHooksPlugin {
            plugin: "foreign-kit".into(),
            dir: home.to_string_lossy().into_owned(),
            document,
        })
        .await
        .unwrap();
    assert_eq!(
        files_available(&mut client, "hooksprobe.read", json!({})).await,
        json!({"plugins":["foreign-kit"], "refusal":null})
    );
    let with_sources = files_available(&mut client, "hooksprobe.read", json!({"cwd": home})).await;
    assert_eq!(
        with_sources["sources"],
        serde_json::to_value(
            hooks
                .sources(dim_app_server::hooks_settings::HookSourcesRequest {
                    cwd: home.to_string_lossy().into_owned(),
                })
                .await
                .unwrap()
        )
        .unwrap(),
        "hooksService.sources matches across the Node bridge"
    );
    assert_ok(&client.rpc("hooksprobe.withdraw", json!({})).await);
    assert!(hooks.plugins().await.unwrap().is_empty());
    drop(client);
    server.shutdown();
    server.join().await.unwrap();
    std::fs::remove_dir_all(home).unwrap();
}

use dim_agent_capabilities::host::ModalityConnection;
use dim_agent_types::{ModelId, ModelProtocol};
use dim_modality::{
    AdapterError, AdapterFuture, AdapterOperation, AdapterOutput, Job, ModalityAdapter,
    ModalityAdapterService, ProgressSink, RealtimeEvent, RealtimeFrame, RealtimeOpened,
    RemoteCancel, Submitted,
};
use rutis::Ctx;

const MODALITY_PROVIDER: &str = "018ec73f-0000-7000-8000-0000000000dd";

struct BudgetAdapter;

impl ModalityAdapter for BudgetAdapter {
    fn available(&self) -> bool {
        true
    }
    fn categories(&self) -> Vec<String> {
        vec!["image".to_owned()]
    }
    fn operations(
        &self,
        _model: &ModelId,
        _protocol: Option<ModelProtocol>,
    ) -> Vec<AdapterOperation> {
        vec![AdapterOperation {
            params_schema: json!({}),
            category: "image".to_owned(),
            operation: "generate".to_owned(),
        }]
    }
    fn submit(
        &self,
        _job: Job,
        _connection: ModalityConnection,
        _cancel: CancellationToken,
    ) -> AdapterFuture<'_, Submitted> {
        Box::pin(async {
            Ok(Submitted {
                remote_handle: None,
            })
        })
    }
    fn wait(
        &self,
        _task_id: &str,
        _handle: Option<&str>,
        _connection: ModalityConnection,
        _progress: ProgressSink,
        _cancel: CancellationToken,
    ) -> AdapterFuture<'_, AdapterOutput> {
        Box::pin(async { Ok(AdapterOutput::default()) })
    }
    fn cancel_remote(
        &self,
        _handle: &str,
        _connection: ModalityConnection,
    ) -> AdapterFuture<'_, RemoteCancel> {
        Box::pin(async { Ok(RemoteCancel::Unsupported) })
    }
    fn realtime_open(
        &self,
        _connection: ModalityConnection,
        _params: Value,
        _events: tokio::sync::mpsc::Sender<RealtimeEvent>,
        _cancel: CancellationToken,
    ) -> AdapterFuture<'_, RealtimeOpened> {
        Box::pin(async {
            Err(AdapterError::unavailable(
                "this fixture serves no realtime session",
            ))
        })
    }
    fn realtime_send(
        &self,
        _channel_id: &str,
        _frame: RealtimeFrame,
        _cancel: CancellationToken,
    ) -> AdapterFuture<'_, ()> {
        Box::pin(async { Ok(()) })
    }
    fn realtime_close(&self, _channel_id: &str) -> AdapterFuture<'_, ()> {
        Box::pin(async { Ok(()) })
    }
}

struct BudgetAdapterPlugin;

impl Plugin for BudgetAdapterPlugin {
    type Deps = ();
    fn name(&self) -> &str {
        "ModalityBudgetAdapterFixture"
    }
    async fn apply(&self, ctx: &Ctx, (): ()) -> rutis::Result {
        std::mem::forget(ctx.provide(ModalityAdapterService(Arc::new(BudgetAdapter)))?);
        Ok(())
    }
}

fn budget_dirs(home: &std::path::Path) -> usize {
    std::fs::read_dir(home.join("modality/tasks"))
        .map(|entries| entries.count())
        .unwrap_or(0)
}

fn budget_digest(path: &std::path::Path) -> (u64, String) {
    use std::io::Read as _;
    let mut file = std::fs::File::open(path).unwrap();
    let digest = dim_modality::task::Digest::default();
    let mut buffer = vec![0u8; 64 * 1024];
    loop {
        let count = file.read(&mut buffer).unwrap();
        if count == 0 {
            break;
        }
        digest.update(&buffer[..count]);
    }
    (digest.bytes(), digest.sha256())
}

fn zeros_digest(bytes: u64) -> String {
    let digest = dim_modality::task::Digest::default();
    let zeros = vec![0u8; 64 * 1024];
    let mut left = bytes;
    while left > 0 {
        let take = left.min(zeros.len() as u64) as usize;
        digest.update(&zeros[..take]);
        left -= take as u64;
    }
    digest.sha256()
}

const MODALITY_FIXTURE_TIMEOUT: Duration = Duration::from_secs(300);

async fn modality_fixture(client: &mut Client, server: &RunningServer, params: Value) -> Value {
    tokio::time::timeout(MODALITY_FIXTURE_TIMEOUT, async {
        loop {
            let id = client.send("modalityfixture.submit", params.clone()).await;
            let reply = client
                .response_with_timeout(id, MODALITY_FIXTURE_TIMEOUT)
                .await;
            if let Some(result) = reply.get("result") {
                return result.clone();
            }
            assert!(session_typescript::waiting(&reply), "{reply}");
            let failed: Vec<_> = server
                .diagnostics()
                .plugins
                .into_iter()
                .filter(|plugin| plugin.error.is_some())
                .collect();
            assert!(failed.is_empty(), "{failed:?}");
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("{}", server.diagnostics()))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires DIM_TEST_NODE and DIM_TEST_JS_RUNTIME"]
async fn node_modality_submits_share_the_one_submission_budget() {
    let home = PathBuf::from(env!("CARGO_TARGET_TMPDIR"))
        .join(format!("dm-ts-modality-budget-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&home).unwrap();
    let mut parts = session_typescript::fixture();
    parts.rows = vec![json!({
        "id": "modality-submit",
        "name": parts.anchor.parent().unwrap().join("fixtures/modality-submit.ts"),
        "provides": {},
        "config": {"providerId": MODALITY_PROVIDER, "modelId": "alpha"},
    })];
    let (server, _, _) = session_typescript::start_with(config(&home, parts), |builder| {
        dim_modality::install(builder);
        builder.plugin(|_| Ok(Box::new(BudgetAdapterPlugin)));
    })
    .await;
    let mut client = Client::new_version(&server, false, 3).await;
    assert_ok(
        &client
            .rpc(
                "provider.create",
                json!({
                    "providerId": MODALITY_PROVIDER,
                    "displayName": "Modality fixture",
                    "connection": {"driverKind": "openai-compatible", "baseUrl": "http://127.0.0.1:1/v1", "auth": {"type": "anonymous"}},
                    "models": [{
                        "modelId": "alpha",
                        "displayName": "alpha",
                        "status": "active",
                        "capabilities": dim_agent_types::CatalogCapabilities::with_limits(128_000, 16_384),
                        "metadata": {"raw": {"modalityCapabilities": ["image.generate"]}}
                    }],
                    "enabled": true
                }),
            )
            .await,
    );

    let accepted = 8 * 1024 * 1024 + 1u64;
    let submitted = modality_fixture(&mut client, &server, json!({"bytes": accepted})).await;
    assert_eq!(submitted["ok"], true, "{submitted}");
    let record = &submitted["task"];
    assert_eq!(record["state"], "succeeded", "{record}");
    assert_eq!(record["params"]["files"][0]["bytes"], accepted);
    assert_eq!(
        record["params"]["files"][0]["sha256"],
        zeros_digest(accepted)
    );
    let stored = home.join(format!(
        "modality/tasks/{}/input/in.png",
        record["task_id"].as_str().unwrap()
    ));
    assert_eq!(budget_digest(&stored).0, accepted);

    let budget = 100 * 1024 * 1024u64;
    let submitted = modality_fixture(&mut client, &server, json!({"bytes": budget})).await;
    assert_eq!(submitted["ok"], true, "{submitted}");
    let record = &submitted["task"];
    assert_eq!(record["state"], "succeeded", "{record}");
    assert_eq!(record["params"]["files"][0]["bytes"], budget);
    assert_eq!(record["params"]["files"][0]["sha256"], zeros_digest(budget));
    let stored = home.join(format!(
        "modality/tasks/{}/input/in.png",
        record["task_id"].as_str().unwrap()
    ));
    let expected = zeros_digest(budget);
    assert_eq!(budget_digest(&stored), (budget, expected));

    let before = budget_dirs(&home);
    for request in [
        json!({"bytes": budget + 1}),
        json!({"invalid": "head"}),
        json!({"invalid": "middle"}),
    ] {
        let refused = modality_fixture(&mut client, &server, request).await;
        assert_eq!(refused["ok"], false, "{refused}");
        assert_eq!(refused["code"], "invalid_input", "{refused}");
        assert_eq!(
            budget_dirs(&home),
            before,
            "a failed import leaves no task directory"
        );
    }

    server.shutdown();
    server.join().await.unwrap();
    std::fs::remove_dir_all(home).unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires DIM_TEST_NODE and DIM_TEST_JS_RUNTIME"]
async fn node_process_activity_keep_holds_admission_and_settles_on_error_and_unload() {
    let home = home();
    let mut parts = session_typescript::fixture();
    parts.rows = vec![json!({
        "id": "process-activity",
        "name": parts.anchor.parent().unwrap().join("fixtures/process-activity.ts"),
        "provides": {},
        "config": {},
    })];
    let (server, _requests, _) = session_typescript::start(config(&home, parts)).await;
    let mut client = Client::new_version(&server, false, 3).await;
    let introspect = files_available(&mut client, "activityprobe.introspect", json!({})).await;
    assert_eq!(introspect["activated"], true, "{introspect}");
    assert_eq!(introspect["holdsMethod"], true, "{introspect}");
    assert_eq!(introspect["listed"], true, "{introspect}");

    let value = client.rpc("activityprobe.value", json!({})).await;
    assert_eq!(value["result"]["kept"], json!({"kept": 42}), "{value}");
    assert!(
        value["result"]["during"].as_u64().unwrap_or(0) >= 1,
        "{value}"
    );
    let activity = server.service::<dim_app_server::ProcessActivity>().unwrap();
    assert_eq!(activity.holds(), 0);

    let void_reply = client.rpc("activityprobe.void", json!({})).await;
    assert_eq!(void_reply["result"]["kept"], json!(null), "{void_reply}");
    assert_eq!(activity.holds(), 0);

    let failed = client.rpc("activityprobe.fail", json!({})).await;
    assert_eq!(failed["result"]["failed"], true, "{failed}");
    assert_eq!(failed["result"]["code"], "work_failed", "{failed}");
    assert_eq!(failed["result"]["causeCode"], "boom", "{failed}");
    assert_eq!(activity.holds(), 0);

    let started = client.rpc("activityprobe.hold_start", json!({})).await;
    assert_eq!(started["result"]["entered"], true, "{started}");
    assert_eq!(activity.holds(), 1);
    let busy = client.rpc("daemon.shutdown", json!({"ifIdle": true})).await;
    assert_eq!(busy["error"]["data"]["appError"], "daemon_busy", "{busy}");
    let released = client.rpc("activityprobe.hold_release", json!({})).await;
    assert_eq!(released["result"]["settled"], true, "{released}");
    assert_eq!(activity.holds(), 0);

    let hung = client.rpc("activityprobe.hold_hang", json!({})).await;
    assert_eq!(hung["result"]["entered"], true, "{hung}");
    assert_eq!(activity.holds(), 1);
    server
        .service::<rutis_loader::Loader>()
        .unwrap()
        .restart("process-activity")
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        while activity.holds() > 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("restarting the TypeScript row releases its hanging keep");

    assert_ok(&client.rpc("daemon.shutdown", json!({"ifIdle": true})).await);
    assert_eq!(server.join().await.unwrap(), ShutdownReason::Graceful);
    let _ = std::fs::remove_dir_all(home);
}
