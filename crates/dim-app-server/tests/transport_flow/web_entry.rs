use super::*;
use dim_agent_capabilities::methods::{Interruption, MethodCall, MethodDecl};
use dim_app_server::methods::ManagementMethods;
use rutis::host::{BoxFuture, DynPlugin, Effect, Key, TypeKey};
use tokio::io::AsyncReadExt;
use tokio_tungstenite::tungstenite::{client::IntoClientRequest, http::HeaderValue};

const SCHEDULE_METHODS: &[&str] = &[
    "schedule.list",
    "schedule.save",
    "schedule.delete",
    "schedule.set_enabled",
    "schedule.run_now",
    "schedule.history",
];

struct ScheduleMethods(Key<ManagementMethods>);
impl DynPlugin for ScheduleMethods {
    fn name(&self) -> &str {
        "schedule-entry-fixture"
    }
    fn injects(&self) -> Vec<TypeKey> {
        vec![self.0.erase()]
    }
    fn apply<'a>(&'a self, ctx: &'a rutis::Ctx) -> BoxFuture<'a, rutis::Result<Effect>> {
        Box::pin(async move {
            ctx.require_at(&self.0)?.register(
                ctx,
                "schedule",
                SCHEDULE_METHODS
                    .iter()
                    .copied()
                    .chain(["schedule.unreviewed"])
                    .map(|method| MethodDecl::new(method, false, Interruption::Report))
                    .collect(),
                Arc::new(|MethodCall { method, params, .. }, _, _| {
                    Box::pin(async move { Ok(json!({"method":method,"params":params})) })
                }),
            )?;
            Ok(Effect::Done)
        })
    }
}

/// One HTTP/1.1 exchange on a fresh connection: status, head, body.
pub(super) async fn http(address: &str, request: String) -> (u16, String, String) {
    let mut stream = TcpStream::connect(address).await.unwrap();
    stream.write_all(request.as_bytes()).await.unwrap();
    let mut bytes = Vec::new();
    stream.read_to_end(&mut bytes).await.unwrap();
    let text = String::from_utf8_lossy_owned(bytes);
    let (head, body) = text.split_once("\r\n\r\n").unwrap();
    let status = head.split(' ').nth(1).unwrap().parse().unwrap();
    (status, head.to_owned(), body.to_owned())
}
fn get(address: &str, path: &str) -> String {
    format!("GET {path} HTTP/1.1\r\nHost: {address}\r\nConnection: close\r\n\r\n")
}

pub(super) fn post(address: &str, path: &str, origin: &str, body: &str) -> String {
    format!(
        "POST {path} HTTP/1.1\r\nHost: {address}\r\nOrigin: {origin}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    )
}
async fn web_socket(
    address: &str,
    cookie: Option<&str>,
) -> Result<WebSocketStream<MaybeTlsStream<TcpStream>>, u16> {
    let mut request = format!("ws://{address}/ws").into_client_request().unwrap();
    request.headers_mut().insert(
        "Origin",
        HeaderValue::from_str(&format!("http://{address}")).unwrap(),
    );
    if let Some(cookie) = cookie {
        request
            .headers_mut()
            .insert("Cookie", HeaderValue::from_str(cookie).unwrap());
    }
    match tokio_tungstenite::connect_async(request).await {
        Ok((stream, _)) => Ok(stream),
        Err(tokio_tungstenite::tungstenite::Error::Http(response)) => {
            Err(response.status().as_u16())
        }
        Err(error) => panic!("{error}"),
    }
}
pub(super) async fn web_client(address: &str, cookie: &str) -> Client {
    let mut client = Client {
        transport: Transport::Ws(Box::new(web_socket(address, Some(cookie)).await.unwrap())),
        id: 0,
        notices: vec![],
        instance: Value::Null,
        features: Value::Null,
    };
    let hello = client
        .rpc("hello", json!({"protocolVersion":4,"clientKind":"web"}))
        .await;
    client.features = hello["result"]["features"].clone();
    client
}

/// A frontend directory as `scripts/stage-web.mjs` lays it out.
pub(super) fn frontend_fixture() -> std::path::PathBuf {
    let assets = std::env::temp_dir().join(format!("dim-web-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(assets.join("assets")).unwrap();
    std::fs::write(
        assets.join("index.html"),
        "<!doctype html><title>Dim</title>",
    )
    .unwrap();
    std::fs::write(assets.join("assets/app-1.js"), "export {}").unwrap();
    std::fs::write(
        assets.join("dimcode-web.json"),
        r#"{"version":"0.0.1","protocolVersion":4,"sourceCommit":"x"}"#,
    )
    .unwrap();
    assets
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn web_entry_serves_the_frontend_to_local_callers_only() {
    let assets = frontend_fixture();
    let server = launch(
        Arc::new(MockTools),
        ServerConfig {
            web_assets: Some(assets.clone()),
            ..Default::default()
        },
    )
    .await;
    let mut local = Client::new_version(&server, false, 3).await;
    assert!(
        local
            .features
            .as_array()
            .unwrap()
            .contains(&json!("web.open"))
    );
    let mut bare = Client::new_version(&server, true, 3).await;
    assert_eq!(
        bare.rpc("web.open", json!({})).await["error"]["data"]["appError"],
        "local_transport_required"
    );
    let mut old = Client::new_version(&server, false, 2).await;
    assert_eq!(
        old.rpc("web.status", json!({})).await["error"]["data"]["appError"],
        "unknown_method"
    );

    let opened = local.rpc("web.open", json!({"port":0})).await;
    let address = opened["result"]["address"].as_str().unwrap().to_owned();
    let (status, head, body) = http(&address, get(&address, "/assets/app-1.js")).await;
    assert_eq!(status, 200);
    assert!(head.to_ascii_lowercase().contains("immutable"), "{head}");
    assert_eq!(body, "export {}");
    let (status, head, body) = http(&address, get(&address, "/chat/new")).await;
    assert_eq!(status, 200);
    assert!(!head.to_ascii_lowercase().contains("content-encoding"));
    assert!(body.starts_with("<!doctype html>"), "{body}");

    let mut second = Client::new_version(&server, false, 3).await;
    assert_eq!(second.rpc("web.open", json!({})).await, opened);
    drop(local);
    let mut observer = Client::new_version(&server, false, 3).await;
    assert_eq!(
        observer.rpc("web.status", json!({})).await["result"]["open"],
        true
    );
    drop(second);
    tokio::time::timeout(Duration::from_secs(5), async {
        while observer.rpc("web.status", json!({})).await["result"]["open"] == true {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the entry closes with its last holder");
    assert!(TcpStream::connect(&address).await.is_err());
    std::fs::remove_dir_all(assets).unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn web_switch_outlives_its_client_and_disable_closes_it() {
    let assets = frontend_fixture();
    let server = launch(
        Arc::new(MockTools),
        ServerConfig {
            web_assets: Some(assets.clone()),
            ..Default::default()
        },
    )
    .await;
    let mut local = Client::new_version(&server, false, 3).await;
    let toggled = local.rpc("web.toggle", json!({"port":0})).await;
    assert_ok(&toggled);
    assert_eq!(toggled["result"]["enabled"], true);
    assert_eq!(toggled["result"]["open"], true);
    let address = toggled["result"]["address"].as_str().unwrap().to_owned();
    assert!(
        toggled["result"]["url"]
            .as_str()
            .unwrap()
            .contains("#bootstrap=")
    );
    drop(local);

    let mut observer = Client::new_version(&server, false, 3).await;
    let status = observer.rpc("web.status", json!({})).await["result"].clone();
    assert_eq!(status["enabled"], true);
    assert_eq!(status["open"], true);
    assert_eq!(status["address"], address.as_str());

    let disabled = observer.rpc("web.disable", json!({})).await;
    assert_ok(&disabled);
    assert_eq!(disabled["result"]["enabled"], false);
    assert_eq!(disabled["result"]["open"], false);
    assert!(TcpStream::connect(&address).await.is_err());
    server.shutdown();
    std::fs::remove_dir_all(assets).unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_web_assets_directory_without_a_build_is_reported() {
    let empty = std::env::temp_dir().join(format!("dim-web-empty-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&empty).unwrap();
    let server = launch(
        Arc::new(MockTools),
        ServerConfig {
            web_assets: Some(empty.clone()),
            ..Default::default()
        },
    )
    .await;
    let mut local = Client::new_version(&server, false, 3).await;
    assert_eq!(
        local.rpc("web.open", json!({})).await["error"]["data"]["appError"],
        "web_assets_missing"
    );
    std::fs::remove_dir_all(empty).unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_frontend_installed_while_the_daemon_runs_is_served_without_a_restart() {
    let home = std::env::temp_dir().join(format!("dim-web-home-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&home).unwrap();
    let server = launch(
        Arc::new(MockTools),
        ServerConfig {
            web_assets: Some(home.join("web")),
            ..Default::default()
        },
    )
    .await;
    let mut local = Client::new_version(&server, false, 3).await;
    assert_eq!(
        local.rpc("web.open", json!({})).await["error"]["data"]["appError"],
        "web_assets_missing"
    );
    std::fs::rename(frontend_fixture(), home.join("web")).unwrap();
    assert!(local.rpc("web.open", json!({})).await["result"]["url"].is_string());
    server.shutdown();
    std::fs::remove_dir_all(home).unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_web_assets_directory_built_for_another_protocol_is_refused() {
    let assets = std::env::temp_dir().join(format!("dim-web-old-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&assets).unwrap();
    std::fs::write(assets.join("index.html"), "<!doctype html>").unwrap();
    std::fs::write(
        assets.join("dimcode-web.json"),
        r#"{"version":"0.0.1","protocolVersion":2,"sourceCommit":"x"}"#,
    )
    .unwrap();
    let server = launch(
        Arc::new(MockTools),
        ServerConfig {
            web_assets: Some(assets.clone()),
            ..Default::default()
        },
    )
    .await;
    let mut local = Client::new_version(&server, false, 3).await;
    assert_eq!(
        local.rpc("web.open", json!({})).await["error"]["data"]["appError"],
        "web_assets_incompatible"
    );
    std::fs::write(
        assets.join("dimcode-web.json"),
        r#"{"version":"0.0.1","protocolVersion":4,"sourceCommit":"x"}"#,
    )
    .unwrap();
    assert!(local.rpc("web.open", json!({})).await["result"]["url"].is_string());
    std::fs::remove_dir_all(assets).unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn web_entry_admits_token_holders_to_sessions_and_safe_management() {
    use dim_agent_capabilities::{
        model_provider::ModelProviderPlugin, workspace_tools::WorkspaceToolsConfig,
    };
    use dim_agent_runtime::SessionConfig;
    use std::os::unix::fs::DirBuilderExt;

    let home = std::path::PathBuf::from("/tmp").join(format!("dw-{}", uuid::Uuid::new_v4()));
    std::fs::DirBuilder::new()
        .recursive(true)
        .mode(0o700)
        .create(&home)
        .unwrap();
    let native = home.join("rust");
    let assets = home.join("web");
    std::fs::create_dir_all(assets.join("assets")).unwrap();
    std::fs::write(
        assets.join("index.html"),
        "<!doctype html><title>Dim</title>",
    )
    .unwrap();
    std::fs::write(assets.join("assets/app-1.js"), "export {}").unwrap();
    std::fs::write(home.join("secret.txt"), "private").unwrap();
    let mut builder = AgentBuilder::new(AgentConfig::default());
    defaults::install_local_execution(
        &mut builder,
        ModelProviderPlugin::new,
        WorkspaceToolsConfig {
            boundary: None,
            output_root: native.join("outputs"),
        },
        dim_agent_capabilities::timeline_tree::BranchToolConfig::default(),
    );
    dim_app_server::permission_rules::install(&mut builder);
    defaults::mock_model_hosts(&mut builder);
    dim_modality::install(&mut builder);
    builder.plugin(|names| Ok(Box::new(ScheduleMethods(names.key()?)) as Box<dyn DynPlugin>));
    let server = serve(
        builder,
        ServerConfig {
            product_home: Some(home.clone()),
            target_home: Some(native.clone()),
            unix_path: Some(native.join("daemon.sock")),
            web_assets: Some(assets),
            session_defaults: SessionConfig {
                tools: Some(vec!["read".into()]),
                ..Default::default()
            },
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let mut local = Client::new_version(&server, false, 3).await;
    let caps = dim_agent_types::CatalogCapabilities::with_limits(32000, 2048);
    assert_ok(&local.rpc("provider.create", json!({"providerId":"018ec73f-0000-7000-8000-000000000011","displayName":"Fixture","connection":{"driverKind":"openai-compatible","baseUrl":"http://127.0.0.1:1/v1","auth":{"type":"bearer"},"credential":{"action":"set","value":"fixture-secret"}},"models":[{"modelId":"alpha","displayName":"alpha","status":"active","capabilities":caps}],"enabled":true})).await);
    let opened = local.rpc("web.open", json!({"port":0})).await["result"].clone();
    let address = opened["address"].as_str().unwrap().to_owned();
    let url = opened["url"].as_str().unwrap();
    assert_eq!(
        url.split_once("/#bootstrap=").unwrap().0,
        format!("http://{address}")
    );
    let bootstrap = url.split_once("#bootstrap=").unwrap().1.to_owned();
    assert_eq!(local.rpc("web.open", json!({})).await["result"], opened);
    let origin = format!("http://{address}");

    let (status, head, body) = http(&address, get(&address, "/chat/abc")).await;
    assert_eq!(
        (status, body.as_str()),
        (200, "<!doctype html><title>Dim</title>")
    );
    assert!(
        head.contains("content-security-policy: default-src 'self'"),
        "{head}"
    );
    assert!(head.contains("cache-control: no-store"));
    let (status, head, _) = http(&address, get(&address, "/assets/app-1.js")).await;
    assert_eq!(status, 200);
    assert!(head.contains("immutable"));
    assert_eq!(
        http(&address, get(&address, "/assets/missing.js")).await.0,
        404
    );
    let (_, _, body) = http(&address, get(&address, "/../secret.txt")).await;
    assert!(!body.contains("private"));
    assert_eq!(http(&address, get(&address, "/api/unknown")).await.0, 404);
    let rebound = get(&address, "/").replace(&format!("Host: {address}"), "Host: evil.test");
    assert_eq!(http(&address, rebound).await.0, 421);

    let exchange = |origin: &str, token: &str| {
        post(
            &address,
            "/api/auth/exchange",
            origin,
            &json!({"token":token}).to_string(),
        )
    };
    assert_eq!(
        http(&address, exchange("http://evil.test", &bootstrap))
            .await
            .0,
        403
    );
    assert_eq!(http(&address, exchange(&origin, "wrong")).await.0, 401);
    assert_eq!(web_socket(&address, None).await.unwrap_err(), 401);
    assert_eq!(
        web_socket(&address, Some("dim_web=forged"))
            .await
            .unwrap_err(),
        401
    );
    let (status, head, _) = http(&address, exchange(&origin, &bootstrap)).await;
    assert_eq!(status, 204);
    let set_cookie = head
        .lines()
        .find_map(|line| line.strip_prefix("set-cookie: "))
        .unwrap();
    assert!(set_cookie.ends_with("; HttpOnly; SameSite=Strict; Path=/"));
    let cookie = set_cookie.split(';').next().unwrap().to_owned();
    assert!(cookie.starts_with("dim_web="));
    let check = |cookie: &str| {
        get(&address, "/api/auth/session")
            .replace("\r\n\r\n", &format!("\r\nCookie: {cookie}\r\n\r\n"))
    };
    assert_eq!(http(&address, check(&cookie)).await.0, 204);
    assert_eq!(http(&address, check("dim_web=forged")).await.0, 401);

    let mut stream = web_socket(&address, Some(&cookie)).await.unwrap();
    stream
        .send(Message::Text(
            json!({"jsonrpc":"2.0","id":1,"method":"hello","params":{"protocolVersion":2,"clientKind":"web"}}).to_string().into(),
        ))
        .await
        .unwrap();
    let Some(Ok(Message::Text(reply))) = stream.next().await else {
        panic!("hello reply")
    };
    let reply: Value = serde_json::from_str(&reply).unwrap();
    assert_eq!(reply["error"]["data"]["appError"], "protocol_version");

    let mut web = web_client(&address, &cookie).await;
    let features = web.features.as_array().unwrap();
    for method in [
        "session.create",
        "session.model.preview",
        "session.branch_create",
        "session.branch_end",
        "session.permission.update",
        "provider.catalog",
        "account.providers",
        "provider.create",
        "account.status",
        "account.login.begin",
        "account.referral",
        "account.reset_batches",
        "account.apply_reset",
        "account.codex.status",
        "account.grok.status",
        "settings.read",
        "mcp.catalog",
        "mcp.configuration",
        "mcp.inspect",
        "mcp.test",
        "mcp.move",
        "mcp.import.sources",
        "mcp.import.preview",
        "mcp.import.apply",
        "mcp.auth.cancel",
        "plugin.list",
        "plugin.install",
        "skills.catalog",
        "skills.preview",
        "skills.install",
        "skills.update",
        "skills.remove",
        "skills.installations",
        "modality.capabilities",
        "modality.configure",
        "modality.task.result",
    ] {
        assert!(features.contains(&json!(method)), "{method}");
    }
    for method in [
        "web.open",
        "web.status",
        "daemon.shutdown",
        "ui.open",
        "ui.shutdown",
        "provider.import_legacy",
        "modality.task.submit",
        "modality.task.export",
        "schedule.unreviewed",
        "session.submit.ios",
    ] {
        assert!(!features.contains(&json!(method)), "{method}");
    }
    for method in SCHEDULE_METHODS {
        assert!(features.contains(&json!(method)), "{method}");
    }
    for method in SCHEDULE_METHODS {
        let params = json!({"job_id":"web-entry-fixture"});
        let reply = web.rpc(method, params.clone()).await;
        assert_ok(&reply);
        assert_eq!(reply["result"], json!({"method":method,"params":params}));
    }
    let unreviewed = local.rpc("schedule.unreviewed", json!({})).await;
    assert_ok(&unreviewed);
    let created = web
        .rpc(
            "session.create",
            json!({"cwd":home,"tools":["read","branch"]}),
        )
        .await;
    assert_ok(&created);
    let session_id = created["result"]["sessionId"].as_str().unwrap();
    let submission = uuid::Uuid::new_v4();
    let restricted = json!({
        "sessionId":session_id, "branchId":"main", "submissionId":submission,
        "text":"restricted input", "policy":{
            "owner":"fixture/1",
            "clientPolicy":{"name":"ios_nano_v1","issuer":"fixture","subject":"account"}
        }
    });
    assert_eq!(
        web.rpc("session.submit.ios", restricted.clone()).await["error"]["data"]["appError"],
        "unknown_method"
    );
    assert!(
        !local
            .features
            .as_array()
            .unwrap()
            .contains(&json!("session.submit.ios"))
    );
    assert_eq!(
        local.rpc("session.submit.ios", restricted).await["error"]["data"]["appError"],
        "unknown_method"
    );
    assert_eq!(
        web.rpc(
            "session.input_lookup",
            json!({"sessionId":session_id,"branchId":"main","submissionId":submission})
        )
        .await["result"]["status"],
        "unknown"
    );
    let client = reqwest::Client::new();
    let upload_url = format!("http://{address}/api/sessions/{session_id}/files");
    let content = "x".repeat(16 * 1024 * 1024);
    let upload = |content: &str| {
        client
            .post(&upload_url)
            .header("Origin", &origin)
            .header("Content-Type", "multipart/form-data; boundary=dim-upload")
            .body(format!(
                "--dim-upload\r\nContent-Disposition: form-data; name=\"file\"; filename=\"notes.txt\"\r\nContent-Type: text/plain\r\n\r\n{content}\r\n--dim-upload--\r\n"
            ))
    };
    assert_eq!(upload("private").send().await.unwrap().status(), 401);
    let response = upload(&content)
        .header("Cookie", &cookie)
        .send()
        .await
        .unwrap();
    let status = response.status();
    let body = response.text().await.unwrap();
    assert_eq!(status, 200, "{body}");
    let imported: Value = serde_json::from_str(&body).unwrap();
    assert_eq!(imported["bytes"], content.len());
    let file_id = imported["attachmentId"].as_str().unwrap();
    let file_url = format!("{upload_url}/{file_id}");
    assert_eq!(client.get(&file_url).send().await.unwrap().status(), 401);
    assert_eq!(
        client
            .get(&file_url)
            .header("Cookie", &cookie)
            .send()
            .await
            .unwrap()
            .text()
            .await
            .unwrap(),
        content
    );
    let other = web.rpc("session.create", json!({"cwd":home})).await;
    assert_ok(&other);
    let other_id = other["result"]["sessionId"].as_str().unwrap();
    let forbidden = format!("http://{address}/api/sessions/{other_id}/files/{file_id}");
    assert_eq!(
        client
            .get(forbidden)
            .header("Cookie", &cookie)
            .send()
            .await
            .unwrap()
            .status(),
        404
    );
    assert!(
        web.rpc(
            "attachment.import",
            json!({"sessionId":session_id,"path":home.join("secret.txt")})
        )
        .await
        .get("error")
        .is_some()
    );
    let branch = web
        .rpc(
            "session.branch_create",
            json!({"sessionId":session_id,"parentBranchId":"main","at":0,"prompt":"inspect the workspace"}),
        )
        .await;
    assert_ok(&branch);
    let branch_id = branch["result"]["branch"]["branchId"].as_str().unwrap();
    assert_ne!(branch_id, "main");
    assert_ok(
        &web.rpc(
            "session.branch_end",
            json!({"sessionId":session_id,"branchId":branch_id}),
        )
        .await,
    );
    assert_ok(
        &web.rpc(
            "session.permission.get",
            json!({"sessionId":session_id,"branchId":"main"}),
        )
        .await,
    );
    for method in ["session.mcp.app.widget", "session.mcp.app.call"] {
        assert!(
            web.features.as_array().unwrap().contains(&json!(method)),
            "{method} reaches the web entry"
        );
    }
    assert_eq!(
        web.rpc(
            "session.mcp.app.call",
            json!({"sessionId":session_id,"server":"other","tool":"chart","arguments":{}}),
        )
        .await["error"]["data"]["appError"],
        "mcp_unknown_server",
        "the web entry is served a view's request"
    );
    for (method, params) in [
        ("provider.list", json!({})),
        ("provider.management.list", json!({})),
        ("account.providers", json!({})),
        ("account.codex.status", json!({})),
        ("account.grok.status", json!({})),
        ("permission.rules", json!({})),
        ("mcp.catalog", json!({})),
        ("plugin.list", json!({})),
        ("modality.capabilities", json!({})),
        (
            "provider.catalog",
            json!({"providerId":"018ec73f-0000-7000-8000-000000000011"}),
        ),
        ("provider.selection", json!({"cwd":home})),
        ("skills.installations", json!({})),
    ] {
        let reply = web.rpc(method, params).await;
        assert_ok(&reply);
        assert!(!reply.to_string().contains("fixture-secret"), "{method}");
    }
    let preview = web.rpc("session.model.preview", json!({"cwd":home})).await;
    assert_ok(&preview);
    assert_eq!(
        preview["result"]["model"],
        json!({"providerId":"018ec73f-0000-7000-8000-000000000011","modelId":"alpha"}),
        "the web entry previews what its own session.create resolves"
    );
    assert!(!preview.to_string().contains("fixture-secret"));
    assert_eq!(
        web.rpc(
            "session.model.preview",
            json!({"cwd":home,"startup":{"contextWindow":64000}})
        )
        .await["error"]["data"]["appError"],
        "local_transport_required",
        "model startup stays a protected-local launch channel"
    );
    let mut bare = Client::new_version(&server, true, 3).await;
    assert!(
        !bare
            .features
            .as_array()
            .unwrap()
            .contains(&json!("session.model.preview"))
    );
    assert_eq!(
        bare.rpc("session.model.preview", json!({"cwd":home})).await["error"]["data"]["appError"],
        "local_transport_required",
        "an unauthenticated connection keeps today's rules"
    );
    let refused = web
        .rpc(
            "skills.preview",
            json!({"source": {"path": "relative/skills"}}),
        )
        .await;
    assert_eq!(
        refused["error"]["data"]["appError"], "skills_source_invalid",
        "{refused}"
    );
    let created = web.rpc("provider.create", json!({
        "providerId":"018ec73f-0000-7000-8000-000000000012", "displayName":"Web fixture",
        "connection":{"driverKind":"openai-compatible", "baseUrl":"http://127.0.0.1:1/v1",
            "auth":{"type":"bearer"}, "credential":{"action":"set","value":"web-fixture-secret"},
            "headers":{"X-Private":"header-fixture-secret"},
            "network":{"proxy":"http://proxy-user:proxy-fixture-secret@127.0.0.1:1234"}},
        "models":[], "enabled":false
    })).await;
    assert_ok(&created);
    let view = web
        .rpc(
            "provider.management",
            json!({"providerId":"018ec73f-0000-7000-8000-000000000012"}),
        )
        .await;
    assert_ok(&view);
    for secret in [
        "web-fixture-secret",
        "header-fixture-secret",
        "proxy-fixture-secret",
        "proxy-user",
    ] {
        assert!(!created.to_string().contains(secret));
        assert!(!view.to_string().contains(secret));
    }
    assert_eq!(
        view["result"]["providers"][0]["connection"]["credentialConfigured"],
        true
    );
    assert_eq!(
        view["result"]["providers"][0]["connection"]["headerNames"],
        json!(["X-Private"])
    );
    let modality = web.rpc("modality.capabilities", json!({})).await;
    assert_ok(&modality);
    let cleared = web
        .rpc(
            "modality.configure",
            json!({"expectedRevision":modality["result"]["revision"],
                "category":"image","operation":"generate","model":null}),
        )
        .await;
    assert_ok(&cleared);
    assert_eq!(
        cleared["result"]["categories"]
            .as_array()
            .unwrap()
            .iter()
            .find(|category| category["category"] == "image")
            .unwrap()["operations"]
            .as_array()
            .unwrap()
            .iter()
            .find(|operation| operation["operation"] == "generate")
            .unwrap()["reasons"][0]["dimension"],
        "adapter",
        "the web entry sees the product build's unavailable image operations"
    );
    let settings = web
        .rpc(
            "settings.read",
            json!({"source":"model-log","scope":"user"}),
        )
        .await;
    assert_ok(&settings);
    assert_ok(
        &web.rpc(
            "settings.update",
            json!({"source":"model-log","scope":"user",
        "expectedRevision":settings["result"]["revision"],"document":{"enabled":false}}),
        )
        .await,
    );
    let execution = web
        .rpc(
            "settings.read",
            json!({"source":"execution","scope":"user"}),
        )
        .await;
    assert_ok(&execution);
    assert_eq!(execution["result"]["document"]["sandbox"], false);
    assert_eq!(execution["result"]["document"]["network"], false);
    let backend = web.rpc("host.execution.backend", json!({})).await;
    assert_ok(&backend);
    assert!(backend["result"]["available"].is_boolean(), "{backend}");
    let updated = web
        .rpc(
            "settings.update",
            json!({"source":"execution","scope":"user",
        "expectedRevision":execution["result"]["revision"],
        "document":{"sandbox":true,"network":true}}),
        )
        .await;
    assert_ok(&updated);
    assert_eq!(updated["result"]["document"]["sandbox"], true);
    assert_eq!(updated["result"]["document"]["network"], true);
    let mut bare = Client::new_version(&server, true, 3).await;
    for method in [
        "provider.management",
        "account.status",
        "settings.read",
        "mcp.test",
        "mcp.inspect",
        "plugin.install",
    ]
    .into_iter()
    .chain(SCHEDULE_METHODS.iter().copied())
    {
        assert!(!bare.features.as_array().unwrap().contains(&json!(method)));
        assert_eq!(
            bare.rpc(method, json!({})).await["error"]["data"]["appError"],
            "local_transport_required"
        );
    }
    for (method, params) in [
        ("daemon.shutdown", json!({})),
        ("web.open", json!({})),
        ("web.status", json!({})),
        ("ui.status", json!({})),
        ("ui.shutdown", json!({"uiId":"other-ui"})),
        ("account.credential", json!({"providerId":"x"})),
        ("provider.import_legacy", json!({"path":"/private/config"})),
        ("schedule.unreviewed", json!({})),
        ("settings.read", json!({"source":"web","scope":"user"})),
        ("settings.read", json!({"source":"mcp","scope":"user"})),
        ("settings.read", json!({"source":"schedule","scope":"user"})),
        (
            "settings.update",
            json!({"source":"web","scope":"user","document":{}}),
        ),
        (
            "modality.task.submit",
            json!({"category":"image","operation":"generate","params":{}}),
        ),
        (
            "modality.task.export",
            json!({"task_id":"mt_x","name":"out"}),
        ),
    ] {
        assert_eq!(
            web.rpc(method, params).await["error"]["data"]["appError"],
            "unknown_method",
            "{method}"
        );
    }
    assert_eq!(
        local.rpc("web.status", json!({})).await["result"]["connections"],
        1
    );

    let mut observer = Client::new_version(&server, false, 3).await;
    drop(local);
    let closed = tokio::time::timeout(Duration::from_secs(5), async {
        let Transport::Ws(stream) = &mut web.transport else {
            unreachable!()
        };
        loop {
            match stream.next().await {
                None | Some(Err(_)) | Some(Ok(Message::Close(_))) => break,
                _ => {}
            }
        }
    })
    .await;
    assert!(closed.is_ok());
    assert!(TcpStream::connect(&address).await.is_err());
    assert_eq!(
        observer.rpc("web.status", json!({})).await["result"],
        json!({"enabled":false,"open":false,"connections":0})
    );
    server.shutdown();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn closing_a_web_generation_settles_concurrent_upgrades_and_preserves_other_transports() {
    use tokio_tungstenite::tungstenite::{Error as WsError, error::ProtocolError};

    let assets = frontend_fixture();
    let server = launch(
        Arc::new(MockTools),
        ServerConfig {
            web_assets: Some(assets.clone()),
            ..Default::default()
        },
    )
    .await;
    let mut local = Client::new_version(&server, false, 4).await;
    let mut bare = Client::new_version(&server, true, 4).await;
    let opened = local.rpc("web.toggle", json!({"port":0})).await;
    assert_ok(&opened);
    let address = opened["result"]["address"].as_str().unwrap().to_owned();
    let bootstrap = opened["result"]["url"]
        .as_str()
        .unwrap()
        .split_once("#bootstrap=")
        .unwrap()
        .1;
    let (status, headers, _) = http(
        &address,
        post(
            &address,
            "/api/auth/exchange",
            &format!("http://{address}"),
            &json!({"token":bootstrap}).to_string(),
        ),
    )
    .await;
    assert_eq!(status, 204);
    let cookie = headers
        .lines()
        .find_map(|line| line.strip_prefix("set-cookie: "))
        .unwrap()
        .split(';')
        .next()
        .unwrap()
        .to_owned();
    let mut existing = web_client(&address, &cookie).await;
    assert_ok(&existing.rpc("daemon.ping", json!({})).await);
    let gate = Arc::new(tokio::sync::Barrier::new(9));
    let mut upgrades = Vec::new();
    for _ in 0..8 {
        let socket = TcpStream::connect(&address).await.unwrap();
        let mut request = format!("ws://{address}/ws").into_client_request().unwrap();
        request.headers_mut().insert(
            "Origin",
            HeaderValue::from_str(&format!("http://{address}")).unwrap(),
        );
        request
            .headers_mut()
            .insert("Cookie", HeaderValue::from_str(&cookie).unwrap());
        let gate = gate.clone();
        upgrades.push(tokio::spawn(async move {
            gate.wait().await;
            tokio_tungstenite::client_async(request, socket).await
        }));
    }
    gate.wait().await;
    let disabled = local.rpc("web.disable", json!({})).await;
    assert_ok(&disabled);
    assert_eq!(disabled["result"]["open"], false);
    tokio::time::timeout(Duration::from_secs(5), async {
        for upgrade in upgrades {
            let mut stream = match upgrade.await.unwrap() {
                Ok((stream, _)) => stream,
                Err(WsError::Io(_) | WsError::Protocol(
                    ProtocolError::HandshakeIncomplete | ProtocolError::ResetWithoutClosingHandshake
                )) => continue,
                Err(WsError::Http(response)) => {
                    assert_eq!(response.status().as_u16(), 503);
                    continue;
                }
                Err(error) => panic!("unexpected upgrade refusal: {error}"),
            };
            if let Err(error) = stream.send(Message::Text(json!({"jsonrpc":"2.0","id":1,"method":"hello","params":{"protocolVersion":4,"clientKind":"web"}}).to_string().into())).await {
                assert!(matches!(error, WsError::ConnectionClosed | WsError::AlreadyClosed | WsError::Io(_) | WsError::Protocol(ProtocolError::SendAfterClosing | ProtocolError::ResetWithoutClosingHandshake)), "unexpected post-close write error: {error}");
            }
            loop {
                match stream.next().await {
                    None | Some(Ok(Message::Close(_))) => break,
                    Some(Err(
                        WsError::ConnectionClosed
                        | WsError::AlreadyClosed
                        | WsError::Io(_)
                        | WsError::Protocol(ProtocolError::ResetWithoutClosingHandshake),
                    )) => break,
                    Some(Err(error)) => panic!("unexpected closing WebSocket error: {error}"),
                    Some(Ok(Message::Text(reply))) => {
                        let reply: Value = serde_json::from_str(&reply).unwrap();
                        assert!(reply.get("result").is_none(), "a closed Web generation accepted a new hello: {reply}");
                    }
                    _ => {}
                }
            }
        }
        let Transport::Ws(stream) = &mut existing.transport else { unreachable!() };
        loop {
            match stream.next().await {
                None | Some(Ok(Message::Close(_))) => break,
                Some(Err(
                    WsError::ConnectionClosed
                    | WsError::AlreadyClosed
                    | WsError::Io(_)
                    | WsError::Protocol(ProtocolError::ResetWithoutClosingHandshake),
                )) => break,
                Some(Err(error)) => panic!("unexpected closing WebSocket error: {error}"),
                _ => {}
            }
        }
        while local.rpc("web.status", json!({})).await["result"]["connections"] != 0 {
            tokio::task::yield_now().await;
        }
    }).await.expect("old-generation Web connections finish after entry close");
    assert_ok(&local.rpc("daemon.ping", json!({})).await);
    assert_ok(&bare.rpc("daemon.ping", json!({})).await);

    let reopened = local.rpc("web.toggle", json!({"port":0})).await;
    assert_ok(&reopened);
    let address = reopened["result"]["address"].as_str().unwrap();
    assert_eq!(web_socket(address, Some(&cookie)).await.unwrap_err(), 401);
    let bootstrap = reopened["result"]["url"]
        .as_str()
        .unwrap()
        .split_once("#bootstrap=")
        .unwrap()
        .1;
    let (status, headers, _) = http(
        address,
        post(
            address,
            "/api/auth/exchange",
            &format!("http://{address}"),
            &json!({"token":bootstrap}).to_string(),
        ),
    )
    .await;
    assert_eq!(status, 204);
    let cookie = headers
        .lines()
        .find_map(|line| line.strip_prefix("set-cookie: "))
        .unwrap()
        .split(';')
        .next()
        .unwrap();
    let mut fresh = web_client(address, cookie).await;
    assert_ok(&fresh.rpc("daemon.ping", json!({})).await);
    assert_ok(&local.rpc("web.disable", json!({})).await);
    server.shutdown();
    server.join().await.unwrap();
    std::fs::remove_dir_all(assets).unwrap();
}
