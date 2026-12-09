use dim_agent_capabilities::defaults;
use dim_agent_runtime::{AgentBuilder, AgentConfig, SessionLines, cancelled_on};
use dim_agent_scheduler::{
    Caller, JobHistoryRequest, JobListRequest, JobRequest, JobWriteRequest, Loops, Schedule,
    ScheduleJobs, SetEnabledRequest,
};
use dim_app_server::{RunningServer, ServerConfig, serve};
use rutis::Ctx;
use rutis::host::{BoxFuture, CtxHost, DynPlugin, Effect, TypeKey};
use rutis_bridge::session::{
    Connection, Dispatch, Endpoint, HostDispatch, Reply, Value, host_key, settle,
};
use serde_json::json;
use std::sync::{Arc, OnceLock};
use std::time::Duration;
use tokio_util::sync::CancellationToken;

struct Probe(Arc<OnceLock<Ctx>>);

impl DynPlugin for Probe {
    fn name(&self) -> &str {
        "scheduler-face-probe"
    }
    fn injects(&self) -> Vec<TypeKey> {
        vec![
            host_key("sessions").erase(),
            host_key("scheduleJobs").erase(),
            TypeKey::of::<ScheduleJobs>(),
            TypeKey::of::<dim_app_server::plugin_files::PluginFiles>(),
        ]
    }
    fn apply<'a>(&'a self, ctx: &'a Ctx) -> BoxFuture<'a, rutis::Result<Effect>> {
        Box::pin(async move {
            self.0.set(ctx.clone()).ok();
            Ok(Effect::Done)
        })
    }
}

struct Faces(Ctx);

impl Dispatch for Faces {
    fn invoke(&self, _: &Connection, target: &str, method: &str, args: Value) -> Reply {
        self.0
            .require_at::<dyn HostDispatch>(&host_key(target))
            .unwrap()
            .invoke(method, args)
    }
}

fn cancel_callback(token: &CancellationToken) -> Value {
    let token = token.clone();
    Value::callback(move |_| {
        let token = token.clone();
        Ok(Value::future(async move {
            token.cancelled().await;
            Ok(Value::Undefined)
        }))
    })
}

struct Rig {
    _home: tempfile::TempDir,
    server: RunningServer,
    ctx: Ctx,
    host: Connection,
    client: Connection,
}

impl Rig {
    async fn start() -> Self {
        let home = tempfile::tempdir().unwrap();
        std::fs::set_permissions(
            home.path(),
            std::os::unix::fs::PermissionsExt::from_mode(0o700),
        )
        .unwrap();
        std::fs::create_dir_all(home.path().join("scheduler")).unwrap();
        let mut builder = AgentBuilder::new(AgentConfig::default());
        defaults::install(&mut builder);
        defaults::mock_hosts(&mut builder);
        dim_agent_scheduler::install_with_testing(
            &mut builder,
            dim_agent_scheduler::SchedulerTexts::default(),
            dim_agent_scheduler::testing::TestingOptions {
                holds: Arc::new(dim_agent_scheduler::testing::Holds::default()),
                clock: dim_agent_scheduler::testing::clock(home.path()),
                signals: dim_agent_scheduler::testing::signals(home.path()),
            },
        )
        .unwrap();
        let observed = Arc::new(OnceLock::new());
        let probe = observed.clone();
        builder.plugin(move |_| Ok(Box::new(Probe(probe.clone())) as Box<dyn DynPlugin>));
        let server = serve(
            builder,
            ServerConfig {
                startup_timeout: Duration::from_secs(60),
                database_path: Some(home.path().join("dimcode.sqlite")),
                product_home: Some(home.path().to_owned()),
                unix_path: Some(home.path().join("native.sock")),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        let ctx = observed
            .get()
            .expect("the probe depends on both faces")
            .clone();
        let (a, b) = rutis_bridge::memory::pair();
        let host = Connection::open(
            a,
            Arc::new(Faces(ctx.clone())),
            Endpoint::rust(rutis_bridge::channel::PeerId::new("scheduler-host").unwrap()),
        )
        .unwrap();
        let client = Connection::open(
            b,
            Arc::new(Faces(ctx.clone())),
            Endpoint::rust(rutis_bridge::channel::PeerId::new("scheduler-client").unwrap()),
        )
        .unwrap();
        client.ready().await.unwrap();
        Self {
            _home: home,
            server,
            ctx,
            host,
            client,
        }
    }

    async fn call(
        &self,
        face: &str,
        method: &str,
        request: serde_json::Value,
    ) -> serde_json::Value {
        self.call_args(face, method, Value::List(vec![request.into()]))
            .await
    }

    async fn call_read(
        &self,
        face: &str,
        method: &str,
        request: serde_json::Value,
    ) -> serde_json::Value {
        let never = CancellationToken::new();
        self.call_args(
            face,
            method,
            Value::List(vec![request.into(), cancel_callback(&never)]),
        )
        .await
    }

    async fn call_args(&self, face: &str, method: &str, args: Value) -> serde_json::Value {
        tokio::time::timeout(
            Duration::from_secs(30),
            self.client.invoke_settled(face, method, args).unwrap(),
        )
        .await
        .unwrap()
        .unwrap()
        .json()
        .unwrap()
    }

    async fn failure(&self, face: &str, method: &str, args: Value) -> rutis_bridge::session::Error {
        tokio::time::timeout(
            Duration::from_secs(30),
            self.client.invoke_settled(face, method, args).unwrap(),
        )
        .await
        .unwrap()
        .expect_err("the operation is refused")
    }

    fn require_jobs(&self) -> Arc<ScheduleJobs> {
        self.ctx.require::<ScheduleJobs>().unwrap()
    }

    async fn hold_runs_file(&self) -> (std::sync::mpsc::Sender<()>, tokio::task::JoinHandle<()>) {
        let files = self
            .ctx
            .require::<dim_app_server::plugin_files::PluginFiles>()
            .unwrap();
        let (release, held) = std::sync::mpsc::channel();
        let held = std::sync::Arc::new(std::sync::Mutex::new(Some(held)));
        let (entered, entered_rx) = tokio::sync::oneshot::channel();
        let entered = std::sync::Arc::new(std::sync::Mutex::new(Some(entered)));
        let task = tokio::spawn(async move {
            files
                .with_lock(
                    &Ctx::root().unwrap(),
                    dim_app_server::plugin_files::WithLock {
                        name: "scheduler/runs.json".into(),
                    },
                    move |_| {
                        let held = held.lock().unwrap().take().expect("one hold");
                        let entered = entered.clone();
                        Box::pin(async move {
                            tokio::task::spawn_blocking(move || {
                                entered
                                    .lock()
                                    .unwrap()
                                    .take()
                                    .expect("one enter")
                                    .send(())
                                    .unwrap();
                                held.recv_timeout(Duration::from_secs(30)).unwrap();
                            })
                            .await
                            .unwrap();
                            Ok(Some(dim_app_server::plugin_files::WithLockChange {
                                text: None,
                                value: serde_json::Value::Null,
                            }))
                        })
                    },
                )
                .await
                .unwrap();
        });
        entered_rx.await.unwrap();
        (release, task)
    }

    async fn close(self) {
        self.client.close(rutis_bridge::session::Error::Transport(
            "test complete".into(),
        ));
        self.host.closed().await;
        self.server.shutdown();
        self.server.join().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_schedule_jobs_face_answers_the_native_operations_over_a_bridge() {
    let rig = Rig::start().await;
    assert!(
        rig.ctx
            .get_at::<dyn HostDispatch>(&host_key("wakeups"))
            .is_none(),
        "the wakeups face is gone"
    );
    assert!(
        rig.ctx
            .get_at::<dyn HostDispatch>(&host_key("loops"))
            .is_none(),
        "the loops face is gone"
    );
    let caller = json!({"sessionId":"saved-session", "branchId":"other"});
    let created = rig
        .call(
            "scheduleJobs",
            "create",
            json!({"caller":caller, "name":"bridge job",
                "schedule":{"at":"2030-01-01T00:00:00Z"}, "prompt":"check it"}),
        )
        .await;
    let id = created["job"]["id"].as_str().unwrap().to_owned();

    let never = CancellationToken::new();
    let wire = rig
        .call_read("scheduleJobs", "get", json!({"jobId":id}))
        .await;
    let native = rig
        .require_jobs()
        .get(JobRequest { job_id: id.clone() }, cancelled_on(&never))
        .await
        .unwrap();
    assert_eq!(wire, serde_json::to_value(&native).unwrap());
    assert_eq!(native.job.id, id);
    assert_eq!(wire["job"]["target"]["session_id"], "saved-session");

    let listed = rig.call_read("scheduleJobs", "list", json!({})).await;
    let native_listed = rig
        .require_jobs()
        .list(JobListRequest::default(), cancelled_on(&never))
        .await
        .unwrap();
    assert_eq!(listed, serde_json::to_value(&native_listed).unwrap());
    assert_eq!(native_listed.jobs.len(), 1, "{listed}");
    assert!(native_listed.launch_model_overrides, "{listed}");

    let updated = rig
        .call(
            "scheduleJobs",
            "update",
            json!({"jobId":id, "name":"bridge job renamed"}),
        )
        .await;
    assert_eq!(
        updated["job"]["name"],
        json!("bridge job renamed"),
        "{updated}"
    );

    let disabled = rig
        .call(
            "scheduleJobs",
            "setEnabled",
            json!({"jobId":id, "enabled":false}),
        )
        .await;
    assert_eq!(disabled["job"]["enabled"], json!(false), "{disabled}");

    let run = rig
        .call("scheduleJobs", "runNow", json!({"jobId":id}))
        .await;
    assert!(run["run_id"].is_string(), "{run}");

    let history = rig
        .call_read("scheduleJobs", "history", json!({"jobId":id}))
        .await;
    let native_history = rig
        .require_jobs()
        .history(
            JobHistoryRequest {
                job_id: id.clone(),
                limit: None,
            },
            cancelled_on(&never),
        )
        .await
        .unwrap();
    assert_eq!(history, serde_json::to_value(&native_history).unwrap());
    assert_eq!(native_history.runs.len(), 1, "{history}");

    let removed = rig
        .call("scheduleJobs", "delete", json!({"jobId":id}))
        .await;
    assert_eq!(removed["job_id"], json!(id), "{removed}");

    let refused = rig
        .failure(
            "scheduleJobs",
            "update",
            Value::List(vec![json!({"jobId":"missing", "name":"gone"}).into()]),
        )
        .await;
    let native = rig
        .require_jobs()
        .update(JobWriteRequest {
            caller: None,
            job_id: Some("missing".into()),
            revision: None,
            name: Some("gone".into()),
            schedule: None,
            prompt: None,
            input_mode: None,
            target: None,
            enabled: None,
        })
        .await
        .err()
        .unwrap();
    assert_eq!(refused.code(), Some(native.code()), "{refused:?}");
    assert_eq!(
        refused.data(),
        Some(json!({"code": native.code(), "message": native.message()})),
        "{refused:?}"
    );

    let invalid = rig
        .failure(
            "scheduleJobs",
            "create",
            Value::List(vec![
                json!({
                    "caller": caller,
                    "name": "bad",
                    "schedule": {"every_minutes": 0},
                    "prompt": "check"
                })
                .into(),
            ]),
        )
        .await;
    assert_eq!(invalid.code(), Some("schedule_invalid"), "{invalid:?}");
    assert_eq!(
        invalid
            .data()
            .and_then(|data| data["code"].as_str().map(str::to_owned)),
        Some("schedule_invalid".into()),
        "{invalid:?}"
    );

    let retired = rig
        .failure(
            "scheduleJobs",
            "call",
            Value::List(vec![json!({"action":"list"}).into()]),
        )
        .await;
    assert_eq!(retired.code(), Some("no-method"), "{retired:?}");

    let extra = rig
        .failure(
            "scheduleJobs",
            "delete",
            Value::List(vec![json!({"jobId":"missing"}).into(), json!(1).into()]),
        )
        .await;
    assert_eq!(extra.code(), Some("bad-argument"), "{extra:?}");

    rig.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_loops_have_no_face_of_their_own() {
    let rig = Rig::start().await;
    assert!(
        rig.ctx
            .get_at::<dyn HostDispatch>(&host_key("loops"))
            .is_none(),
        "no loops dispatcher is provided"
    );
    assert!(
        rig.server.service::<Loops>().is_some(),
        "the owner's Rust operations stay reachable in process"
    );
    rig.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn schedule_jobs_reads_cancel_synchronously_and_mid_flight_over_a_bridge() {
    let rig = Rig::start().await;
    let caller = json!({"sessionId":"saved-session", "branchId":"other"});
    let created = rig
        .call(
            "scheduleJobs",
            "create",
            json!({"caller":caller, "name":"cancel job",
                "schedule":{"at":"2030-01-01T00:00:00Z"}, "prompt":"check it"}),
        )
        .await;
    let id = created["job"]["id"].as_str().unwrap().to_owned();

    let pre_cancelled = CancellationToken::new();
    pre_cancelled.cancel();
    let cancelled_native = rig
        .require_jobs()
        .get(
            JobRequest { job_id: id.clone() },
            cancelled_on(&pre_cancelled),
        )
        .await
        .unwrap_err();
    assert_eq!(cancelled_native.code(), "cancelled", "{cancelled_native:?}");

    let face = rig
        .ctx
        .require_at::<dyn HostDispatch>(&host_key("scheduleJobs"))
        .unwrap();
    let cancelled_get = settle(
        face.invoke(
            "get",
            Value::List(vec![
                json!({"jobId": id}).into(),
                Value::callback(|_| Ok(Value::cancellable_future(async { Ok(Value::Undefined) }))),
            ]),
        )
        .unwrap(),
    )
    .await
    .expect_err("pre-cancelled get rejects");
    assert_eq!(cancelled_get.code(), Some("cancelled"), "{cancelled_get:?}");
    assert_eq!(
        cancelled_get
            .data()
            .and_then(|data| data["code"].as_str().map(str::to_owned)),
        Some("cancelled".into()),
        "{cancelled_get:?}"
    );

    let (release, held) = rig.hold_runs_file().await;
    for (method, request) in [("list", json!({})), ("history", json!({"jobId": id}))] {
        let cancel = CancellationToken::new();
        let args = Value::List(vec![request.into(), cancel_callback(&cancel)]);
        let mut call = Box::pin(
            rig.client
                .invoke_settled("scheduleJobs", method, args)
                .unwrap(),
        );
        assert!(
            tokio::time::timeout(Duration::from_millis(50), &mut call)
                .await
                .is_err(),
            "{method} waits while runs.json is held"
        );
        cancel.cancel();
        let error = tokio::time::timeout(Duration::from_secs(5), call)
            .await
            .unwrap()
            .expect_err("cancelled read rejects");
        assert_eq!(error.code(), Some("cancelled"), "{method}: {error:?}");
        assert_eq!(
            error
                .data()
                .and_then(|data| data["code"].as_str().map(str::to_owned)),
            Some("cancelled".into()),
            "{method}: {error:?}"
        );
    }
    release.send(()).unwrap();
    held.await.unwrap();

    let listed = rig.call_read("scheduleJobs", "list", json!({})).await;
    assert_eq!(listed["jobs"].as_array().unwrap().len(), 1, "{listed}");
    rig.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn schedule_jobs_rejects_calls_while_closing() {
    let rig = Rig::start().await;
    let jobs = rig.require_jobs();
    let face = rig
        .ctx
        .require_at::<dyn HostDispatch>(&host_key("scheduleJobs"))
        .unwrap();
    let schedule: Schedule = serde_json::from_value(json!({"at": "2030-01-01T00:00:00Z"})).unwrap();
    let created = jobs
        .create(JobWriteRequest {
            caller: Some(Caller {
                session_id: "closing-session".into(),
                branch_id: "main".into(),
            }),
            job_id: None,
            revision: None,
            name: Some("closing job".into()),
            schedule: Some(schedule.clone()),
            prompt: Some("original".into()),
            input_mode: None,
            target: None,
            enabled: None,
        })
        .await
        .unwrap();
    let id = created.job.id.clone();

    let mut client = dim_client::Client::connect(&dim_client::ConnectionConfig {
        endpoint: rig.server.unix_path.clone().unwrap(),
        server: dim_client::Server {
            program: std::env::current_exe().unwrap(),
            embedded: false,
        },
        profile: None,
        client_kind: "cli",
        client_name: "scheduler-closing-test",
        protocol_version: 4,
    })
    .await
    .unwrap();
    client
        .rpc("plugin.disable", json!({"name": "Scheduler"}))
        .await
        .unwrap();

    let never = CancellationToken::new();
    let list_err = jobs
        .list(JobListRequest::default(), cancelled_on(&never))
        .await
        .unwrap_err();
    assert_eq!(list_err.code(), "service_reloading", "{list_err:?}");
    let get_err = jobs
        .get(JobRequest { job_id: id.clone() }, cancelled_on(&never))
        .await
        .unwrap_err();
    assert_eq!(get_err.code(), "service_reloading", "{get_err:?}");
    let create_err = jobs
        .create(JobWriteRequest {
            caller: Some(Caller {
                session_id: "closing-session".into(),
                branch_id: "main".into(),
            }),
            job_id: None,
            revision: None,
            name: Some("should not persist".into()),
            schedule: Some(schedule),
            prompt: Some("ignored".into()),
            input_mode: None,
            target: None,
            enabled: None,
        })
        .await
        .unwrap_err();
    assert_eq!(create_err.code(), "service_reloading", "{create_err:?}");
    let update_err = jobs
        .update(JobWriteRequest {
            caller: None,
            job_id: Some(id.clone()),
            revision: None,
            name: Some("renamed while closing".into()),
            schedule: None,
            prompt: None,
            input_mode: None,
            target: None,
            enabled: None,
        })
        .await
        .unwrap_err();
    assert_eq!(update_err.code(), "service_reloading", "{update_err:?}");
    let delete_err = jobs
        .delete(JobRequest { job_id: id.clone() })
        .await
        .unwrap_err();
    assert_eq!(delete_err.code(), "service_reloading", "{delete_err:?}");
    let enabled_err = jobs
        .set_enabled(SetEnabledRequest {
            job_id: id.clone(),
            enabled: false,
        })
        .await
        .unwrap_err();
    assert_eq!(enabled_err.code(), "service_reloading", "{enabled_err:?}");
    let run_err = jobs
        .run_now(JobRequest { job_id: id.clone() })
        .await
        .unwrap_err();
    assert_eq!(run_err.code(), "service_reloading", "{run_err:?}");
    let history_err = jobs
        .history(
            JobHistoryRequest {
                job_id: id.clone(),
                limit: None,
            },
            cancelled_on(&never),
        )
        .await
        .unwrap_err();
    assert_eq!(history_err.code(), "service_reloading", "{history_err:?}");

    for (method, args) in [
        (
            "get",
            Value::List(vec![json!({"jobId": id}).into(), cancel_callback(&never)]),
        ),
        (
            "update",
            Value::List(vec![json!({"jobId": id, "name": "wire closing"}).into()]),
        ),
        ("delete", Value::List(vec![json!({"jobId": id}).into()])),
    ] {
        let error = match face.invoke(method, args) {
            Ok(reply) => settle(reply).await.expect_err("closing face refuses calls"),
            Err(error) => error,
        };
        assert_eq!(error.code(), Some("unavailable"), "{method}: {error:?}");
    }

    client
        .rpc("plugin.enable", json!({"name": "Scheduler"}))
        .await
        .unwrap();
    let fresh = rig
        .server
        .service::<ScheduleJobs>()
        .expect("re-enabled Scheduler provides scheduleJobs");
    let after = fresh
        .list(JobListRequest::default(), cancelled_on(&never))
        .await
        .unwrap();
    assert_eq!(after.jobs.len(), 1, "{after:?}");
    assert_eq!(after.jobs[0].job.id, id);
    assert_eq!(after.jobs[0].job.name, "closing job");
    assert!(after.jobs[0].job.enabled);

    drop(client);
    rig.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_process_call_by_id_reaches_a_live_session_and_names_the_reason_it_cannot() {
    let rig = Rig::start().await;
    let session = rig
        .server
        .agent()
        .expect("the product profile has an Agent")
        .create_session(
            dim_agent_runtime::SessionConfig {
                cwd: rig._home.path().to_string_lossy().into_owned(),
                ..Default::default()
            },
            Default::default(),
        )
        .await
        .unwrap();
    let id = session.id().to_owned();
    let face = rig
        .call(
            "sessions",
            "call",
            json!({"sessionId": id, "service": "sessionLoader", "method": "remove", "args": [{"instanceId": 0}]}),
        )
        .await;
    assert_eq!(
        face["ok"], true,
        "a Session-scope face answers through Agents: {face}"
    );
    let before = session.sequence("main").unwrap();
    let line = rig
        .call(
            "sessions",
            "call",
            json!({"sessionId": id, "lineId": "main", "service": "timeline", "method": "sequence"}),
        )
        .await;
    let after = session.sequence("main").unwrap();
    let routed = line["value"].as_u64().unwrap_or_else(|| panic!("{line}"));
    assert!(
        (before..=after).contains(&routed),
        "the routed head {routed} lies between {before} and {after}: {line}"
    );
    let unknown = rig
        .call(
            "sessions",
            "call",
            json!({"sessionId": "absent", "service": "sessionLoader", "method": "remove", "args": [{"instanceId": 0}]}),
        )
        .await;
    assert_eq!(unknown["error"]["code"], "no_session", "{unknown}");
    let missing = rig
        .call(
            "sessions",
            "call",
            json!({"sessionId": id, "lineId": "absent", "service": "timeline", "method": "sequence"}),
        )
        .await;
    assert_eq!(missing["error"]["code"], "no_line", "{missing}");
    session.close().await.unwrap();
    let closed = rig
        .call(
            "sessions",
            "call",
            json!({"sessionId": id, "service": "sessionLoader", "method": "remove", "args": [{"instanceId": 0}]}),
        )
        .await;
    assert_eq!(closed["error"]["code"], "session_unavailable", "{closed}");
    let deleted = rig
        .call("sessions", "delete", json!({"sessionId": id}))
        .await;
    assert_eq!(deleted["ok"], true, "{deleted}");
    let gone = rig
        .call(
            "sessions",
            "call",
            json!({"sessionId": id, "service": "sessionLoader", "method": "remove", "args": [{"instanceId": 0}]}),
        )
        .await;
    assert_eq!(gone["error"]["code"], "no_session", "{gone}");
    rig.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires DIM_TEST_NODE and DIM_TEST_JS_RUNTIME"]
async fn node_a_typescript_row_manages_schedule_jobs_through_the_face() {
    use dim_app_server::session_typescript::SessionTypeScriptConfig;
    use std::path::Path;

    let home = tempfile::tempdir().unwrap();
    std::fs::set_permissions(
        home.path(),
        std::os::unix::fs::PermissionsExt::from_mode(0o700),
    )
    .unwrap();
    std::fs::create_dir_all(home.path().join("scheduler")).unwrap();
    let root = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .canonicalize()
        .unwrap();
    let mut builder = AgentBuilder::new(AgentConfig::default());
    defaults::install(&mut builder);
    defaults::mock_hosts(&mut builder);
    dim_agent_scheduler::install_with_testing(
        &mut builder,
        dim_agent_scheduler::SchedulerTexts::default(),
        dim_agent_scheduler::testing::TestingOptions {
            holds: Arc::new(dim_agent_scheduler::testing::Holds::default()),
            clock: dim_agent_scheduler::testing::clock(home.path()),
            signals: dim_agent_scheduler::testing::signals(home.path()),
        },
    )
    .unwrap();
    let server = serve(
        builder,
        ServerConfig {
            startup_timeout: Duration::from_secs(60),
            database_path: Some(home.path().join("dimcode.sqlite")),
            product_home: Some(home.path().to_owned()),
            unix_path: Some(home.path().join("native.sock")),
            session_typescript: Some(SessionTypeScriptConfig {
                python: None,
                acquire: None,
                node: std::env::var_os("DIM_TEST_NODE")
                    .expect("DIM_TEST_NODE")
                    .into(),
                js_runtime: std::env::var_os("DIM_TEST_JS_RUNTIME")
                    .expect("DIM_TEST_JS_RUNTIME")
                    .into(),
                anchor: root.join("runtime/package.json"),
                rows: vec![json!({
                    "id": "schedule-jobs-fixture",
                    "name": root.join("runtime/fixtures/schedule-jobs.ts"),
                    "inject": ["scheduleJobs", "pluginFiles"],
                    "provides": {},
                    "config": {},
                })],
            }),
            ..Default::default()
        },
    )
    .await
    .unwrap();

    let mut client = dim_client::Client::connect(&dim_client::ConnectionConfig {
        endpoint: server.unix_path.clone().unwrap(),
        server: dim_client::Server {
            program: std::env::current_exe().unwrap(),
            embedded: false,
        },
        profile: None,
        client_kind: "cli",
        client_name: "scheduler-ts-test",
        protocol_version: 4,
    })
    .await
    .unwrap();

    let jobs = server
        .service::<ScheduleJobs>()
        .expect("Scheduler provides scheduleJobs");
    let never = CancellationToken::new();
    let verified = tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            let plugins = client.rpc("plugin.list", json!({})).await.unwrap();
            if let Some(row) = plugins["plugins"].as_array().and_then(|rows| {
                rows.iter()
                    .find(|row| row["name"] == "schedule-jobs-fixture")
            }) && row["status"] == "failed"
            {
                panic!("schedule-jobs-fixture failed: {row}");
            }
            let listed = jobs
                .list(JobListRequest::default(), cancelled_on(&never))
                .await
                .unwrap();
            let found = listed
                .jobs
                .iter()
                .any(|entry| entry.job.name == "ts-verified");
            if found {
                return listed;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("the TypeScript row completes its scheduleJobs flow");
    assert_eq!(
        verified.jobs.len(),
        1,
        "temporary job deleted and sentinel kept: {verified:?}"
    );
    assert_eq!(verified.jobs[0].job.name, "ts-verified");

    drop(client);
    server.shutdown();
    server.join().await.unwrap();
}
