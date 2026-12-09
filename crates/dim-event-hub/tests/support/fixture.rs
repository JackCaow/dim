#![allow(
    dead_code,
    reason = "shared EventHub test fixture keeps unused helper hooks"
)]
use super::wait_for;
use dim_agent_capabilities::file_storage::FileStoragePlugin;
use dim_agent_capabilities::host::{
    SessionFileError, SessionFileErrorCode, SessionFiles, SessionFilesService, StoredSessionFile,
};
use dim_agent_runtime::testing::MinimalHost;
use dim_agent_runtime::{AgentBuilder, AgentConfig, InputWrite, Names, PartRegistry};
use dim_agent_types::{AgentEvent, EventKind, InputMessageData, InputMode};
use dim_app_server::{
    CallRequest, DefaultBranchReply, ExistsReply, SessionRequest, Sessions, SessionsError,
    SessionsReply, SessionsTestBackend, plugin_files::PluginFilesPlugin,
};
use dim_event_hub::{
    DeclareRequest, EventHub, EventHubError, EventHubPlugin, InstanceState, TypeDeclaration,
};
use rutis::Ctx;
use rutis::host::{BoxFuture, CtxHost, DynPlugin, Effect, FiberView, Key, TypeKey};
use serde_json::{Value as Json, json};
use std::{
    collections::HashMap,
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, AtomicUsize, Ordering},
    },
};
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;

#[derive(Debug, Clone)]
pub struct InputCall {
    pub session_id: String,
    pub branch_id: String,
    pub mode: String,
    pub submission_id: String,
    pub text: String,
    pub key: Option<String>,
    pub retire: bool,
}

impl InputCall {
    pub fn key_use(&self) -> Option<&str> {
        self.key.as_ref()?;
        Some(if self.retire { "retire" } else { "live" })
    }
    pub fn key_name(&self) -> Option<&str> {
        self.key.as_deref()
    }
}

struct Inner {
    calls: Mutex<Vec<InputCall>>,
    failures: Mutex<HashMap<String, &'static str>>,
    refusals: Mutex<Vec<(String, &'static str)>>,
    transports: Mutex<Vec<String>>,
    accepted: Mutex<HashMap<String, (String, u64)>>,
    missing: Mutex<std::collections::HashSet<String>>,
    default_failures: Mutex<HashMap<String, &'static str>>,
    default_once: Mutex<HashMap<String, &'static str>>,
    defaults: AtomicUsize,
    lookups: AtomicUsize,
    sequence: AtomicU64,
    gate: Mutex<Option<Arc<Gate>>>,
}

#[derive(Clone)]
pub struct FakeSessions {
    inner: Arc<Inner>,
}

impl Default for FakeSessions {
    fn default() -> Self {
        Self {
            inner: Arc::new(Inner {
                calls: Mutex::new(Vec::new()),
                failures: Mutex::new(HashMap::new()),
                refusals: Mutex::new(Vec::new()),
                transports: Mutex::new(Vec::new()),
                accepted: Mutex::new(HashMap::new()),
                missing: Mutex::new(std::collections::HashSet::new()),
                default_failures: Mutex::new(HashMap::new()),
                default_once: Mutex::new(HashMap::new()),
                defaults: AtomicUsize::new(0),
                lookups: AtomicUsize::new(0),
                sequence: AtomicU64::new(0),
                gate: Mutex::new(None),
            }),
        }
    }
}

impl FakeSessions {
    pub fn calls(&self) -> Vec<InputCall> {
        self.inner.calls.lock().unwrap().clone()
    }
    pub fn clear(&self) {
        self.inner.calls.lock().unwrap().clear();
    }
    pub fn fail(&self, session: &str, code: &'static str) {
        self.inner
            .failures
            .lock()
            .unwrap()
            .insert(session.to_owned(), code);
    }
    pub fn accept(&self, session: &str) {
        self.inner.failures.lock().unwrap().remove(session);
    }
    pub fn fail_default(&self, session: &str, code: &'static str) {
        self.inner
            .default_failures
            .lock()
            .unwrap()
            .insert(session.to_owned(), code);
    }
    pub fn fail_default_once(&self, session: &str, code: &'static str) {
        self.inner
            .default_once
            .lock()
            .unwrap()
            .insert(session.to_owned(), code);
    }
    pub fn deleted(&self, session: &str) {
        self.inner
            .missing
            .lock()
            .unwrap()
            .insert(session.to_owned());
    }
    pub fn restored(&self, session: &str) {
        self.inner.missing.lock().unwrap().remove(session);
    }
    pub fn default_reads(&self) -> usize {
        self.inner.defaults.load(Ordering::SeqCst)
    }
    pub fn lookups(&self) -> usize {
        self.inner.lookups.load(Ordering::SeqCst)
    }
    pub fn refuse(&self, needle: &str, code: &'static str) {
        self.inner
            .refusals
            .lock()
            .unwrap()
            .push((needle.to_owned(), code));
    }
    pub fn fail_transport(&self, needle: &str) {
        self.inner
            .transports
            .lock()
            .unwrap()
            .push(needle.to_owned());
    }
    pub fn gate(&self) -> Arc<Gate> {
        self.install(Gate::default())
    }
    pub fn gate_live(&self) -> Arc<Gate> {
        self.install(Gate {
            live_only: true,
            ..Gate::default()
        })
    }
    fn install(&self, gate: Gate) -> Arc<Gate> {
        let gate = Arc::new(gate);
        *self.inner.gate.lock().unwrap() = Some(gate.clone());
        gate
    }
}

fn fixture_error(code: &str, message: &str) -> SessionsError {
    match code {
        "session_closed" => SessionsError::SessionClosed {
            message: message.to_owned(),
        },
        "branch_missing" => SessionsError::BranchMissing {
            message: message.to_owned(),
        },
        "branch_ended" => SessionsError::BranchEnded {
            message: message.to_owned(),
        },
        "reloading" => SessionsError::Reloading {
            message: message.to_owned(),
        },
        "rejected" => SessionsError::Rejected {
            message: message.to_owned(),
        },
        "ambiguous" => SessionsError::Ambiguous {
            message: message.to_owned(),
        },
        "publication_unknown" => SessionsError::PublicationUnknown {
            message: message.to_owned(),
        },
        other => SessionsError::Routed {
            name: "AgentError".into(),
            owner_code: Some(other.to_owned()),
            message: message.to_owned(),
            data: None,
            retryable: false,
        },
    }
}

fn fixture_event(id: String, sequence: u64) -> AgentEvent {
    AgentEvent {
        id,
        sequence,
        create_at: 0,
        tags: None,
        parent_call_id: None,
        kind: EventKind::InputMessage(InputMessageData::default()),
    }
}

impl SessionsTestBackend for FakeSessions {
    fn exists(&self, request: SessionRequest) -> BoxFuture<'_, SessionsReply<ExistsReply>> {
        let exists = !self
            .inner
            .missing
            .lock()
            .unwrap()
            .contains(&request.session_id);
        Box::pin(async move { SessionsReply::value(ExistsReply { exists }) })
    }

    fn default_branch_id(
        &self,
        request: SessionRequest,
    ) -> BoxFuture<'_, SessionsReply<DefaultBranchReply>> {
        self.inner.defaults.fetch_add(1, Ordering::SeqCst);
        let session = request.session_id;
        let failure = self
            .inner
            .default_once
            .lock()
            .unwrap()
            .remove(&session)
            .or_else(|| {
                self.inner
                    .default_failures
                    .lock()
                    .unwrap()
                    .get(&session)
                    .copied()
            })
            .or_else(|| {
                self.inner
                    .missing
                    .lock()
                    .unwrap()
                    .contains(&session)
                    .then_some("session_closed")
            });
        Box::pin(async move {
            if let Some(code) = failure {
                SessionsReply::err(fixture_error(
                    code,
                    "the Session's default branch was not read",
                ))
            } else {
                SessionsReply::value(DefaultBranchReply {
                    default_branch_id: "main".into(),
                })
            }
        })
    }

    fn call(&self, request: CallRequest) -> BoxFuture<'_, SessionsReply<Json>> {
        if request.service != "timelineContext" {
            let service = request.service;
            return Box::pin(async move {
                SessionsReply::err(SessionsError::NoService {
                    message: format!("the fixture sessions service does not route {service}"),
                    service,
                })
            });
        }
        let line_id = request.line_id.unwrap_or_default();
        let first = request.args.into_iter().next().unwrap_or(Json::Null);
        match request.method.as_str() {
            "waitPublished" => Box::pin(async move { SessionsReply::done() }),
            "lookup" => {
                self.inner.lookups.fetch_add(1, Ordering::SeqCst);
                let key = format!(
                    "{}|{}|{}",
                    request.session_id,
                    line_id,
                    first.as_str().unwrap_or_default()
                );
                let held = self.inner.accepted.lock().unwrap().get(&key).cloned();
                Box::pin(async move {
                    SessionsReply::value(match held {
                        Some((input_id, sequence)) => {
                            serde_json::to_value(fixture_event(input_id, sequence)).unwrap()
                        }
                        None => Json::Null,
                    })
                })
            }
            "input" => {
                let write = first;
                let call = InputCall {
                    session_id: request.session_id,
                    branch_id: line_id,
                    mode: write["mode"].as_str().unwrap_or_default().to_owned(),
                    submission_id: write["submission_id"]
                        .as_str()
                        .unwrap_or_default()
                        .to_owned(),
                    text: write["blocks"][0]["text"]
                        .as_str()
                        .unwrap_or_default()
                        .to_owned(),
                    key: write["blocks"][0]["key"].as_str().map(str::to_owned),
                    retire: write["blocks"][0]["retire"].as_bool() == Some(true),
                };
                let inner = self.inner.clone();
                let code = inner
                    .failures
                    .lock()
                    .unwrap()
                    .get(&call.session_id)
                    .copied()
                    .or_else(|| {
                        inner
                            .refusals
                            .lock()
                            .unwrap()
                            .iter()
                            .find(|(needle, _)| call.submission_id.contains(needle.as_str()))
                            .map(|(_, code)| *code)
                    });
                inner.calls.lock().unwrap().push(call.clone());
                if inner
                    .transports
                    .lock()
                    .unwrap()
                    .iter()
                    .any(|needle| call.submission_id.contains(needle.as_str()))
                {
                    return Box::pin(async move {
                        SessionsReply::err(SessionsError::Routed {
                            name: "BridgeError".into(),
                            owner_code: None,
                            message: "the fixture sessions link dropped".into(),
                            data: None,
                            retryable: false,
                        })
                    });
                }
                Box::pin(async move {
                    let gate = inner.gate.lock().unwrap().clone();
                    if let Some(gate) = gate
                        && gate.holds(&call)
                    {
                        gate.arrive();
                        gate.wait().await;
                        gate.leave();
                    }
                    match code {
                        None => {
                            let sequence = inner.sequence.fetch_add(1, Ordering::SeqCst) + 1;
                            let input_id = format!("input-{sequence}");
                            inner.accepted.lock().unwrap().insert(
                                format!(
                                    "{}|{}|{}",
                                    call.session_id, call.branch_id, call.submission_id
                                ),
                                (input_id.clone(), sequence),
                            );
                            let reply = InputWrite {
                                event: Arc::new(fixture_event(input_id, sequence)),
                                written: true,
                            };
                            SessionsReply::value(serde_json::to_value(&reply).unwrap())
                        }
                        Some(code) => {
                            SessionsReply::err(fixture_error(code, "refused by the fixture"))
                        }
                    }
                })
            }
            other => {
                let method = other.to_owned();
                Box::pin(async move {
                    SessionsReply::err(SessionsError::Failed {
                        message: format!("the fixture sessions service has no operation {method}"),
                    })
                })
            }
        }
    }
}

pub struct Gate {
    live_only: bool,
    in_flight: AtomicUsize,
    max: AtomicUsize,
    max_tx: watch::Sender<usize>,
    release: watch::Sender<bool>,
}

impl Default for Gate {
    fn default() -> Self {
        Self {
            live_only: false,
            in_flight: AtomicUsize::new(0),
            max: AtomicUsize::new(0),
            max_tx: watch::channel(0).0,
            release: watch::channel(false).0,
        }
    }
}

impl Gate {
    fn holds(&self, call: &InputCall) -> bool {
        !self.live_only || call.key_use() == Some("live")
    }
    fn arrive(&self) {
        let now = self.in_flight.fetch_add(1, Ordering::SeqCst) + 1;
        let _ = self.max_tx.send_if_modified(|max| {
            if now > *max {
                *max = now;
                true
            } else {
                false
            }
        });
    }
    async fn wait(&self) {
        let mut release = self.release.subscribe();
        while !*release.borrow() {
            if release.changed().await.is_err() {
                return;
            }
        }
    }
    fn leave(&self) {
        self.in_flight.fetch_sub(1, Ordering::SeqCst);
    }
    pub fn max(&self) -> usize {
        *self.max_tx.borrow()
    }
    pub fn max_watch(&self) -> watch::Receiver<usize> {
        self.max_tx.subscribe()
    }
    pub fn release(&self) {
        self.release.send_replace(true);
    }
}

#[derive(Default)]
pub struct ProducerState {
    installed: Mutex<Option<(Ctx, Key<EventHub>)>>,
    declaration: Mutex<Option<DeclareRequest>>,
    declares: AtomicUsize,
}

impl ProducerState {
    pub fn declare_on_find(&self, declaration: DeclareRequest) {
        *self.declaration.lock().unwrap() = Some(declaration);
    }
    pub fn declaration(&self) -> Option<DeclareRequest> {
        self.declaration.lock().unwrap().clone()
    }
    fn install(&self, ctx: Ctx, key: Key<EventHub>) {
        *self.installed.lock().unwrap() = Some((ctx, key));
    }
    pub fn ctx(&self) -> Ctx {
        self.installed.lock().unwrap().as_ref().unwrap().0.clone()
    }
    pub fn hub(&self) -> Option<Arc<EventHub>> {
        let installed = self.installed.lock().unwrap();
        let (ctx, key) = installed.as_ref()?;
        ctx.get_at(key)
    }
    pub fn declares(&self) -> usize {
        self.declares.load(Ordering::SeqCst)
    }
    pub async fn declare(
        &self,
        request: dim_event_hub::DeclareRequest,
    ) -> Result<(), EventHubError> {
        self.declares.fetch_add(1, Ordering::SeqCst);
        let hub = self
            .hub()
            .ok_or_else(|| EventHubError::no_caller_row("eventHub is not installed"))?;
        hub.declare(&self.ctx(), request).await
    }
    pub async fn publish(
        &self,
        request: dim_event_hub::PublishRequest,
    ) -> Result<Json, EventHubError> {
        let hub = self
            .hub()
            .ok_or_else(|| EventHubError::no_caller_row("eventHub is not installed"))?;
        let ctx = self.ctx();
        let receipt = match hub.publish(&ctx, request.clone()).await {
            Err(error) if error.code() == "unknown_source" => {
                let Some(declaration) = self.declaration() else {
                    return Err(error);
                };
                self.declare(declaration).await?;
                hub.publish(&ctx, request).await
            }
            outcome => outcome,
        }?;
        Ok(serde_json::to_value(&receipt).expect("a publish receipt serializes"))
    }
}

struct ProducerPart {
    name: String,
    state: Arc<ProducerState>,
    hub: Key<EventHub>,
}

impl DynPlugin for ProducerPart {
    fn name(&self) -> &str {
        &self.name
    }
    fn injects(&self) -> Vec<TypeKey> {
        Vec::new()
    }
    fn apply<'a>(&'a self, ctx: &'a Ctx) -> BoxFuture<'a, rutis::Result<Effect>> {
        Box::pin(async move {
            let state = self.state.clone();
            let key = self.hub.clone();
            {
                let state = state.clone();
                let key = key.clone();
                let listen_ctx = ctx.clone();
                ctx.listen::<dim_event_hub::Ready>().on(move |_, _| {
                    let state = state.clone();
                    let key = key.clone();
                    let ctx = listen_ctx.clone();
                    async move {
                        state.install(ctx.clone(), key);
                        if let Some(declaration) = state.declaration()
                            && let Err(error) = state.declare(declaration).await
                        {
                            tracing::warn!(%error, "the fixture producer could not declare");
                        }
                        Ok(None)
                    }
                })?;
            }
            state.install(ctx.clone(), key);
            if let Some(declaration) = state.declaration()
                && let Err(error) = state.declare(declaration).await
            {
                tracing::warn!(%error, "the fixture producer could not declare");
            }
            Ok(Effect::Done)
        })
    }
}

pub fn im_declaration() -> DeclareRequest {
    DeclareRequest {
        source: "im".into(),
        guide: "The IM guide.".into(),
        types: vec![TypeDeclaration {
            r#type: "im.message".into(),
            description: "An instant message".into(),
            mode: InputMode::Queue,
        }],
    }
}

pub struct Fixture {
    pub root: Ctx,
    pub dir: PathBuf,
    pub sessions: FakeSessions,
    pub producer: Arc<ProducerState>,
    hub: FiberView,
    hub_key: Key<EventHub>,
}

impl Fixture {
    fn face(&self) -> Arc<dim_event_hub::EventHub> {
        self.root
            .get::<dim_event_hub::EventHub>()
            .expect("EventHub provides its face")
    }

    pub async fn mount(dir: &Path) -> Self {
        Self::mount_with(dir, false).await
    }

    pub async fn mount_producer_first(dir: &Path) -> Self {
        Self::mount_with(dir, true).await
    }

    async fn mount_with(dir: &Path, producer_first: bool) -> Self {
        let dir = dir.canonicalize().unwrap();
        std::fs::create_dir_all(dir.join("eventhub")).unwrap();
        let root = Ctx::root().unwrap();
        (&root.plugin(FileStoragePlugin::new(vec![dir.clone()])))
            .await
            .unwrap();
        let mut catalog = dim_app_server::catalog();
        dim_agent_runtime::names::register::<EventHub>(&mut catalog, None);
        let build = rutis_loader::resolve::Build::default();
        let names = Names::copy(&catalog, &build);
        (&root.plugin(PluginFilesPlugin::new(&names, 0).unwrap()))
            .await
            .unwrap();
        root.provide_as::<PartRegistry>(Arc::new(PartRegistry::default()))
            .unwrap();
        root.provide_as::<dim_app_server::ProcessActivity>(Arc::default())
            .unwrap();
        let sessions = FakeSessions::default();
        root.provide_as::<Sessions>(Arc::new(Sessions::from_test_backend(Arc::new(
            sessions.clone(),
        ))))
        .unwrap();
        let producer = Arc::new(ProducerState::default());
        let state = Arc::new(InstanceState::default());
        let hub_key = names.key().unwrap();
        let hub = if producer_first {
            producer.declare_on_find(im_declaration());
            (&root.plugin(ProducerPart {
                name: "EventHubFixtureProducer".into(),
                state: producer.clone(),
                hub: hub_key.clone(),
            }))
                .await
                .unwrap();
            let hub = root.plugin(
                EventHubPlugin::new(
                    &names,
                    Arc::new(dim_event_hub::EventHubTexts::default()),
                    state.clone(),
                )
                .unwrap(),
            );
            (&hub).await.unwrap();
            hub
        } else {
            let hub = root.plugin(
                EventHubPlugin::new(
                    &names,
                    Arc::new(dim_event_hub::EventHubTexts::default()),
                    state.clone(),
                )
                .unwrap(),
            );
            (&hub).await.unwrap();
            (&root.plugin(ProducerPart {
                name: "EventHubFixtureProducer".into(),
                state: producer.clone(),
                hub: hub_key.clone(),
            }))
                .await
                .unwrap();
            hub
        };
        Self {
            root,
            dir,
            sessions,
            producer,
            hub,
            hub_key,
        }
    }

    pub async fn restart_hub(&self) {
        self.hub.restart().await.unwrap();
    }

    pub async fn producer_row(&self, name: &str) -> (Arc<ProducerState>, rutis::host::FiberView) {
        let state = Arc::new(ProducerState::default());
        let view = self.root.plugin(ProducerPart {
            name: name.to_owned(),
            state: state.clone(),
            hub: self.hub_key.clone(),
        });
        (&view).await.unwrap();
        (state, view)
    }

    pub fn subscriptions(&self, session: Option<&str>) -> Vec<Json> {
        let reply = self.face().list(dim_event_hub::ListSubscriptionsRequest {
            session_id: session.map(str::to_owned),
        });
        serde_json::to_value(&reply).unwrap()["subscriptions"]
            .as_array()
            .cloned()
            .unwrap_or_default()
    }

    pub async fn subscribe(
        &self,
        session: &str,
        types: &[&str],
        mode: Option<&str>,
    ) -> Result<String, EventHubError> {
        let reply = self
            .face()
            .subscribe(dim_event_hub::SubscribeRequest {
                origin: dim_event_hub::Origin::Client,
                types: types.iter().map(|pattern| (*pattern).to_owned()).collect(),
                matches: None,
                target: dim_event_hub::SubscribeTarget {
                    session_id: session.to_owned(),
                    branch_id: Some("main".into()),
                },
                mode: mode.and_then(|mode| serde_json::from_value(json!(mode)).ok()),
            })
            .await?;
        Ok(reply.subscription_id)
    }

    pub async fn subscribe_with_matches(
        &self,
        session: &str,
        types: &[&str],
        matches: Option<std::collections::BTreeMap<String, String>>,
    ) -> Result<String, EventHubError> {
        let reply = self
            .face()
            .subscribe(dim_event_hub::SubscribeRequest {
                origin: dim_event_hub::Origin::Client,
                types: types.iter().map(|pattern| (*pattern).to_owned()).collect(),
                matches,
                target: dim_event_hub::SubscribeTarget {
                    session_id: session.to_owned(),
                    branch_id: Some("main".into()),
                },
                mode: None,
            })
            .await?;
        Ok(reply.subscription_id)
    }

    pub async fn unsubscribe(&self, subscription_id: &str) -> Result<(), EventHubError> {
        let session_id = self
            .subscriptions(None)
            .into_iter()
            .find(|subscription| subscription["id"] == json!(subscription_id))
            .and_then(|subscription| {
                subscription["target"]["sessionId"]
                    .as_str()
                    .map(str::to_owned)
            })
            .ok_or_else(|| {
                EventHubError::subscription_unknown(format!("no subscription {subscription_id}"))
            })?;
        self.face()
            .unsubscribe(dim_event_hub::UnsubscribeRequest {
                session_id,
                subscription_id: subscription_id.to_owned(),
            })
            .await
    }

    pub fn file(&self) -> PathBuf {
        self.dir.join("eventhub/subscriptions.json")
    }

    pub fn block_writes(&self) -> BlockedWrites {
        let directory = self.dir.join("eventhub");
        std::fs::create_dir_all(&directory).unwrap();
        let before = std::fs::metadata(&directory)
            .map(|metadata| metadata.permissions())
            .ok();
        if let Some(permissions) = &before {
            use std::os::unix::fs::PermissionsExt;
            let mut read_only = permissions.clone();
            read_only.set_mode(0o500);
            std::fs::set_permissions(&directory, read_only).unwrap();
        }
        BlockedWrites { directory, before }
    }
}

pub struct BlockedWrites {
    directory: PathBuf,
    before: Option<std::fs::Permissions>,
}

impl Drop for BlockedWrites {
    fn drop(&mut self) {
        if let Some(before) = self.before.take() {
            let _ = std::fs::set_permissions(&self.directory, before);
        }
    }
}

pub fn directory() -> tempfile::TempDir {
    let directory = tempfile::tempdir().unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(directory.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
    }
    directory
}

pub struct LoaderFixture {
    pub host: MinimalHost,
    pub sessions: FakeSessions,
    pub producer: Arc<ProducerState>,
    dir: tempfile::TempDir,
}

impl LoaderFixture {
    pub async fn mount() -> Self {
        Self::mount_with_session_files(None).await
    }

    pub async fn mount_with_session_files(
        session_files: Option<Arc<dyn SessionFilesService>>,
    ) -> Self {
        let dir = directory();
        let path = dir.path().canonicalize().unwrap();
        std::fs::create_dir_all(path.join("eventhub")).unwrap();
        let mut builder = AgentBuilder::new(AgentConfig::default());
        *builder.catalog_mut() = dim_app_server::catalog();
        builder
            .plugin(|names| Ok(Box::new(PluginFilesPlugin::new(names, 0)?) as Box<dyn DynPlugin>));
        dim_event_hub::install(&mut builder);
        let producer = Arc::new(ProducerState::default());
        let part = producer.clone();
        builder.plugin(move |names| {
            Ok(Box::new(ProducerPart {
                name: "EventHubFixtureProducer".into(),
                state: part.clone(),
                hub: names.key::<EventHub>()?,
            }) as Box<dyn DynPlugin>)
        });
        let sessions = FakeSessions::default();
        let fake = sessions.clone();
        let path = path.clone();
        let host = MinimalHost::start_with(&builder, move |root, _| {
            root.plugin(FileStoragePlugin::new(vec![path.clone()]));
            root.provide_as::<dim_app_server::ProcessActivity>(Arc::default())
                .map_err(dim_agent_runtime::AgentError::from)?;
            root.provide_as::<Sessions>(Arc::new(Sessions::from_test_backend(Arc::new(
                fake.clone(),
            ))))
            .map_err(dim_agent_runtime::AgentError::from)?;
            if let Some(session_files) = session_files {
                root.provide_as::<SessionFiles>(Arc::new(SessionFiles(session_files)))
                    .map_err(dim_agent_runtime::AgentError::from)?;
            }
            Ok(())
        })
        .await
        .expect("the loader host assembles");
        wait_for("the eventHub service", || producer.hub().is_some()).await;
        Self {
            host,
            sessions,
            producer,
            dir,
        }
    }

    fn face(&self) -> Arc<dim_event_hub::EventHub> {
        self.host
            .root()
            .get::<dim_event_hub::EventHub>()
            .expect("EventHub provides its face")
    }

    pub async fn subscribe(
        &self,
        session: &str,
        types: &[&str],
        mode: Option<&str>,
    ) -> Result<String, EventHubError> {
        let reply = self
            .face()
            .subscribe(dim_event_hub::SubscribeRequest {
                origin: dim_event_hub::Origin::Client,
                types: types.iter().map(|pattern| (*pattern).to_owned()).collect(),
                matches: None,
                target: dim_event_hub::SubscribeTarget {
                    session_id: session.to_owned(),
                    branch_id: Some("main".into()),
                },
                mode: mode.and_then(|mode| serde_json::from_value(json!(mode)).ok()),
            })
            .await?;
        Ok(reply.subscription_id)
    }

    pub async fn subscribe_with_matches(
        &self,
        session: &str,
        types: &[&str],
        matches: Option<std::collections::BTreeMap<String, String>>,
    ) -> Result<String, EventHubError> {
        let reply = self
            .face()
            .subscribe(dim_event_hub::SubscribeRequest {
                origin: dim_event_hub::Origin::Client,
                types: types.iter().map(|pattern| (*pattern).to_owned()).collect(),
                matches,
                target: dim_event_hub::SubscribeTarget {
                    session_id: session.to_owned(),
                    branch_id: Some("main".into()),
                },
                mode: None,
            })
            .await?;
        Ok(reply.subscription_id)
    }

    pub async fn unsubscribe(&self, subscription_id: &str) -> Result<(), EventHubError> {
        let session_id = self
            .subscriptions(None)
            .into_iter()
            .find(|subscription| subscription["id"] == json!(subscription_id))
            .and_then(|subscription| {
                subscription["target"]["sessionId"]
                    .as_str()
                    .map(str::to_owned)
            })
            .ok_or_else(|| {
                EventHubError::subscription_unknown(format!("no subscription {subscription_id}"))
            })?;
        self.face()
            .unsubscribe(dim_event_hub::UnsubscribeRequest {
                session_id,
                subscription_id: subscription_id.to_owned(),
            })
            .await
    }

    pub fn subscriptions(&self, session: Option<&str>) -> Vec<Json> {
        let reply = self.face().list(dim_event_hub::ListSubscriptionsRequest {
            session_id: session.map(str::to_owned),
        });
        serde_json::to_value(&reply).unwrap()["subscriptions"]
            .as_array()
            .cloned()
            .unwrap_or_default()
    }

    pub async fn session_deleted(&self, session: &str) {
        self.host
            .root()
            .parallel(dim_app_server::SessionDeleted {
                agent_id: "fixture-agent".into(),
                session_id: session.to_owned(),
            })
            .await
            .unwrap();
    }

    pub fn file(&self) -> PathBuf {
        self.dir.path().join("eventhub/subscriptions.json")
    }
}

pub struct FailingSessionFiles;

fn failed() -> SessionFileError {
    SessionFileError {
        code: SessionFileErrorCode::Storage,
        message: "the fixture refuses every file".into(),
    }
}

impl SessionFilesService for FailingSessionFiles {
    fn put(
        &self,
        _: String,
        _: String,
        _: Vec<u8>,
        _: CancellationToken,
    ) -> std::pin::Pin<
        Box<
            dyn std::future::Future<Output = Result<StoredSessionFile, SessionFileError>>
                + Send
                + '_,
        >,
    > {
        Box::pin(async { Err(failed()) })
    }
    fn register(
        &self,
        _: String,
        _: PathBuf,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<(), SessionFileError>> + Send + '_>,
    > {
        Box::pin(async { Err(failed()) })
    }
    fn owns(
        &self,
        _: String,
        _: PathBuf,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<bool, SessionFileError>> + Send + '_>,
    > {
        Box::pin(async { Err(failed()) })
    }
    fn owned_paths(
        &self,
        _: String,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<Vec<PathBuf>, SessionFileError>> + Send + '_>,
    > {
        Box::pin(async { Err(failed()) })
    }
}

#[derive(Default)]
pub struct CountingSessionFiles {
    puts: Mutex<Vec<(String, String)>>,
}

impl CountingSessionFiles {
    pub fn puts(&self) -> Vec<(String, String)> {
        self.puts.lock().unwrap().clone()
    }
}

impl SessionFilesService for CountingSessionFiles {
    fn put(
        &self,
        session_id: String,
        name: String,
        content: Vec<u8>,
        _: CancellationToken,
    ) -> std::pin::Pin<
        Box<
            dyn std::future::Future<Output = Result<StoredSessionFile, SessionFileError>>
                + Send
                + '_,
        >,
    > {
        self.puts
            .lock()
            .unwrap()
            .push((session_id.clone(), name.clone()));
        let bytes = content.len() as u64;
        Box::pin(async move {
            Ok(StoredSessionFile {
                file_id: format!("file-{session_id}-{name}"),
                path: PathBuf::from(format!("/{session_id}/{name}")),
                bytes,
            })
        })
    }
    fn register(
        &self,
        _: String,
        _: PathBuf,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<(), SessionFileError>> + Send + '_>,
    > {
        Box::pin(async { Ok(()) })
    }
    fn owns(
        &self,
        _: String,
        _: PathBuf,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<bool, SessionFileError>> + Send + '_>,
    > {
        Box::pin(async { Ok(false) })
    }
    fn owned_paths(
        &self,
        _: String,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<Vec<PathBuf>, SessionFileError>> + Send + '_>,
    > {
        Box::pin(async { Ok(Vec::new()) })
    }
}
