#![allow(
    dead_code,
    reason = "shared Goal part fixture keeps unused helper hooks"
)]
use dim_agent_capabilities::host::ToolExecutionContext;
use dim_agent_capabilities::methods::RpcError;
use dim_agent_capabilities::timeline_tree::{TimelineTree, TreeTestExt};
use dim_agent_capabilities::{
    defaults,
    file_storage::FileStoragePlugin,
    methods::SessionMethods,
    prompt_guide::{GuideComposeRequest, GuideEntries, PromptGuidePlugin},
    timeline_tree::{TimelineTreePlugin, TreeTimelinePlugin},
    tool_registry::{ToolRegistry, ToolRegistryPlugin},
};
use dim_agent_runtime::LoopPhase;
use dim_agent_runtime::testing::MinimalHost;
use dim_agent_runtime::testing::SessionLines;
use dim_agent_runtime::{
    AgentBuilder, AgentConfig, AgentError, BoxFuture, BranchLifecycle, BranchOptions, Dispatcher,
    Feature, LoopSnapshot, MemoryTimelineStore, Names, PublishCallback, Session, SessionConfig,
    StoredBranch, StoredEvent, Timeline, TimelineKey, TimelineQueryDirection, TimelineStore,
    TimelineTrace,
};
use dim_agent_types::{
    AgentEvent, BranchSource, DeltaData, EventKind, InputBlock, InputMessageData, InputMode,
    StepData, ToolCall, ToolDefinition, ToolResult,
};
use dim_app_server::settings::{Settings, SettingsPlugin};
use rutis::Ctx;
use rutis::host::{CtxHost, DynPlugin, Effect, Key, TypeKey};
use rutis_loader::resolve::Build;
use serde_json::Value;
use std::{
    collections::{HashMap, HashSet, VecDeque},
    path::PathBuf,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio_util::sync::CancellationToken;

#[derive(Default)]
pub struct Probe {
    timelines: Mutex<HashMap<String, Arc<Timeline>>>,
    commands: Mutex<HashMap<String, Arc<TimelineTree>>>,
    dispatchers: Mutex<HashMap<String, Arc<Dispatcher>>>,
    tools: Mutex<Option<Arc<ToolRegistry>>>,
    guide: Mutex<Option<Arc<GuideEntries>>>,
    store: Mutex<Option<Arc<dyn TimelineStore>>>,
    fail_state: Arc<Mutex<Option<tokio::sync::oneshot::Sender<()>>>>,
    failed_states: Arc<AtomicUsize>,
    loops: Mutex<HashMap<String, tokio::sync::watch::Sender<LoopSnapshot>>>,
}

impl Probe {
    pub fn timeline(&self, branch: &str) -> Arc<Timeline> {
        self.timelines
            .lock()
            .unwrap()
            .get(branch)
            .cloned()
            .unwrap_or_else(|| panic!("branch {branch} has no Timeline"))
    }
    pub fn has(&self, branch: &str) -> bool {
        self.timelines.lock().unwrap().contains_key(branch)
    }
    pub fn commands(&self, branch: &str) -> Arc<TimelineTree> {
        self.commands
            .lock()
            .unwrap()
            .get(branch)
            .cloned()
            .unwrap_or_else(|| panic!("branch {branch} has no TimelineTree"))
    }
    pub fn dispatcher(&self, branch: &str) -> Arc<Dispatcher> {
        self.dispatchers
            .lock()
            .unwrap()
            .get(branch)
            .cloned()
            .unwrap_or_else(|| panic!("branch {branch} has no Dispatcher"))
    }
    pub fn tools(&self) -> Arc<ToolRegistry> {
        self.tools.lock().unwrap().clone().expect("ToolRegistry")
    }
    pub fn guide(&self) -> Arc<GuideEntries> {
        self.guide.lock().unwrap().clone().expect("GuideEntries")
    }
    pub fn store(&self) -> Arc<dyn TimelineStore> {
        self.store.lock().unwrap().clone().expect("TimelineStore")
    }
    pub fn fail_next_state(&self) -> tokio::sync::oneshot::Receiver<()> {
        let (fired, wait) = tokio::sync::oneshot::channel();
        *self.fail_state.lock().unwrap() = Some(fired);
        wait
    }
    pub fn failed_states(&self) -> usize {
        self.failed_states.load(Ordering::SeqCst)
    }
    pub fn set_running(&self, branch: &str, running: bool) {
        let loops = self.loops.lock().unwrap();
        let sender = loops
            .get(branch)
            .unwrap_or_else(|| panic!("branch {branch} has a Loop"));
        sender.send_replace(LoopSnapshot {
            phase: if running {
                LoopPhase::Running
            } else {
                LoopPhase::Idle
            },
            turn_id: running.then(|| "turn".to_owned()),
        });
    }
}

struct ProbeSession {
    probe: Arc<Probe>,
    tools: Key<ToolRegistry>,
    guide: Key<GuideEntries>,
    store: Key<dyn TimelineStore>,
}
impl ProbeSession {
    fn new(names: &Names<'_>, probe: Arc<Probe>) -> rutis::Result<Self> {
        Ok(Self {
            probe,
            tools: names.key()?,
            guide: names.key()?,
            store: names.key()?,
        })
    }
}
impl DynPlugin for ProbeSession {
    fn name(&self) -> &str {
        "GoalProbeSession"
    }
    fn injects(&self) -> Vec<TypeKey> {
        vec![self.tools.erase(), self.guide.erase(), self.store.erase()]
    }
    fn apply<'a>(&'a self, ctx: &'a Ctx) -> BoxFuture<'a, rutis::Result<Effect>> {
        Box::pin(async move {
            let tools = ctx.require_at(&self.tools)?;
            let guide = ctx.require_at(&self.guide)?;
            let store = ctx.require_at(&self.store)?;
            *self.probe.tools.lock().unwrap() = Some(tools);
            *self.probe.guide.lock().unwrap() = Some(guide);
            *self.probe.store.lock().unwrap() = Some(store);
            Ok(Effect::Done)
        })
    }
}

struct ProbeBranch {
    probe: Arc<Probe>,
    timeline: Key<Timeline>,
    commands: Key<TimelineTree>,
    dispatcher: Key<Dispatcher>,
    identity: Key<BranchLifecycle>,
}
impl ProbeBranch {
    fn new(names: &Names<'_>, probe: Arc<Probe>) -> rutis::Result<Self> {
        Ok(Self {
            probe,
            timeline: names.key()?,
            commands: names.key()?,
            dispatcher: names.key()?,
            identity: names.key()?,
        })
    }
}
impl DynPlugin for ProbeBranch {
    fn name(&self) -> &str {
        "GoalProbeBranch"
    }
    fn injects(&self) -> Vec<TypeKey> {
        vec![
            self.timeline.erase(),
            self.commands.erase(),
            self.dispatcher.erase(),
            self.identity.erase(),
        ]
    }
    fn apply<'a>(&'a self, ctx: &'a Ctx) -> BoxFuture<'a, rutis::Result<Effect>> {
        Box::pin(async move {
            let timeline = ctx.require_at(&self.timeline)?;
            let commands = ctx.require_at(&self.commands)?;
            let dispatcher = ctx.require_at(&self.dispatcher)?;
            let identity = ctx.require_at(&self.identity)?;
            let probe = self.probe.clone();
            timeline.before(
                ctx,
                "GoalProbeFailState",
                &["input/message"],
                move |mut draft| {
                    let EventKind::InputMessage(data) = &mut draft.kind else {
                        return Ok(draft);
                    };
                    if probe.fail_state.lock().unwrap().is_none() {
                        return Ok(draft);
                    }
                    for block in &mut data.blocks {
                        let InputBlock::Raw { text, .. } = block;
                        if !text.contains(r#"kind="state" status="paused""#) {
                            continue;
                        }
                        *text = text.replace(
                            r#"kind="state" status="paused""#,
                            r#"kind="state" status="active""#,
                        );
                        if let Some(fired) = probe.fail_state.lock().unwrap().take() {
                            probe.failed_states.fetch_add(1, Ordering::SeqCst);
                            let _ = fired.send(());
                        }
                        break;
                    }
                    Ok(draft)
                },
            )?;
            let mut timelines = self.probe.timelines.lock().unwrap();
            timelines.insert(identity.identity().branch_id.clone(), timeline);
            self.probe
                .commands
                .lock()
                .unwrap()
                .insert(identity.identity().branch_id.clone(), commands);
            self.probe
                .dispatchers
                .lock()
                .unwrap()
                .insert(identity.identity().branch_id.clone(), dispatcher);
            Ok(Effect::Done)
        })
    }
}

pub(crate) struct LoopFaceStub {
    watch: tokio::sync::watch::Sender<LoopSnapshot>,
    unloading: CancellationToken,
}

#[rutis::service(name = "agentLoop")]
impl LoopFaceStub {
    pub fn state(&self) -> LoopSnapshot {
        self.watch.borrow().clone()
    }

    #[allow(
        clippy::type_complexity,
        reason = "rutis::service parses the raw callback type syntax"
    )]
    pub async fn observe(
        &self,
        listener: Arc<
            dyn Fn(LoopSnapshot) -> BoxFuture<'static, std::result::Result<(), rutis::Error>>
                + Send
                + Sync,
        >,
        cancelled: Arc<
            dyn Fn() -> BoxFuture<'static, std::result::Result<(), rutis::Error>> + Send + Sync,
        >,
    ) {
        let mut rx = self.watch.subscribe();
        let cancel_fut = cancelled();
        tokio::pin!(cancel_fut);
        loop {
            let snapshot = rx.borrow_and_update().clone();
            tokio::select! {
                biased;
                _ = self.unloading.cancelled() => return,
                _ = &mut cancel_fut => return,
                result = listener(snapshot) => {
                    if result.is_err() {
                        return;
                    }
                }
            }
            tokio::select! {
                biased;
                _ = self.unloading.cancelled() => return,
                _ = &mut cancel_fut => return,
                changed = rx.changed() => {
                    if changed.is_err() {
                        return;
                    }
                }
            }
        }
    }
}

fn provide_loop_face(
    ctx: &Ctx,
    branch: rutis::host::InstanceId,
    watch: tokio::sync::watch::Sender<LoopSnapshot>,
) -> rutis::Result<()> {
    ctx.provide_at(
        Key::<LoopFaceStub>::of().instance(branch),
        Arc::new(LoopFaceStub {
            watch,
            unloading: ctx.cancellation_token(),
        }),
    )?;
    Ok(())
}

struct LoopStub {
    branch: rutis::host::InstanceId,
    watch: tokio::sync::watch::Sender<LoopSnapshot>,
}
impl LoopStub {
    fn new(names: &Names<'_>) -> rutis::Result<Self> {
        Ok(Self {
            branch: names.instance(dim_agent_runtime::BRANCH_GROUP)?,
            watch: tokio::sync::watch::channel(LoopSnapshot::default()).0,
        })
    }
}
impl DynPlugin for LoopStub {
    fn name(&self) -> &str {
        "GoalLoopStub"
    }
    fn injects(&self) -> Vec<TypeKey> {
        Vec::new()
    }
    fn apply<'a>(&'a self, ctx: &'a Ctx) -> BoxFuture<'a, rutis::Result<Effect>> {
        Box::pin(async move {
            provide_loop_face(ctx, self.branch, self.watch.clone())?;
            Ok(Effect::Done)
        })
    }
}

struct ControllableLoopStub {
    identity: Key<BranchLifecycle>,
    branch: rutis::host::InstanceId,
    watch: tokio::sync::watch::Sender<LoopSnapshot>,
    probe: Arc<Probe>,
}
impl ControllableLoopStub {
    fn new(names: &Names<'_>, probe: Arc<Probe>) -> rutis::Result<Self> {
        Ok(Self {
            identity: names.key()?,
            branch: names.instance(dim_agent_runtime::BRANCH_GROUP)?,
            watch: tokio::sync::watch::channel(LoopSnapshot::default()).0,
            probe,
        })
    }
}
impl DynPlugin for ControllableLoopStub {
    fn name(&self) -> &str {
        "GoalControllableLoop"
    }
    fn injects(&self) -> Vec<TypeKey> {
        vec![self.identity.erase()]
    }
    fn apply<'a>(&'a self, ctx: &'a Ctx) -> BoxFuture<'a, rutis::Result<Effect>> {
        Box::pin(async move {
            let identity = ctx.require_at(&self.identity)?;
            self.probe
                .loops
                .lock()
                .unwrap()
                .insert(identity.identity().branch_id.clone(), self.watch.clone());
            provide_loop_face(ctx, self.branch, self.watch.clone())?;
            Ok(Effect::Done)
        })
    }
}

pub struct Seed {
    root: Ctx,
    store: Arc<dyn TimelineStore>,
    session: String,
    timelines: HashMap<String, Arc<Timeline>>,
}

impl Seed {
    pub fn append(&mut self, branch: &str, kind: EventKind) -> Arc<AgentEvent> {
        let timeline = self.timelines.entry(branch.to_owned()).or_insert_with(|| {
            Arc::new(Timeline::new(
                self.root.clone(),
                TimelineKey {
                    session_id: self.session.clone(),
                    branch_id: branch.to_owned(),
                },
                vec![],
                self.store.clone(),
            ))
        });
        timeline
            .append(kind.into())
            .unwrap_or_else(|error| panic!("seeding {branch}: {error}"))
    }

    pub fn append_batch(&mut self, branch: &str, kinds: Vec<EventKind>) -> Vec<Arc<AgentEvent>> {
        let timeline = self.timelines.entry(branch.to_owned()).or_insert_with(|| {
            Arc::new(Timeline::new(
                self.root.clone(),
                TimelineKey {
                    session_id: self.session.clone(),
                    branch_id: branch.to_owned(),
                },
                vec![],
                self.store.clone(),
            ))
        });
        timeline
            .append_batch_registered(kinds.into_iter().map(EventKind::into).collect(), |_| Ok(()))
            .unwrap_or_else(|error| panic!("seeding a batch on {branch}: {error}"))
    }

    pub async fn finish(self) {
        for timeline in self.timelines.values() {
            let through = timeline.committed();
            let _ = timeline.published(through).await;
            assert!(
                timeline.publication_state().published >= through,
                "all seeded batches publish before restore"
            );
        }
        let _ = self.root.shutdown().await;
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct Read {
    pub select: dim_agent_runtime::QuerySelect,
    pub branch: String,
    pub kinds: Vec<String>,
    pub direction: TimelineQueryDirection,
    pub from: u64,
    pub through: u64,
    pub limit: u64,
}

#[derive(Default)]
pub struct RefusingStore {
    memory: MemoryTimelineStore,
    armed: AtomicBool,
    branch: Mutex<Option<String>>,
    refused: AtomicUsize,
    reads: Mutex<Vec<Read>>,
}

impl RefusingStore {
    pub fn arm(&self, branch: &str) {
        *self.branch.lock().unwrap() = Some(branch.to_owned());
        self.armed.store(true, Ordering::SeqCst);
    }

    pub fn disarm(&self) {
        self.armed.store(false, Ordering::SeqCst);
    }

    pub fn refused(&self) -> usize {
        self.refused.load(Ordering::SeqCst)
    }

    pub fn reads(&self) -> Vec<Read> {
        self.reads.lock().unwrap().clone()
    }
}

fn query_kinds(filter: Option<&dim_agent_runtime::QueryFilter>) -> Vec<String> {
    use dim_agent_runtime::{QueryFilter, QueryOperand};
    match filter {
        Some(QueryFilter::Compare {
            left: QueryOperand::Field { path },
            comparison: dim_agent_runtime::QueryComparison::Eq,
            right: QueryOperand::Value { value },
        }) if path == "kind" => value.as_str().into_iter().map(str::to_owned).collect(),
        Some(QueryFilter::In {
            value: QueryOperand::Field { path },
            values,
        }) if path == "kind" => values
            .iter()
            .map(|value| value.as_str().unwrap().to_owned())
            .collect(),
        Some(QueryFilter::And { conditions }) | Some(QueryFilter::Or { conditions }) => conditions
            .iter()
            .flat_map(|condition| query_kinds(Some(condition)))
            .collect(),
        _ => vec![],
    }
}

impl TimelineStore for RefusingStore {
    fn query<'a>(
        &'a self,
        scope: &'a dim_agent_runtime::TimelineReadScope,
        query: &'a dim_agent_runtime::QuerySpec,
        page: Option<&'a dim_agent_runtime::QueryPage>,
    ) -> dim_agent_runtime::BoxFuture<'a, dim_agent_runtime::Result<dim_agent_runtime::QueryResult>>
    {
        let kinds = query_kinds(query.filter.as_ref());
        let direction = query
            .order_by
            .first()
            .map_or(TimelineQueryDirection::Ascending, |order| order.direction);
        self.reads.lock().unwrap().push(Read {
            select: query.select.clone(),
            branch: scope.key.branch_id.clone(),
            kinds: kinds.clone(),
            direction,
            from: scope.segments.first().map_or(1, |segment| segment.from),
            through: scope.through,
            limit: page.map_or(0, |page| page.limit.get()),
        });
        if self.armed.load(Ordering::SeqCst)
            && self.branch.lock().unwrap().as_deref() == Some(scope.key.branch_id.as_str())
            && kinds == ["input/message"]
            && direction == TimelineQueryDirection::Descending
        {
            self.refused.fetch_add(1, Ordering::SeqCst);
            return Box::pin(async {
                Err(AgentError::Storage("the inherited read was refused".into()))
            });
        }
        self.memory.query(scope, query, page)
    }

    fn create_session<'a>(
        &'a self,
        session_id: &'a str,
        config: &'a SessionConfig,
    ) -> BoxFuture<'a, dim_agent_runtime::Result<()>> {
        self.memory.create_session(session_id, config)
    }
    fn rollback_session<'a>(
        &'a self,
        session_id: &'a str,
    ) -> BoxFuture<'a, dim_agent_runtime::Result<()>> {
        self.memory.rollback_session(session_id)
    }
    fn release_session<'a>(
        &'a self,
        session_id: &'a str,
    ) -> BoxFuture<'a, dim_agent_runtime::Result<()>> {
        self.memory.release_session(session_id)
    }
    fn session_config<'a>(
        &'a self,
        session_id: &'a str,
    ) -> BoxFuture<'a, dim_agent_runtime::Result<Option<SessionConfig>>> {
        self.memory.session_config(session_id)
    }
    fn branches<'a>(
        &'a self,
        session_id: &'a str,
    ) -> BoxFuture<'a, dim_agent_runtime::Result<Vec<StoredBranch>>> {
        self.memory.branches(session_id)
    }
    fn head<'a>(&'a self, key: &'a TimelineKey) -> BoxFuture<'a, dim_agent_runtime::Result<u64>> {
        self.memory.head(key)
    }
    fn append(
        &self,
        key: TimelineKey,
        events: Vec<StoredEvent>,
        publish: PublishCallback,
    ) -> dim_agent_runtime::Result<()> {
        self.memory.append(key, events, publish)
    }
    fn batch_end<'a>(
        &'a self,
        key: &'a TimelineKey,
        sequence: u64,
    ) -> BoxFuture<'a, dim_agent_runtime::Result<()>> {
        self.memory.batch_end(key, sequence)
    }

    fn trace<'a>(
        &'a self,
        key: &'a TimelineKey,
        sequence: u64,
    ) -> BoxFuture<'a, dim_agent_runtime::Result<Option<TimelineTrace>>> {
        self.memory.trace(key, sequence)
    }
}

#[derive(Default)]
pub struct GatedStore {
    memory: MemoryTimelineStore,
    entered: Mutex<Option<tokio::sync::oneshot::Sender<()>>>,
    release: Mutex<Option<tokio::sync::oneshot::Receiver<()>>>,
    published: Mutex<
        Option<(
            tokio::sync::oneshot::Sender<()>,
            tokio::sync::oneshot::Receiver<()>,
        )>,
    >,
    state: Arc<Mutex<Option<StateHold>>>,
    read: Mutex<Option<ReadHold>>,
    fail_read: AtomicBool,
}

struct ReadHold {
    kinds: Vec<String>,
    not_branch: Option<String>,
    entered: tokio::sync::oneshot::Sender<()>,
    release: tokio::sync::oneshot::Receiver<()>,
}

struct StateHold {
    after: Option<u64>,
    entered: Option<tokio::sync::oneshot::Sender<()>>,
    release: Option<tokio::sync::oneshot::Receiver<()>>,
    triggered: bool,
    released: bool,
    queue: VecDeque<Box<dyn FnOnce() + Send>>,
}

impl StateHold {
    fn matches(&self, events: &[StoredEvent]) -> bool {
        events.iter().any(|stored| {
            let EventKind::InputMessage(data) = &stored.event.kind else {
                return false;
            };
            data.blocks.iter().any(|block| {
                let InputBlock::Raw { text, .. } = block;
                if !text.contains(r#"kind="state""#) {
                    return false;
                }
                self.after
                    .is_none_or(|after| text.contains(&format!(r#"after="{after}""#)))
            })
        })
    }
}

impl GatedStore {
    pub fn fail_restore(&self) {
        self.fail_read.store(true, Ordering::SeqCst);
    }

    pub fn gate(
        &self,
    ) -> (
        tokio::sync::oneshot::Receiver<()>,
        tokio::sync::oneshot::Sender<()>,
    ) {
        let (entered, waiting) = tokio::sync::oneshot::channel();
        let (release, held) = tokio::sync::oneshot::channel();
        *self.entered.lock().unwrap() = Some(entered);
        *self.release.lock().unwrap() = Some(held);
        (waiting, release)
    }

    pub fn hold_continuation(
        &self,
    ) -> (
        tokio::sync::oneshot::Receiver<()>,
        tokio::sync::oneshot::Sender<()>,
    ) {
        let (entered, written) = tokio::sync::oneshot::channel();
        let (release, held) = tokio::sync::oneshot::channel();
        *self.published.lock().unwrap() = Some((entered, held));
        (written, release)
    }

    pub fn hold_state(
        &self,
        after: Option<u64>,
    ) -> (
        tokio::sync::oneshot::Receiver<()>,
        tokio::sync::oneshot::Sender<()>,
    ) {
        let (entered, written) = tokio::sync::oneshot::channel();
        let (release, held) = tokio::sync::oneshot::channel();
        *self.state.lock().unwrap() = Some(StateHold {
            after,
            entered: Some(entered),
            release: Some(held),
            triggered: false,
            released: false,
            queue: VecDeque::new(),
        });
        (written, release)
    }

    pub fn hold_query(
        &self,
        kind: &str,
    ) -> (
        tokio::sync::oneshot::Receiver<()>,
        tokio::sync::oneshot::Sender<()>,
    ) {
        self.hold_read(&[kind])
    }

    pub fn hold_read(
        &self,
        kinds: &[&str],
    ) -> (
        tokio::sync::oneshot::Receiver<()>,
        tokio::sync::oneshot::Sender<()>,
    ) {
        self.hold_read_other_than(kinds, None)
    }

    pub fn hold_read_other_than(
        &self,
        kinds: &[&str],
        branch: Option<&str>,
    ) -> (
        tokio::sync::oneshot::Receiver<()>,
        tokio::sync::oneshot::Sender<()>,
    ) {
        let (entered, written) = tokio::sync::oneshot::channel();
        let (release, held) = tokio::sync::oneshot::channel();
        *self.read.lock().unwrap() = Some(ReadHold {
            kinds: kinds.iter().map(|kind| (*kind).to_owned()).collect(),
            not_branch: branch.map(str::to_owned),
            entered,
            release: held,
        });
        (written, release)
    }
}

impl TimelineStore for GatedStore {
    fn query<'a>(
        &'a self,
        scope: &'a dim_agent_runtime::TimelineReadScope,
        query: &'a dim_agent_runtime::QuerySpec,
        page: Option<&'a dim_agent_runtime::QueryPage>,
    ) -> dim_agent_runtime::BoxFuture<'a, dim_agent_runtime::Result<dim_agent_runtime::QueryResult>>
    {
        if query_kinds(query.filter.as_ref()) == ["branch/start", "session/forked"]
            && self.fail_read.swap(false, Ordering::SeqCst)
        {
            return Box::pin(async { Err(AgentError::Storage("Goal restore read failed".into())) });
        }
        let creation_check = query_kinds(query.filter.as_ref()) == ["branch/create"]
            && matches!(query.select, dim_agent_runtime::QuerySelect::Exists);
        let armed = creation_check
            .then(|| {
                (
                    self.entered.lock().unwrap().take(),
                    self.release.lock().unwrap().take(),
                )
            })
            .and_then(|(entered, release)| entered.zip(release));
        let held = {
            let mut slot = self.read.lock().unwrap();
            match slot.as_ref() {
                Some(hold)
                    if query_kinds(query.filter.as_ref()) == hold.kinds
                        && hold
                            .not_branch
                            .as_ref()
                            .is_none_or(|branch| branch != &scope.key.branch_id) =>
                {
                    slot.take()
                }
                _ => None,
            }
        };
        Box::pin(async move {
            if let Some((entered, release)) = armed {
                let _ = entered.send(());
                let _ = release.await;
            }
            if let Some(ReadHold {
                entered, release, ..
            }) = held
            {
                let _ = entered.send(());
                let _ = release.await;
            }
            self.memory.query(scope, query, page).await
        })
    }

    fn create_session<'a>(
        &'a self,
        session_id: &'a str,
        config: &'a SessionConfig,
    ) -> BoxFuture<'a, dim_agent_runtime::Result<()>> {
        self.memory.create_session(session_id, config)
    }
    fn rollback_session<'a>(
        &'a self,
        session_id: &'a str,
    ) -> BoxFuture<'a, dim_agent_runtime::Result<()>> {
        self.memory.rollback_session(session_id)
    }
    fn release_session<'a>(
        &'a self,
        session_id: &'a str,
    ) -> BoxFuture<'a, dim_agent_runtime::Result<()>> {
        self.memory.release_session(session_id)
    }
    fn session_config<'a>(
        &'a self,
        session_id: &'a str,
    ) -> BoxFuture<'a, dim_agent_runtime::Result<Option<SessionConfig>>> {
        self.memory.session_config(session_id)
    }
    fn branches<'a>(
        &'a self,
        session_id: &'a str,
    ) -> BoxFuture<'a, dim_agent_runtime::Result<Vec<StoredBranch>>> {
        self.memory.branches(session_id)
    }
    fn head<'a>(&'a self, key: &'a TimelineKey) -> BoxFuture<'a, dim_agent_runtime::Result<u64>> {
        self.memory.head(key)
    }
    fn append(
        &self,
        key: TimelineKey,
        events: Vec<StoredEvent>,
        publish: PublishCallback,
    ) -> dim_agent_runtime::Result<()> {
        let continuation = events.iter().any(|stored| {
            let EventKind::InputMessage(data) = &stored.event.kind else {
                return false;
            };
            data.blocks.first().is_some_and(|block| {
                let InputBlock::Raw { text, .. } = block;
                text.contains(r#"kind="continuation""#)
            })
        });
        if continuation && let Some((entered, held)) = self.published.lock().unwrap().take() {
            return self.memory.append(
                key,
                events,
                Box::new(move |result| {
                    tokio::spawn(async move {
                        let _ = entered.send(());
                        let _ = held.await;
                        publish(result);
                    });
                }),
            );
        }
        enum Held {
            Trigger(
                tokio::sync::oneshot::Sender<()>,
                tokio::sync::oneshot::Receiver<()>,
            ),
            Behind,
        }
        let held = {
            let mut slot = self.state.lock().unwrap();
            match slot.as_mut() {
                Some(hold) if hold.released => None,
                Some(hold) if hold.triggered => Some(Held::Behind),
                Some(hold) if hold.matches(&events) => {
                    hold.triggered = true;
                    match (hold.entered.take(), hold.release.take()) {
                        (Some(entered), Some(release)) => Some(Held::Trigger(entered, release)),
                        _ => Some(Held::Behind),
                    }
                }
                _ => None,
            }
        };
        match held {
            None => self.memory.append(key, events, publish),
            Some(Held::Behind) => {
                let state = self.state.clone();
                self.memory.append(
                    key,
                    events,
                    Box::new(move |result| {
                        let mut slot = state.lock().unwrap();
                        match slot.as_mut() {
                            Some(hold) if !hold.released => {
                                hold.queue.push_back(Box::new(move || publish(result)));
                            }
                            _ => {
                                drop(slot);
                                publish(result);
                            }
                        }
                    }),
                )
            }
            Some(Held::Trigger(entered, release)) => {
                let state = self.state.clone();
                self.memory.append(
                    key,
                    events,
                    Box::new(move |result| {
                        tokio::spawn(async move {
                            let _ = entered.send(());
                            let _ = release.await;
                            let mut slot = state.lock().unwrap();
                            if let Some(hold) = slot.as_mut() {
                                hold.released = true;
                            }
                            publish(result);
                            loop {
                                let next = slot.as_mut().and_then(|hold| hold.queue.pop_front());
                                match next {
                                    Some(callback) => callback(),
                                    None => break,
                                }
                            }
                        });
                    }),
                )
            }
        }
    }
    fn batch_end<'a>(
        &'a self,
        key: &'a TimelineKey,
        sequence: u64,
    ) -> BoxFuture<'a, dim_agent_runtime::Result<()>> {
        self.memory.batch_end(key, sequence)
    }

    fn trace<'a>(
        &'a self,
        key: &'a TimelineKey,
        sequence: u64,
    ) -> BoxFuture<'a, dim_agent_runtime::Result<Option<TimelineTrace>>> {
        self.memory.trace(key, sequence)
    }
}

pub struct Env {
    host: MinimalHost,
    pub session: Session,
    pub probe: Arc<Probe>,
    home: PathBuf,
    refusing: Option<Arc<RefusingStore>>,
    gated: Option<Arc<GatedStore>>,
}

impl Env {
    pub async fn start() -> Self {
        Self::start_inner(None, None, None, false).await
    }

    pub async fn start_controllable() -> Self {
        Self::start_inner(None, None, None, true).await
    }

    pub async fn start_refusing() -> Self {
        Self::start_inner(Some(Arc::new(RefusingStore::default())), None, None, false).await
    }

    pub async fn start_gated() -> Self {
        Self::start_inner(None, Some(Arc::new(GatedStore::default())), None, false).await
    }

    pub fn refusing(&self) -> &RefusingStore {
        self.refusing.as_ref().expect("a refusing store")
    }

    pub fn reads(&self) -> Vec<Read> {
        self.refusing().reads()
    }

    pub fn gated(&self) -> &GatedStore {
        self.gated.as_ref().expect("a gated store")
    }

    pub async fn start_store(store: Arc<dyn TimelineStore>) -> Self {
        Self::start_inner(None, None, Some(store), false).await
    }

    async fn start_inner(
        refusing: Option<Arc<RefusingStore>>,
        gated: Option<Arc<GatedStore>>,
        store: Option<Arc<dyn TimelineStore>>,
        controllable_loop: bool,
    ) -> Self {
        let home = home();
        let probe = Arc::new(Probe::default());
        let mut builder = AgentBuilder::new(AgentConfig::default());
        dim_goal::install(&mut builder);
        dim_agent_capabilities::register_names(&mut builder);
        dim_agent_runtime::names::register::<Settings>(builder.catalog_mut(), None);
        builder
            .require_feature(Feature::new("SessionMethods").session(
                "SessionMethods",
                dim_agent_capabilities::methods::SessionMethodsPlugin::part,
            ))
            .require_feature(
                Feature::new("ToolRegistry").session("ToolRegistry", |names| {
                    Ok(Box::new(ToolRegistryPlugin::new(names)?))
                }),
            )
            .require_feature(Feature::new("PromptGuide").session("PromptGuide", |names| {
                Ok(Box::new(PromptGuidePlugin::new(names)?))
            }))
            .require_feature(
                Feature::new("TimelineTree")
                    .session("TimelineTree", |names| {
                        Ok(Box::new(TimelineTreePlugin::new(names)?))
                    })
                    .branch("TreeTimeline", |names| {
                        Ok(Box::new(TreeTimelinePlugin::new(names)?))
                    }),
            )
            .require_part(dim_goal::SESSION_PART)
            .require_part(dim_goal::BRANCH_PART);
        let session_probe = probe.clone();
        builder.require_feature(
            Feature::new("GoalProbeSession").session("GoalProbeSession", move |names| {
                Ok(Box::new(ProbeSession::new(names, session_probe.clone())?))
            }),
        );
        let branch_probe = probe.clone();
        builder.require_feature(
            Feature::new("GoalProbeBranch").branch("GoalProbeBranch", move |names| {
                Ok(Box::new(ProbeBranch::new(names, branch_probe.clone())?))
            }),
        );
        if controllable_loop {
            let loop_probe = probe.clone();
            builder.require_feature(Feature::new("GoalLoop").branch("GoalLoop", move |names| {
                Ok(Box::new(ControllableLoopStub::new(
                    names,
                    loop_probe.clone(),
                )?))
            }));
        } else {
            builder.require_feature(
                Feature::new("GoalLoop")
                    .branch("GoalLoop", |names| Ok(Box::new(LoopStub::new(names)?))),
            );
        }
        defaults::tool_host(
            &mut builder,
            Arc::new(dim_agent_capabilities::adapters::MockTools),
        );
        if let Some(store) = store {
            builder.timeline_store(dim_agent_runtime::TimelineStoreBinding::new(store));
        }
        if let Some(store) = &refusing {
            builder.timeline_store(dim_agent_runtime::TimelineStoreBinding::new(store.clone()));
        }
        if let Some(store) = &gated {
            builder.timeline_store(dim_agent_runtime::TimelineStoreBinding::new(store.clone()));
        }
        let catalog = builder.catalog().clone();
        let build = Build::default();
        let names = Names::copy(&catalog, &build);
        let settings = SettingsPlugin::new(&names, 0, vec![]).expect("settings plugin");
        let files = home.clone();
        let host = MinimalHost::start_with(&builder, move |root, _| {
            root.plugin(FileStoragePlugin::new(vec![files.clone()]));
            root.plugin(settings.clone());
            Ok(())
        })
        .await
        .expect("the part host assembles");
        let session = host
            .agent()
            .create_session(
                dim_agent_runtime::SessionConfig {
                    cwd: home.to_string_lossy().into_owned(),
                    tools: Some(vec!["goal_update".into(), "wait".into()]),
                    ..Default::default()
                },
                Default::default(),
            )
            .await
            .expect("the Session builds");
        let env = Self {
            host,
            session,
            probe,
            home,
            refusing,
            gated,
        };
        env.await_parts().await;
        env
    }

    pub fn home(&self) -> &std::path::Path {
        &self.home
    }

    pub fn set_limit(&self, limit: u64) {
        std::fs::write(
            self.home.join("goal.json"),
            format!("{{\"maxContinuations\":{limit}}}"),
        )
        .unwrap();
    }

    pub fn timeline(&self, branch: &str) -> Arc<Timeline> {
        self.probe.timeline(branch)
    }

    pub fn scope(&self) -> Arc<dim_agent_runtime::SessionScope> {
        self.host
            .routed_session(self.session.id())
            .expect("the Session's router")
            .scope()
            .clone()
    }

    pub fn emit(&self, branch: &str, kind: EventKind) -> Arc<AgentEvent> {
        self.timeline(branch)
            .append(kind.into())
            .unwrap_or_else(|error| panic!("append on {branch}: {error}"))
    }

    pub fn dispatcher(&self, branch: &str) -> Arc<Dispatcher> {
        self.probe.dispatcher(branch)
    }

    pub async fn dispatched(&self, branch: &str, sequence: u64) {
        let dispatcher = self.dispatcher(branch);
        tokio::time::timeout(Duration::from_secs(15), async {
            while dispatcher.sequence() < sequence {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("the Dispatcher consumes the change");
    }

    pub async fn goal(&self, method: &str, params: Value) -> Result<Value, RpcError> {
        let name = format!("session.goal.{method}");
        let methods = self
            .session
            .session_service::<SessionMethods>()
            .expect("SessionMethods");
        let accepted = SessionMethods::call(
            &methods,
            name,
            params,
            None,
            CancellationToken::new(),
            |_| {},
        )
        .expect("the method accepts");
        accepted.reply.await.expect("the method replies")
    }

    pub async fn open_branch(&self, parent: &str, prompt: &str, source: BranchSource) -> String {
        let id = self.create_branch(parent, prompt, source).await;
        tokio::time::timeout(Duration::from_secs(15), async {
            while !self.probe.has(&id) {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the branch's parts activate");
        id
    }

    pub async fn create_branch(&self, parent: &str, prompt: &str, source: BranchSource) -> String {
        let at = self.timeline(parent).sequence();
        let command = self.probe.commands(parent);
        command
            .line_create(
                parent.to_owned(),
                at,
                BranchOptions {
                    prompt: prompt.into(),
                    source,
                    title: None,
                },
                dim_agent_capabilities::timeline_tree::never_cancelled(),
            )
            .await
            .expect("the branch opens")
    }

    pub async fn end_branch(&self, id: &str, source: BranchSource) {
        self.probe
            .commands("main")
            .line_end_with_final(id.to_owned(), source, None)
            .await
            .expect("the branch ends");
    }

    pub async fn restore(self) -> Self {
        let Self {
            host,
            session,
            probe,
            home,
            refusing,
            gated,
        } = self;
        let id = session.id().to_owned();
        session.close().await.expect("the Session closes");
        let session = host
            .agent()
            .restore_session(id, Default::default())
            .await
            .expect("the Session restores");
        let env = Self {
            host,
            session,
            probe,
            home,
            refusing,
            gated,
        };
        env.await_parts().await;
        env
    }

    pub fn session_id(&self) -> &str {
        self.session.id()
    }

    pub async fn restart_goal(&self) {
        self.host
            .loader()
            .restart("goal")
            .await
            .expect("the Goal row restarts");
        self.await_parts().await;
    }

    pub fn branch_part(&self, branch: &str) -> rutis::host::FiberView {
        let diagnostics = self
            .session
            .branch_diagnostics(branch)
            .expect("the branch is loaded");
        let id = diagnostics
            .plugins
            .iter()
            .find(|plugin| {
                plugin.name == dim_goal::BRANCH_PART
                    && plugin.state != rutis::host::FiberState::Disposed
            })
            .expect("the branch mounts Goal's branch part")
            .id;
        self.host.root().view(id).expect("the part's view")
    }

    pub async fn restore_failure(&self, id: &str) -> dim_agent_runtime::AgentError {
        self.host
            .agent()
            .restore_session(id.to_owned(), Default::default())
            .await
            .err()
            .expect("invalid durable recovery state must fail the Session restore")
    }

    pub async fn seed_new(&self, id: &str) -> Seed {
        let store = self.probe.store();
        let config = SessionConfig {
            cwd: self.home.to_string_lossy().into_owned(),
            tools: Some(vec!["goal_update".into(), "wait".into()]),
            ..Default::default()
        };
        store
            .create_session(id, &config)
            .await
            .expect("the seeded session record");
        Seed {
            root: Ctx::root().expect("a seeding root"),
            store,
            session: id.to_owned(),
            timelines: HashMap::new(),
        }
    }

    pub async fn restore_seeded(self, id: &str) -> Self {
        let Self {
            host,
            session,
            probe,
            home,
            refusing,
            gated,
        } = self;
        session.close().await.expect("the Session closes");
        let session = host
            .agent()
            .restore_session(id.to_owned(), Default::default())
            .await
            .expect("the seeded Session restores");
        let env = Self {
            host,
            session,
            probe,
            home,
            refusing,
            gated,
        };
        env.await_parts().await;
        env
    }

    async fn await_parts(&self) {
        tokio::time::timeout(Duration::from_secs(15), async {
            loop {
                if self.probe.has("main")
                    && self
                        .probe
                        .tools
                        .lock()
                        .unwrap()
                        .as_ref()
                        .is_some_and(|tools| {
                            tools
                                .declarations()
                                .tools
                                .iter()
                                .any(|tool| tool.name == "goal_update")
                        })
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("main and its parts activate");
        self.await_goal_methods().await;
    }

    pub async fn await_goal_methods(&self) {
        tokio::time::timeout(Duration::from_secs(15), async {
            loop {
                let methods = self.session.session_service::<SessionMethods>();
                if methods.as_ref().is_ok_and(|methods| {
                    methods
                        .listed()
                        .iter()
                        .any(|m| m.name == "session.goal.set")
                }) {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("session.goal.* registers");
    }

    pub fn has_branch(&self, id: &str) -> bool {
        self.probe.has(id)
    }

    pub async fn written_input(&self, branch: &str, needle: &str) -> InputMessageData {
        self.all_events(branch)
            .await
            .into_iter()
            .find_map(|event| match &event.kind {
                EventKind::InputMessage(data)
                    if data
                        .blocks
                        .first()
                        .is_some_and(|block| raw_text(block).contains(needle)) =>
                {
                    Some(data.clone())
                }
                _ => None,
            })
            .expect("the input")
    }

    pub async fn creates(&self, branch: &str) -> Vec<dim_agent_types::BranchCreateData> {
        self.all_events(branch)
            .await
            .into_iter()
            .filter_map(|event| match &event.kind {
                EventKind::BranchCreate(data) => Some(data.clone()),
                _ => None,
            })
            .collect()
    }

    pub async fn ended(&self, branch: &str) -> Vec<dim_agent_types::BranchEndedData> {
        self.all_events(branch)
            .await
            .into_iter()
            .filter_map(|event| match &event.kind {
                EventKind::BranchEnded(data) => Some(data.clone()),
                _ => None,
            })
            .collect()
    }

    pub async fn tool(&self, branch: &str, input: Value) -> ToolResult {
        let tools = self.probe.tools();
        let declarations = tools.declarations();
        let root = rutis::Ctx::root().unwrap();
        let adoption = tools
            .adopt(&root, declarations.tools, declarations.sources)
            .expect("goal_update is adopted")
            .adoption;
        tools
            .run(
                dim_agent_capabilities::tool_registry::RunCall {
                    adoption,
                    call: ToolCall {
                        id: "goal-call".into(),
                        name: "goal_update".into(),
                        input: input.as_object().cloned().unwrap_or_default(),
                    },
                    caller: ToolExecutionContext {
                        turn_id: "turn".into(),
                        request_id: "request".into(),
                        branch_id: branch.into(),
                    },
                },
                dim_agent_capabilities::host::cancelled_on(&CancellationToken::new()),
            )
            .await
            .expect("the tool runs")
    }

    pub fn definitions(&self) -> Vec<ToolDefinition> {
        self.probe.tools().declarations().tools
    }

    pub fn guide(&self, branch: &str) -> String {
        match self.probe.guide().compose(GuideComposeRequest {
            branch: branch.into(),
            base: None,
        }) {
            dim_agent_types::SystemPrompt::Text(text) => text,
            dim_agent_types::SystemPrompt::Parts(parts) => parts
                .into_iter()
                .map(|part| match part {
                    dim_agent_types::SystemPromptPart::Text { text, .. } => text,
                })
                .collect::<Vec<_>>()
                .join("\n\n"),
        }
    }

    pub async fn keys(&self, branch: &str) -> Vec<(String, String)> {
        let mut found: HashMap<String, (u64, usize, String)> = HashMap::new();
        let mut closed: HashSet<String> = HashSet::new();
        let mut deleted: HashSet<String> = HashSet::new();
        for event in self.all_events(branch).await.iter().rev() {
            match &event.kind {
                EventKind::BranchStart(_) | EventKind::SessionForked(_) => {
                    break;
                }
                EventKind::InputDeleted(data) => {
                    deleted.insert(data.input_id.clone());
                }
                EventKind::InputMessage(data) if !deleted.contains(&event.id) => {
                    for (index, block) in data.blocks.iter().enumerate().rev() {
                        let InputBlock::Raw {
                            text,
                            key: Some(key),
                            retire,
                        } = block
                        else {
                            continue;
                        };
                        if found.contains_key(key) {
                            continue;
                        }
                        if *retire {
                            closed.insert(key.clone());
                            continue;
                        }
                        if closed.contains(key) {
                            continue;
                        }
                        found.insert(key.clone(), (event.sequence, index, text.clone()));
                    }
                }
                _ => {}
            }
        }
        let mut entries: Vec<(String, (u64, usize, String))> = found.into_iter().collect();
        entries.sort_by_key(|(_, (sequence, index, _))| (*sequence, *index));
        entries
            .into_iter()
            .map(|(key, (_, _, text))| (key, text))
            .collect()
    }

    pub async fn writes(&self, branch: &str) -> Vec<Block> {
        self.all_events(branch)
            .await
            .into_iter()
            .filter_map(|event| match &event.kind {
                EventKind::InputMessage(data) => data.blocks.first().and_then(|block| {
                    let InputBlock::Raw { text, .. } = block;
                    text.starts_with("<dim-goal ").then(|| Block {
                        id: event.id.clone(),
                        sequence: event.sequence,
                        submission_id: data.submission_id.clone(),
                        marker: text.lines().next().unwrap().to_owned(),
                        text: text.clone(),
                        blocks: data.blocks.iter().map(raw_text).collect(),
                        mode: data.effective_mode(),
                    })
                }),
                _ => None,
            })
            .collect()
    }

    pub async fn wait_for(&self, branch: &str, needle: &str) -> Block {
        let mut last = Vec::new();
        let found = tokio::time::timeout(Duration::from_secs(15), async {
            loop {
                last = self.writes(branch).await;
                if let Some(block) = last.iter().find(|block| block.text.contains(needle)) {
                    return block.clone();
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await;
        match found {
            Ok(block) => block,
            Err(_) => {
                let texts: Vec<&str> = last.iter().map(|block| block.marker.as_str()).collect();
                panic!("no Goal write with {needle} on {branch}; writes: {texts:?}")
            }
        }
    }

    pub async fn pending_inputs(&self, branch: &str) -> Vec<String> {
        use std::collections::HashSet;
        let events = self.all_events(branch).await;
        let consumed: HashSet<&str> = events
            .iter()
            .filter_map(|event| match &event.kind {
                EventKind::InputConsumed(data) => Some(data.input_id.as_str()),
                _ => None,
            })
            .collect();
        let deleted: HashSet<&str> = events
            .iter()
            .filter_map(|event| match &event.kind {
                EventKind::InputDeleted(data) => Some(data.input_id.as_str()),
                _ => None,
            })
            .collect();
        events
            .iter()
            .filter(|event| {
                matches!(&event.kind, EventKind::InputMessage(data)
                    if data.effective_mode() != InputMode::Append)
                    && !consumed.contains(event.id.as_str())
                    && !deleted.contains(event.id.as_str())
            })
            .map(|event| event.id.clone())
            .collect()
    }

    pub async fn stored(&self, branch: &str) -> Vec<StoredEvent> {
        let backing = self.probe.store();
        let store: &dyn TimelineStore = if let Some(refusing) = &self.refusing {
            &refusing.memory
        } else if let Some(gated) = &self.gated {
            &gated.memory
        } else {
            backing.as_ref()
        };
        let key = TimelineKey {
            session_id: self.session.id().to_owned(),
            branch_id: branch.to_owned(),
        };
        let head = store.head(&key).await.expect("the branch's head");
        if head == 0 {
            return Vec::new();
        }
        dim_agent_runtime::testing::store_records(store, &key, 1..=head)
            .await
            .expect("the branch's facts")
    }

    pub async fn all_events(&self, branch: &str) -> Vec<Arc<AgentEvent>> {
        let backing = self.probe.store();
        let store: &dyn TimelineStore = if let Some(refusing) = &self.refusing {
            &refusing.memory
        } else if let Some(gated) = &self.gated {
            &gated.memory
        } else {
            backing.as_ref()
        };
        let key = TimelineKey {
            session_id: self.session.id().to_owned(),
            branch_id: branch.to_owned(),
        };
        let head = store.head(&key).await.expect("the branch's head");
        if head == 0 {
            return Vec::new();
        }
        dim_agent_runtime::testing::store_events(store, &key, 1..=head)
            .await
            .expect("the branch's facts")
    }

    pub async fn settled(&self, branch: &str) -> Vec<Block> {
        let mut last = Vec::new();
        let mut stable = 0;
        for _ in 0..600 {
            let writes = self.writes(branch).await;
            if writes.len() == last.len() {
                stable += 1;
                if stable >= 10 {
                    return writes;
                }
            } else {
                stable = 0;
                last = writes;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        last
    }

    pub fn turn(&self, branch: &str, inputs: &[&Block]) -> Arc<AgentEvent> {
        let ids: Vec<&str> = inputs.iter().map(|input| input.id.as_str()).collect();
        self.turn_ids(branch, &ids)
    }

    pub fn turn_ids(&self, branch: &str, inputs: &[&str]) -> Arc<AgentEvent> {
        self.turn_with_ids(branch, inputs, "completed")
    }

    pub fn turn_with(&self, branch: &str, inputs: &[&Block], status: &str) -> Arc<AgentEvent> {
        let ids: Vec<&str> = inputs.iter().map(|input| input.id.as_str()).collect();
        self.turn_with_ids(branch, &ids, status)
    }

    pub fn turn_with_ids(&self, branch: &str, inputs: &[&str], status: &str) -> Arc<AgentEvent> {
        let turn_id = format!("turn-{}", uuid::Uuid::new_v4());
        self.turn_steps(branch, &turn_id, inputs, status, &[])
    }

    pub fn turn_steps(
        &self,
        branch: &str,
        turn_id: &str,
        inputs: &[&str],
        status: &str,
        steps: &[(&str, &[&str])],
    ) -> Arc<AgentEvent> {
        self.emit(
            branch,
            EventKind::TurnStart(dim_agent_types::TurnStartData {
                turn_id: turn_id.to_owned(),
            }),
        );
        for input in inputs {
            self.emit(
                branch,
                EventKind::InputConsumed(dim_agent_types::InputConsumedData {
                    input_id: (*input).to_owned(),
                }),
            );
        }
        for (request, deltas) in steps {
            self.emit(
                branch,
                EventKind::ModelStart(StepData {
                    turn_id: turn_id.to_owned(),
                    request_id: (*request).to_owned(),
                }),
            );
            for delta in *deltas {
                self.emit(
                    branch,
                    EventKind::Text(DeltaData {
                        turn_id: turn_id.to_owned(),
                        request_id: (*request).to_owned(),
                        delta: (*delta).to_owned(),
                    }),
                );
            }
        }
        self.emit(branch, turn_end_with(turn_id, status))
    }

    pub fn turn_start(&self, branch: &str, turn_id: &str) -> Arc<AgentEvent> {
        self.emit(
            branch,
            EventKind::TurnStart(dim_agent_types::TurnStartData {
                turn_id: turn_id.to_owned(),
            }),
        )
    }

    pub fn consume(&self, branch: &str, input: &str) -> Arc<AgentEvent> {
        self.emit(
            branch,
            EventKind::InputConsumed(dim_agent_types::InputConsumedData {
                input_id: input.to_owned(),
            }),
        )
    }

    pub fn end_turn(&self, branch: &str, turn_id: &str, status: &str) -> Arc<AgentEvent> {
        self.emit(branch, turn_end_with(turn_id, status))
    }

    pub fn tool_call(&self, branch: &str, turn_id: &str) -> Arc<AgentEvent> {
        self.emit(
            branch,
            EventKind::ToolCall(dim_agent_types::ToolCallData {
                turn_id: turn_id.to_owned(),
                request_id: "request".into(),
                calls: vec![ToolCall {
                    id: format!("call-{}", uuid::Uuid::new_v4()),
                    name: "echo".into(),
                    input: serde_json::Map::new(),
                }],
            }),
        )
    }

    pub fn exec_started(&self, branch: &str, turn_id: &str, task_id: &str) -> Arc<AgentEvent> {
        self.emit(
            branch,
            EventKind::ExecStarted(dim_agent_types::ExecStartedData {
                turn_id: turn_id.to_owned(),
                request_id: "request".into(),
                call_id: format!("call-{task_id}"),
                task_id: task_id.to_owned(),
                description: "background work".into(),
                title: None,
                output_path: "/dev/null".into(),
            }),
        )
    }

    pub fn exec_ended(&self, branch: &str, task_id: &str, status: &str) -> Arc<AgentEvent> {
        let status = match status {
            "completed" => dim_agent_types::ExecStatus::Completed,
            "failed" => dim_agent_types::ExecStatus::Failed,
            "cancelled" => dim_agent_types::ExecStatus::Cancelled,
            other => panic!("unknown exec status {other}"),
        };
        self.emit(
            branch,
            EventKind::ExecEnded(dim_agent_types::ExecEndedData {
                task_id: task_id.to_owned(),
                status,
                result: ToolResult::default(),
            }),
        )
    }

    pub fn tool_turn(&self, branch: &str, inputs: &[&Block]) -> Arc<AgentEvent> {
        let turn_id = format!("turn-{}", uuid::Uuid::new_v4());
        self.turn_start(branch, &turn_id);
        self.tool_call(branch, &turn_id);
        for input in inputs {
            self.consume(branch, &input.id);
        }
        self.end_turn(branch, &turn_id, "completed")
    }

    pub fn write_message(
        &self,
        branch: &str,
        blocks: Vec<InputBlock>,
        mode: InputMode,
    ) -> Arc<AgentEvent> {
        self.emit(branch, message(blocks, mode))
    }

    pub fn interrupt(&self, branch: &str) -> Arc<AgentEvent> {
        self.emit(
            branch,
            EventKind::StopInterrupt(dim_agent_types::StopInterruptData {
                reason: "user".into(),
                scope: dim_agent_types::InterruptScope::Turn,
            }),
        )
    }

    pub fn delete(&self, branch: &str, input: &Block) {
        self.delete_id(branch, &input.id);
    }

    pub fn delete_id(&self, branch: &str, input: &str) {
        self.emit(
            branch,
            EventKind::InputDeleted(dim_agent_types::InputDeletedData {
                reason: None,
                input_id: input.to_owned(),
            }),
        );
    }

    pub async fn set(&self, objective: &str) -> Block {
        self.goal("set", serde_json::json!({"objective": objective}))
            .await
            .expect("set writes");
        self.wait_for("main", r#"op="set""#).await
    }

    pub async fn close(self) {
        self.host.close().await.unwrap();
        let _ = std::fs::remove_dir_all(&self.home);
    }

    pub async fn close_failed(self) {
        let _ = self.host.close().await;
        let _ = std::fs::remove_dir_all(&self.home);
    }
}

pub fn turn_end(status: &str) -> EventKind {
    turn_end_with(&format!("turn-{}", uuid::Uuid::new_v4()), status)
}

pub fn turn_end_with(turn_id: &str, status: &str) -> EventKind {
    let outcome = match status {
        "completed" => dim_agent_types::TurnOutcome::Completed {
            reason: "stop".into(),
        },
        "failed" => dim_agent_types::TurnOutcome::Failed {
            error: "failed".into(),
        },
        "cancelled" => dim_agent_types::TurnOutcome::Cancelled {
            reason: "cancelled".into(),
        },
        other => panic!("unknown turn status {other}"),
    };
    EventKind::TurnEnd(dim_agent_types::TurnEndData {
        turn_id: turn_id.to_owned(),
        outcome,
    })
}

pub fn message(blocks: Vec<InputBlock>, mode: InputMode) -> EventKind {
    EventKind::InputMessage(input_message(blocks, mode))
}

pub fn input_message(blocks: Vec<InputBlock>, mode: InputMode) -> InputMessageData {
    InputMessageData {
        ios_execution_policy: None,
        handover: None,
        submission_id: Some(format!("test:{}", uuid::Uuid::new_v4())),
        user: None,
        blocks,
        mode: Some(mode),
        web_search: None,
    }
}

pub fn raw(text: &str, key: Option<&str>, retire: bool) -> InputBlock {
    InputBlock::Raw {
        text: text.into(),
        key: key.map(str::to_owned),
        retire,
    }
}

pub fn user(text: &str, mode: InputMode) -> EventKind {
    EventKind::InputMessage(InputMessageData {
        user: Some(dim_agent_types::UserInput {
            content: vec![dim_agent_types::ContentBlock::Text { text: text.into() }],
        }),
        mode: Some(mode),
        ..Default::default()
    })
}

pub fn user_with_blocks(text: &str, mode: InputMode, blocks: Vec<InputBlock>) -> EventKind {
    EventKind::InputMessage(InputMessageData {
        user: Some(dim_agent_types::UserInput {
            content: vec![dim_agent_types::ContentBlock::Text { text: text.into() }],
        }),
        blocks,
        mode: Some(mode),
        ..Default::default()
    })
}

#[derive(Debug, Clone)]
pub struct Block {
    pub id: String,
    pub sequence: u64,
    pub submission_id: Option<String>,
    pub marker: String,
    pub text: String,
    pub blocks: Vec<String>,
    pub mode: InputMode,
}

impl Block {
    pub fn value(&self, label: &str) -> String {
        let start = self.text.find(&format!("\n{label}\n")).unwrap() + label.len() + 2;
        let end = self.text.rfind("\n\n").unwrap();
        unescape(&self.text[start..end])
    }
    pub fn body(&self, label: &str) -> String {
        let start = self.text.find(&format!("\n{label}\n")).unwrap() + label.len() + 2;
        let end = self.text.rfind("\n</dim-goal>").unwrap();
        unescape(&self.text[start..end])
    }
}

fn raw_text(block: &InputBlock) -> String {
    let InputBlock::Raw { text, .. } = block;
    text.clone()
}

pub fn unescape(text: &str) -> String {
    text.replace("&quot;", "\"")
        .replace("&gt;", ">")
        .replace("&lt;", "<")
        .replace("&amp;", "&")
}

fn home() -> PathBuf {
    let home = std::env::temp_dir().join(format!("dim-goal-parts-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&home).unwrap();
    let home = home.canonicalize().unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&home, std::fs::Permissions::from_mode(0o700)).unwrap();
    }
    home
}

pub fn goal_state(objective: Option<&str>, state: Value, evaluator: bool) -> EventKind {
    EventKind::Extension(dim_agent_types::ExtensionEvent::new("goal", "state", serde_json::json!({"schema":"goal-state/v1", "operation":if objective.is_some(){"set"}else{"clear"}, "objective":objective, "state":state, "judge":if evaluator{"evaluator"}else{"model"}, "input_id":null})).unwrap())
}

#[derive(Default)]
pub struct FailingStore {
    memory: MemoryTimelineStore,
    next_append: Mutex<Option<AgentError>>,
    next_query: Mutex<Option<AgentError>>,
}

impl FailingStore {
    pub fn fail_next_append(&self, error: AgentError) {
        *self.next_append.lock().unwrap() = Some(error);
    }

    pub fn fail_next_query(&self, error: AgentError) {
        *self.next_query.lock().unwrap() = Some(error);
    }
}

impl TimelineStore for FailingStore {
    fn query<'a>(
        &'a self,
        scope: &'a dim_agent_runtime::TimelineReadScope,
        query: &'a dim_agent_runtime::QuerySpec,
        page: Option<&'a dim_agent_runtime::QueryPage>,
    ) -> dim_agent_runtime::BoxFuture<'a, dim_agent_runtime::Result<dim_agent_runtime::QueryResult>>
    {
        if let Some(error) = self.next_query.lock().unwrap().take() {
            return Box::pin(async move { Err(error) });
        }
        self.memory.query(scope, query, page)
    }

    fn create_session<'a>(
        &'a self,
        session_id: &'a str,
        config: &'a SessionConfig,
    ) -> BoxFuture<'a, dim_agent_runtime::Result<()>> {
        self.memory.create_session(session_id, config)
    }

    fn rollback_session<'a>(
        &'a self,
        session_id: &'a str,
    ) -> BoxFuture<'a, dim_agent_runtime::Result<()>> {
        self.memory.rollback_session(session_id)
    }

    fn release_session<'a>(
        &'a self,
        session_id: &'a str,
    ) -> BoxFuture<'a, dim_agent_runtime::Result<()>> {
        self.memory.release_session(session_id)
    }

    fn session_config<'a>(
        &'a self,
        session_id: &'a str,
    ) -> BoxFuture<'a, dim_agent_runtime::Result<Option<SessionConfig>>> {
        self.memory.session_config(session_id)
    }

    fn branches<'a>(
        &'a self,
        session_id: &'a str,
    ) -> BoxFuture<'a, dim_agent_runtime::Result<Vec<StoredBranch>>> {
        self.memory.branches(session_id)
    }

    fn head<'a>(&'a self, key: &'a TimelineKey) -> BoxFuture<'a, dim_agent_runtime::Result<u64>> {
        self.memory.head(key)
    }

    fn append(
        &self,
        key: TimelineKey,
        events: Vec<StoredEvent>,
        publish: PublishCallback,
    ) -> dim_agent_runtime::Result<()> {
        if let Some(error) = self.next_append.lock().unwrap().take() {
            return Err(error);
        }
        self.memory.append(key, events, publish)
    }

    fn batch_end<'a>(
        &'a self,
        key: &'a TimelineKey,
        sequence: u64,
    ) -> BoxFuture<'a, dim_agent_runtime::Result<()>> {
        self.memory.batch_end(key, sequence)
    }

    fn trace<'a>(
        &'a self,
        key: &'a TimelineKey,
        sequence: u64,
    ) -> BoxFuture<'a, dim_agent_runtime::Result<Option<TimelineTrace>>> {
        self.memory.trace(key, sequence)
    }
}
