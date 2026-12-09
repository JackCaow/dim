pub mod read;
#[cfg(feature = "testing")]
mod testing_ext;
#[cfg(feature = "testing")]
pub use testing_ext::{SessionTreeExt, TreeTestExt, tree as session_tree};

use crate::{
    host::{HostError, HostFuture, ToolExecutionContext},
    prompt_guide::{GuideEntries, GuideEntry, GuideScope},
    tool_registry::{ToolContribution, ToolHandler, ToolRegistry},
};
use dim_agent_runtime::{
    AgentError, BranchDirectory, BranchDirectoryEntry, BranchDirectoryState, BranchLifecycle,
    BranchOptions, BranchRefusal, BranchRuntime, Dispatcher, InputWrite, LineCall, Names,
    OpeningKind, OpeningReporter, QueryComparison, QueryEvent, QueryFilter, QueryOperand,
    QueryOutput, QueryPage, QueryPick, QuerySelect, QuerySpec, QueryValue, Result, RouteError,
    SessionScope, StoredBranch, StoredEvent, Timeline, TimelineFactory, TimelineInfo, TimelineKey,
    TimelineLifecycle, TimelineQuery, TimelineQueryReply, TimelineQueryScope, TimelineStore,
};
use dim_agent_types::*;
use futures_util::{FutureExt, future::join_all};
use rutis::host::{BoxFuture, CtxHost, DynPlugin, Effect, Key, TypeKey};
use rutis::{Ctx, Error};
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    num::NonZeroU64,
    panic::AssertUnwindSafe,
    sync::{
        Arc, Mutex, OnceLock, Weak,
        atomic::{AtomicBool, Ordering},
    },
};
use tokio::{
    sync::{oneshot, watch},
    task::JoinHandle,
};
use tokio_util::{sync::CancellationToken, task::TaskTracker};

#[cfg(feature = "testing")]
pub mod testing {
    use rutis::host::PluginId;
    use std::sync::Arc;
    use std::sync::Mutex;
    use tokio::sync::{mpsc, watch};

    type Hold = (String, mpsc::UnboundedSender<String>, watch::Receiver<bool>);
    static HOLDS: Mutex<Vec<Hold>> = Mutex::new(Vec::new());

    pub struct HeldWriters {
        session: String,
        arrived: mpsc::UnboundedReceiver<String>,
        release: watch::Sender<bool>,
    }
    impl HeldWriters {
        pub async fn arrived(&mut self) -> String {
            self.arrived.recv().await.unwrap_or_default()
        }
        pub fn release(&self) {
            self.release.send_replace(true);
        }
    }
    impl Drop for HeldWriters {
        fn drop(&mut self) {
            self.release.send_replace(true);
            let session = std::mem::take(&mut self.session);
            HOLDS
                .lock()
                .unwrap()
                .retain(|(held, _, _)| *held != session);
        }
    }

    pub fn hold_writers(session_id: &str) -> HeldWriters {
        let (arrived, wait) = mpsc::unbounded_channel();
        let (release, released) = watch::channel(false);
        HOLDS
            .lock()
            .unwrap()
            .push((session_id.to_owned(), arrived, released));
        HeldWriters {
            session: session_id.to_owned(),
            arrived: wait,
            release,
        }
    }

    pub(crate) async fn writers(session_id: &str, branch: &str) {
        let found = {
            let holds = HOLDS.lock().unwrap();
            holds
                .iter()
                .find(|(held, _, _)| held == session_id)
                .map(|(_, arrived, released)| (arrived.clone(), released.clone()))
        };
        let Some((arrived, mut released)) = found else {
            return;
        };
        let _ = arrived.send(branch.to_owned());
        loop {
            if *released.borrow_and_update() {
                return;
            }
            if released.changed().await.is_err() {
                return;
            }
        }
    }

    type EndHold = (
        String,
        String,
        mpsc::UnboundedSender<()>,
        watch::Receiver<bool>,
    );
    static ENDS: Mutex<Vec<EndHold>> = Mutex::new(Vec::new());

    pub struct HeldEnd {
        session: String,
        line: String,
        arrived: mpsc::UnboundedReceiver<()>,
        release: watch::Sender<bool>,
    }
    impl HeldEnd {
        pub async fn arrived(&mut self) {
            let _ = self.arrived.recv().await;
        }
        pub fn release(&self) {
            self.release.send_replace(true);
        }
    }
    impl Drop for HeldEnd {
        fn drop(&mut self) {
            self.release.send_replace(true);
            let session = std::mem::take(&mut self.session);
            let line = std::mem::take(&mut self.line);
            ENDS.lock()
                .unwrap()
                .retain(|(held_session, held_line, ..)| {
                    *held_session != session || *held_line != line
                });
        }
    }

    pub fn hold_end_record(session_id: &str, line: &str) -> HeldEnd {
        let (arrived, arrivals) = mpsc::unbounded_channel();
        let (release, released) = watch::channel(false);
        ENDS.lock()
            .unwrap()
            .push((session_id.to_owned(), line.to_owned(), arrived, released));
        HeldEnd {
            session: session_id.to_owned(),
            line: line.to_owned(),
            arrived: arrivals,
            release,
        }
    }

    pub(crate) async fn end_record(session_id: &str, line: &str) {
        let found = {
            let ends = ENDS.lock().unwrap();
            ends.iter()
                .find(|(held_session, held_line, ..)| {
                    held_session == session_id && held_line == line
                })
                .map(|(_, _, arrived, released)| (arrived.clone(), released.clone()))
        };
        let Some((arrived, mut released)) = found else {
            return;
        };
        let _ = arrived.send(());
        loop {
            if *released.borrow_and_update() {
                return;
            }
            if released.changed().await.is_err() {
                return;
            }
        }
    }

    static RESTORE_DELAYS: Mutex<Vec<(String, std::time::Duration)>> = Mutex::new(Vec::new());

    pub struct SlowRestore {
        session: String,
    }
    impl Drop for SlowRestore {
        fn drop(&mut self) {
            let session = std::mem::take(&mut self.session);
            RESTORE_DELAYS
                .lock()
                .unwrap()
                .retain(|(held, _)| *held != session);
        }
    }

    pub fn slow_restore_steps(session_id: &str, delay: std::time::Duration) -> SlowRestore {
        RESTORE_DELAYS
            .lock()
            .unwrap()
            .push((session_id.to_owned(), delay));
        SlowRestore {
            session: session_id.to_owned(),
        }
    }

    pub(crate) async fn restore_step(session_id: &str) {
        let delay = {
            let delays = RESTORE_DELAYS.lock().unwrap();
            delays
                .iter()
                .find(|(held, _)| held == session_id)
                .map(|(_, delay)| *delay)
        };
        if let Some(delay) = delay {
            tokio::time::sleep(delay).await;
        }
    }

    type Resolutions = Arc<Mutex<Vec<PluginId>>>;
    static IDENTITY_RESOLUTIONS: Mutex<Vec<(String, Resolutions)>> = Mutex::new(Vec::new());

    pub struct IdentityResolutions {
        session: String,
        ids: Resolutions,
    }
    impl IdentityResolutions {
        pub fn ids(&self) -> Vec<PluginId> {
            self.ids.lock().unwrap().clone()
        }
        pub fn count(&self) -> usize {
            self.ids.lock().unwrap().len()
        }
    }
    impl Drop for IdentityResolutions {
        fn drop(&mut self) {
            let session = std::mem::take(&mut self.session);
            IDENTITY_RESOLUTIONS
                .lock()
                .unwrap()
                .retain(|(held, _)| *held != session);
        }
    }

    pub fn count_identity_resolutions(session_id: &str) -> IdentityResolutions {
        let ids = Arc::new(Mutex::new(Vec::new()));
        IDENTITY_RESOLUTIONS
            .lock()
            .unwrap()
            .push((session_id.to_owned(), ids.clone()));
        IdentityResolutions {
            session: session_id.to_owned(),
            ids,
        }
    }

    pub(crate) fn identity_resolved(session_id: &str, id: PluginId) {
        let ids = {
            let resolutions = IDENTITY_RESOLUTIONS.lock().unwrap();
            resolutions
                .iter()
                .find(|(held, _)| held == session_id)
                .map(|(_, ids)| ids.clone())
        };
        if let Some(ids) = ids {
            ids.lock().unwrap().push(id);
        }
    }
}

type Ready = watch::Sender<Option<Result<Arc<BranchRuntime>>>>;
type ReadyWait = watch::Receiver<Option<Result<Arc<BranchRuntime>>>>;

enum Opening {
    Start {
        start: BranchStartData,
        first: Option<InputMessageData>,
    },
    Resume,
}

struct Node {
    info: TimelineInfo,
    opening_idle_notice: IdleNotice,
    context: Option<Arc<BranchRuntime>>,
    ready: Ready,
    turn_end: watch::Sender<u64>,
    started: bool,
    owed: VecDeque<DefaultMove>,
}
enum ChildTerminal {
    Ended(u64),
    CreateFailed,
}

struct EndedLine {
    head: u64,
    info: TimelineInfo,
    end_event: Option<u64>,
}
struct PendingEnd {
    sequence: u64,
    data: BranchEndData,
}
#[derive(Clone)]
struct Undelivered {
    end_event: u64,
    data: BranchEndData,
    error: AgentError,
}
struct Admission<'a> {
    tree: &'a TimelineTree,
}
impl Drop for Admission<'_> {
    fn drop(&mut self) {
        let mut state = self.tree.state.lock().unwrap();
        state.admitting -= 1;
        drop(state);
        self.tree.admitted.notify_waiters();
    }
}
#[derive(Clone)]
struct DefaultMove {
    from: Option<String>,
    to: String,
}
struct TreeState {
    nodes: BTreeMap<String, Node>,
    ended: BTreeMap<String, EndedLine>,
    pending: BTreeMap<String, PendingEnd>,
    undelivered: BTreeMap<String, Undelivered>,
    default: String,
    default_from: Option<String>,
    closing: bool,
    cleanup_errors: Vec<AgentError>,
    admitting: usize,
}
pub struct TimelineTree {
    weak: Weak<Self>,
    state: Mutex<TreeState>,
    factory: Arc<TimelineFactory>,
    store: Arc<dyn TimelineStore>,
    session_id: String,
    ctx: Ctx,
    reporter: OnceLock<Option<OpeningReporter>>,
    cancel: CancellationToken,
    builds: TaskTracker,
    close_result: watch::Sender<Option<Result<()>>>,
    close_task: Mutex<Option<JoinHandle<()>>>,
    close_started: AtomicBool,
    end_notify: tokio::sync::Notify,
    default_moved: watch::Sender<u64>,
    retry: tokio::sync::Mutex<()>,
    operations: Arc<tokio::sync::Mutex<()>>,
    settling: TaskTracker,
    admitted: tokio::sync::Notify,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct CreateLine {
    pub parent: String,
    pub at: u64,
    pub options: BranchOptions,
    #[serde(default)]
    pub open: Option<ToolOpening>,
}
#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ToolOpening {
    pub idle_notice: bool,
    pub max_open_lines: u64,
}
#[rutis::service]
impl TimelineTree {
    pub fn directory(&self) -> BranchDirectory {
        let (default, entries) = {
            let state = self.state.lock().unwrap();
            (state.default.clone(), Self::directory_records(&state))
        };
        BranchDirectory {
            default,
            lines: self.complete_directory(entries),
        }
    }
    pub fn line(&self, id: String) -> std::result::Result<BranchDirectoryEntry, AgentError> {
        let entry = self
            .directory()
            .lines
            .into_iter()
            .find(|entry| entry.info.id == id)
            .ok_or_else(|| AgentError::UnknownBranch(id.clone()))?;
        Ok(entry)
    }
    pub fn dispatched_head(&self, id: &str) -> Result<u64> {
        let state = self.state.lock().unwrap();
        if let Some(ended) = state.ended.get(id) {
            return Ok(ended.head);
        }
        state
            .nodes
            .get(id)
            .and_then(|node| match &*node.ready.borrow() {
                Some(Ok(branch)) => Some(branch.dispatch().sequence),
                _ => None,
            })
            .ok_or_else(|| AgentError::UnknownBranch(id.into()))
    }
    pub async fn end(
        &self,
        id: String,
        source: BranchSource,
        final_message: Option<String>,
    ) -> std::result::Result<(), AgentError> {
        self.end_with_final(&id, source, final_message).await
    }
    pub async fn set_default(
        &self,
        id: String,
        source: BranchSource,
    ) -> std::result::Result<String, AgentError> {
        self.set_default_branch(&id, source).await
    }
    pub async fn read(
        &self,
        line: String,
        query: TimelineQuery,
    ) -> std::result::Result<TimelineQueryReply, AgentError> {
        if query.include_publishing {
            return Err(AgentError::InvalidInput(
                "a line read stops at the published head".into(),
            ));
        }
        self.line(line.clone())?;
        let continuation = query
            .page
            .as_ref()
            .and_then(|page| page.after.as_ref())
            .filter(|cursor| cursor.binding == plain_binding(&line))
            .and_then(|cursor| match cursor.keys.as_slice() {
                [
                    QueryValue::Value { value },
                    QueryValue::Value { value: through },
                ] => Some((value.as_u64()?, through.as_u64()?)),
                _ => None,
            });
        let plain = matches!(query.query.select, QuerySelect::Events)
            && query.scope != TimelineQueryScope::Chain
            && query.query.filter.is_none()
            && query.query.group_by.is_empty()
            && query.query.pick.is_none()
            && query.query.order_by.is_empty()
            && (query.page.as_ref().is_none_or(|page| page.after.is_none())
                || continuation.is_some());
        if !plain {
            return self.query(&line, query).await;
        }
        let head = self
            .head(&line)
            .ok_or_else(|| AgentError::UnknownBranch(line.clone()))?;
        let (after, carried) = match (&query.from, continuation) {
            (Some(from), None) if from.branch_id == line => (from.sequence.saturating_sub(1), None),
            (Some(_), None) => {
                return Err(AgentError::InvalidInput(
                    "an event read starts in the line it reads".into(),
                ));
            }
            (None, Some((sequence, through))) => (sequence, Some(through)),
            (None, None) => (0, None),
            (Some(_), Some(_)) => {
                return Err(AgentError::InvalidInput(
                    "a continuation and a start position cannot both be given".into(),
                ));
            }
        };
        let limit = match &query.page {
            Some(page) => usize::try_from(page.limit.get()).unwrap_or(usize::MAX),
            None => {
                return Err(AgentError::InvalidInput(
                    "an event read names its page size".into(),
                ));
            }
        };
        let frozen = carried.or(query.through).unwrap_or(head);
        let events = self.page(&line, after, limit, frozen).await?;
        let reached = events.last().map(|event| event.sequence).unwrap_or(after);
        let next = (reached < frozen).then(|| dim_agent_runtime::QueryCursor {
            binding: plain_binding(&line),
            keys: vec![
                dim_agent_runtime::QueryValue::Value {
                    value: serde_json::json!(reached),
                },
                dim_agent_runtime::QueryValue::Value {
                    value: serde_json::json!(frozen),
                },
            ],
        });
        Ok(TimelineQueryReply {
            through: frozen,
            result: QueryOutput::Events {
                events: events
                    .into_iter()
                    .map(|event| QueryEvent {
                        group: vec![],
                        position: TimelinePosition {
                            branch_id: line.clone(),
                            sequence: event.sequence,
                        },
                        event,
                    })
                    .collect(),
            },
            next,
        })
    }
    pub async fn page_end(
        &self,
        id: String,
        after: u64,
        limit: u64,
        through: u64,
    ) -> std::result::Result<u64, AgentError> {
        let head = self
            .head(&id)
            .ok_or_else(|| AgentError::UnknownBranch(id.clone()))?;
        if limit == 0 {
            return Err(AgentError::InvalidInput(
                "a page keeps at least one fact".into(),
            ));
        }
        if after > through || through > head {
            return Err(AgentError::InvalidInput("future Timeline cursor".into()));
        }
        let target = after.saturating_add(limit).min(through);
        if let Some(context) = self.owned_context(&id) {
            let timeline = context.timeline();
            timeline.batch_end(after).await?;
            timeline.batch_end(through).await?;
            timeline.batch_end_at(target).await
        } else {
            let key = TimelineKey {
                session_id: self.session_id.clone(),
                branch_id: id,
            };
            self.store.batch_end(&key, after).await?;
            self.store.batch_end(&key, through).await?;
            self.store.batch_end_at(&key, target).await
        }
    }
    pub async fn batch_end(
        &self,
        id: String,
        sequence: u64,
    ) -> std::result::Result<(), AgentError> {
        self.batch_end_of(&id, sequence).await
    }
    pub async fn create(
        &self,
        line: CreateLine,
        cancelled: Arc<
            dyn Fn() -> BoxFuture<'static, std::result::Result<(), Error>> + Send + Sync,
        >,
    ) -> std::result::Result<String, AgentError> {
        let admission = CancellationToken::new();
        let cancel_on_drop = admission.clone().drop_guard();
        let caller = admission.clone();
        let open = line.open.map(|open| ToolOpen {
            idle_notice: if open.idle_notice {
                IdleNotice::Steer
            } else {
                IdleNotice::None
            },
            max_open_lines: usize::try_from(open.max_open_lines).unwrap_or(usize::MAX),
        });
        let created = self.create_child(line.parent, line.at, line.options, admission, open);
        tokio::pin!(created);
        let created = tokio::select! {
            result = &mut created => result,
            _ = cancelled() => {
                caller.cancel();
                created.await
            }
        };
        cancel_on_drop.disarm();
        Ok(created?.id().to_owned())
    }
    pub async fn display(
        &self,
        id: String,
    ) -> std::result::Result<read::DirectoryDisplay, AgentError> {
        read::display(self, id).await
    }
    pub fn end_committed(&self, id: String) -> std::result::Result<bool, AgentError> {
        let entry = self.line(id)?;
        Ok(entry.state != BranchDirectoryState::Open)
    }
    pub async fn adopted_configuration(
        &self,
        id: String,
        through: Option<u64>,
    ) -> std::result::Result<read::AdoptedConfiguration, AgentError> {
        read::adopted_configuration(self, id, through).await
    }
}
fn contiguous_page(
    events: Vec<dim_agent_runtime::QueryEvent>,
    after: u64,
    end: u64,
) -> Result<Vec<Arc<AgentEvent>>> {
    let expected = end - after;
    if events.len() as u64 != expected
        || events.iter().zip(after + 1..=end).any(|(row, sequence)| {
            row.position.sequence != sequence || row.event.sequence != sequence
        })
    {
        return Err(AgentError::Storage(
            "Timeline read contains a sequence gap".into(),
        ));
    }
    Ok(events.into_iter().map(|row| row.event).collect())
}

async fn open_page(
    timeline: &Timeline,
    after: u64,
    limit: usize,
    through: u64,
) -> Result<Vec<Arc<AgentEvent>>> {
    if after >= through || limit == 0 {
        return Ok(vec![]);
    }
    let target = after
        .saturating_add(u64::try_from(limit).unwrap_or(u64::MAX))
        .min(through);
    let end = timeline.batch_end_at(target).await?;
    if end < target || end > through {
        return Err(AgentError::Storage(
            "invalid Timeline batch boundary".into(),
        ));
    }
    let count = end
        .checked_sub(after)
        .and_then(NonZeroU64::new)
        .expect("a page keeps one fact");
    let reply = timeline
        .query(TimelineQuery {
            scope: TimelineQueryScope::Branch,
            from: Some(TimelinePosition {
                branch_id: timeline.branch_id(),
                sequence: after + 1,
            }),
            through: Some(end),
            include_publishing: false,
            query: QuerySpec {
                filter: None,
                select: QuerySelect::Events,
                group_by: vec![],
                pick: None,
                order_by: vec![],
            },
            page: Some(QueryPage {
                limit: count,
                after: None,
            }),
        })
        .await?;
    let QueryOutput::Events { events } = reply.result else {
        unreachable!("event selection returns events")
    };
    contiguous_page(events, after, end)
}

impl TimelineTree {
    fn create_failed(info: &TimelineInfo, error: &AgentError) -> BranchCreateFailedData {
        let branch = info.id.clone();
        let create_event = info.create_anchor.expect("child creation anchor");
        match error {
            AgentError::Cancelled(_) | AgentError::Closed(_) => BranchCreateFailedData::Cancelled {
                branch,
                create_event,
                reason: "branch creation cancelled".into(),
            },
            _ => BranchCreateFailedData::Failed {
                branch,
                create_event,
                error: "branch creation failed".into(),
            },
        }
    }
    fn log_create_settled(&self, info: &TimelineInfo, parent: &str, error: &AgentError) {
        let cancelled = matches!(error, AgentError::Cancelled(_) | AgentError::Closed(_));
        let create_event = info.create_anchor.expect("child creation anchor");
        match (&info.source, cancelled) {
            (
                Some(BranchSource::Tool {
                    turn_id,
                    request_id,
                    call_id,
                }),
                false,
            ) => tracing::error!(
                session_id = %self.session_id,
                branch = %info.id,
                parent,
                turn_id,
                request_id,
                call_id,
                create_event,
                %error,
                "branch creation failed"
            ),
            (
                Some(BranchSource::Tool {
                    turn_id,
                    request_id,
                    call_id,
                }),
                true,
            ) => tracing::info!(
                session_id = %self.session_id,
                branch = %info.id,
                parent,
                turn_id,
                request_id,
                call_id,
                create_event,
                %error,
                "branch creation cancelled"
            ),
            (
                Some(BranchSource::Host { operation_id } | BranchSource::User { operation_id }),
                false,
            ) => tracing::error!(
                session_id = %self.session_id,
                branch = %info.id,
                parent,
                operation_id,
                create_event,
                %error,
                "branch creation failed"
            ),
            (
                Some(BranchSource::Host { operation_id } | BranchSource::User { operation_id }),
                true,
            ) => tracing::info!(
                session_id = %self.session_id,
                branch = %info.id,
                parent,
                operation_id,
                create_event,
                %error,
                "branch creation cancelled"
            ),
            (None, false) => tracing::error!(
                session_id = %self.session_id,
                branch = %info.id,
                parent,
                create_event,
                %error,
                "branch creation failed"
            ),
            (None, true) => tracing::info!(
                session_id = %self.session_id,
                branch = %info.id,
                parent,
                create_event,
                %error,
                "branch creation cancelled"
            ),
        }
    }
    fn record_create_failed(&self, info: &TimelineInfo, error: &AgentError) -> Result<()> {
        let parent = info.parent.as_deref().expect("failed child has parent");
        self.log_create_settled(info, parent, error);
        let parent = self
            .owned_context(parent)
            .ok_or_else(|| AgentError::UnknownBranch(parent.into()))?;
        parent
            .timeline()
            .append(EventKind::BranchCreateFailed(Self::create_failed(info, error)).into())?;
        Ok(())
    }
    fn complete_end(&self, info: &TimelineInfo, end_event: u64, data: BranchEndData) -> Result<()> {
        let Some(parent) = info.parent.as_deref() else {
            return Ok(());
        };
        let parent = self
            .owned_context(parent)
            .ok_or_else(|| AgentError::UnknownBranch(parent.into()))?;
        parent
            .timeline()
            .append(
                EventKind::BranchEnded(BranchEndedData {
                    branch: info.id.clone(),
                    end_event,
                    source: data.source,
                    ancestor: data.ancestor,
                })
                .into(),
            )
            .map(|_| ())
    }
    async fn forked_at(&self, head: u64) -> Result<Option<u64>> {
        let reply = self
            .store
            .query(
                &self.stored_scope(ROOT_BRANCH_ID, 1, head),
                &QuerySpec {
                    filter: Some(QueryFilter::In {
                        value: QueryOperand::Field {
                            path: "kind".into(),
                        },
                        values: vec!["session/forked".into()],
                    }),
                    select: QuerySelect::Fields {
                        fields: vec!["position.sequence".into()],
                    },
                    group_by: vec![],
                    pick: Some(QueryPick::Last),
                    order_by: vec![],
                },
                Some(&QueryPage {
                    limit: NonZeroU64::MIN,
                    after: None,
                }),
            )
            .await?;
        let QueryOutput::Rows { rows } = reply.result else {
            unreachable!("fork fact positions")
        };
        Ok(rows.into_iter().next().map(|row| {
            let [QueryValue::Value { value }] =
                <[_; 1]>::try_from(row.values).expect("one fork fact position")
            else {
                unreachable!("fork fact position")
            };
            value.as_u64().expect("event sequence is unsigned")
        }))
    }
    async fn end_copied(&self, info: &TimelineInfo, head: u64) -> Result<EndedLine> {
        let head = self
            .append_stored(
                &info.id,
                head,
                EventKind::BranchEnd(BranchEndData {
                    source: BranchSource::Host {
                        operation_id: "session.fork".into(),
                    },
                    ancestor: None,
                    final_message: None,
                }),
            )
            .await?;
        self.step_finished().await;
        let Some((end_event, data)) = self.own_end(&info.id, head).await? else {
            return Err(AgentError::fault(
                "TimelineTree",
                "the fork's end was not stored",
            ));
        };
        self.complete_end(info, end_event, data)?;
        Ok(EndedLine {
            head,
            info: info.clone(),
            end_event: Some(end_event),
        })
    }
    async fn child_terminal(
        &self,
        parent: &str,
        child: &str,
        head: u64,
    ) -> Result<Option<ChildTerminal>> {
        let reply = self
            .store
            .query(
                &self.stored_scope(parent, 1, head),
                &QuerySpec {
                    filter: Some(QueryFilter::And {
                        conditions: vec![
                            QueryFilter::In {
                                value: QueryOperand::Field {
                                    path: "kind".into(),
                                },
                                values: vec!["branch/create-failed".into(), "branch/ended".into()],
                            },
                            QueryFilter::In {
                                value: QueryOperand::Field {
                                    path: "data.branch".into(),
                                },
                                values: vec![child.into()],
                            },
                            QueryFilter::TextCandidate {
                                field: "data".into(),
                                partition_by: vec![],
                                terms: vec![child.into()],
                            },
                        ],
                    }),
                    select: QuerySelect::Fields {
                        fields: vec!["kind".into(), "data.endEvent".into()],
                    },
                    group_by: vec![],
                    pick: Some(QueryPick::Last),
                    order_by: vec![],
                },
                Some(&QueryPage {
                    limit: NonZeroU64::MIN,
                    after: None,
                }),
            )
            .await?;
        let QueryOutput::Rows { rows } = reply.result else {
            unreachable!("child terminal fields")
        };
        Ok(rows.into_iter().next().map(|row| {
            let [QueryValue::Value { value: kind }, end_event] =
                <[_; 2]>::try_from(row.values).expect("child terminal fields")
            else {
                unreachable!("child terminal kind")
            };
            if kind == "branch/ended" {
                let QueryValue::Value { value: end_event } = end_event else {
                    unreachable!("ended child position")
                };
                ChildTerminal::Ended(end_event.as_u64().expect("ended child sequence"))
            } else {
                ChildTerminal::CreateFailed
            }
        }))
    }

    fn stored_scope(
        &self,
        branch: &str,
        from: u64,
        through: u64,
    ) -> dim_agent_runtime::TimelineReadScope {
        dim_agent_runtime::TimelineReadScope {
            key: TimelineKey {
                session_id: self.session_id.clone(),
                branch_id: branch.into(),
            },
            through,
            segments: vec![dim_agent_runtime::TimelineReadSegment {
                branch_id: branch.into(),
                from,
                through,
                stored_through: through,
                tail: vec![],
            }],
        }
    }
    fn stored_descendants(id: &str, stored: &BTreeMap<String, StoredBranch>) -> Vec<String> {
        let mut children: BTreeMap<&str, Vec<&str>> = BTreeMap::new();
        for branch in stored.values() {
            if let Some(parent) = branch.info.parent.as_deref() {
                children.entry(parent).or_default().push(&branch.info.id);
            }
        }
        let mut found = Vec::new();
        let mut pending = vec![(id, 0usize)];
        while let Some((parent, depth)) = pending.pop() {
            for child in children.get(parent).into_iter().flatten() {
                found.push(((*child).to_owned(), depth + 1));
                pending.push((child, depth + 1));
            }
        }
        found.sort_by_key(|found| std::cmp::Reverse(found.1));
        found.into_iter().map(|(id, _)| id).collect()
    }
    async fn complete_stored_ends(
        &self,
        line: &TimelineInfo,
        stored: &mut BTreeMap<String, StoredBranch>,
    ) -> Result<()> {
        for id in Self::stored_descendants(&line.id, stored) {
            let parent = stored[&id]
                .info
                .parent
                .clone()
                .expect("a stored descendant has a parent");
            let ended = matches!(
                self.child_terminal(&parent, &id, stored[&parent].sequence)
                    .await?,
                Some(ChildTerminal::Ended(_))
            );
            self.step_finished().await;
            if ended {
                continue;
            }
            let head = stored[&id].sequence;
            let own_end = self.own_end(&id, head).await?;
            self.step_finished().await;
            let Some((end_event, data)) = own_end else {
                continue;
            };
            let parent_head = stored[&parent].sequence;
            let head = self
                .append_stored(
                    &parent,
                    parent_head,
                    EventKind::BranchEnded(BranchEndedData {
                        branch: id.clone(),
                        end_event,
                        source: data.source,
                        ancestor: data.ancestor,
                    }),
                )
                .await?;
            self.step_finished().await;
            stored
                .get_mut(&parent)
                .expect("the parent is stored")
                .sequence = head;
        }
        Ok(())
    }
    async fn append_stored(&self, branch: &str, head: u64, kind: EventKind) -> Result<u64> {
        let key = TimelineKey {
            session_id: self.session_id.clone(),
            branch_id: branch.into(),
        };
        let sequence = head + 1;
        let event = Arc::new(AgentEvent {
            id: uuid::Uuid::now_v7().to_string(),
            sequence,
            create_at: dim_agent_runtime::core::unix_millis(),
            tags: None,
            parent_call_id: None,
            kind,
        });
        let (published, wait) = oneshot::channel();
        self.store.append(
            key,
            vec![StoredEvent {
                event,
                trace: None,
                batch_end: sequence,
            }],
            Box::new(move |result| {
                let _ = published.send(result);
            }),
        )?;
        wait.await.expect("the store publishes each append once")?;
        Ok(sequence)
    }
    fn settle_failed(&self, info: &TimelineInfo, error: AgentError) -> AgentError {
        match self.record_create_failed(info, &error) {
            Ok(()) => error,
            Err(record_error) => {
                self.state
                    .lock()
                    .unwrap()
                    .cleanup_errors
                    .push(record_error.clone());
                error.with_cleanup(record_error)
            }
        }
    }
    async fn created(&self, branch: &str, head: u64) -> Result<bool> {
        let scope = self.stored_scope(branch, 1, head);
        let reply = self
            .store
            .query(
                &scope,
                &QuerySpec {
                    filter: Some(QueryFilter::And {
                        conditions: vec![
                            QueryFilter::In {
                                value: QueryOperand::Field {
                                    path: "kind".into(),
                                },
                                values: vec!["input/message".into()],
                            },
                            QueryFilter::Or {
                                conditions: vec![
                                    QueryFilter::In {
                                        value: QueryOperand::Field {
                                            path: "data.mode".into(),
                                        },
                                        values: vec!["queue".into()],
                                    },
                                    QueryFilter::And {
                                        conditions: vec![
                                            QueryFilter::Not {
                                                condition: Box::new(QueryFilter::Present {
                                                    value: QueryOperand::Field {
                                                        path: "data.mode".into(),
                                                    },
                                                }),
                                            },
                                            QueryFilter::Present {
                                                value: QueryOperand::Field {
                                                    path: "data.user.content".into(),
                                                },
                                            },
                                        ],
                                    },
                                ],
                            },
                            QueryFilter::Exists {
                                condition: Box::new(QueryFilter::And {
                                    conditions: vec![
                                        QueryFilter::In {
                                            value: QueryOperand::Field {
                                                path: "kind".into(),
                                            },
                                            values: vec!["branch/start".into()],
                                        },
                                        QueryFilter::Compare {
                                            left: QueryOperand::Field {
                                                path: "position.sequence".into(),
                                            },
                                            comparison: QueryComparison::Lt,
                                            right: QueryOperand::Outer {
                                                path: "position.sequence".into(),
                                            },
                                        },
                                    ],
                                }),
                            },
                        ],
                    }),
                    select: QuerySelect::Exists,
                    group_by: vec![],
                    pick: None,
                    order_by: vec![],
                },
                None,
            )
            .await?;
        let QueryOutput::Exists { exists } = reply.result else {
            unreachable!("existence selection returns a boolean")
        };
        Ok(exists)
    }
    fn new(
        factory: Arc<TimelineFactory>,
        store: Arc<dyn TimelineStore>,
        session_id: String,
        ctx: Ctx,
    ) -> Arc<Self> {
        Arc::new_cyclic(|weak| Self {
            weak: weak.clone(),
            state: Mutex::new(TreeState {
                nodes: BTreeMap::new(),
                ended: BTreeMap::new(),
                pending: BTreeMap::new(),
                undelivered: BTreeMap::new(),
                default: ROOT_BRANCH_ID.into(),
                default_from: None,
                closing: false,
                cleanup_errors: Vec::new(),
                admitting: 0,
            }),
            factory,
            store,
            session_id,
            ctx,
            reporter: OnceLock::new(),
            cancel: CancellationToken::new(),
            builds: TaskTracker::new(),
            close_result: watch::channel(None).0,
            close_task: Mutex::new(None),
            close_started: AtomicBool::new(false),
            end_notify: tokio::sync::Notify::new(),
            default_moved: watch::channel(0).0,
            retry: tokio::sync::Mutex::new(()),
            operations: Arc::new(tokio::sync::Mutex::new(())),
            settling: TaskTracker::new(),
            admitted: tokio::sync::Notify::new(),
        })
    }
    fn owned_context(&self, id: &str) -> Option<Arc<BranchRuntime>> {
        self.state
            .lock()
            .unwrap()
            .nodes
            .get(id)
            .and_then(|node| node.context.clone())
    }
    fn reserve(
        &self,
        state: &mut TreeState,
        info: TimelineInfo,
        idle_notice: IdleNotice,
    ) -> Result<ReadyWait> {
        if state.closing {
            return Err(AgentError::Closed("TimelineTree".into()));
        }
        if state.nodes.contains_key(&info.id) {
            return Err(AgentError::InvalidInput(
                "branch identity is already occupied".into(),
            ));
        }
        let (ready, receiver) = watch::channel(None);
        let (turn_end, _) = watch::channel(0);
        state.nodes.insert(
            info.id.clone(),
            Node {
                info,
                opening_idle_notice: idle_notice,
                context: None,
                ready,
                turn_end,
                started: false,
                owed: VecDeque::new(),
            },
        );
        Ok(receiver)
    }
    fn launch(
        &self,
        state: &mut TreeState,
        id: String,
        ancestors: Vec<(String, u64)>,
        validate: Option<(Timeline, u64)>,
        opening: Opening,
    ) {
        let node = state.nodes.get_mut(&id).expect("reserved branch");
        node.started = true;
        let ready = node.ready.clone();
        let info = node.info.clone();
        let parent_ready = info.parent.as_ref().map(|parent| {
            state
                .nodes
                .get(parent)
                .expect("owned parent")
                .ready
                .subscribe()
        });
        let owner = self.weak.upgrade().expect("tree owns branch creation");
        self.builds.spawn(async move {
            let mut acquired = None;
            let mut cleanup_failure = None;
            let mut started = false;
            let mut outcome = AssertUnwindSafe(async {
                if let Some(parent_ready) = parent_ready {
                    tokio::select! {
                        result = Self::await_branch(parent_ready) => { result?; }
                        _ = owner.cancel.cancelled() => {
                            return Err(AgentError::Cancelled("branch creation".into()));
                        }
                    }
                }
                if let Some((timeline, through)) = &validate {
                    let validation = tokio::time::timeout(
                        owner.factory.startup_timeout(),
                        crate::history::validate_context_boundary_at(timeline, *through),
                    );
                    let boundary = tokio::select! {
                        result = validation =>
                            result.map_err(|_| {
                                AgentError::Build(
                                    "branch opening timed out during boundary validation".into(),
                                )
                            })??,
                        _ = owner.cancel.cancelled() => return Err(AgentError::Cancelled("branch creation".into())),
                    };
                    boundary.map_err(AgentError::InvalidInput)?;
                }
                let built = owner
                    .factory
                    .build(id.clone(), ancestors, owner.cancel.child_token())
                    .await;
                let context = match built {
                    Err(error) => {
                        cleanup_failure = error.cleanup.clone();
                        return Err(error.into());
                    }
                    Ok(context) => context,
                };
                acquired = Some(context.clone());
                owner
                    .state
                    .lock()
                    .unwrap()
                    .nodes
                    .get_mut(&id)
                    .expect("building branch")
                    .context = Some(context.clone());
                let kind = match &opening {
                    Opening::Start { start, .. } if start.parent.is_some() => OpeningKind::Child,
                    Opening::Start { .. } => OpeningKind::Root,
                    Opening::Resume => OpeningKind::Resume,
                };
                let (opening, mut first) = match opening {
                    Opening::Start { start, first } => (EventKind::BranchStart(start), first),
                    Opening::Resume => (EventKind::BranchResume(BranchResumeData {}), None),
                };
                if let (Some(parent), Some((timeline, cut)), Some(input)) =
                    (&info.parent, &validate, &mut first)
                {
                    let live = tokio::time::timeout(owner.factory.startup_timeout(), async {
                        let roster = owner
                            .keyed_live(parent, timeline, *cut, &roster_key())
                            .await?;
                        let above = owner.keyed_live(parent, timeline, *cut, &parent_key()).await?;
                        Ok::<_, AgentError>((roster, above))
                    });
                    let (roster, above) = tokio::select! {
                        result = live =>
                            result.map_err(|_| {
                                AgentError::Build(
                                    "branch opening timed out during parent read".into(),
                                )
                            })??,
                        _ = owner.cancel.cancelled() => return Err(AgentError::Cancelled("branch creation".into())),
                    };
                    if roster {
                        input.blocks.push(roster_open_block(&info.id, parent));
                    }
                    if above {
                        input.blocks.push(parent_open_block(parent, *cut));
                    }
                }
                let opened = context.timeline().append(opening.into())?;
                tokio::select! {
                    result = context.finish_opening(
                        opened.sequence,
                        owner.factory.startup_timeout(),
                        kind,
                    ) => result?,
                    _ = owner.cancel.cancelled() =>
                        return Err(AgentError::Cancelled("branch creation".into())),
                }
                if let Some(first) = first {
                    context.face().input(first).await?;
                    started = true;
                }
                if owner.cancel.is_cancelled() {
                    return Err(AgentError::Cancelled("branch creation".into()));
                }
                Ok(context)
            })
            .catch_unwind()
            .await
            .unwrap_or_else(|panic| {
                Err(AgentError::fault(
                    "TimelineTree build",
                    crate::host::panic_message(panic),
                ))
            });
            if let Ok(branch) = &outcome {
                let state = owner.state.lock().unwrap();
                if !state.closing {
                    if let Some(context) = &acquired {
                        context.activate();
                    }
                    ready.send_replace(Some(Ok(branch.clone())));
                    return;
                }
                drop(state);
                outcome = Err(AgentError::Cancelled("branch creation".into()));
            }
            if let (Err(error), Some(context)) = (&outcome, acquired) {
                let cleanup = AssertUnwindSafe(async { context.close().await })
                    .catch_unwind()
                    .await
                    .unwrap_or_else(|panic| {
                        Err(AgentError::fault(
                            "TimelineTree rollback",
                            crate::host::panic_message(panic),
                        ))
                    });
                if let Err(cleanup) = cleanup {
                    cleanup_failure = Some(cleanup.clone());
                    outcome = Err(error.clone().with_cleanup(cleanup));
                }
            }
            if info.parent.is_some()
                && !started
                && let Err(error) = &outcome
            {
                outcome = Err(owner.settle_failed(&info, error.clone()));
            }
            let mut state = owner.state.lock().unwrap();
            if let Some(error) = cleanup_failure {
                state.cleanup_errors.push(error);
            }
            state.nodes.remove(&id);
            ready.send_replace(Some(outcome));
        });
    }
    async fn page(
        &self,
        id: &str,
        after: u64,
        limit: usize,
        through: u64,
    ) -> Result<Vec<Arc<AgentEvent>>> {
        let head = self
            .head(id)
            .ok_or_else(|| AgentError::UnknownBranch(id.into()))?;
        if through > head {
            return Err(AgentError::InvalidInput(format!(
                "future timeline sequence {through}"
            )));
        }
        if through <= after {
            return Ok(Vec::new());
        }
        if let Some(context) = self.owned_context(id) {
            if after > 0 {
                context.timeline().batch_end(after).await?;
            }
            context.timeline().batch_end(through).await?;
            return open_page(context.timeline(), after, limit, through).await;
        }
        let key = TimelineKey {
            session_id: self.session_id.clone(),
            branch_id: id.into(),
        };
        if after > 0 {
            self.store.batch_end(&key, after).await?;
        }
        self.store.batch_end(&key, through).await?;
        if limit == 0 {
            return Ok(Vec::new());
        }
        let target = after
            .saturating_add(u64::try_from(limit).unwrap_or(u64::MAX))
            .min(through);
        let end = self.store.batch_end_at(&key, target).await?;
        if end < target || end > through {
            return Err(AgentError::Storage(
                "invalid Timeline batch boundary".into(),
            ));
        }
        let count = end
            .checked_sub(after)
            .and_then(NonZeroU64::new)
            .expect("a page keeps one fact");
        let scope = self.stored_scope(id, after + 1, end);
        let reply = self
            .store
            .query(
                &scope,
                &QuerySpec {
                    filter: None,
                    select: QuerySelect::Events,
                    group_by: vec![],
                    pick: None,
                    order_by: vec![],
                },
                Some(&QueryPage {
                    limit: count,
                    after: None,
                }),
            )
            .await?;
        let QueryOutput::Events { events } = reply.result else {
            unreachable!("event selection returns events")
        };
        contiguous_page(events, after, end)
    }
    async fn query(
        &self,
        id: &str,
        query: TimelineQuery,
    ) -> Result<dim_agent_runtime::TimelineQueryReply> {
        if query.scope == TimelineQueryScope::Chain && query.include_publishing {
            return Err(AgentError::InvalidInput(
                "a tree chain query stops at the published head".into(),
            ));
        }
        if let Some(context) = self.owned_context(id) {
            return context.timeline().query(query).await;
        }
        let head = self
            .ended_head(id)
            .ok_or_else(|| AgentError::UnknownBranch(id.into()))?;
        query.query.validate(query.page.as_ref())?;
        if query.through.is_none() && query.page.as_ref().is_some_and(|page| page.after.is_some()) {
            return Err(AgentError::InvalidInput(
                "continued queries require the original through".into(),
            ));
        }
        let through = query.through.unwrap_or(head);
        if through > head {
            return Err(AgentError::InvalidInput(format!(
                "future timeline sequence {through}"
            )));
        }
        let mut scope = self.stored_scope(id, 1, through);
        if query.scope == TimelineQueryScope::Chain {
            let state = self.state.lock().unwrap();
            let mut info = &state.ended.get(id).expect("the line ended").info;
            let mut ancestors = Vec::new();
            while let Some(parent) = &info.parent {
                let cut = info
                    .branch_point
                    .expect("a child records its inherited cut");
                if cut > 0 {
                    ancestors.extend(self.stored_scope(parent, 1, cut).segments);
                }
                info = state
                    .nodes
                    .get(parent)
                    .map(|node| &node.info)
                    .or_else(|| state.ended.get(parent).map(|line| &line.info))
                    .expect("the directory retains each ancestor");
            }
            ancestors.reverse();
            ancestors.extend(scope.segments);
            scope.segments = ancestors;
        }
        if let Some(from) = query.from {
            let index = scope
                .segments
                .iter()
                .position(|segment| segment.branch_id == from.branch_id)
                .ok_or_else(|| {
                    AgentError::InvalidInput("query start is outside its branch scope".into())
                })?;
            if from.sequence == 0 || from.sequence > scope.segments[index].through {
                return Err(AgentError::InvalidInput(
                    "query start is outside its sequence range".into(),
                ));
            }
            scope.segments.drain(..index);
            scope.segments[0].from = from.sequence;
        }
        let result = self
            .store
            .query(&scope, &query.query, query.page.as_ref())
            .await?;
        Ok(dim_agent_runtime::TimelineQueryReply {
            through,
            result: result.result,
            next: result.next,
        })
    }
    async fn batch_end_of(&self, id: &str, sequence: u64) -> Result<()> {
        if let Some(context) = self.owned_context(id) {
            return context.timeline().batch_end(sequence).await;
        }
        if self.ended_head(id).is_none() {
            return Err(AgentError::UnknownBranch(id.into()));
        }
        let key = TimelineKey {
            session_id: self.session_id.clone(),
            branch_id: id.into(),
        };
        self.store.batch_end(&key, sequence).await
    }
    async fn activity_after(&self, id: &str, from: u64, through: u64) -> Result<bool> {
        if through <= from {
            return Ok(false);
        }
        let scope = self.stored_scope(id, from + 1, through);
        let reply = self
            .store
            .query(
                &scope,
                &QuerySpec {
                    filter: Some(QueryFilter::Or {
                        conditions: vec![
                            QueryFilter::In {
                                value: QueryOperand::Field {
                                    path: "kind".into(),
                                },
                                values: vec!["step/tool-use".into()],
                            },
                            QueryFilter::And {
                                conditions: vec![
                                    QueryFilter::In {
                                        value: QueryOperand::Field {
                                            path: "kind".into(),
                                        },
                                        values: vec!["input/message".into()],
                                    },
                                    QueryFilter::Present {
                                        value: QueryOperand::Field {
                                            path: "data.user.content".into(),
                                        },
                                    },
                                ],
                            },
                        ],
                    }),
                    select: QuerySelect::Exists,
                    group_by: vec![],
                    pick: None,
                    order_by: vec![],
                },
                None,
            )
            .await?;
        let QueryOutput::Exists { exists } = reply.result else {
            unreachable!("existence selection returns a boolean")
        };
        Ok(exists)
    }
    async fn keyed_live(
        &self,
        parent: &str,
        timeline: &Timeline,
        cut: u64,
        key: &str,
    ) -> Result<bool> {
        let mut chain = timeline.ancestors();
        chain.push((parent.to_owned(), cut));
        let skip_root = key == parent_key();
        for (line, through) in chain.into_iter().rev() {
            if self.info(&line).is_none() || (skip_root && line == ROOT_BRANCH_ID) {
                continue;
            }
            let scope = self.stored_scope(&line, 1, through);
            let reply = self
                .store
                .query(
                    &scope,
                    &QuerySpec {
                        filter: Some(QueryFilter::And {
                            conditions: vec![
                                QueryFilter::In {
                                    value: QueryOperand::Field {
                                        path: "kind".into(),
                                    },
                                    values: vec!["input/message".into()],
                                },
                                QueryFilter::Any {
                                    field: "data.blocks".into(),
                                    condition: Box::new(QueryFilter::In {
                                        value: QueryOperand::Element { path: "key".into() },
                                        values: vec![key.into()],
                                    }),
                                },
                            ],
                        }),
                        select: QuerySelect::Fields {
                            fields: vec!["data.blocks[].key".into(), "data.blocks[].retire".into()],
                        },
                        group_by: vec![],
                        pick: Some(QueryPick::Last),
                        order_by: vec![],
                    },
                    Some(&QueryPage {
                        limit: NonZeroU64::MIN,
                        after: None,
                    }),
                )
                .await?;
            let QueryOutput::Rows { rows } = reply.result else {
                unreachable!("field selection returns rows")
            };
            if let Some(row) = rows.first() {
                let [
                    QueryValue::Elements { values: keys },
                    QueryValue::Elements { values: retires },
                ] = row.values.as_slice()
                else {
                    unreachable!("input block projections retain array positions")
                };
                for (found, retire) in keys.iter().zip(retires).rev() {
                    let selected = match found {
                        QueryValue::Value { value } => value.as_str() == Some(key),
                        _ => false,
                    };
                    if selected {
                        return Ok(!matches!(
                            retire,
                            QueryValue::Value {
                                value: serde_json::Value::Bool(true)
                            }
                        ));
                    }
                }
                unreachable!("selected input has a matching keyed block");
            }
        }
        Ok(false)
    }
    fn head(&self, id: &str) -> Option<u64> {
        if let Some(ended) = self.state.lock().unwrap().ended.get(id) {
            return Some(ended.head);
        }
        self.owned_context(id)
            .map(|context| context.timeline().sequence())
    }
    fn turn_ends(&self, id: &str) -> Option<watch::Receiver<u64>> {
        self.state
            .lock()
            .unwrap()
            .nodes
            .get(id)
            .map(|node| node.turn_end.subscribe())
    }
    async fn lifecycle(&self, branch: &str, head: u64) -> Result<(Option<u64>, Option<u64>)> {
        let result = self
            .store
            .query(
                &self.stored_scope(branch, 1, head),
                &QuerySpec {
                    filter: Some(QueryFilter::In {
                        value: QueryOperand::Field {
                            path: "kind".into(),
                        },
                        values: vec!["branch/start".into(), "branch/end".into()],
                    }),
                    select: QuerySelect::Fields {
                        fields: vec!["kind".into(), "position.sequence".into()],
                    },
                    group_by: vec!["kind".into()],
                    pick: Some(QueryPick::Last),
                    order_by: vec![],
                },
                Some(&QueryPage {
                    limit: NonZeroU64::new(2).unwrap(),
                    after: None,
                }),
            )
            .await?;
        let QueryOutput::Rows { rows } = result.result else {
            unreachable!("branch lifecycle positions")
        };
        let mut opening = None;
        let mut ending = None;
        for row in rows {
            let [
                QueryValue::Value { value: kind },
                QueryValue::Value { value: position },
            ] = <[_; 2]>::try_from(row.values).expect("lifecycle fields")
            else {
                unreachable!("lifecycle position")
            };
            let position = position.as_u64().expect("lifecycle sequence");
            if kind == "branch/end" {
                ending = Some(position);
            } else {
                opening = Some(position);
            }
        }
        Ok((opening, ending))
    }
    async fn own_end(&self, branch: &str, head: u64) -> Result<Option<(u64, BranchEndData)>> {
        let scope = self.stored_scope(branch, 1, head);
        let reply = self
            .store
            .query(
                &scope,
                &QuerySpec {
                    filter: Some(QueryFilter::In {
                        value: QueryOperand::Field {
                            path: "kind".into(),
                        },
                        values: vec!["branch/end".into()],
                    }),
                    select: QuerySelect::Fields {
                        fields: vec!["position.sequence".into(), "data".into()],
                    },
                    group_by: vec![],
                    pick: Some(QueryPick::Last),
                    order_by: vec![],
                },
                Some(&QueryPage {
                    limit: NonZeroU64::MIN,
                    after: None,
                }),
            )
            .await?;
        let QueryOutput::Rows { rows } = reply.result else {
            unreachable!("field selection returns rows")
        };
        Ok(rows.into_iter().next().map(|row| {
            let [
                QueryValue::Value { value: sequence },
                QueryValue::Value { value: data },
            ] = row.values.as_slice()
            else {
                unreachable!("branch end has a sequence and data")
            };
            (
                sequence.as_u64().expect("event sequence is unsigned"),
                serde_json::from_value(data.clone())
                    .expect("branch end follows its event contract"),
            )
        }))
    }
    async fn creation_source(
        &self,
        parent: &str,
        child: &str,
        anchor: u64,
    ) -> Result<Option<BranchSource>> {
        let scope = self.stored_scope(parent, anchor, anchor);
        let reply = self
            .store
            .query(
                &scope,
                &QuerySpec {
                    filter: Some(QueryFilter::And {
                        conditions: vec![
                            QueryFilter::In {
                                value: QueryOperand::Field {
                                    path: "kind".into(),
                                },
                                values: vec!["branch/create".into()],
                            },
                            QueryFilter::In {
                                value: QueryOperand::Field {
                                    path: "data.branch".into(),
                                },
                                values: vec![child.into()],
                            },
                        ],
                    }),
                    select: QuerySelect::Fields {
                        fields: vec!["data.source".into()],
                    },
                    group_by: vec![],
                    pick: None,
                    order_by: vec![],
                },
                Some(&QueryPage {
                    limit: NonZeroU64::MIN,
                    after: None,
                }),
            )
            .await?;
        let QueryOutput::Rows { rows } = reply.result else {
            unreachable!("field selection returns rows")
        };
        Ok(rows.into_iter().next().map(|row| {
            let [QueryValue::Value { value: source }] = row.values.as_slice() else {
                unreachable!("branch create has a source")
            };
            serde_json::from_value(source.clone())
                .expect("branch source follows its event contract")
        }))
    }
    async fn recorded_title(&self, parent: &str, at: u64) -> Result<String> {
        let reply = self
            .store
            .query(
                &self.stored_scope(parent, at, at),
                &QuerySpec {
                    filter: None,
                    select: QuerySelect::Fields {
                        fields: vec!["data.title".into(), "data.prompt".into()],
                    },
                    group_by: vec![],
                    pick: None,
                    order_by: vec![],
                },
                Some(&QueryPage {
                    limit: NonZeroU64::MIN,
                    after: None,
                }),
            )
            .await?;
        let QueryOutput::Rows { rows } = reply.result else {
            unreachable!("field selection returns rows")
        };
        let Some(row) = rows.into_iter().next() else {
            return Err(AgentError::Storage(format!(
                "line {parent} holds no branch/create at {at}"
            )));
        };
        let [title, prompt] = row.values.as_slice() else {
            return Err(AgentError::Storage(format!(
                "branch/create at {at} on {parent} carries no title and prompt"
            )));
        };
        let title = match title {
            QueryValue::Missing => None,
            QueryValue::Value {
                value: serde_json::Value::String(title),
            } => Some(title.as_str()),
            QueryValue::Value {
                value: serde_json::Value::Null,
            } => None,
            _ => {
                return Err(AgentError::Storage(format!(
                    "branch/create at {at} on {parent} carries a non-string title"
                )));
            }
        };
        let QueryValue::Value {
            value: serde_json::Value::String(prompt),
        } = prompt
        else {
            return Err(AgentError::Storage(format!(
                "branch/create at {at} on {parent} carries no prompt"
            )));
        };
        Ok(dim_agent_types::branch_title(title, prompt))
    }
    async fn ensure_title(&self, info: &mut TimelineInfo) -> Result<()> {
        if info.title.is_none()
            && let Some(parent) = info.parent.clone()
        {
            let at = info
                .create_anchor
                .expect("validated child creation position");
            info.title = Some(self.recorded_title(&parent, at).await?);
            self.step_finished().await;
        }
        Ok(())
    }
    fn ended_head(&self, id: &str) -> Option<u64> {
        self.state
            .lock()
            .unwrap()
            .ended
            .get(id)
            .map(|ended| ended.head)
    }
    fn info(&self, id: &str) -> Option<TimelineInfo> {
        let state = self.state.lock().unwrap();
        state
            .nodes
            .get(id)
            .map(|node| node.info.clone())
            .or_else(|| state.ended.get(id).map(|ended| ended.info.clone()))
    }
    async fn end_with_final(
        &self,
        id: &str,
        source: BranchSource,
        final_message: Option<String>,
    ) -> Result<()> {
        let _operations = self.operations.lock().await;
        let context = self.end_admission(id)?;
        let data = BranchEndData {
            source,
            ancestor: None,
            final_message,
        };
        let appended = context.timeline().append_registered(
            EventKind::BranchEnd(data.clone()).into(),
            |event| {
                if context.ended() {
                    return Err(AgentError::BranchEnded(id.into()));
                }
                context.mark_ended(event.sequence);
                Ok(())
            },
        );
        if let Err(AgentError::BranchEnded(_) | AgentError::Closed(_)) = &appended
            && self.undelivered(id)
        {
            drop(_operations);
            let owner = self
                .weak
                .upgrade()
                .ok_or_else(|| AgentError::Closed("TimelineTree".into()))?;
            let admitted = self.admit()?;
            let line = id.to_owned();
            let (answer, wait) = oneshot::channel();
            self.settling.spawn(async move {
                let _ = answer.send(owner.retry_undelivered(&line).await);
            });
            drop(admitted);
            return wait
                .await
                .map_err(|_| AgentError::Closed("TimelineTree settling".into()))?;
        }
        appended?;
        drop(_operations);
        loop {
            let notified = self.end_notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            {
                let state = self.state.lock().unwrap();
                if let Some(undelivered) = state.undelivered.get(id) {
                    return Err(undelivered.error.clone());
                }
                if state.ended.contains_key(id) || state.pending.contains_key(id) {
                    return Ok(());
                }
                if state.closing {
                    return Err(AgentError::Closed("TimelineTree".into()));
                }
            }
            tokio::select! {
                _ = notified => {}
                _ = self.cancel.cancelled() => {
                    return Err(AgentError::Closed("TimelineTree".into()));
                }
            }
        }
    }
    fn end_admission(&self, id: &str) -> Result<Arc<BranchRuntime>> {
        let state = self.state.lock().unwrap();
        if state.closing {
            return Err(AgentError::Closed("TimelineTree".into()));
        }
        if id == ROOT_BRANCH_ID {
            return Err(AgentError::InvalidInput(
                "`main` cannot end; closing the Session is not an end".into(),
            ));
        }
        if state.ended.contains_key(id) {
            return Err(AgentError::BranchEnded(id.into()));
        }
        let node = state
            .nodes
            .get(id)
            .ok_or_else(|| AgentError::UnknownBranch(id.into()))?;
        if !matches!(&*node.ready.borrow(), Some(Ok(_))) {
            return Err(AgentError::UnknownBranch(id.into()));
        }
        if state.default == id || Self::protects(&state, id) {
            return Err(AgentError::refused(
                BranchRefusal::CannotEnd,
                format!("line {id} is the default branch or an ancestor of it"),
            ));
        }
        node.context
            .clone()
            .ok_or_else(|| AgentError::UnknownBranch(id.into()))
    }
    fn admit_open(state: &TreeState, opener: &str, max_open_lines: usize) -> Result<()> {
        if !Self::can_open(state, opener) {
            return Err(AgentError::refused(
                BranchRefusal::NotOpener,
                format!("line {opener} is not the root or the default branch"),
            ));
        }
        if Self::counted_tool_lines(state) >= max_open_lines {
            return Err(AgentError::refused(
                BranchRefusal::LimitReached,
                format!("the Session holds {max_open_lines} open tool lines"),
            ));
        }
        Ok(())
    }
    fn can_open(state: &TreeState, line: &str) -> bool {
        line == ROOT_BRANCH_ID || line == state.default.as_str()
    }
    fn counted_tool_lines(state: &TreeState) -> usize {
        state
            .nodes
            .iter()
            .filter(|(id, node)| {
                matches!(node.info.source, Some(BranchSource::Tool { .. }))
                    && id.as_str() != state.default.as_str()
                    && !Self::protects(state, id)
            })
            .count()
    }
    fn protects(state: &TreeState, id: &str) -> bool {
        let mut above = state
            .nodes
            .get(&state.default)
            .and_then(|node| node.info.parent.clone());
        while let Some(line) = above {
            if line == id {
                return true;
            }
            above = state
                .nodes
                .get(&line)
                .and_then(|node| node.info.parent.clone());
        }
        false
    }
    fn selectable(&self, state: &TreeState, id: &str) -> Result<()> {
        let Some(node) = state.nodes.get(id) else {
            return match state.ended.get(id) {
                Some(_) => Err(AgentError::BranchEnded(id.into())),
                None => Err(AgentError::UnknownBranch(id.into())),
            };
        };
        if !matches!(&*node.ready.borrow(), Some(Ok(_))) {
            return Err(AgentError::UnknownBranch(id.into()));
        }
        match &node.info.source {
            None => Ok(()),
            Some(BranchSource::Tool { .. } | BranchSource::User { .. }) => Ok(()),
            Some(BranchSource::Host { .. }) => Err(AgentError::refused(
                BranchRefusal::NotSelectable,
                format!("line {id} is not a conversation line"),
            )),
        }
        .inspect(|_| ())
    }
    async fn set_default_branch(&self, id: &str, source: BranchSource) -> Result<String> {
        let operations = self.operations.clone().lock_owned().await;
        let owner = self
            .weak
            .upgrade()
            .ok_or_else(|| AgentError::Closed("TimelineTree".into()))?;
        let admitted = self.admit()?;
        let (root, from) = {
            let state = self.state.lock().unwrap();
            if state.default == id {
                return Err(AgentError::refused(
                    BranchRefusal::AlreadyDefault,
                    format!("line {id} is already the default branch"),
                ));
            }
            self.selectable(&state, id)?;
            self.protected_chain(&state, id)?;
            let root = state
                .nodes
                .get(ROOT_BRANCH_ID)
                .and_then(|node| node.context.clone())
                .ok_or_else(|| AgentError::UnknownBranch(ROOT_BRANCH_ID.into()))?;
            let from = (state.default != ROOT_BRANCH_ID).then(|| state.default.clone());
            (root, from)
        };
        let data = BranchDefaultData {
            branch: id.into(),
            from: from.clone(),
            source,
        };
        let timeline = root.timeline().clone();
        let event = timeline.append(EventKind::BranchDefault(data).into())?;
        let branch = id.to_owned();
        let wait = self.settle(operations, async move {
            Self::published(&timeline, event.sequence).await?;
            owner.apply_default(&branch, from);
            Ok(branch)
        });
        drop(admitted);
        wait.await
            .map_err(|_| AgentError::Closed("TimelineTree settling".into()))?
    }
    fn settle<T: Send + 'static>(
        &self,
        operations: tokio::sync::OwnedMutexGuard<()>,
        work: impl std::future::Future<Output = Result<T>> + Send + 'static,
    ) -> oneshot::Receiver<Result<T>> {
        let (answer, wait) = oneshot::channel();
        self.settling.spawn(async move {
            let _operations = operations;
            let _ = answer.send(work.await);
        });
        wait
    }
    fn admit(&self) -> Result<Admission<'_>> {
        let mut state = self.state.lock().unwrap();
        if state.closing {
            return Err(AgentError::Closed("TimelineTree".into()));
        }
        state.admitting += 1;
        drop(state);
        Ok(Admission { tree: self })
    }
    async fn settled_admissions(&self) {
        loop {
            let admitted = self.admitted.notified();
            tokio::pin!(admitted);
            admitted.as_mut().enable();
            if self.state.lock().unwrap().admitting == 0 {
                return;
            }
            admitted.await;
        }
    }
    async fn published(timeline: &Timeline, sequence: u64) -> Result<()> {
        timeline.published(sequence).await.map_err(AgentError::from)
    }
    fn apply_default(&self, id: &str, from: Option<String>) {
        let transition = DefaultMove {
            from,
            to: id.to_owned(),
        };
        {
            let mut state = self.state.lock().unwrap();
            state.default = id.into();
            state.default_from = transition.from.clone();
            for line in [transition.from.clone(), Some(transition.to.clone())]
                .into_iter()
                .flatten()
            {
                if line == ROOT_BRANCH_ID {
                    continue;
                }
                if let Some(node) = state.nodes.get_mut(&line) {
                    node.owed.push_back(transition.clone());
                }
            }
        }
        self.default_moved.send_modify(|epoch| *epoch += 1);
    }
    fn next_move(&self, id: &str) -> Option<DefaultMove> {
        self.state
            .lock()
            .unwrap()
            .nodes
            .get_mut(id)?
            .owed
            .pop_front()
    }
    fn protected_chain(&self, state: &TreeState, id: &str) -> Result<()> {
        let mut line = Some(id.to_owned());
        while let Some(current) = line {
            let ending = state
                .nodes
                .get(&current)
                .and_then(|node| node.context.as_ref())
                .is_some_and(|context| context.ended());
            if state.ended.contains_key(&current) || ending {
                return Err(AgentError::refused(
                    BranchRefusal::Protected,
                    format!("line {current} is ending or ended"),
                ));
            }
            line = state
                .nodes
                .get(&current)
                .and_then(|node| node.info.parent.clone());
        }
        Ok(())
    }
    fn on_end(self: &Arc<Self>, id: &str, sequence: u64, data: BranchEndData) {
        if data.ancestor.is_some() {
            return;
        }
        let context = self
            .state
            .lock()
            .unwrap()
            .nodes
            .get(id)
            .and_then(|node| node.context.clone());
        let running = context
            .and_then(|context| context.face().state().ok())
            .is_some_and(|status| status.running);
        if running && matches!(data.source, BranchSource::Tool { .. }) {
            self.state
                .lock()
                .unwrap()
                .pending
                .insert(id.into(), PendingEnd { sequence, data });
            self.end_notify.notify_waiters();
            return;
        }
        self.close_ended(id, sequence, data);
    }
    fn on_turn_end(self: &Arc<Self>, id: &str, sequence: u64) {
        let pending = {
            let mut state = self.state.lock().unwrap();
            if let Some(node) = state.nodes.get(id) {
                node.turn_end.send_replace(sequence);
            }
            state.pending.remove(id)
        };
        if let Some(pending) = pending {
            self.close_ended(id, pending.sequence, pending.data);
        }
    }
    fn close_ended(self: &Arc<Self>, id: &str, sequence: u64, data: BranchEndData) {
        let owner = self.clone();
        let id = id.to_owned();
        {
            let state = self.state.lock().unwrap();
            if state.closing || state.ended.contains_key(&id) {
                return;
            }
            self.builds.spawn(async move {
                if let Err(error) = owner.finish_end(&id, sequence, data).await {
                    owner.state.lock().unwrap().cleanup_errors.push(error);
                }
                owner.end_notify.notify_waiters();
            });
        }
    }
    fn descendants(&self, id: &str) -> Vec<String> {
        let state = self.state.lock().unwrap();
        let mut found = Vec::new();
        let mut pending = vec![(id.to_owned(), 0usize)];
        while let Some((parent, depth)) = pending.pop() {
            for node in state
                .nodes
                .values()
                .filter(|node| node.info.parent.as_deref() == Some(parent.as_str()))
            {
                found.push((node.info.id.clone(), depth + 1));
                pending.push((node.info.id.clone(), depth + 1));
            }
        }
        found.sort_by_key(|found| std::cmp::Reverse(found.1));
        found.into_iter().map(|(id, _)| id).collect()
    }
    async fn finish_end(&self, id: &str, end_event: u64, data: BranchEndData) -> Result<()> {
        let mut errors = Vec::new();
        for child in self.descendants(id) {
            if let Err(error) = self.end_descendant(&child, id, &data.source).await {
                errors.push(error);
            }
        }
        if let Err(error) = self.close_and_record(id, end_event, data).await {
            errors.push(error);
        }
        AgentError::aggregate(errors)
    }
    async fn end_descendant(&self, id: &str, ancestor: &str, source: &BranchSource) -> Result<()> {
        let ready = {
            let state = self.state.lock().unwrap();
            if state.ended.contains_key(id) {
                return Ok(());
            }
            let node = state
                .nodes
                .get(id)
                .ok_or_else(|| AgentError::UnknownBranch(id.into()))?;
            (!matches!(&*node.ready.borrow(), Some(Ok(_)))).then(|| node.ready.subscribe())
        };
        if let Some(ready) = ready {
            tokio::select! {
                result = Self::await_branch(ready) => {
                    if result.is_err() {
                        return Ok(());
                    }
                }
                _ = self.cancel.cancelled() => {
                    return Err(AgentError::Closed("TimelineTree".into()));
                }
            }
        }
        let context = {
            let state = self.state.lock().unwrap();
            if state.ended.contains_key(id) {
                return Ok(());
            }
            state
                .nodes
                .get(id)
                .and_then(|node| node.context.clone())
                .ok_or_else(|| AgentError::UnknownBranch(id.into()))?
        };
        let data = BranchEndData {
            source: source.clone(),
            ancestor: Some(ancestor.into()),
            final_message: None,
        };
        let sequence = context.timeline().append_registered(
            EventKind::BranchEnd(data.clone()).into(),
            |event| {
                if context.ended() {
                    return Err(AgentError::BranchEnded(id.into()));
                }
                context.mark_ended(event.sequence);
                Ok(())
            },
        );
        let sequence = match sequence {
            Ok(event) => event.sequence,
            Err(AgentError::BranchEnded(_)) => return self.wait_ended(id).await,
            Err(AgentError::Closed(_)) if context.ended() => {
                return self.wait_ended(id).await;
            }
            Err(error) => return Err(error),
        };
        self.close_and_record(id, sequence, data).await
    }
    fn undelivered(&self, id: &str) -> bool {
        self.state.lock().unwrap().undelivered.contains_key(id)
    }
    async fn retry_undelivered(&self, id: &str) -> Result<()> {
        let _retry = self.retry.lock().await;
        let pending = self.state.lock().unwrap().undelivered.get(id).cloned();
        let Some(undelivered) = pending else {
            return Ok(());
        };
        self.close_and_record(id, undelivered.end_event, undelivered.data)
            .await
    }
    async fn wait_ended(&self, id: &str) -> Result<()> {
        loop {
            let notified = self.end_notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            let (retry, pending) = {
                let mut state = self.state.lock().unwrap();
                if state.undelivered.contains_key(id) {
                    (true, None)
                } else if state.ended.contains_key(id) {
                    return Ok(());
                } else if state.closing {
                    return Err(AgentError::Closed("TimelineTree".into()));
                } else {
                    (false, state.pending.remove(id))
                }
            };
            if retry {
                return self.retry_undelivered(id).await;
            }
            if let Some(pending) = pending {
                return self
                    .close_and_record(id, pending.sequence, pending.data)
                    .await;
            }
            tokio::select! {
                _ = notified => {}
                _ = self.cancel.cancelled() => {
                    return Err(AgentError::Closed("TimelineTree".into()));
                }
            }
        }
    }
    async fn close_and_record(&self, id: &str, end_event: u64, data: BranchEndData) -> Result<()> {
        let (context, info) = {
            let state = self.state.lock().unwrap();
            let node = state
                .nodes
                .get(id)
                .ok_or_else(|| AgentError::UnknownBranch(id.into()))?;
            (
                node.context
                    .clone()
                    .ok_or_else(|| AgentError::UnknownBranch(id.into()))?,
                node.info.clone(),
            )
        };
        let parent = info.parent.clone();
        let mut errors = Vec::new();
        let mut undelivered = false;
        if let Some(final_message) = &data.final_message
            && let Some(parent) = &parent
        {
            match self
                .deliver_final(parent, id, final_message, end_event)
                .await
            {
                Ok(()) | Err(AgentError::BranchEnded(_) | AgentError::Closed(_)) => {}
                Err(error) => {
                    errors.push(error);
                    undelivered = true;
                }
            }
        }
        if let Err(error) = context.close().await {
            errors.push(error);
        }
        #[cfg(feature = "testing")]
        testing::end_record(&self.session_id, id).await;
        if undelivered {
            let error = AgentError::aggregate(errors).expect_err("the delivery failed");
            self.state.lock().unwrap().undelivered.insert(
                id.into(),
                Undelivered {
                    end_event,
                    data,
                    error: error.clone(),
                },
            );
            return Err(error);
        }
        let head = context.timeline().sequence();
        let recorded = parent.as_deref().map_or(Ok(()), |parent| {
            self.owned_context(parent)
                .ok_or_else(|| AgentError::UnknownBranch(parent.into()))
                .and_then(|parent| {
                    parent
                        .timeline()
                        .append(
                            EventKind::BranchEnded(BranchEndedData {
                                branch: id.into(),
                                end_event,
                                source: data.source,
                                ancestor: data.ancestor,
                            })
                            .into(),
                        )
                        .map(|_| ())
                })
        });
        {
            let mut state = self.state.lock().unwrap();
            state.pending.remove(id);
            state.undelivered.remove(id);
            state.nodes.remove(id);
            state.ended.insert(
                id.into(),
                EndedLine {
                    head,
                    info: info.clone(),
                    end_event: Some(end_event),
                },
            );
        }
        if let Err(error) = recorded {
            errors.push(AgentError::Storage(format!(
                "ending line {id}: its result could not be recorded: {error}"
            )));
        }
        AgentError::aggregate(errors)
    }
    async fn deliver_final(
        &self,
        parent: &str,
        line: &str,
        message: &str,
        end_event: u64,
    ) -> Result<()> {
        let Some(context) = self.owned_context(parent) else {
            return Err(AgentError::UnknownBranch(parent.into()));
        };
        let data = InputMessageData {
            submission_id: Some(final_submission_id(line, end_event)),
            blocks: vec![message_block(line, parent, message, true)],
            mode: Some(InputMode::Steer),
            ..InputMessageData::default()
        };
        let timeline = context.timeline();
        let write = context.face().input(data).await?;
        Self::published(timeline, write.event.sequence).await
    }
    fn create_child(
        &self,
        parent: String,
        at: u64,
        options: BranchOptions,
        admission: CancellationToken,
        open: Option<ToolOpen>,
    ) -> BoxFuture<'_, Result<Arc<BranchRuntime>>> {
        Box::pin(async move {
            if self.state.lock().unwrap().ended.contains_key(&parent) {
                return Err(AgentError::BranchEnded(parent.clone()));
            }
            if !self
                .state
                .lock()
                .unwrap()
                .nodes
                .get(&parent)
                .is_some_and(|node| matches!(&*node.ready.borrow(), Some(Ok(_))))
            {
                return Err(AgentError::UnknownBranch(parent.clone()));
            }
            let parent_context = self
                .owned_context(&parent)
                .ok_or_else(|| AgentError::UnknownBranch(parent.clone()))?;
            let timeline = parent_context.timeline();
            let parent_length = timeline.sequence();
            if at > parent_length {
                return Err(AgentError::InvalidInput(
                    "branch position is beyond committed history".into(),
                ));
            }
            crate::history::validate_context_boundary_at(timeline, at)
                .await?
                .map_err(AgentError::InvalidInput)?;
            let original = BranchCreateData {
                at: BranchCreateAt::Sequence { sequence: at },
                source: options.source,
                branch: uuid::Uuid::new_v4().to_string(),
                prompt: options.prompt,
                title: options.title,
            };
            if parent_context.is_closing() {
                return Err(AgentError::Closed(parent.clone()));
            }
            let operations = tokio::select! {
                operations = self.operations.clone().lock_owned() => operations,
                _ = admission.cancelled() => {
                    return Err(AgentError::Cancelled("branch admission".into()));
                }
            };
            let mut ready = None;
            let _ =
                timeline.append_registered(EventKind::BranchCreate(original).into(), |event| {
                    let EventKind::BranchCreate(final_data) = &event.kind else {
                        unreachable!("before preserves kind")
                    };
                    if let Some(title) = final_data.title.as_deref()
                        && !dim_agent_types::is_valid_branch_title(title)
                    {
                        return Err(AgentError::InvalidInput(format!(
                            "branch title must be a single non-empty line of at most {} characters",
                            dim_agent_types::BRANCH_TITLE_LIMIT
                        )));
                    }
                    let branch_point = match final_data.at {
                        BranchCreateAt::Create {} => event.sequence,
                        BranchCreateAt::Sequence { sequence } if sequence < event.sequence => {
                            sequence
                        }
                        BranchCreateAt::Sequence { .. } => {
                            return Err(AgentError::InvalidInput(
                                "branch position is beyond committed history".into(),
                            ));
                        }
                    };
                    if parent_context.is_closing() {
                        return Err(AgentError::Closed(parent.clone()));
                    }
                    if parent_context.ended() {
                        return Err(AgentError::BranchEnded(parent.clone()));
                    }
                    if admission.is_cancelled() {
                        return Err(AgentError::Cancelled("branch admission".into()));
                    }
                    let mut state = self.state.lock().unwrap();
                    if let Some(open) = open {
                        Self::admit_open(&state, &parent, open.max_open_lines)?;
                    }
                    let mut above = Some(parent.clone());
                    while let Some(id) = above {
                        if state.ended.contains_key(&id) {
                            return Err(AgentError::BranchEnded(id));
                        }
                        let node = state
                            .nodes
                            .get(&id)
                            .ok_or_else(|| AgentError::UnknownBranch(id.clone()))?;
                        if node.context.as_ref().is_some_and(|context| context.ended()) {
                            return Err(AgentError::BranchEnded(id));
                        }
                        above = node.info.parent.clone();
                    }
                    ready = Some(self.reserve(
                        &mut state,
                        TimelineInfo {
                            id: final_data.branch.clone(),
                            parent: Some(parent.clone()),
                            branch_point: Some(branch_point),
                            create_anchor: Some(event.sequence),
                            source: Some(final_data.source.clone()),
                            title: Some(dim_agent_types::branch_title(
                                final_data.title.as_deref(),
                                &final_data.prompt,
                            )),
                        },
                        open.map_or(IdleNotice::Steer, |open| open.idle_notice),
                    )?);
                    Ok(())
                })?;
            drop(operations);
            tokio::select! {
                result = Self::await_branch(ready.expect("committed branch reservation")) => result,
                _ = admission.cancelled() => Err(AgentError::Cancelled(
                    "stopped waiting; the branch creation continues".into(),
                )),
            }
        })
    }
    fn on_create(&self, parent: &str, timeline: &Timeline, event: &AgentEvent) -> Result<()> {
        let EventKind::BranchCreate(data) = &event.kind else {
            unreachable!("branch subscription")
        };
        let point = match data.at {
            BranchCreateAt::Sequence { sequence } => sequence,
            BranchCreateAt::Create {} => event.sequence,
        };
        let mut state = self.state.lock().unwrap();
        if state.closing {
            return Ok(());
        }
        let Some(node) = state
            .nodes
            .get_mut(&data.branch)
            .filter(|node| !node.started)
        else {
            return Ok(());
        };
        let idle_notice = std::mem::take(&mut node.opening_idle_notice);
        let mut ancestors = timeline.ancestors();
        ancestors.push((parent.into(), point));
        self.launch(
            &mut state,
            data.branch.clone(),
            ancestors,
            Some((timeline.clone(), point)),
            Opening::Start {
                start: BranchStartData {
                    parent: Some(parent.into()),
                    create_event: Some(event.sequence),
                },
                first: Some(first_input(parent, data, idle_notice)),
            },
        );
        Ok(())
    }
    async fn await_branch(mut ready: ReadyWait) -> Result<Arc<BranchRuntime>> {
        loop {
            if let Some(result) = ready.borrow().clone() {
                return result;
            }
            ready
                .changed()
                .await
                .map_err(|_| AgentError::fault("TimelineTree", "build result channel closed"))?;
        }
    }
    fn cancel_pending(state: &mut TreeState, parent: Option<&str>) -> Vec<(TimelineInfo, Ready)> {
        let mut cancelled = Vec::new();
        state.nodes.retain(|_, node| {
            if !node.started
                && parent.is_none_or(|parent| node.info.parent.as_deref() == Some(parent))
            {
                cancelled.push((node.info.clone(), node.ready.clone()));
                false
            } else {
                true
            }
        });
        cancelled
    }
    fn settle_cancelled(&self, cancelled: Vec<(TimelineInfo, Ready)>) {
        for (info, ready) in cancelled {
            let error = AgentError::Cancelled("branch creation closed before dispatch".into());
            let outcome = self.settle_failed(&info, error);
            ready.send_replace(Some(Err(outcome)));
        }
    }
    fn start_close(&self) {
        self.begin_close();
        if self.close_started.swap(true, Ordering::AcqRel) {
            return;
        }
        let owner = self.weak.upgrade().expect("owned close");
        let task = tokio::spawn(async move {
            owner.builds.close();
            owner.builds.wait().await;
            owner.settled_admissions().await;
            owner.settling.close();
            let (contexts, failures): (Vec<_>, Vec<_>) = {
                let mut state = owner.state.lock().unwrap();
                (
                    state
                        .nodes
                        .values()
                        .filter_map(|node| node.context.clone())
                        .collect(),
                    std::mem::take(&mut state.cleanup_errors),
                )
            };
            let mut errors = failures;
            errors.extend(
                join_all(contexts.iter().map(|context| context.close()))
                    .await
                    .into_iter()
                    .filter_map(|result| result.err()),
            );
            owner.settling.wait().await;
            owner
                .close_result
                .send_replace(Some(AgentError::aggregate(errors)));
        });
        *self.close_task.lock().unwrap() = Some(task);
    }
    async fn step_finished(&self) {
        #[cfg(feature = "testing")]
        testing::restore_step(&self.session_id).await;
        let reporter = self.reporter.get_or_init(|| {
            let reporter = OpeningReporter::new(&self.ctx);
            #[cfg(feature = "testing")]
            {
                if let Some(reporter) = &reporter {
                    testing::identity_resolved(&self.session_id, reporter.id());
                }
            }
            reporter
        });
        if let Some(reporter) = reporter {
            reporter.report();
        }
    }
    async fn recorded_default(&self, branches: &[StoredBranch]) -> Result<Option<String>> {
        let root = branches
            .iter()
            .find(|branch| branch.info.id == ROOT_BRANCH_ID)
            .ok_or_else(|| AgentError::Storage("branch directory has no root".into()))?;
        let reply = self
            .store
            .query(
                &self.stored_scope(ROOT_BRANCH_ID, 1, root.sequence),
                &QuerySpec {
                    filter: Some(QueryFilter::In {
                        value: QueryOperand::Field {
                            path: "kind".into(),
                        },
                        values: vec!["branch/default".into(), "session/forked".into()],
                    }),
                    select: QuerySelect::Fields {
                        fields: vec!["kind".into(), "data.branch".into(), "data.from".into()],
                    },
                    group_by: vec![],
                    pick: Some(QueryPick::Last),
                    order_by: vec![],
                },
                Some(&QueryPage {
                    limit: NonZeroU64::MIN,
                    after: None,
                }),
            )
            .await?;
        let QueryOutput::Rows { rows } = reply.result else {
            unreachable!("field selection returns rows")
        };
        let Some(row) = rows.into_iter().next() else {
            return Ok(None);
        };
        let [kind, branch, from] = <[_; 3]>::try_from(row.values).expect("default fields");
        let QueryValue::Value { value: kind } = kind else {
            return Err(AgentError::Storage("default fact names no kind".into()));
        };
        if kind.as_str() != Some("branch/default") {
            return Ok(None);
        }
        let QueryValue::Value { value: branch } = branch else {
            return Err(AgentError::Storage("branch/default names no line".into()));
        };
        let branch = branch
            .as_str()
            .ok_or_else(|| AgentError::Storage("branch/default names no line".into()))?;
        if branch != ROOT_BRANCH_ID {
            self.state.lock().unwrap().default_from = match from {
                QueryValue::Value { value } => value.as_str().map(str::to_owned),
                _ => None,
            };
        }
        Ok(Some(branch.to_owned()))
    }
    fn default_from(&self) -> Option<String> {
        self.state.lock().unwrap().default_from.clone()
    }
    fn recorded_default_from(&self) -> Option<String> {
        self.state.lock().unwrap().default_from.clone()
    }
    async fn restorable_default(&self, branches: &[StoredBranch], id: &str) -> Result<bool> {
        let Some(branch) = branches.iter().find(|branch| branch.info.id == id) else {
            return Ok(false);
        };
        let Some(parent) = &branch.info.parent else {
            return Ok(true);
        };
        let anchor = branch
            .info
            .create_anchor
            .ok_or_else(|| AgentError::Storage(format!("line {id} has no creation position")))?;
        Ok(matches!(
            self.creation_source(parent, id, anchor).await?,
            Some(BranchSource::Tool { .. } | BranchSource::User { .. })
        ))
    }
    fn selectable_now(&self, id: &str) -> bool {
        let state = self.state.lock().unwrap();
        state.nodes.get(id).is_some_and(|node| {
            matches!(
                node.info.source,
                None | Some(BranchSource::Tool { .. } | BranchSource::User { .. })
            )
        }) && !state.ended.contains_key(id)
    }
    fn own_record(&self, id: &str) -> Option<BranchDirectoryEntry> {
        let state = self.state.lock().unwrap();
        if let Some(ended) = state.ended.get(id) {
            return Some(BranchDirectoryEntry {
                info: ended.info.clone(),
                head: ended.head,
                state: BranchDirectoryState::Ended,
                end_event: ended.end_event,
            });
        }
        let node = state.nodes.get(id)?;
        let end_event = node
            .context
            .as_ref()
            .and_then(|context| context.end_event());
        Some(BranchDirectoryEntry {
            info: node.info.clone(),
            head: node
                .context
                .as_ref()
                .map(|context| context.timeline().sequence())
                .unwrap_or(0),
            state: match end_event {
                Some(_) => BranchDirectoryState::Ending,
                None => BranchDirectoryState::Open,
            },
            end_event,
        })
    }
    fn directory_records(state: &TreeState) -> Vec<BranchDirectoryEntry> {
        let mut entries: Vec<BranchDirectoryEntry> = state
            .nodes
            .values()
            .filter(|node| matches!(&*node.ready.borrow(), Some(Ok(_))))
            .map(|node| {
                let end_event = node
                    .context
                    .as_ref()
                    .and_then(|context| context.end_event());
                BranchDirectoryEntry {
                    info: node.info.clone(),
                    head: 0,
                    state: match end_event {
                        Some(_) => BranchDirectoryState::Ending,
                        None => BranchDirectoryState::Open,
                    },
                    end_event,
                }
            })
            .collect();
        for ended in state.ended.values() {
            entries.push(BranchDirectoryEntry {
                info: ended.info.clone(),
                head: ended.head,
                state: BranchDirectoryState::Ended,
                end_event: ended.end_event,
            });
        }
        entries
    }
    fn complete_directory(
        &self,
        mut entries: Vec<BranchDirectoryEntry>,
    ) -> Vec<BranchDirectoryEntry> {
        for entry in &mut entries {
            if entry.state != BranchDirectoryState::Ended {
                entry.head = self.head(&entry.info.id).unwrap_or(0);
            }
        }
        entries.sort_by(|a, b| {
            let order = |id: &str| id != ROOT_BRANCH_ID;
            (order(&a.info.id), &a.info.id).cmp(&(order(&b.info.id), &b.info.id))
        });
        entries
    }
}

impl TimelineLifecycle for TimelineTree {
    fn begin_close(&self) {
        let mut state = self.state.lock().unwrap();
        state.closing = true;
        let cancelled = Self::cancel_pending(&mut state, None);
        drop(state);
        self.settle_cancelled(cancelled);
        self.cancel.cancel();
    }
    fn create_main(&self) -> BoxFuture<'_, Result<()>> {
        Box::pin(async move {
            let ready = {
                let mut state = self.state.lock().unwrap();
                let ready = self.reserve(
                    &mut state,
                    TimelineInfo {
                        id: ROOT_BRANCH_ID.into(),
                        parent: None,
                        branch_point: None,
                        create_anchor: None,
                        source: None,
                        title: None,
                    },
                    IdleNotice::Steer,
                )?;
                self.launch(
                    &mut state,
                    ROOT_BRANCH_ID.into(),
                    vec![],
                    None,
                    Opening::Start {
                        start: BranchStartData {
                            parent: None,
                            create_event: None,
                        },
                        first: None,
                    },
                );
                ready
            };
            Self::await_branch(ready).await.map(|_| ())
        })
    }
    fn restore(&self, branches: Vec<StoredBranch>) -> BoxFuture<'_, Result<()>> {
        Box::pin(async move {
            if branches.is_empty() {
                self.create_main().await?;
                return Ok(());
            }
            let restored = if branches.len() > 1 {
                let restored = self.recorded_default(&branches).await?;
                self.step_finished().await;
                restored
            } else {
                None
            };
            if let Some(default) = &restored {
                let restorable = self.restorable_default(&branches, default).await?;
                self.step_finished().await;
                if restorable {
                    self.state.lock().unwrap().default = default.clone();
                }
            }
            let mut remaining: BTreeMap<_, _> = branches
                .into_iter()
                .map(|branch| (branch.info.id.clone(), branch))
                .collect();
            let root_head = remaining
                .get(ROOT_BRANCH_ID)
                .map_or(0, |root| root.sequence);
            let mut forked: Option<Option<u64>> = None;
            let mut children: BTreeMap<String, Vec<String>> = BTreeMap::new();
            let mut pending = VecDeque::new();
            for branch in remaining.values() {
                if let Some(parent) = &branch.info.parent {
                    if !remaining.contains_key(parent) {
                        return Err(AgentError::Storage(
                            "branch directory parent is missing".into(),
                        ));
                    }
                    children
                        .entry(parent.clone())
                        .or_default()
                        .push(branch.info.id.clone());
                } else {
                    pending.push_back(branch.info.id.clone());
                }
            }
            let mut order = Vec::with_capacity(remaining.len());
            while let Some(id) = pending.pop_front() {
                pending.extend(children.remove(&id).unwrap_or_default());
                order.push(id);
            }
            if order.len() != remaining.len() {
                return Err(AgentError::Storage(
                    "branch directory contains a cycle".into(),
                ));
            }
            let mut inactive = BTreeSet::new();
            for id in order {
                let stored = remaining
                    .get(&id)
                    .expect("ordered branch directory")
                    .clone();
                let mut next: TimelineInfo = stored.info.into();
                let terminal = if let Some(parent) = &next.parent {
                    let head = self.head(parent).unwrap_or(0);
                    let terminal = self.child_terminal(parent, &next.id, head).await?;
                    self.step_finished().await;
                    terminal
                } else {
                    None
                };
                if let Some(ChildTerminal::Ended(end_event)) = terminal {
                    self.ensure_title(&mut next).await?;
                    self.state.lock().unwrap().ended.insert(
                        next.id.clone(),
                        EndedLine {
                            head: stored.sequence,
                            info: next.clone(),
                            end_event: Some(end_event),
                        },
                    );
                    remaining.remove(&next.id);
                    inactive.insert(next.id);
                    continue;
                }
                if next.parent.as_ref().is_some_and(|parent| {
                    inactive.contains(parent)
                        || matches!(terminal, Some(ChildTerminal::CreateFailed))
                }) {
                    let parent = next.parent.clone().expect("child parent");
                    if self.ended_head(&parent).is_some()
                        && !matches!(terminal, Some(ChildTerminal::CreateFailed))
                    {
                        let (opening, end_event) =
                            self.lifecycle(&next.id, stored.sequence).await?;
                        self.step_finished().await;
                        if opening.is_some() {
                            self.ensure_title(&mut next).await?;
                            self.state.lock().unwrap().ended.insert(
                                next.id.clone(),
                                EndedLine {
                                    head: stored.sequence,
                                    info: next.clone(),
                                    end_event,
                                },
                            );
                        }
                    }
                    remaining.remove(&next.id);
                    inactive.insert(next.id);
                    continue;
                }
                let own_end = if next.parent.is_some() {
                    let ended = self.lifecycle(&next.id, stored.sequence).await?;
                    self.step_finished().await;
                    if ended.1.is_some() {
                        let own_end = self.own_end(&next.id, stored.sequence).await?;
                        self.step_finished().await;
                        own_end
                    } else {
                        None
                    }
                } else {
                    None
                };
                if let Some((end_event, data)) = own_end {
                    self.ensure_title(&mut next).await?;
                    self.complete_stored_ends(&next, &mut remaining).await?;
                    self.step_finished().await;
                    if let (Some(message), Some(parent)) =
                        (&data.final_message, next.parent.as_deref())
                        && self.owned_context(parent).is_some()
                    {
                        self.deliver_final(parent, &next.id, message, end_event)
                            .await?;
                        self.step_finished().await;
                    }
                    let head = remaining[&next.id].sequence;
                    self.complete_end(&next, end_event, data)?;
                    self.state.lock().unwrap().ended.insert(
                        next.id.clone(),
                        EndedLine {
                            head,
                            info: next.clone(),
                            end_event: Some(end_event),
                        },
                    );
                    remaining.remove(&next.id);
                    inactive.insert(next.id);
                    continue;
                }
                if next.parent.is_some() {
                    let created = self.created(&next.id, stored.sequence).await?;
                    self.step_finished().await;
                    if !created {
                        let forked = match forked {
                            Some(forked) => forked,
                            None => {
                                let read = self.forked_at(root_head).await?;
                                self.step_finished().await;
                                *forked.insert(read)
                            }
                        };
                        let open_at_cut = next.parent.as_deref() == Some(ROOT_BRANCH_ID)
                            && next
                                .create_anchor
                                .zip(forked)
                                .is_some_and(|(anchor, forked)| anchor < forked);
                        if open_at_cut {
                            self.ensure_title(&mut next).await?;
                            let ended = self.end_copied(&next, stored.sequence).await?;
                            self.step_finished().await;
                            self.state
                                .lock()
                                .unwrap()
                                .ended
                                .insert(next.id.clone(), ended);
                        } else {
                            let error = AgentError::Build(
                                "branch creation interrupted by process restart".into(),
                            );
                            let source = {
                                let parent =
                                    next.parent.as_deref().expect("failed child has parent");
                                let anchor = next.create_anchor.expect("child creation position");
                                self.creation_source(parent, &next.id, anchor).await
                            };
                            self.step_finished().await;
                            next.source = source.ok().flatten();
                            self.record_create_failed(&next, &error)?;
                        }
                        remaining.remove(&next.id);
                        inactive.insert(next.id);
                        continue;
                    }
                }
                self.ensure_title(&mut next).await?;
                if let Some(parent) = &next.parent {
                    next.source = self
                        .creation_source(
                            parent,
                            &next.id,
                            next.create_anchor.expect("child creation position"),
                        )
                        .await?;
                    self.step_finished().await;
                }
                let ancestors = match &next.parent {
                    Some(parent) => {
                        let parent_context = self.owned_context(parent).expect("restored parent");
                        let timeline = parent_context.timeline();
                        let cut = next.branch_point.expect("validated child cut");
                        let mut ancestors = timeline.ancestors();
                        ancestors.push((parent.clone(), cut));
                        ancestors
                    }
                    None => vec![],
                };
                let ready = {
                    let mut state = self.state.lock().unwrap();
                    let ready = self.reserve(&mut state, next.clone(), IdleNotice::Steer)?;
                    let opening = if next.parent.is_none() && stored.sequence == 0 {
                        Opening::Start {
                            start: BranchStartData {
                                parent: None,
                                create_event: None,
                            },
                            first: None,
                        }
                    } else {
                        Opening::Resume
                    };
                    self.launch(&mut state, next.id.clone(), ancestors, None, opening);
                    ready
                };
                Self::await_branch(ready).await?;
                self.step_finished().await;
                remaining.remove(&next.id);
            }
            if let Some(default) = restored.filter(|default| self.selectable_now(default)) {
                let from = self.recorded_default_from();
                self.apply_default(&default, from);
            } else {
                self.state.lock().unwrap().default = ROOT_BRANCH_ID.into();
            }
            Ok(())
        })
    }
    fn published(&self, id: &str) -> Result<Arc<BranchRuntime>> {
        let state = self.state.lock().unwrap();
        if state.ended.contains_key(id) {
            return Err(AgentError::BranchEnded(id.into()));
        }
        state
            .nodes
            .get(id)
            .and_then(|node| {
                node.ready
                    .borrow()
                    .as_ref()
                    .and_then(|result| result.as_ref().ok().cloned())
            })
            .ok_or_else(|| AgentError::UnknownBranch(id.into()))
    }
    fn ended_head(&self, id: &str) -> Option<u64> {
        TimelineTree::ended_head(self, id)
    }
    fn published_ids(&self) -> Vec<String> {
        self.state
            .lock()
            .unwrap()
            .nodes
            .values()
            .filter(|node| matches!(&*node.ready.borrow(), Some(Ok(_))))
            .map(|node| node.info.id.clone())
            .collect()
    }
    fn close(&self) -> BoxFuture<'_, Result<()>> {
        self.start_close();
        Box::pin(async move {
            let mut receiver = self.close_result.subscribe();
            let result = loop {
                if let Some(result) = receiver.borrow().clone() {
                    break result;
                }
                receiver.changed().await.map_err(|_| {
                    AgentError::fault("TimelineTree", "close result channel closed")
                })?;
            };
            let task = self.close_task.lock().unwrap().take();
            if let Some(task) = task {
                task.await
                    .map_err(|error| AgentError::fault("TimelineTree close", error.to_string()))?;
            }
            result
        })
    }
}

pub struct TreeTimelinePlugin {
    timeline: Key<Timeline>,
    dispatcher: Key<Dispatcher>,
    tree: Key<TimelineTree>,
    lifecycle: Key<dim_agent_runtime::BranchLifecycle>,
}
impl TreeTimelinePlugin {
    pub fn new(names: &Names<'_>) -> rutis::Result<Self> {
        Ok(Self {
            timeline: names.key()?,
            dispatcher: names.key()?,
            tree: names.key()?,
            lifecycle: names.key()?,
        })
    }
}
impl DynPlugin for TreeTimelinePlugin {
    fn name(&self) -> &str {
        "TreeTimeline"
    }
    fn injects(&self) -> Vec<TypeKey> {
        vec![
            self.timeline.erase(),
            self.dispatcher.erase(),
            self.tree.erase(),
            self.lifecycle.erase(),
        ]
    }
    fn apply<'a>(&'a self, ctx: &'a Ctx) -> BoxFuture<'a, rutis::Result<Effect>> {
        Box::pin(async move {
            let timeline = ctx.require_at(&self.timeline)?;
            let dispatcher = ctx.require_at(&self.dispatcher)?;
            let tree = Arc::downgrade(&ctx.require_at(&self.tree)?);
            let lifecycle = ctx.require_at(&self.lifecycle)?;
            let cleanup = tree.clone();
            let parent = lifecycle.identity().branch_id;
            ctx.effect(move || async move {
                if let Some(tree) = cleanup.upgrade() {
                    let cancelled = TimelineTree::cancel_pending(
                        &mut tree.state.lock().unwrap(),
                        Some(&parent),
                    );
                    tree.settle_cancelled(cancelled);
                }
                Ok(())
            })?;
            dispatcher.listen(
                ctx,
                "TreeTimeline".to_owned(),
                vec![
                    "branch/create".to_owned(),
                    "branch/end".to_owned(),
                    "turn/end".to_owned(),
                ],
                Arc::new(move |event| {
                    let branch = &lifecycle.identity().branch_id;
                    let closed = || AgentError::Closed("TimelineTree".into());
                    let result = match &event.kind {
                        EventKind::BranchCreate(_) => tree
                            .upgrade()
                            .ok_or_else(closed)
                            .and_then(|tree| tree.on_create(branch, &timeline, &event)),
                        EventKind::BranchEnd(data) => tree
                            .upgrade()
                            .ok_or_else(closed)
                            .map(|tree| tree.on_end(branch, event.sequence, data.clone())),
                        EventKind::TurnEnd(_) => tree
                            .upgrade()
                            .ok_or_else(closed)
                            .map(|tree| tree.on_turn_end(branch, event.sequence)),
                        _ => Ok(()),
                    };
                    Box::pin(async move { result.map_err(Into::into) })
                }),
            )?;
            Ok(Effect::Done)
        })
    }
}
pub struct TimelineTreePlugin {
    tree: Key<TimelineTree>,
    lifecycle_key: Key<dyn TimelineLifecycle>,
    factory: Key<TimelineFactory>,
    store: Key<dyn TimelineStore>,
    lifecycle: Key<SessionScope>,
    guide: Key<GuideEntries>,
}
impl TimelineTreePlugin {
    pub fn new(names: &Names<'_>) -> rutis::Result<Self> {
        Ok(Self {
            tree: names.key()?,
            lifecycle_key: Key::of().instance(names.instance(dim_agent_runtime::SESSION_GROUP)?),
            factory: names.key()?,
            store: names.key()?,
            lifecycle: names.key()?,
            guide: names.key()?,
        })
    }
}
impl DynPlugin for TimelineTreePlugin {
    fn name(&self) -> &str {
        "TimelineTree"
    }
    fn injects(&self) -> Vec<TypeKey> {
        vec![
            self.factory.erase(),
            self.store.erase(),
            self.lifecycle.erase(),
            self.guide.erase(),
        ]
    }
    fn apply<'a>(&'a self, ctx: &'a Ctx) -> BoxFuture<'a, rutis::Result<Effect>> {
        Box::pin(async move {
            let factory = ctx.require_at(&self.factory)?;
            let store = ctx.require_at(&self.store)?;
            let lifecycle = ctx.require_at(&self.lifecycle)?;
            let guide = ctx.require_at(&self.guide)?;
            guide.register(
                ctx,
                GuideScope::Session,
                GuideEntry {
                    markers: vec!["dim-branch-line".into()],
                    order: 40,
                    text: IDENTITY_ENTRY.into(),
                },
            )?;
            guide.register(
                ctx,
                GuideScope::Session,
                GuideEntry {
                    markers: vec!["dim-branch-parent".into()],
                    order: 45,
                    text: PARENT_ENTRY.into(),
                },
            )?;
            let tree = TimelineTree::new(factory, store, lifecycle.session_id(), ctx.clone());
            let owner = tree.clone();
            ctx.effect(move || async move { owner.close().await.map_err(Into::into) })?;
            ctx.provide_at(self.tree.clone(), tree.clone())?;
            let lifecycle: Arc<dyn TimelineLifecycle> = tree;
            ctx.provide_at(self.lifecycle_key.clone(), lifecycle)?;
            Ok(Effect::Done)
        })
    }
}
pub struct BranchToolPlugin {
    tree: Key<TimelineTree>,
    scope: Key<SessionScope>,
    tools: Key<ToolRegistry>,
    config: BranchToolConfig,
}
impl BranchToolPlugin {
    pub fn new(names: &Names<'_>) -> rutis::Result<Self> {
        Self::with_config(names, BranchToolConfig::default())
    }
    pub fn with_config(names: &Names<'_>, config: BranchToolConfig) -> rutis::Result<Self> {
        Ok(Self {
            tree: names.key()?,
            scope: names.key()?,
            tools: names.key()?,
            config,
        })
    }
}
impl DynPlugin for BranchToolPlugin {
    fn name(&self) -> &str {
        "BranchTool"
    }
    fn injects(&self) -> Vec<TypeKey> {
        vec![self.tree.erase(), self.scope.erase(), self.tools.erase()]
    }
    fn apply<'a>(&'a self, ctx: &'a Ctx) -> BoxFuture<'a, rutis::Result<Effect>> {
        Box::pin(async move {
            let tree = ctx.require_at(&self.tree)?;
            let scope = ctx.require_at(&self.scope)?;
            let tools = ctx.require_at(&self.tools)?;
            ToolRegistry::register_contribution(
                &tools,
                ctx,
                ToolContribution {
                    definition: branch_definition(
                        self.config
                            .description
                            .as_deref()
                            .unwrap_or(BRANCH_TOOL_DESCRIPTION),
                    ),
                    handler: Arc::new(BranchTool {
                        tree,
                        scope,
                        max_open_lines: self
                            .config
                            .max_open_lines
                            .unwrap_or(DEFAULT_MAX_OPEN_LINES),
                    }),
                },
            )?;
            Ok(Effect::Done)
        })
    }
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum LineRole {
    Main,
    Tool,
    Host,
    User,
}
#[derive(Clone, Copy, Default, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
enum IdleNotice {
    #[default]
    Steer,
    None,
}
#[derive(Clone, Copy)]
struct ToolOpen {
    idle_notice: IdleNotice,
    max_open_lines: usize,
}
const QUIET_IDLE_ATTRIBUTE: &str = "idle-notice";
#[derive(Clone, Copy, PartialEq, Eq)]
enum ChildStatus {
    Open,
    Failed,
    Ended,
}

#[derive(Default, Clone, Copy, PartialEq, Eq)]
enum LegacyRoster {
    #[default]
    Unchecked,
    None,
    Owed,
}

struct Child {
    source: BranchSource,
    purpose: String,
    opened: u64,
    status: ChildStatus,
}
enum Decision {
    Roster,
    Ended(String),
    Idle { turn: String, status: &'static str },
    Parent,
    Moved { became_default: bool, other: String },
}
#[derive(Default)]
struct LineView {
    live_turn: Option<String>,
    role: Option<LineRole>,
    parent: Option<String>,
    idle_notice: IdleNotice,
    children: BTreeMap<String, Child>,
    identity: Option<(String, bool)>,
    roster: Option<(String, bool)>,
    legacy_roster: LegacyRoster,
    steered: Option<String>,
    steering: Option<(String, String)>,
    cursors: BTreeMap<String, u64>,
    reads: BTreeMap<String, String>,
    parent_input: Option<String>,
    parent_told: u64,
    held: BTreeMap<String, InputMode>,
    applied: BTreeMap<String, u64>,
    ending: bool,
}
impl LineView {
    fn input_block(&mut self, id: &str, text: &str, key: &str, retire: bool) {
        if key == line_key() {
            let birth = self.identity.is_none();
            if self.role == Some(LineRole::Tool)
                && birth
                && !retire
                && text.lines().next().is_some_and(|line| {
                    line.starts_with("<dim-branch-line ")
                        && line.ends_with(r#" idle-notice="none">"#)
                })
            {
                self.idle_notice = IdleNotice::None;
            }
            self.identity = Some((text.to_owned(), retire));
        } else if key == roster_key() {
            self.roster = Some((text.to_owned(), retire));
        } else if key == parent_key() {
            self.parent_input = Some(id.to_owned());
            if let Some(head) = parent_head(text) {
                self.parent_told = head;
            }
        }
    }
    fn interrupt(&mut self, sequence: u64) -> Option<Decision> {
        let released = self
            .parent_input
            .clone()
            .filter(|id| self.held.contains_key(id));
        let applied = &self.applied;
        self.held
            .retain(|id, _| applied.get(id).is_none_or(|at| *at > sequence));
        released
            .filter(|id| !self.held.contains_key(id))
            .map(|_| Decision::Parent)
    }
    fn tool_result(&mut self, call_id: &str, error: bool, next: Option<u64>) {
        if self
            .steering
            .as_ref()
            .is_some_and(|(_, call)| call == call_id)
        {
            let (turn, _) = self.steering.take().unwrap();
            if !error {
                self.steered = Some(turn);
            }
        }
        if let Some(target) = self.reads.remove(call_id)
            && !error
            && let Some(next) = next
        {
            self.cursors.insert(target, next);
        }
    }

    fn holds_parent(&self, id: &str) -> bool {
        self.parent_input.as_deref() == Some(id) && self.held.contains_key(id)
    }
    fn release(&mut self, id: &str) -> Option<Decision> {
        let released = self.holds_parent(id);
        self.held.remove(id);
        self.applied.remove(id);
        released.then_some(Decision::Parent)
    }
}
const IDENTITY_ENTRY: &str = r#"<dim-branch-line branch="C" parent="P" source="tool">: which line of this session you are, placed by the runtime at the start of a line's own history. A later block of this name replaces the earlier one; a block carrying `default` is the note a move writes. Both are state about the line, not requests."#;

const ROSTER_ENTRY: &str = r#"<dim-branch-lines branch="O">: the lines you opened, under the key `branch:roster` and apart from your own identity under `branch:line`: the runtime lists the tool lines you opened that are still open, each with the first line of its purpose. A later block of this name replaces the earlier one; it is state about the lines, not a request."#;

const ROSTER_CLOSING: &str = "They message you when they find something, need you, or end. Use the branch tool to message or read them, and the `wait` tool to wait for them; end the wait when your lines have nothing left to tell you.";

const BRANCH_MESSAGE_ENTRY: &str = r#"<dim-branch-message from="C" to="P">: a message from another line of this session, in that line's own words and not the operator's. dim-branch-idle and dim-branch-ended are the runtime's reports about a line you opened: information, not requests."#;

const PARENT_ENTRY: &str = r#"<dim-branch-parent branch="P" head="H" after="A">: on a line, the runtime reports that the line it was cut from has moved past where this line last read it, and where the next read starts. A later block of this name replaces the earlier one; it is state about that line, not a request."#;

pub struct BranchLinePlugin {
    line: Key<BranchLine>,
    timeline: Key<Timeline>,
    dispatcher: Key<Dispatcher>,
    lifecycle: Key<BranchLifecycle>,
    session: Key<dim_agent_runtime::SessionLifecycle>,
    tree: Key<TimelineTree>,
    scope: Key<SessionScope>,
    guide: Key<GuideEntries>,
    config: BranchToolConfig,
}
impl BranchLinePlugin {
    pub fn new(names: &Names<'_>) -> rutis::Result<Self> {
        Self::with_config(names, BranchToolConfig::default())
    }
    pub fn with_config(names: &Names<'_>, config: BranchToolConfig) -> rutis::Result<Self> {
        Ok(Self {
            line: names.key()?,
            timeline: names.key()?,
            dispatcher: names.key()?,
            lifecycle: names.key()?,
            session: names.key()?,
            tree: names.key()?,
            scope: names.key()?,
            guide: names.key()?,
            config,
        })
    }
}
impl DynPlugin for BranchLinePlugin {
    fn name(&self) -> &str {
        "BranchLine"
    }
    fn injects(&self) -> Vec<TypeKey> {
        vec![
            self.timeline.erase(),
            self.dispatcher.erase(),
            self.lifecycle.erase(),
            self.session.erase(),
            self.tree.erase(),
            self.scope.erase(),
            self.guide.erase(),
        ]
    }
    fn apply<'a>(&'a self, ctx: &'a Ctx) -> BoxFuture<'a, rutis::Result<Effect>> {
        Box::pin(async move {
            let timeline = ctx.require_at(&self.timeline)?;
            let dispatcher = ctx.require_at(&self.dispatcher)?;
            let _lifecycle = ctx.require_at(&self.lifecycle)?;
            let lifecycle = ctx.require_at(&self.lifecycle)?;
            let session = ctx.require_at(&self.session)?;
            let tree = Arc::downgrade(&ctx.require_at(&self.tree)?);
            let scope = ctx.require_at(&self.scope)?;
            let guide = ctx.require_at(&self.guide)?;
            let guide_scope = GuideScope::Branch(lifecycle.identity().branch_id);
            for (markers, order, text) in [
                (vec!["dim-branch-lines"], 40, ROSTER_ENTRY),
                (
                    vec!["dim-branch-message", "dim-branch-idle", "dim-branch-ended"],
                    50,
                    BRANCH_MESSAGE_ENTRY,
                ),
            ] {
                guide.register(
                    ctx,
                    guide_scope.clone(),
                    GuideEntry {
                        markers: markers.into_iter().map(str::to_owned).collect(),
                        order,
                        text: text.into(),
                    },
                )?;
            }
            let lifecycle_handle = ctx.require_at(&self.lifecycle)?;
            let line = Arc::new(BranchLine {
                own: lifecycle.identity().branch_id,
                lifecycle: lifecycle_handle,
                tree,
                scope,
                timeline: timeline.clone(),
                config: self.config.clone(),
                view: Mutex::new(LineView::default()),
                cursors_rebuilt: AtomicBool::new(false),
                wanted: Mutex::new(std::collections::VecDeque::new()),
                changed: tokio::sync::Notify::new(),
                stop: CancellationToken::new(),
            });
            let consumer = line.clone();
            let read_timeline = timeline.clone();
            dispatcher
                .consume(
                    ctx,
                    "BranchLine".into(),
                    [
                        "branch/create",
                        "branch/create-failed",
                        "branch/ended",
                        "branch/end",
                        "input/message",
                        "input/applied",
                        "input/consumed",
                        "input/deleted",
                        "stop/interrupt",
                        "turn/start",
                        "turn/end",
                        "step/tool-use",
                        "step/tool-result",
                    ]
                    .map(String::from)
                    .to_vec(),
                    Arc::new(move || {
                        let timeline = read_timeline.clone();
                        Box::pin(async move { Ok(timeline.committed()) })
                    }),
                    Arc::new(move |event| {
                        let consumer = consumer.clone();
                        Box::pin(async move {
                            consumer.consume(&event);
                            Ok(())
                        })
                    }),
                )
                .await?;
            line.reconcile().await?;
            line.want(Decision::Roster);
            line.want(Decision::Parent);
            let writer = line.clone();
            let phase = lifecycle.clone();
            let tasks = TaskTracker::new();
            tasks.spawn(async move {
                tokio::select! {
                    _ = writer.stop.cancelled() => return,
                    active = phase.activated() => if !active { return },
                }
                if !session.activated().await {
                    return;
                }
                #[cfg(feature = "testing")]
                testing::writers(
                    &lifecycle.identity().session_id,
                    &lifecycle.identity().branch_id,
                )
                .await;
                writer.run().await;
            });
            let stop = line.stop.clone();
            ctx.effect(move || async move {
                stop.cancel();
                tasks.close();
                tasks.wait().await;
                Ok(())
            })?;
            ctx.provide_at(self.line.clone(), line)?;
            Ok(Effect::Done)
        })
    }
}
pub struct BranchLine {
    own: String,
    lifecycle: Arc<BranchLifecycle>,
    tree: Weak<TimelineTree>,
    scope: Arc<SessionScope>,
    timeline: Arc<Timeline>,
    config: BranchToolConfig,
    view: Mutex<LineView>,
    cursors_rebuilt: AtomicBool,
    wanted: Mutex<std::collections::VecDeque<Decision>>,
    changed: tokio::sync::Notify,
    stop: CancellationToken,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BranchLineView {
    pub role: LineRole,
    pub parent: Option<String>,
    pub ending: bool,
    pub cursors: BTreeMap<String, u64>,
}
#[rutis::service]
impl BranchLine {
    pub async fn view(&self) -> std::result::Result<BranchLineView, AgentError> {
        self.rebuild_cursors().await?;
        let view = self.view.lock().unwrap();
        let Some(role) = view.role else {
            drop(view);
            let info = self.tree()?.line(self.own.clone())?.info;
            let role = match info.source {
                None => LineRole::Main,
                Some(BranchSource::Tool { .. }) => LineRole::Tool,
                Some(BranchSource::Host { .. }) => LineRole::Host,
                Some(BranchSource::User { .. }) => LineRole::User,
            };
            let mut view = self.view.lock().unwrap();
            view.role = Some(role);
            view.parent = info.parent;
            return Ok(BranchLineView {
                role,
                parent: view.parent.clone(),
                ending: view.ending,
                cursors: view.cursors.clone(),
            });
        };
        Ok(BranchLineView {
            role,
            parent: view.parent.clone(),
            ending: view.ending,
            cursors: view.cursors.clone(),
        })
    }
    async fn block(&self, key: &str) -> Result<Option<(String, String, bool)>> {
        let reply = self
            .timeline
            .query(self.block_query(key, Some(self.timeline.sequence())))
            .await?;
        Ok(block_row(key, reply))
    }
    async fn load_block(&self, key: &str) -> Result<Option<(String, String, bool)>> {
        let reply = self.timeline.query(self.block_query(key, None)).await?;
        Ok(block_row(key, reply))
    }
    fn block_query(&self, key: &str, through: Option<u64>) -> TimelineQuery {
        TimelineQuery {
            scope: TimelineQueryScope::Branch,
            from: None,
            through,
            include_publishing: true,
            query: QuerySpec {
                filter: Some(QueryFilter::And {
                    conditions: vec![
                        QueryFilter::In {
                            value: QueryOperand::Field {
                                path: "kind".into(),
                            },
                            values: vec!["input/message".into()],
                        },
                        QueryFilter::TextCandidate {
                            field: "data".into(),
                            partition_by: vec![],
                            terms: vec!["branch".into()],
                        },
                        QueryFilter::Any {
                            field: "data.blocks".into(),
                            condition: Box::new(QueryFilter::In {
                                value: QueryOperand::Element { path: "key".into() },
                                values: vec![key.into()],
                            }),
                        },
                    ],
                }),
                select: QuerySelect::Fields {
                    fields: [
                        "id",
                        "data.blocks[].key",
                        "data.blocks[].text",
                        "data.blocks[].retire",
                    ]
                    .map(String::from)
                    .to_vec(),
                },
                group_by: vec![],
                pick: Some(QueryPick::Last),
                order_by: vec![],
            },
            page: Some(QueryPage {
                limit: NonZeroU64::MIN,
                after: None,
            }),
        }
    }
    async fn parent_held(&self, id: &str) -> Result<bool> {
        let mut query = TimelineQuery {
            scope: TimelineQueryScope::Branch,
            from: None,
            through: Some(self.timeline.sequence()),
            include_publishing: true,
            query: QuerySpec {
                filter: Some(QueryFilter::And {
                    conditions: vec![
                        QueryFilter::In {
                            value: QueryOperand::Field { path: "id".into() },
                            values: vec![id.into()],
                        },
                        QueryFilter::In {
                            value: QueryOperand::Field {
                                path: "kind".into(),
                            },
                            values: vec!["input/message".into()],
                        },
                        QueryFilter::Not {
                            condition: Box::new(QueryFilter::Exists {
                                condition: Box::new(QueryFilter::And {
                                    conditions: vec![
                                        QueryFilter::In {
                                            value: QueryOperand::Field {
                                                path: "kind".into(),
                                            },
                                            values: vec![
                                                "input/consumed".into(),
                                                "input/deleted".into(),
                                            ],
                                        },
                                        QueryFilter::Compare {
                                            left: QueryOperand::Field {
                                                path: "data.input_id".into(),
                                            },
                                            comparison: QueryComparison::Eq,
                                            right: QueryOperand::Outer { path: "id".into() },
                                        },
                                    ],
                                }),
                            }),
                        },
                    ],
                }),
                select: QuerySelect::Exists,
                group_by: vec![],
                pick: None,
                order_by: vec![],
            },
            page: None,
        };
        let QueryOutput::Exists { exists } = self.timeline.query(query.clone()).await?.result
        else {
            unreachable!("parent input ownership")
        };
        if !exists {
            return Ok(false);
        }
        query.query.filter = Some(QueryFilter::And {
            conditions: vec![
                QueryFilter::In {
                    value: QueryOperand::Field {
                        path: "kind".into(),
                    },
                    values: vec!["input/applied".into()],
                },
                QueryFilter::In {
                    value: QueryOperand::Field {
                        path: "data.input_id".into(),
                    },
                    values: vec![id.into()],
                },
            ],
        });
        query.query.select = QuerySelect::Fields {
            fields: vec!["position.sequence".into()],
        };
        query.query.pick = Some(QueryPick::Last);
        query.page = Some(QueryPage {
            limit: NonZeroU64::MIN,
            after: None,
        });
        let QueryOutput::Rows { rows } = self.timeline.query(query.clone()).await?.result else {
            unreachable!("parent handover")
        };
        let Some(row) = rows.first() else {
            return Ok(true);
        };
        let [QueryValue::Value { value: applied }] = row.values.as_slice() else {
            unreachable!("handover position")
        };
        let applied = applied.as_u64().expect("handover sequence");
        query.from = Some(TimelinePosition {
            branch_id: self.own.clone(),
            sequence: applied,
        });
        query.query.filter = Some(QueryFilter::In {
            value: QueryOperand::Field {
                path: "kind".into(),
            },
            values: vec!["stop/interrupt".into()],
        });
        query.query.select = QuerySelect::Exists;
        query.query.pick = None;
        query.page = None;
        let QueryOutput::Exists { exists } = self.timeline.query(query).await?.result else {
            unreachable!("handover interruption")
        };
        Ok(!exists)
    }
    async fn roster_state(&self) -> Result<()> {
        let children = self
            .tree()?
            .directory()
            .lines
            .into_iter()
            .filter(|entry| entry.state != BranchDirectoryState::Ended)
            .map(|entry| entry.info)
            .filter(|info| {
                info.parent.as_deref() == Some(self.own.as_str())
                    && matches!(info.source, Some(BranchSource::Tool { .. }))
            })
            .collect::<Vec<_>>();
        if children.is_empty() && self.view.lock().unwrap().children.is_empty() {
            let reply = self
                .timeline
                .query(TimelineQuery {
                    scope: TimelineQueryScope::Branch,
                    from: None,
                    through: Some(self.timeline.sequence()),
                    include_publishing: true,
                    query: QuerySpec {
                        filter: Some(QueryFilter::In {
                            value: QueryOperand::Field {
                                path: "kind".into(),
                            },
                            values: vec!["branch/create".into()],
                        }),
                        select: QuerySelect::Exists,
                        group_by: vec![],
                        pick: None,
                        order_by: vec![],
                    },
                    page: None,
                })
                .await?;
            if matches!(reply.result, QueryOutput::Exists { exists: false }) {
                return Ok(());
            }
        }
        for child in children {
            if self.view.lock().unwrap().children.contains_key(&child.id) {
                continue;
            }
            let at = child.create_anchor.expect("child creation position");
            let reply = self
                .timeline
                .query(TimelineQuery {
                    scope: TimelineQueryScope::Branch,
                    from: Some(TimelinePosition {
                        branch_id: self.own.clone(),
                        sequence: at,
                    }),
                    through: Some(at),
                    include_publishing: true,
                    query: QuerySpec {
                        filter: None,
                        select: QuerySelect::Fields {
                            fields: vec!["data.title".into(), "data.prompt".into()],
                        },
                        group_by: vec![],
                        pick: None,
                        order_by: vec![],
                    },
                    page: Some(QueryPage {
                        limit: NonZeroU64::MIN,
                        after: None,
                    }),
                })
                .await?;
            let QueryOutput::Rows { rows } = reply.result else {
                unreachable!("child purpose")
            };
            let [title, prompt] = rows[0].values.as_slice() else {
                unreachable!("creation title and prompt")
            };
            let QueryValue::Value {
                value: serde_json::Value::String(prompt),
            } = prompt
            else {
                unreachable!("creation prompt")
            };
            let title = match title {
                QueryValue::Missing => None,
                QueryValue::Value {
                    value: serde_json::Value::String(title),
                } => Some(title.clone()),
                QueryValue::Value {
                    value: serde_json::Value::Null,
                } => None,
                _ => unreachable!("creation title"),
            };
            self.view
                .lock()
                .unwrap()
                .children
                .entry(child.id)
                .or_insert(Child {
                    source: child.source.expect("tool child source"),
                    purpose: dim_agent_types::branch_title(title.as_deref(), prompt),
                    opened: at,
                    status: ChildStatus::Open,
                });
        }
        if self.view.lock().unwrap().roster.is_none() {
            let observed = self.block(&roster_key()).await?;
            let mut view = self.view.lock().unwrap();
            if view.roster.is_none() {
                view.roster = observed.map(|(_, text, retire)| (text, retire));
            }
        }
        if self
            .resolved()
            .is_some_and(|(role, _)| role == LineRole::Main)
            && self.view.lock().unwrap().legacy_roster == LegacyRoster::Unchecked
        {
            let found = self.block(&line_key()).await?;
            let mut view = self.view.lock().unwrap();
            view.legacy_roster = if found.is_some_and(|(_, _, retire)| !retire) {
                LegacyRoster::Owed
            } else {
                LegacyRoster::None
            };
        }
        Ok(())
    }
    fn consume(&self, event: &AgentEvent) {
        let _ = self.resolved();
        let mut view = self.view.lock().unwrap();
        if let Some(decision) = Self::fold(&mut view, event) {
            drop(view);
            self.want(decision);
        }
    }
    fn fold(view: &mut LineView, event: &AgentEvent) -> Option<Decision> {
        match &event.kind {
            EventKind::BranchCreate(data) => {
                view.children.insert(
                    data.branch.clone(),
                    Child {
                        source: data.source.clone(),
                        purpose: dim_agent_types::branch_title(data.title.as_deref(), &data.prompt),
                        opened: event.sequence,
                        status: ChildStatus::Open,
                    },
                );
                Some(Decision::Roster)
            }
            EventKind::BranchCreateFailed(data) => {
                let branch = match data {
                    BranchCreateFailedData::Failed { branch, .. }
                    | BranchCreateFailedData::Cancelled { branch, .. } => branch,
                };
                if let Some(child) = view.children.get_mut(branch) {
                    child.status = ChildStatus::Failed;
                }
                Some(Decision::Roster)
            }
            EventKind::BranchEnded(data) => {
                let child = view.children.get_mut(&data.branch)?;
                child.status = ChildStatus::Ended;
                let itself =
                    matches!(data.source, BranchSource::Tool { .. }) && data.ancestor.is_none();
                Some(
                    if !matches!(child.source, BranchSource::Tool { .. }) || itself {
                        Decision::Roster
                    } else {
                        Decision::Ended(data.branch.clone())
                    },
                )
            }
            EventKind::BranchEnd(_) => {
                view.ending = true;
                None
            }
            EventKind::InputMessage(data) => {
                view.held.insert(event.id.clone(), data.effective_mode());
                for block in &data.blocks {
                    if let InputBlock::Raw {
                        text,
                        key: Some(key),
                        retire,
                    } = block
                    {
                        view.input_block(&event.id, text, key, *retire);
                    }
                }
                None
            }
            EventKind::InputApplied(data) => {
                view.applied.insert(data.input_id.clone(), event.sequence);
                None
            }
            EventKind::StopInterrupt(_) => view.interrupt(event.sequence),
            EventKind::InputConsumed(data) => view.release(&data.input_id),
            EventKind::InputDeleted(data) => view.release(&data.input_id),
            EventKind::ToolUse(data) => {
                if let Some(parent) = view.parent.clone()
                    && steered_parent(&data.call, &parent)
                {
                    view.steering = Some((data.turn_id.clone(), data.call.id.clone()));
                }
                if let Some(target) = read_target(&data.call) {
                    view.reads.insert(data.call.id.clone(), target);
                }
                None
            }
            EventKind::ToolResult(data) => {
                for result in &data.results {
                    let next = result
                        .result
                        .structured_content
                        .as_ref()
                        .and_then(|page| page.get("nextCursor"))
                        .and_then(serde_json::Value::as_u64);
                    view.tool_result(&result.call_id, result.result.is_error == Some(true), next);
                }
                None
            }
            EventKind::TurnStart(data) => {
                view.live_turn = Some(data.turn_id.clone());
                None
            }
            EventKind::TurnEnd(data) => {
                if view.live_turn.take().as_deref() != Some(data.turn_id.as_str()) {
                    return None;
                }
                if view.idle_notice == IdleNotice::None
                    || view.held.values().any(|mode| *mode != InputMode::Append)
                {
                    return None;
                }
                let status = match &data.outcome {
                    TurnOutcome::Completed { .. } => "completed",
                    TurnOutcome::Failed { .. } => "failed",
                    TurnOutcome::Cancelled { .. } => "cancelled",
                };
                Some(Decision::Idle {
                    turn: data.turn_id.clone(),
                    status,
                })
            }
            _ => None,
        }
    }
    async fn cursor(&self, target: &str) -> Result<Option<u64>> {
        if let Some(cursor) = self.view.lock().unwrap().cursors.get(target).copied() {
            return Ok(Some(cursor));
        }
        let equal = |path: &str, value: serde_json::Value| QueryFilter::Compare {
            left: QueryOperand::Field { path: path.into() },
            comparison: QueryComparison::Eq,
            right: QueryOperand::Value { value },
        };
        let success = QueryFilter::Exists {
            condition: Box::new(QueryFilter::And {
                conditions: vec![
                    equal("kind", "step/tool-result".into()),
                    QueryFilter::Compare {
                        left: QueryOperand::Field {
                            path: "data.request_id".into(),
                        },
                        comparison: QueryComparison::Eq,
                        right: QueryOperand::Outer {
                            path: "data.request_id".into(),
                        },
                    },
                    QueryFilter::Any {
                        field: "data.results".into(),
                        condition: Box::new(QueryFilter::And {
                            conditions: vec![
                                QueryFilter::Compare {
                                    left: QueryOperand::Element {
                                        path: "call_id".into(),
                                    },
                                    comparison: QueryComparison::Eq,
                                    right: QueryOperand::Outer {
                                        path: "data.call.id".into(),
                                    },
                                },
                                QueryFilter::Not {
                                    condition: Box::new(QueryFilter::Compare {
                                        left: QueryOperand::Element {
                                            path: "result.isError".into(),
                                        },
                                        comparison: QueryComparison::Eq,
                                        right: QueryOperand::Value { value: true.into() },
                                    }),
                                },
                                QueryFilter::Present {
                                    value: QueryOperand::Element {
                                        path: "result.structuredContent.nextCursor".into(),
                                    },
                                },
                            ],
                        }),
                    },
                ],
            }),
        };
        let mut query = TimelineQuery {
            scope: TimelineQueryScope::Branch,
            from: None,
            through: Some(self.timeline.sequence()),
            include_publishing: true,
            query: QuerySpec {
                filter: Some(QueryFilter::And {
                    conditions: vec![
                        equal("kind", "step/tool-use".into()),
                        QueryFilter::TextCandidate {
                            field: "data".into(),
                            partition_by: vec![],
                            terms: vec!["branch".into(), target.into()],
                        },
                        equal("data.call.name", "branch".into()),
                        equal("data.call.input.action", "read".into()),
                        equal("data.call.input.branch", target.into()),
                        success,
                    ],
                }),
                select: QuerySelect::Fields {
                    fields: vec!["data.request_id".into(), "data.call.id".into()],
                },
                group_by: vec![],
                pick: Some(QueryPick::Last),
                order_by: vec![],
            },
            page: Some(QueryPage {
                limit: NonZeroU64::MIN,
                after: None,
            }),
        };
        let reply = self.timeline.query(query.clone()).await?;
        let QueryOutput::Rows { rows } = reply.result else {
            unreachable!("read call identity")
        };
        let Some(row) = rows.into_iter().next() else {
            return Ok(None);
        };
        let [
            QueryValue::Value { value: request },
            QueryValue::Value { value: call },
        ] = <[_; 2]>::try_from(row.values).unwrap()
        else {
            unreachable!("request and call identity")
        };
        query.query.filter = Some(QueryFilter::And {
            conditions: vec![
                equal("kind", "step/tool-result".into()),
                equal("data.request_id", request),
                QueryFilter::Any {
                    field: "data.results".into(),
                    condition: Box::new(QueryFilter::Compare {
                        left: QueryOperand::Element {
                            path: "call_id".into(),
                        },
                        comparison: QueryComparison::Eq,
                        right: QueryOperand::Value {
                            value: call.clone(),
                        },
                    }),
                },
            ],
        });
        query.query.select = QuerySelect::Fields {
            fields: vec![
                "data.results[].call_id".into(),
                "data.results[].result.structuredContent.nextCursor".into(),
            ],
        };
        let reply = self.timeline.query(query).await?;
        let QueryOutput::Rows { rows } = reply.result else {
            unreachable!("read cursor")
        };
        let row = rows.first().expect("successful read has a result");
        let [
            QueryValue::Elements { values: ids },
            QueryValue::Elements { values: cursors },
        ] = row.values.as_slice()
        else {
            unreachable!("result projections")
        };
        let cursor = ids.iter().zip(cursors).find_map(|(id, cursor)| {
            if matches!(id, QueryValue::Value { value } if value == &call) {
                let QueryValue::Value { value } = cursor else {
                    return None;
                };
                value.as_u64()
            } else {
                None
            }
        });
        if let Some(cursor) = cursor {
            self.view
                .lock()
                .unwrap()
                .cursors
                .insert(target.into(), cursor);
        }
        Ok(cursor)
    }
    fn tree(&self) -> Result<Arc<TimelineTree>> {
        self.tree
            .upgrade()
            .ok_or_else(|| AgentError::Closed("TimelineTree".into()))
    }
    fn line(&self) -> Option<BranchDirectoryEntry> {
        self.tree().ok()?.own_record(&self.own)
    }
    async fn rebuild_cursors(&self) -> Result<()> {
        if self.cursors_rebuilt.load(Ordering::Acquire) {
            return Ok(());
        }
        let through = self.timeline.sequence();
        let mut targets = Vec::new();
        if through > 0 {
            let equal = |path: &str, value: serde_json::Value| QueryFilter::Compare {
                left: QueryOperand::Field { path: path.into() },
                comparison: QueryComparison::Eq,
                right: QueryOperand::Value { value },
            };
            let reply = self
                .timeline
                .query(TimelineQuery {
                    scope: TimelineQueryScope::Branch,
                    from: None,
                    through: Some(through),
                    include_publishing: true,
                    query: QuerySpec {
                        filter: Some(QueryFilter::And {
                            conditions: vec![
                                equal("kind", "step/tool-use".into()),
                                equal("data.call.name", "branch".into()),
                                equal("data.call.input.action", "read".into()),
                            ],
                        }),
                        select: QuerySelect::Fields {
                            fields: vec!["data.call.input.branch".into()],
                        },
                        group_by: vec![],
                        pick: None,
                        order_by: vec![],
                    },
                    page: Some(QueryPage {
                        limit: NonZeroU64::new(through).expect("a read page keeps one fact"),
                        after: None,
                    }),
                })
                .await?;
            let QueryOutput::Rows { rows } = reply.result else {
                unreachable!("read targets select rows")
            };
            for row in rows {
                if let Some(QueryValue::Value {
                    value: serde_json::Value::String(target),
                }) = row.values.first()
                {
                    targets.push(target.clone());
                }
            }
        }
        targets.sort();
        targets.dedup();
        for target in targets {
            self.cursor(&target).await?;
        }
        self.cursors_rebuilt.store(true, Ordering::Release);
        Ok(())
    }
    fn branch_point(&self) -> u64 {
        self.line()
            .and_then(|entry| entry.info.branch_point)
            .unwrap_or(0)
    }
    fn opened(&self) -> u64 {
        self.line()
            .and_then(|entry| entry.info.create_anchor)
            .unwrap_or(0)
    }
    fn resolved(&self) -> Option<(LineRole, Option<String>)> {
        {
            let view = self.view.lock().unwrap();
            if let Some(role) = view.role {
                return Some((role, view.parent.clone()));
            }
        }
        let info = self.line()?.info;
        let role = match info.source {
            None => LineRole::Main,
            Some(BranchSource::Tool { .. }) => LineRole::Tool,
            Some(BranchSource::Host { .. }) => LineRole::Host,
            Some(BranchSource::User { .. }) => LineRole::User,
        };
        let mut view = self.view.lock().unwrap();
        view.role = Some(role);
        view.parent = info.parent.clone();
        Some((role, info.parent))
    }
    fn want(&self, decision: Decision) {
        self.wanted.lock().unwrap().push_back(decision);
        self.changed.notify_one();
    }
    async fn run(self: Arc<Self>) {
        enum Wake {
            Queued,
            Parents(bool),
            Defaults(bool),
        }
        let mut parent = self
            .resolved()
            .and_then(|(_, parent)| parent)
            .and_then(|parent| self.tree().ok()?.turn_ends(&parent));
        let mut defaults = self.tree().ok().map(|tree| tree.default_moved.subscribe());
        loop {
            let next = self.wanted.lock().unwrap().pop_front();
            if let Some(decision) = next {
                if self.stop.is_cancelled() {
                    return;
                }
                let _ = self.write(decision).await;
                continue;
            }
            if let Some(change) = self.tree().ok().and_then(|tree| tree.next_move(&self.own)) {
                let became_default = change.to == self.own;
                let other = match became_default {
                    true => change.from.unwrap_or_else(|| ROOT_BRANCH_ID.into()),
                    false => change.to,
                };
                let _ = self
                    .write(Decision::Moved {
                        became_default,
                        other,
                    })
                    .await;
                continue;
            }
            let parent_change = async {
                match parent.as_mut() {
                    Some(signal) => signal.changed().await.is_ok(),
                    None => std::future::pending().await,
                }
            };
            let default_change = async {
                match defaults.as_mut() {
                    Some(signal) => signal.changed().await.is_ok(),
                    None => std::future::pending().await,
                }
            };
            let wake = tokio::select! {
                _ = self.stop.cancelled() => return,
                _ = self.changed.notified() => Wake::Queued,
                changed = default_change => Wake::Defaults(changed),
                changed = parent_change => Wake::Parents(changed),
            };
            match wake {
                Wake::Queued => {}
                Wake::Parents(true) => self.want(Decision::Parent),
                Wake::Parents(false) => parent = None,
                Wake::Defaults(true) => {}
                Wake::Defaults(false) => defaults = None,
            }
        }
    }
    async fn write(&self, decision: Decision) -> Result<()> {
        let Some((role, parent)) = self.resolved() else {
            return Ok(());
        };
        match decision {
            Decision::Roster => {
                self.roster_state().await?;
                let (text, retired) = self.roster();
                let (observed, legacy) = {
                    let view = self.view.lock().unwrap();
                    (
                        view.roster.clone(),
                        view.legacy_roster == LegacyRoster::Owed,
                    )
                };
                let settled = observed.as_ref() == Some(&(text.clone(), retired))
                    || (retired && observed.as_ref().is_none_or(|(_, retired)| *retired));
                if settled && !legacy {
                    return Ok(());
                }
                let roster = (!settled).then_some((text, retired));
                self.write_roster(roster, None, legacy).await
            }
            Decision::Ended(branch) => {
                self.roster_state().await?;
                let (text, retired) = self.roster();
                self.write_roster(Some((text, retired)), Some(branch), false)
                    .await
            }
            Decision::Idle { turn, status } => {
                let Some(parent) = parent.filter(|_| role == LineRole::Tool) else {
                    return Ok(());
                };
                if self.tree()?.directory().default == self.own {
                    return Ok(());
                }
                let needs_identity = self.view.lock().unwrap().identity.is_none();
                if needs_identity && let Some((id, text, retire)) = self.block(&line_key()).await? {
                    self.view
                        .lock()
                        .unwrap()
                        .input_block(&id, &text, &line_key(), retire);
                }
                let query = TimelineQuery {
                    scope: TimelineQueryScope::Branch,
                    from: None,
                    through: Some(self.timeline.sequence()),
                    include_publishing: true,
                    query: QuerySpec {
                        filter: Some(QueryFilter::And {
                            conditions: vec![
                                QueryFilter::In {
                                    value: QueryOperand::Field {
                                        path: "kind".into(),
                                    },
                                    values: vec!["input/message".into()],
                                },
                                QueryFilter::Not {
                                    condition: Box::new(QueryFilter::Present {
                                        value: QueryOperand::Field {
                                            path: "data.handover".into(),
                                        },
                                    }),
                                },
                                QueryFilter::Not {
                                    condition: Box::new(QueryFilter::Exists {
                                        condition: Box::new(QueryFilter::And {
                                            conditions: vec![
                                                QueryFilter::In {
                                                    value: QueryOperand::Field {
                                                        path: "kind".into(),
                                                    },
                                                    values: vec![
                                                        "input/consumed".into(),
                                                        "input/deleted".into(),
                                                    ],
                                                },
                                                QueryFilter::Compare {
                                                    left: QueryOperand::Field {
                                                        path: "data.input_id".into(),
                                                    },
                                                    comparison: QueryComparison::Eq,
                                                    right: QueryOperand::Outer {
                                                        path: "id".into(),
                                                    },
                                                },
                                            ],
                                        }),
                                    }),
                                },
                                QueryFilter::Or {
                                    conditions: vec![
                                        QueryFilter::In {
                                            value: QueryOperand::Field {
                                                path: "data.mode".into(),
                                            },
                                            values: vec!["queue".into(), "steer".into()],
                                        },
                                        QueryFilter::And {
                                            conditions: vec![
                                                QueryFilter::Not {
                                                    condition: Box::new(QueryFilter::Present {
                                                        value: QueryOperand::Field {
                                                            path: "data.mode".into(),
                                                        },
                                                    }),
                                                },
                                                QueryFilter::Present {
                                                    value: QueryOperand::Field {
                                                        path: "data.user".into(),
                                                    },
                                                },
                                            ],
                                        },
                                    ],
                                },
                            ],
                        }),
                        select: QuerySelect::Fields {
                            fields: vec!["id".into()],
                        },
                        group_by: vec![],
                        pick: Some(QueryPick::First),
                        order_by: vec![],
                    },
                    page: Some(QueryPage {
                        limit: NonZeroU64::MIN,
                        after: None,
                    }),
                };
                let QueryOutput::Rows { rows } = self.timeline.query(query).await?.result else {
                    unreachable!("current driving input")
                };
                if !rows.is_empty() && status == "completed" {
                    return Ok(());
                }

                {
                    let view = self.view.lock().unwrap();
                    if view.idle_notice == IdleNotice::None
                        || view.ending
                        || view.steered.as_deref() == Some(turn.as_str())
                    {
                        return Ok(());
                    }
                }
                let block = crate::context_block::raw(
                    crate::context_block::element(
                        "dim-branch-idle",
                        &[("branch", &self.own), ("status", status)],
                        &format!(
                            "Line {}'s turn ended ({status}) without a message to you, and {} is waiting. Read it if you need its state; message it with mode \"steer\" to give it more work, or leave it.",
                            self.own, self.own
                        ),
                    ),
                    None,
                );
                let data = InputMessageData {
                    blocks: vec![block],
                    mode: Some(InputMode::Steer),
                    ..InputMessageData::default()
                };
                self.write_line(&parent, data).await.map(|_| ())
            }
            Decision::Moved {
                became_default,
                other,
            } => {
                self.write_move_note(role, parent.as_deref(), became_default, other)
                    .await
            }
            Decision::Parent => {
                let Some(parent) = parent.filter(|_| role != LineRole::Main) else {
                    return Ok(());
                };
                let Some(head) = self.tree().ok().and_then(|tree| tree.head(&parent)) else {
                    return Ok(());
                };
                let cut = self.branch_point();
                let opened = self.opened();
                let needs_parent = self.view.lock().unwrap().parent_input.is_none();
                if needs_parent && let Some((id, text, retire)) = self.block(&parent_key()).await? {
                    self.view
                        .lock()
                        .unwrap()
                        .input_block(&id, &text, &parent_key(), retire);
                }
                let parent_input = self.view.lock().unwrap().parent_input.clone();
                if let Some(id) = parent_input {
                    if self.parent_held(&id).await? {
                        return Ok(());
                    }
                    self.view.lock().unwrap().release(&id);
                }
                let cursor = self.cursor(&parent).await?;
                let (after, from) = {
                    let view = self.view.lock().unwrap();
                    if !parent_due(&view) || head <= view.parent_told {
                        return Ok(());
                    }
                    (cursor.unwrap_or(cut), parent_from(&view, &parent, opened))
                };
                if !self.tree()?.activity_after(&parent, from, head).await? {
                    return Ok(());
                }
                let body = format!(
                    "Line {parent} has new activity: it was at {head} when this was written, and you have read it to {after}. Read what is new with the branch tool (action read, branch \"{parent}\"); with no after, the read continues from {after}. Read it when what {parent} did changes what you do, and before your final message; do not page through all of {parent}'s work."
                );
                let block = crate::context_block::raw(
                    crate::context_block::element(
                        "dim-branch-parent",
                        &[
                            ("branch", &parent),
                            ("head", &head.to_string()),
                            ("after", &after.to_string()),
                        ],
                        &body,
                    ),
                    Some(parent_key()),
                );
                let data = InputMessageData {
                    blocks: vec![block],
                    mode: Some(InputMode::Append),
                    ..InputMessageData::default()
                };
                let written = self.write_own(data).await?;
                let mut view = self.view.lock().unwrap();
                if view.parent_input.as_deref() != Some(written.id.as_str()) {
                    view.held.insert(written.id.clone(), InputMode::Append);
                }
                view.parent_told = head;
                view.parent_input = Some(written.id.clone());
                Ok(())
            }
        }
    }
    fn roster(&self) -> (String, bool) {
        let view = self.view.lock().unwrap();
        let mut open: Vec<(&String, &Child)> = view
            .children
            .iter()
            .filter(|(_, child)| {
                child.status == ChildStatus::Open
                    && matches!(child.source, BranchSource::Tool { .. })
            })
            .collect();
        open.sort_by_key(|(_, child)| child.opened);
        if open.is_empty() {
            return (
                crate::context_block::element(
                    "dim-branch-lines",
                    &[("branch", &self.own)],
                    "All lines you opened have ended.",
                ),
                true,
            );
        }
        let listed = open
            .iter()
            .map(|(id, child)| format!("- {id}: {}", crate::context_block::text(&child.purpose)))
            .collect::<Vec<_>>()
            .join("\n");
        (
            crate::context_block::element(
                "dim-branch-lines",
                &[("branch", &self.own)],
                &format!(
                    "Lines you opened that are still open. Each is you, working in parallel from the point you opened it; it can read your work after that point, and you can read its.\n{listed}\n{}",
                    self.config
                        .roster_closing
                        .as_deref()
                        .unwrap_or(ROSTER_CLOSING)
                ),
            ),
            false,
        )
    }
    async fn write_roster(
        &self,
        roster: Option<(String, bool)>,
        notice: Option<String>,
        legacy: bool,
    ) -> Result<()> {
        let key = roster_key();
        let mut blocks = Vec::new();
        if legacy {
            blocks.push(legacy_roster_retirement(&self.own));
        }
        if let Some((text, retired)) = &roster {
            blocks.push(if *retired {
                crate::context_block::retire(text.clone(), key)
            } else {
                crate::context_block::raw(text.clone(), Some(key))
            });
        }
        if let Some(branch) = &notice {
            blocks.push(crate::context_block::raw(
                crate::context_block::element(
                    "dim-branch-ended",
                    &[("branch", branch)],
                    &format!("Line {branch} was ended from outside its own line, by the user or a host operation. It no longer receives messages; read it if you need what it did."),
                ),
                None,
            ));
        }
        let data = InputMessageData {
            blocks,
            mode: Some(if notice.is_some() {
                InputMode::Steer
            } else {
                InputMode::Append
            }),
            ..InputMessageData::default()
        };
        self.write_own(data).await?;
        let mut view = self.view.lock().unwrap();
        if let Some((text, retired)) = roster {
            view.roster = Some((text, retired));
        }
        if view.legacy_roster == LegacyRoster::Owed {
            view.legacy_roster = LegacyRoster::None;
        }
        Ok(())
    }
    async fn write_own(&self, data: InputMessageData) -> Result<Arc<AgentEvent>> {
        let lifecycle = self.lifecycle.clone();
        let own = self.own.clone();
        crate::branch_input::append_checked(&self.timeline, data, move || {
            if lifecycle.is_ended() {
                Err(AgentError::BranchEnded(own))
            } else {
                Ok(())
            }
        })
    }
    async fn write_line(&self, line: &str, data: InputMessageData) -> Result<Arc<AgentEvent>> {
        let arg = serde_json::to_value(&data)
            .map_err(|error| AgentError::fault("BranchLine", error.to_string()))?;
        let reply = self
            .scope
            .line_call(LineCall::new(line, "timelineContext", "input", vec![arg]))
            .await
            .map_err(|error| input_refusal(line, error))?;
        let write: InputWrite = serde_json::from_value(reply.unwrap_or_default())
            .map_err(|error| AgentError::fault("BranchLine", error.to_string()))?;
        Ok(write.event)
    }
}
impl BranchLine {
    async fn recorded_purpose(&self, parent: &str, at: u64) -> Result<String> {
        let reply = self
            .tree()?
            .read(
                parent.to_owned(),
                TimelineQuery {
                    scope: TimelineQueryScope::Branch,
                    from: Some(TimelinePosition {
                        branch_id: parent.to_owned(),
                        sequence: at,
                    }),
                    through: Some(at),
                    include_publishing: false,
                    query: QuerySpec {
                        filter: None,
                        select: QuerySelect::Fields {
                            fields: vec!["data.prompt".into()],
                        },
                        group_by: vec![],
                        pick: None,
                        order_by: vec![],
                    },
                    page: Some(QueryPage {
                        limit: NonZeroU64::MIN,
                        after: None,
                    }),
                },
            )
            .await?;
        let QueryOutput::Rows { rows } = reply.result else {
            unreachable!("creation prompt")
        };
        let Some(row) = rows.into_iter().next() else {
            return Err(AgentError::Storage(format!(
                "line {} has no branch/create at {at}",
                self.own
            )));
        };
        let [
            QueryValue::Value {
                value: serde_json::Value::String(prompt),
            },
        ] = row.values.as_slice()
        else {
            return Err(AgentError::Storage(format!(
                "the branch/create of line {} at {at} carries no prompt",
                self.own
            )));
        };
        Ok(prompt.clone())
    }
    async fn write_load_note(&self, role: LineRole, parent: Option<&str>) -> Result<()> {
        if !receives_note(role) {
            return Ok(());
        }
        let default = self.tree()?.directory().default;
        let (is_default, other) = match default == self.own {
            true => (
                true,
                self.tree()?
                    .default_from()
                    .unwrap_or_else(|| ROOT_BRANCH_ID.into()),
            ),
            false => (false, default),
        };
        let block = if self.view.lock().unwrap().identity.is_none() {
            self.load_block(&line_key()).await?
        } else {
            None
        };
        let agrees = self.record_status(block).unwrap_or(false) == is_default;
        if agrees && !is_default {
            return Ok(());
        }
        let Some(text) = self.note_text(parent, is_default, &other).await? else {
            return Ok(());
        };
        let in_force = agrees
            && self
                .view
                .lock()
                .unwrap()
                .identity
                .as_ref()
                .is_some_and(|(latest, retired)| !retired && latest == &text);
        if in_force {
            return Ok(());
        }
        let data = InputMessageData {
            blocks: vec![crate::context_block::raw(text.clone(), Some(line_key()))],
            mode: Some(InputMode::Append),
            ..InputMessageData::default()
        };
        crate::branch_input::append_own(&self.timeline, data, Vec::new()).map(|_| ())?;
        self.view.lock().unwrap().identity = Some((text, false));
        Ok(())
    }
    async fn write_move_note(
        &self,
        role: LineRole,
        parent: Option<&str>,
        became_default: bool,
        other: String,
    ) -> Result<()> {
        if !receives_note(role) {
            return Ok(());
        }
        let block = if self.view.lock().unwrap().identity.is_none() {
            self.block(&line_key()).await?
        } else {
            None
        };
        let stated = self.record_status(block);
        let Some(text) = self.note_text(parent, became_default, &other).await? else {
            return Ok(());
        };
        let latest = self.view.lock().unwrap().identity.clone();
        if stated == Some(became_default) && latest.is_some_and(|(latest, _)| latest == text) {
            return Ok(());
        }
        let data = InputMessageData {
            blocks: vec![crate::context_block::raw(text.clone(), Some(line_key()))],
            mode: Some(InputMode::Append),
            ..InputMessageData::default()
        };
        self.write_own(data).await?;
        self.view.lock().unwrap().identity = Some((text, false));
        Ok(())
    }
    async fn note_text(
        &self,
        parent: Option<&str>,
        is_default: bool,
        other: &str,
    ) -> Result<Option<String>> {
        let Some(parent) = parent else {
            return Ok(None);
        };
        let Some(info) = self.line().map(|entry| entry.info) else {
            return Ok(None);
        };
        let Some(source) = info.source else {
            return Ok(None);
        };
        let purpose = match source {
            BranchSource::Tool { .. } => {
                let at = info.create_anchor.ok_or_else(|| {
                    AgentError::Storage(format!("line {} has no creation position", self.own))
                })?;
                self.recorded_purpose(parent, at).await?
            }
            _ => String::new(),
        };
        let idle_notice = self.view.lock().unwrap().idle_notice;
        Ok(Some(self.status_note(
            parent,
            &source,
            &purpose,
            idle_notice,
            is_default,
            other,
        )))
    }
    fn status_note(
        &self,
        parent: &str,
        source: &BranchSource,
        purpose: &str,
        idle_notice: IdleNotice,
        default: bool,
        other: &str,
    ) -> String {
        let line = self.own.as_str();
        let (kind, birth) = match source {
            BranchSource::Tool { .. } => ("tool", tool_line_body(line, parent, purpose)),
            _ => ("user", user_line_body(line, parent)),
        };
        let (change, block) = if default {
            match kind {
                "tool" => (
                    format!(
                        "This line is now the session's default branch, switched from line {other}. While this block is your latest one: answer the user here; you can open lines with create; you send no automatic idle notice to {parent}; you cannot call end on yourself. Line {other} stays open and keeps the lines it opened."
                    ),
                    self.config.default_note.as_deref().unwrap_or(""),
                ),
                _ => (
                    format!(
                        "The user has now made this line the session's default branch, switched from line {other}. While this block is your latest one: answer the user here; you can open lines with create. Line {other} stays open and keeps the lines it opened."
                    ),
                    self.config.user_default_note.as_deref().unwrap_or(""),
                ),
            }
        } else if kind == "tool" {
            (
                format!(
                    "The session's default branch moved from this line to line {other}. This line stays open, reports to {parent} as before and keeps coordinating the lines it opened; it can no longer open lines with create, and the rest of the rules above hold again. {CANNOT_END_TEXT}"
                ),
                self.config.former_default_note.as_deref().unwrap_or(""),
            )
        } else {
            (
                format!(
                    "The session's default branch moved from this line to line {other}. This line stays open and keeps coordinating the lines it opened; it can no longer open lines with create, and the rest of the rules above hold again. {CANNOT_END_TEXT}"
                ),
                self.config.former_default_note.as_deref().unwrap_or(""),
            )
        };
        let guidance = block.replace("{parent}", parent).replace("{other}", other);
        let body = if guidance.is_empty() {
            format!("{birth}\n\n{change}")
        } else {
            format!("{birth}\n\n{change}\n\nHow you work here:\n{guidance}")
        };
        let mut attrs = vec![
            ("branch", line),
            ("parent", parent),
            ("source", kind),
            ("default", if default { "true" } else { "false" }),
        ];
        if idle_notice == IdleNotice::None {
            attrs.push((QUIET_IDLE_ATTRIBUTE, "none"));
        }
        crate::context_block::element("dim-branch-line", &attrs, &body)
    }
    fn record_status(&self, block: Option<(String, String, bool)>) -> Option<bool> {
        let mut view = self.view.lock().unwrap();
        if let Some((id, text, retire)) = block {
            view.input_block(&id, &text, &line_key(), retire);
        }
        view.identity
            .as_ref()
            .and_then(|(text, _)| default_attribute(text))
    }
    async fn reconcile(&self) -> Result<()> {
        let Some((role, parent)) = self.resolved() else {
            return Ok(());
        };
        self.write_load_note(role, parent.as_deref()).await
    }
}
fn input_refusal(line: &str, error: RouteError) -> AgentError {
    let ended = || AgentError::BranchEnded(line.to_owned());
    match &error {
        RouteError::NoLine { .. } | RouteError::LineEnded { .. } => ended(),
        RouteError::Owner {
            code: Some(code), ..
        } if code == "BranchEnded" || code == "branch_ended" || code == "Closed" => ended(),
        _ => AgentError::Closed(error.to_string()),
    }
}

fn plain_binding(line: &str) -> String {
    format!("plain:{line}")
}

fn block_row(key: &str, reply: TimelineQueryReply) -> Option<(String, String, bool)> {
    let QueryOutput::Rows { rows } = reply.result else {
        unreachable!("branch block fields")
    };
    let row = rows.first()?;
    let [
        QueryValue::Value {
            value: serde_json::Value::String(id),
        },
        QueryValue::Elements { values: keys },
        QueryValue::Elements { values: texts },
        QueryValue::Elements { values: retires },
    ] = row.values.as_slice()
    else {
        unreachable!("branch block projections")
    };
    for ((found, text), retire) in keys.iter().zip(texts).zip(retires).rev() {
        if matches!(
            found,
            QueryValue::Value { value: serde_json::Value::String(found) } if found == key
        ) {
            let QueryValue::Value {
                value: serde_json::Value::String(text),
            } = text
            else {
                unreachable!("raw block text")
            };
            return Some((
                id.clone(),
                text.clone(),
                matches!(
                    retire,
                    QueryValue::Value {
                        value: serde_json::Value::Bool(true)
                    }
                ),
            ));
        }
    }
    unreachable!("selected branch block")
}
fn steered_parent(call: &ToolCall, parent: &str) -> bool {
    call.name == "branch"
        && call.input.get("action").and_then(|value| value.as_str()) == Some("message")
        && call.input.get("mode").and_then(|value| value.as_str()) == Some("steer")
        && call.input.get("to").and_then(|value| value.as_str()) == Some(parent)
}
fn read_target(call: &ToolCall) -> Option<String> {
    if call.name != "branch"
        || call.input.get("action").and_then(|value| value.as_str()) != Some("read")
    {
        return None;
    }
    call.input
        .get("branch")
        .and_then(|value| value.as_str())
        .map(str::to_owned)
}
fn parent_head(text: &str) -> Option<u64> {
    let rest = text.strip_prefix("<dim-branch-parent ")?;
    let start = rest.find("head=\"")? + "head=\"".len();
    let digits = &rest[start..];
    let end = digits.find('"')?;
    digits[..end].parse().ok()
}
fn parent_due(view: &LineView) -> bool {
    !view.ending
        && !view
            .parent_input
            .as_ref()
            .is_some_and(|id| view.held.contains_key(id))
}
fn parent_from(view: &LineView, parent: &str, opened: u64) -> u64 {
    view.cursors
        .get(parent)
        .copied()
        .unwrap_or(opened)
        .max(view.parent_told)
        .max(opened)
}
struct BranchTool {
    tree: Arc<TimelineTree>,
    scope: Arc<SessionScope>,
    max_open_lines: usize,
}
const MAX_SAFE_INTEGER: u64 = 9_007_199_254_740_991;
const READ_PAGE_LIMIT: usize = 200;
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct BranchInput {
    action: String,
    #[serde(default)]
    prompt: Option<String>,
    #[serde(default, deserialize_with = "dim_agent_types::optional_non_null")]
    title: Option<String>,
    #[serde(default)]
    at: Option<u64>,
    #[serde(default, rename = "idleNotice")]
    idle_notice: IdleNotice,
    #[serde(default)]
    to: Option<String>,
    #[serde(default)]
    content: Option<String>,
    #[serde(default)]
    mode: Option<InputMode>,
    #[serde(default)]
    branch: Option<String>,
    #[serde(default)]
    after: Option<u64>,
    #[serde(default)]
    limit: Option<u64>,
}
pub fn never_cancelled()
-> Arc<dyn Fn() -> BoxFuture<'static, std::result::Result<(), Error>> + Send + Sync> {
    Arc::new(|| Box::pin(async { std::future::pending().await }))
}

fn capability_cancelled(
    cancel: &CancellationToken,
) -> Arc<dyn Fn() -> BoxFuture<'static, std::result::Result<(), Error>> + Send + Sync> {
    let cancel = cancel.clone();
    Arc::new(move || {
        let cancel = cancel.clone();
        Box::pin(async move {
            cancel.cancelled().await;
            Ok(())
        })
    })
}
fn refusal(code: &str, text: String) -> ToolResult {
    let mut output = ToolResult::error(text.clone());
    output.structured_content = serde_json::json!({"error": code, "message": text})
        .as_object()
        .cloned();
    output
}
fn invalid(reason: impl std::fmt::Display) -> HostError {
    HostError::failed(format!("Invalid branch arguments: {reason}"))
}
impl BranchTool {
    async fn run(
        &self,
        call: ToolCall,
        context: ToolExecutionContext,
        cancel: CancellationToken,
    ) -> std::result::Result<ToolResult, HostError> {
        let has_idle_notice = call.input.contains_key("idleNotice");
        let input: BranchInput =
            serde_json::from_value(serde_json::Value::Object(call.input)).map_err(invalid)?;
        if input.action != "create" && input.title.is_some() {
            return Err(invalid("title is only available for create"));
        }
        if let Some(title) = input.title.as_deref()
            && !dim_agent_types::is_valid_branch_title(title)
        {
            return Err(invalid(format!(
                "title must be a single non-empty line of at most {} characters",
                dim_agent_types::BRANCH_TITLE_LIMIT
            )));
        }
        if input.action != "create" && has_idle_notice {
            return Err(invalid("idleNotice is only available for create"));
        }
        for value in [input.at, input.after] {
            if value.is_some_and(|value| value > MAX_SAFE_INTEGER) {
                return Err(invalid("positions must be safe integers"));
            }
        }
        let branch = self.view(&context.branch_id).await?;
        let own = OwnLine {
            id: context.branch_id.clone(),
            role: branch.role,
            parent: branch.parent.clone(),
            ending: branch.ending,
        };
        crate::context_policy::check_cancel(&cancel)?;
        match input.action.as_str() {
            "create" => self.create(input, &context, &call.id, cancel).await,
            "message" => self.message(&own, input).await,
            "read" => self.read(&own, input, &branch).await,
            "end" => tokio::select! {
                result = self.end(&own, input, &context, &call.id) => result,
                _ = cancel.cancelled() => Err(HostError::Cancelled("branch end cancelled".into())),
            },
            action => Err(invalid(format!("unknown action {action}"))),
        }
    }
    async fn view(&self, line: &str) -> std::result::Result<BranchLineView, HostError> {
        let reply = self
            .scope
            .line_call(LineCall::new(line, "branchLine", "view", vec![]))
            .await
            .map_err(|error| HostError::failed(error.to_string()))?;
        serde_json::from_value(reply.unwrap_or_default())
            .map_err(|error| HostError::failed(error.to_string()))
    }
    async fn write_line(
        &self,
        line: &str,
        data: InputMessageData,
    ) -> std::result::Result<(), AgentError> {
        let arg = serde_json::to_value(&data)
            .map_err(|error| AgentError::fault("BranchTool", error.to_string()))?;
        self.scope
            .line_call(LineCall::new(line, "timelineContext", "input", vec![arg]))
            .await
            .map(|_| ())
            .map_err(|error| input_refusal(line, error))
    }
    fn line_record(&self, id: &str) -> Option<BranchDirectoryEntry> {
        self.tree.line(id.to_owned()).ok()
    }
    async fn create(
        &self,
        input: BranchInput,
        context: &ToolExecutionContext,
        call_id: &str,
        cancel: CancellationToken,
    ) -> std::result::Result<ToolResult, HostError> {
        let prompt = input.prompt.unwrap_or_default();
        if prompt.is_empty() {
            return Err(invalid("create requires a nonempty prompt"));
        }
        let at = match input.at {
            Some(at) => at,
            None => {
                let through = self
                    .line_record(&context.branch_id)
                    .ok_or_else(|| {
                        HostError::failed(format!(
                            "the calling line {} has no directory record",
                            context.branch_id
                        ))
                    })?
                    .head;
                let mut query = TimelineQuery {
                    scope: TimelineQueryScope::Branch,
                    from: None,
                    through: Some(through),
                    include_publishing: false,
                    query: QuerySpec {
                        filter: Some(QueryFilter::And {
                            conditions: vec![
                                QueryFilter::In {
                                    value: QueryOperand::Field {
                                        path: "kind".into(),
                                    },
                                    values: vec!["step/tool-use".into()],
                                },
                                QueryFilter::In {
                                    value: QueryOperand::Field {
                                        path: "data.turn_id".into(),
                                    },
                                    values: vec![context.turn_id.clone().into()],
                                },
                                QueryFilter::In {
                                    value: QueryOperand::Field {
                                        path: "data.request_id".into(),
                                    },
                                    values: vec![context.request_id.clone().into()],
                                },
                            ],
                        }),
                        select: QuerySelect::Fields {
                            fields: vec!["position.sequence".into()],
                        },
                        group_by: vec![],
                        pick: Some(QueryPick::First),
                        order_by: vec![],
                    },
                    page: Some(QueryPage {
                        limit: NonZeroU64::MIN,
                        after: None,
                    }),
                };
                let reply = self
                    .tree
                    .read(context.branch_id.clone(), query.clone())
                    .await
                    .map_err(|error| HostError::failed(error.to_string()))?;
                let QueryOutput::Rows { rows } = reply.result else {
                    unreachable!("field selection returns rows")
                };
                let Some(row) = rows.first() else {
                    return Err(HostError::failed(
                        "branch tool call is absent from its owning timeline",
                    ));
                };
                let [QueryValue::Value { value: sequence }] = row.values.as_slice() else {
                    unreachable!("tool use has a sequence")
                };
                query.through = Some(sequence.as_u64().expect("event sequence is unsigned") - 1);
                let Some(QueryFilter::And { conditions }) = &mut query.query.filter else {
                    unreachable!()
                };
                conditions[0] = QueryFilter::In {
                    value: QueryOperand::Field {
                        path: "kind".into(),
                    },
                    values: vec!["step/model-start".into()],
                };
                query.query.pick = Some(QueryPick::Last);
                let reply = self
                    .tree
                    .read(context.branch_id.clone(), query)
                    .await
                    .map_err(|error| HostError::failed(error.to_string()))?;
                let QueryOutput::Rows { rows } = reply.result else {
                    unreachable!("field selection returns rows")
                };
                let Some(row) = rows.first() else {
                    return Err(HostError::failed(
                        "branch tool batch has no owning model start",
                    ));
                };
                let [QueryValue::Value { value: sequence }] = row.values.as_slice() else {
                    unreachable!("model start has a sequence")
                };
                sequence.as_u64().expect("event sequence is unsigned") - 1
            }
        };
        let opened = self
            .tree
            .create(
                CreateLine {
                    parent: context.branch_id.clone(),
                    at,
                    options: BranchOptions {
                        prompt,
                        source: BranchSource::Tool {
                            turn_id: context.turn_id.clone(),
                            request_id: context.request_id.clone(),
                            call_id: call_id.into(),
                        },
                        title: input.title,
                    },
                    open: Some(ToolOpening {
                        idle_notice: input.idle_notice == IdleNotice::Steer,
                        max_open_lines: self.max_open_lines as u64,
                    }),
                },
                capability_cancelled(&cancel),
            )
            .await;
        match opened {
            Ok(line) => Ok(ToolResult::text(format!("Line created: {line}"))),
            Err(AgentError::BranchRefused {
                refusal: BranchRefusal::NotOpener,
                ..
            }) => Ok(refusal("branch_not_opener", NOT_OPENER_TEXT.into())),
            Err(AgentError::BranchRefused {
                refusal: BranchRefusal::LimitReached,
                ..
            }) => Ok(refusal("branch_limit_reached", LIMIT_REACHED_TEXT.into())),
            Err(AgentError::Cancelled(reason)) => Err(HostError::Cancelled(reason)),
            Err(error) => Err(HostError::failed(error.to_string())),
        }
    }
    async fn message(
        &self,
        own: &OwnLine,
        input: BranchInput,
    ) -> std::result::Result<ToolResult, HostError> {
        let to = input
            .to
            .ok_or_else(|| invalid("message requires to"))?
            .clone();
        let content = input
            .content
            .ok_or_else(|| invalid("message requires content"))?;
        let mode = match input.mode.unwrap_or(InputMode::Append) {
            InputMode::Queue => return Err(invalid("Queue is not a branch message mode")),
            mode => mode,
        };
        let target = self.line(&to);
        let Some(target) = target else {
            if self.tree.line(to.clone()).is_err() && self.tree.ended_head(&to).is_some() {
                return Ok(self.ended(&to));
            }
            return Ok(self.not_kin());
        };
        if own.role == LineRole::Host && own.parent.as_deref() == Some(target.id.as_str()) {
            return Ok(self.not_tool_line(&own.id));
        }
        if !kin(own, &target) {
            return Ok(self.not_kin());
        }
        if matches!(target.source, Some(BranchSource::Host { .. })) {
            return Ok(self.not_tool_line(&target.id));
        }
        let data = InputMessageData {
            blocks: vec![message_block(&own.id, &target.id, &content, false)],
            mode: Some(mode),
            ..InputMessageData::default()
        };
        match self.write_line(&target.id, data).await {
            Ok(()) => Ok(ToolResult::text(format!("Sent to {}.", target.id))),
            Err(AgentError::BranchEnded(line)) => Ok(self.ended(&line)),
            Err(error) => Err(HostError::failed(error.to_string())),
        }
    }
    async fn read(
        &self,
        own: &OwnLine,
        input: BranchInput,
        line: &BranchLineView,
    ) -> std::result::Result<ToolResult, HostError> {
        let id = input
            .branch
            .ok_or_else(|| invalid("read requires branch"))?
            .clone();
        let Some(target) = self.line(&id) else {
            return Ok(self.not_kin());
        };
        let cut_from = own.parent.as_deref() == Some(target.id.as_str());
        if !cut_from && !kin(own, &target) {
            return Ok(self.not_kin());
        }
        if !cut_from && matches!(target.source, Some(BranchSource::Host { .. })) {
            return Ok(self.not_tool_line(&target.id));
        }
        let limit = match input.limit.unwrap_or(READ_PAGE_LIMIT as u64) {
            limit if (1..=READ_PAGE_LIMIT as u64).contains(&limit) => limit as usize,
            _ => {
                return Err(invalid(format!(
                    "limit must be between 1 and {READ_PAGE_LIMIT}"
                )));
            }
        };
        let cut = match cut_from {
            true => self
                .tree
                .line(own.id.clone())
                .ok()
                .and_then(|entry| entry.info.branch_point)
                .unwrap_or(0),
            false => 0,
        };
        let after = match input.after {
            Some(after) => after.max(cut),
            None => line.cursors.get(&target.id).copied().unwrap_or(cut),
        };
        let head = self
            .line_record(&target.id)
            .map(|entry| entry.head)
            .ok_or_else(|| HostError::failed(format!("unknown line {}", target.id)))?;
        if after > head {
            return Err(HostError::failed(format!(
                "after {after} is past line {}'s head {head}; a read starts at or below {head}",
                target.id
            )));
        }
        let next = self
            .tree
            .page_end(target.id.clone(), after, limit as u64, head)
            .await
            .map_err(|error| HostError::failed(error.to_string()))?;
        let items = if after == next {
            Vec::new()
        } else {
            line_read_items(&self.tree, &target.id, after, next, head)
                .await
                .map_err(|error| HostError::failed(error.to_string()))?
        };
        let done = next >= head;
        let page = serde_json::json!({"items": items, "nextCursor": next, "done": done});
        let mut output = ToolResult::text(page.to_string());
        output.structured_content = page.as_object().cloned();
        Ok(output)
    }
    async fn end(
        &self,
        own: &OwnLine,
        input: BranchInput,
        context: &ToolExecutionContext,
        call_id: &str,
    ) -> std::result::Result<ToolResult, HostError> {
        if own.role != LineRole::Tool {
            return Ok(refusal("branch_cannot_end", CANNOT_END_TEXT.into()));
        }
        if own.ending {
            return Ok(self.ended(&own.id));
        }
        let content = input
            .content
            .ok_or_else(|| invalid("end requires content"))?;
        let parent = own
            .parent
            .clone()
            .ok_or_else(|| invalid("a tool line has a parent"))?;
        let source = BranchSource::Tool {
            turn_id: context.turn_id.clone(),
            request_id: context.request_id.clone(),
            call_id: call_id.into(),
        };
        match self.tree.end(own.id.clone(), source, Some(content)).await {
            Ok(()) => Ok(ToolResult::text(format!(
                "Line {} is ending; your final message was sent to {}.",
                own.id, parent
            ))),
            Err(AgentError::BranchEnded(line)) => Ok(self.ended(&line)),
            Err(AgentError::BranchRefused {
                refusal: BranchRefusal::CannotEnd,
                ..
            }) => Ok(refusal("branch_cannot_end", CANNOT_END_TEXT.into())),
            Err(AgentError::BranchRefused {
                refusal: kind,
                message,
            }) => Ok(refusal(kind.code(), message)),
            Err(error) => Err(HostError::failed(error.to_string())),
        }
    }
    fn line(&self, id: &str) -> Option<TimelineInfo> {
        self.tree.line(id.to_owned()).ok().map(|entry| entry.info)
    }
    fn not_kin(&self) -> ToolResult {
        refusal(
            "branch_not_kin",
            "You can message or read only the lines you opened and the line you were cut from."
                .into(),
        )
    }
    fn not_tool_line(&self, id: &str) -> ToolResult {
        refusal(
            "branch_not_tool_line",
            format!("Line {id} was not opened with this tool; it follows its own protocol."),
        )
    }
    fn ended(&self, id: &str) -> ToolResult {
        refusal(
            "branch_ended",
            format!("Line {id} has ended. Read it to see what it did."),
        )
    }
}
struct OwnLine {
    id: String,
    role: LineRole,
    parent: Option<String>,
    ending: bool,
}
fn kin(own: &OwnLine, target: &TimelineInfo) -> bool {
    if own.role == LineRole::Host {
        return false;
    }
    if own.parent.as_deref() == Some(target.id.as_str()) {
        return true;
    }
    target.parent.as_deref() == Some(own.id.as_str())
        && !matches!(target.source, Some(BranchSource::User { .. }))
}
fn final_submission_id(line: &str, end_event: u64) -> String {
    format!("branch-final:{line}:{end_event}")
}
fn message_block(from: &str, to: &str, content: &str, final_message: bool) -> InputBlock {
    let content = crate::context_block::text(content);
    if final_message {
        crate::context_block::raw(
            crate::context_block::element(
                "dim-branch-message",
                &[("from", from), ("to", to), ("final", "true")],
                &format!("{content}\n\nLine {from} ends with this message."),
            ),
            None,
        )
    } else {
        crate::context_block::raw(
            crate::context_block::element(
                "dim-branch-message",
                &[("from", from), ("to", to)],
                &content,
            ),
            None,
        )
    }
}
enum LineRead {
    Input(InputMessageData),
    Text(TextData),
    Start(ToolUseStartData),
    End(TurnEndData),
    Calls {
        request: String,
        calls: Vec<(String, String)>,
    },
    Results {
        request: String,
        results: Vec<(String, bool, Option<Vec<ToolEffect>>)>,
    },
}

async fn line_read_items(
    tree: &TimelineTree,
    branch: &str,
    after: u64,
    through: u64,
    head: u64,
) -> Result<Vec<serde_json::Value>> {
    let mut facts = Vec::new();
    let input_reply = tree
        .read(
            branch.into(),
            TimelineQuery {
                scope: TimelineQueryScope::Branch,
                from: Some(TimelinePosition {
                    branch_id: branch.into(),
                    sequence: after + 1,
                }),
                through: Some(through),
                include_publishing: false,
                query: QuerySpec {
                    filter: Some(QueryFilter::In {
                        value: QueryOperand::Field {
                            path: "kind".into(),
                        },
                        values: vec![serde_json::json!("input/message")],
                    }),
                    select: QuerySelect::Fields {
                        fields: ["position.sequence", "id", "data"]
                            .map(String::from)
                            .to_vec(),
                    },
                    group_by: vec![],
                    pick: None,
                    order_by: vec![],
                },
                page: Some(QueryPage {
                    limit: NonZeroU64::new(through - after).unwrap(),
                    after: None,
                }),
            },
        )
        .await?;
    let QueryOutput::Rows { rows } = input_reply.result else {
        unreachable!("line read input fields")
    };
    let mut inputs = Vec::with_capacity(rows.len());
    for row in rows {
        let [
            QueryValue::Value { value: sequence },
            QueryValue::Value {
                value: serde_json::Value::String(id),
            },
            QueryValue::Value { value: data },
        ] = row.values.as_slice()
        else {
            unreachable!("line read input identity")
        };
        let sequence = sequence.as_u64().expect("event sequence");
        let data: InputMessageData = serde_json::from_value(data.clone()).expect("input fields");
        inputs.push((sequence, id.clone(), data));
    }
    if !inputs.is_empty() {
        let mut deleted = std::collections::HashSet::new();
        for chunk in inputs.chunks(128) {
            let mut query = TimelineQuery {
                scope: TimelineQueryScope::Branch,
                from: None,
                through: Some(head),
                include_publishing: false,
                query: QuerySpec {
                    filter: Some(QueryFilter::And {
                        conditions: vec![
                            QueryFilter::In {
                                value: QueryOperand::Field {
                                    path: "kind".into(),
                                },
                                values: vec![serde_json::json!("input/deleted")],
                            },
                            QueryFilter::In {
                                value: QueryOperand::Field {
                                    path: "data.input_id".into(),
                                },
                                values: chunk
                                    .iter()
                                    .map(|(_, id, _)| serde_json::json!(id))
                                    .collect(),
                            },
                        ],
                    }),
                    select: QuerySelect::Fields {
                        fields: vec!["data.input_id".into()],
                    },
                    group_by: vec![],
                    pick: None,
                    order_by: vec![],
                },
                page: Some(QueryPage {
                    limit: NonZeroU64::new(128).unwrap(),
                    after: None,
                }),
            };
            loop {
                let reply = tree.read(branch.into(), query.clone()).await?;
                let QueryOutput::Rows { rows } = reply.result else {
                    unreachable!("deleted input identities")
                };
                for row in rows {
                    let [
                        QueryValue::Value {
                            value: serde_json::Value::String(id),
                        },
                    ] = row.values.as_slice()
                    else {
                        unreachable!("deleted input identity")
                    };
                    deleted.insert(id.clone());
                }
                let Some(next) = reply.next else {
                    break;
                };
                query.page.as_mut().unwrap().after = Some(next);
            }
        }
        for (sequence, id, data) in inputs {
            if !deleted.contains(&id) {
                facts.push((sequence, LineRead::Input(data)));
            }
        }
    }
    let selections: [(&[&str], &[&str]); 3] = [
        (
            &["step/text", "step/tool-use-start", "turn/end"],
            &["position.sequence", "kind", "data"],
        ),
        (
            &["step/tool-call"],
            &[
                "position.sequence",
                "data.request_id",
                "data.calls[].id",
                "data.calls[].name",
            ],
        ),
        (
            &["step/tool-result"],
            &[
                "position.sequence",
                "data.request_id",
                "data.results[].call_id",
                "data.results[].result.is_error",
                "data.results[].result.effects",
            ],
        ),
    ];
    for (index, (kinds, fields)) in selections.into_iter().enumerate() {
        let reply = tree
            .read(
                branch.into(),
                TimelineQuery {
                    scope: TimelineQueryScope::Branch,
                    from: Some(TimelinePosition {
                        branch_id: branch.into(),
                        sequence: after + 1,
                    }),
                    through: Some(through),
                    include_publishing: false,
                    query: QuerySpec {
                        filter: Some(QueryFilter::In {
                            value: QueryOperand::Field {
                                path: "kind".into(),
                            },
                            values: kinds.iter().map(|kind| serde_json::json!(kind)).collect(),
                        }),
                        select: QuerySelect::Fields {
                            fields: fields.iter().map(|field| (*field).into()).collect(),
                        },
                        group_by: vec![],
                        pick: None,
                        order_by: vec![],
                    },
                    page: Some(QueryPage {
                        limit: NonZeroU64::new(through - after).unwrap(),
                        after: None,
                    }),
                },
            )
            .await?;
        let QueryOutput::Rows { rows } = reply.result else {
            unreachable!("line read fields")
        };
        for row in rows {
            let QueryValue::Value { value: sequence } = &row.values[0] else {
                unreachable!("event sequence")
            };
            let sequence = sequence.as_u64().expect("event sequence");
            let fact = match (index, row.values.as_slice()) {
                (
                    0,
                    [
                        _,
                        QueryValue::Value {
                            value: serde_json::Value::String(kind),
                        },
                        QueryValue::Value { value: data },
                    ],
                ) => match kind.as_str() {
                    "step/text" => {
                        LineRead::Text(serde_json::from_value(data.clone()).expect("text fields"))
                    }
                    "step/tool-use-start" => LineRead::Start(
                        serde_json::from_value(data.clone()).expect("tool start fields"),
                    ),
                    "turn/end" => LineRead::End(
                        serde_json::from_value(data.clone()).expect("turn end fields"),
                    ),
                    _ => unreachable!("selected line read kind"),
                },
                (
                    1,
                    [
                        _,
                        QueryValue::Value {
                            value: serde_json::Value::String(request),
                        },
                        QueryValue::Elements { values: ids },
                        QueryValue::Elements { values: names },
                    ],
                ) => {
                    assert_eq!(
                        ids.len(),
                        names.len(),
                        "call projections preserve array positions"
                    );
                    let calls = ids
                        .iter()
                        .zip(names)
                        .map(|(id, name)| {
                            let (
                                QueryValue::Value {
                                    value: serde_json::Value::String(id),
                                },
                                QueryValue::Value {
                                    value: serde_json::Value::String(name),
                                },
                            ) = (id, name)
                            else {
                                unreachable!("call identity fields")
                            };
                            (id.clone(), name.clone())
                        })
                        .collect();
                    LineRead::Calls {
                        request: request.clone(),
                        calls,
                    }
                }
                (
                    2,
                    [
                        _,
                        QueryValue::Value {
                            value: serde_json::Value::String(request),
                        },
                        QueryValue::Elements { values: ids },
                        QueryValue::Elements { values: errors },
                        QueryValue::Elements { values: effects },
                    ],
                ) => {
                    assert_eq!(
                        ids.len(),
                        errors.len(),
                        "result projections preserve array positions"
                    );
                    assert_eq!(
                        ids.len(),
                        effects.len(),
                        "result projections preserve array positions"
                    );
                    let results = ids
                        .iter()
                        .zip(errors)
                        .zip(effects)
                        .map(|((id, error), effects)| {
                            let QueryValue::Value {
                                value: serde_json::Value::String(id),
                            } = id
                            else {
                                unreachable!("result identity field")
                            };
                            let error = match error {
                                QueryValue::Value {
                                    value: serde_json::Value::Bool(error),
                                } => *error,
                                QueryValue::Missing => false,
                                _ => unreachable!("result error flag"),
                            };
                            let effects: Option<Vec<ToolEffect>> = match effects {
                                QueryValue::Missing => None,
                                QueryValue::Value { value: effects } => Some(
                                    serde_json::from_value(effects.clone())
                                        .expect("declared tool effects"),
                                ),
                                _ => unreachable!("declared effects are an array"),
                            };
                            (
                                id.clone(),
                                error,
                                effects
                                    .filter(|effects| !effects.is_empty())
                                    .map(|effects| {
                                        effects.iter().map(ToolEffect::shortened).collect()
                                    }),
                            )
                        })
                        .collect();
                    LineRead::Results {
                        request: request.clone(),
                        results,
                    }
                }
                _ => unreachable!("line read projection contract"),
            };
            facts.push((sequence, fact));
        }
    }
    facts.sort_by_key(|(sequence, _)| *sequence);
    let mut items: Vec<serde_json::Value> = Vec::new();
    let mut text_request: Option<String> = None;
    let mut previous = after;
    let mut names = BTreeMap::<(String, String), String>::new();
    for (sequence, fact) in facts {
        let mut merged = None;
        match fact {
            LineRead::Input(data) => items.push(serde_json::json!({"sequence":sequence,"type":"input","mode":data.effective_mode(),"user":data.user,"blocks":data.blocks})),
            LineRead::Text(data) => {
                if text_request.as_deref()==Some(data.request_id.as_str()) && sequence==previous+1
                    && let Some(text)=items.last_mut().and_then(|item|item.get_mut("text")) {
                    *text=serde_json::json!(format!("{}{}",text.as_str().unwrap(),data.delta));
                } else { items.push(serde_json::json!({"sequence":sequence,"type":"text","text":data.delta})); }
                merged=Some(data.request_id);
            },
            LineRead::Start(data)=>{ names.insert((data.request_id,data.call_id),data.name); },
            LineRead::Calls { request,calls }=>for (id,name) in calls { names.insert((request.clone(),id.clone()),name.clone()); items.push(serde_json::json!({"sequence":sequence,"type":"tool_call","callId":id,"name":name})); },
            LineRead::Results { request,results }=>for (id,error,effects) in results {
                let mut item=serde_json::json!({"sequence":sequence,"type":"tool_result","callId":id,"status":if error {"error"} else {"ok"}});
                if let Some(name)=names.get(&(request.clone(),id)) { item["name"]=serde_json::json!(name); }
                if let Some(effects)=effects { item["effects"]=serde_json::json!(effects); }
                items.push(item);
            },
            LineRead::End(data)=>{
                let mut item=serde_json::json!({"sequence":sequence,"type":"turn_end"});
                match data.outcome {
                    TurnOutcome::Completed {..}=>item["status"]=serde_json::json!("completed"),
                    TurnOutcome::Failed { error }=>{item["status"]=serde_json::json!("failed");item["reason"]=serde_json::json!(error);},
                    TurnOutcome::Cancelled { reason }=>{item["status"]=serde_json::json!("cancelled");item["reason"]=serde_json::json!(reason);},
                }
                items.push(item);
            },
        }
        previous = sequence;
        text_request = merged;
    }
    Ok(items)
}
impl ToolHandler for BranchTool {
    fn execute(
        &self,
        call: ToolCall,
        context: ToolExecutionContext,
        cancel: CancellationToken,
    ) -> HostFuture<'_, ToolResult> {
        Box::pin(async move { self.run(call, context, cancel).await })
    }
}
fn line_key() -> String {
    "branch:line".into()
}
fn roster_key() -> String {
    "branch:roster".into()
}
fn default_attribute(text: &str) -> Option<bool> {
    let first = text.lines().next()?;
    let rest = first.strip_prefix("<dim-branch-line ")?;
    match rest.contains(r#" default="true""#) {
        true => Some(true),
        false => rest.contains(r#" default="false""#).then_some(false),
    }
}
fn parent_key() -> String {
    "branch:parent".into()
}
fn receives_note(role: LineRole) -> bool {
    !matches!(role, LineRole::Main | LineRole::Host)
}

fn first_input(parent: &str, data: &BranchCreateData, idle_notice: IdleNotice) -> InputMessageData {
    let (blocks, user) = match data.source {
        BranchSource::Tool { .. } => (
            vec![tool_line_identity(
                &data.branch,
                parent,
                &data.prompt,
                idle_notice,
            )],
            None,
        ),
        BranchSource::Host { .. } => (
            vec![host_line_identity(&data.branch, parent)],
            Some(UserInput {
                content: vec![ContentBlock::Text {
                    text: data.prompt.clone(),
                }],
            }),
        ),
        BranchSource::User { .. } => (
            vec![user_line_identity(&data.branch, parent)],
            Some(UserInput {
                content: vec![ContentBlock::Text {
                    text: data.prompt.clone(),
                }],
            }),
        ),
    };
    InputMessageData {
        blocks,
        user,
        mode: Some(InputMode::Queue),
        ..InputMessageData::default()
    }
}

fn legacy_roster_retirement(line: &str) -> InputBlock {
    crate::context_block::retire(
        crate::context_block::element(
            "dim-branch-lines",
            &[("branch", line)],
            "This replaces the list of your open lines above. The current list, when any line is open, follows.",
        ),
        line_key(),
    )
}

fn roster_open_block(line: &str, parent: &str) -> InputBlock {
    crate::context_block::retire(
        crate::context_block::element(
            "dim-branch-lines",
            &[("branch", line)],
            &format!(
                "The list above belongs to line {parent} and names the lines it opened. This line has opened none of its own, so it keeps no list."
            ),
        ),
        roster_key(),
    )
}

fn parent_open_block(parent: &str, cut: u64) -> InputBlock {
    crate::context_block::raw(
        crate::context_block::element(
            "dim-branch-parent",
            &[
                ("branch", parent),
                ("head", &cut.to_string()),
                ("after", &cut.to_string()),
            ],
            &format!(
                "Line {parent} has no new activity since you were cut from it at {cut}. Parent blocks above this point were written for {parent} and are not yours."
            ),
        ),
        Some(parent_key()),
    )
}

fn tool_line_identity(
    line: &str,
    parent: &str,
    prompt: &str,
    idle_notice: IdleNotice,
) -> InputBlock {
    let body = tool_line_body(line, parent, prompt);
    let mut attrs = vec![("branch", line), ("parent", parent), ("source", "tool")];
    if idle_notice == IdleNotice::None {
        attrs.push((QUIET_IDLE_ATTRIBUTE, "none"));
    }
    crate::context_block::raw(
        crate::context_block::element("dim-branch-line", &attrs, &body),
        Some(line_key()),
    )
}

fn tool_line_body(line: &str, parent: &str, prompt: &str) -> String {
    let prompt = crate::context_block::text(prompt);
    [
        format!("You are line {line} of this session. Line {parent} opened you at this point of its history to work in parallel with it. You are the same agent as {parent}: everything above is your own history, and you continue from here on your own line. {parent} keeps working on its line; you can read its work after this point, and it can read yours. Messages above that were addressed to {parent}, such as its list of open lines, are {parent}'s, not yours."),
        String::new(),
        format!("Your purpose, as {parent} wrote it:"),
        prompt,
        String::new(),
        format!("How you work with {parent}:"),
        format!("- Work on this purpose only. You cannot open lines unless this line is the default branch of the session, and this block does not make it one: a status note would. If more parallel work is needed and you cannot open a line, tell {parent}."),
        format!("- Read {parent} with the branch tool (action read, branch \"{parent}\") when what {parent} did or decided since your cut changes your work; the parent block reports when {parent} has moved. Message {parent} only for what it must act on: a decision that changes its work, a blocker only the user can settle, a conflict with another line, or a change to your purpose. Use mode \"steer\" for what {parent} must act on now, \"append\" for what {parent} should see at its next step. Do not send {parent} a progress report it can read, and do not page through {parent}'s whole stream: read the page that answers your question, then act."),
        format!("- You share the workspace with {parent} and its other lines. Change only the files {parent} gave you; before changing any other file, tell {parent} which. If edit or write fails because the file was modified after it was last read, another line may have changed the file: read it again and tell {parent} before you continue."),
        "- The user can talk to you directly. Answer the user, and ask with ask_user when only the user can decide.".to_string(),
        format!("- When your purpose is done, or cannot be done, call the branch tool with action \"end\" and content saying what you found, did, changed and left undone. If you already told {parent} that in a message, your end content carries only what is new. Read {parent} once more before you end if the parent block says {parent} has moved, so your last word still holds. That is your last action; {parent} receives it."),
    ]
    .join("\n")
}

fn host_line_identity(line: &str, parent: &str) -> InputBlock {
    crate::context_block::raw(
        crate::context_block::element(
            "dim-branch-line",
            &[("branch", line), ("parent", parent), ("source", "host")],
            &format!(
                "You are line {line} of this session, opened from line {parent} at this point of its history. You are the same agent as {parent}: everything above is your own history, and you continue from here on your own line, in parallel with {parent}. You can read {parent}'s work after this point. Messages above that were addressed to {parent} are {parent}'s, not yours. The message after this one says what this line is for."
            ),
        ),
        Some(line_key()),
    )
}

fn user_line_identity(line: &str, parent: &str) -> InputBlock {
    let body = user_line_body(line, parent);
    crate::context_block::raw(
        crate::context_block::element(
            "dim-branch-line",
            &[("branch", line), ("parent", parent), ("source", "user")],
            &body,
        ),
        Some(line_key()),
    )
}

fn user_line_body(line: &str, parent: &str) -> String {
    format!(
        "You are line {line} of this session, opened by the user from line {parent} at this point of its history. You are the same agent as {parent}: everything above is your own history, and you continue from here on your own line, in parallel with {parent}. You can read {parent}'s work after this point. You cannot call end on yourself; the user ends this line. Messages above that were addressed to {parent} are {parent}'s, not yours. The message after this one is from the user for this line."
    )
}

const NOT_OPENER_TEXT: &str = "Only the root and the default branch open lines. Tell one of them if more parallel work is needed.";
const CANNOT_END_TEXT: &str = "Only a line opened with create can end itself, and not while it or a line below it is the default branch.";
const LIMIT_REACHED_TEXT: &str = "This Session holds its limit of open lines. Continue on this line, or end one of its open lines first.";

const BRANCH_TOOL_DESCRIPTION: &str = "Work with the other lines of this session. A line is you: it starts from your history at the point it is opened, then works in parallel on its own line. It is not a helper with its own memory, and it owes you no result; you and it keep each other informed by reading each other's work and messaging what the other must act on. On main you coordinate: answer a line's steer and act on what it asks for; leave a line's part to that line instead of redoing it; read a line's work instead of waiting for a report.\n- create (the root and the current default branch only): open a line to work on prompt in parallel. Open one line per part that can go on at the same time as the rest — separate files, a separate question, or a second approach — instead of doing those parts one after another yourself; not for a single quick edit, nor when your next step needs its result. Write prompt as a brief to yourself: the purpose, what you already know that it needs, which files or area are its own, and when it should tell you or end. Returns the line's id.\n- message: send content to a line you opened, or to the line that opened you. Send a decision, a blocker, or a conflict, not a progress report the receiver can read. Mode \"append\" (default) reaches the receiver at its next step without interrupting it and does not wake an idle line. Use \"steer\" when the receiver must act now or is idle.\n- read: show a page of the activity of the line you were cut from, or of a line you opened, also after it ended. With no after, a read continues after your last read of that line: from your cut for the line you were cut from, and from its first event for a line you opened. Pass after to read from another point. Do not page through a whole line.\n- end: on a line opened with create, end your own line. content is your final message to the line that opened you: what you found, did, changed and left undone. It is your last action.\nA line messages and reads the line it was cut from and the lines it opened. The end action ends the calling line and every line below it.";

#[derive(Clone, Default)]
pub struct BranchToolConfig {
    pub description: Option<Arc<str>>,
    pub roster_closing: Option<Arc<str>>,
    pub default_note: Option<Arc<str>>,
    pub user_default_note: Option<Arc<str>>,
    pub former_default_note: Option<Arc<str>>,
    pub max_open_lines: Option<usize>,
}

const DEFAULT_MAX_OPEN_LINES: usize = 4;

fn branch_definition(description: &str) -> ToolDefinition {
    ToolDefinition {
        risk: Some("session".into()),
        ..crate::tool_registry::definition(
            "branch",
            description,
            serde_json::json!({"type":"object","required":["action"],"additionalProperties":false,"properties":{
                "action":{"type":"string","enum":["create","message","read","end"],"description":"What the call does."},
                "prompt":{"type":"string","description":"create: the purpose of the new line."},
                "title":{"type":"string","minLength":1,"maxLength":dim_agent_types::BRANCH_TITLE_LIMIT,"description":"create: a short single-line name for the line, at most 120 characters; defaults to the first line of prompt."},
                "at":{"type":"number","minimum":0,"description":"create: the position to cut at; defaults to before this request."},
                "idleNotice":{"type":"string","enum":["steer","none"],"description":"create: automatic notice to the parent after the line goes idle. Use none for a line that should wait quietly. Defaults to steer."},
                "to":{"type":"string","description":"message: the line to send to."},
                "content":{"type":"string","description":"message: what to send. end: your final message."},
                "mode":{"type":"string","enum":["append","steer"],"description":"message: append (default) or steer."},
                "branch":{"type":"string","description":"read: the line to read."},
                "after":{"type":"number","minimum":0,"description":"read: the cursor from nextCursor."},
                "limit":{"type":"number","minimum":1,"maximum":200,"description":"read: target events per page."}
            }}),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn event(sequence: u64, kind: EventKind) -> Arc<AgentEvent> {
        Arc::new(AgentEvent {
            id: format!("event-{sequence}"),
            sequence,
            create_at: 1_750_000_000_000 + sequence,
            tags: None,
            parent_call_id: None,
            kind,
        })
    }
    fn call(sequence: u64, id: &str, name: &str, input: serde_json::Value) -> Arc<AgentEvent> {
        event(
            sequence,
            EventKind::ToolUse(ToolUseData {
                turn_id: "turn".into(),
                request_id: "request".into(),
                call: ToolCall {
                    id: id.into(),
                    name: name.into(),
                    input: input.as_object().cloned().unwrap_or_default(),
                },
            }),
        )
    }
    fn result(sequence: u64, id: &str, is_error: bool) -> Arc<AgentEvent> {
        event(
            sequence,
            EventKind::ToolResult(ToolResultData {
                turn_id: "turn".into(),
                request_id: "request".into(),
                call_event_id: Some("call-event".into()),
                results: vec![ToolCallResult {
                    call_id: id.into(),
                    result: if is_error {
                        ToolResult::error("refused")
                    } else {
                        ToolResult::text("Sent to main.")
                    },
                }],
            }),
        )
    }
    fn line() -> LineView {
        LineView {
            role: Some(LineRole::Tool),
            parent: Some("main".into()),
            ..LineView::default()
        }
    }

    #[test]
    fn only_a_delivered_steer_silences_the_turn_end() {
        let steer = json!({"action":"message","to":"main","mode":"steer","content":"done"});
        let mut refused = line();
        BranchLine::fold(&mut refused, &call(1, "call", "branch", steer.clone()));
        assert_eq!(refused.steering, Some(("turn".into(), "call".into())));
        BranchLine::fold(&mut refused, &result(2, "call", true));
        assert_eq!(
            refused.steered, None,
            "a refused call wrote nothing to the parent"
        );
        let mut delivered = line();
        BranchLine::fold(&mut delivered, &call(1, "call", "branch", steer));
        BranchLine::fold(&mut delivered, &result(2, "call", false));
        assert_eq!(delivered.steered.as_deref(), Some("turn"));
    }

    fn page(sequence: u64, id: &str, next: Option<u64>, is_error: bool) -> Arc<AgentEvent> {
        let mut result = if is_error {
            ToolResult::error("refused")
        } else {
            ToolResult::text(format!(
                r#"{{"items":[],"nextCursor":{next:?},"done":false}}"#
            ))
        };
        if let Some(next) = next {
            result.structured_content = json!({"items": [], "nextCursor": next, "done": false})
                .as_object()
                .cloned();
        }
        event(
            sequence,
            EventKind::ToolResult(ToolResultData {
                turn_id: "turn".into(),
                request_id: "request".into(),
                call_event_id: Some("call-event".into()),
                results: vec![ToolCallResult {
                    call_id: id.into(),
                    result,
                }],
            }),
        )
    }

    #[test]
    fn the_fold_keeps_the_next_cursor_of_each_successful_read() {
        let mut view = line();
        BranchLine::fold(
            &mut view,
            &call(
                1,
                "call",
                "branch",
                json!({"action":"read","branch":"main"}),
            ),
        );
        assert_eq!(view.reads.get("call").map(String::as_str), Some("main"));
        BranchLine::fold(&mut view, &page(2, "call", Some(42), false));
        assert_eq!(view.cursors.get("main"), Some(&42));
        assert!(view.reads.is_empty());
        BranchLine::fold(
            &mut view,
            &call(
                3,
                "failed",
                "branch",
                json!({"action":"read","branch":"main"}),
            ),
        );
        BranchLine::fold(&mut view, &page(4, "failed", Some(99), true));
        assert_eq!(
            view.cursors.get("main"),
            Some(&42),
            "a refused read moves no cursor"
        );
        BranchLine::fold(
            &mut view,
            &call(
                5,
                "elsewhere",
                "branch",
                json!({"action":"read","branch":"other"}),
            ),
        );
        BranchLine::fold(&mut view, &page(6, "elsewhere", Some(7), false));
        assert_eq!(view.cursors.get("other"), Some(&7));
        assert_eq!(view.cursors.get("main"), Some(&42), "cursors are per line");
    }

    #[test]
    fn a_parent_block_starts_after_the_read_cursor_the_last_block_and_the_opening() {
        let mut view = line();
        view.cursors.insert("main".into(), 5);
        assert_eq!(parent_from(&view, "main", 1), 5);
        assert_eq!(
            parent_from(&view, "other", 8),
            8,
            "activity before the opening is not news"
        );
        view.parent_told = 6;
        assert_eq!(parent_from(&view, "main", 1), 6);
        assert_eq!(parent_from(&view, "main", 9), 9, "the opening is a floor");
        let text = crate::context_block::element(
            "dim-branch-parent",
            &[("branch", "main"), ("head", "6"), ("after", "5")],
            "Line main has new activity.",
        );
        BranchLine::fold(
            &mut view,
            &event(
                7,
                EventKind::InputMessage(InputMessageData {
                    blocks: vec![crate::context_block::raw(text, Some(parent_key()))],
                    mode: Some(InputMode::Append),
                    ..InputMessageData::default()
                }),
            ),
        );
        assert_eq!(view.parent_told, 6, "the block's head is folded");
        assert_eq!(view.parent_input.as_deref(), Some("event-7"));
        assert!(!parent_due(&view), "a held block is not written over");
        view.held.clear();
        assert!(parent_due(&view));
        view.ending = true;
        assert!(!parent_due(&view), "an ending line gets no block");
    }
}
