use super::{
    SqliteStorage, WorktreeDirectory,
    codec::{
        self, CONTENT_BUDGET_BYTES, ContentRow, ListReferences, Previous, Reader, RequestBodies,
        Values, WireEvent,
    },
    files,
    metadata::Titles,
    postgres::{PostgresStorage, PostgresTimelineStore},
    sqlite::{LaunchKeyInput, error, record_launch_key},
};
use crate::protocol::SessionOrigin;
use dim_agent_capabilities::{
    file_access::{WorktreeAssociation, WorktreeAssociationError, WorktreeAssociations},
    host::SessionFiles,
};
use dim_agent_runtime::Names;
use dim_agent_runtime::{
    AgentError, BoxFuture, BranchRecord, PublishCallback, ReplyLanguage, Result, SessionConfig,
    StoredBranch, StoredEvent, TimelineKey, TimelineStore, TimelineStoreBinding, TimelineTrace,
    panic_message,
};
use dim_agent_types::{
    AgentEvent, BranchCreateAt, EventKind, ModelRequest, ROOT_BRANCH_ID, RecoverySnapshot,
    SessionForkedData,
    grant::{GrantKind, GrantMode, SessionGrant},
};
use rusqlite::{Connection, OptionalExtension, TransactionBehavior, params};
use rutis::Ctx;
use rutis::host::{CtxHost, DynPlugin, Effect, Key, TypeKey};
use serde::{Deserialize, Serialize};
use std::{
    cell::Cell,
    collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque},
    ops::RangeInclusive,
    panic::{AssertUnwindSafe, catch_unwind},
    path::{Component, Path, PathBuf},
    sync::{Arc, Mutex, Weak, mpsc},
    thread,
    time::{Duration, Instant},
};

const ROUND_WINDOW: Duration = Duration::from_millis(20);

struct Pending {
    batch: TimelineBatch,
    publish: Option<PublishCallback>,
}
pub(super) struct TimelineBatch {
    key: TimelineKey,
    events: Vec<StoredEvent>,
    #[cfg(test)]
    fault: Option<fn(&str)>,
}
impl Pending {
    fn publish(&mut self, result: Result<()>) {
        if let Some(publish) = self.publish.take()
            && let Err(panic) = catch_unwind(AssertUnwindSafe(|| publish(result)))
        {
            tracing::error!(session_id = %self.batch.key.session_id, branch_id = %self.batch.key.branch_id, panic = %panic_message(panic), "Timeline publication callback panicked");
        }
    }
}
impl Drop for Pending {
    fn drop(&mut self) {
        if self.publish.is_some() {
            self.publish(Err(error(
                "Timeline writer stopped before publishing the batch",
            )));
        }
    }
}
enum Command {
    Append(Pending),
    #[cfg(test)]
    Rollback {
        session_id: String,
        done: tokio::sync::oneshot::Sender<Result<()>>,
        #[cfg(test)]
        fault: Option<fn()>,
    },
    Release {
        session_id: String,
        done: tokio::sync::oneshot::Sender<Result<()>>,
    },
    Close,
    #[cfg(test)]
    Panic,
}

#[cfg(feature = "testing")]
pub mod testing {
    use super::{StoredEvent, TimelineKey};
    use std::path::PathBuf;
    use std::sync::{Arc, Condvar, Mutex};
    use tokio::sync::mpsc;

    type Hold = (
        String,
        String,
        String,
        mpsc::UnboundedSender<()>,
        Arc<(Mutex<bool>, Condvar)>,
    );
    static HOLDS: Mutex<Vec<Hold>> = Mutex::new(Vec::new());

    pub struct HeldPublication {
        session: String,
        branch: String,
        kind: String,
        arrived: mpsc::UnboundedReceiver<()>,
        release: Arc<(Mutex<bool>, Condvar)>,
    }
    impl HeldPublication {
        pub async fn arrived(&mut self) {
            let _ = self.arrived.recv().await;
        }
        pub fn release(&self) {
            let (released, wake) = &*self.release;
            *released.lock().unwrap() = true;
            wake.notify_all();
        }
    }
    impl Drop for HeldPublication {
        fn drop(&mut self) {
            self.release();
            let (session, branch, kind) = (
                std::mem::take(&mut self.session),
                std::mem::take(&mut self.branch),
                std::mem::take(&mut self.kind),
            );
            HOLDS
                .lock()
                .unwrap()
                .retain(|(held_session, held_branch, held_kind, ..)| {
                    *held_session != session || *held_branch != branch || *held_kind != kind
                });
        }
    }

    pub fn hold_publication(session_id: &str, branch_id: &str, kind: &str) -> HeldPublication {
        let (arrived, arrivals) = mpsc::unbounded_channel();
        let release = Arc::new((Mutex::new(false), Condvar::new()));
        HOLDS.lock().unwrap().push((
            session_id.to_owned(),
            branch_id.to_owned(),
            kind.to_owned(),
            arrived,
            release.clone(),
        ));
        HeldPublication {
            session: session_id.to_owned(),
            branch: branch_id.to_owned(),
            kind: kind.to_owned(),
            arrived: arrivals,
            release,
        }
    }

    pub(super) fn publication(key: &TimelineKey, events: &[StoredEvent]) {
        let found = {
            let mut holds = HOLDS.lock().unwrap();
            let Some(index) = holds.iter().position(|(session, branch, kind, ..)| {
                session == &key.session_id
                    && branch == &key.branch_id
                    && events.iter().any(|record| record.event.kind.key() == kind)
            }) else {
                return;
            };
            let hold = holds.remove(index);
            (hold.3, hold.4)
        };
        let _ = found.0.send(());
        let (released, wake) = &*found.1;
        let mut released = released.lock().unwrap();
        while !*released {
            released = wake.wait(released).unwrap();
        }
    }

    type ResolutionWatch = (
        PathBuf,
        mpsc::UnboundedSender<()>,
        Arc<(Mutex<bool>, Condvar)>,
    );
    static RESOLUTION_WATCHES: Mutex<Vec<ResolutionWatch>> = Mutex::new(Vec::new());

    pub struct RootResolutionWatch {
        output_root: PathBuf,
        arrivals: mpsc::UnboundedReceiver<()>,
        release: Arc<(Mutex<bool>, Condvar)>,
    }
    impl RootResolutionWatch {
        pub async fn arrived(&mut self) {
            let _ = self.arrivals.recv().await;
        }
        pub fn count(&mut self) -> usize {
            let mut count = 0;
            while self.arrivals.try_recv().is_ok() {
                count += 1;
            }
            count
        }
        pub fn release(&self) {
            let (released, wake) = &*self.release;
            *released.lock().unwrap() = true;
            wake.notify_all();
        }
    }
    impl Drop for RootResolutionWatch {
        fn drop(&mut self) {
            self.release();
            let output_root = std::mem::take(&mut self.output_root);
            RESOLUTION_WATCHES
                .lock()
                .unwrap()
                .retain(|(root, ..)| *root != output_root);
        }
    }

    fn watch(output_root: PathBuf, released: bool) -> RootResolutionWatch {
        let (arrived, arrivals) = mpsc::unbounded_channel();
        let release = Arc::new((Mutex::new(released), Condvar::new()));
        RESOLUTION_WATCHES
            .lock()
            .unwrap()
            .push((output_root.clone(), arrived, release.clone()));
        RootResolutionWatch {
            output_root,
            arrivals,
            release,
        }
    }

    pub fn observe_root_resolutions(output_root: PathBuf) -> RootResolutionWatch {
        watch(output_root, true)
    }

    pub fn hold_root_resolutions(output_root: PathBuf) -> RootResolutionWatch {
        watch(output_root, false)
    }

    pub(super) fn resolution(output_root: &std::path::Path) {
        let found = {
            let watches = RESOLUTION_WATCHES.lock().unwrap();
            watches
                .iter()
                .filter(|(root, ..)| root == output_root)
                .map(|(_, arrived, release)| (arrived.clone(), release.clone()))
                .collect::<Vec<_>>()
        };
        for (arrived, release) in found {
            let _ = arrived.send(());
            let (released, wake) = &*release;
            let mut released = released.lock().unwrap();
            while !*released {
                released = wake.wait(released).unwrap();
            }
        }
    }
}

pub struct SqliteTimelineStore {
    pub(super) db: Arc<SqliteStorage>,
    content_budget: usize,
    sweep_files: Arc<tokio::sync::Notify>,
    admission: Mutex<Admission>,
    worker: Mutex<Option<thread::JoinHandle<()>>>,
    closing: Mutex<Option<tokio::sync::watch::Receiver<Option<Result<()>>>>>,
    memo_enabled: bool,
    #[cfg(feature = "testing")]
    node_loads: Mutex<codec::NodeLoads>,
    #[cfg(feature = "testing")]
    query_statistics: Arc<Mutex<Option<Vec<super::query::QueryStatementStats>>>>,
    #[cfg(feature = "testing")]
    query_failure: Mutex<Option<(u64, rusqlite::Error)>>,
    #[cfg(feature = "testing")]
    round_deadlines: Mutex<Vec<Option<Instant>>>,
}
struct Admission {
    sender: mpsc::Sender<Command>,
    failures: BTreeMap<String, AgentError>,
    closed: bool,
}
pub(super) type Memo = BTreeMap<String, BTreeMap<String, MemoEntry>>;
pub(super) struct MemoEntry {
    sequence: u64,
    request: Weak<ModelRequest>,
    refs: ListReferences,
}
struct Prepared {
    lists: Vec<Vec<Vec<Option<ListReferences>>>>,
    content: Vec<ContentRow>,
    last: BTreeMap<String, (u64, Arc<ModelRequest>, ListReferences)>,
}
#[derive(Default)]
struct Round {
    requests: BTreeMap<String, Vec<Previous>>,
    created: BTreeMap<String, (String, u64)>,
    fresh: HashMap<String, Option<String>>,
}
impl SqliteTimelineStore {
    pub fn new(db: Arc<SqliteStorage>) -> Arc<Self> {
        Self::start(db, CONTENT_BUDGET_BYTES, true, ROUND_WINDOW)
    }
    #[cfg(feature = "testing")]
    pub fn with_content_budget(db: Arc<SqliteStorage>, bytes: usize) -> Arc<Self> {
        Self::start(db, bytes, true, ROUND_WINDOW)
    }
    #[cfg(feature = "testing")]
    pub fn without_writer_memo(db: Arc<SqliteStorage>) -> Arc<Self> {
        Self::start(db, CONTENT_BUDGET_BYTES, false, ROUND_WINDOW)
    }
    #[cfg(feature = "testing")]
    pub fn with_round_window(db: Arc<SqliteStorage>, window: Duration) -> Arc<Self> {
        Self::start(db, CONTENT_BUDGET_BYTES, true, window)
    }
    #[cfg(feature = "testing")]
    pub fn take_round_deadlines(&self) -> Vec<Option<Instant>> {
        std::mem::take(&mut *self.round_deadlines.lock().unwrap())
    }
    #[cfg(feature = "testing")]
    pub fn take_node_loads(&self) -> codec::NodeLoads {
        std::mem::take(&mut *self.node_loads.lock().unwrap())
    }
    #[cfg(feature = "testing")]
    pub fn fail_query_at(&self, through: u64, failure: rusqlite::Error) {
        *self.query_failure.lock().unwrap() = Some((through, failure));
    }
    #[cfg(feature = "testing")]
    pub fn record_query_statistics(&self) {
        *self.query_statistics.lock().unwrap() = Some(Vec::new());
    }
    #[cfg(feature = "testing")]
    pub fn take_query_statistics(&self) -> Vec<super::query::QueryStatementStats> {
        self.query_statistics
            .lock()
            .unwrap()
            .take()
            .unwrap_or_default()
    }
    #[cfg(feature = "testing")]
    pub fn writer_memo_requests(&self, session: &str) -> usize {
        if self.memo_enabled {
            self.db
                .timeline_memo
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .get(session)
                .map_or(0, |branches| {
                    branches
                        .values()
                        .filter(|entry| entry.request.strong_count() > 0)
                        .count()
                })
        } else {
            0
        }
    }
    fn start(
        db: Arc<SqliteStorage>,
        content_budget: usize,
        memo: bool,
        window: Duration,
    ) -> Arc<Self> {
        let (sender, receiver) = mpsc::channel();
        let store = Arc::new(Self {
            db,
            content_budget,
            sweep_files: Arc::new(tokio::sync::Notify::new()),
            admission: Mutex::new(Admission {
                sender,
                failures: BTreeMap::new(),
                closed: false,
            }),
            worker: Mutex::new(None),
            closing: Mutex::new(None),
            memo_enabled: memo,
            #[cfg(feature = "testing")]
            node_loads: Mutex::default(),
            #[cfg(feature = "testing")]
            query_statistics: Arc::default(),
            #[cfg(feature = "testing")]
            query_failure: Mutex::default(),
            #[cfg(feature = "testing")]
            round_deadlines: Mutex::default(),
        });
        let weak = Arc::downgrade(&store);
        let writer = thread::spawn(move || {
            let mut last_round: Option<Instant> = None;
            let mut control = None;
            loop {
                let command = match control.take().or_else(|| receiver.recv().ok()) {
                    Some(command) => command,
                    None => break,
                };
                let first = match command {
                    Command::Append(first) => first,
                    #[cfg(test)]
                    Command::Rollback {
                        session_id,
                        done,
                        #[cfg(test)]
                        fault,
                    } => {
                        let Some(store) = weak.upgrade() else { break };
                        let result = writer_operation(|| {
                            store.rollback_creation(
                                &session_id,
                                #[cfg(test)]
                                fault,
                            )
                        });
                        let _ = done.send(result);
                        continue;
                    }
                    Command::Release { session_id, done } => {
                        let Some(store) = weak.upgrade() else { break };
                        store.forget(&session_id);
                        store
                            .admission
                            .lock()
                            .unwrap_or_else(std::sync::PoisonError::into_inner)
                            .failures
                            .remove(&session_id);
                        let _ = done.send(Ok(()));
                        continue;
                    }
                    Command::Close => break,
                    #[cfg(test)]
                    Command::Panic => panic!("injected unexpected Timeline writer exit"),
                };
                let outputs = |batch: &Pending| {
                    batch
                        .batch
                        .events
                        .iter()
                        .all(|record| output_row(record.event.kind.key()))
                };
                let mut deadline = last_round
                    .filter(|_| outputs(&first))
                    .map(|started| started + window);
                #[cfg(feature = "testing")]
                let waited = deadline;
                let mut pending = vec![first];
                loop {
                    let wait = deadline.map_or(Duration::ZERO, |deadline| {
                        deadline.saturating_duration_since(Instant::now())
                    });
                    match receiver.recv_timeout(wait) {
                        Ok(Command::Append(batch)) => {
                            deadline = deadline.filter(|_| outputs(&batch));
                            pending.push(batch);
                        }
                        Ok(command) => {
                            control = Some(command);
                            break;
                        }
                        Err(_) => break,
                    }
                }
                last_round = Some(Instant::now());
                let Some(store) = weak.upgrade() else { break };
                #[cfg(feature = "testing")]
                store.round_deadlines.lock().unwrap().push(waited);
                store.commit_round(pending);
            }
        });
        *store.worker.lock().unwrap() = Some(writer);
        store
    }
    fn reader(&self, request_bodies: RequestBodies) -> Reader {
        let binary_hashes = self.db.format >= super::sqlite::FORMAT_BEFORE_CONTENT_COMPRESSION;
        let encoded = self.db.encoded_content;
        match request_bodies {
            RequestBodies::Rebuild => {
                Reader::with_format(self.content_budget, binary_hashes, encoded)
            }
            RequestBodies::Unused => Reader::without_request_bodies_with_format(
                self.content_budget,
                binary_hashes,
                encoded,
            ),
        }
    }
    pub(super) async fn read_stored_page(
        &self,
        key: &TimelineKey,
        after: u64,
        limit: usize,
        through: u64,
    ) -> Result<Vec<StoredEvent>> {
        if after > through {
            return Err(AgentError::InvalidInput("future Timeline cursor".into()));
        }
        if through > self.head(key).await? {
            return Err(AgentError::InvalidInput("future Timeline cursor".into()));
        }
        self.batch_end(key, through).await?;
        if after > 0 && after != through {
            self.batch_end(key, after).await?;
        }
        let mut end = through.min(after.saturating_add(limit as u64));
        if end <= after {
            return Ok(vec![]);
        }
        let mut next = after + 1;
        let mut events = vec![];
        let mut reader = self.reader(RequestBodies::Rebuild);
        while next <= end {
            let last = end.min(next.saturating_add(255));
            let page = read_range(&self.db, &mut reader, key, next..=last, false).await?;
            if page.len() as u64 != last - next + 1 {
                return Err(error("Timeline read contains a sequence gap"));
            }
            if last == end {
                end = page.last().unwrap().batch_end;
                if end < last || end > through {
                    return Err(error("invalid Timeline batch boundary"));
                }
            }
            events.extend(page);
            next = last + 1;
        }
        self.finish(reader);
        Ok(events)
    }
    fn finish(&self, reader: Reader) {
        #[cfg(feature = "testing")]
        {
            let mut reader = reader;
            self.node_loads.lock().unwrap().add(reader.loads());
        }
        #[cfg(not(feature = "testing"))]
        drop(reader);
    }
    fn commit_round(&self, pending: Vec<Pending>) {
        let mut accepted = Vec::new();
        for mut entry in pending {
            let failure = self
                .admission
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .failures
                .get(&entry.batch.key.session_id)
                .cloned();
            if let Some(failure) = failure {
                entry.publish(Err(failure));
            } else {
                accepted.push(entry);
            }
        }
        let outcomes = self.db.commit_timeline_round(
            accepted.iter().map(|entry| &entry.batch),
            self.content_budget,
            self.memo_enabled,
            #[cfg(feature = "testing")]
            Some(&self.node_loads),
        );
        {
            let mut admission = self
                .admission
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            for (session, result) in &outcomes {
                if let Err(error) = result {
                    admission.failures.insert(session.clone(), error.clone());
                }
            }
        }
        for mut entry in accepted {
            #[cfg(feature = "testing")]
            testing::publication(&entry.batch.key, &entry.batch.events);
            entry.publish(outcomes[&entry.batch.key.session_id].clone());
        }
        self.db.checkpoint();
    }
    #[cfg(feature = "testing")]
    pub fn default_of(&self, session: &str) -> String {
        self.db
            .defaults
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(session)
            .cloned()
            .unwrap_or_else(|| ROOT_BRANCH_ID.into())
    }
    fn forget(&self, session: &str) {
        self.db
            .defaults
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(session);
        self.db
            .timeline_memo
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(session);
    }
}

impl From<dim_agent_runtime::TimelineAppend> for TimelineBatch {
    fn from(batch: dim_agent_runtime::TimelineAppend) -> Self {
        Self {
            key: TimelineKey {
                session_id: batch.session_id,
                branch_id: batch.branch_id,
            },
            events: batch.events,
            #[cfg(test)]
            fault: None,
        }
    }
}

async fn write_with_output_root<W>(db: &Arc<SqliteStorage>, write: W) -> Result<()>
where
    W: Fn(&Connection, Option<&OutputRoot>) -> Result<bool> + Send + Sync + 'static,
{
    let write = Arc::new(write);
    let first = {
        let write = write.clone();
        db.run(move |connection| {
            let tx = connection
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(error)?;
            let needs = write(&tx, None)?;
            if needs {
                return Ok(true);
            }
            tx.commit().map_err(error)?;
            Ok(false)
        })
        .await?
    };
    if !first {
        return Ok(());
    }
    let output_root = db.output_root.clone();
    let resolved = tokio::task::spawn_blocking(move || output_root_destinations(&output_root))
        .await
        .map_err(error)?;
    db.run(move |connection| {
        let tx = connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(error)?;
        if write(&tx, Some(&resolved))? {
            return Err(error(
                "the admission needed the output root after it was resolved",
            ));
        }
        tx.commit().map_err(error)
    })
    .await
}

impl SqliteStorage {
    pub(super) async fn batch_end(self: &Arc<Self>, key: TimelineKey, sequence: u64) -> Result<()> {
        if self.batch_end_at(key, sequence).await? > sequence {
            return Err(AgentError::InvalidInput(format!(
                "sequence {sequence} is inside an atomic batch"
            )));
        }
        Ok(())
    }
    pub(super) async fn batch_end_at(
        self: &Arc<Self>,
        key: TimelineKey,
        sequence: u64,
    ) -> Result<u64> {
        if sequence == 0 {
            return Ok(0);
        }
        let (session, branch) = (key.session_id, key.branch_id);
        let v62 = self.format >= super::sqlite::FORMAT_BEFORE_CONTENT_COMPRESSION;
        let row = self
            .run_read(move |connection| {
                let sql = if v62 {
                    "SELECT last_sequence, \
                            CASE WHEN sequence = last_sequence OR ?3 >= last_sequence \
                                 THEN batch_end \
                                 ELSE COALESCE( \
                                   json_extract(body, '$.records[' || (?3 - sequence) || '].batch_end'), \
                                   last_sequence) \
                            END \
                     FROM timeline_events \
                     WHERE session_id = ?1 AND branch_id = ?2 AND sequence <= ?3 \
                     ORDER BY sequence DESC LIMIT 1"
                } else {
                    "SELECT last_sequence, COALESCE(CASE json_extract(body, '$.encoding') \
                           WHEN 'event' THEN json_extract(body, '$.record.batch_end') \
                           ELSE (SELECT json_extract(value, '$.batch_end') \
                                 FROM json_each(body, '$.records') \
                                 WHERE json_extract(value, '$.event.sequence') = ?3) \
                         END, last_sequence) \
                     FROM timeline_events \
                     WHERE session_id = ?1 AND branch_id = ?2 AND sequence <= ?3 \
                     ORDER BY sequence DESC LIMIT 1"
                };
                connection
                    .prepare_cached(sql)
                    .map_err(error)?
                    .query_row(params![session, branch, sql_sequence(sequence)?], |row| {
                        Ok((read_sequence(row, 0)?, row.get::<_, i64>(1)?))
                    })
                    .optional()
                    .map_err(error)
            })
            .await?;
        let Some((_, end)) = row.filter(|(last, _)| *last >= sequence) else {
            return Err(error(format!("Timeline has no sequence {sequence}")));
        };
        sequence_value(end)
    }

    pub(super) async fn create_session(
        self: &Arc<Self>,
        session: String,
        config: SessionConfig,
    ) -> Result<()> {
        write_with_output_root(self, move |connection, root| {
            create_session(
                connection,
                root,
                &session,
                &config,
                None,
                SessionOrigin::Unknown,
            )
        })
        .await
    }
    pub(super) async fn session_config(
        self: &Arc<Self>,
        session: String,
    ) -> Result<Option<SessionConfig>> {
        self.run_read(move |connection| {
            let config: Option<String> = connection
                .query_row(
                    "SELECT config FROM agent_sessions WHERE session_id = ?1",
                    [&session],
                    |row| row.get(0),
                )
                .optional()
                .map_err(error)?;
            config
                .map(|config| serde_json::from_str(&config).map_err(error))
                .transpose()
        })
        .await
    }
    pub(super) async fn branches(self: &Arc<Self>, id: String) -> Result<Vec<StoredBranch>> {
        self.run_read(move |connection| directory_rows(connection, &id))
            .await
    }
    pub(super) async fn head(self: &Arc<Self>, key: TimelineKey) -> Result<u64> {
        self.run_read(move |connection| head(connection, &key))
            .await
    }

    pub(super) fn commit_timeline_round<'a>(
        &self,
        batches: impl Iterator<Item = &'a TimelineBatch>,
        content_budget: usize,
        memo_enabled: bool,
        #[cfg(feature = "testing")] node_loads: Option<&Mutex<codec::NodeLoads>>,
    ) -> BTreeMap<String, Result<()>> {
        let mut sessions = BTreeMap::<_, Vec<_>>::new();
        for batch in batches {
            sessions
                .entry(batch.key.session_id.clone())
                .or_default()
                .push(batch);
        }
        let mut memo = self
            .timeline_memo
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let writer = RoundWriter {
            db: self,
            memo: memo_enabled.then_some(&*memo),
            #[cfg(feature = "testing")]
            node_loads,
            content_budget,
        };
        let mut prepared = BTreeMap::new();
        let mut outcomes = BTreeMap::new();
        for (session, batches) in sessions {
            match writer_operation(|| writer.prepare(&session, &batches)) {
                Ok(encoding) => {
                    let default = self.default_for(&session, &batches);
                    prepared.insert(session, (batches, encoding, default));
                }
                Err(failure) => {
                    tracing::error!(db_path = %self.path.display(), adapter = "rust", phase = "prepare", pid = std::process::id(), %failure, "storage.transaction");
                    outcomes.insert(session, Err(failure));
                }
            }
        }
        if !prepared.is_empty() {
            let grouped =
                self.write_round_sessions(prepared.values().map(|(batches, encoding, default)| {
                    (batches.as_slice(), encoding, default.as_str())
                }));
            for (session, (batches, encoding, default)) in prepared {
                let result = if grouped.is_ok() {
                    Ok(())
                } else {
                    self.write_round_sessions(std::iter::once((
                        batches.as_slice(),
                        &encoding,
                        default.as_str(),
                    )))
                };
                if result.is_ok() {
                    self.defaults
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner)
                        .insert(session.clone(), default);
                }
                if result.is_ok() && memo_enabled {
                    let branches = memo.entry(session.clone()).or_default();
                    for (branch, (sequence, request, refs)) in encoding.last {
                        branches.insert(
                            branch,
                            MemoEntry {
                                sequence,
                                request: Arc::downgrade(&request),
                                refs,
                            },
                        );
                    }
                }
                outcomes.insert(session, result);
            }
        }
        self.defaults
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .retain(|session, _| !outcomes.get(session).is_some_and(Result::is_err));
        memo.retain(|session, branches| {
            branches.retain(|_, entry| entry.request.strong_count() > 0);
            !branches.is_empty() && !outcomes.get(session).is_some_and(Result::is_err)
        });
        outcomes
    }
    fn default_for(&self, session: &str, batches: &[&TimelineBatch]) -> String {
        let mut current = self
            .cached_default(session)
            .unwrap_or_else(|| ROOT_BRANCH_ID.into());
        for batch in batches {
            for record in &batch.events {
                match &record.event.kind {
                    EventKind::BranchDefault(data) => current = data.branch.clone(),
                    EventKind::SessionForked(_) => current = ROOT_BRANCH_ID.into(),
                    _ => {}
                }
            }
        }
        current
    }
    fn cached_default(&self, session: &str) -> Option<String> {
        if let Some(default) = self
            .defaults
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(session)
        {
            return Some(default.clone());
        }
        let guard = self
            .connection
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let connection = guard.as_ref()?;
        let row: Option<(String, Option<String>)> = connection
            .query_row(
                "SELECT kind, json_extract(body, '$.record.event.data.branch') \
                 FROM timeline_events INDEXED BY timeline_events_by_kind \
                 WHERE session_id = ?1 AND branch_id = ?2 \
                 AND kind IN ('branch/default', 'session/forked') \
                 ORDER BY sequence DESC LIMIT 1",
                params![session, ROOT_BRANCH_ID],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()
            .ok()
            .flatten();
        drop(guard);
        let default = match row {
            Some((kind, Some(branch))) if kind == "branch/default" => branch,
            Some(_) => ROOT_BRANCH_ID.into(),
            None => ROOT_BRANCH_ID.into(),
        };
        self.defaults
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(session.to_owned(), default.clone());
        Some(default)
    }
    fn write_round_sessions<'a>(
        &self,
        sessions: impl Iterator<Item = (&'a [&'a TimelineBatch], &'a Prepared, &'a str)>,
    ) -> Result<()> {
        let started =
            tracing::enabled!(target: "dim_app_server::startup_timing", tracing::Level::TRACE)
                .then(std::time::Instant::now);
        let mut guard = self
            .connection
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let acquired = started.map(|_| std::time::Instant::now());
        let connection = guard
            .as_mut()
            .ok_or_else(|| error("SQLite storage is closed"))?;
        let result = transaction(connection, &self.path, sessions);
        let hold_us = acquired.map(|acquired| acquired.elapsed().as_micros());
        drop(guard);
        if let (Some(started), Some(acquired), Some(hold_us)) = (started, acquired, hold_us) {
            tracing::trace!(
                target: "dim_app_server::startup_timing",
                parent: None,
                access = "timeline_write",
                queue_us = 0u128,
                acquire_us = (acquired - started).as_micros(),
                hold_us,
                "sqlite.connection"
            );
        }
        result
    }
}
struct RoundWriter<'a> {
    db: &'a SqliteStorage,
    memo: Option<&'a Memo>,
    #[cfg(feature = "testing")]
    node_loads: Option<&'a Mutex<codec::NodeLoads>>,
    content_budget: usize,
}
impl RoundWriter<'_> {
    fn hold<T>(
        &self,
        reader: &mut Reader,
        mut step: impl FnMut(&Connection, &mut Reader) -> Result<Option<T>>,
    ) -> Result<T> {
        loop {
            let guard = self
                .db
                .connection
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let connection = guard
                .as_ref()
                .ok_or_else(|| error("SQLite storage is closed"))?;
            reader.begin_hold();
            if let Some(value) = step(connection, reader)? {
                return Ok(value);
            }
        }
    }
    fn prepare(&self, session: &str, batches: &[&TimelineBatch]) -> Result<Prepared> {
        let mut reader = Reader::new(self.content_budget);
        let mut round = Round::default();
        let mut prepared = Prepared {
            lists: Vec::with_capacity(batches.len()),
            content: vec![],
            last: BTreeMap::new(),
        };
        let result = (|| {
            for batch in batches {
                #[cfg(test)]
                if let Some(fault) = batch.fault {
                    fault("prepare");
                }
                let branch = &batch.key.branch_id;
                let mut lists = Vec::with_capacity(batch.events.len());
                for record in &batch.events {
                    let sequence = record.event.sequence;
                    if let EventKind::BranchCreate(data) = &record.event.kind {
                        let cut = match data.at {
                            BranchCreateAt::Sequence { sequence } => sequence,
                            BranchCreateAt::Create {} => sequence,
                        };
                        round
                            .created
                            .insert(data.branch.clone(), (branch.clone(), cut));
                    }
                    let Some(request) = codec::request(&record.event.kind) else {
                        lists.push(vec![]);
                        continue;
                    };
                    let previous = self.previous(
                        session,
                        branch,
                        sequence.saturating_sub(1),
                        request,
                        &round,
                        &mut reader,
                    )?;
                    let refs = self.encode_list(
                        session,
                        request,
                        previous.as_ref(),
                        &mut round,
                        &mut prepared.content,
                        &mut reader,
                    )?;
                    let event = Previous {
                        sequence,
                        values: Values::Written(request.clone()),
                        refs: refs.clone(),
                    };
                    let mut record_lists = vec![Some(refs.clone())];
                    for draft in codec::drafts(&record.trace) {
                        let list = codec::request(&draft.kind)
                            .map(|draft| {
                                self.encode_list(
                                    session,
                                    draft,
                                    Some(&event),
                                    &mut round,
                                    &mut prepared.content,
                                    &mut reader,
                                )
                            })
                            .transpose()?;
                        record_lists.push(list);
                    }
                    lists.push(record_lists);
                    prepared
                        .last
                        .insert(branch.clone(), (sequence, request.clone(), refs));
                    round
                        .requests
                        .entry(branch.clone())
                        .or_default()
                        .push(event);
                }
                prepared.lists.push(lists);
            }
            Ok(())
        })();
        #[cfg(feature = "testing")]
        if let Some(loads) = self.node_loads {
            let mut loads = loads.lock().unwrap();
            loads.encoded += prepared
                .content
                .iter()
                .filter(|row| row.kind == "node")
                .count();
            loads.add(reader.loads());
        }
        result.map(|()| prepared)
    }
    fn encode_list(
        &self,
        session: &str,
        request: &Arc<ModelRequest>,
        previous: Option<&Previous>,
        round: &mut Round,
        content: &mut Vec<ContentRow>,
        reader: &mut Reader,
    ) -> Result<ListReferences> {
        let keep = previous.map_or(0, |previous| codec::prefix(previous, request));
        let parent = match previous {
            Some(previous) if keep > 0 => {
                let mut address = previous
                    .refs
                    .list
                    .clone()
                    .ok_or_else(|| error("request list length mismatch"))?;
                let mut steps = previous.refs.length - keep;
                while steps > 0
                    && let Some(parent) = round.fresh.get(&address)
                {
                    address = parent
                        .clone()
                        .ok_or_else(|| error("request list length mismatch"))?;
                    steps -= 1;
                }
                if steps > 0 {
                    self.hold(reader, |connection, reader| {
                        while steps > 0 {
                            match reader.parent(connection, session, &address)? {
                                Some(parent) => address = parent,
                                None => return Ok(None),
                            }
                            steps -= 1;
                        }
                        Ok(Some(()))
                    })?;
                }
                Some(address)
            }
            _ => None,
        };
        codec::encode_list_sqlite(request, keep, parent, previous, content, &mut round.fresh)
    }
    fn previous(
        &self,
        session: &str,
        branch: &str,
        through: u64,
        request: &Arc<ModelRequest>,
        round: &Round,
        reader: &mut Reader,
    ) -> Result<Option<Previous>> {
        let (mut branch, mut through) = (branch.to_owned(), through);
        let mut visited = BTreeSet::new();
        loop {
            if !visited.insert(branch.clone()) {
                return Err(error("branch directory cycle"));
            }
            if let Some(previous) = round.requests.get(&branch).and_then(|requests| {
                requests
                    .iter()
                    .rev()
                    .find(|previous| previous.sequence <= through)
            }) {
                return Ok(Some(previous.clone()));
            }
            if let Some(memo) = self.memo
                && let Some(entry) = memo.get(session).and_then(|branches| branches.get(&branch))
                && entry.sequence <= through
                && let Some(request) = entry.request.upgrade()
            {
                return Ok(Some(Previous {
                    sequence: entry.sequence,
                    values: Values::Written(request),
                    refs: entry.refs.clone(),
                }));
            }
            let (found, parent) = self.hold(reader, |connection, _| {
                let found: Option<(u64, String)> = connection
                    .prepare_cached("SELECT sequence, body FROM timeline_events WHERE session_id = ?1 AND branch_id = ?2 AND sequence <= ?3 AND kind IN ('context/prepare', 'model/call') ORDER BY sequence DESC LIMIT 1")
                    .map_err(error)?
                    .query_row(params![session, branch, sql_sequence(through)?], |row| {
                        Ok((read_sequence(row, 0)?, row.get(1)?))
                    })
                    .optional()
                    .map_err(error)?;
                if found.is_some() {
                    return Ok(Some((found, None)));
                }
                let parent = match round.created.get(&branch) {
                    Some(parent) => Some(parent.clone()),
                    None => {
                        let info: String = connection
                            .query_row(
                                "SELECT info FROM timeline_branches WHERE session_id = ?1 AND branch_id = ?2",
                                params![session, branch],
                                |row| row.get(0),
                            )
                            .map_err(error)?;
                        let info: BranchRecord = serde_json::from_str(&info).map_err(error)?;
                        match (info.parent, info.branch_point) {
                            (Some(parent), Some(cut)) => Some((parent, cut)),
                            (None, None) => None,
                            _ => return Err(error("invalid branch directory")),
                        }
                    }
                };
                Ok(Some((None, parent)))
            })?;
            if let Some((sequence, body)) = found {
                let Row::Event { record } = serde_json::from_str(&body).map_err(error)? else {
                    return Err(error("request row is an output row"));
                };
                let Some(refs) = record.list()?.cloned() else {
                    return Ok(None);
                };
                if codec::matches_list(request, &refs)? {
                    return Ok(Some(Previous {
                        sequence,
                        values: Values::Written(request.clone()),
                        refs,
                    }));
                }
                return self
                    .hold(reader, |connection, reader| {
                        reader.previous(connection, session, sequence, &refs)
                    })
                    .map(Some);
            }
            match parent {
                Some((parent, cut)) => (branch, through) = (parent, cut),
                None => return Ok(None),
            }
        }
    }
}
impl SqliteTimelineStore {
    #[cfg(test)]
    fn rollback_creation(&self, session_id: &str, fault: Option<fn()>) -> Result<()> {
        self.forget(session_id);
        let mut guard = self
            .db
            .connection
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let connection = guard
            .as_mut()
            .ok_or_else(|| error("SQLite storage is closed"))?;
        let tx = connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(error)?;
        let released = files::release(&tx, session_id).map_err(error)?;
        for table in [
            "timeline_output_ids",
            "timeline_member_roots",
            "timeline_member_origins",
            "timeline_member_terminals",
            "timeline_member_nodes",
            "timeline_text",
            "timeline_text_watermarks",
            "timeline_snapshots",
            "timeline_events",
            "timeline_branches",
            "timeline_content",
            "session_grants",
            "session_output_owners",
            "session_worktrees",
            "session_metadata",
            "session_catalog",
            "session_owners",
            "agent_sessions",
        ] {
            tx.execute(
                &format!("DELETE FROM {table} WHERE session_id=?1"),
                [session_id],
            )
            .map_err(error)?;
        }
        #[cfg(test)]
        if let Some(fault) = fault {
            fault();
        }
        tx.commit().map_err(error)?;
        drop(guard);
        self.db.checkpoint();
        if released > 0 {
            self.sweep_files.notify_one();
        }
        self.admission
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .failures
            .remove(session_id);
        Ok(())
    }
    pub async fn close(self: &Arc<Self>) -> Result<()> {
        let mut receiver = {
            let mut closing = self.closing.lock().unwrap();
            closing
                .get_or_insert_with(|| {
                    let (sender, receiver) = tokio::sync::watch::channel(None);
                    let mut admission = self
                        .admission
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    admission.closed = true;
                    let requested = admission.sender.send(Command::Close).map_err(error);
                    let worker = self.worker.lock().unwrap().take();
                    let owned = self.clone();
                    tokio::spawn(async move {
                        let result = match worker {
                            Some(worker) => tokio::task::spawn_blocking(move || {
                                worker.join().map_err(|_| error("Timeline writer panicked"))
                            })
                            .await
                            .map_err(error)
                            .and_then(|result| result)
                            .and(requested),
                            None => requested,
                        };
                        owned
                            .db
                            .timeline_memo
                            .lock()
                            .unwrap_or_else(std::sync::PoisonError::into_inner)
                            .clear();
                        sender.send_replace(Some(result));
                        drop(owned);
                    });
                    receiver
                })
                .clone()
        };
        loop {
            if let Some(result) = receiver.borrow().clone() {
                return result;
            }
            receiver.changed().await.map_err(error)?;
        }
    }
}

#[derive(Debug, Clone, Copy)]
pub struct TurnWindow {
    pub turn_start: Option<u64>,
    pub window_start: u64,
}

#[derive(Clone)]
pub(super) enum SessionBackend {
    Sqlite(Arc<SqliteTimelineStore>),
    Postgres(Arc<PostgresTimelineStore>),
}

struct OwnershipLock;

#[derive(Clone)]
pub struct SessionStore {
    pub(super) backend: SessionBackend,
    binding: Arc<TimelineStoreBinding>,
    files: files::Files,
    pub(super) titles: Titles,
    ownership: Arc<tokio::sync::Mutex<OwnershipLock>>,
    deleting: Arc<Mutex<HashSet<PathBuf>>>,
}

struct Deleting {
    store: SessionStore,
    path: PathBuf,
}

pub(crate) enum RemovalError<E> {
    Store(AgentError),
    Step(E),
}

impl Drop for Deleting {
    fn drop(&mut self) {
        self.store
            .deleting
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(&self.path);
    }
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WorktreeUsage {
    pub session_id: String,
    pub subtree: PathBuf,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WorktreeDirectoryRecord {
    pub directory: WorktreeDirectory,
    pub last_used_at_ms: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PreparedWorktree {
    pub directory: WorktreeDirectory,
    pub subtree: PathBuf,
    pub source: PathBuf,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct WorktreeOrigin {
    pub session_id: String,
    pub repository: PathBuf,
    pub root: PathBuf,
    pub source: PathBuf,
}

#[rutis::service(name = "store")]
impl SessionStore {
    #[rutis::service(skip)]
    pub fn new(db: Arc<SqliteStorage>, ctx: Ctx, files_root: usize) -> Self {
        let timeline = SqliteTimelineStore::new(db.clone());
        let files = files::Files::new(db, ctx.clone(), files_root, timeline.sweep_files.clone());
        Self::assemble(SessionBackend::Sqlite(timeline), files, ctx)
    }

    fn with_postgres(
        local: Arc<SqliteStorage>,
        pg: Arc<PostgresStorage>,
        ctx: Ctx,
        root: usize,
    ) -> Self {
        let timeline = PostgresTimelineStore::new(pg.clone());
        let files =
            files::Files::with_postgres(local, pg, ctx.clone(), root, timeline.sweep_files.clone());
        Self::assemble(SessionBackend::Postgres(timeline), files, ctx)
    }

    fn assemble(backend: SessionBackend, files: files::Files, ctx: Ctx) -> Self {
        let binding = TimelineStoreBinding::new(match &backend {
            SessionBackend::Sqlite(store) => store.clone(),
            SessionBackend::Postgres(store) => store.clone(),
        });
        binding.install(&ctx);
        let titles = Titles::new(ctx);
        Self {
            backend,
            binding,
            files,
            titles,
            ownership: Arc::new(tokio::sync::Mutex::new(OwnershipLock)),
            deleting: Arc::new(Mutex::new(HashSet::new())),
        }
    }
    #[rutis::service(skip)]
    pub fn timeline_store(&self) -> Arc<TimelineStoreBinding> {
        self.binding.clone()
    }

    #[cfg(feature = "testing")]
    #[rutis::service(skip)]
    pub fn file_writer_generation(&self) -> &str {
        self.files.generation()
    }

    #[cfg(feature = "testing")]
    #[rutis::service(skip)]
    pub fn timeline_diagnostics(&self) -> &SqliteTimelineStore {
        match &self.backend {
            SessionBackend::Sqlite(timeline) => timeline,
            SessionBackend::Postgres(_) => {
                panic!("SQLite diagnostics require a SQLite Session store")
            }
        }
    }
    pub async fn add_grant(
        &self,
        session_id: &str,
        path: PathBuf,
        kind: GrantKind,
        mode: GrantMode,
    ) -> Result<()> {
        let id = session_id.to_owned();
        let path = path.to_string_lossy().into_owned();
        let kind = match kind {
            GrantKind::File => "file",
            GrantKind::Dir => "dir",
        };
        let mode = match mode {
            GrantMode::Read => "read",
            GrantMode::Write => "write",
        };
        let sqlite = match &self.backend {
            SessionBackend::Postgres(t) => return t.db.add_grant(&id, &path, kind, mode).await,
            SessionBackend::Sqlite(t) => &t.db,
        };
        sqlite.run(move |connection| {
                connection
                    .execute(
                        "INSERT INTO session_grants (session_id, path, kind, mode) VALUES (?1, ?2, ?3, ?4) \
                         ON CONFLICT(session_id, path) DO UPDATE SET kind=excluded.kind, \
                         mode=CASE WHEN session_grants.mode='write' THEN 'write' ELSE excluded.mode END",
                        params![id, path, kind, mode],
                    )
                    .map_err(error)?;
                Ok(())
            })
            .await
    }
    pub async fn remove_grant(&self, session_id: &str, path: PathBuf) -> Result<()> {
        let id = session_id.to_owned();
        let path = path.to_string_lossy().into_owned();
        let sqlite = match &self.backend {
            SessionBackend::Postgres(t) => return t.db.remove_grant(&id, &path).await,
            SessionBackend::Sqlite(t) => &t.db,
        };
        sqlite
            .run(move |connection| {
                connection
                    .execute(
                        "DELETE FROM session_grants WHERE session_id=?1 AND path=?2",
                        params![id, path],
                    )
                    .map_err(error)?;
                Ok(())
            })
            .await
    }
    #[rutis::service(skip)]
    pub async fn set_session_tool_mode(
        &self,
        session_id: &str,
        mode: dim_agent_runtime::ToolMode,
    ) -> Result<()> {
        let session = session_id.to_owned();
        let sqlite = match &self.backend {
            SessionBackend::Postgres(t) => {
                return t
                    .db
                    .set_config_field(
                        &session,
                        "toolMode",
                        (!mode.is_normal()).then_some(mode.as_str()),
                    )
                    .await;
            }
            SessionBackend::Sqlite(t) => &t.db,
        };
        sqlite
            .run(move |connection| {
                let changed = if mode.is_normal() {
                    connection.execute(
                        "UPDATE agent_sessions SET config = json_remove(config, '$.toolMode') \
                         WHERE session_id = ?1",
                        params![&session],
                    )
                } else {
                    connection.execute(
                        "UPDATE agent_sessions SET config = json_set(config, '$.toolMode', ?2) \
                         WHERE session_id = ?1",
                        params![&session, mode.as_str()],
                    )
                }
                .map_err(error)?;
                if changed != 1 {
                    return Err(AgentError::Closed(session));
                }
                Ok(())
            })
            .await
    }
    pub async fn set_session_language(
        &self,
        session_id: &str,
        language: Option<ReplyLanguage>,
    ) -> Result<()> {
        let session = session_id.to_owned();
        let sqlite = match &self.backend {
            SessionBackend::Postgres(t) => {
                return t
                    .db
                    .set_config_field(
                        &session,
                        "language",
                        language.as_ref().map(|value| value.code()),
                    )
                    .await;
            }
            SessionBackend::Sqlite(t) => &t.db,
        };
        sqlite
            .run(move |connection| {
                let changed = match language {
                    Some(language) => connection.execute(
                        "UPDATE agent_sessions SET config = json_set(config, '$.language', ?2) \
                         WHERE session_id = ?1",
                        params![&session, language.code()],
                    ),
                    None => connection.execute(
                        "UPDATE agent_sessions SET config = json_remove(config, '$.language') \
                         WHERE session_id = ?1",
                        params![&session],
                    ),
                }
                .map_err(error)?;
                if changed != 1 {
                    return Err(AgentError::Closed(session));
                }
                Ok(())
            })
            .await
    }
    pub async fn grants(&self, session_id: &str) -> Result<Vec<SessionGrant>> {
        let id = session_id.to_owned();
        let sqlite = match &self.backend {
            SessionBackend::Postgres(t) => return t.db.grants(&id).await,
            SessionBackend::Sqlite(t) => &t.db,
        };
        sqlite.run_read(move |connection| {
                let mut query = connection
                    .prepare("SELECT path, kind, mode FROM session_grants WHERE session_id=?1 ORDER BY path")
                    .map_err(error)?;
                let rows = query
                    .query_map([id], |row| {
                        let path: String = row.get(0)?;
                        let kind: String = row.get(1)?;
                        let mode: String = row.get(2)?;
                        Ok((path, kind, mode))
                    })
                    .map_err(error)?;
                let mut grants = Vec::new();
                for row in rows {
                    let (path, kind, mode) = row.map_err(error)?;
                    grants.push(SessionGrant {
                        path: PathBuf::from(path),
                        kind: if kind == "file" { GrantKind::File } else { GrantKind::Dir },
                        mode: if mode == "write" { GrantMode::Write } else { GrantMode::Read },
                    });
                }
                Ok(grants)
            })
            .await
    }
    #[rutis::service(skip)]
    pub async fn register(&self, session_id: &str, path: PathBuf) -> Result<()> {
        self.files
            .register(session_id.to_owned(), path)
            .await
            .map_err(error)
    }
    #[rutis::service(skip)]
    pub async fn owns(&self, session_id: &str, path: PathBuf) -> Result<bool> {
        self.files
            .owns(session_id.to_owned(), path)
            .await
            .map_err(error)
    }
    #[rutis::service(skip)]
    pub async fn owned_paths(&self, session_id: &str) -> Result<Vec<PathBuf>> {
        self.files
            .owned_paths(session_id.to_owned())
            .await
            .map_err(error)
    }
    pub async fn creation_record(
        &self,
        session_id: &str,
    ) -> Result<(SessionOrigin, Option<String>)> {
        let id = session_id.to_owned();
        let sqlite = match &self.backend {
            SessionBackend::Postgres(t) => return t.db.creation_record(&id).await,
            SessionBackend::Sqlite(t) => &t.db,
        };
        sqlite
            .run_read(move |connection| {
                let (text, parent): (String, Option<String>) = connection
                    .query_row(
                        "SELECT origin, leader_session_id FROM agent_sessions WHERE session_id=?1",
                        [&id],
                        |row| Ok((row.get(0)?, row.get(1)?)),
                    )
                    .optional()
                    .map_err(error)?
                    .ok_or_else(|| AgentError::Closed(id))?;
                Ok((origin_from_stored(&text)?, parent))
            })
            .await
    }
    pub async fn owner(&self, id: &str) -> Result<Option<String>> {
        let id = id.to_owned();
        let sqlite = match &self.backend {
            SessionBackend::Postgres(t) => return t.db.owner(&id).await,
            SessionBackend::Sqlite(t) => &t.db,
        };
        sqlite
            .run_read(move |connection| {
                connection
                    .query_row(
                        "SELECT agent_id FROM session_owners WHERE session_id=?1",
                        [&id],
                        |row| row.get(0),
                    )
                    .optional()
                    .map_err(error)
            })
            .await
    }
    pub async fn has_records(&self, id: &str) -> Result<bool> {
        let id = id.to_owned();
        let sqlite = match &self.backend {
            SessionBackend::Postgres(t) => return t.db.has_records(&id).await,
            SessionBackend::Sqlite(t) => &t.db,
        };
        sqlite
            .run_read(move |connection| {
                connection
                    .query_row(
                        "SELECT EXISTS(SELECT 1 FROM agent_sessions WHERE session_id=?1) \
                 OR EXISTS(SELECT 1 FROM session_owners WHERE session_id=?1) \
                 OR EXISTS(SELECT 1 FROM timeline_branches WHERE session_id=?1) \
                 OR EXISTS(SELECT 1 FROM timeline_events WHERE session_id=?1) \
                 OR EXISTS(SELECT 1 FROM timeline_content WHERE session_id=?1)",
                        [id],
                        |row| row.get(0),
                    )
                    .map_err(error)
            })
            .await
    }
    pub async fn delete_session(&self, id: &str) -> Result<bool> {
        dim_agent_runtime::check_session_id(id)?;
        let ownership = self.ownership.lock().await;
        let stored = self.has_records(id).await?;
        if stored {
            self.files.remove_output(id).await?;
        }
        let sqlite = match &self.backend {
            SessionBackend::Postgres(timeline) => {
                timeline.release_session(id).await?;
                let removed = timeline.db.delete_owned_session(id).await?;
                timeline.sweep_files.notify_one();
                return Ok(removed);
            }
            SessionBackend::Sqlite(timeline) => timeline,
        };
        Self::touch_worktree_directories(&sqlite.db, id, &ownership).await?;
        let session = id.to_owned();
        sqlite
            .db
            .run(move |connection| {
                connection
                    .execute(
                        "UPDATE session_launch_keys SET published=1 WHERE session_id=?1",
                        [session],
                    )
                    .map_err(error)?;
                Ok(())
            })
            .await?;
        sqlite.rollback_session(id).await?;
        sqlite.sweep_files.notify_one();
        Ok(stored)
    }

    async fn touch_worktree_directories(
        db: &Arc<SqliteStorage>,
        session_id: &str,
        _ownership: &tokio::sync::MutexGuard<'_, OwnershipLock>,
    ) -> Result<()> {
        let session = session_id.to_owned();
        let now = sql_sequence(dim_agent_runtime::core::unix_millis())?;
        db.run(move |connection| {
            connection
                .execute(
                    "UPDATE worktree_directories SET last_used_at_ms=?1 \
                         WHERE (repository, root) IN \
                         (SELECT repository, root FROM session_worktrees WHERE session_id=?2)",
                    params![now, session],
                )
                .map_err(error)?;
            Ok(())
        })
        .await
    }
    pub async fn fork_session(
        &self,
        source: &str,
        fork: &str,
        at: u64,
        config: &str,
    ) -> Result<()> {
        dim_agent_runtime::check_session_id(source)?;
        dim_agent_runtime::check_session_id(fork)?;
        dim_agent_runtime::check_new_session_id(fork)?;
        let ownership = self.ownership.lock().await;
        if let Some(cwd) = config_cwd(config) {
            self.reject_deletion(&cwd, &ownership).await?;
        }
        match &self.backend {
            SessionBackend::Sqlite(t) => t.fork_session(source, fork, at, config).await,
            SessionBackend::Postgres(t) => t.db.fork_session(source, fork, at, config).await,
        }
    }
    pub async fn session_config_text(&self, session_id: &str) -> Result<Option<String>> {
        match &self.backend {
            SessionBackend::Sqlite(t) => t.session_config_text(session_id).await,
            SessionBackend::Postgres(t) => t.db.session_config_text(session_id).await,
        }
    }
    #[expect(
        clippy::too_many_arguments,
        reason = "one parameter per field the owned Session is created with"
    )]
    pub async fn create_owned_session(
        &self,
        session_id: &str,
        config: &SessionConfig,
        agent_id: &str,
        protocol_version: u32,
        leader: Option<String>,
        origin: SessionOrigin,
        worktree: Option<PreparedWorktree>,
    ) -> Result<()> {
        self.create_owned_session_with_launch(
            session_id,
            config,
            agent_id,
            protocol_version,
            leader.as_deref(),
            origin,
            worktree,
            None,
        )
        .await
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "the owner signature mirrors the fields the Session is created with"
    )]
    pub(crate) async fn create_owned_session_with_launch(
        &self,
        session_id: &str,
        config: &SessionConfig,
        agent_id: &str,
        protocol_version: u32,
        leader: Option<&str>,
        origin: SessionOrigin,
        worktree: Option<PreparedWorktree>,
        launch: Option<LaunchKeyInput>,
    ) -> Result<()> {
        dim_agent_runtime::check_session_id(session_id)?;
        dim_agent_runtime::check_new_session_id(session_id)?;
        let session = session_id.to_owned();
        let config = config.clone();
        let agent = agent_id.to_owned();
        let leader = leader.map(str::to_owned);
        let ownership = self.ownership.lock().await;
        self.reject_deletion(Path::new(&config.cwd), &ownership)
            .await?;
        if !tokio::fs::metadata(&config.cwd)
            .await
            .map(|metadata| metadata.is_dir())
            .unwrap_or(false)
        {
            return Err(AgentError::InvalidInput(format!(
                "the Session workspace {} no longer exists",
                config.cwd
            )));
        }
        let worktree = worktree
            .map(
                |PreparedWorktree {
                     directory,
                     subtree,
                     source,
                 }|
                 -> Result<(String, String, String, String, i64)> {
                    let repository = stored_worktree_path(&directory.repository)?.to_owned();
                    let root = stored_worktree_path(&directory.root)?.to_owned();
                    if !subtree.starts_with(&directory.root) {
                        return Err(error(
                            "the inherited subtree must be inside the worktree root",
                        ));
                    }
                    let subtree = stored_worktree_path(&subtree)?.to_owned();
                    let source = stored_worktree_path(&source)?.to_owned();
                    let now = sql_sequence(dim_agent_runtime::core::unix_millis())?;
                    Ok((repository, root, subtree, source, now))
                },
            )
            .transpose()?;
        let sqlite = match &self.backend {
            SessionBackend::Postgres(t) => {
                return t
                    .db
                    .create_owned(
                        &session,
                        &config,
                        &agent,
                        protocol_version,
                        leader.as_deref(),
                        origin,
                        worktree.as_ref(),
                        launch.as_ref(),
                    )
                    .await;
            }
            SessionBackend::Sqlite(t) => &t.db,
        };
        write_with_output_root(sqlite, move |connection, output_root| {
            if create_session(
                connection,
                output_root,
                &session,
                &config,
                leader.as_deref(),
                origin,
            )? {
                return Ok(true);
            }
            connection
                .execute(
                    "INSERT INTO session_owners VALUES (?1, ?2, ?3)",
                    params![session, agent, protocol_version],
                )
                .map_err(error)?;
            if let Some((repository, root, subtree, source, now)) = &worktree {
                connection
                    .execute(
                        "INSERT INTO worktree_directories (repository, root, last_used_at_ms) \
                         VALUES (?1, ?2, ?3) ON CONFLICT (repository, root) \
                         DO UPDATE SET last_used_at_ms=excluded.last_used_at_ms",
                        params![repository, root, now],
                    )
                    .map_err(error)?;
                connection
                    .execute(
                        "INSERT INTO session_worktrees (session_id, repository, root, subtree, source_cwd) \
                         VALUES (?1, ?2, ?3, ?4, ?5) ON CONFLICT (session_id, repository, root) \
                         DO UPDATE SET subtree=excluded.subtree, source_cwd=excluded.source_cwd",
                        params![session, repository, root, subtree, source],
                    )
                    .map_err(error)?;
            }
            if let Some(launch) = &launch {
                record_launch_key(
                    connection,
                    &launch.launch_id,
                    &launch.fingerprint,
                    &session,
                    &launch.policy,
                    launch.worktree.as_deref(),
                    launch.reserved_at_ms,
                    sql_sequence(dim_agent_runtime::core::unix_millis())?,
                )?;
            }
            Ok(false)
        })
        .await
    }
    pub async fn associate_worktree(
        &self,
        session_id: &str,
        directory: WorktreeDirectory,
        subtree: PathBuf,
    ) -> Result<()> {
        let repository = stored_worktree_path(&directory.repository)?.to_owned();
        let root = stored_worktree_path(&directory.root)?.to_owned();
        let subtree_text = stored_worktree_path(&subtree)?.to_owned();
        if !subtree.starts_with(&directory.root) {
            return Err(error(
                "the inherited subtree must be inside the worktree root",
            ));
        }
        let ownership = self.ownership.lock().await;
        self.reject_deletion(&directory.root, &ownership).await?;
        if !tokio::fs::metadata(&directory.root)
            .await
            .map(|metadata| metadata.is_dir())
            .unwrap_or(false)
        {
            return Err(AgentError::InvalidInput(
                "the worktree root no longer exists".into(),
            ));
        }
        let session = session_id.to_owned();
        let now = sql_sequence(dim_agent_runtime::core::unix_millis())?;
        let sqlite = match &self.backend {
            SessionBackend::Postgres(t) => {
                return t
                    .db
                    .associate_worktree(&session, &repository, &root, &subtree_text, now)
                    .await;
            }
            SessionBackend::Sqlite(t) => &t.db,
        };
        sqlite
            .run(move |connection| {
                let tx = connection
                    .transaction_with_behavior(TransactionBehavior::Immediate)
                    .map_err(error)?;
                let exists: bool = tx
                    .query_row(
                        "SELECT EXISTS(SELECT 1 FROM agent_sessions WHERE session_id=?1)",
                        [&session],
                        |row| row.get(0),
                    )
                    .map_err(error)?;
                if !exists {
                    return Err(AgentError::Closed(session));
                }
                tx.execute(
                    "INSERT INTO worktree_directories (repository, root, last_used_at_ms) \
                     VALUES (?1, ?2, ?3) ON CONFLICT (repository, root) \
                     DO UPDATE SET last_used_at_ms=excluded.last_used_at_ms",
                    params![repository, root, now],
                )
                .map_err(error)?;
                tx.execute(
                    "INSERT INTO session_worktrees (session_id, repository, root, subtree) \
                     VALUES (?1, ?2, ?3, ?4) ON CONFLICT (session_id, repository, root) \
                     DO UPDATE SET subtree=excluded.subtree",
                    params![session, repository, root, subtree_text],
                )
                .map_err(error)?;
                tx.commit().map_err(error)
            })
            .await
    }

    pub async fn worktree_directories(&self) -> Result<Vec<WorktreeDirectoryRecord>> {
        let sqlite = match &self.backend {
            SessionBackend::Postgres(t) => return t.db.worktree_directories().await,
            SessionBackend::Sqlite(t) => &t.db,
        };
        sqlite.run_read(|connection| {
                connection
                    .prepare("SELECT repository, root, last_used_at_ms FROM worktree_directories ORDER BY repository, root")
                    .map_err(error)?
                    .query_map([], |row| {
                        Ok(WorktreeDirectoryRecord {
                            directory: WorktreeDirectory {
                                repository: PathBuf::from(row.get::<_, String>(0)?),
                                root: PathBuf::from(row.get::<_, String>(1)?),
                            },
                            last_used_at_ms: row.get(2)?,
                        })
                    })
                    .map_err(error)?
                    .collect::<rusqlite::Result<_>>()
                    .map_err(error)
            })
            .await
    }

    pub async fn sessions_under_workspace(&self, root: &Path) -> Result<Vec<String>> {
        let sqlite = match &self.backend {
            SessionBackend::Postgres(t) => return t.db.sessions_under_workspace(root).await,
            SessionBackend::Sqlite(t) => &t.db,
        };
        let root = root.to_path_buf();
        sqlite
            .run_read(move |connection| {
                let mut statement = connection
                    .prepare("SELECT session_id, cwd FROM session_catalog")
                    .map_err(error)?;
                let rows = statement
                    .query_map([], |row| {
                        Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
                    })
                    .map_err(error)?;
                let mut sessions = Vec::new();
                for row in rows {
                    let (session, cwd) = row.map_err(error)?;
                    if Path::new(&cwd).starts_with(&root) {
                        sessions.push(session);
                    }
                }
                sessions.sort();
                Ok(sessions)
            })
            .await
    }

    pub async fn remove_worktree_directory(&self, directory: WorktreeDirectory) -> Result<bool> {
        let repository = stored_worktree_path(&directory.repository)?.to_owned();
        let root = stored_worktree_path(&directory.root)?.to_owned();
        let ownership = self.ownership.lock().await;
        self.reject_deletion(Path::new(&root), &ownership).await?;
        self.forget_worktree(repository, root).await
    }

    async fn forget_worktree(&self, repository: String, root: String) -> Result<bool> {
        let sqlite = match &self.backend {
            SessionBackend::Postgres(t) => {
                return t.db.remove_worktree_directory(&repository, &root).await;
            }
            SessionBackend::Sqlite(t) => &t.db,
        };
        sqlite
            .run(move |connection| {
                let tx = connection
                    .transaction_with_behavior(TransactionBehavior::Immediate)
                    .map_err(error)?;
                let used: bool = tx
                    .query_row(
                        "SELECT EXISTS(SELECT 1 FROM session_worktrees \
                         WHERE repository=?1 AND root=?2)",
                        params![repository, root],
                        |row| row.get(0),
                    )
                    .map_err(error)?;
                if used {
                    return Err(AgentError::InUse(
                        "the worktree directory still has Session associations".into(),
                    ));
                }
                let removed = tx
                    .execute(
                        "DELETE FROM worktree_directories WHERE repository=?1 AND root=?2",
                        params![repository, root],
                    )
                    .map_err(error)?;
                tx.commit().map_err(error)?;
                Ok(removed > 0)
            })
            .await
    }

    pub async fn remove_worktree(
        &self,
        directory: WorktreeDirectory,
        remove: impl FnOnce(PathBuf) -> BoxFuture<'static, Result<()>> + Send + 'static,
    ) -> Result<bool> {
        match self.remove_worktree_with(directory, remove).await {
            Ok(removed) => Ok(removed),
            Err(RemovalError::Store(error)) => Err(error),
            Err(RemovalError::Step(error)) => Err(error),
        }
    }

    pub(crate) async fn remove_worktree_with<E, F>(
        &self,
        directory: WorktreeDirectory,
        remove: F,
    ) -> std::result::Result<bool, RemovalError<E>>
    where
        E: Send + 'static,
        F: FnOnce(PathBuf) -> BoxFuture<'static, std::result::Result<(), E>> + Send + 'static,
    {
        let repository =
            stored_worktree_path(&directory.repository).map_err(RemovalError::Store)?;
        let root = stored_worktree_path(&directory.root).map_err(RemovalError::Store)?;
        let repository = repository.to_owned();
        let root = root.to_owned();
        let path = PathBuf::from(&root);
        let store = self.clone();
        tokio::spawn(async move {
            let deleting = {
                let ownership = store.ownership.lock().await;
                if !store
                    .worktree_usages(directory)
                    .await
                    .map_err(RemovalError::Store)?
                    .is_empty()
                {
                    return Err(RemovalError::Store(AgentError::InUse(
                        "the worktree directory still has Session associations".into(),
                    )));
                }
                let sessions = store
                    .sessions_under_workspace(&path)
                    .await
                    .map_err(RemovalError::Store)?;
                if let Some(session) = sessions.first() {
                    return Err(RemovalError::Store(AgentError::InUse(format!(
                        "Session {session} uses this worktree"
                    ))));
                }
                store
                    .begin_deletion(&path, &ownership)
                    .await
                    .map_err(RemovalError::Store)?
            };
            remove(path).await.map_err(RemovalError::Step)?;
            let _ownership = store.ownership.lock().await;
            let removed = store
                .forget_worktree(repository, root)
                .await
                .map_err(RemovalError::Store)?;
            drop(deleting);
            Ok(removed)
        })
        .await
        .map_err(|error| {
            RemovalError::Store(AgentError::Storage(format!(
                "the removal task failed: {error}"
            )))
        })?
    }

    pub async fn remove_unregistered_directory(
        &self,
        path: PathBuf,
        remove: impl FnOnce(PathBuf) -> BoxFuture<'static, Result<()>> + Send + 'static,
    ) -> Result<bool> {
        stored_worktree_path(&path)?;
        let store = self.clone();
        tokio::spawn(async move {
            let deleting = {
                let ownership = store.ownership.lock().await;
                match tokio::fs::symlink_metadata(&path).await {
                    Ok(_) => {}
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(false),
                    Err(_) => {}
                }
                let directories = store.worktree_directories().await?;
                if let Some(record) = directories
                    .iter()
                    .find(|record| record.directory.root.starts_with(&path))
                {
                    return Err(AgentError::InUse(format!(
                        "{} is a recorded worktree directory; remove it by task id",
                        record.directory.root.display()
                    )));
                }
                let sessions = store.sessions_under_workspace(&path).await?;
                if let Some(session) = sessions.first() {
                    return Err(AgentError::InUse(format!(
                        "Session {session} uses {}",
                        path.display()
                    )));
                }
                store.begin_deletion(&path, &ownership).await?
            };
            remove(path).await?;
            drop(deleting);
            Ok(true)
        })
        .await
        .map_err(|error| AgentError::Storage(format!("the removal task failed: {error}")))?
    }

    async fn begin_deletion(
        &self,
        path: &Path,
        _ownership: &tokio::sync::MutexGuard<'_, OwnershipLock>,
    ) -> Result<Deleting> {
        let path = normalized(path).await;
        let mut deleting = self
            .deleting
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(other) = deleting.iter().find(|other| overlaps(other, &path)) {
            return Err(AgentError::InUse(format!(
                "{} is being removed",
                other.display()
            )));
        }
        deleting.insert(path.clone());
        Ok(Deleting {
            store: self.clone(),
            path,
        })
    }

    async fn reject_deletion(
        &self,
        path: &Path,
        _ownership: &tokio::sync::MutexGuard<'_, OwnershipLock>,
    ) -> Result<()> {
        let path = normalized(path).await;
        let deleting = self
            .deleting
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        match deleting.iter().find(|other| overlaps(other, &path)) {
            Some(other) => Err(AgentError::InUse(format!(
                "{} is being removed",
                other.display()
            ))),
            None => Ok(()),
        }
    }

    pub async fn worktree_usages(
        &self,
        directory: WorktreeDirectory,
    ) -> Result<Vec<WorktreeUsage>> {
        let repository = stored_worktree_path(&directory.repository)?.to_owned();
        let root = stored_worktree_path(&directory.root)?.to_owned();
        let sqlite = match &self.backend {
            SessionBackend::Postgres(t) => return t.db.worktree_usages(&repository, &root).await,
            SessionBackend::Sqlite(t) => &t.db,
        };
        sqlite
            .run_read(move |connection| {
                connection
                    .prepare(
                        "SELECT session_id, subtree FROM session_worktrees \
                         WHERE repository=?1 AND root=?2 ORDER BY session_id",
                    )
                    .map_err(error)?
                    .query_map(params![repository, root], |row| {
                        Ok(WorktreeUsage {
                            session_id: row.get(0)?,
                            subtree: PathBuf::from(row.get::<_, String>(1)?),
                        })
                    })
                    .map_err(error)?
                    .collect::<rusqlite::Result<_>>()
                    .map_err(error)
            })
            .await
    }

    pub async fn worktree_origins(
        &self,
        sessions: &[String],
        cancelled: dim_agent_capabilities::host::CancelledFn,
    ) -> Result<Vec<WorktreeOrigin>> {
        if sessions.is_empty() {
            return Ok(Vec::new());
        }
        let token = tokio_util::sync::CancellationToken::new();
        let _cancel_on_drop = token.clone().drop_guard();
        let cancel = &token;
        dim_agent_capabilities::host::call_until_cancelled(cancelled, token.clone(), async move {
            let sqlite = match &self.backend {
                SessionBackend::Postgres(t) => {
                    return t.db.worktree_origins(sessions, cancel).await;
                }
                SessionBackend::Sqlite(t) => &t.db,
            };
            let sessions = serde_json::to_string(sessions).map_err(error)?;
            let cancel = cancel.clone();
            sqlite
                .run_read_cancellable(cancel, move |connection| {
                    connection
                    .prepare(
                        "SELECT session_id, repository, root, source_cwd FROM session_worktrees \
                         WHERE session_id IN (SELECT value FROM json_each(?1)) \
                         AND source_cwd IS NOT NULL \
                         ORDER BY session_id, repository, root",
                    )
                    .map_err(error)?
                    .query_map(params![sessions], |row| {
                        Ok(WorktreeOrigin {
                            session_id: row.get(0)?,
                            repository: PathBuf::from(row.get::<_, String>(1)?),
                            root: PathBuf::from(row.get::<_, String>(2)?),
                            source: PathBuf::from(row.get::<_, String>(3)?),
                        })
                    })
                    .map_err(error)?
                    .collect::<rusqlite::Result<_>>()
                    .map_err(error)
                })
                .await
        })
        .await
    }
}

fn stored_worktree_path(path: &Path) -> Result<&str> {
    if !path.is_absolute()
        || path
            .components()
            .any(|part| matches!(part, Component::CurDir | Component::ParentDir))
    {
        return Err(error(
            "a worktree path must be absolute without relative components",
        ));
    }
    path.to_str()
        .ok_or_else(|| error("a worktree path must be UTF-8"))
}

async fn normalized(path: &Path) -> PathBuf {
    tokio::fs::canonicalize(path)
        .await
        .unwrap_or_else(|_| path.to_path_buf())
}

fn overlaps(one: &Path, other: &Path) -> bool {
    one.starts_with(other) || other.starts_with(one)
}

fn config_cwd(config: &str) -> Option<PathBuf> {
    let cwd = serde_json::from_str::<serde_json::Value>(config)
        .ok()?
        .get("cwd")?
        .as_str()?
        .to_owned();
    if cwd.is_empty() {
        return None;
    }
    Some(PathBuf::from(cwd))
}

pub struct SessionStorePlugin {
    pub(crate) postgres: Option<Arc<PostgresStorage>>,
    files_root: usize,
    db: Key<SqliteStorage>,
}
impl SessionStorePlugin {
    pub fn new(names: &Names<'_>, files_root: usize) -> rutis::Result<Self> {
        Ok(Self {
            postgres: None,
            files_root,
            db: names.key()?,
        })
    }
}
impl DynPlugin for SessionStorePlugin {
    fn name(&self) -> &str {
        "SessionStore"
    }
    fn injects(&self) -> Vec<TypeKey> {
        vec![self.db.erase()]
    }
    fn apply<'a>(&'a self, ctx: &'a Ctx) -> BoxFuture<'a, rutis::Result<Effect>> {
        Box::pin(async move {
            let db = ctx.require_at(&self.db)?;
            let store = Arc::new(match &self.postgres {
                Some(pg) => {
                    pg.set_output_root(db.output_root.clone())?;
                    SessionStore::with_postgres(db, pg.clone(), ctx.clone(), self.files_root)
                }
                None => SessionStore::new(db, ctx.clone(), self.files_root),
            });
            let files = store.files.clone();
            let (backend, owned_files, titles) =
                (store.backend.clone(), files.clone(), store.titles.clone());
            ctx.effect(move || async move {
                titles.close().await;
                owned_files.close().await;
                match backend {
                    SessionBackend::Sqlite(timeline) => timeline.close().await,
                    SessionBackend::Postgres(timeline) => timeline.shutdown().await,
                }
                .map_err(Into::into)
            })?;
            files.start();
            ctx.provide_as::<SessionStore>(store.clone())?;
            let associations = store.clone();
            ctx.provide_as::<WorktreeAssociations>(Arc::new(WorktreeAssociations::new(Arc::new(
                move |request: WorktreeAssociation| {
                    let store = associations.clone();
                    Box::pin(async move {
                        store
                            .associate_worktree(
                                &request.session_id,
                                request.directory(),
                                PathBuf::from(&request.subtree),
                            )
                            .await
                            .map_err(|error| WorktreeAssociationError::Failed {
                                message: error.to_string(),
                            })
                    })
                },
            ))))?;
            let binding = Arc::new(SessionFiles(Arc::new(files)));
            ctx.provide_as::<SessionFiles>(binding)?;
            Ok(Effect::Done)
        })
    }
}

fn case_conflicts(connection: &Connection, candidate: &str) -> Result<Vec<String>> {
    let mut rows = Vec::new();
    let mut statement = connection
        .prepare_cached(
            "SELECT session_id FROM agent_sessions WHERE session_id = ?1 COLLATE NOCASE",
        )
        .map_err(error)?;
    for row in statement
        .query_map([candidate], |row| row.get::<_, String>(0))
        .map_err(error)?
    {
        rows.push(row.map_err(error)?);
    }
    Ok(rows)
}

fn non_ascii_word_conflicts(connection: &Connection) -> Result<Vec<String>> {
    let mut rows = Vec::new();
    let mut statement = connection
        .prepare_cached(
            "SELECT session_id FROM agent_sessions WHERE session_id GLOB '*[^0-9A-Za-z_-]*'",
        )
        .map_err(error)?;
    for row in statement
        .query_map([], |row| row.get::<_, String>(0))
        .map_err(error)?
    {
        rows.push(row.map_err(error)?);
    }
    Ok(rows)
}

fn casefold_name(name: &str) -> String {
    name.chars()
        .filter(|c| !is_default_ignorable(*c))
        .collect::<String>()
        .to_lowercase()
        .to_uppercase()
        .to_ascii_lowercase()
}

fn is_default_ignorable(c: char) -> bool {
    matches!(c as u32,
        0x00AD | 0x034F | 0x061C | 0x115F..=0x1160 | 0x17B4..=0x17B5 | 0x180B..=0x180F
        | 0x200B..=0x200F | 0x202A..=0x202E | 0x2060..=0x206F | 0x3164
        | 0xFE00..=0xFE0F | 0xFEFF | 0xFFA0 | 0xFFF0..=0xFFF8
        | 0x1BCA0..=0x1BCA3 | 0x1D173..=0x1D17A | 0xE0000..=0xE0FFF)
}

fn windows_lower(stored: &str) -> String {
    stored
        .chars()
        .map(|c| match c {
            'A'..='Z' => c.to_ascii_lowercase(),
            '\u{130}' | '\u{131}' => 'i',
            '\u{17F}' => 's',
            '\u{212A}' => 'k',
            other => other,
        })
        .collect()
}

fn windows_names_share(one: &str, other: &str) -> bool {
    let windows_name = |name: &str| {
        windows_lower(
            name.split(':')
                .next()
                .unwrap_or(name)
                .trim_end_matches(['.', ' ']),
        )
    };
    let (one, other) = (windows_name(one), windows_name(other));
    one == other || windows_8_3_share(&one, &other) || windows_8_3_share(&other, &one)
}

fn windows_8_3_share(short: &str, long: &str) -> bool {
    long.len() > 8 && short.len() <= 8 && windows_8_3_collides(short, long)
}

fn components_share(one: &str, other: &str) -> bool {
    casefold_name(one) == casefold_name(other) || windows_names_share(one, other)
}

fn windows_8_3_collides(stem: &str, candidate: &str) -> bool {
    let Some((stem, tail)) = stem.rsplit_once('~') else {
        return false;
    };
    if stem.is_empty()
        || !matches!(tail.bytes().next(), Some(b'1'..=b'9'))
        || !tail.bytes().all(|digit| digit.is_ascii_digit())
    {
        return false;
    }
    if candidate.starts_with(stem) {
        return true;
    }
    let letters: Vec<char> = stem.chars().collect();
    letters.len() >= 5
        && letters[letters.len() - 4..]
            .iter()
            .all(|c| c.is_ascii_hexdigit())
        && candidate.starts_with(&letters[..letters.len() - 4].iter().collect::<String>())
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum VolumeAnchor {
    Posix,
    Disk(char),
    Unc(String, String),
    Volume,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct Destination {
    anchor: VolumeAnchor,
    segments: Vec<String>,
    undecidable: bool,
}

impl Destination {
    fn decided(anchor: VolumeAnchor, segments: Vec<String>) -> Self {
        Self {
            anchor,
            segments,
            undecidable: false,
        }
    }
    fn undecidable() -> Self {
        Self {
            anchor: VolumeAnchor::Volume,
            segments: Vec::new(),
            undecidable: true,
        }
    }
}

pub(super) struct OutputRoot {
    posix: Vec<Destination>,
    windows: Vec<Destination>,
}

enum Prefix {
    Disk(char),
    Unc(String, String),
    Rooted,
    Device,
    DriveRelative(char),
    Malformed,
    Join,
}

fn ascii_prefix_insensitive(text: &str, prefix: &str) -> bool {
    text.len() >= prefix.len()
        && text.as_bytes()[..prefix.len()].eq_ignore_ascii_case(prefix.as_bytes())
}

fn split_unc(text: &str) -> Option<(Prefix, &str)> {
    let mut parts = text.splitn(3, ['/', '\\']);
    let host = parts.next()?;
    let share = parts.next()?;
    if host.is_empty() || share.is_empty() {
        return None;
    }
    let rest = parts.next().unwrap_or("");
    Some((Prefix::Unc(host.to_lowercase(), share.to_lowercase()), rest))
}

fn windows_prefix(text: &str) -> (Prefix, &str) {
    let separator = |byte: u8| byte == b'/' || byte == b'\\';
    let bytes = text.as_bytes();
    if bytes.len() >= 2 && separator(bytes[0]) && separator(bytes[1]) {
        let rest = text[2..].trim_start_matches(['/', '\\']);
        if let Some(device) = rest.strip_prefix('?') {
            let device = device.trim_start_matches(['/', '\\']);
            if ascii_prefix_insensitive(device, "unc") {
                let after = device[3..].trim_start_matches(['/', '\\']);
                if let Some((anchor, tail)) = split_unc(after) {
                    return (anchor, tail);
                }
                return (Prefix::Device, "");
            }
            let device_bytes = device.as_bytes();
            if device_bytes.len() >= 2
                && device_bytes[1] == b':'
                && device_bytes[0].is_ascii_alphabetic()
            {
                let tail = device[2..].trim_start_matches(['/', '\\']);
                return (
                    Prefix::Disk((device_bytes[0] as char).to_ascii_uppercase()),
                    tail,
                );
            }
            return (Prefix::Device, "");
        }
        if rest.starts_with('.') {
            return (Prefix::Device, "");
        }
        if let Some((anchor, tail)) = split_unc(rest) {
            return (anchor, tail);
        }
        return (Prefix::Malformed, "");
    }
    if bytes.first().is_some_and(|byte| separator(*byte)) {
        return (Prefix::Rooted, text[1..].trim_start_matches(['/', '\\']));
    }
    if bytes.len() >= 2 && bytes[1] == b':' && bytes[0].is_ascii_alphabetic() {
        let letter = (bytes[0] as char).to_ascii_uppercase();
        if bytes.len() >= 3 && separator(bytes[2]) {
            return (
                Prefix::Disk(letter),
                text[3..].trim_start_matches(['/', '\\']),
            );
        }
        return (Prefix::DriveRelative(letter), &text[2..]);
    }
    (Prefix::Join, text)
}

const RESOLUTION_STATES: usize = 16;

fn advance_windows(states: Vec<Vec<String>>, segment: &str) -> Option<Vec<Vec<String>>> {
    let trimmed = segment.trim_end_matches(['.', ' ']);
    if trimmed.is_empty()
        && !matches!(segment, "" | "." | "..")
        && states.len() * 2 > RESOLUTION_STATES
    {
        return None;
    }
    let mut advanced = Vec::new();
    for state in states {
        if segment.is_empty() || segment == "." {
            advanced.push(state);
            continue;
        }
        if segment == ".." {
            let mut state = state;
            state.pop();
            advanced.push(state);
            continue;
        }
        if trimmed.is_empty() {
            let mut resolved = state.clone();
            if segment.starts_with("..") {
                resolved.pop();
            }
            advanced.push(resolved);
            let mut literal = state;
            literal.push(segment.into());
            advanced.push(literal);
            continue;
        }
        let mut state = state;
        state.push(segment.into());
        advanced.push(state);
    }
    Some(advanced)
}

fn advance_posix(state: &mut Vec<String>, segment: &str) {
    if segment.is_empty() || segment == "." {
        return;
    }
    if segment == ".." {
        state.pop();
        return;
    }
    state.push(segment.into());
}

fn posix_destination(root: &Destination, stored: &str) -> Destination {
    let (mut segments, anchor) = if stored.starts_with('/') {
        (Vec::new(), VolumeAnchor::Posix)
    } else {
        (root.segments.clone(), root.anchor.clone())
    };
    for segment in stored.split('/') {
        advance_posix(&mut segments, segment);
    }
    Destination::decided(anchor, segments)
}

fn windows_destinations(root: &Destination, stored: &str) -> Vec<Destination> {
    let (prefix, text) = windows_prefix(stored);
    if let Prefix::DriveRelative(letter) = prefix {
        if root.anchor == VolumeAnchor::Disk(letter) || root.anchor == VolumeAnchor::Volume {
            return vec![Destination::undecidable()];
        }
        return Vec::new();
    }
    if matches!(prefix, Prefix::Device | Prefix::Malformed) {
        return vec![Destination::undecidable()];
    }
    let anchor = match &prefix {
        Prefix::Join | Prefix::Rooted => root.anchor.clone(),
        Prefix::Disk(letter) => VolumeAnchor::Disk(*letter),
        Prefix::Unc(host, share) => VolumeAnchor::Unc(host.clone(), share.clone()),
        Prefix::DriveRelative(_) | Prefix::Device | Prefix::Malformed => {
            unreachable!()
        }
    };
    if anchors_disjoint(&anchor, &root.anchor) {
        return Vec::new();
    }
    let mut states = if matches!(prefix, Prefix::Join) {
        vec![root.segments.clone()]
    } else {
        vec![Vec::new()]
    };
    for segment in text.split(['/', '\\']) {
        let Some(advanced) = advance_windows(states, segment) else {
            return vec![Destination::undecidable()];
        };
        states = advanced;
    }
    states
        .into_iter()
        .map(|segments| Destination::decided(anchor.clone(), segments))
        .collect()
}

fn windows_root(text: &str) -> Destination {
    let (prefix, rest) = windows_prefix(text);
    let mut segments: Vec<String> = Vec::new();
    for segment in rest.split(['/', '\\']) {
        if segment.is_empty() || segment == "." {
            continue;
        }
        if segment == ".." {
            segments.pop();
            continue;
        }
        segments.push(segment.into());
    }
    let anchor = match prefix {
        Prefix::Disk(letter) => VolumeAnchor::Disk(letter),
        Prefix::Unc(host, share) => VolumeAnchor::Unc(host, share),
        _ => VolumeAnchor::Volume,
    };
    Destination::decided(anchor, segments)
}

fn posix_root(text: &str) -> Destination {
    let mut segments: Vec<String> = Vec::new();
    for segment in text.split('/') {
        advance_posix(&mut segments, segment);
    }
    Destination::decided(VolumeAnchor::Posix, segments)
}

fn real_root_forms(output_root: &Path) -> Vec<PathBuf> {
    let absolute = std::env::current_dir()
        .map(|cwd| cwd.join(output_root))
        .unwrap_or_else(|_| output_root.to_path_buf());
    let mut missing: Vec<std::ffi::OsString> = Vec::new();
    let mut existing = absolute.as_path();
    loop {
        match existing.canonicalize() {
            Ok(canonical) => {
                let mut form = canonical;
                for component in missing.iter().rev() {
                    form.push(component);
                }
                let mut forms = vec![absolute];
                if form != forms[0] {
                    forms.push(form);
                }
                return forms;
            }
            Err(_) => {
                let Some(parent) = existing.parent() else {
                    return vec![absolute];
                };
                match existing.file_name() {
                    Some(name) => missing.push(name.to_os_string()),
                    None => return vec![absolute],
                }
                existing = parent;
            }
        }
    }
}

pub(super) fn output_root_destinations(output_root: &Path) -> OutputRoot {
    #[cfg(feature = "testing")]
    testing::resolution(output_root);
    let mut posix = Vec::new();
    let mut windows = Vec::new();
    for form in real_root_forms(output_root) {
        let text = form.to_string_lossy().into_owned();
        for destination in [posix_root(&text), windows_root(&text)] {
            let targets = if destination.anchor == VolumeAnchor::Posix {
                &mut posix
            } else {
                &mut windows
            };
            if !targets.contains(&destination) {
                targets.push(destination);
            }
        }
    }
    OutputRoot { posix, windows }
}

fn anchors_disjoint(one: &VolumeAnchor, other: &VolumeAnchor) -> bool {
    match (one, other) {
        (VolumeAnchor::Posix, anchor) | (anchor, VolumeAnchor::Posix) => {
            *anchor != VolumeAnchor::Posix
        }
        (VolumeAnchor::Disk(a), VolumeAnchor::Disk(b)) => a != b,
        (VolumeAnchor::Unc(host_a, share_a), VolumeAnchor::Unc(host_b, share_b)) => {
            host_a != host_b || share_a != share_b
        }
        _ => false,
    }
}

fn branch_overlaps_candidate(branch: &Destination, root: &Destination, candidate: &str) -> bool {
    if branch.undecidable {
        return true;
    }
    if anchors_disjoint(&branch.anchor, &root.anchor) {
        return false;
    }
    let unc = |anchor: &VolumeAnchor| matches!(anchor, VolumeAnchor::Unc(_, _));
    if unc(&branch.anchor) != unc(&root.anchor) {
        return true;
    }
    let length = branch.segments.len().min(root.segments.len() + 1);
    for position in 0..length {
        let root_component = if position < root.segments.len() {
            root.segments[position].as_str()
        } else {
            candidate
        };
        if !components_share(&branch.segments[position], root_component) {
            return false;
        }
    }
    true
}

pub(super) fn shares_output_directory(root: &OutputRoot, stored: &str, candidate: &str) -> bool {
    for form in &root.posix {
        let branch = posix_destination(form, stored);
        if branch_overlaps_candidate(&branch, form, candidate) {
            return true;
        }
    }
    for form in &root.windows {
        for branch in windows_destinations(form, stored) {
            if branch_overlaps_candidate(&branch, form, candidate) {
                return true;
            }
        }
    }
    false
}

fn create_session(
    connection: &Connection,
    output_root: Option<&OutputRoot>,
    session: &str,
    config: &SessionConfig,
    leader: Option<&str>,
    origin: SessionOrigin,
) -> Result<bool> {
    dim_agent_runtime::check_new_session_id(session)?;
    if reject_conflicting_id(connection, output_root, session)? {
        return Ok(true);
    }
    let config = serde_json::to_string(config).map_err(error)?;
    connection
        .execute(
            "INSERT INTO agent_sessions (session_id, config, created_at_ms, leader_session_id, origin) \
             VALUES (?1, ?2, ?3, ?4, ?5)",
            params![
                session,
                config,
                sql_sequence(dim_agent_runtime::core::unix_millis())?,
                leader,
                origin.as_str()
            ],
        )
        .map_err(error)?;
    let info = BranchRecord {
        id: ROOT_BRANCH_ID.into(),
        parent: None,
        branch_point: None,
        create_anchor: None,
        title: None,
    };
    insert_branch(connection, session, &info)?;
    super::catalog::create(connection, session)?;
    Ok(false)
}
pub(super) fn origin_from_stored(text: &str) -> Result<SessionOrigin> {
    SessionOrigin::from_stored(text)
        .ok_or_else(|| error(format!("Session origin {text:?} is not a stored origin")))
}
pub(super) fn stored_origin(row: &rusqlite::Row<'_>, index: usize) -> Result<SessionOrigin> {
    origin_from_stored(&row.get::<_, String>(index).map_err(error)?)
}
fn insert_branch(connection: &Connection, session: &str, info: &BranchRecord) -> Result<()> {
    connection
        .prepare_cached("INSERT INTO timeline_branches VALUES (?1, ?2, ?3, 0)")
        .map_err(error)?
        .execute(params![
            session,
            info.id,
            serde_json::to_string(info).map_err(error)?
        ])
        .map_err(error)?;
    super::members::branch(connection, session, &info.id)?;
    super::text::seed_watermark(connection, session, &info.id)?;
    Ok(())
}
fn writer_operation<T>(operation: impl FnOnce() -> Result<T>) -> Result<T> {
    catch_unwind(AssertUnwindSafe(operation)).unwrap_or_else(|panic| {
        Err(error(format!(
            "Timeline writer operation panicked: {}",
            panic_message(panic)
        )))
    })
}
fn transaction<'a>(
    connection: &mut Connection,
    path: &std::path::Path,
    mut sessions: impl Iterator<Item = (&'a [&'a TimelineBatch], &'a Prepared, &'a str)>,
) -> Result<()> {
    writer_operation(|| {
        let tx = connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|failure| {
                tracing::error!(db_path = %path.display(), adapter = "rust", phase = "BEGIN", pid = std::process::id(), sqlite_code = ?failure.sqlite_error_code(), %failure, "storage.transaction");
                error(failure)
            })?;
        let written: Result<()> = sessions.try_for_each(|(batches, prepared, default)| {
            let session = &batches[0].key.session_id;
            for row in &prepared.content {
                codec::insert_content(&tx, session, &row.hash, row.kind, &row.body, true)?;
            }
            let mut outputs = BTreeMap::new();
            let mut non_output_branches = BTreeSet::new();
            let mut written_seqs: BTreeMap<String, u64> = BTreeMap::new();
            batches
                .iter()
                .zip(&prepared.lists)
                .try_for_each(|(batch, lists)| {
                    *written_seqs.entry(batch.key.branch_id.clone()).or_default() +=
                        batch.events.len() as u64;
                    write_batch(
                        &tx,
                        batch,
                        lists,
                        default,
                        &mut outputs,
                        &mut non_output_branches,
                    )
                })?;
            for (branch, output) in &mut outputs {
                flush_output(&tx, session, branch, output)?;
            }
            for branch in non_output_branches {
                let budget = super::text::CATCH_UP_LIMIT
                    .max(written_seqs.get(&branch).copied().unwrap_or(0));
                super::text::catch_up_branch(&tx, session, &branch, budget)?;
            }
            Ok(())
        });
        match written {
        Ok(()) => tx.commit().map_err(|failure| {
            tracing::error!(db_path = %path.display(), adapter = "rust", phase = "COMMIT", pid = std::process::id(), sqlite_code = ?failure.sqlite_error_code(), %failure, "storage.transaction");
            error(failure)
        }),
        Err(failure) => {
            tracing::error!(db_path = %path.display(), adapter = "rust", phase = "callback", pid = std::process::id(), %failure, "storage.transaction");
            if let Err(rollback) = tx.rollback() {
                tracing::error!(db_path = %path.display(), adapter = "rust", phase = "ROLLBACK", pid = std::process::id(), sqlite_code = ?rollback.sqlite_error_code(), %rollback, "storage.transaction");
                return Err(failure.with_cleanup(error(rollback)));
            }
            Err(failure)
        }
    }
    })
}

#[derive(Serialize, Deserialize)]
#[serde(tag = "encoding", rename_all = "lowercase", deny_unknown_fields)]
pub(super) enum Row {
    Event {
        record: Box<WireEvent>,
    },
    Output {
        turn_id: String,
        request_id: String,
        started_at: u64,
        records: Vec<WireEvent>,
    },
}
impl Row {
    pub(super) fn wires_mut(&mut self) -> &mut [WireEvent] {
        match self {
            Row::Event { record } => std::slice::from_mut(record),
            Row::Output { records, .. } => records,
        }
    }
    pub(super) fn wires(&self) -> &[WireEvent] {
        match self {
            Row::Event { record } => std::slice::from_ref(record),
            Row::Output { records, .. } => records,
        }
    }
}
pub(super) fn output_row(kind: &str) -> bool {
    matches!(kind, "step/text" | "step/thinking")
}
fn head(connection: &Connection, key: &TimelineKey) -> Result<u64> {
    connection
        .prepare_cached(
            "SELECT sequence FROM timeline_branches WHERE session_id = ?1 AND branch_id = ?2",
        )
        .map_err(error)?
        .query_row(params![key.session_id, key.branch_id], |row| {
            read_sequence(row, 0)
        })
        .map_err(error)
}
pub(super) fn read_sequence(row: &rusqlite::Row<'_>, index: usize) -> rusqlite::Result<u64> {
    let value: i64 = row.get(index)?;
    u64::try_from(value).map_err(|_| rusqlite::Error::IntegralValueOutOfRange(index, value))
}
pub(super) fn sql_sequence(value: u64) -> Result<i64> {
    i64::try_from(value).map_err(error)
}
fn sequence_value(value: i64) -> Result<u64> {
    u64::try_from(value).map_err(|_| error("invalid Timeline sequence"))
}
#[derive(Clone, Copy, PartialEq, Eq)]
enum OutputDirty {
    Clean,
    Insert,
    Update,
}

struct OutputRow {
    sequence: u64,
    last_sequence: u64,
    batch_end: u64,
    kind: String,
    flags: (bool, bool),
    bytes: usize,
    dirty: OutputDirty,
    row: Row,
}

#[expect(
    clippy::too_many_arguments,
    reason = "single shared v62 timeline_events row writer"
)]
pub(super) fn insert_timeline_event_row(
    connection: &Connection,
    session: &str,
    branch: &str,
    sequence: u64,
    last_sequence: u64,
    batch_end: u64,
    kind: &str,
    body: &str,
    flags: (bool, bool),
    cols: &super::compact::EventColumns,
) -> Result<()> {
    connection
        .prepare_cached(
            "INSERT INTO timeline_events (\
                session_id, branch_id, sequence, last_sequence, batch_end, kind, body, \
                uuid_id, event_id, context_render, context_state, \
                request_id, turn_id, input_id, submission_id, \
                scope_kind, scope_timeline, scope_id, scope_status, \
                epoch, source_branch, source_sequence, \
                branch_interrupt, has_user\
             ) VALUES (\
                ?1, ?2, ?3, ?4, ?5, ?6, ?7, \
                ?8, ?9, ?10, ?11, \
                ?12, ?13, ?14, ?15, \
                ?16, ?17, ?18, ?19, \
                ?20, ?21, ?22, \
                ?23, ?24\
             )",
        )
        .map_err(error)?
        .execute(params![
            session,
            branch,
            sql_sequence(sequence)?,
            sql_sequence(last_sequence)?,
            sql_sequence(batch_end.max(last_sequence))?,
            kind,
            body,
            cols.uuid_id,
            cols.event_id,
            i64::from(flags.0),
            i64::from(flags.1),
            cols.request_id,
            cols.turn_id,
            cols.input_id,
            cols.submission_id,
            cols.scope_kind,
            cols.scope_timeline,
            cols.scope_id,
            cols.scope_status,
            cols.epoch,
            cols.source_branch,
            cols.source_sequence,
            cols.branch_interrupt,
            cols.has_user,
        ])
        .map_err(error)?;
    Ok(())
}

pub fn insert_imported_event(
    connection: &Connection,
    session: &str,
    branch: &str,
    record: &StoredEvent,
) -> Result<()> {
    let event = &record.event;
    let sequence = event.sequence;
    let batch_end = record.batch_end.max(sequence);
    let mut value = serde_json::to_value(event.as_ref()).map_err(error)?;
    let row = match &event.kind {
        EventKind::Text(data) | EventKind::Thinking(data) => {
            let fields = value["data"]
                .as_object_mut()
                .ok_or_else(|| error("output data is missing in imported event"))?;
            fields.remove("turn_id");
            fields.remove("request_id");
            Row::Output {
                turn_id: data.turn_id.clone(),
                request_id: data.request_id.clone(),
                started_at: event.create_at,
                records: vec![WireEvent::plain(value, batch_end)],
            }
        }
        _ => Row::Event {
            record: Box::new(WireEvent::plain(value, batch_end)),
        },
    };
    let kind = event.kind.key();
    let cols = super::compact::EventColumns::from_row(kind, &row)?;
    let body = serde_json::to_string(&row).map_err(error)?;
    insert_timeline_event_row(
        connection,
        session,
        branch,
        sequence,
        sequence,
        batch_end,
        kind,
        &body,
        event.context_flags(),
        &cols,
    )
}

fn json_len<T: Serialize>(value: &T) -> Result<usize> {
    struct Counter(usize);
    impl std::io::Write for Counter {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0 += buf.len();
            Ok(buf.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let mut counter = Counter(0);
    serde_json::to_writer(&mut counter, value).map_err(error)?;
    Ok(counter.0)
}

fn flush_output(
    connection: &Connection,
    session: &str,
    branch: &str,
    output: &mut OutputRow,
) -> Result<()> {
    match output.dirty {
        OutputDirty::Clean => return Ok(()),
        OutputDirty::Insert => {
            let body = serde_json::to_string(&output.row).map_err(error)?;
            debug_assert_eq!(body.len(), output.bytes);
            let cols = super::compact::EventColumns::from_row(&output.kind, &output.row)?;
            insert_timeline_event_row(
                connection,
                session,
                branch,
                output.sequence,
                output.last_sequence,
                output.batch_end,
                &output.kind,
                &body,
                output.flags,
                &cols,
            )?;
        }
        OutputDirty::Update => {
            let body = serde_json::to_string(&output.row).map_err(error)?;
            debug_assert_eq!(body.len(), output.bytes);
            connection
                .prepare_cached(
                    "UPDATE timeline_events SET last_sequence = ?3, batch_end = ?4, body = ?5 WHERE session_id = ?1 AND branch_id = ?2 AND sequence = ?6",
                )
                .map_err(error)?
                .execute(params![
                    session,
                    branch,
                    sql_sequence(output.last_sequence)?,
                    sql_sequence(output.batch_end.max(output.last_sequence))?,
                    body,
                    sql_sequence(output.sequence)?,
                ])
                .map_err(error)?;
        }
    }
    output.dirty = OutputDirty::Clean;
    Ok(())
}

fn write_batch(
    connection: &Connection,
    batch: &TimelineBatch,
    lists: &[Vec<Option<ListReferences>>],
    default: &str,
    outputs: &mut BTreeMap<String, OutputRow>,
    non_output_branches: &mut BTreeSet<String>,
) -> Result<()> {
    #[cfg(test)]
    if let Some(fault) = batch.fault {
        fault("write");
    }
    let mut sequence = head(connection, &batch.key)?;
    for (record, lists) in batch.events.iter().zip(lists) {
        if record.event.sequence != sequence + 1 {
            return Err(error("Timeline sequence is not contiguous"));
        }
        sequence += 1;
        let mut wire = codec::encode(record, lists.iter().cloned())?;
        let kind = record.event.kind.key();
        if !output_row(kind) {
            non_output_branches.insert(batch.key.branch_id.clone());
        }
        wire.externalize_arrays(connection, &batch.key.session_id)?;
        wire.externalize_response_output(connection, &batch.key.session_id)?;
        match &record.event.kind {
            EventKind::Text(data) | EventKind::Thinking(data) => {
                if !outputs.contains_key(&batch.key.branch_id) {
                    let previous: Option<(u64, u64, u64, String, String, i64, i64)> = connection
                        .prepare_cached("SELECT sequence, last_sequence, batch_end, kind, body, context_render, context_state FROM timeline_events WHERE session_id = ?1 AND branch_id = ?2 ORDER BY sequence DESC LIMIT 1")
                        .map_err(error)?
                        .query_row(params![batch.key.session_id, batch.key.branch_id], |row| {
                            Ok((
                                read_sequence(row, 0)?,
                                read_sequence(row, 1)?,
                                read_sequence(row, 2)?,
                                row.get(3)?,
                                row.get(4)?,
                                row.get(5)?,
                                row.get(6)?,
                            ))
                        })
                        .optional()
                        .map_err(error)?;
                    if let Some((
                        sequence,
                        last_sequence,
                        batch_end,
                        previous_kind,
                        body,
                        render,
                        state,
                    )) = previous
                        && previous_kind == kind
                        && body.len() < 4096
                    {
                        let row: Row = serde_json::from_str(&body).map_err(error)?;
                        let bytes = json_len(&row)?;
                        outputs.insert(
                            batch.key.branch_id.clone(),
                            OutputRow {
                                sequence,
                                last_sequence,
                                batch_end,
                                kind: previous_kind,
                                flags: (render != 0, state != 0),
                                bytes,
                                dirty: OutputDirty::Clean,
                                row,
                            },
                        );
                    }
                }
                let merge_sequence = outputs.get(&batch.key.branch_id).and_then(|previous| {
                    let Row::Output {
                        turn_id,
                        request_id,
                        started_at,
                        ..
                    } = &previous.row
                    else {
                        return None;
                    };
                    (previous.kind == kind
                        && previous.bytes < 4096
                        && *turn_id == data.turn_id
                        && *request_id == data.request_id
                        && record.event.create_at.saturating_sub(*started_at) < 1000)
                        .then_some(previous.sequence)
                });
                let physical = merge_sequence.unwrap_or(sequence);
                let output_data = wire.event["data"]
                    .as_object_mut()
                    .ok_or_else(|| error("output data is missing in event encoding"))?;
                output_data.remove("turn_id");
                output_data.remove("request_id");
                super::identities::insert(
                    connection,
                    &batch.key.session_id,
                    &batch.key.branch_id,
                    physical,
                    &record.event.id,
                    sequence,
                )?;
                if merge_sequence.is_some() {
                    let previous = outputs
                        .get_mut(&batch.key.branch_id)
                        .expect("merge target exists");
                    let added = 1 + json_len(&wire)?;
                    let Row::Output { records, .. } = &mut previous.row else {
                        unreachable!("output cache holds output rows")
                    };
                    records.push(wire);
                    previous.last_sequence = sequence;
                    previous.batch_end = previous.batch_end.max(record.batch_end.max(sequence));
                    previous.bytes += added;
                    if previous.dirty == OutputDirty::Clean {
                        previous.dirty = OutputDirty::Update;
                    }
                    continue;
                }
                if let Some(mut previous) = outputs.remove(&batch.key.branch_id) {
                    flush_output(
                        connection,
                        &batch.key.session_id,
                        &batch.key.branch_id,
                        &mut previous,
                    )?;
                }
                let row = Row::Output {
                    turn_id: data.turn_id.clone(),
                    request_id: data.request_id.clone(),
                    started_at: record.event.create_at,
                    records: vec![wire],
                };
                let bytes = json_len(&row)?;
                outputs.insert(
                    batch.key.branch_id.clone(),
                    OutputRow {
                        sequence,
                        last_sequence: sequence,
                        batch_end: record.batch_end.max(sequence),
                        kind: kind.into(),
                        flags: record.event.context_flags(),
                        bytes,
                        dirty: OutputDirty::Insert,
                        row,
                    },
                );
            }
            _ => {
                if let Some(mut previous) = outputs.remove(&batch.key.branch_id) {
                    flush_output(
                        connection,
                        &batch.key.session_id,
                        &batch.key.branch_id,
                        &mut previous,
                    )?;
                }
                insert_event(
                    connection,
                    &batch.key,
                    sequence,
                    kind,
                    record.event.context_flags(),
                    &Row::Event {
                        record: Box::new(wire),
                    },
                )?;
            }
        }
        super::members::event(
            connection,
            &batch.key.session_id,
            &batch.key.branch_id,
            &record.event,
        )?;
        if let EventKind::BranchCreate(data) = &record.event.kind {
            let info = BranchRecord {
                id: data.branch.clone(),
                parent: Some(batch.key.branch_id.clone()),
                branch_point: Some(match data.at {
                    BranchCreateAt::Sequence { sequence } => sequence,
                    BranchCreateAt::Create {} => sequence,
                }),
                create_anchor: Some(sequence),
                title: Some(dim_agent_types::branch_title(
                    data.title.as_deref(),
                    &data.prompt,
                )),
            };
            insert_branch(connection, &batch.key.session_id, &info)?;
        }
        if let EventKind::BranchDefault(data) = &record.event.kind {
            if let Some(output) = outputs.get_mut(&data.branch) {
                flush_output(connection, &batch.key.session_id, &data.branch, output)?;
            }
            super::catalog::refresh_activity(connection, &batch.key.session_id, &data.branch)?;
        }
    }
    connection
        .prepare_cached(
            "UPDATE timeline_branches SET sequence = ?3 WHERE session_id = ?1 AND branch_id = ?2",
        )
        .map_err(error)?
        .execute(params![
            batch.key.session_id,
            batch.key.branch_id,
            sql_sequence(sequence)?
        ])
        .map_err(error)?;
    if batch.key.branch_id == default
        && let Some(last) = batch
            .events
            .iter()
            .rev()
            .find(|record| super::catalog::activity(&record.event.kind))
    {
        connection
            .execute(
                "UPDATE session_catalog SET updated_at_ms=?2 WHERE session_id=?1",
                params![batch.key.session_id, sql_sequence(last.event.create_at)?],
            )
            .map_err(error)?;
    }
    if batch.key.branch_id == ROOT_BRANCH_ID
        && batch.events.first().is_some_and(|record| record.event.sequence <= 256)
        && batch.events.iter().any(|record| {
            matches!(&record.event.kind, EventKind::InputMessage(input) if input.user.is_some())
        })
    {
        if let Some(output) = outputs.get_mut(ROOT_BRANCH_ID) {
            flush_output(connection, &batch.key.session_id, ROOT_BRANCH_ID, output)?;
        }
        super::catalog::refresh_preview(connection, &batch.key.session_id)?;
    }
    Ok(())
}
fn insert_event(
    connection: &Connection,
    key: &TimelineKey,
    sequence: u64,
    kind: &str,
    flags: (bool, bool),
    row: &Row,
) -> Result<usize> {
    let body = serde_json::to_string(row).map_err(error)?;
    let batch_end = match row {
        Row::Event { record } => record.batch_end.max(sequence),
        Row::Output { .. } => sequence,
    };
    let cols = super::compact::EventColumns::from_row(kind, row)?;
    insert_timeline_event_row(
        connection,
        &key.session_id,
        &key.branch_id,
        sequence,
        sequence,
        batch_end,
        kind,
        &body,
        flags,
        &cols,
    )?;
    Ok(body.len())
}
struct Fetched {
    first: u64,
    last: u64,
    kind: String,
    wires: VecDeque<WireEvent>,
    records: Vec<StoredEvent>,
}
impl Fetched {
    fn parse(first: u64, last: u64, kind: String, body: &str) -> Result<Self> {
        let row: Row = serde_json::from_str(body).map_err(error)?;
        let wires = match row {
            Row::Event { record } => VecDeque::from([*record]),
            Row::Output {
                turn_id,
                request_id,
                records,
                ..
            } => {
                if !output_row(&kind) {
                    return Err(error("output row has invalid event kind"));
                }
                records
                    .into_iter()
                    .map(|mut wire| {
                        let data = wire.event["data"]
                            .as_object_mut()
                            .ok_or_else(|| error("output data is missing"))?;
                        data.insert("turn_id".into(), turn_id.clone().into());
                        data.insert("request_id".into(), request_id.clone().into());
                        Ok(wire)
                    })
                    .collect::<Result<_>>()?
            }
        };
        Ok(Self {
            first,
            last,
            kind,
            wires,
            records: vec![],
        })
    }
}
struct Rows {
    fetched: VecDeque<Fetched>,
    decoded: Vec<Fetched>,
}
impl Rows {
    fn fetch(
        connection: &Connection,
        key: &TimelineKey,
        range: &RangeInclusive<u64>,
    ) -> Result<Self> {
        let mut query = connection.prepare_cached("SELECT sequence, last_sequence, kind, body FROM timeline_events WHERE session_id = ?1 AND branch_id = ?2 AND sequence >= coalesce((SELECT max(sequence) FROM timeline_events WHERE session_id = ?1 AND branch_id = ?2 AND sequence <= ?3), ?3) AND sequence <= ?4 AND last_sequence >= ?3 ORDER BY sequence").map_err(error)?;
        let rows = query
            .query_map(
                params![
                    key.session_id,
                    key.branch_id,
                    sql_sequence(*range.start())?,
                    sql_sequence(*range.end())?
                ],
                |row| {
                    Ok((
                        read_sequence(row, 0)?,
                        read_sequence(row, 1)?,
                        row.get::<_, String>(2)?,
                        row.get::<_, String>(3)?,
                    ))
                },
            )
            .map_err(error)?;
        let fetched = rows
            .map(|row| {
                let (first, last, kind, body) = row.map_err(error)?;
                Fetched::parse(first, last, kind, &body)
            })
            .collect::<Result<_>>()?;
        Ok(Self {
            fetched,
            decoded: vec![],
        })
    }
    fn advance(
        &mut self,
        connection: &Connection,
        session: &str,
        reader: &mut Reader,
    ) -> Result<bool> {
        while let Some(row) = self.fetched.front_mut() {
            while let Some(wire) = row.wires.pop_front() {
                match reader.decode(connection, session, wire)? {
                    Ok(record) => row.records.push(record),
                    Err(wire) => {
                        row.wires.push_front(wire);
                        return Ok(false);
                    }
                }
            }
            let row = self.fetched.pop_front().expect("row is being decoded");
            if row.records.is_empty()
                || row
                    .records
                    .iter()
                    .any(|record| record.event.kind.key() != row.kind)
            {
                return Err(error("stored event kind does not match row"));
            }
            self.decoded.push(row);
        }
        Ok(true)
    }
    fn records(&mut self, range: &RangeInclusive<u64>, boundary: bool) -> Result<Vec<StoredEvent>> {
        let mut records = vec![];
        for row in std::mem::take(&mut self.decoded) {
            if row.records.first().unwrap().event.sequence != row.first
                || row.records.last().unwrap().event.sequence != row.last
                || row
                    .records
                    .windows(2)
                    .any(|pair| pair[0].event.sequence + 1 != pair[1].event.sequence)
            {
                return Err(error("stored output sequence range is invalid"));
            }
            records.extend(
                row.records
                    .into_iter()
                    .filter(|record| range.contains(&record.event.sequence)),
            );
        }
        if boundary
            && records
                .last()
                .is_some_and(|record| record.batch_end > *range.end())
        {
            return Err(AgentError::InvalidInput(format!(
                "sequence {} is inside an atomic batch",
                range.end()
            )));
        }
        if boundary && *range.start() > 0 && records.len() as u64 != range.end() - range.start() + 1
        {
            return Err(error("Timeline read contains a sequence gap"));
        }
        Ok(records)
    }
}
async fn holds<S: Send + 'static>(
    db: &Arc<SqliteStorage>,
    reader: &mut Reader,
    state: S,
    step: impl Fn(&Connection, &mut Reader, &mut S) -> Result<bool> + Send + Sync + 'static,
) -> Result<S> {
    let step = Arc::new(step);
    let mut state = state;
    loop {
        let (step, mut owned) = (step.clone(), std::mem::take(reader));
        let (result, owned, returned) = db
            .run_read(move |connection| {
                owned.begin_hold();
                let result = step(connection, &mut owned, &mut state);
                Ok((result, owned, state))
            })
            .await?;
        *reader = owned;
        state = returned;
        if result? {
            return Ok(state);
        }
    }
}
pub(super) async fn read_range(
    db: &Arc<SqliteStorage>,
    reader: &mut Reader,
    key: &TimelineKey,
    range: RangeInclusive<u64>,
    boundary: bool,
) -> Result<Vec<StoredEvent>> {
    if range.is_empty() {
        return Ok(vec![]);
    }
    let (key, fetch) = (key.clone(), range.clone());
    let rows = holds(
        db,
        reader,
        None,
        move |connection, reader, rows: &mut Option<Rows>| {
            let rows = match rows {
                Some(rows) => rows,
                None => rows.insert(Rows::fetch(connection, &key, &fetch)?),
            };
            rows.advance(connection, &key.session_id, reader)
        },
    )
    .await?;
    rows.expect("a finished read fetched its rows")
        .records(&range, boundary)
}

impl SqliteTimelineStore {
    pub async fn fork_session(
        &self,
        source: &str,
        fork: &str,
        at: u64,
        config: &str,
    ) -> Result<()> {
        let (references, arrays) = fork_references(&self.db, source, at).await?;
        let content: Vec<String> = content_closure(&self.db, source, references)
            .await?
            .into_keys()
            .collect();
        let (source, fork, config) = (source.to_owned(), fork.to_owned(), config.to_owned());
        let reset = fork.clone();
        let output_root = self.db.output_root.clone();
        let copied = self
            .db
            .run_copy(move |connection| {
                copy_fork(
                    connection,
                    &output_root,
                    &source,
                    &fork,
                    at,
                    &content,
                    &arrays,
                    &config,
                )
            })
            .await;
        if copied.is_ok() {
            self.db
                .defaults
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .insert(reset, ROOT_BRANCH_ID.into());
        }
        copied
    }

    pub async fn session_config_text(&self, session_id: &str) -> Result<Option<String>> {
        let session = session_id.to_owned();
        self.db
            .run_read(move |connection| {
                connection
                    .query_row(
                        "SELECT config FROM agent_sessions WHERE session_id=?1",
                        [&session],
                        |row| row.get(0),
                    )
                    .optional()
                    .map_err(error)
            })
            .await
    }

    async fn delete_session_rows(&self, session_id: &str) -> Result<()> {
        let session = session_id.to_owned();
        let released = self
            .db
            .run_copy(move |connection| drop_session(connection, &session))
            .await?;
        self.forget(session_id);
        self.admission
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .failures
            .remove(session_id);
        if released > 0 {
            self.sweep_files.notify_one();
        }
        Ok(())
    }
}

const COPY_EVENTS: u64 = 256;
const COPY_SNAPSHOTS: u64 = 256;
const COPY_CONTENT: usize = 1024;

fn chunk<T>(connection: &mut Connection, step: impl FnOnce(&Connection) -> Result<T>) -> Result<T> {
    chunk_with_yield(connection, true, step)
}

fn chunk_with_yield<T>(
    connection: &mut Connection,
    yield_after: bool,
    step: impl FnOnce(&Connection) -> Result<T>,
) -> Result<T> {
    let tx = connection
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .map_err(error)?;
    let value = step(&tx)?;
    tx.commit().map_err(error)?;
    if yield_after {
        std::thread::sleep(Duration::from_millis(2));
    }
    Ok(value)
}

fn admission_chunk<T>(
    connection: &mut Connection,
    output_root: &Path,
    resolved: &mut Option<OutputRoot>,
    mut step: impl FnMut(&Connection, Option<&OutputRoot>) -> Result<(T, bool)>,
) -> Result<T> {
    loop {
        let tx = connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(error)?;
        let (value, needs) = step(&tx, resolved.as_ref())?;
        if !needs {
            tx.commit().map_err(error)?;
            std::thread::sleep(Duration::from_millis(2));
            return Ok(value);
        }
        if resolved.is_some() {
            return Err(error(
                "the admission needed the output root after it was resolved",
            ));
        }
        tx.rollback().map_err(error)?;
        *resolved = Some(output_root_destinations(output_root));
    }
}

#[expect(
    clippy::too_many_arguments,
    reason = "one parameter per piece of the copy"
)]
fn copy_fork(
    connection: &mut Connection,
    output_root: &Path,
    source: &str,
    fork: &str,
    at: u64,
    content: &[String],
    arrays: &BTreeMap<String, u64>,
    config: &str,
) -> Result<()> {
    let committed = Cell::new(false);
    let copied = copy_fork_rows(
        connection,
        output_root,
        source,
        fork,
        at,
        content,
        arrays,
        config,
        &committed,
    );
    if copied.is_err() && committed.get() {
        match drop_fork_rows(connection, fork) {
            Ok(true) => {}
            Ok(false) => {
                tracing::error!(
                    session_id = fork,
                    "Incomplete fork rows were kept: a Session of that id was committed during the copy"
                )
            }
            Err(cleanup) => {
                tracing::error!(session_id = fork, error = %cleanup, "Incomplete fork rows were kept")
            }
        }
    }
    copied
}

fn reject_conflicting_id(
    connection: &Connection,
    output_root: Option<&OutputRoot>,
    candidate: &str,
) -> Result<bool> {
    let conflicts = case_conflicts(connection, candidate)?;
    if conflicts.iter().any(|stored| stored == candidate) {
        return Err(error(format!("Session id {candidate} already exists")));
    }
    if !conflicts.is_empty() {
        return Err(AgentError::InvalidInput(format!(
            "Session id {candidate} differs from a stored one only by case"
        )));
    }
    let rows = non_ascii_word_conflicts(connection)?;
    if rows.is_empty() {
        return Ok(false);
    }
    let Some(root) = output_root else {
        return Ok(true);
    };
    for stored in rows {
        if shares_output_directory(root, &stored, candidate) {
            return Err(AgentError::InvalidInput(format!(
                "Session id {candidate} would share an output directory with stored Session {stored}"
            )));
        }
    }
    Ok(false)
}

#[expect(
    clippy::too_many_arguments,
    reason = "one parameter per piece of the copy plus its commit report"
)]
fn copy_fork_rows(
    connection: &mut Connection,
    output_root: &Path,
    source: &str,
    fork: &str,
    at: u64,
    content: &[String],
    arrays: &BTreeMap<String, u64>,
    config: &str,
    committed: &Cell<bool>,
) -> Result<()> {
    let cut = sql_sequence(at)?;
    connection
        .pragma_update(None, "synchronous", "NORMAL")
        .map_err(error)?;
    let mut resolved = None;
    let mut branches = Vec::new();
    admission_chunk(connection, output_root, &mut resolved, |tx, root| {
        if reject_conflicting_id(tx, root, fork)? {
            return Ok(((), true));
        }
        let (stored, rooted): (bool, bool) = tx
            .prepare(
                "SELECT EXISTS(SELECT 1 FROM agent_sessions WHERE session_id=?1), \
                 EXISTS(SELECT 1 FROM timeline_branches WHERE session_id=?1 AND branch_id=?2)",
            )
            .map_err(error)?
            .query_row(params![source, ROOT_BRANCH_ID], |row| {
                Ok((row.get(0)?, row.get(1)?))
            })
            .map_err(error)?;
        if !rooted {
            return Err(if stored {
                error("fork source has no root branch")
            } else {
                AgentError::Closed(source.to_owned())
            });
        }
        branches = tx
            .prepare("SELECT branch_id, info FROM timeline_branches WHERE session_id=?1")
            .map_err(error)?
            .query_map([source], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
            })
            .map_err(error)?
            .collect::<rusqlite::Result<Vec<_>>>()
            .map_err(error)?;
        for (id, info) in &branches {
            let parsed: BranchRecord = serde_json::from_str(info).map_err(error)?;
            let head = if id == ROOT_BRANCH_ID {
                cut
            } else if parsed.parent.as_deref() == Some(ROOT_BRANCH_ID)
                && parsed.create_anchor.is_some_and(|anchor| anchor <= at)
            {
                0
            } else {
                continue;
            };
            tx.execute(
                "INSERT INTO timeline_branches VALUES (?1, ?2, ?3, ?4)",
                params![fork, id, info, head],
            )
            .map_err(error)?;
            super::members::branch(tx, fork, id)?;
            super::text::seed_watermark(tx, fork, id)?;
        }
        Ok(((), false))
    })?;
    committed.set(true);
    for (array, length) in arrays {
        let array_blob = super::compact::decode_hex32(array)?;
        let mut after = 0;
        while after < *length {
            let end = after.saturating_add(COPY_CONTENT as u64).min(*length);
            chunk(connection, |tx| {
                let copied=tx.execute("INSERT INTO timeline_array_elements(session_id,array_id,element_index,content_ref,array_length) SELECT ?2,array_id,element_index,content_ref,array_length FROM timeline_array_elements WHERE session_id=?1 AND array_id=?3 AND element_index>=?4 AND element_index<?5",params![source,fork,&array_blob[..],sql_sequence(after)?,sql_sequence(end)?]).map_err(error)?;
                if u64::try_from(copied).map_err(error)? != end - after {
                    return Err(error("incomplete array during fork"));
                }
                Ok(())
            })?;
            after = end;
        }
    }
    for hashes in content.chunks(COPY_CONTENT) {
        let hashes = serde_json::to_string(hashes).map_err(error)?;
        chunk(connection, |tx| {
            tx.execute(
                "INSERT INTO timeline_content (session_id, hash, kind, body, refs, encoding) \
                 SELECT ?2, hash, kind, body, refs, encoding FROM timeline_content \
                 WHERE session_id=?1 AND hash IN (SELECT unhex(value) FROM json_each(?3) WHERE unhex(value) IS NOT NULL)",
                params![source, fork, hashes],
            )
            .map_err(error)?;
            Ok(())
        })?;
    }
    let mut after = 0;
    while after < at {
        let end = (after + COPY_EVENTS).min(at);
        chunk(connection, |tx| {
            tx.execute(
                "INSERT INTO timeline_events (\
                    session_id, branch_id, sequence, last_sequence, batch_end, kind, body, \
                    uuid_id, event_id, context_render, context_state, \
                    request_id, turn_id, input_id, submission_id, \
                    scope_kind, scope_timeline, scope_id, scope_status, \
                    epoch, source_branch, source_sequence, \
                    branch_interrupt, has_user\
                 ) \
                 SELECT ?2, branch_id, sequence, last_sequence, batch_end, kind, body, \
                        uuid_id, event_id, context_render, context_state, \
                        request_id, turn_id, input_id, submission_id, \
                        scope_kind, scope_timeline, scope_id, scope_status, \
                        epoch, source_branch, source_sequence, \
                        branch_interrupt, has_user \
                 FROM timeline_events \
                 WHERE session_id=?1 AND branch_id='main' AND sequence>?3 AND sequence<=?4",
                params![source, fork, sql_sequence(after)?, sql_sequence(end)?],
            )
            .map_err(error)?;
            tx.execute(
                "INSERT INTO timeline_output_ids (session_id, uuid_id, event_id, branch_id, physical_sequence, logical_sequence) \
                 SELECT ?2, uuid_id, event_id, branch_id, physical_sequence, logical_sequence FROM timeline_output_ids \
                 WHERE session_id=?1 AND branch_id='main' AND physical_sequence>?3 AND physical_sequence<=?4 AND logical_sequence<=?5",
                params![source, fork, sql_sequence(after)?, sql_sequence(end)?, cut],
            )
            .map_err(error)?;
            let mut statement = tx
                .prepare("SELECT kind,body FROM timeline_events WHERE session_id=?1 AND branch_id='main' AND sequence>?2 AND sequence<=?3 ORDER BY sequence")
                .map_err(error)?;
            let mut rows = statement
                .query(params![fork, sql_sequence(after)?, sql_sequence(end)?])
                .map_err(error)?;
            while let Some(row) = rows.next().map_err(error)? {
                let kind: String = row.get(0).map_err(error)?;
                if !super::members::needs_kind(&kind) {
                    continue;
                }
                let body: String = row.get(1).map_err(error)?;
                super::members::row(tx, fork, ROOT_BRANCH_ID, &kind, &body)?;
            }
            Ok(())
        })?;
        after = end;
    }
    let has_snapshots: bool = connection
        .prepare_cached(
            "SELECT EXISTS(SELECT 1 FROM timeline_snapshots \
             WHERE session_id=?1 AND branch_id='main' AND sequence<=?2)",
        )
        .map_err(error)?
        .query_row(params![source, cut], |row| row.get(0))
        .map_err(error)?;
    if has_snapshots {
        let mut after = 0;
        while after < at {
            let end = (after + COPY_SNAPSHOTS).min(at);
            chunk(connection, |tx| {
                tx.execute(
                    "INSERT INTO timeline_snapshots (session_id, branch_id, sequence, interpreter, uuid_id, event_id, state) \
                     SELECT ?2, branch_id, sequence, interpreter, uuid_id, event_id, state FROM timeline_snapshots \
                     WHERE session_id=?1 AND branch_id='main' AND sequence>?3 AND sequence<=?4",
                    params![source, fork, sql_sequence(after)?, sql_sequence(end)?],
                )
                .map_err(error)?;
                Ok(())
            })?;
            after = end;
        }
    }
    connection
        .pragma_update(None, "synchronous", "FULL")
        .map_err(error)?;
    admission_chunk(connection, output_root, &mut resolved, |tx, root| {
        if reject_conflicting_id(tx, root, fork)? {
            return Ok(((), true));
        }
        tx.execute(
            "INSERT INTO agent_sessions (session_id, config, created_at_ms, origin) \
             VALUES (?1, ?2, ?3, ?4)",
            params![
                fork,
                config,
                sql_sequence(dim_agent_runtime::core::unix_millis())?,
                SessionOrigin::Client.as_str()
            ],
        )
        .map_err(error)?;
        let stored: bool = tx
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM agent_sessions WHERE session_id=?1)",
                [source],
                |row| row.get(0),
            )
            .map_err(error)?;
        if !stored {
            return Err(AgentError::Closed(source.to_owned()));
        }
        let owner: Option<(String, u32)> = tx
            .query_row(
                "SELECT agent_id, protocol_version FROM session_owners WHERE session_id=?1",
                [source],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()
            .map_err(error)?;
        if let Some((agent_id, protocol_version)) = owner {
            tx.execute(
                "INSERT INTO session_owners VALUES (?1, ?2, ?3)",
                params![fork, agent_id, protocol_version],
            )
            .map_err(error)?;
        }
        if at > 0 {
            let forked = StoredEvent {
                event: Arc::new(AgentEvent {
                    id: uuid::Uuid::now_v7().to_string(),
                    sequence: at + 1,
                    create_at: dim_agent_runtime::core::unix_millis(),
                    tags: None,
                    parent_call_id: None,
                    kind: EventKind::SessionForked(SessionForkedData {}),
                }),
                trace: None,
                batch_end: at + 1,
            };
            let key = TimelineKey {
                session_id: fork.to_owned(),
                branch_id: ROOT_BRANCH_ID.into(),
            };
            let wire = codec::encode(&forked, std::iter::empty())?;
            insert_event(
                tx,
                &key,
                at + 1,
                forked.event.kind.key(),
                forked.event.context_flags(),
                &Row::Event {
                    record: Box::new(wire),
                },
            )?;
            tx.execute(
                "UPDATE timeline_branches SET sequence = ?2 WHERE session_id = ?1 AND branch_id = 'main'",
                params![fork, sql_sequence(at + 1)?],
            )
            .map_err(error)?;
        }
        super::catalog::initialize_session_catalog(tx, fork)?;
        files::share(tx, source, fork).map_err(error)?;
        files::share_output(tx, source, fork).map_err(error)?;
        Ok(((), false))
    })
}

fn drop_visible_rows(tx: &Connection, session: &str) -> Result<usize> {
    let released = files::release(tx, session).map_err(error)?;
    tx.execute(
        "UPDATE agent_sessions SET leader_session_id=NULL WHERE leader_session_id=?1
         AND CASE WHEN json_valid(config) THEN json_extract(config, '$.collaborationRole') END IS NOT 'member'",
        [session],
    )
    .map_err(error)?;
    for table in [
        "session_output_owners",
        "session_grants",
        "session_worktrees",
        "session_metadata",
        "session_catalog",
        "session_owners",
        "timeline_branches",
        "agent_sessions",
    ] {
        tx.execute(
            &format!("DELETE FROM {table} WHERE session_id=?1"),
            [session],
        )
        .map_err(error)?;
    }
    Ok(released)
}

fn drop_timeline_rows(
    connection: &mut Connection,
    session: &str,
    owned: impl Fn(&Connection) -> Result<bool>,
) -> Result<Option<()>> {
    for table in [
        "timeline_output_ids",
        "timeline_member_roots",
        "timeline_member_origins",
        "timeline_member_terminals",
        "timeline_member_nodes",
        "timeline_text",
        "timeline_text_watermarks",
        "timeline_snapshots",
        "timeline_events",
        "timeline_content",
        "timeline_array_elements",
    ] {
        let sql = format!(
            "DELETE FROM {table} WHERE rowid IN \
             (SELECT rowid FROM {table} WHERE session_id=?1 LIMIT 256)"
        );
        loop {
            let Some(deleted) = chunk_with_yield(connection, false, |tx| {
                if !owned(tx)? {
                    return Ok(None);
                }
                tx.prepare_cached(&sql)
                    .map_err(error)?
                    .execute([session])
                    .map_err(error)
                    .map(Some)
            })?
            else {
                return Ok(None);
            };
            if deleted == 0 {
                break;
            }
            std::thread::sleep(Duration::from_millis(2));
        }
    }
    Ok(Some(()))
}

fn drop_session(connection: &mut Connection, session: &str) -> Result<usize> {
    connection
        .pragma_update(None, "synchronous", "FULL")
        .map_err(error)?;
    let released = chunk(connection, |tx| drop_visible_rows(tx, session))?;
    connection
        .pragma_update(None, "synchronous", "NORMAL")
        .map_err(error)?;
    drop_timeline_rows(connection, session, |_| Ok(true))?;
    Ok(released)
}

fn drop_fork_rows(connection: &mut Connection, fork: &str) -> Result<bool> {
    let unclaimed = |connection: &Connection, id: &str| -> Result<bool> {
        connection
            .query_row(
                "SELECT NOT EXISTS(SELECT 1 FROM agent_sessions WHERE session_id=?1)",
                [id],
                |row| row.get(0),
            )
            .map_err(error)
    };
    connection
        .pragma_update(None, "synchronous", "FULL")
        .map_err(error)?;
    if !chunk(connection, |tx| {
        if !unclaimed(tx, fork)? {
            return Ok(false);
        }
        drop_visible_rows(tx, fork)?;
        Ok(true)
    })? {
        return Ok(false);
    }
    connection
        .pragma_update(None, "synchronous", "NORMAL")
        .map_err(error)?;
    Ok(drop_timeline_rows(connection, fork, |tx| unclaimed(tx, fork))?.is_some())
}

async fn fork_references(
    db: &Arc<SqliteStorage>,
    source: &str,
    at: u64,
) -> Result<(BTreeMap<String, &'static str>, BTreeMap<String, u64>)> {
    let mut references = BTreeMap::new();
    let mut arrays = BTreeMap::new();
    let mut after = 0;
    loop {
        let (session, start, limit) = (source.to_owned(), after, sql_sequence(at)?);
        let rows = db
            .run_read(move |connection| {
                let mut query = connection
                    .prepare_cached(
                        "SELECT last_sequence, body FROM timeline_events \
                         WHERE session_id=?1 AND branch_id='main' AND sequence>?2 AND sequence<=?3 \
                         ORDER BY sequence LIMIT 256",
                    )
                    .map_err(error)?;
                query
                    .query_map(params![session, sql_sequence(start)?, limit], |row| {
                        Ok((read_sequence(row, 0)?, row.get::<_, String>(1)?))
                    })
                    .map_err(error)?
                    .collect::<rusqlite::Result<Vec<_>>>()
                    .map_err(error)
            })
            .await?;
        let Some((last, _)) = rows.last() else {
            break;
        };
        for (_, body) in &rows {
            if !super::codec::holds_references(body)? {
                continue;
            }
            let row: Row = serde_json::from_str(body).map_err(error)?;
            super::reclaim::collect_row_roots(&row, &mut references, &mut arrays)?;
        }
        after = *last;
    }
    for (id, length) in &arrays {
        let array = super::arrays::Reference {
            id: id.clone(),
            length: *length,
        };
        let session = source.to_owned();
        db.run_read(move |connection| super::arrays::check(connection, &session, &array, true))
            .await?;
        let mut after = 0;
        while after < *length {
            let end = after.saturating_add(COPY_CONTENT as u64).min(*length);
            let (session, id) = (source.to_owned(), id.clone());
            let hashes = db
                .run_read(move |connection| {
                    super::reclaim::array_element_refs_chunk(connection, &session, &id, after, end)
                })
                .await?;
            for hash in hashes {
                super::reclaim::insert_expected(&mut references, hash, "array-element")?;
            }
            after = end;
        }
    }
    Ok((references, arrays))
}

async fn content_closure(
    db: &Arc<SqliteStorage>,
    source: &str,
    roots: BTreeMap<String, &'static str>,
) -> Result<BTreeMap<String, &'static str>> {
    if roots.is_empty() {
        return Ok(roots);
    }
    let source = source.to_owned();
    db.run_read(move |connection| super::reclaim::closure(connection, &source, &roots))
        .await
}

impl TimelineStore for SqliteTimelineStore {
    fn query<'a>(
        &'a self,
        scope: &'a dim_agent_runtime::TimelineReadScope,
        query: &'a dim_agent_runtime::QuerySpec,
        page: Option<&'a dim_agent_runtime::QueryPage>,
    ) -> BoxFuture<'a, Result<dim_agent_runtime::QueryResult>> {
        Box::pin(async move {
            #[cfg(feature = "testing")]
            if let Some((_, failure)) = self
                .query_failure
                .lock()
                .unwrap()
                .take_if(|(through, _)| *through == scope.through)
            {
                return Err(error(failure));
            }
            let scope = scope.clone();
            let query = query.clone();
            let page = page.cloned();
            let cancel = tokio_util::sync::CancellationToken::new();
            let _guard = cancel.clone().drop_guard();
            let operation = cancel.clone();
            #[cfg(feature = "testing")]
            let statistics = self.query_statistics.clone();
            let mut reader = self.reader(RequestBodies::Rebuild);
            let (result, reader) = self
                .db
                .run_read_cancellable(cancel, move |connection| {
                    let result = super::query::execute(
                        connection,
                        &scope,
                        &query,
                        page.as_ref(),
                        &mut reader,
                        &operation,
                        #[cfg(feature = "testing")]
                        &statistics,
                    );
                    Ok((result, reader))
                })
                .await?;
            self.finish(reader);
            result
        })
    }

    fn create_session<'a>(
        &'a self,
        session_id: &'a str,
        config: &'a SessionConfig,
    ) -> BoxFuture<'a, Result<()>> {
        Box::pin(
            self.db
                .create_session(session_id.to_owned(), config.clone()),
        )
    }
    fn rollback_session<'a>(&'a self, session_id: &'a str) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            self.release_session(session_id).await?;
            self.delete_session_rows(session_id).await?;
            let session = session_id.to_owned();
            self.db
                .run(move |connection| {
                    connection
                        .execute(
                            "DELETE FROM session_launch_keys WHERE session_id=?1 AND published=0",
                            [session],
                        )
                        .map_err(error)?;
                    Ok(())
                })
                .await
        })
    }
    fn release_session<'a>(&'a self, session_id: &'a str) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            let (done, wait) = tokio::sync::oneshot::channel();
            {
                let admission = self
                    .admission
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                if admission.closed
                    || admission
                        .sender
                        .send(Command::Release {
                            session_id: session_id.into(),
                            done,
                        })
                        .is_err()
                {
                    return Ok(());
                }
            }
            wait.await.unwrap_or(Ok(()))
        })
    }
    fn session_config<'a>(
        &'a self,
        session_id: &'a str,
    ) -> BoxFuture<'a, Result<Option<SessionConfig>>> {
        Box::pin(self.db.session_config(session_id.to_owned()))
    }
    fn branches<'a>(&'a self, session_id: &'a str) -> BoxFuture<'a, Result<Vec<StoredBranch>>> {
        Box::pin(self.db.branches(session_id.to_owned()))
    }
    fn head<'a>(&'a self, key: &'a TimelineKey) -> BoxFuture<'a, Result<u64>> {
        Box::pin(self.db.head(key.clone()))
    }
    fn batch_end<'a>(&'a self, key: &'a TimelineKey, sequence: u64) -> BoxFuture<'a, Result<()>> {
        Box::pin(self.db.batch_end(key.clone(), sequence))
    }
    fn batch_end_at<'a>(
        &'a self,
        key: &'a TimelineKey,
        sequence: u64,
    ) -> BoxFuture<'a, Result<u64>> {
        Box::pin(self.db.batch_end_at(key.clone(), sequence))
    }
    fn append(
        &self,
        key: TimelineKey,
        events: Vec<StoredEvent>,
        publish: PublishCallback,
    ) -> Result<()> {
        let admission = self
            .admission
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if admission.closed {
            return Err(error("Timeline storage is closed"));
        }
        if let Some(failure) = admission.failures.get(&key.session_id) {
            return Err(failure.clone());
        }
        let requested = admission.sender.send(Command::Append(Pending {
            batch: TimelineBatch {
                key,
                events,
                #[cfg(test)]
                fault: None,
            },
            publish: Some(publish),
        }));
        drop(admission);
        requested.map_err(|failure| {
            if let Command::Append(mut pending) = failure.0 {
                pending.publish.take();
            }
            error("Timeline writer stopped")
        })
    }
    fn trace<'a>(
        &'a self,
        key: &'a TimelineKey,
        sequence: u64,
    ) -> BoxFuture<'a, Result<Option<TimelineTrace>>> {
        Box::pin(async move {
            let mut reader = self.reader(RequestBodies::Rebuild);
            let record = read_range(&self.db, &mut reader, key, sequence..=sequence, false)
                .await?
                .pop();
            self.finish(reader);
            Ok(record.and_then(|record| record.trace))
        })
    }
    fn save_snapshot<'a>(
        &'a self,
        key: &'a TimelineKey,
        snapshot: RecoverySnapshot,
    ) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            let key = key.clone();
            self.db
                .run(move |connection| {
                    let sequence = sql_sequence(snapshot.sequence)?;
                    let (uuid_id, event_id) = super::compact::encode_event_id(&snapshot.event_id);
                    let anchor: Option<(i64, Vec<u8>)> = connection
                        .prepare_cached(
                            "SELECT e.uuid_id, e.event_id FROM timeline_events e \
                             WHERE e.session_id=?1 AND e.branch_id=?2 AND e.sequence=?3 AND e.event_id IS NOT NULL",
                        )
                        .map_err(error)?
                        .query_row(params![key.session_id, key.branch_id, sequence], |row| {
                            Ok((row.get(0)?, row.get(1)?))
                        })
                        .optional()
                        .map_err(error)?;
                    let Some((anchor_uuid, anchor_bytes)) = anchor else {
                        return Err(error("snapshot anchor is missing"));
                    };
                    if anchor_uuid != uuid_id || anchor_bytes != event_id {
                        return Err(error("snapshot anchor is not the identified event"));
                    }
                    connection
                        .prepare_cached(
                            "INSERT OR REPLACE INTO timeline_snapshots (session_id, branch_id, sequence, interpreter, uuid_id, event_id, state) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
                        )
                        .map_err(error)?
                        .execute(params![
                            key.session_id,
                            key.branch_id,
                            sequence,
                            snapshot.interpreter,
                            uuid_id,
                            event_id,
                            snapshot.state
                        ])
                        .map_err(error)?;
                    Ok(())
                })
                .await
        })
    }
    fn latest_snapshot<'a>(
        &'a self,
        key: &'a TimelineKey,
        through: u64,
        interpreter: &'a str,
    ) -> BoxFuture<'a, Result<Option<RecoverySnapshot>>> {
        Box::pin(async move {
            let key = key.clone();
            let interpreter = interpreter.to_owned();
            let v62 = self.db.format >= super::sqlite::FORMAT_BEFORE_CONTENT_COMPRESSION;
            self.db
                .run_read(move |connection| {
                    if v62 {
                        let row: Option<(u64, i64, Vec<u8>, String, String)> = connection
                            .query_row(
                                "SELECT s.sequence, s.uuid_id, s.event_id, s.interpreter, s.state \
                                 FROM timeline_snapshots s \
                                 JOIN timeline_events e \
                                   ON e.session_id=s.session_id AND e.branch_id=s.branch_id \
                                  AND e.sequence=s.sequence \
                                  AND e.uuid_id=s.uuid_id AND e.event_id=s.event_id \
                                 WHERE s.session_id=?1 AND s.branch_id=?2 AND s.sequence<=?3 AND s.interpreter=?4 \
                                   AND typeof(s.sequence)='integer' AND s.sequence>0 \
                                   AND typeof(s.uuid_id)='integer' AND s.uuid_id IN (0, 1) \
                                   AND typeof(s.event_id)='blob' AND typeof(s.state)='text' \
                                 ORDER BY s.sequence DESC LIMIT 1",
                                params![
                                    key.session_id,
                                    key.branch_id,
                                    sql_sequence(through)?,
                                    interpreter
                                ],
                                |row| {
                                    Ok((
                                        read_sequence(row, 0)?,
                                        row.get(1)?,
                                        row.get(2)?,
                                        row.get(3)?,
                                        row.get(4)?,
                                    ))
                                },
                            )
                            .optional()
                            .map_err(error)?;
                        row.map(|(sequence, uuid_id, bytes, interpreter, state)| {
                            Ok(RecoverySnapshot {
                                sequence,
                                event_id: super::compact::decode_event_id(uuid_id, &bytes)?,
                                interpreter,
                                state,
                            })
                        })
                        .transpose()
                    } else {
                        connection
                            .query_row(
                                "SELECT s.sequence, s.event_id, s.interpreter, s.state FROM timeline_snapshots s JOIN timeline_events e ON e.session_id=s.session_id AND e.branch_id=s.branch_id AND e.sequence=s.sequence AND e.event_id=s.event_id WHERE s.session_id=?1 AND s.branch_id=?2 AND s.sequence<=?3 AND s.interpreter=?4 AND typeof(s.sequence)='integer' AND s.sequence>0 AND typeof(s.event_id)='text' AND typeof(s.state)='text' ORDER BY s.sequence DESC LIMIT 1",
                                params![
                                    key.session_id,
                                    key.branch_id,
                                    sql_sequence(through)?,
                                    interpreter
                                ],
                                |row| {
                                    Ok(RecoverySnapshot {
                                        sequence: read_sequence(row, 0)?,
                                        event_id: row.get(1)?,
                                        interpreter: row.get(2)?,
                                        state: row.get(3)?,
                                    })
                                },
                            )
                            .optional()
                            .map_err(error)
                    }
                })
                .await
        })
    }
}

fn directory_rows(connection: &Connection, session: &str) -> Result<Vec<StoredBranch>> {
    let rows = connection
        .prepare("SELECT branch_id, info, sequence FROM timeline_branches WHERE session_id=?1 ORDER BY branch_id")
        .map_err(error)?
        .query_map([session], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                read_sequence(row, 2)?,
            ))
        })
        .map_err(error)?
        .collect::<rusqlite::Result<Vec<_>>>()
        .map_err(error)?;
    let mut branches = BTreeMap::new();
    for (id, info, sequence) in &rows {
        let info: BranchRecord = serde_json::from_str(info).map_err(error)?;
        if info.id != *id {
            return Err(error("branch directory identity mismatch"));
        }
        branches.insert(
            id.clone(),
            StoredBranch {
                info,
                sequence: *sequence,
            },
        );
    }
    validate_directory(branches)
}

pub(super) fn validate_directory(
    branches: BTreeMap<String, StoredBranch>,
) -> Result<Vec<StoredBranch>> {
    let main = branches
        .get(ROOT_BRANCH_ID)
        .ok_or_else(|| error("Session main directory is missing"))?;
    if main.info.parent.is_some()
        || main.info.branch_point.is_some()
        || main.info.create_anchor.is_some()
        || main.info.title.is_some()
    {
        return Err(error("invalid main branch directory"));
    }
    for (id, branch) in &branches {
        if id == ROOT_BRANCH_ID {
            continue;
        }
        let parent = branch
            .info
            .parent
            .as_ref()
            .ok_or_else(|| error("child branch has no parent"))?;
        let anchor = branch
            .info
            .create_anchor
            .ok_or_else(|| error("child branch has no create anchor"))?;
        branch
            .info
            .branch_point
            .ok_or_else(|| error("child branch has no branch point"))?;
        let parent_branch = branches
            .get(parent)
            .ok_or_else(|| error("child branch parent is missing"))?;
        if anchor > parent_branch.sequence {
            return Err(error("child branch references future create anchor"));
        }
        let mut seen = BTreeSet::new();
        let mut cursor = Some(id);
        while let Some(current) = cursor {
            if !seen.insert(current) {
                return Err(error("branch directory cycle"));
            }
            cursor = branches
                .get(current)
                .ok_or_else(|| error("child branch ancestor is missing"))?
                .info
                .parent
                .as_ref();
        }
    }
    Ok(branches.into_values().collect())
}

#[cfg(test)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn close_waits_for_a_copy_whose_waiter_was_aborted() {
    let directory = std::env::temp_dir().join(format!("dim-copy-close-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&directory).unwrap();
    let db = SqliteStorage::open(directory.join("dimcode.sqlite")).unwrap();
    let (entered, ready) = tokio::sync::oneshot::channel();
    let (release, blocked) = std::sync::mpsc::channel();
    let copying = {
        let db = db.clone();
        tokio::spawn(async move {
            db.run_copy(move |connection| {
                let _ = entered.send(());
                blocked
                    .recv_timeout(Duration::from_secs(10))
                    .expect("the copy is released");
                connection
                    .execute_batch("PRAGMA user_version = 77")
                    .map_err(error)
            })
            .await
        })
    };
    ready.await.unwrap();
    copying.abort();
    let _ = copying.await;
    let closing = {
        let db = db.clone();
        tokio::spawn(async move { db.close().await })
    };
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(
        !closing.is_finished(),
        "close returned while the aborted copy was still running"
    );
    release.send(()).unwrap();
    closing.await.unwrap().unwrap();
    let connection = Connection::open(directory.join("dimcode.sqlite")).unwrap();
    let version: i64 = connection
        .query_row("PRAGMA user_version", [], |row| row.get(0))
        .unwrap();
    assert_eq!(version, 77, "the copy committed before close returned");
    drop(connection);
    std::fs::remove_dir_all(directory).unwrap();
}

#[cfg(test)]
#[tokio::test]
async fn a_read_sees_the_last_commit_while_a_write_transaction_is_open() {
    let directory =
        std::env::temp_dir().join(format!("dim-read-snapshot-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&directory).unwrap();
    let db = SqliteStorage::open(directory.join("dimcode.sqlite")).unwrap();
    db.run(|connection| {
        connection
            .execute(
                "INSERT INTO settings_documents (source, version, document, imported_revision) \
                 VALUES ('user/test', 1, 'before', 'revision')",
                [],
            )
            .map_err(error)?;
        Ok(())
    })
    .await
    .unwrap();
    let (entered, ready) = tokio::sync::oneshot::channel();
    let (release, blocked) = std::sync::mpsc::channel();
    let writing = {
        let db = db.clone();
        tokio::spawn(async move {
            db.run(move |connection| {
                connection.execute_batch("BEGIN IMMEDIATE").map_err(error)?;
                connection
                    .execute(
                        "UPDATE settings_documents SET document='after' WHERE source='user/test'",
                        [],
                    )
                    .map_err(error)?;
                let _ = entered.send(());
                blocked
                    .recv_timeout(Duration::from_secs(10))
                    .expect("the write transaction is released");
                connection.execute_batch("COMMIT").map_err(error)
            })
            .await
        })
    };
    ready.await.unwrap();
    let document: String = db
        .run_read(|connection| {
            connection
                .query_row(
                    "SELECT document FROM settings_documents WHERE source='user/test'",
                    [],
                    |row| row.get(0),
                )
                .map_err(error)
        })
        .await
        .unwrap();
    assert_eq!(
        document, "before",
        "a read sees the last commit, not the open transaction"
    );
    release.send(()).unwrap();
    writing.await.unwrap().unwrap();
    let document: String = db
        .run_read(|connection| {
            connection
                .query_row(
                    "SELECT document FROM settings_documents WHERE source='user/test'",
                    [],
                    |row| row.get(0),
                )
                .map_err(error)
        })
        .await
        .unwrap();
    assert_eq!(document, "after");
    db.close().await.unwrap();
    std::fs::remove_dir_all(directory).unwrap();
}

#[cfg(test)]
#[tokio::test]
async fn storage_panic_flow_preserves_connection_and_settles_accepted_batches() {
    use dim_agent_runtime::{Timeline, core::close_timeline};
    use dim_agent_types::{EventDraft, InputMessageData};
    struct CallbackResource {
        store: Arc<SqliteTimelineStore>,
        released: Arc<std::sync::atomic::AtomicBool>,
    }
    impl Drop for CallbackResource {
        fn drop(&mut self) {
            self.released.store(
                self.store.admission.try_lock().is_ok(),
                std::sync::atomic::Ordering::SeqCst,
            );
        }
    }
    tokio::time::timeout(Duration::from_secs(10), async {
        let directory = std::env::temp_dir().join(format!("dim-storage-panic-{}", uuid::Uuid::new_v4()));
        let db = SqliteStorage::open(directory.join("dimcode.sqlite")).unwrap();
        let failed = db.run::<()>(|connection| {
            connection.execute_batch("BEGIN IMMEDIATE; INSERT INTO settings_documents VALUES ('panic',1,'{}','test')").unwrap();
            panic!("injected SQLite operation panic");
        }).await;
        assert!(matches!(failed, Err(AgentError::Storage(message)) if message.contains("SQLite operation panicked: injected SQLite operation panic")));
        assert_eq!(db.run(|connection| connection.query_row("SELECT count(*) FROM settings_documents", [], |row| row.get::<_, i64>(0)).map_err(error)).await.unwrap(), 0);
        let store = SqliteTimelineStore::new(db.clone());
        for session in ["healthy", "prepare", "write", "rollback"] {
            store.create_session(session, &SessionConfig::default()).await.unwrap();
        }
        let key = |session: &str| TimelineKey { session_id: session.into(), branch_id: "main".into() };
        let record = |sequence| StoredEvent {
            event: Arc::new(AgentEvent {
                id: uuid::Uuid::new_v4().to_string(),
                sequence,
                create_at: dim_agent_runtime::core::unix_millis(),
                tags: None,
                parent_call_id: None,
                kind: EventKind::InputMessage(InputMessageData::text("saved", None)),
            }),
            trace: None,
            batch_end: sequence,
        };
        store.append(key("healthy"), vec![record(1)], Box::new(|result| {
            result.unwrap();
            panic!("injected publication callback panic");
        })).unwrap();
        let (published, publication) = tokio::sync::oneshot::channel();
        store.append(key("healthy"), vec![record(2)], Box::new(move |result| { let _ = published.send(result); })).unwrap();
        publication.await.unwrap().unwrap();
        assert_eq!(store.head(&key("healthy")).await.unwrap(), 2);

        for (index, phase) in ["prepare", "write"].into_iter().enumerate() {
            let (failed, failure) = tokio::sync::oneshot::channel();
            let (healthy, publication) = tokio::sync::oneshot::channel();
            let fault: fn(&str) = if phase == "prepare" {
                |phase| { if phase == "prepare" { panic!("injected preparation panic"); } }
            } else {
                |phase| { if phase == "write" { panic!("injected transaction panic"); } }
            };
            {
                let _connection = db.connection.lock().unwrap();
                let (done, _) = tokio::sync::oneshot::channel();
                let admission = store.admission.lock().unwrap();
                admission.sender.send(Command::Rollback { session_id: "barrier".into(), done, fault: None }).unwrap();
                admission.sender.send(Command::Append(Pending {
                    batch: TimelineBatch {
                        key: key(phase),
                        events: vec![record(1)],
                        fault: Some(fault),
                    },
                    publish: Some(Box::new(move |result| { let _ = failed.send(result); })),
                })).unwrap();
                drop(admission);
                store.append(key("healthy"), vec![record(index as u64 + 3)], Box::new(move |result| { let _ = healthy.send(result); })).unwrap();
            }
            let failure = failure.await.unwrap().unwrap_err();
            assert!(matches!(failure, AgentError::Storage(message) if message.contains("injected") && message.contains("panic")));
            publication.await.unwrap().unwrap();
            assert_eq!(store.head(&key(phase)).await.unwrap(), 0, "a panicking write must leave no durable prefix");
            assert_eq!(store.head(&key("healthy")).await.unwrap(), index as u64 + 3);
            let (unexpected, unaccepted) = tokio::sync::oneshot::channel();
            let callback = Box::new(move |_| {
                let _ = unexpected.send(());
            });
            assert!(store.append(key(phase), vec![record(1)], callback).is_err());
            assert!(unaccepted.await.is_err(), "a rejected append must not invoke its callback");
        }
        let (done, rollback) = tokio::sync::oneshot::channel();
        store.admission.lock().unwrap().sender.send(Command::Rollback {
            session_id: "rollback".into(), done,
            fault: Some(|| panic!("injected rollback panic")),
        }).unwrap();
        assert!(matches!(rollback.await.unwrap(), Err(AgentError::Storage(message)) if message.contains("injected rollback panic")));
        assert!(store.session_config("rollback").await.unwrap().is_some());
        let (recovered, publication) = tokio::sync::oneshot::channel();
        store.append(key("rollback"), vec![record(1)], Box::new(move |result| { let _ = recovered.send(result); })).unwrap();
        publication.await.unwrap().unwrap();
        store.rollback_session("rollback").await.unwrap();
        assert!(store.session_config("rollback").await.unwrap().is_none());
        let (healthy, publication) = tokio::sync::oneshot::channel();
        store.append(key("healthy"), vec![record(5)], Box::new(move |result| { let _ = healthy.send(result); })).unwrap();
        publication.await.unwrap().unwrap();
        assert_eq!(store.head(&key("healthy")).await.unwrap(), 5);
        let poisoned = store.clone();
        assert!(thread::spawn(move || {
            let _admission = poisoned.admission.lock().unwrap();
            panic!("injected admission panic");
        }).join().is_err());
        store.release_session("healthy").await.unwrap();
        assert_eq!(store.head(&key("healthy")).await.unwrap(), 5);
        store.close().await.unwrap();
        assert_eq!(db.run(|connection| connection.query_row("SELECT count(*) FROM timeline_events", [], |row| row.get::<_, i64>(0)).map_err(error)).await.unwrap(), 5);
        let store = SqliteTimelineStore::new(db.clone());
        for session in ["first", "failed", "queued"] {
            store.create_session(session, &SessionConfig::default()).await.unwrap();
        }
        let timeline = Timeline::new(Ctx::root().unwrap(), key("failed"), vec![], store.clone());
        let (first, committed) = tokio::sync::oneshot::channel();
        let (queued, rejected) = tokio::sync::oneshot::channel();
        {
            let _connection = db
                .connection
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let callback = Box::new(move |result| {
                let _ = first.send(result);
            });
            store.append(key("first"), vec![record(1)], callback).unwrap();
            assert!(store.admission.lock().unwrap().sender.send(Command::Panic).is_ok());
            timeline.append(EventDraft::new(EventKind::InputMessage(InputMessageData::text("pending", None)))).unwrap();
            store.append(key("queued"), vec![record(1)], Box::new(move |result| { let _ = queued.send(result); })).unwrap();
        }
        committed.await.unwrap().unwrap();
        assert!(rejected.await.unwrap().is_err(), "an accepted callback must receive an error, not disappear");
        assert!(close_timeline(&timeline).await.is_err());
        let (unexpected, unaccepted) = tokio::sync::oneshot::channel();
        let released = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let resource = CallbackResource { store: store.clone(), released: released.clone() };
        assert!(store.append(key("queued"), vec![record(1)], Box::new(move |_| { drop(resource); let _ = unexpected.send(()); })).is_err());
        assert!(unaccepted.await.is_err(), "a rejected append must not invoke its callback");
        assert!(released.load(std::sync::atomic::Ordering::SeqCst), "rejected callback resources must be released outside admission");
        assert!(store.close().await.is_err());
        assert_eq!(db.run(|connection| connection.query_row("SELECT count(*) FROM timeline_events", [], |row| row.get::<_, i64>(0)).map_err(error)).await.unwrap(), 6);
        db.close().await.unwrap();
        std::fs::remove_dir_all(directory).unwrap();
    }).await.expect("panic recovery and close must not hang");
}

#[cfg(test)]
#[tokio::test]
async fn release_flow_preserves_history_and_tolerates_a_stopped_writer() {
    use std::{
        future::Future,
        task::{Context, Waker},
    };
    let directory = std::env::temp_dir().join(format!("dim-release-{}", uuid::Uuid::new_v4()));
    let db = SqliteStorage::open(directory.join("dimcode.sqlite")).unwrap();
    let store = SqliteTimelineStore::new(db.clone());
    store
        .create_session("session", &SessionConfig::default())
        .await
        .unwrap();
    let key = TimelineKey {
        session_id: "session".into(),
        branch_id: "main".into(),
    };
    let record = |sequence| StoredEvent {
        event: Arc::new(AgentEvent {
            id: uuid::Uuid::new_v4().to_string(),
            sequence,
            create_at: dim_agent_runtime::core::unix_millis(),
            tags: None,
            parent_call_id: None,
            kind: EventKind::InputMessage(dim_agent_types::InputMessageData::text("saved", None)),
        }),
        trace: None,
        batch_end: sequence,
    };
    let (done, published) = tokio::sync::oneshot::channel();
    store
        .append(
            key.clone(),
            vec![record(1)],
            Box::new(move |result| {
                let _ = done.send(result);
            }),
        )
        .unwrap();
    published.await.unwrap().unwrap();
    store.release_session("session").await.unwrap();
    store.release_session("session").await.unwrap();
    store.release_session("unknown").await.unwrap();
    let mut release = Box::pin(store.release_session("session"));
    let (done, pending) = tokio::sync::oneshot::channel();
    {
        let _connection = db.connection.lock().unwrap();
        store
            .append(
                key.clone(),
                vec![record(2)],
                Box::new(move |result| {
                    let _ = done.send(result);
                }),
            )
            .unwrap();
        assert!(
            store
                .admission
                .lock()
                .unwrap()
                .sender
                .send(Command::Close)
                .is_ok()
        );
        assert!(
            release
                .as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_pending()
        );
    }
    release.await.unwrap();
    pending.await.unwrap().unwrap();
    store.release_session("session").await.unwrap();
    assert_eq!(store.head(&key).await.unwrap(), 2);
    assert_eq!(
        store.read_stored_page(&key, 0, 2, 2).await.unwrap().len(),
        2
    );
    assert!(store.close().await.is_err());
    store.release_session("session").await.unwrap();
    db.close().await.unwrap();
    std::fs::remove_dir_all(directory).unwrap();
}

#[cfg(test)]
#[tokio::test]
async fn read_stored_page_preserves_trace_id_and_batch_end_across_128_event_boundary() {
    use dim_agent_runtime::TraceStep;
    use dim_agent_types::{EventDraft, InputMessageData};

    let directory =
        std::env::temp_dir().join(format!("dim-read-stored-page-{}", uuid::Uuid::new_v4()));
    let db = SqliteStorage::open(directory.join("dimcode.sqlite")).unwrap();
    let store = SqliteTimelineStore::new(db.clone());
    store
        .create_session("session", &SessionConfig::default())
        .await
        .unwrap();
    let key = TimelineKey {
        session_id: "session".into(),
        branch_id: ROOT_BRANCH_ID.into(),
    };
    let trace_for = |id: &str, step: &str| TimelineTrace {
        event_id: id.into(),
        original: EventDraft::new(EventKind::InputMessage(InputMessageData::text(
            "before", None,
        ))),
        steps: vec![TraceStep {
            handler: step.into(),
            result: Some(EventDraft::new(EventKind::InputMessage(
                InputMessageData::text("after", None),
            ))),
        }],
    };
    let batch: Vec<StoredEvent> = (1..=130)
        .map(|sequence| {
            let id = format!("main-{sequence}");
            StoredEvent {
                event: Arc::new(AgentEvent {
                    id: id.clone(),
                    sequence,
                    create_at: sequence,
                    tags: None,
                    parent_call_id: None,
                    kind: EventKind::InputMessage(InputMessageData::text("after", None)),
                }),
                trace: (sequence == 129).then(|| trace_for(&id, "cross-page")),
                batch_end: 130,
            }
        })
        .collect();
    let tail = StoredEvent {
        event: Arc::new(AgentEvent {
            id: "main-131".into(),
            sequence: 131,
            create_at: 131,
            tags: None,
            parent_call_id: None,
            kind: EventKind::InputMessage(InputMessageData::text("after", None)),
        }),
        trace: Some(trace_for("main-131", "second-page")),
        batch_end: 131,
    };
    for records in [batch, vec![tail]] {
        let (done, wait) = tokio::sync::oneshot::channel();
        store
            .append(
                key.clone(),
                records,
                Box::new(move |result| {
                    let _ = done.send(result);
                }),
            )
            .unwrap();
        wait.await.unwrap().unwrap();
    }

    let first_page = store.read_stored_page(&key, 0, 128, 131).await.unwrap();
    assert_eq!(first_page.len(), 130);
    assert_eq!(first_page[128].event.id, "main-129");
    assert_eq!(first_page[128].batch_end, 130);
    assert_eq!(
        serde_json::to_value(&first_page[128].trace).unwrap(),
        serde_json::to_value(Some(trace_for("main-129", "cross-page"))).unwrap()
    );
    let second_page = store.read_stored_page(&key, 130, 128, 131).await.unwrap();
    assert_eq!(second_page.len(), 1);
    assert_eq!(second_page[0].event.id, "main-131");
    assert_eq!(second_page[0].batch_end, 131);
    assert_eq!(
        serde_json::to_value(&second_page[0].trace).unwrap(),
        serde_json::to_value(Some(trace_for("main-131", "second-page"))).unwrap()
    );

    store.close().await.unwrap();
    db.close().await.unwrap();
    std::fs::remove_dir_all(directory).unwrap();
}
