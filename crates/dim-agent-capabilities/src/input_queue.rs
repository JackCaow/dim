mod face;
mod ios_execution;
pub(crate) use ios_execution::read_configuration;
mod pending;
mod recovery;

use crate::{
    host::{HostFuture, ProviderConnectionResolver},
    methods::{Interruption, MethodCall, MethodDecl, RpcError, SessionMethods, params, reply},
    timeline_tree::TimelineTree,
};
use dim_agent_runtime::{
    AgentError, BranchLifecycle, Dispatcher, InputSnapshot, LineCall, Names, Registrations, Result,
    SessionScope, StateCell, Timeline,
};
use dim_agent_types::*;
use rutis::host::{BoxFuture, CtxHost, DynPlugin, Effect, Key, TypeKey};
use rutis::{Ctx, Error};
use serde::{Deserialize, Serialize};
use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
};
use tokio_util::{sync::CancellationToken, task::TaskTracker};

/// What InputQueue writes for an input it decided on.
#[derive(Debug, Clone)]
enum Decision {
    Apply(InputAppliedData),
    Delete(String, Option<InputMessageData>),
    Authorize(String, IosExecutionPolicy, CancellationToken),
    RejectExecution(String, InputDeletionReason),
}
/// InputQueue's answer to one `input/withdraw`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "camelCase")]
pub enum Withdrawal {
    /// The input was held: `input/deleted` at this sequence, never applied.
    Deleted { sequence: u64 },
    /// Unknown, already applied or already deleted: nothing was written.
    NotHeld,
}

type WithdrawalAnswer = (Withdrawal, Option<Arc<AgentEvent>>);
/// A committed withdrawal, and what a Steer candidate wrote beside it.
///
/// The withdrawal's own fields stay at the top level, as [`Withdrawal`]
/// answers them, so a caller that reads `status` reads the same reply with or
/// without a candidate. Only a candidate that wrote a replacement adds
/// `replacement` and `warnings`; a plain withdrawal, and a candidate the
/// queue did not hold, write exactly what a plain withdrawal wrote before the
/// checks moved into the owner.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WithdrawalOutcome {
    #[serde(flatten)]
    pub withdrawal: Withdrawal,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub replacement: Option<Arc<AgentEvent>>,
    /// What the submit checks raised for the replacement this call wrote.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub warnings: Vec<SubmitWarning>,
}

/// One committed input until Loop consumes it.
struct Entry {
    id: String,
    kind: EntryKind,
}
enum EntryKind {
    /// An input this queue releases by its mode.
    Input {
        mode: InputMode,
        released: bool,
        ios_policy: Option<IosExecutionPolicy>,
    },
    /// Held for the turn it names, never released or counted.
    Handover { turn_id: String },
}
/// What InputQueue derives from the events it consumes.
#[derive(Default)]
struct QueueState {
    entries: Vec<Entry>,
    queued: usize,
    /// The open turn's id, between a dispatched `turn/start` and its
    /// `turn/end`.
    turn: Option<String>,
    /// An input released while no turn ran is about to start one: until
    /// its `turn/start`, queue inputs wait as if the turn ran. A
    /// `stop/interrupt` ends the wait, since inputs applied before it no
    /// longer start a turn.
    starting: bool,
    authorizing: Option<(String, CancellationToken)>,
}
impl QueueState {
    fn step(&mut self, event: &AgentEvent) -> Vec<Decision> {
        match &event.kind {
            EventKind::InputMessage(data) => self.input(
                &event.id,
                data.effective_mode(),
                data.handover
                    .as_ref()
                    .map(|handover| handover.turn_id.as_str()),
                data.ios_execution_policy.clone(),
            ),
            EventKind::TurnStart(data) => {
                self.cancel_authorization();
                self.turn = Some(data.turn_id.clone());
                self.starting = false;
                Vec::new()
            }
            EventKind::StopInterrupt(_) => {
                self.cancel_authorization();
                self.starting = false;
                Vec::new()
            }
            EventKind::TurnEnd(data) => self.end_turn(&data.turn_id),
            EventKind::InputConsumed(data) => {
                if let Some(index) = self
                    .entries
                    .iter()
                    .position(|entry| entry.id == data.input_id)
                {
                    let entry = self.entries.remove(index);
                    self.queued -= usize::from(matches!(entry.kind, EntryKind::Input { .. }));
                }
                Vec::new()
            }
            EventKind::InputWithdraw(data) => self.withdraw(&data.input_id, data.steer.clone()),
            _ => Vec::new(),
        }
    }
    fn input(
        &mut self,
        id: &str,
        mode: InputMode,
        handover: Option<&str>,
        ios_policy: Option<IosExecutionPolicy>,
    ) -> Vec<Decision> {
        if let Some(turn_id) = handover {
            if self.turn.as_deref() != Some(turn_id) {
                return vec![Decision::Delete(id.to_owned(), None)];
            }
            self.entries.push(Entry {
                id: id.to_owned(),
                kind: EntryKind::Handover {
                    turn_id: turn_id.to_owned(),
                },
            });
            return Vec::new();
        }
        self.queued += 1;
        self.entries.push(Entry {
            id: id.to_owned(),
            kind: EntryKind::Input {
                mode,
                released: false,
                ios_policy,
            },
        });
        match mode {
            InputMode::Queue => self.release_next(),
            _ => self.release(id),
        }
    }
    fn end_turn(&mut self, turn: &str) -> Vec<Decision> {
        self.turn = None;
        let mut decisions = Vec::new();
        self.entries.retain(|entry| {
            let ended = matches!(&entry.kind, EntryKind::Handover { turn_id } if turn_id == turn);
            if ended {
                decisions.push(Decision::Delete(entry.id.clone(), None));
            }
            !ended
        });
        decisions.extend(self.release_next());
        decisions
    }
    fn cancel_authorization(&mut self) {
        if let Some((_, cancel)) = self.authorizing.take() {
            cancel.cancel();
        }
    }
    fn release_next(&mut self) -> Vec<Decision> {
        if self.turn.is_some() || self.starting || self.authorizing.is_some() {
            return Vec::new();
        }
        if let Some(next) = self.entries.iter().find(|entry| {
            matches!(
                entry.kind,
                EntryKind::Input {
                    mode: InputMode::Queue,
                    released: false,
                    ..
                }
            )
        }) {
            let next = next.id.clone();
            return self.release(&next);
        }
        Vec::new()
    }
    fn withdraw(&mut self, id: &str, steer: Option<InputMessageData>) -> Vec<Decision> {
        match self.entries.iter().position(|entry| {
            entry.id == id && !matches!(entry.kind, EntryKind::Input { released: true, .. })
        }) {
            Some(index) => {
                let entry = self.entries.remove(index);
                self.queued -= usize::from(matches!(entry.kind, EntryKind::Input { .. }));
                let authorizing = self
                    .authorizing
                    .as_ref()
                    .is_some_and(|(pending, _)| pending == id);
                let replacement = steer.is_some();
                let mut decisions = vec![Decision::Delete(id.to_owned(), steer)];
                if authorizing {
                    self.cancel_authorization();
                    if !replacement {
                        decisions.extend(self.release_next());
                    }
                }
                decisions
            }
            None => Vec::new(),
        }
    }
    /// Releases one input. One that drives a turn while none runs makes a
    /// turn about to start.
    fn release(&mut self, id: &str) -> Vec<Decision> {
        let Some(entry) = self.entries.iter_mut().find(|entry| entry.id == id) else {
            return Vec::new();
        };
        let EntryKind::Input {
            mode,
            released,
            ios_policy,
        } = &mut entry.kind
        else {
            return Vec::new();
        };
        if let Some(policy) = ios_policy {
            let cancel = CancellationToken::new();
            self.authorizing = Some((entry.id.clone(), cancel.clone()));
            return vec![Decision::Authorize(
                entry.id.clone(),
                policy.clone(),
                cancel,
            )];
        }
        *released = true;
        let mode = *mode;
        if self.turn.is_none() && mode != InputMode::Append {
            self.starting = true;
        }
        vec![Decision::Apply(InputAppliedData {
            input_id: entry.id.clone(),
            mode: Some(mode),
            ios_execution: None,
        })]
    }
}
/// What one `inputQueue.pending` call asks.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct PendingRequest {
    pub input_id: String,
    #[serde(default)]
    pub published_cutoff: Option<u64>,
}

/// Whether the queue still held the input at the cutoff.
#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PendingReply {
    pub pending: bool,
}

/// Consumes `input/message` and decides by its mode when Loop may consume
/// it, writing `input/applied` with the mode then: steer and append inputs
/// at once; a queue input when no turn runs or is about to start,
/// otherwise after the turn ends, one per turn. A handover input is never
/// released: it waits for the turn it names and is deleted when that turn
/// ends, or on arrival when no such turn is open. Knows of turns only
/// through `turn/start`, `turn/end` and `stop/interrupt`; Loop decides how
/// to consume what is applied. Consumes `input/withdraw` in order and
/// writes `input/deleted` for an input it still holds unapplied.
pub struct InputQueue {
    state: Mutex<QueueState>,
    observable: Arc<StateCell<InputSnapshot>>,
    pending_snapshot: Mutex<Option<(u64, usize)>>,
    timeline: Arc<Timeline>,
    dispatcher: Arc<Dispatcher>,
    /// Answers to `input/withdraw` commands by their sequence, until the
    /// withdrawal that wrote each one collects it.
    answers: Mutex<HashMap<u64, Option<(u64, WithdrawalAnswer)>>>,
    answered: tokio::sync::Notify,
    /// Ends waits when this generation unloads.
    lifecycle: CancellationToken,
    branch: Arc<BranchLifecycle>,
    tasks: TaskTracker,
    resolver: Option<Arc<ProviderConnectionResolver>>,
    /// This Session's scope: a Steer candidate runs the Session's submit
    /// checks by name, the same ones a submission meets.
    scope: Arc<dim_agent_runtime::SessionScope>,
}

struct WithdrawalWaiter<'a> {
    queue: &'a InputQueue,
    sequence: u64,
}

impl Drop for WithdrawalWaiter<'_> {
    fn drop(&mut self) {
        self.queue.answers.lock().unwrap().remove(&self.sequence);
    }
}

#[rutis::service]
impl InputQueue {
    /// Withdraws a held input, optionally replacing it with a Steer candidate.
    /// The candidate runs the Session's submit checks here, through
    /// `submitChecksFace` by name: a part that reaches this operation directly
    /// gets the same checks a submission does, so no caller can skip them.
    pub async fn withdraw(&self, command: InputWithdrawData) -> Result<WithdrawalOutcome> {
        self.withdraw_outcome(command).await
    }

    fn publish(&self, through: u64, queued: usize) {
        let mut pending = self.pending_snapshot.lock().unwrap();
        let through = through.max(pending.as_ref().map_or(0, |(at, _)| *at));
        *pending = Some((through, queued));
        self.publish_ready(&mut pending);
    }
    fn publish_ready(&self, pending: &mut Option<(u64, usize)>) {
        if pending
            .as_ref()
            .is_some_and(|(at, _)| self.timeline.sequence() >= *at)
        {
            let (_, queued) = pending.take().expect("a published snapshot");
            if self.observable.get().queued != queued {
                self.observable.set(InputSnapshot { queued });
            }
        }
    }
    fn on_event(self: &Arc<Self>, event: Arc<AgentEvent>) -> Result<()> {
        if matches!(
            event.kind,
            EventKind::InputApplied(_) | EventKind::InputDeleted(_)
        ) {
            self.publish_ready(&mut self.pending_snapshot.lock().unwrap());
            return Ok(());
        }
        let mut state = self.state.lock().unwrap();
        let decisions = state.step(&event);
        let (published, answer) = self.write(decisions, event.sequence)?;
        self.publish(published, state.queued);
        if matches!(event.kind, EventKind::InputWithdraw(_)) {
            if let Some(waiter) = self.answers.lock().unwrap().get_mut(&event.sequence) {
                *waiter = Some((published, answer));
            }
            self.answered.notify_waiters();
        }
        Ok(())
    }
    /// Whether `input_id` is still pending: held by this queue and neither
    /// consumed nor deleted (session-access §2). An id this queue does not
    /// hold is not pending. The answer is this queue's state at
    /// `publishedCutoff`, or at the published head this call captures, after
    /// dispatch has consumed through that head.
    pub async fn pending(&self, request: PendingRequest) -> Result<PendingReply> {
        if request.input_id.is_empty() {
            return Err(AgentError::InvalidInput("inputId must not be empty".into()));
        }
        let through = request
            .published_cutoff
            .unwrap_or_else(|| self.timeline.sequence());
        self.wait_dispatched(through).await?;
        let pending = self
            .state
            .lock()
            .unwrap()
            .entries
            .iter()
            .any(|entry| entry.id == request.input_id);
        Ok(PendingReply { pending })
    }

    /// Waits until dispatch consumed through `through`; a close or failure
    /// answers what dispatch reached, as the holder's own read does.
    async fn wait_dispatched(&self, through: u64) -> Result<()> {
        let mut dispatch = self.dispatcher.watch();
        let short = || {
            self.dispatcher
                .failure()
                .or_else(|| self.timeline.failure())
                .unwrap_or_else(|| AgentError::Closed("InputQueue".into()))
        };
        loop {
            if let Some(error) = self.dispatcher.failure() {
                return Err(error);
            }
            if self.dispatcher.sequence() >= through {
                return Ok(());
            }
            tokio::select! {
                _ = self.lifecycle.cancelled() => {
                    return match self.dispatcher.sequence() >= through {
                        true => Ok(()),
                        false => Err(self.dispatcher.failure().or_else(|| self.timeline.failure()).unwrap_or_else(|| AgentError::Closed("InputQueue".into()))),
                    };
                }
                result = dispatch.changed() => {
                    if result.is_err() {
                        return match self.dispatcher.sequence() >= through {
                            true => Ok(()),
                            false => Err(short()),
                        };
                    }
                }
            }
        }
    }

    /// Withdraws an input by its `input_id` and replies with this queue's
    /// decision for the command. Only an accepted withdrawal adopts its
    /// optional Steer candidate, atomically with the deletion.
    /// A Steer result is committed; callers confirm publication before exposing a receipt.
    /// Plain withdrawals wait for publication here.
    ///
    /// A Steer candidate runs the Session's submit checks here, through
    /// `submitChecksFace` by name: a part that reaches this operation directly
    /// gets the same checks a submission does, so no caller can skip them.
    async fn withdraw_outcome(&self, mut request: InputWithdrawData) -> Result<WithdrawalOutcome> {
        let mut warnings = Vec::new();
        if let Some(steer) = request.steer.as_mut() {
            steer
                .validate()
                .map_err(|reason| AgentError::InvalidInput(reason.into()))?;
            let check = SubmitCheckRequest {
                entry: SubmitEntry::Steer,
                branch_id: self.timeline.branch_id(),
                user: steer.user.clone(),
                mode: InputMode::Steer,
            };
            let reply = self
                .scope
                .call(dim_agent_runtime::SessionCall::new(
                    "submitChecksFace",
                    "check",
                    vec![
                        serde_json::to_value(&check)
                            .map_err(|error| AgentError::fault("InputQueue", error.to_string()))?,
                    ],
                ))
                .await?;
            match serde_json::from_value(reply.unwrap_or_default())
                .map_err(|error| AgentError::fault("InputQueue", error.to_string()))?
            {
                SubmitDecision::Block { message } => {
                    return Err(AgentError::InputBlocked(message));
                }
                SubmitDecision::Proceed {
                    blocks,
                    warnings: raised,
                } => {
                    append_blocks(&mut steer.user, blocks);
                    warnings = raised;
                }
            }
        }
        let (withdrawal, replacement) = self.withdraw_commit(request).await?;
        // The warnings describe the replacement this call wrote, so a reply
        // that wrote none carries neither (A.4, Hooks A.6.2).
        let warnings = if replacement.is_some() {
            warnings
        } else {
            Vec::new()
        };
        Ok(WithdrawalOutcome {
            withdrawal,
            replacement,
            warnings,
        })
    }
    async fn withdraw_commit(&self, command: InputWithdrawData) -> Result<WithdrawalAnswer> {
        command
            .validate_external()
            .map_err(|reason| AgentError::InvalidInput(reason.into()))?;
        let drafts = vec![EventKind::InputWithdraw(command).into()];
        let mut waiter = None;
        let appended = self.timeline.append_batch_registered(drafts, |events| {
            self.answers
                .lock()
                .unwrap()
                .insert(events[0].sequence, None);
            waiter = Some(WithdrawalWaiter {
                queue: self,
                sequence: events[0].sequence,
            });
            Ok(())
        });
        let _waiter = waiter;
        let events = appended?;
        let sequence = events[0].sequence;
        let unknown = || {
            AgentError::PublicationUnknown(format!(
                "withdrawal {sequence} was accepted, but its outcome was not published; check the input after recovery"
            ))
        };
        let mut publication = self.timeline.watch();
        loop {
            let answered = self.answered.notified();
            {
                let answers = self.answers.lock().unwrap();
                if let Some(Some((published, answer))) = answers.get(&sequence)
                    && (answer.1.is_some() || self.timeline.sequence() >= *published)
                {
                    return Ok(answer.clone());
                }
            }
            if self.timeline.failure().is_some() {
                return Err(unknown());
            }
            tokio::select! {
                _ = answered => {}
                result = publication.changed() => {
                    result.map_err(|_| unknown())?;
                }
                _ = self.lifecycle.cancelled() => {
                    return Err(unknown());
                }
            }
        }
    }
}
pub struct InputQueuePlugin {
    state: Key<StateCell<InputSnapshot>>,
    queue: Key<InputQueue>,
    timeline: Key<Timeline>,
    dispatcher: Key<Dispatcher>,
    scope: Key<dim_agent_runtime::SessionScope>,
    branch: Key<BranchLifecycle>,
    resolver: Key<ProviderConnectionResolver>,
}
impl InputQueuePlugin {
    pub fn new(names: &Names<'_>) -> std::result::Result<Self, Error> {
        Ok(Self {
            state: names.state_cell()?,
            queue: names.key()?,
            timeline: names.key()?,
            dispatcher: names.key()?,
            scope: names.key()?,
            branch: names.key()?,
            resolver: names.key()?,
        })
    }
}
impl DynPlugin for InputQueuePlugin {
    fn name(&self) -> &str {
        "InputQueue"
    }
    fn injects(&self) -> Vec<TypeKey> {
        vec![
            self.timeline.erase(),
            self.dispatcher.erase(),
            self.scope.erase(),
            self.branch.erase(),
        ]
    }
    fn apply<'a>(&'a self, ctx: &'a Ctx) -> BoxFuture<'a, rutis::Result<Effect>> {
        Box::pin(async move {
            let timeline = ctx.require_at(&self.timeline)?;
            let dispatcher = ctx.require_at(&self.dispatcher)?;
            let scope = ctx.require_at(&self.scope)?;
            let queue = Arc::new(InputQueue {
                state: Mutex::new(QueueState::default()),
                observable: Arc::new(StateCell::new(InputSnapshot::default())),
                pending_snapshot: Mutex::new(None),
                scope,
                timeline,
                dispatcher: dispatcher.clone(),
                answers: Mutex::new(HashMap::new()),
                answered: tokio::sync::Notify::new(),
                lifecycle: ctx.cancellation_token(),
                branch: ctx.require_at(&self.branch)?,
                tasks: TaskTracker::new(),
                resolver: ctx.get_at(&self.resolver),
            });
            let closing = queue.clone();
            ctx.effect(move || async move {
                closing.lifecycle.cancel();
                closing.tasks.close();
                closing.tasks.wait().await;
                Ok(())
            })?;
            let owner = queue.clone();
            let read = queue.clone();
            let context = ctx.clone();
            dispatcher
                .consume(
                    ctx,
                    "InputQueue".into(),
                    [
                        "input/message",
                        "input/consumed",
                        "input/withdraw",
                        "turn/start",
                        "turn/end",
                        "stop/interrupt",
                        "input/applied",
                        "input/deleted",
                    ]
                    .map(String::from)
                    .to_vec(),
                    Arc::new(move || {
                        let read = read.clone();
                        let context = context.clone();
                        Box::pin(async move { read.rebuild(&context).await })
                    }),
                    Arc::new(move |event| {
                        let owner = owner.clone();
                        Box::pin(async move { owner.on_event(Arc::new(event)) })
                    }),
                )
                .await?;
            ctx.provide_at(self.state.clone(), queue.observable.clone())?;
            // The same face in the instance this copy runs in: the exposer
            // serves a service type there as its name, which a `lineCall`
            // reaches.
            ctx.provide_at(
                rutis::host::Key::<InputQueue>::of().instance(rutis::host::CtxHost::instance(ctx)),
                queue.clone(),
            )?;
            ctx.provide_at(self.queue.clone(), queue)?;
            Ok(Effect::Done)
        })
    }
}

/// The Session method namespace InputQueue provides through `sessionMethods`.
pub const INPUT_METHODS: &str = "session.input";

/// The operator-input entry that asks the submit checks (Hooks A.6.2).
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum SubmitEntry {
    /// Rpc `session.submit`.
    Submit,
    /// Rpc `session.branch_create`, whose prompt becomes the branch's first
    /// input.
    Branch,
    /// `session.input.withdraw` with `steer`.
    Steer,
}
impl SubmitEntry {
    pub fn name(self) -> &'static str {
        match self {
            Self::Submit => "submit",
            Self::Branch => "branch",
            Self::Steer => "steer",
        }
    }
}

/// The input an entry is about to write, as its checks see it (Hooks A.6.2).
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SubmitCheckRequest {
    pub entry: SubmitEntry,
    pub branch_id: String,
    /// The operator's own content; `session.branch_create` passes the prompt.
    pub user: Option<UserInput>,
    pub mode: InputMode,
}

/// What one check decided for the input (Hooks A.6.2).
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(tag = "kind", rename_all = "camelCase")]
pub enum SubmitCheckReply {
    /// The input may be written; these contexts go after the operator's own
    /// content, in name order. `warnings` are for the caller to show, never
    /// for the model: work the check did not do, which is not a block.
    Proceed {
        blocks: Vec<String>,
        warnings: Vec<String>,
    },
    /// The input must not be written; the message is the caller's error.
    Block { message: String },
}

/// What the table decided for the input (Hooks A.6.2): every check that ran,
/// combined in name order. A block ends the table's work and carries neither
/// blocks nor warnings.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(tag = "kind", rename_all = "camelCase")]
pub enum SubmitDecision {
    /// The input may be written.
    Proceed {
        blocks: Vec<String>,
        warnings: Vec<SubmitWarning>,
    },
    /// The input must not be written; the message is the caller's error.
    Block { message: String },
}

/// The check-only face of [`SubmitChecks`], the name `submitChecksFace` a
/// branch resolves: it exposes `check` and no `register`, so reaching it by
/// name cannot add a check. The registry itself stays a Session part's own
/// table.
#[derive(Clone)]
pub struct SubmitChecksFace(Arc<SubmitChecks>);

#[rutis::service(name = "submitChecksFace")]
impl SubmitChecksFace {
    /// Runs every registered check for `request` and answers its decision.
    ///
    /// The token the checks receive is cancelled when this future is dropped,
    /// so a check ends with the call that asked for it. A caller that
    /// disconnects cancels nothing (session-boundary A.1) and the check runs to
    /// completion; an interruption of the entry's own call drops this call and
    /// ends the check, and nothing is written (Hooks A.6.2).
    pub async fn check(
        &self,
        request: SubmitCheckRequest,
    ) -> std::result::Result<SubmitDecision, AgentError> {
        let cancel = CancellationToken::new();
        let _finish = cancel.clone().drop_guard();
        self.0
            .check(&request, &cancel)
            .await
            .map_err(|_| AgentError::Cancelled("checks were interrupted".into()))
    }
}

/// A check of operator input, registered with [`SubmitChecks`] by the part
/// that answers it. An error is no opinion and counts as proceed.
pub trait CheckSubmission: Send + Sync + 'static {
    fn check(
        &self,
        request: SubmitCheckRequest,
        cancel: CancellationToken,
    ) -> HostFuture<'_, SubmitCheckReply>;
}

/// The entry's own call was interrupted; the input must not be written.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CheckInterrupted;

/// The Session table of submit checks (Hooks A.6.2), provided by InputQueue's
/// Session part. Session parts register checks with it while they run, and
/// the operator-input entries call them before writing anything. No check is
/// registered unless a part registers one, and then the entries write
/// unchecked.
#[derive(Clone, Default)]
pub struct SubmitChecks {
    checks: Arc<Registrations<Arc<dyn CheckSubmission>>>,
}
impl SubmitChecks {
    /// Registers `check` under `name` on behalf of the part that owns `ctx`,
    /// until that part unloads. A second check of the same name fails.
    pub fn register(
        &self,
        ctx: &Ctx,
        name: &str,
        check: Arc<dyn CheckSubmission>,
    ) -> std::result::Result<(), Error> {
        self.checks.register(ctx, name, check).map(|_| ())
    }

    /// Calls each registered check in name order. The first block in name
    /// order is the answer; otherwise every check's blocks and warnings are
    /// returned in name order. `Err` means the entry's own call was
    /// interrupted while a check ran, and nothing may be written.
    pub async fn check(
        &self,
        request: &SubmitCheckRequest,
        cancel: &CancellationToken,
    ) -> std::result::Result<SubmitDecision, CheckInterrupted> {
        let mut blocks = Vec::new();
        let mut warnings = Vec::new();
        for registration in self.checks.all() {
            if cancel.is_cancelled() {
                return Err(CheckInterrupted);
            }
            match registration
                .value
                .check(request.clone(), cancel.clone())
                .await
            {
                Ok(SubmitCheckReply::Proceed {
                    blocks: added,
                    warnings: raised,
                }) => {
                    for block in added {
                        // A context lands after the operator's own content, so
                        // index 1 is the first place one may go; anything else
                        // would be read as the operator's words (A.6.2).
                        if !markup::runtime_context(1, &block) {
                            tracing::warn!(
                                check = %registration.name,
                                "submit check context dropped: it is not a runtime marker element"
                            );
                            continue;
                        }
                        blocks.push(block);
                    }
                    warnings.extend(raised.into_iter().map(|message| SubmitWarning {
                        check: registration.name.clone(),
                        message,
                    }));
                }
                Ok(SubmitCheckReply::Block { message }) => {
                    return Ok(SubmitDecision::Block { message });
                }
                Err(_) if cancel.is_cancelled() => return Err(CheckInterrupted),
                Err(_) => {}
            }
        }
        if cancel.is_cancelled() {
            return Err(CheckInterrupted);
        }
        Ok(SubmitDecision::Proceed { blocks, warnings })
    }
}

/// Appends the checks' contexts after the operator's own content (Hooks
/// A.6.2); an input without operator content takes none. A context placed
/// there would be the input's first block, which every reader takes for the
/// operator's words.
///
/// Each block must be one runtime marker element
/// (`dim_agent_types::markup::runtime_context`), which is the producer's
/// precondition: a block that is not one is dropped with a diagnostic instead
/// of appended, because both readers would take it for the operator's words.
pub fn append_blocks(user: &mut Option<UserInput>, blocks: Vec<String>) {
    let Some(user) = user.as_mut().filter(|user| user.has_operator_content()) else {
        if !blocks.is_empty() {
            tracing::warn!("submit check contexts dropped: the input has no operator content");
        }
        return;
    };
    for text in blocks {
        // The submit-check table decides this drop for every in-tree entry;
        // the gate here guards a caller that appends blocks without going
        // through the table.
        if !markup::runtime_context(user.content.len(), &text) {
            tracing::warn!("submit check context dropped: it is not a runtime marker element");
            continue;
        }
        user.content.push(ContentBlock::Text { text });
    }
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct WithdrawParams {
    /// Read by Rpc to route the call; the provider already serves this Session.
    #[serde(rename = "sessionId")]
    _session_id: String,
    branch_id: String,
    input_id: String,
    #[serde(default)]
    reason: Option<String>,
    /// Replacement content adopted only when withdrawal is accepted.
    #[serde(default)]
    steer: Option<UserInput>,
}

/// Serves `session.input.withdraw` for every branch of its Session through
/// the branch's InputQueue, so Rpc names no owning service.
pub struct InputMethodsPlugin {
    session: rutis::host::InstanceId,
    tree: Key<TimelineTree>,
    scope: Key<SessionScope>,
    methods: Key<SessionMethods>,
    checks: Key<SubmitChecks>,
}
impl InputMethodsPlugin {
    pub fn new(names: &Names<'_>) -> std::result::Result<Self, Error> {
        Ok(Self {
            session: names.instance(dim_agent_runtime::SESSION_GROUP)?,
            tree: names.key()?,
            scope: names.key()?,
            methods: names.key()?,
            checks: names.key()?,
        })
    }
}
impl DynPlugin for InputMethodsPlugin {
    fn name(&self) -> &str {
        "InputMethods"
    }
    fn injects(&self) -> Vec<TypeKey> {
        vec![self.tree.erase(), self.scope.erase(), self.methods.erase()]
    }
    fn apply<'a>(&'a self, ctx: &'a Ctx) -> BoxFuture<'a, rutis::Result<Effect>> {
        Box::pin(async move {
            let tree = ctx.require_at(&self.tree)?;
            let scope = ctx.require_at(&self.scope)?;
            let methods = ctx.require_at(&self.methods)?;
            let checks = Arc::new(SubmitChecks::default());
            ctx.provide_at(self.checks.clone(), checks.clone())?;
            // The check-only face a branch resolves by name, over this
            // generation's table: the generation that provided the table owns
            // the face, so a reload cannot leave branches reading an unloaded
            // generation's checks.
            ctx.provide_at(
                rutis::host::Key::<SubmitChecksFace>::of().instance(self.session),
                Arc::new(SubmitChecksFace(checks.clone())),
            )?;
            ctx.provide_at::<dyn rutis_bridge::session::HostDispatch>(
                rutis_bridge::session::host_key_in("submitChecks", self.session),
                checks.clone(),
            )?;
            methods.register(
                ctx,
                INPUT_METHODS,
                vec![
                    MethodDecl::new("session.input.withdraw", true, Interruption::Report),
                    MethodDecl::new("session.input.pending", false, Interruption::Report),
                ],
                Arc::new(move |call, cancel, _| {
                    let MethodCall { method, params: value, .. } = call;
                    let tree = tree.clone();
                    let scope = scope.clone();
                    Box::pin(async move {
                        if method == "session.input.pending" {
                            return pending::read(&tree, value, &cancel).await;
                        }
                        let p: WithdrawParams = params(value)?;
                        let command = InputWithdrawData {
                            input_id: p.input_id.clone(),
                            reason: p.reason.clone(),
                            steer: None,
                        };
                        let _ = command;
                        let steer = p.steer.map(|user| InputMessageData {
                            user: Some(user),
                            mode: Some(InputMode::Steer),
                            ..Default::default()
                        });
                        // The owner runs the submit checks for a Steer
                        // candidate through `submitChecksFace`, so the RPC and
                        // a part that reaches the operation directly meet one
                        // set of checks. An interruption of this entry's own
                        // call drops the withdrawal here, and with it the check
                        // the owner asked for, so an interrupted entry leaves
                        // the input held and the replacement unwritten
                        // (Hooks A.6.2); a caller that merely disconnects
                        // cancels nothing (session-boundary A.1).
                        let withdrawal = scope.line_call(LineCall::new(
                            p.branch_id.clone(),
                            "inputQueue",
                            "withdraw",
                            vec![
                                serde_json::to_value(InputWithdrawData {
                                    input_id: p.input_id,
                                    reason: p.reason,
                                    steer,
                                })
                                .expect("a withdrawal is data"),
                            ],
                        ));
                        let outcome: WithdrawalOutcome = serde_json::from_value(
                            tokio::select! {
                                biased;
                                _ = cancel.cancelled() => return Err(RpcError::interrupted()),
                                reply = withdrawal => reply?,
                            }
                            .unwrap_or_default(),
                        )
                        .map_err(|error| RpcError::app(-32603, "withdrawal", error.to_string()))?;
                        let replacement = outcome.replacement;
                        let mut result = match outcome.withdrawal {
                            Withdrawal::Deleted { sequence } => {
                                // A deletion the owner confirmed needs no
                                // second check; one that carried a replacement
                                // waits for the replacement's publication.
                                if replacement.is_some() {
                                    let line = p.branch_id.clone();
                                    let confirmed = scope.line_call(LineCall::new(
                                        line.clone(),
                                        "timelineContext",
                                        "waitPublished",
                                        vec![serde_json::json!(sequence)],
                                    ));
                                    tokio::select! {
                                        result = confirmed => {
                                            if result.is_err() { /* answered below */ }
                                        }
                                        _ = cancel.cancelled() =>
                                            return Err(RpcError::interrupted()),
                                    }
                                    // The write committed; a read that cannot
                                    // say where publication stands leaves the
                                    // caller the same answer as a late one.
                                    let unknown = |reason: String| {
                                        RpcError::app(
                                            -32000,
                                            "publication_unknown",
                                            format!(
                                                "committed, but publication was not confirmed ({reason}); query history after recovery"
                                            ),
                                        )
                                    };
                                    let published: u64 = serde_json::from_value(
                                        scope
                                            .line_call(LineCall::new(
                                                line,
                                                "timeline",
                                                "sequence",
                                                vec![],
                                            ))
                                            .await
                                            .map_err(|error| unknown(error.to_string()))?
                                            .unwrap_or_default(),
                                    )
                                    .map_err(|error| unknown(error.to_string()))?;
                                    if published < sequence {
                                        return Err(RpcError::app(
                                            -32000,
                                            "publication_unknown",
                                            "committed, but publication was not confirmed; query history after recovery",
                                        ));
                                    }
                                }
                                serde_json::json!({"status": "deleted", "sequence": sequence})
                            }
                            Withdrawal::NotHeld => serde_json::json!({"status": "notHeld"}),
                        };
                        if let Some(event) = replacement {
                            result["steer"] = serde_json::json!({"inputId": event.id, "sequence": event.sequence});
                            // A warning describes the replacement this call
                            // wrote; a withdrawal that wrote none carries
                            // neither.
                            if !outcome.warnings.is_empty() {
                                result["warnings"] = serde_json::json!(outcome.warnings);
                            }
                        }
                        reply(result)
                    })
                }),
            )?;
            Ok(Effect::Done)
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::host::HostError;

    use rutis::Plugin;
    use rutis::host::{CtxHost, FiberState, FiberView};
    use std::sync::Mutex;
    use tokio::sync::Notify;

    /// How a [`TestCheck`] answers; `Gate` records that it is running, then
    /// waits for the token it was handed and reports that the token fired.
    enum Answer {
        Proceed(Vec<String>),
        ProceedWith {
            blocks: Vec<String>,
            warnings: Vec<String>,
        },
        Block(String),
        Fail,
        Gate {
            entered: Arc<Notify>,
            /// Set once the check saw its own token cancelled.
            cancelled: Arc<Mutex<bool>>,
        },
    }

    /// One check: it records every call in its label, in call order, then
    /// answers as told.
    struct TestCheck {
        label: &'static str,
        log: Arc<Mutex<Vec<&'static str>>>,
        answer: Answer,
    }
    impl CheckSubmission for TestCheck {
        fn check(
            &self,
            _: SubmitCheckRequest,
            cancel: CancellationToken,
        ) -> HostFuture<'_, SubmitCheckReply> {
            self.log.lock().unwrap().push(self.label);
            match &self.answer {
                Answer::Proceed(blocks) => {
                    let blocks = blocks.clone();
                    Box::pin(async move {
                        Ok(SubmitCheckReply::Proceed {
                            blocks,
                            warnings: Vec::new(),
                        })
                    })
                }
                Answer::ProceedWith { blocks, warnings } => {
                    let (blocks, warnings) = (blocks.clone(), warnings.clone());
                    Box::pin(async move { Ok(SubmitCheckReply::Proceed { blocks, warnings }) })
                }
                Answer::Block(message) => {
                    let message = message.clone();
                    Box::pin(async move { Ok(SubmitCheckReply::Block { message }) })
                }
                Answer::Fail => Box::pin(async move { Err(HostError::failed("the check failed")) }),
                Answer::Gate { entered, cancelled } => {
                    let (entered, cancelled) = (entered.clone(), cancelled.clone());
                    Box::pin(async move {
                        entered.notify_one();
                        cancel.cancelled().await;
                        *cancelled.lock().unwrap() = true;
                        Err(HostError::failed("cancelled while running"))
                    })
                }
            }
        }
    }

    fn request() -> SubmitCheckRequest {
        SubmitCheckRequest {
            entry: SubmitEntry::Submit,
            branch_id: "main".into(),
            user: None,
            mode: InputMode::Queue,
        }
    }

    fn check(
        log: &Arc<Mutex<Vec<&'static str>>>,
        label: &'static str,
        answer: Answer,
    ) -> Arc<dyn CheckSubmission> {
        Arc::new(TestCheck {
            label,
            log: log.clone(),
            answer,
        })
    }
    /// A check that proceeds with one runtime marker context per text, as a
    /// producer builds them (A.6.2).
    fn proceed(blocks: &[&str]) -> Answer {
        Answer::Proceed(blocks.iter().map(|block| marker(block)).collect())
    }
    /// The same, with the check's own work that failed reported as warnings.
    fn proceed_with(blocks: &[&str], warnings: &[&str]) -> Answer {
        Answer::ProceedWith {
            blocks: blocks.iter().map(|block| marker(block)).collect(),
            warnings: warnings
                .iter()
                .map(|warning| (*warning).to_owned())
                .collect(),
        }
    }
    /// One context block, as a producer returns it: a single runtime marker
    /// element (A.6.2).
    fn marker(text: &str) -> String {
        format!("<dim-hooks kind=\"prompt-submit\">{text}</dim-hooks>")
    }
    /// The contexts of `blocks`, in the form a producer returns them.
    fn marked(blocks: &[&str]) -> Vec<String> {
        blocks.iter().map(|block| marker(block)).collect()
    }

    /// A part that registers its checks on apply, as an owner does.
    struct ChecksPart {
        checks: Arc<SubmitChecks>,
        entries: Vec<(&'static str, Arc<dyn CheckSubmission>)>,
    }
    impl Plugin for ChecksPart {
        type Deps = ();
        fn name(&self) -> &str {
            "TestSubmitChecks"
        }
        async fn apply(&self, ctx: &Ctx, (): Self::Deps) -> rutis::Result {
            for (name, check) in &self.entries {
                self.checks.register(ctx, name, check.clone())?;
            }
            Ok(())
        }
    }

    async fn mount(
        root: &Ctx,
        checks: &Arc<SubmitChecks>,
        entries: Vec<(&'static str, Arc<dyn CheckSubmission>)>,
    ) -> FiberView {
        let part = root.plugin(ChecksPart {
            checks: checks.clone(),
            entries,
        });
        (&part).await.unwrap();
        assert_eq!(part.state().state, FiberState::Active);
        part
    }

    /// A.6.2: the checks run in name order; the first block answers and the
    /// checks after it are not called.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn checks_run_in_name_order_and_the_first_block_answers() {
        let root = Ctx::root().unwrap();
        let checks = Arc::new(SubmitChecks::default());
        let log = Arc::new(Mutex::new(Vec::new()));
        let part = mount(
            &root,
            &checks,
            vec![
                ("zeta", check(&log, "zeta", proceed(&["z"]))),
                (
                    "alpha",
                    check(&log, "alpha", Answer::Block("no prompts".into())),
                ),
                ("mid", check(&log, "mid", proceed(&["m"]))),
            ],
        )
        .await;
        assert_eq!(
            checks.check(&request(), &CancellationToken::new()).await,
            Ok(SubmitDecision::Block {
                message: "no prompts".into()
            })
        );
        assert_eq!(*log.lock().unwrap(), ["alpha"]);
        part.shutdown().await.unwrap();
        root.shutdown().await.unwrap();
    }

    /// A.6.2: without a block every check's contexts come back, in name
    /// order, and every check is called.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn proceeding_checks_add_their_blocks_in_name_order() {
        let root = Ctx::root().unwrap();
        let checks = Arc::new(SubmitChecks::default());
        let log = Arc::new(Mutex::new(Vec::new()));
        let part = mount(
            &root,
            &checks,
            vec![
                ("zeta", check(&log, "zeta", proceed(&["3"]))),
                ("alpha", check(&log, "alpha", proceed(&["1"]))),
                ("mid", check(&log, "mid", proceed(&["2"]))),
            ],
        )
        .await;
        assert_eq!(
            checks.check(&request(), &CancellationToken::new()).await,
            Ok(SubmitDecision::Proceed {
                blocks: marked(&["1", "2", "3"]),
                warnings: Vec::new(),
            })
        );
        assert_eq!(*log.lock().unwrap(), ["alpha", "mid", "zeta"]);
        part.shutdown().await.unwrap();
        root.shutdown().await.unwrap();
    }

    /// A.6.2: each warning names the check that raised it, and the table keeps
    /// them in name order beside the contexts.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn warnings_name_their_check_in_name_order() {
        let root = Ctx::root().unwrap();
        let checks = Arc::new(SubmitChecks::default());
        let log = Arc::new(Mutex::new(Vec::new()));
        let part = mount(
            &root,
            &checks,
            vec![
                (
                    "zeta",
                    check(&log, "zeta", proceed_with(&[], &["zeta failed"])),
                ),
                (
                    "alpha",
                    check(&log, "alpha", proceed_with(&["1"], &["alpha failed"])),
                ),
            ],
        )
        .await;
        assert_eq!(
            checks.check(&request(), &CancellationToken::new()).await,
            Ok(SubmitDecision::Proceed {
                blocks: marked(&["1"]),
                warnings: vec![
                    SubmitWarning {
                        check: "alpha".into(),
                        message: "alpha failed".into(),
                    },
                    SubmitWarning {
                        check: "zeta".into(),
                        message: "zeta failed".into(),
                    },
                ],
            })
        );
        part.shutdown().await.unwrap();
        root.shutdown().await.unwrap();
    }

    /// A.6.2: a block that is not one runtime marker element is dropped here,
    /// where the registration name is known, and is not a warning: it is a
    /// producer defect, not work the check did not do.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_block_that_is_not_a_marker_is_dropped_and_is_no_warning() {
        let root = Ctx::root().unwrap();
        let checks = Arc::new(SubmitChecks::default());
        let log = Arc::new(Mutex::new(Vec::new()));
        let part = mount(
            &root,
            &checks,
            vec![(
                "alpha",
                check(
                    &log,
                    "alpha",
                    Answer::ProceedWith {
                        blocks: vec!["bare text".into(), marker("kept")],
                        warnings: Vec::new(),
                    },
                ),
            )],
        )
        .await;
        assert_eq!(
            checks.check(&request(), &CancellationToken::new()).await,
            Ok(SubmitDecision::Proceed {
                blocks: marked(&["kept"]),
                warnings: Vec::new(),
            })
        );
        part.shutdown().await.unwrap();
        root.shutdown().await.unwrap();
    }

    /// A.6.2: a check that fails is no opinion; the other checks still run
    /// and the entry proceeds.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_check_that_fails_counts_as_proceed() {
        let root = Ctx::root().unwrap();
        let checks = Arc::new(SubmitChecks::default());
        let log = Arc::new(Mutex::new(Vec::new()));
        let part = mount(
            &root,
            &checks,
            vec![
                ("alpha", check(&log, "alpha", Answer::Fail)),
                ("beta", check(&log, "beta", proceed(&["b"]))),
            ],
        )
        .await;
        assert_eq!(
            checks.check(&request(), &CancellationToken::new()).await,
            Ok(SubmitDecision::Proceed {
                blocks: marked(&["b"]),
                warnings: Vec::new(),
            })
        );
        assert_eq!(*log.lock().unwrap(), ["alpha", "beta"]);
        part.shutdown().await.unwrap();
        root.shutdown().await.unwrap();
    }

    /// A.6.2: a call already interrupted runs no check and reports it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_interrupted_call_runs_no_check() {
        let root = Ctx::root().unwrap();
        let checks = Arc::new(SubmitChecks::default());
        let log = Arc::new(Mutex::new(Vec::new()));
        let part = mount(
            &root,
            &checks,
            vec![("alpha", check(&log, "alpha", proceed(&[])))],
        )
        .await;
        let cancel = CancellationToken::new();
        cancel.cancel();
        assert_eq!(
            checks.check(&request(), &cancel).await,
            Err(CheckInterrupted)
        );
        assert!(log.lock().unwrap().is_empty());
        part.shutdown().await.unwrap();
        root.shutdown().await.unwrap();
    }

    /// A.6.2: interrupting the call while a check runs reaches the check
    /// through its token, stops it and reports the interruption instead of a
    /// proceed.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_interrupted_call_stops_a_running_check() {
        let root = Ctx::root().unwrap();
        let checks = Arc::new(SubmitChecks::default());
        let log = Arc::new(Mutex::new(Vec::new()));
        let entered = Arc::new(Notify::new());
        let cancelled = Arc::new(Mutex::new(false));
        let part = mount(
            &root,
            &checks,
            vec![(
                "alpha",
                check(
                    &log,
                    "alpha",
                    Answer::Gate {
                        entered: entered.clone(),
                        cancelled: cancelled.clone(),
                    },
                ),
            )],
        )
        .await;
        let cancel = CancellationToken::new();
        let running = tokio::spawn({
            let checks = checks.clone();
            let cancel = cancel.clone();
            async move { checks.check(&request(), &cancel).await }
        });
        entered.notified().await;
        cancel.cancel();
        let outcome = tokio::time::timeout(std::time::Duration::from_secs(5), running)
            .await
            .expect("the interrupted call did not return");
        assert_eq!(outcome.unwrap(), Err(CheckInterrupted));
        assert!(
            *cancelled.lock().unwrap(),
            "the check did not see its token cancelled"
        );
        part.shutdown().await.unwrap();
        root.shutdown().await.unwrap();
    }

    /// A.6.2: a name belongs to one check; a second registration of the same
    /// name fails, and the name is free once that part unloads.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_second_check_under_a_name_fails_until_its_part_unloads() {
        struct DuplicatePart {
            checks: Arc<SubmitChecks>,
            second: Arc<Mutex<Option<bool>>>,
        }
        impl Plugin for DuplicatePart {
            type Deps = ();
            fn name(&self) -> &str {
                "DuplicateChecks"
            }
            async fn apply(&self, ctx: &Ctx, (): Self::Deps) -> rutis::Result {
                let check: Arc<dyn CheckSubmission> = Arc::new(TestCheck {
                    label: "dup",
                    log: Arc::new(Mutex::new(Vec::new())),
                    answer: proceed(&[]),
                });
                self.checks.register(ctx, "dup", check.clone())?;
                *self.second.lock().unwrap() =
                    Some(self.checks.register(ctx, "dup", check).is_err());
                Ok(())
            }
        }
        let root = Ctx::root().unwrap();
        let checks = Arc::new(SubmitChecks::default());
        let second = Arc::new(Mutex::new(None));
        let part = root.plugin(DuplicatePart {
            checks: checks.clone(),
            second: second.clone(),
        });
        (&part).await.unwrap();
        assert_eq!(
            *second.lock().unwrap(),
            Some(true),
            "a second duplicate name registered"
        );
        part.shutdown().await.unwrap();

        // The unloaded part's registration is withdrawn, so the name is free.
        let log = Arc::new(Mutex::new(Vec::new()));
        let again = mount(
            &root,
            &checks,
            vec![("dup", check(&log, "dup", proceed(&[])))],
        )
        .await;
        assert_eq!(
            checks.check(&request(), &CancellationToken::new()).await,
            Ok(SubmitDecision::Proceed {
                blocks: Vec::new(),
                warnings: Vec::new(),
            })
        );
        assert_eq!(*log.lock().unwrap(), ["dup"]);
        again.shutdown().await.unwrap();
        root.shutdown().await.unwrap();
    }

    /// A.6.2: unloading the registering part withdraws its checks; the entry
    /// then writes unchecked.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_unloaded_part_withdraws_its_checks() {
        let root = Ctx::root().unwrap();
        let checks = Arc::new(SubmitChecks::default());
        let log = Arc::new(Mutex::new(Vec::new()));
        let part = mount(
            &root,
            &checks,
            vec![(
                "alpha",
                check(&log, "alpha", Answer::Block("no prompts".into())),
            )],
        )
        .await;
        assert_eq!(
            checks.check(&request(), &CancellationToken::new()).await,
            Ok(SubmitDecision::Block {
                message: "no prompts".into()
            })
        );
        part.shutdown().await.unwrap();
        assert_eq!(
            checks.check(&request(), &CancellationToken::new()).await,
            Ok(SubmitDecision::Proceed {
                blocks: Vec::new(),
                warnings: Vec::new(),
            })
        );
        assert_eq!(
            *log.lock().unwrap(),
            ["alpha"],
            "the withdrawn check still ran"
        );
        root.shutdown().await.unwrap();
    }
}
