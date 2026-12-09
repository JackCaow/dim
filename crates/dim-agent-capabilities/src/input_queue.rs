mod face;
mod ios_execution;
pub(crate) use ios_execution::read_configuration;
mod pending;
mod recovery;

use crate::{
    host::{HostFuture, ProviderConnectionResolver, SessionFiles},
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

#[derive(Debug, Clone)]
enum Decision {
    Apply(InputAppliedData),
    Delete(String, Option<InputMessageData>),
    Authorize(String, IosExecutionPolicy, CancellationToken),
    RejectExecution(String, InputDeletionReason),
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "camelCase")]
pub enum Withdrawal {
    Deleted { sequence: u64 },
    NotHeld,
}

type WithdrawalAnswer = (Withdrawal, Option<Arc<AgentEvent>>);
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WithdrawalOutcome {
    #[serde(flatten)]
    pub withdrawal: Withdrawal,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub replacement: Option<Arc<AgentEvent>>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub warnings: Vec<SubmitWarning>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct InputUpdateRequest {
    pub input_id: String,
    pub user: UserInput,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "camelCase")]
pub enum InputUpdate {
    #[serde(rename_all = "camelCase")]
    Updated {
        input_id: String,
        sequence: u64,
    },
    NotHeld,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct InputUpdateOutcome {
    #[serde(flatten)]
    pub update: InputUpdate,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub warnings: Vec<SubmitWarning>,
}

struct Entry {
    id: String,
    sequence: u64,
    kind: EntryKind,
}
enum EntryKind {
    Input {
        mode: InputMode,
        released: bool,
        ios_policy: Option<IosExecutionPolicy>,
    },
    Handover {
        turn_id: String,
    },
}
#[derive(Default)]
enum TurnSlot {
    #[default]
    Idle,
    Starting,
    Open(String),
}

impl TurnSlot {
    fn is_idle(&self) -> bool {
        matches!(self, Self::Idle)
    }

    fn is_open_id(&self, turn_id: &str) -> bool {
        matches!(self, Self::Open(open) if open == turn_id)
    }
}

#[derive(Default)]
struct QueueState {
    entries: Vec<Entry>,
    queued: usize,
    turn: TurnSlot,
    authorizing: Option<(String, CancellationToken)>,
}
impl QueueState {
    fn step(&mut self, event: &AgentEvent) -> Vec<Decision> {
        match &event.kind {
            EventKind::InputMessage(data) => self.input(
                &event.id,
                event.sequence,
                data.effective_mode(),
                data.handover
                    .as_ref()
                    .map(|handover| handover.turn_id.as_str()),
                data.ios_execution_policy.clone(),
            ),
            EventKind::TurnStart(data) => {
                self.cancel_authorization();
                self.turn = TurnSlot::Open(data.turn_id.clone());
                Vec::new()
            }
            EventKind::StopInterrupt(_) => {
                self.cancel_authorization();
                if matches!(self.turn, TurnSlot::Starting) {
                    self.turn = TurnSlot::Idle;
                }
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
        sequence: u64,
        mode: InputMode,
        handover: Option<&str>,
        ios_policy: Option<IosExecutionPolicy>,
    ) -> Vec<Decision> {
        if let Some(turn_id) = handover {
            if !self.turn.is_open_id(turn_id) {
                return vec![Decision::Delete(id.to_owned(), None)];
            }
            self.entries.push(Entry {
                id: id.to_owned(),
                sequence,
                kind: EntryKind::Handover {
                    turn_id: turn_id.to_owned(),
                },
            });
            return Vec::new();
        }
        self.queued += 1;
        self.entries.push(Entry {
            id: id.to_owned(),
            sequence,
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
        self.turn = TurnSlot::Idle;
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
        if !self.turn.is_idle() || self.authorizing.is_some() {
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
        if self.turn.is_idle() && mode != InputMode::Append {
            self.turn = TurnSlot::Starting;
        }
        vec![Decision::Apply(InputAppliedData {
            input_id: entry.id.clone(),
            mode: Some(mode),
            ios_execution: None,
        })]
    }
    fn held_queue_suffix(&self, id: &str) -> Result<Option<Vec<(String, u64)>>> {
        let Some(index) = self.entries.iter().position(|entry| {
            entry.id == id
                && matches!(
                    entry.kind,
                    EntryKind::Input {
                        mode: InputMode::Queue,
                        released: false,
                        ..
                    }
                )
        }) else {
            return Ok(None);
        };
        let mut suffix = Vec::new();
        for entry in &self.entries[index..] {
            if let EntryKind::Input {
                mode: InputMode::Queue,
                released: false,
                ios_policy,
            } = &entry.kind
            {
                if ios_policy.is_some() {
                    return Err(AgentError::InputBlocked(
                        "This edit would replace a queued iOS input and invalidate its receipt."
                            .into(),
                    ));
                }
                suffix.push((entry.id.clone(), entry.sequence));
            }
        }
        Ok(Some(suffix))
    }
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct PendingRequest {
    pub input_id: String,
    #[serde(default)]
    pub published_cutoff: Option<u64>,
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PendingReply {
    pub pending: bool,
}

pub struct InputQueue {
    state: Mutex<QueueState>,
    observable: Arc<StateCell<InputSnapshot>>,
    pending_snapshot: Mutex<Option<(u64, usize)>>,
    timeline: Arc<Timeline>,
    dispatcher: Arc<Dispatcher>,
    answers: Mutex<HashMap<u64, Option<(u64, WithdrawalAnswer)>>>,
    answered: tokio::sync::Notify,
    update_gate: tokio::sync::Mutex<()>,
    lifecycle: CancellationToken,
    branch: Arc<BranchLifecycle>,
    tasks: TaskTracker,
    resolver: Option<Arc<ProviderConnectionResolver>>,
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
    pub async fn withdraw(&self, command: InputWithdrawData) -> Result<WithdrawalOutcome> {
        self.withdraw_outcome(command).await
    }

    pub async fn update(&self, request: InputUpdateRequest) -> Result<InputUpdateOutcome> {
        self.update_outcome(request).await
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
    async fn on_event(self: &Arc<Self>, event: Arc<AgentEvent>) -> Result<()> {
        if matches!(
            event.kind,
            EventKind::InputApplied(_) | EventKind::InputDeleted(_)
        ) {
            self.publish_ready(&mut self.pending_snapshot.lock().unwrap());
            return Ok(());
        }
        let restored = if matches!(
            &event.kind,
            EventKind::InputWithdraw(InputWithdrawData { steer: Some(_), .. })
        ) {
            let mut owned = (*event).clone();
            if let EventKind::InputWithdraw(InputWithdrawData {
                steer: Some(candidate),
                ..
            }) = &mut owned.kind
            {
                self.restore_candidate(&owned.id, owned.sequence, candidate)
                    .await?;
            }
            Some(owned)
        } else {
            None
        };
        let event = restored.as_ref().unwrap_or(event.as_ref());
        let mut state = self.state.lock().unwrap();
        let decisions = state.step(event);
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

    async fn wait_dispatched(&self, through: u64) -> Result<()> {
        let short = || {
            self.dispatcher
                .dispatch()
                .failure
                .map(AgentError::from)
                .or_else(|| self.timeline.failure().map(AgentError::from))
                .unwrap_or_else(|| AgentError::Closed("InputQueue".into()))
        };
        tokio::select! {
            result = self.dispatcher.reached(through) => match result {
                Ok(()) => Ok(()),
                Err(fault) => Err(AgentError::from(fault)),
            },
            _ = self.lifecycle.cancelled() => match self.dispatcher.sequence() >= through {
                true => Ok(()),
                false => Err(short()),
            },
        }
    }

    async fn run_submit_checks(
        &self,
        entry: SubmitEntry,
        mode: InputMode,
        user: &mut Option<UserInput>,
    ) -> Result<Vec<SubmitWarning>> {
        let check = SubmitCheckRequest {
            entry,
            branch_id: self.timeline.branch_id(),
            user: user.clone(),
            mode,
        };
        let call = self.scope.call(dim_agent_runtime::SessionCall::new(
            "submitChecksFace",
            "check",
            vec![
                serde_json::to_value(&check)
                    .map_err(|error| AgentError::fault("InputQueue", error.to_string()))?,
            ],
        ));
        let reply = tokio::select! {
            biased;
            _ = self.lifecycle.cancelled() => return Err(AgentError::Closed("InputQueue".into())),
            reply = call => reply?,
        };
        match serde_json::from_value(reply.unwrap_or_default())
            .map_err(|error| AgentError::fault("InputQueue", error.to_string()))?
        {
            SubmitDecision::Block { message } => Err(AgentError::InputBlocked(message)),
            SubmitDecision::Proceed { blocks, warnings } => {
                append_blocks(user, blocks);
                Ok(warnings)
            }
        }
    }

    async fn update_outcome(&self, request: InputUpdateRequest) -> Result<InputUpdateOutcome> {
        if request.input_id.is_empty() {
            return Err(AgentError::InvalidInput("inputId must not be empty".into()));
        }
        if !request.user.has_operator_content() {
            return Err(AgentError::InvalidInput(
                "user input content must not be empty".into(),
            ));
        }
        let candidate = InputMessageData {
            user: Some(request.user),
            mode: Some(InputMode::Queue),
            ..Default::default()
        };
        candidate
            .validate()
            .map_err(|reason| AgentError::InvalidInput(reason.into()))?;
        let mut updated_user = candidate.user;

        let _guard = tokio::select! {
            biased;
            _ = self.lifecycle.cancelled() => return Err(AgentError::Closed("InputQueue".into())),
            guard = self.update_gate.lock() => guard,
        };

        self.wait_dispatched(self.timeline.sequence()).await?;
        let target_sequence = {
            let state = self.state.lock().unwrap();
            let Some(suffix) = state.held_queue_suffix(&request.input_id)? else {
                return Ok(InputUpdateOutcome {
                    update: InputUpdate::NotHeld,
                    warnings: Vec::new(),
                });
            };
            suffix[0].1
        };
        let target_original = self
            .load_original(&request.input_id, target_sequence)
            .await?;
        if !target_original
            .user
            .as_ref()
            .is_some_and(UserInput::has_operator_content)
        {
            return Err(AgentError::InvalidInput(
                "cannot update a non-operator input".into(),
            ));
        }
        let mut loaded = HashMap::from([(request.input_id.clone(), target_original)]);

        let warnings = self
            .run_submit_checks(SubmitEntry::Submit, InputMode::Queue, &mut updated_user)
            .await?;

        let mut cutoff = self.timeline.sequence();
        let (new_id, new_sequence, last_sequence) = loop {
            self.wait_dispatched(cutoff).await?;
            let missing: Vec<(String, u64)> = {
                let state = self.state.lock().unwrap();
                let Some(suffix) = state.held_queue_suffix(&request.input_id)? else {
                    return Ok(InputUpdateOutcome {
                        update: InputUpdate::NotHeld,
                        warnings: Vec::new(),
                    });
                };
                suffix
                    .into_iter()
                    .filter(|(id, _)| !loaded.contains_key(id))
                    .collect()
            };
            for (id, sequence) in missing {
                let original = self.load_original(&id, sequence).await?;
                loaded.insert(id, original);
            }

            let mut state = self.state.lock().unwrap();
            let Some(suffix) = state.held_queue_suffix(&request.input_id)? else {
                return Ok(InputUpdateOutcome {
                    update: InputUpdate::NotHeld,
                    warnings: Vec::new(),
                });
            };
            if suffix.iter().any(|(id, _)| !loaded.contains_key(id)) {
                continue;
            }

            let mut deleted_ids = Vec::with_capacity(suffix.len());
            let mut drafts = Vec::with_capacity(suffix.len() * 2);
            for (index, (id, _)) in suffix.into_iter().enumerate() {
                let original = loaded.get(&id).expect("loaded held input");
                if index == 0 {
                    deleted_ids.push(id);
                    drafts.push(
                        EventKind::InputMessage(InputMessageData {
                            submission_id: None,
                            user: updated_user.clone(),
                            blocks: original.blocks.clone(),
                            mode: Some(InputMode::Queue),
                            web_search: original.web_search,
                            ios_execution_policy: None,
                            handover: None,
                        })
                        .into(),
                    );
                } else if original
                    .user
                    .as_ref()
                    .is_some_and(UserInput::has_operator_content)
                {
                    deleted_ids.push(id);
                    drafts.push(
                        EventKind::InputMessage(InputMessageData {
                            submission_id: None,
                            user: original.user.clone(),
                            blocks: original.blocks.clone(),
                            mode: Some(InputMode::Queue),
                            web_search: original.web_search,
                            ios_execution_policy: None,
                            handover: None,
                        })
                        .into(),
                    );
                }
            }
            for input_id in &deleted_ids {
                drafts.push(
                    EventKind::InputDeleted(InputDeletedData {
                        input_id: input_id.clone(),
                        reason: None,
                    })
                    .into(),
                );
            }
            let Some(events) = self
                .timeline
                .append_batch_if_inputs_unchanged_since(drafts, cutoff)?
            else {
                cutoff = self.timeline.committed();
                continue;
            };
            let removed: std::collections::HashSet<&str> =
                deleted_ids.iter().map(String::as_str).collect();
            state
                .entries
                .retain(|entry| !removed.contains(entry.id.as_str()));
            state.queued -= deleted_ids.len();
            let replacement = &events[0];
            let last = events.last().expect("nonempty update batch").sequence;
            break (replacement.id.clone(), replacement.sequence, last);
        };

        let unknown = || {
            AgentError::PublicationUnknown(format!(
                "update {last_sequence} was accepted, but its outcome was not published; check the input after recovery"
            ))
        };
        tokio::select! {
            result = self.timeline.published(last_sequence) => {
                if result.is_err() {
                    return Err(unknown());
                }
            }
            _ = self.lifecycle.cancelled() => {
                if self.timeline.sequence() < last_sequence {
                    return Err(unknown());
                }
            }
        }
        let _ = self.wait_dispatched(last_sequence).await;
        Ok(InputUpdateOutcome {
            update: InputUpdate::Updated {
                input_id: new_id,
                sequence: new_sequence,
            },
            warnings,
        })
    }

    async fn withdraw_outcome(&self, mut request: InputWithdrawData) -> Result<WithdrawalOutcome> {
        let mut warnings = Vec::new();
        if let Some(steer) = request.steer.as_mut() {
            steer
                .validate()
                .map_err(|reason| AgentError::InvalidInput(reason.into()))?;
            warnings = self
                .run_submit_checks(SubmitEntry::Steer, InputMode::Steer, &mut steer.user)
                .await?;
        }
        let (withdrawal, replacement) = self.withdraw_commit(request).await?;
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
        loop {
            let answered = self.answered.notified();
            tokio::pin!(answered);
            answered.as_mut().enable();
            let waiting_publish = {
                let answers = self.answers.lock().unwrap();
                match answers.get(&sequence) {
                    Some(Some((published, answer)))
                        if answer.1.is_some() || self.timeline.sequence() >= *published =>
                    {
                        return Ok(answer.clone());
                    }
                    Some(Some((published, answer))) => Some((*published, answer.clone())),
                    _ => None,
                }
            };
            if let Some((published, answer)) = waiting_publish {
                tokio::select! {
                    result = self.timeline.published(published) => match result {
                        Ok(()) => return Ok(answer),
                        Err(_) => return Err(unknown()),
                    },
                    _ = self.lifecycle.cancelled() => {
                        return Err(unknown());
                    }
                }
            }
            if self.timeline.failure().is_some() {
                return Err(unknown());
            }
            tokio::select! {
                _ = answered => {}
                result = self.timeline.published(u64::MAX) => {
                    if result.is_err() {
                        return Err(unknown());
                    }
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
                update_gate: tokio::sync::Mutex::new(()),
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
                        Box::pin(async move { owner.on_event(event).await })
                    }),
                )
                .await?;
            ctx.provide_at(self.state.clone(), queue.observable.clone())?;
            ctx.provide_at(
                rutis::host::Key::<InputQueue>::of().instance(rutis::host::CtxHost::instance(ctx)),
                queue.clone(),
            )?;
            ctx.provide_at(self.queue.clone(), queue)?;
            Ok(Effect::Done)
        })
    }
}

pub const INPUT_METHODS: &str = "session.input";

#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum SubmitEntry {
    Submit,
    Branch,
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

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SubmitCheckRequest {
    pub entry: SubmitEntry,
    pub branch_id: String,
    pub user: Option<UserInput>,
    pub mode: InputMode,
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(tag = "kind", rename_all = "camelCase")]
pub enum SubmitCheckReply {
    Proceed {
        blocks: Vec<String>,
        warnings: Vec<String>,
    },
    Block {
        message: String,
    },
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(tag = "kind", rename_all = "camelCase")]
pub enum SubmitDecision {
    Proceed {
        blocks: Vec<String>,
        warnings: Vec<SubmitWarning>,
    },
    Block {
        message: String,
    },
}

#[derive(Clone)]
pub struct SubmitChecksFace(Arc<SubmitChecks>);

#[rutis::service(name = "submitChecksFace")]
impl SubmitChecksFace {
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

pub trait CheckSubmission: Send + Sync + 'static {
    fn check(
        &self,
        request: SubmitCheckRequest,
        cancel: CancellationToken,
    ) -> HostFuture<'_, SubmitCheckReply>;
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CheckInterrupted;

#[derive(Clone, Default)]
pub struct SubmitChecks {
    checks: Arc<Registrations<Arc<dyn CheckSubmission>>>,
}
impl SubmitChecks {
    pub fn register(
        &self,
        ctx: &Ctx,
        name: &str,
        check: Arc<dyn CheckSubmission>,
    ) -> std::result::Result<(), Error> {
        self.checks.register(ctx, name, check).map(|_| ())
    }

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

pub fn append_blocks(user: &mut Option<UserInput>, blocks: Vec<String>) {
    let Some(user) = user.as_mut().filter(|user| user.has_operator_content()) else {
        if !blocks.is_empty() {
            tracing::warn!("submit check contexts dropped: the input has no operator content");
        }
        return;
    };
    for text in blocks {
        if !markup::runtime_context(user.content.len(), &text) {
            tracing::warn!("submit check context dropped: it is not a runtime marker element");
            continue;
        }
        user.content.push(ContentBlock::Text { text });
    }
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct UpdateParams {
    #[serde(rename = "sessionId")]
    _session_id: String,
    branch_id: String,
    input_id: String,
    user: UserInput,
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct WithdrawParams {
    #[serde(rename = "sessionId")]
    _session_id: String,
    branch_id: String,
    input_id: String,
    #[serde(default)]
    reason: Option<String>,
    #[serde(default)]
    steer: Option<UserInput>,
    #[serde(default, deserialize_with = "crate::host::optional_non_null")]
    steer_sequence: Option<u64>,
}

pub struct InputMethodsPlugin {
    session: rutis::host::InstanceId,
    tree: Key<TimelineTree>,
    scope: Key<SessionScope>,
    methods: Key<SessionMethods>,
    checks: Key<SubmitChecks>,
    files: Option<Key<SessionFiles>>,
}
impl InputMethodsPlugin {
    pub fn new(names: &Names<'_>) -> std::result::Result<Self, Error> {
        Ok(Self {
            session: names.instance(dim_agent_runtime::SESSION_GROUP)?,
            tree: names.key()?,
            scope: names.key()?,
            methods: names.key()?,
            checks: names.key()?,
            files: names
                .registered::<SessionFiles>()
                .then(|| names.key())
                .transpose()?,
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
            let files = self.files.as_ref().and_then(|key| ctx.get_at(key));
            let checks = Arc::new(SubmitChecks::default());
            ctx.provide_at(self.checks.clone(), checks.clone())?;
            ctx.provide_at(
                rutis::host::Key::<SubmitChecksFace>::of().instance(self.session),
                Arc::new(SubmitChecksFace(checks.clone())),
            )?;
            ctx.provide_at::<dyn rutis_bridge::session::HostDispatch>(
                rutis_bridge::session::host_key_in("submitChecks", self.session),
                checks.clone(),
            )?;
            SessionMethods::register_handler(
                &methods,
                ctx,
                INPUT_METHODS,
                vec![
                    MethodDecl::new("session.input.withdraw", true, Interruption::Report),
                    MethodDecl::new("session.input.update", true, Interruption::Report),
                    MethodDecl::new("session.input.pending", false, Interruption::Report),
                ],
                Arc::new(move |call, cancel, _| {
                    let MethodCall {
                        method,
                        params: value,
                        ..
                    } = call;
                    let tree = tree.clone();
                    let scope = scope.clone();
                    let files = files.clone();
                    Box::pin(async move {
                        if method == "session.input.pending" {
                            return pending::read(&tree, value, &cancel).await;
                        }
                        if method == "session.input.update" {
                            let p: UpdateParams = params(value)?;
                            SessionFiles::validate_uploads(
                                files.as_deref(),
                                &scope.session_id(),
                                &p.user.content,
                                &cancel,
                            )
                            .await?;
                            SessionFiles::validate_images(
                                files.as_deref(),
                                &scope.session_id(),
                                &p.user.content,
                                &cancel,
                            )
                            .await?;
                            let update = scope.line_call(LineCall::new(
                                p.branch_id,
                                "inputQueue",
                                "update",
                                vec![
                                    serde_json::to_value(InputUpdateRequest {
                                        input_id: p.input_id,
                                        user: p.user,
                                    })
                                    .expect("an update request is data"),
                                ],
                            ));
                            let outcome: InputUpdateOutcome = serde_json::from_value(
                                tokio::select! {
                                    biased;
                                    _ = cancel.cancelled() => return Err(RpcError::interrupted()),
                                    reply = update => reply?,
                                }
                                .unwrap_or_default(),
                            )
                            .map_err(|error| RpcError::app(-32603, "update", error.to_string()))?;
                            return reply(outcome);
                        }
                        let p: WithdrawParams = params(value)?;
                        let (user, web_search) = match (p.steer, p.steer_sequence) {
                            (Some(_), Some(_)) => {
                                return Err(RpcError::invalid(
                                    "steer and steerSequence are mutually exclusive",
                                ));
                            }
                            (None, Some(sequence)) => {
                                let original = tokio::select! {
                                    biased;
                                    _ = cancel.cancelled() => return Err(RpcError::interrupted()),
                                    result = pending::original_input(
                                        &tree, &p.branch_id, &p.input_id, sequence,
                                    ) => result?,
                                };
                                (original.user, original.web_search)
                            }
                            (user, None) => (user, None),
                        };
                        if let Some(user) = &user {
                            SessionFiles::validate_uploads(
                                files.as_deref(),
                                &scope.session_id(),
                                &user.content,
                                &cancel,
                            )
                            .await?;
                        }
                        let steer = user.map(|user| InputMessageData {
                            user: Some(user),
                            mode: Some(InputMode::Steer),
                            web_search,
                            ..Default::default()
                        });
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
                                            let _ = result;
                                        }
                                        _ = cancel.cancelled() =>
                                            return Err(RpcError::interrupted()),
                                    }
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
            cancelled: Arc<Mutex<bool>>,
        },
    }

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
    fn proceed(blocks: &[&str]) -> Answer {
        Answer::Proceed(blocks.iter().map(|block| marker(block)).collect())
    }
    fn proceed_with(blocks: &[&str], warnings: &[&str]) -> Answer {
        Answer::ProceedWith {
            blocks: blocks.iter().map(|block| marker(block)).collect(),
            warnings: warnings
                .iter()
                .map(|warning| (*warning).to_owned())
                .collect(),
        }
    }
    fn marker(text: &str) -> String {
        format!("<dim-hooks kind=\"prompt-submit\">{text}</dim-hooks>")
    }
    fn marked(blocks: &[&str]) -> Vec<String> {
        blocks.iter().map(|block| marker(block)).collect()
    }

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
