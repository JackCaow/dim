pub mod read;

use crate::{
    context_policy::{CompactionStep, ContextPolicy, configured_request},
    history::HistoryRenderer,
    host::{
        CompactionStrategyHost, ContextModelHost, HostError, PrepareModelHost, ToolExecutionContext,
    },
    input_queue::read_configuration,
    steer::REPLACED_BY_STEER,
    tool_binding::ToolBinding,
};
use dim_agent_runtime::{
    AgentError, BranchLifecycle, CAPABILITY_RELOADING, Dispatcher, LoopPhase, LoopSnapshot,
    LoopState, Names, QueryComparison, QueryFilter, QueryOperand, QueryOutput, QueryPage,
    QueryPick, QuerySelect, QuerySpec, QueryValue, Result, StateCell, Timeline, TimelineQuery,
    TimelineQueryScope,
};
use dim_agent_types::*;
use futures_util::FutureExt;
use rutis::Ctx;
use rutis::host::{BoxFuture, CtxHost, DynPlugin, Effect, ErrorKind, Key, TypeKey};
use std::collections::{HashMap, HashSet};
use std::num::NonZeroU64;
use std::panic::AssertUnwindSafe;
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicU64, Ordering},
};
use tokio_util::{sync::CancellationToken, task::TaskTracker};

#[derive(PartialEq)]
enum Stage {
    Preparing,
    Model,
    Tools,
}
struct Request {
    id: String,
    stage: Stage,
    calls: Vec<ToolCall>,
    call_event_id: Option<String>,
    source: Option<ContextPrepareData>,
    preparation: Option<CancellationToken>,
    /// Calls of this request in the order they started (`step/tool-use-start`).
    started: Vec<String>,
    /// A steer was consumed while this Loop still owned the request, before
    /// its `context/prepare`: it ends Cancelled instead of being handed over.
    replaced: bool,
    /// The failed request this one continues, when it is the turn's one
    /// continuation: its `context/prepare` carries the attempts and the wait
    /// already spent, so both requests share one retry budget
    /// (model-retry-recovery §6.2).
    chain: Option<FailureChain>,
}
struct Turn {
    id: String,
    /// `turn/start` was dispatched; before that the turn only guards
    /// against a second start and is not published as running.
    opened_at: Option<u64>,
    request: Option<Request>,
    ending: bool,
    interrupted: Option<String>,
    /// Set for a turn rebuilt after a reload: it ends Failed once its
    /// outstanding operations have terminals, and starts no new work.
    failed: Option<String>,
    /// The turn's one automatic continuation is spent. ModelRecovery's
    /// handover continuation and this Loop's continuation for calls that
    /// were never executed are both §6.2 continuations, so they spend the
    /// same slot (model-retry-recovery §6.2). Budget recovery is a separate
    /// contract and does not read it.
    continued: bool,
    /// The chain of a continuation that yielded to a compaction step: the
    /// step's resumption passes it to the request it starts, so the request
    /// the step deferred still spends one retry budget with the request that
    /// failed.
    deferred: Option<FailureChain>,
    ios_execution: Option<IosInputExecution>,
}
/// An applied input waiting for this Loop to consume it.
struct Applied {
    id: String,
    /// Sequence of its `input/applied`.
    sequence: u64,
    mode: InputMode,
    ios_execution: Option<IosInputExecution>,
}
impl Applied {
    fn new(event: &AgentEvent, data: &InputAppliedData) -> Self {
        Self {
            id: data.input_id.clone(),
            sequence: event.sequence,
            mode: data.mode.unwrap_or_default(),
            ios_execution: data.ios_execution.clone(),
        }
    }

    fn fits_turn(&self, authorization: Option<&IosInputExecution>) -> bool {
        match (authorization, &self.ios_execution) {
            (Some(current), Some(input)) => current == input,
            _ => true,
        }
    }
}
/// The one outstanding manual compaction command: written and without a
/// result. Repeated requests join it (`AgentLoop::compact`); deduplication
/// belongs to the interaction boundary, not to a queue of commands.
struct Command {
    sequence: u64,
    /// The Loop has consumed the command; it starts at the next boundary.
    consumed: bool,
    /// The running step's cancellation.
    running: Option<CancellationToken>,
}
#[derive(Default)]
struct CompactionSlot {
    command: Option<Command>,
    /// Why an interrupt cancelled the running step.
    stop_reason: Option<String>,
}
impl CompactionSlot {
    fn running(&self) -> bool {
        self.command
            .as_ref()
            .is_some_and(|command| command.running.is_some())
    }
    /// Consumed and waiting for a boundary.
    fn waiting(&self) -> bool {
        self.command
            .as_ref()
            .is_some_and(|command| command.consumed && command.running.is_none())
    }
}
/// The reason a `context/compact` consumed while another command is
/// outstanding is skipped.
pub const ALREADY_IN_PROGRESS: &str = "a compaction is already in progress";
pub struct AgentLoop {
    turn: Mutex<Option<Turn>>,
    /// Locked after `turn`.
    compaction: Mutex<CompactionSlot>,
    observable: Arc<StateCell<LoopSnapshot>>,
    timeline: Arc<Timeline>,
    /// Sequence of the last `stop/interrupt`. Inputs applied before it that
    /// were not consumed no longer drive a turn by themselves; they join the
    /// next turn that a later input starts.
    interrupted_at: AtomicU64,
    /// Applied inputs not yet consumed, in order. Folded from this Loop's
    /// own events.
    pending: Mutex<Vec<Applied>>,
    /// Inputs this Loop wrote `input/consumed` for, until that event is dispatched.
    claimed: Mutex<HashSet<String>>,
    prepare: Arc<PrepareModelHost>,
    /// Fixes each request's tools; released when its calls settle or its
    /// turn ends.
    binding: Arc<ToolBinding>,
    history: Arc<HistoryRenderer>,
    preparation: Arc<crate::context_preparation::ContextPreparation>,
    /// The Session's guide entries, for the host-prepared path.
    guide: Arc<crate::prompt_guide::GuideEntries>,
    /// This branch's timeline id, which selects the entries in force.
    branch: String,
    session_id: String,
    /// Compaction is bound: budget recovery and manual steps run.
    policy: Option<ContextPolicy>,
    tasks: TaskTracker,
    lifecycle: CancellationToken,
    dispatcher: Arc<Dispatcher>,
}
#[rutis::service]
impl AgentLoop {
    /// [`Self::compact`] for a caller that reaches this line by id.
    pub fn compact_command(&self) -> Result<u64> {
        self.compact_inner()
    }
}

impl AgentLoop {
    fn publish(&self, slot: &Option<Turn>) {
        let open = slot.as_ref().filter(|turn| turn.opened_at.is_some());
        let phase = match slot {
            Some(turn) if turn.interrupted.is_some() => LoopPhase::Stopping,
            Some(turn) if turn.opened_at.is_some() => LoopPhase::Running,
            _ => LoopPhase::Idle,
        };
        self.observable.set(LoopSnapshot {
            phase,
            turn_id: open.map(|turn| turn.id.clone()),
        });
    }
    /// Whether an unclaimed applied input asks to run: a steer or queue
    /// input applied after the last interrupt. Append inputs never drive;
    /// they join whatever request is built next.
    fn driven(&self, authorization: Option<&IosInputExecution>) -> bool {
        let interrupted_at = self.interrupted_at.load(Ordering::Acquire);
        let claimed = self.claimed.lock().unwrap();
        self.pending.lock().unwrap().iter().any(|input| {
            input.mode != InputMode::Append
                && input.sequence > interrupted_at
                && !claimed.contains(&input.id)
                && input.fits_turn(authorization)
        })
    }
    /// The only writer of `context/compact`. With a command outstanding
    /// (written and without a result) it writes nothing and returns that
    /// command's sequence, so every caller waits for the same result;
    /// otherwise it appends the command and returns its sequence.
    fn compact_inner(&self) -> Result<u64> {
        let mut compaction = self.compaction.lock().unwrap();
        if let Some(command) = &compaction.command {
            return Ok(command.sequence);
        }
        let sequence = self
            .timeline
            .append(EventKind::ContextCompact(ContextCompactData {}).into())?
            .sequence;
        compaction.command = Some(Command {
            sequence,
            consumed: false,
            running: None,
        });
        Ok(sequence)
    }
    /// Stops one turn if it is still the open one: commits the same
    /// `stop/interrupt` a stop of the running turn writes, with the same
    /// scope and effect, decided under the lock that opens and closes turns.
    /// A turn that already ended, or an id that is not the open turn's,
    /// writes nothing and answers `None`.
    fn stop_turn_inner(&self, turn_id: &str, reason: String) -> Result<Option<u64>> {
        let slot = self.turn.lock().unwrap();
        if !slot
            .as_ref()
            .is_some_and(|turn| turn.id == turn_id && !turn.ending)
        {
            return Ok(None);
        }
        let interrupt = self.timeline.append(
            EventKind::StopInterrupt(StopInterruptData {
                reason,
                scope: InterruptScope::Turn,
            })
            .into(),
        )?;
        Ok(Some(interrupt.sequence))
    }
    /// Starts a turn when idle and an applied input drives one; nothing
    /// starts while a compaction step runs.
    fn try_start(&self, slot: &mut Option<Turn>) -> Result<()> {
        if slot.is_some() || self.compaction.lock().unwrap().running() {
            return Ok(());
        }
        if !self.driven(None) {
            return Ok(());
        }
        let id = uuid::Uuid::new_v4().to_string();
        *slot = Some(Turn {
            id: id.clone(),
            opened_at: None,
            request: None,
            ending: false,
            interrupted: None,
            failed: None,
            continued: false,
            deferred: None,
            ios_execution: None,
        });
        self.timeline
            .append(EventKind::TurnStart(TurnStartData { turn_id: id }).into())?;
        Ok(())
    }
    fn end(&self, turn: &mut Turn, outcome: TurnOutcome) -> Result<()> {
        let calls = if let Some(request) = turn
            .request
            .as_ref()
            .filter(|request| request.stage == Stage::Tools && request.call_event_id.is_none())
        {
            let mut calls: Vec<&ToolCall> = request.calls.iter().collect();
            let mut starts = HashMap::new();
            for (index, id) in request.started.iter().enumerate() {
                starts.entry(id.as_str()).or_insert(index);
            }
            calls.sort_by_key(|call| starts.get(call.id.as_str()).copied());
            calls.into_iter().map(|call| call.id.clone()).collect()
        } else {
            Vec::new()
        };
        self.settle_turn(turn, outcome, calls)
    }
    fn settle_turn(&self, turn: &mut Turn, outcome: TurnOutcome, calls: Vec<String>) -> Result<()> {
        if turn.ending {
            return Err(AgentError::fault("Loop", "turn ended twice"));
        }
        turn.ending = true;
        let outcome = match &turn.failed {
            Some(error) => TurnOutcome::Failed {
                error: error.clone(),
            },
            None => outcome,
        };
        let mut events = Vec::new();
        if !calls.is_empty() {
            let request = turn
                .request
                .as_ref()
                .expect("undispatched calls belong to a request");
            let reason = match &outcome {
                TurnOutcome::Completed { reason } | TurnOutcome::Cancelled { reason } => reason,
                TurnOutcome::Failed { error } => error,
            };
            events.push(
                EventKind::ToolResult(ToolResultData {
                    turn_id: turn.id.clone(),
                    request_id: request.id.clone(),
                    call_event_id: None,
                    results: calls
                        .into_iter()
                        .map(|call_id| ToolCallResult {
                            call_id,
                            result: ToolResult::error(format!("Tool was not executed: {reason}")),
                        })
                        .collect(),
                })
                .into(),
            );
        }
        events.push(
            EventKind::TurnEnd(TurnEndData {
                turn_id: turn.id.clone(),
                outcome,
            })
            .into(),
        );
        self.timeline.append_batch_registered(events, |_| Ok(()))?;
        Ok(())
    }
    /// A step boundary unless `source` retries a request: a pending
    /// compaction step runs before the next request, which waits for it and
    /// keeps the chain it was started with.
    fn next_model(
        self: &Arc<Self>,
        turn: &mut Turn,
        source: Option<ContextPrepareData>,
        chain: Option<FailureChain>,
        at: u64,
    ) -> Result<()> {
        if let Some(error) = turn.failed.clone() {
            return self.end(turn, TurnOutcome::Failed { error });
        }
        if let Some(reason) = &turn.interrupted {
            return self.end(
                turn,
                TurnOutcome::Cancelled {
                    reason: reason.clone(),
                },
            );
        }
        if source.is_none() && turn.ios_execution.is_none() {
            let mut compaction = self.compaction.lock().unwrap();
            if compaction.running() {
                turn.request = None;
                turn.deferred = chain;
                return Ok(());
            }
            if compaction.waiting() {
                turn.request = None;
                turn.deferred = chain;
                self.start_step(&mut compaction, Some(turn.id.clone()), at);
                return Ok(());
            }
        }
        self.start_request(turn, source, chain)
    }
    /// Starts the waiting step in a tracked task; its result resumes the Loop.
    fn start_step(
        self: &Arc<Self>,
        compaction: &mut CompactionSlot,
        turn_id: Option<String>,
        through: u64,
    ) {
        if self.lifecycle.is_cancelled() {
            return;
        }
        let cancel = self.lifecycle.child_token();
        let command = compaction.command.as_mut().expect("a waiting step");
        command.running = Some(cancel.clone());
        let command = command.sequence;
        compaction.stop_reason = None;
        let owner = self.clone();
        self.tasks.spawn(async move {
            let result = AssertUnwindSafe(owner.run_step(turn_id, command, through, cancel))
                .catch_unwind()
                .await
                .map_err(|panic| AgentError::fault("Loop", dim_agent_runtime::panic_message(panic)))
                .and_then(|result| result);
            if let Err(error) = result {
                owner.dispatcher.fail(error);
            }
        });
    }
    /// Builds the request as a preparation would and runs the one compaction
    /// path. A request that cannot be built ends the command without a start.
    async fn run_step(
        &self,
        turn_id: Option<String>,
        command: u64,
        through: u64,
        cancel: CancellationToken,
    ) -> Result<()> {
        let unstarted = |outcome| {
            self.timeline.append(
                EventKind::ContextCompaction(ContextCompactionData {
                    turn_id: turn_id.clone(),
                    request_id: None,
                    command: Some(command),
                    start: None,
                    through,
                    outcome,
                })
                .into(),
            )?;
            Ok(())
        };
        let failed = |error: String| {
            unstarted(ContextCompactionResult::Failed {
                error,
                diagnostics: None,
            })
        };
        let cancelled = || {
            if self.lifecycle.is_cancelled() {
                return CAPABILITY_RELOADING.to_owned();
            }
            self.compaction
                .lock()
                .unwrap()
                .stop_reason
                .clone()
                .unwrap_or_else(|| "Operation cancelled".to_owned())
        };
        let Some(policy) = &self.policy else {
            return failed("Context compaction is not available".into());
        };
        let (context, history) = self
            .history
            .rendered_context(&self.timeline, through)
            .await?;
        let tool_mode = self.binding.effective_mode();
        let Some(request) = configured_request(
            &crate::context_policy::PolicyContext::from_context(context.clone()),
            &history,
            tool_mode,
        ) else {
            return failed("Context is not configured; adopt a model first".into());
        };
        let view = policy
            .view(
                request,
                crate::context_policy::PolicyContext::from_context(context),
                history,
                through,
                Vec::new(),
            )
            .await
            .map_err(|error| AgentError::fault("Loop", error.to_string()))?;
        let model = match policy
            .resolver
            .resolve(view.prepared.clone(), cancel.clone())
            .await
        {
            Ok(_) | Err(_) if cancel.is_cancelled() => {
                return unstarted(ContextCompactionResult::Cancelled {
                    reason: cancelled(),
                });
            }
            Ok(model) => model,
            Err(error) => return failed(error.to_string()),
        };
        let estimate = ContextPolicy::local_estimate(&view.prepared, model.as_ref());
        policy
            .compact_step(
                CompactionStep {
                    turn_id,
                    request_id: None,
                    command: Some(command),
                    through,
                    trigger: CompactionTrigger::Manual,
                    provider_budget: None,
                },
                &view,
                model,
                &estimate,
                cancel,
                &cancelled,
            )
            .await
            .map_err(|error| match error {
                HostError::Cancelled(reason) => AgentError::Cancelled(reason),
                error => AgentError::fault("Loop", error.to_string()),
            })?;
        Ok(())
    }
    /// Writes the inputs the next request consumes, then its `step/model-start`.
    fn start_request(
        &self,
        turn: &mut Turn,
        source: Option<ContextPrepareData>,
        chain: Option<FailureChain>,
    ) -> Result<()> {
        let mut chosen = Vec::new();
        if source.is_none() {
            let claimed = self.claimed.lock().unwrap();
            let pending = self.pending.lock().unwrap();
            for input in pending.iter().filter(|input| !claimed.contains(&input.id)) {
                if !input.fits_turn(turn.ios_execution.as_ref()) {
                    continue;
                }
                if let Some(authorization) = &input.ios_execution {
                    turn.ios_execution
                        .get_or_insert_with(|| authorization.clone());
                }
                chosen.push(input.id.clone());
            }
        }
        let id = uuid::Uuid::new_v4().to_string();
        let mut events: Vec<EventDraft> = chosen
            .iter()
            .map(|input_id| {
                EventKind::InputConsumed(InputConsumedData {
                    input_id: input_id.clone(),
                })
                .into()
            })
            .collect();
        events.push(
            EventKind::ModelStart(ModelStartData {
                turn_id: turn.id.clone(),
                request_id: id.clone(),
            })
            .into(),
        );
        self.claimed.lock().unwrap().extend(chosen);
        for event in events {
            self.timeline.append(event)?;
        }
        turn.request = Some(Request {
            id,
            stage: Stage::Preparing,
            calls: Vec::new(),
            call_event_id: None,
            source,
            preparation: None,
            started: Vec::new(),
            replaced: false,
            chain,
        });
        Ok(())
    }
    /// An input applied while a turn runs joins it as soon as the request
    /// allows. Every case waits for the request's terminal: a request this
    /// Loop still owns (not yet handed over with `context/prepare`) ends
    /// Cancelled now; one handed over is replaced by its current owner unless
    /// it already received model output; a tool batch carries the input with
    /// its results (ADR agent-029 decision 5).
    fn steer(&self, turn: &mut Turn) {
        if turn.opened_at.is_none()
            || turn.ending
            || turn.interrupted.is_some()
            || turn.failed.is_some()
            || !self.driven(turn.ios_execution.as_ref())
        {
            return;
        }
        let Some(request) = turn
            .request
            .as_mut()
            .filter(|request| request.stage != Stage::Tools)
        else {
            return;
        };
        request.replaced = true;
        if let Some(cancel) = &request.preparation {
            cancel.cancel();
        }
    }
    async fn rebuild(&self) -> Result<u64> {
        let through = self.timeline.committed();
        let equal = |path: &str, value: serde_json::Value| QueryFilter::Compare {
            left: QueryOperand::Field { path: path.into() },
            comparison: QueryComparison::Eq,
            right: QueryOperand::Value { value },
        };
        let related = |inner: &str, outer: &str| QueryFilter::Compare {
            left: QueryOperand::Field { path: inner.into() },
            comparison: QueryComparison::Eq,
            right: QueryOperand::Outer { path: outer.into() },
        };
        let current = |handover| QueryFilter::And {
            conditions: vec![
                equal("kind", "input/message".into()),
                if handover {
                    QueryFilter::Present {
                        value: QueryOperand::Field {
                            path: "data.handover".into(),
                        },
                    }
                } else {
                    QueryFilter::Not {
                        condition: Box::new(QueryFilter::Present {
                            value: QueryOperand::Field {
                                path: "data.handover".into(),
                            },
                        }),
                    }
                },
                QueryFilter::Not {
                    condition: Box::new(QueryFilter::Exists {
                        condition: Box::new(QueryFilter::And {
                            conditions: vec![
                                QueryFilter::In {
                                    value: QueryOperand::Field {
                                        path: "kind".into(),
                                    },
                                    values: vec!["input/consumed".into(), "input/deleted".into()],
                                },
                                related("data.input_id", "id"),
                            ],
                        }),
                    }),
                },
            ],
        };
        let mut query = TimelineQuery {
            scope: TimelineQueryScope::Branch,
            from: None,
            through: Some(through),
            include_publishing: true,
            query: QuerySpec {
                filter: Some(QueryFilter::Or {
                    conditions: vec![current(false), current(true)],
                }),
                select: QuerySelect::Fields {
                    fields: vec!["id".into()],
                },
                group_by: vec![],
                pick: None,
                order_by: vec![],
            },
            page: Some(QueryPage {
                limit: NonZeroU64::new(256).unwrap(),
                after: None,
            }),
        };
        let mut pending = Vec::new();
        loop {
            let reply = self.timeline.query(query.clone()).await?;
            let QueryOutput::Rows { rows } = reply.result else {
                unreachable!("Loop selects applied input fields")
            };
            let ids = rows
                .into_iter()
                .map(|row| {
                    let [QueryValue::Value { value }] = <[_; 1]>::try_from(row.values).unwrap()
                    else {
                        unreachable!("current input identity")
                    };
                    value
                })
                .collect::<Vec<_>>();
            let no_inputs = ids.is_empty();
            let mut applied = query.clone();
            applied.query.filter = Some(QueryFilter::And {
                conditions: vec![
                    equal("kind", "input/applied".into()),
                    QueryFilter::In {
                        value: QueryOperand::Field {
                            path: "data.input_id".into(),
                        },
                        values: ids,
                    },
                ],
            });
            applied.query.select = QuerySelect::Fields {
                fields: vec![
                    "data.input_id".into(),
                    "data.mode".into(),
                    "position.sequence".into(),
                    "data.ios_execution".into(),
                ],
            };
            applied.page.as_mut().unwrap().after = None;
            let rows = if no_inputs {
                Vec::new()
            } else {
                let QueryOutput::Rows { rows } = self.timeline.query(applied).await?.result else {
                    unreachable!("applied input fields")
                };
                rows
            };
            for row in rows {
                let Ok(
                    [
                        QueryValue::Value {
                            value: serde_json::Value::String(id),
                        },
                        mode,
                        QueryValue::Value {
                            value: serde_json::Value::Number(sequence),
                        },
                        ios_execution,
                    ],
                ) = <[_; 4]>::try_from(row.values)
                else {
                    return Err(AgentError::fault(
                        "Loop",
                        "an applied input has no identity or sequence",
                    ));
                };
                let mode = match mode {
                    QueryValue::Missing => InputMode::default(),
                    QueryValue::Value { value } => serde_json::from_value(value)
                        .map_err(|error| AgentError::fault("Loop", error.to_string()))?,
                    QueryValue::Elements { .. } => unreachable!("an applied input mode is scalar"),
                };
                let ios_execution = match ios_execution {
                    QueryValue::Missing => None,
                    QueryValue::Value { value } => Some(
                        serde_json::from_value(value)
                            .map_err(|error| AgentError::fault("Loop", error.to_string()))?,
                    ),
                    QueryValue::Elements { .. } => {
                        unreachable!("an input's authorization is an object")
                    }
                };
                pending.push(Applied {
                    id,
                    mode,
                    ios_execution,
                    sequence: sequence
                        .as_u64()
                        .expect("applied sequences are unsigned integers"),
                });
            }
            let Some(next) = reply.next else {
                break;
            };
            query.page.as_mut().expect("pending inputs are paged").after = Some(next);
        }
        pending.sort_by_key(|input| input.sequence);
        *self.pending.lock().unwrap() = pending;
        query
            .page
            .as_mut()
            .expect("control queries are paged")
            .after = None;
        query.query.pick = Some(QueryPick::Last);
        query.query.filter = Some(equal("kind", "stop/interrupt".into()));
        query.query.select = QuerySelect::Fields {
            fields: vec!["position.sequence".into()],
        };
        let reply = self.timeline.query(query.clone()).await?;
        let QueryOutput::Rows { rows } = reply.result else {
            unreachable!("Loop selects the last interrupt position")
        };
        if let Some(row) = rows.into_iter().next() {
            let [
                QueryValue::Value {
                    value: serde_json::Value::Number(sequence),
                },
            ] = row.values.as_slice()
            else {
                return Err(AgentError::fault("Loop", "an interrupt has no sequence"));
            };
            self.interrupted_at.store(
                sequence
                    .as_u64()
                    .expect("interrupt sequences are unsigned integers"),
                Ordering::Release,
            );
        }
        query.query.pick = None;
        query.query.select = QuerySelect::Fields {
            fields: [
                "kind",
                "position.sequence",
                "data.command",
                "data.turn_id",
                "data.through",
            ]
            .map(String::from)
            .to_vec(),
        };
        query.query.filter = Some(QueryFilter::Or {
            conditions: vec![
                QueryFilter::And {
                    conditions: vec![
                        equal("kind", "context/compaction-start".into()),
                        QueryFilter::Present {
                            value: QueryOperand::Field {
                                path: "data.command".into(),
                            },
                        },
                        QueryFilter::Not {
                            condition: Box::new(QueryFilter::Exists {
                                condition: Box::new(QueryFilter::And {
                                    conditions: vec![
                                        equal("kind", "context/compaction".into()),
                                        related("data.start", "position.sequence"),
                                    ],
                                }),
                            }),
                        },
                    ],
                },
                QueryFilter::And {
                    conditions: vec![
                        equal("kind", "context/compact".into()),
                        QueryFilter::Not {
                            condition: Box::new(QueryFilter::Exists {
                                condition: Box::new(QueryFilter::And {
                                    conditions: vec![
                                        QueryFilter::In {
                                            value: QueryOperand::Field {
                                                path: "kind".into(),
                                            },
                                            values: vec![
                                                "context/compaction".into(),
                                                "context/compaction-start".into(),
                                            ],
                                        },
                                        related("data.command", "position.sequence"),
                                    ],
                                }),
                            }),
                        },
                    ],
                },
            ],
        });
        loop {
            let reply = self.timeline.query(query.clone()).await?;
            let QueryOutput::Rows { rows } = reply.result else {
                unreachable!("Loop selects unsettled compaction fields")
            };
            for row in rows {
                let Ok(
                    [
                        QueryValue::Value {
                            value: serde_json::Value::String(kind),
                        },
                        QueryValue::Value {
                            value: serde_json::Value::Number(sequence),
                        },
                        command,
                        turn_id,
                        boundary,
                    ],
                ) = <[_; 5]>::try_from(row.values)
                else {
                    return Err(AgentError::fault(
                        "Loop",
                        "a compaction operation has no kind or sequence",
                    ));
                };
                let sequence = sequence
                    .as_u64()
                    .expect("compaction sequences are unsigned integers");
                let (turn_id, command, start, boundary) = if kind == "context/compact" {
                    (None, sequence, None, sequence)
                } else {
                    let (
                        QueryValue::Value {
                            value: serde_json::Value::Number(command),
                        },
                        QueryValue::Value {
                            value: serde_json::Value::Number(boundary),
                        },
                    ) = (command, boundary)
                    else {
                        return Err(AgentError::fault(
                            "Loop",
                            "a manual compaction has no command or boundary",
                        ));
                    };
                    let turn_id = match turn_id {
                        QueryValue::Missing => None,
                        QueryValue::Value {
                            value: serde_json::Value::String(id),
                        } => Some(id),
                        _ => {
                            return Err(AgentError::fault(
                                "Loop",
                                "a compaction turn identity must be a string",
                            ));
                        }
                    };
                    (
                        turn_id,
                        command
                            .as_u64()
                            .expect("command sequences are unsigned integers"),
                        Some(sequence),
                        boundary
                            .as_u64()
                            .expect("compaction boundaries are unsigned integers"),
                    )
                };
                self.timeline.append(
                    EventKind::ContextCompaction(ContextCompactionData {
                        turn_id,
                        request_id: None,
                        command: Some(command),
                        start,
                        through: boundary,
                        outcome: ContextCompactionResult::Cancelled {
                            reason: CAPABILITY_RELOADING.into(),
                        },
                    })
                    .into(),
                )?;
            }
            let Some(next) = reply.next else {
                break;
            };
            query
                .page
                .as_mut()
                .expect("compaction operations are paged")
                .after = Some(next);
        }
        query
            .page
            .as_mut()
            .expect("turn control queries are paged")
            .after = None;
        query.query.pick = Some(QueryPick::Last);
        query.query.filter = Some(QueryFilter::In {
            value: QueryOperand::Field {
                path: "kind".into(),
            },
            values: vec!["turn/start".into(), "turn/end".into()],
        });
        query.query.select = QuerySelect::Fields {
            fields: vec![
                "kind".into(),
                "data.turn_id".into(),
                "position.sequence".into(),
            ],
        };
        let reply = self.timeline.query(query.clone()).await?;
        let QueryOutput::Rows { rows } = reply.result else {
            unreachable!("Loop selects the latest turn control fields")
        };
        let mut restored = None;
        if let Some(row) = rows.into_iter().next() {
            let Ok(
                [
                    QueryValue::Value {
                        value: serde_json::Value::String(kind),
                    },
                    QueryValue::Value {
                        value: serde_json::Value::String(id),
                    },
                    QueryValue::Value {
                        value: serde_json::Value::Number(sequence),
                    },
                ],
            ) = <[_; 3]>::try_from(row.values)
            else {
                return Err(AgentError::fault(
                    "Loop",
                    "a turn control event has no identity or position",
                ));
            };
            if kind == "turn/start" {
                restored = Some(Turn {
                    id,
                    opened_at: Some(
                        sequence
                            .as_u64()
                            .expect("turn sequences are unsigned integers"),
                    ),
                    request: None,
                    ending: false,
                    interrupted: None,
                    failed: Some(CAPABILITY_RELOADING.into()),
                    continued: false,
                    deferred: None,
                    ios_execution: None,
                });
                query.from = Some(TimelinePosition {
                    branch_id: self.branch.clone(),
                    sequence: sequence
                        .as_u64()
                        .expect("turn sequences are unsigned integers"),
                });
            }
        }
        let mut handed_over = false;
        let mut completed = Vec::<String>::new();
        if let Some(turn) = restored.as_mut() {
            let mut latest = query.clone();
            latest.query.filter = Some(QueryFilter::And {
                conditions: vec![
                    equal("kind", "step/model-start".into()),
                    equal("data.turn_id", turn.id.clone().into()),
                    QueryFilter::Not {
                        condition: Box::new(QueryFilter::Present {
                            value: QueryOperand::Field {
                                path: "parent_call_id".into(),
                            },
                        }),
                    },
                ],
            });
            latest.query.select = QuerySelect::Fields {
                fields: vec!["position.sequence".into()],
            };
            let QueryOutput::Rows { rows } = self.timeline.query(latest).await?.result else {
                unreachable!("latest request position")
            };
            let sequence = match rows.first().and_then(|row| row.values.first()) {
                Some(QueryValue::Value { value }) => value.as_u64().expect("request sequence"),
                _ => through,
            };
            query.from = Some(TimelinePosition {
                branch_id: self.branch.clone(),
                sequence,
            });
            query.query.pick = None;
            query.query.filter = Some(QueryFilter::In {
                value: QueryOperand::Field {
                    path: "kind".into(),
                },
                values: [
                    "step/model-start",
                    "context/prepare",
                    "step/tool-use-start",
                    "step/tool-use",
                    "step/model-output-end",
                    "step/tool-call",
                    "step/tool-result",
                    "stop/interrupt",
                ]
                .map(serde_json::Value::from)
                .to_vec(),
            });
            query.query.select = QuerySelect::Fields {
                fields: [
                    "kind",
                    "id",
                    "data.request_id",
                    "data.call_id",
                    "data.call.id",
                    "data.status",
                    "data.call_event_id",
                    "data.reason",
                    "parent_call_id",
                ]
                .map(String::from)
                .to_vec(),
            };
            loop {
                let reply = self.timeline.query(query.clone()).await?;
                let QueryOutput::Rows { rows } = reply.result else {
                    unreachable!("Loop selects current turn control fields")
                };
                for row in rows {
                    let Ok(
                        [
                            QueryValue::Value {
                                value: serde_json::Value::String(kind),
                            },
                            QueryValue::Value {
                                value: serde_json::Value::String(id),
                            },
                            request_id,
                            call_id,
                            completed_id,
                            status,
                            dispatch,
                            reason,
                            parent_call_id,
                        ],
                    ) = <[_; 9]>::try_from(row.values)
                    else {
                        return Err(AgentError::fault(
                            "Loop",
                            "a request control event has no kind or identity",
                        ));
                    };
                    if matches!(
                        parent_call_id,
                        QueryValue::Value {
                            value: serde_json::Value::String(_)
                        }
                    ) {
                        continue;
                    }
                    if kind == "stop/interrupt" {
                        let QueryValue::Value {
                            value: serde_json::Value::String(reason),
                        } = reason
                        else {
                            return Err(AgentError::fault("Loop", "an interrupt has no reason"));
                        };
                        turn.interrupted = Some(reason);
                        continue;
                    }
                    if kind == "step/model-start" {
                        let QueryValue::Value {
                            value: serde_json::Value::String(id),
                        } = request_id
                        else {
                            return Err(AgentError::fault(
                                "Loop",
                                "a model start has no request identity",
                            ));
                        };
                        turn.request = Some(Request {
                            id,
                            stage: Stage::Model,
                            calls: Vec::new(),
                            call_event_id: None,
                            source: None,
                            preparation: None,
                            started: Vec::new(),
                            replaced: false,
                            chain: None,
                        });
                        handed_over = false;
                        completed.clear();
                        continue;
                    }
                    let Some(request) = turn.request.as_mut() else {
                        continue;
                    };
                    match kind.as_str() {
                        "context/prepare" => handed_over = true,
                        "step/tool-use-start" => {
                            let QueryValue::Value {
                                value: serde_json::Value::String(id),
                            } = call_id
                            else {
                                return Err(AgentError::fault(
                                    "Loop",
                                    "a tool-use start has no call identity",
                                ));
                            };
                            request.started.push(id);
                        }
                        "step/tool-use" => {
                            let QueryValue::Value {
                                value: serde_json::Value::String(id),
                            } = completed_id
                            else {
                                return Err(AgentError::fault(
                                    "Loop",
                                    "a tool-use has no call identity",
                                ));
                            };
                            completed.push(id);
                        }
                        "step/model-output-end" => {
                            if matches!(status, QueryValue::Value { value: serde_json::Value::String(ref status) } if status == "completed")
                            {
                                request.stage = Stage::Tools;
                            } else {
                                turn.request = None;
                                completed.clear();
                            }
                        }
                        "step/tool-call" => request.call_event_id = Some(id),
                        "step/tool-result" if !matches!(dispatch, QueryValue::Missing) => {
                            turn.request = None;
                            completed.clear();
                        }
                        _ => (),
                    }
                }
                let Some(next) = reply.next else {
                    break;
                };
                query
                    .page
                    .as_mut()
                    .expect("request controls are paged")
                    .after = Some(next);
            }
        }
        let mut slot = self.turn.lock().unwrap();
        *slot = restored;
        self.publish(&slot);
        match slot.as_mut() {
            None => self.try_start(&mut slot)?,
            Some(turn) => {
                if let Some(request) = turn
                    .request
                    .as_ref()
                    .filter(|request| request.stage == Stage::Model && !handed_over)
                {
                    self.timeline.append(
                        EventKind::ModelOutputEnd(ModelOutputEndData {
                            turn_id: turn.id.clone(),
                            request_id: request.id.clone(),
                            outcome: ModelOutputOutcome::Failed {
                                error: CAPABILITY_RELOADING.into(),
                                budget: None,
                                presentation: None,
                                failure: None,
                            },
                        })
                        .into(),
                    )?;
                } else if !turn.request.as_ref().is_some_and(|request| {
                    request.stage == Stage::Model || request.call_event_id.is_some()
                }) {
                    if let Some(request) = &turn.request {
                        let mut starts = HashMap::new();
                        for (index, id) in request.started.iter().enumerate() {
                            starts.entry(id.as_str()).or_insert(index);
                        }
                        completed.sort_by_key(|id| starts.get(id.as_str()).copied());
                    }
                    self.settle_turn(
                        turn,
                        TurnOutcome::Failed {
                            error: CAPABILITY_RELOADING.into(),
                        },
                        completed,
                    )?;
                }
            }
        }
        self.binding.retain_only(
            slot.as_ref()
                .and_then(|turn| turn.request.as_ref())
                .map(|request| request.id.as_str()),
        );
        Ok(through)
    }
    fn start_preparation(
        self: &Arc<Self>,
        through: u64,
        turn_start: u64,
        turn_id: String,
        request: &Request,
        ios_execution: Option<IosInputExecution>,
    ) -> CancellationToken {
        let request_id = request.id.clone();
        let recovery = request.source.clone();
        let chain = request.chain.clone();
        let cancel = self.lifecycle.child_token();
        let result_cancel = cancel.clone();
        let owner = self.clone();
        let mut through = through;
        self.tasks.spawn(async move {
            let work = AssertUnwindSafe(async {
                let tool_mode = owner.binding.effective_mode();
                through = through.max(owner.timeline.sequence());
                if let Some(mut source) = recovery {
                    owner
                        .binding
                        .transfer(&source.request_id, &request_id)
                        .map_err(AgentError::InvalidInput)?;
                    source.turn_id = turn_id.clone();
                    source.request_id = request_id.clone();
                    return Ok((source, None));
                }
                let streamed = owner
                    .history
                    .rendered_stream(&owner.timeline, through, 256)
                    .await?;
                let (prefix, entries, prompt) = (
                    crate::context_policy::PolicyContext::from_stream(&streamed),
                    &streamed.history,
                    streamed.prompt.clone(),
                );
                let pinned = match &ios_execution {
                    Some(authorization) => Some(read_configuration(&owner.timeline, through, Some(&authorization.configuration))
                        .await?.ok_or_else(|| AgentError::fault("Loop", "missing authorized iOS configuration"))?),
                    None => None,
                };
                let configuration = pinned.as_ref().or(streamed.configuration.as_ref());
                let prompt = pinned.as_ref().map_or(prompt, |data| data.prompt.clone());
                let history = prefix.messages(entries);
                let mut settings = match &configuration {
                    Some(data) => crate::host::ModelSettings {
                        provider_id: data.settings.provider_id.clone(),
                        model_id: data.settings.model_id.clone(),
                        capability_snapshot: data.settings.capability_snapshot.clone(),
                        tools: Some(match &data.settings.tools {
                            Some(tools) => {
                                owner
                                    .binding
                                    .bind(
                                        &request_id,
                                        through,
                                        tools,
                                        &data.settings.tool_sources,
                                        tool_mode,
                                    )
                                    .map_err(AgentError::InvalidInput)?
                            }
                            None => owner
                                .binding
                                .bind_current(&request_id, tool_mode, None)
                                .map_err(AgentError::InvalidInput)?,
                        }),
                        system: data.system.clone(),
                        config: crate::context_model::adopted_config(
                            data.settings.capability_snapshot.as_ref(),
                            data.settings.config.as_ref(),
                        ),
                        metadata: data.settings.metadata.clone(),
                    },
                    None => {
                        let mut settings = owner
                            .binding
                            .prepare(&request_id, tool_mode, |tools| {
                                owner
                                    .prepare
                                    .0
                                    .prepare(&turn_id, &request_id, &history, tools)
                                    .map_err(|error| AgentError::fault("Loop", error.to_string()))
                            })?;
                        settings.system =
                            Some(owner.guide.compose_system(&owner.branch, settings.system));
                        settings
                    }
                };
                let metadata = settings.metadata.get_or_insert_default();
                metadata.session_id = Some(owner.session_id.clone());
                if let Some(authorization) = ios_execution.as_ref() {
                    metadata.ios_execution_policies = vec![authorization.policy.clone()];
                }
                let current = entries.iter().rposition(|entry| {
                    entry.operator && entry.position.branch_id == owner.branch
                        && entry.position.sequence >= turn_start
                });
                let operator = match current {
                    Some(index) => Some(history.len() - entries.len() + index),
                    None => streamed.pinned_operator(&owner.timeline, through, &turn_id).await?,
                };
                metadata.turn_input = Some(TurnInput::from(operator));
                Ok((ContextPrepareData {
                    turn_id: turn_id.clone(),
                    request_id: request_id.clone(),
                    through,
                    request: Arc::new(settings.request(history)),
                    configuration: configuration.map(|data| PromptReference {
                        timeline: data.timeline.clone(),
                        revision: data.revision.clone(),
                    }),
                    prompt,
                    recovery: None,
                    failure_chain: chain,
                }, Some(streamed)))
            }).catch_unwind();
            let result = tokio::select! {
                biased;
                _ = cancel.cancelled() => Ok(Err(AgentError::Cancelled("Context read cancelled".into()))),
                result = work => result,
            };
            let result: Result<(
                ContextPrepareData,
                Option<crate::history::StreamedContext>,
            )> = match result {
                Ok(result) => result,
                Err(panic) => {
                    owner.dispatcher.fail(AgentError::fault(
                        "Loop",
                        dim_agent_runtime::panic_message(panic),
                    ));
                    return;
                }
            };
            let submitted = (|| {
                let mut slot = owner.turn.lock().unwrap();
                let Some(turn) = slot
                    .as_mut()
                    .filter(|turn| turn.id == turn_id && !turn.ending)
                else {
                    return Ok(());
                };
                let Some(request) = turn
                    .request
                    .as_mut()
                    .filter(|request| request.id == request_id)
                else {
                    return Ok(());
                };
                let reason = turn
                    .interrupted
                    .clone()
                    .or_else(|| {
                        owner
                            .lifecycle
                            .is_cancelled()
                            .then(|| CAPABILITY_RELOADING.to_owned())
                    })
                    .or_else(|| request.replaced.then(|| REPLACED_BY_STEER.to_owned()));
                request.preparation = None;
                let kind = match reason {
                    Some(reason) => EventKind::ModelOutputEnd(ModelOutputEndData {
                        turn_id,
                        request_id,
                        outcome: ModelOutputOutcome::Cancelled { reason },
                    }),
                    None => match result {
                        Ok((source, projection)) => {
                            if let Some(projection) = projection {
                                owner.preparation.provide_projection(&source, projection);
                            }
                            request.source = Some(source.clone());
                            EventKind::ContextPrepare(source)
                        }
                        Err(error) => EventKind::ModelOutputEnd(ModelOutputEndData {
                            turn_id,
                            request_id,
                            outcome: ModelOutputOutcome::Failed {
                                error: error.to_string(),
                                budget: None,
                                presentation: None,
                                failure: None,
                            },
                        }),
                    },
                };
                owner.timeline.append(kind.into())?;
                Ok(())
            })();
            if let Err(error) = submitted {
                owner.dispatcher.fail(error);
            }
        });
        result_cancel
    }
    fn on_event(self: &Arc<Self>, event: Arc<AgentEvent>) -> Result<()> {
        if event.parent_call_id.is_some() {
            return Ok(());
        }
        let mut slot = self.turn.lock().unwrap();
        match &event.kind {
            EventKind::InputApplied(data) => {
                let input = Applied::new(&event, data);
                let drives = input.mode != InputMode::Append;
                self.pending.lock().unwrap().push(input);
                match slot.as_mut() {
                    None => return self.try_start(&mut slot),
                    Some(turn) if drives => self.steer(turn),
                    Some(_) => {}
                }
                return Ok(());
            }
            EventKind::InputConsumed(data) => {
                self.pending
                    .lock()
                    .unwrap()
                    .retain(|input| input.id != data.input_id);
                self.claimed.lock().unwrap().remove(&data.input_id);
                return Ok(());
            }
            EventKind::StopInterrupt(data) => {
                self.interrupted_at.store(event.sequence, Ordering::Release);
                {
                    let mut compaction = self.compaction.lock().unwrap();
                    match compaction.command.as_ref() {
                        Some(Command {
                            running: Some(cancel),
                            ..
                        }) => {
                            cancel.cancel();
                            compaction.stop_reason = Some(data.reason.clone());
                        }
                        Some(Command {
                            sequence,
                            consumed: true,
                            ..
                        }) => {
                            self.timeline.append(
                                EventKind::ContextCompaction(ContextCompactionData {
                                    turn_id: slot.as_ref().map(|turn| turn.id.clone()),
                                    request_id: None,
                                    command: Some(*sequence),
                                    start: None,
                                    through: event.sequence,
                                    outcome: ContextCompactionResult::Cancelled {
                                        reason: data.reason.clone(),
                                    },
                                })
                                .into(),
                            )?;
                            compaction.command = None;
                        }
                        _ => {}
                    }
                }
                if let Some(turn) = slot.as_mut() {
                    turn.interrupted = Some(data.reason.clone());
                    if let Some(cancel) = turn
                        .request
                        .as_ref()
                        .and_then(|request| request.preparation.as_ref())
                    {
                        cancel.cancel();
                    }
                }
                self.publish(&slot);
                return Ok(());
            }
            EventKind::TurnStart(data) => {
                let turn = slot
                    .as_mut()
                    .filter(|turn| {
                        turn.id == data.turn_id && turn.request.is_none() && !turn.ending
                    })
                    .ok_or_else(|| AgentError::fault("Loop", "invalid turn/start"))?;
                turn.opened_at = Some(event.sequence);
                let result = self.next_model(turn, None, None, event.sequence);
                self.publish(&slot);
                return result;
            }
            EventKind::TurnEnd(data) => {
                if !slot
                    .as_ref()
                    .is_some_and(|turn| turn.id == data.turn_id && turn.ending)
                {
                    return Err(AgentError::fault("Loop", "unexpected turn/end"));
                }
                *slot = None;
                self.binding.retain_only(None);
                self.publish(&slot);
                let mut compaction = self.compaction.lock().unwrap();
                if compaction.waiting() {
                    self.start_step(&mut compaction, None, event.sequence);
                    return Ok(());
                }
                drop(compaction);
                return self.try_start(&mut slot);
            }
            EventKind::ContextCompact(_) => {
                let mut compaction = self.compaction.lock().unwrap();
                match compaction.command.as_mut() {
                    Some(command) if command.sequence == event.sequence => command.consumed = true,
                    Some(_) => {
                        self.timeline.append(
                            EventKind::ContextCompaction(ContextCompactionData {
                                turn_id: slot.as_ref().map(|turn| turn.id.clone()),
                                request_id: None,
                                command: Some(event.sequence),
                                start: None,
                                through: event.sequence,
                                outcome: ContextCompactionResult::Skipped {
                                    reason: ALREADY_IN_PROGRESS.into(),
                                    diagnostics: Box::new(CompactionDiagnosticsRecord {
                                        reason: CompactionReason::Manual,
                                        trigger: CompactionTrigger::Manual,
                                        retain_from: None,
                                        retain_limit: None,
                                        estimated_input_tokens: 0.,
                                        estimated_output_tokens: None,
                                        entries_replaced: 0,
                                        model_call_count: 0,
                                        duration_ms: 0,
                                        model_usage: None,
                                        insufficient_space: None,
                                        strategy: CompactionStrategyRecord {
                                            kind: self.policy.as_ref().map_or_else(
                                                || "none".to_owned(),
                                                |policy| policy.strategy.name().to_owned(),
                                            ),
                                            details: JsonObject::new(),
                                        },
                                    }),
                                },
                            })
                            .into(),
                        )?;
                        return Ok(());
                    }
                    None => {
                        compaction.command = Some(Command {
                            sequence: event.sequence,
                            consumed: true,
                            running: None,
                        })
                    }
                }
                if slot
                    .as_ref()
                    .is_none_or(|turn| turn.request.is_none() && !turn.ending)
                {
                    let turn_id = slot.as_ref().map(|turn| turn.id.clone());
                    self.start_step(&mut compaction, turn_id, event.sequence);
                }
                return Ok(());
            }
            EventKind::ContextCompaction(data) => {
                let mut compaction = self.compaction.lock().unwrap();
                let Some(command) = compaction
                    .command
                    .take_if(|command| Some(command.sequence) == data.command)
                else {
                    return Ok(());
                };
                drop(compaction);
                if command.running.is_none() {
                    return Ok(());
                }
                return match slot.as_mut() {
                    Some(turn) if turn.opened_at.is_some() && !turn.ending => {
                        let deferred = turn.deferred.take();
                        self.next_model(turn, None, deferred, event.sequence)
                    }
                    Some(_) => Ok(()),
                    None => self.try_start(&mut slot),
                };
            }
            // Results closing calls that were never dispatched settle no batch
            // (ADR agent-029); Loop writes some of them with its turn end.
            EventKind::ToolResult(data) if data.call_event_id.is_none() => return Ok(()),
            _ => {}
        }
        let turn = slot
            .as_mut()
            .ok_or_else(|| AgentError::fault("Loop", "step outside a turn"))?;
        let request = turn.request.as_mut().ok_or_else(|| {
            AgentError::fault(
                "Loop",
                format!(
                    "{} at {} outside a request (turn {}, ending {})",
                    event.kind.key(),
                    event.sequence,
                    turn.id,
                    turn.ending
                ),
            )
        })?;
        let (turn_id, request_id) = match &event.kind {
            EventKind::ModelStart(d) => (&d.turn_id, &d.request_id),
            EventKind::ToolUseStart(d) => (&d.turn_id, &d.request_id),
            EventKind::ToolUse(d) => (&d.turn_id, &d.request_id),
            EventKind::ModelOutputEnd(d) => (&d.turn_id, &d.request_id),
            EventKind::ToolStart(d) => (&d.turn_id, &d.request_id),
            EventKind::ToolCompleted(d) => (&d.turn_id, &d.request_id),
            EventKind::ToolResult(d) => (&d.turn_id, &d.request_id),
            _ => return Ok(()),
        };
        if turn.ending || turn.id != *turn_id || request.id != *request_id {
            return Err(AgentError::fault(
                "Loop",
                "event does not belong to the active request",
            ));
        }
        match &event.kind {
            EventKind::ModelStart(_) => {
                if request.stage != Stage::Preparing {
                    return Err(AgentError::fault("Loop", "duplicate model-start"));
                }
                request.stage = Stage::Model;
                let reason = turn
                    .interrupted
                    .clone()
                    .or_else(|| request.replaced.then(|| REPLACED_BY_STEER.to_owned()));
                if let Some(reason) = reason {
                    self.timeline.append(
                        EventKind::ModelOutputEnd(ModelOutputEndData {
                            turn_id: turn.id.clone(),
                            request_id: request.id.clone(),
                            outcome: ModelOutputOutcome::Cancelled { reason },
                        })
                        .into(),
                    )?;
                    return Ok(());
                }
                request.preparation = Some(self.start_preparation(
                    event.sequence,
                    turn.opened_at.expect("only open turns prepare requests"),
                    turn.id.clone(),
                    request,
                    turn.ios_execution.clone(),
                ));
            }
            EventKind::ToolUseStart(data) if request.stage == Stage::Model => {
                request.started.push(data.call_id.clone())
            }
            EventKind::ToolUse(data) if request.stage == Stage::Model => {
                request.calls.push(data.call.clone())
            }
            EventKind::ModelOutputEnd(data) if request.stage == Stage::Model => {
                match &data.outcome {
                    ModelOutputOutcome::Failed {
                        error,
                        budget,
                        failure,
                        ..
                    } => {
                        // In order: the context-budget recovery keeps its own
                        // contract and reads neither the turn's continuation nor
                        // its slot; then one §6.2 continuation for a step whose
                        // calls were announced and never executed, when a new
                        // request can settle the failure at all; then an
                        // output-limit stop, which ends the turn Completed because
                        // no answer can be completed rather than because one
                        // failed; then a failure.
                        let limit = failure
                            .as_deref()
                            .is_some_and(|failure| failure.kind == ModelFailureKind::OutputLimit);
                        // A continuation is worth one request only when the
                        // provider did not veto retrying the failure and a new
                        // request can settle it at all.
                        let continues = failure.as_deref().is_some_and(|failure| {
                            !failure.retry_forbidden && a_new_request_can_help(failure.kind)
                        });
                        let chain = failure.as_deref().map(|failure| FailureChain {
                            from_request_id: request.id.clone(),
                            attempts: failure.attempts,
                            waited_ms: failure.waited_ms,
                        });
                        if self.policy.is_some()
                            && budget.is_some()
                            && request
                                .source
                                .as_ref()
                                .is_some_and(|s| s.recovery.is_none())
                        {
                            let mut source = request.source.clone().expect("checked source");
                            source.recovery = budget.clone();
                            self.next_model(turn, Some(source), None, event.sequence)?;
                        } else if continues
                            && !request.started.is_empty()
                            && !turn.continued
                            && turn.interrupted.is_none()
                            && !self.driven(turn.ios_execution.as_ref())
                        {
                            turn.continued = true;
                            self.binding.release(&request.id);
                            self.next_model(turn, None, chain, event.sequence)?;
                        } else if limit && turn.interrupted.is_none() {
                            self.end(
                                turn,
                                TurnOutcome::Completed {
                                    reason: "output_limit".into(),
                                },
                            )?;
                        } else {
                            self.end(
                                turn,
                                TurnOutcome::Failed {
                                    error: error.clone(),
                                },
                            )?;
                        }
                    }
                    ModelOutputOutcome::Cancelled { reason } => {
                        if reason != CAPABILITY_RELOADING
                            && turn.interrupted.is_none()
                            && self.driven(turn.ios_execution.as_ref())
                        {
                            self.binding.release(&request.id);
                            self.next_model(turn, None, None, event.sequence)?;
                        } else {
                            if reason == CAPABILITY_RELOADING {
                                turn.failed = Some(CAPABILITY_RELOADING.into());
                            }
                            let reason = turn.interrupted.clone().unwrap_or(reason.clone());
                            self.end(turn, TurnOutcome::Cancelled { reason })?
                        }
                    }
                    ModelOutputOutcome::Completed { finish_reason } => {
                        request.stage = Stage::Tools;
                        if let Some(error) = turn.failed.clone() {
                            self.end(turn, TurnOutcome::Failed { error })?;
                        } else if let Some(reason) = turn.interrupted.clone() {
                            self.end(turn, TurnOutcome::Cancelled { reason })?;
                        } else if !request.calls.is_empty() {
                            // Claims must precede the append.
                            let publication = self.binding.claim(
                                &request.id,
                                &request.calls,
                                &ToolExecutionContext {
                                    turn_id: turn.id.clone(),
                                    request_id: request.id.clone(),
                                    branch_id: self.branch.clone(),
                                },
                            );
                            let event = self.timeline.append_registered(
                                EventKind::ToolCall(ToolCallData {
                                    turn_id: turn.id.clone(),
                                    request_id: request.id.clone(),
                                    calls: request.calls.clone(),
                                })
                                .into(),
                                |event| {
                                    publication.assign(&self.timeline, event.sequence);
                                    Ok(())
                                },
                            )?;
                            request.call_event_id = Some(event.id.clone());
                        } else if self.driven(turn.ios_execution.as_ref()) {
                            self.binding.release(&request.id);
                            self.next_model(turn, None, None, event.sequence)?;
                        } else {
                            let reason = match finish_reason {
                                FinishReason::EndTurn => "end_turn",
                                FinishReason::ToolUse => "tool_use",
                                FinishReason::StopSequence => "stop_sequence",
                            };
                            self.end(
                                turn,
                                TurnOutcome::Completed {
                                    reason: reason.into(),
                                },
                            )?;
                        }
                    }
                }
            }
            EventKind::ToolStart(data)
                if request.stage == Stage::Tools
                    && request.call_event_id.as_ref() == Some(&data.call_event_id) => {}
            EventKind::ToolCompleted(data)
                if request.stage == Stage::Tools
                    && request.call_event_id.as_ref() == Some(&data.call_event_id) => {}
            EventKind::ToolResult(data)
                if request.stage == Stage::Tools
                    && data.call_event_id.is_some()
                    && request.call_event_id == data.call_event_id =>
            {
                if data
                    .results
                    .iter()
                    .any(|item| crate::tool_executor::is_reload_settled(&item.result))
                {
                    turn.failed = Some(CAPABILITY_RELOADING.into());
                }
                self.binding.release(&request.id);
                self.next_model(turn, None, None, event.sequence)?;
            }
            _ => {
                return Err(AgentError::fault(
                    "Loop",
                    format!("unexpected {} in request stage", event.kind.key()),
                ));
            }
        }
        Ok(())
    }
}
impl LoopState for AgentLoop {
    fn state(&self) -> LoopSnapshot {
        self.observable.get()
    }
    fn watch(&self) -> tokio::sync::watch::Receiver<LoopSnapshot> {
        self.observable.subscribe()
    }
}

pub struct LoopPlugin {
    state: Key<StateCell<LoopSnapshot>>,
    service: Key<AgentLoop>,
    loop_state: Key<dyn LoopState>,
    timeline: Key<Timeline>,
    dispatcher: Key<Dispatcher>,
    prepare: Key<PrepareModelHost>,
    binding: Key<ToolBinding>,
    history: Key<HistoryRenderer>,
    preparation: Key<crate::context_preparation::ContextPreparation>,
    context: Key<ContextModelHost>,
    strategy: Key<CompactionStrategyHost>,
    guide: Key<crate::prompt_guide::GuideEntries>,
    lifecycle: Key<BranchLifecycle>,
}
impl LoopPlugin {
    pub fn new(names: &Names<'_>) -> rutis::Result<Self> {
        Ok(Self {
            state: names.state_cell()?,
            service: names.key()?,
            loop_state: names.key()?,
            timeline: names.key()?,
            dispatcher: names.key()?,
            prepare: names.key()?,
            binding: names.key()?,
            history: names.key()?,
            preparation: rutis::host::Key::of()
                .instance(names.instance(dim_agent_runtime::BRANCH_GROUP)?),
            context: names.key()?,
            strategy: names.key()?,
            guide: names.key()?,
            lifecycle: names.key()?,
        })
    }
}
impl DynPlugin for LoopPlugin {
    fn name(&self) -> &str {
        "Loop"
    }
    fn injects(&self) -> Vec<TypeKey> {
        vec![
            self.lifecycle.erase(),
            self.timeline.erase(),
            self.dispatcher.erase(),
            self.prepare.erase(),
            self.binding.erase(),
            self.history.erase(),
            self.preparation.erase(),
            self.context.erase(),
            self.strategy.erase(),
            self.guide.erase(),
        ]
    }
    fn apply<'a>(&'a self, ctx: &'a Ctx) -> BoxFuture<'a, rutis::Result<Effect>> {
        Box::pin(async move {
            let timeline = ctx.require_at(&self.timeline)?;
            let dispatcher = ctx.require_at(&self.dispatcher)?;
            let prepare = ctx.require_at(&self.prepare)?;
            let binding = ctx.require_at(&self.binding)?;
            let history = ctx.require_at(&self.history)?;
            let context = ctx.require_at(&self.context)?;
            let strategy = ctx.require_at(&self.strategy)?;
            let guide = ctx.require_at(&self.guide)?;
            let lifecycle = ctx.require_at(&self.lifecycle)?;
            let policy = ContextPolicy::bind(&timeline, &context, &strategy, &history)
                .map_err(|error| rutis::Error::from(ErrorKind::PluginFailed(error.into())))?;
            let service = Arc::new(AgentLoop {
                turn: Mutex::new(None),
                compaction: Mutex::new(CompactionSlot::default()),
                observable: Arc::new(StateCell::new(LoopSnapshot::default())),
                timeline,
                interrupted_at: AtomicU64::new(0),
                pending: Mutex::new(Vec::new()),
                claimed: Mutex::new(HashSet::new()),
                prepare,
                binding,
                history,
                preparation: ctx.require_at(&self.preparation)?,
                guide,
                branch: lifecycle.branch_id().clone(),
                session_id: lifecycle.session_id().clone(),
                policy,
                tasks: TaskTracker::new(),
                lifecycle: ctx.cancellation_token(),
                dispatcher: dispatcher.clone(),
            });
            let owner = service.clone();
            ctx.effect(move || async move {
                owner.lifecycle.cancel();
                owner.tasks.close();
                owner.tasks.wait().await;
                Ok(())
            })?;
            let owner = service.clone();
            let read = service.clone();
            dispatcher
                .consume(
                    ctx,
                    "Loop".into(),
                    [
                        "input/applied",
                        "input/consumed",
                        "stop/interrupt",
                        "turn/start",
                        "turn/end",
                        "step/model-start",
                        "step/tool-use-start",
                        "step/tool-use",
                        "step/model-output-end",
                        "step/tool-start",
                        "step/tool-completed",
                        "step/tool-result",
                        "context/compact",
                        "context/compaction",
                    ]
                    .map(String::from)
                    .to_vec(),
                    Arc::new(move || {
                        let read = read.clone();
                        Box::pin(async move { read.rebuild().await })
                    }),
                    Arc::new(move |event| {
                        let owner = owner.clone();
                        Box::pin(async move { owner.on_event(Arc::new(event)) })
                    }),
                )
                .await?;
            ctx.provide_at(self.state.clone(), service.observable.clone())?;
            // The same face in the instance this copy runs in: the exposer
            // serves a service type there as its name, which a `lineCall`
            // reaches.
            ctx.provide_at(
                rutis::host::Key::<AgentLoop>::of().instance(rutis::host::CtxHost::instance(ctx)),
                service.clone(),
            )?;
            ctx.provide_at(self.service.clone(), service.clone())?;
            ctx.provide_at(self.loop_state.clone(), service as Arc<dyn LoopState>)?;
            Ok(Effect::Done)
        })
    }
}

/// Whether a new request can settle a failure that announced calls. The kinds
/// that need the user or the provider's owner to act first are excluded: the
/// same context fails the same way, and an unrecoverable rejection is not
/// repeated behind the user's back.
fn a_new_request_can_help(kind: ModelFailureKind) -> bool {
    match kind {
        ModelFailureKind::Network
        | ModelFailureKind::RateLimited
        | ModelFailureKind::ServerError
        | ModelFailureKind::MalformedResponse
        | ModelFailureKind::OutputLimit
        | ModelFailureKind::Unknown => true,
        ModelFailureKind::AuthRejected
        | ModelFailureKind::QuotaExhausted
        | ModelFailureKind::NotFound
        | ModelFailureKind::InvalidRequest
        | ModelFailureKind::ContentFiltered
        | ModelFailureKind::ContextTooLong => false,
    }
}

/// [`AgentLoop`]'s compaction command, for a caller that reaches the line by
/// id.
pub fn compact(agent: &AgentLoop) -> Result<u64> {
    agent.compact_inner()
}

/// [`AgentLoop`]'s interrupt of one turn, for a caller outside its module.
pub fn stop_turn(agent: &AgentLoop, turn_id: &str, reason: String) -> Result<Option<u64>> {
    agent.stop_turn_inner(turn_id, reason)
}
