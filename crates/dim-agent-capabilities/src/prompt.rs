mod recovery;
#[cfg(feature = "testing")]
pub mod testing;

use crate::{
    context_block,
    context_preparation::{ConfigurationPublisher, ToolSetAdoption},
    prompt_guide::{GuideComposeRequest, GuideEntries},
    prompt_sources::{PromptLoadError, PromptSources},
    prompt_state::PromptSnapshot,
};
use dim_agent_runtime::*;
use dim_agent_types::*;
use futures_util::FutureExt;
use rutis::host::{BoxFuture, CtxHost, DynPlugin, Effect, TypeKey};
use rutis::{Ctx, Error};
use std::{
    collections::{BTreeMap, BTreeSet},
    panic::{AssertUnwindSafe, catch_unwind},
    sync::{Arc, Mutex},
};
use tokio::sync::oneshot;
use tokio_util::{sync::CancellationToken, task::TaskTracker};
use uuid::Uuid;

type Key = (String, PromptScope);
type LoadedPrompts = Vec<(PromptSourceTarget, Option<PromptEntry>)>;

fn validate_entry(target: &PromptSourceTarget, entry: &PromptEntry) -> Result<()> {
    if entry.source != target.source || entry.scope != target.scope {
        return Err(AgentError::InvalidInput(format!(
            "prompt source {} returned a different identity",
            target.source
        )));
    }
    if entry.delivery == PromptDelivery::System
        && !matches!(entry.scope, PromptScope::Branch { .. })
    {
        return Err(AgentError::InvalidInput(
            "system prompts require branch scope".into(),
        ));
    }
    Ok(())
}

fn context_rules(before: &PromptSnapshot, changes: &[PromptChange]) -> Vec<InputBlock> {
    context_changes(before, changes, false)
}

pub async fn migrate_prompt_references(timeline: Arc<Timeline>) -> Result<bool> {
    recovery::migrate(&timeline).await
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ToolAdoptOutcome {
    Adopted { sequence: u64 },
    Unchanged,
    Superseded,
}

enum Adoption {
    Event(Arc<AgentEvent>),
    Open {
        event: Arc<AgentEvent>,
        snapshot: Box<PromptSnapshot>,
        reply: oneshot::Sender<Result<()>>,
    },
    Guide,
    Tools {
        tools: ToolSetAdoption,
        cancel: CancellationToken,
        reply: oneshot::Sender<Result<ToolAdoptOutcome>>,
    },
}

struct Pending {
    update: ConfigureUpdate,
    given: BTreeMap<Key, Option<PromptEntry>>,
    versions: BTreeMap<Key, u64>,
    cancel: CancellationToken,
    started: bool,
    loaded: Option<std::result::Result<LoadedPrompts, PromptConfigureError>>,
    waiting_through: Option<u64>,
    reply: Vec<oneshot::Sender<std::result::Result<ConfigureOutcome, PromptConfigureError>>>,
}

#[derive(Default)]
struct PromptState {
    closed: bool,
    owners: BTreeMap<Key, String>,
    configuration_owner: Option<String>,
    adopted_versions: BTreeMap<Key, u64>,
    pending: BTreeMap<String, Pending>,
}

pub struct Prompt {
    sources: Arc<PromptSources>,
    publisher: Arc<ConfigurationPublisher>,
    timeline: Arc<Timeline>,
    dispatcher: Arc<Dispatcher>,
    scope: Arc<dim_agent_runtime::SessionScope>,
    lifecycle: CancellationToken,
    branch_phase: Arc<BranchLifecycle>,
    opening: Arc<BranchOpening>,
    opened: tokio::sync::watch::Sender<Option<Result<()>>>,
    guide: Arc<GuideEntries>,
    ctx: Ctx,
    tasks: TaskTracker,
    state: Mutex<PromptState>,
    snapshot: Arc<StateCell<PromptSnapshot>>,
    projection: Mutex<recovery::Projection>,
    adoption: tokio::sync::mpsc::UnboundedSender<Adoption>,
    this: std::sync::OnceLock<std::sync::Weak<Self>>,
}

impl Prompt {
    fn validate_update(update: &ConfigureUpdate) -> Result<()> {
        let mut seen = BTreeSet::new();
        for target in &update.sources {
            if !seen.insert((target.source.clone(), target.scope.clone())) {
                return Err(AgentError::InvalidInput(format!(
                    "duplicate prompt target: {}",
                    target.source
                )));
            }
        }
        Ok(())
    }

    fn supersede(state: &mut PromptState, id: &str) {
        if state
            .pending
            .get(id)
            .is_some_and(|pending| pending.waiting_through.is_some())
        {
            return;
        }
        if let Some(pending) = state.pending.get(id) {
            pending.cancel.cancel();
            state.owners.retain(|_, owner| owner != id);
            if state.configuration_owner.as_deref() == Some(id) {
                state.configuration_owner = None;
            }
        }
    }

    fn ensure_open(&self) -> std::result::Result<(), PromptConfigureError> {
        let state = self.state.lock().unwrap();
        self.ensure_open_locked(&state)
    }

    fn check_open_locked(&self, state: &PromptState) -> Result<()> {
        if let Some(fault) = self.scope.failure() {
            return Err(AgentError::from(fault));
        }
        if self.branch_phase.phase() >= BranchPhase::Closing {
            return Err(AgentError::Closed("Prompt".into()));
        }
        if self.lifecycle.is_cancelled() {
            return Err(AgentError::Reloading(CAPABILITY_RELOADING.into()));
        }
        if state.closed {
            return Err(AgentError::Closed("Prompt".into()));
        }
        Ok(())
    }

    fn ensure_open_locked(
        &self,
        state: &PromptState,
    ) -> std::result::Result<(), PromptConfigureError> {
        self.check_open_locked(state)
            .map_err(PromptConfigureError::from)
    }

    fn register(
        &self,
        id: String,
        update: ConfigureUpdate,
        given: BTreeMap<Key, Option<PromptEntry>>,
        versions: BTreeMap<Key, u64>,
        reply: Option<oneshot::Sender<std::result::Result<ConfigureOutcome, PromptConfigureError>>>,
    ) -> Result<()> {
        Self::validate_update(&update)?;
        let mut state = self.state.lock().unwrap();
        self.check_open_locked(&state)?;
        if state.pending.contains_key(&id) {
            return Err(AgentError::InvalidInput(
                "prompt operation is already registered".into(),
            ));
        }
        state.pending.insert(
            id,
            Pending {
                update,
                given,
                versions,
                cancel: self.lifecycle.child_token(),
                started: false,
                loaded: None,
                waiting_through: None,
                reply: reply.into_iter().collect(),
            },
        );
        Ok(())
    }

    fn finish(
        &self,
        id: &str,
        result: std::result::Result<ConfigureOutcome, PromptConfigureError>,
    ) {
        let mut state = self.state.lock().unwrap();
        if let Some(pending) = state.pending.remove(id) {
            if matches!(
                result,
                Ok(ConfigureOutcome::Adopted | ConfigureOutcome::Unchanged)
            ) {
                for (key, version) in &pending.versions {
                    let slot = state
                        .adopted_versions
                        .entry(key.clone())
                        .or_insert(*version);
                    if *version > *slot {
                        *slot = *version;
                    }
                }
            }
            state.owners.retain(|_, owner| owner != id);
            if state.configuration_owner.as_deref() == Some(id) {
                state.configuration_owner = None;
            }
            for reply in pending.reply {
                let _ = reply.send(result.clone());
            }
        }
    }

    async fn load(
        &self,
        update: &ConfigureUpdate,
        mut given: BTreeMap<Key, Option<PromptEntry>>,
        cancel: CancellationToken,
    ) -> std::result::Result<LoadedPrompts, PromptConfigureError> {
        let mut loaded = Vec::with_capacity(update.sources.len());
        for target in &update.sources {
            if cancel.is_cancelled() {
                return Ok(loaded);
            }
            if let Some(entry) = given.remove(&(target.source.clone(), target.scope.clone())) {
                loaded.push((target.clone(), entry));
                continue;
            }
            let span = tracing::info_span!(
                "prompt.load",
                session_id = %self.branch_phase.identity().session_id,
                branch_id = %self.branch_phase.identity().branch_id,
                prompt_source = %target.source,
                prompt_scope = match target.scope {
                    PromptScope::Branch { .. } => "branch",
                    PromptScope::Turn { .. } => "turn",
                    PromptScope::Task { .. } => "task",
                },
                prompt_version = tracing::field::Empty,
                outcome = tracing::field::Empty,
            );
            let defect = |panic| {
                span.record("outcome", "defect");
                PromptConfigureError::from(self.report_panic(panic))
            };
            let future = catch_unwind(AssertUnwindSafe(|| {
                self.sources
                    .load(target.clone(), crate::host::cancelled_on(&cancel))
            }))
            .map_err(defect)?;
            let value = AssertUnwindSafe(future)
                .catch_unwind()
                .await
                .map_err(defect)?;
            span.record(
                "outcome",
                match &value {
                    Ok(_) if !cancel.is_cancelled() => "returned",
                    Ok(_)
                    | Err(PromptLoadError::Cancelled { .. } | PromptLoadError::Closed { .. }) => {
                        "interrupted"
                    }
                    Err(_) => "failure",
                },
            );
            if let Ok(Some(entry)) = &value {
                span.record("prompt_version", entry.version.as_str());
            }
            let value = match value {
                Err(PromptLoadError::Cancelled { .. } | PromptLoadError::Closed { .. })
                    if cancel.is_cancelled() =>
                {
                    return Ok(loaded);
                }
                Err(PromptLoadError::Closed { message }) => {
                    return Err(PromptConfigureError::Closed { message });
                }
                Err(other) => {
                    return Err(PromptConfigureError::SourceFailed {
                        message: format!("prompt source {} failed: {other}", target.source),
                    });
                }
                Ok(value) => value,
            };
            if let Some(entry) = &value {
                validate_entry(target, entry).map_err(PromptConfigureError::from)?;
            }
            loaded.push((target.clone(), value));
        }
        Ok(loaded)
    }

    fn report_panic(&self, panic: Box<dyn std::any::Any + Send>) -> AgentError {
        let error = AgentError::fault("Prompt", panic_message(panic));
        self.scope.report_fault(error.clone().into());
        error
    }

    fn start(self: &Arc<Self>, id: &str) -> Result<()> {
        let (update, cancel, given) = {
            let mut state = self.state.lock().unwrap();
            let Some(pending) = state.pending.get(id) else {
                return Ok(());
            };
            let update = pending.update.clone();
            let versions = pending.versions.clone();
            let cancel = pending.cancel.clone();
            let stale = versions.iter().any(|(key, version)| {
                state
                    .adopted_versions
                    .get(key)
                    .is_some_and(|&adopted| adopted > *version)
                    || state.owners.get(key).is_some_and(|owner| {
                        owner != id
                            && state.pending.get(owner).is_some_and(|current| {
                                !current.cancel.is_cancelled()
                                    && current
                                        .versions
                                        .get(key)
                                        .is_some_and(|&current_version| current_version > *version)
                            })
                    })
            });
            if stale {
                cancel.cancel();
            } else {
                let coalesced = (update.model.is_none()
                    && !versions.is_empty()
                    && update.sources.len() == versions.len())
                .then(|| {
                    state.owners.values().find_map(|owner| {
                        (owner != id
                            && state.pending.get(owner).is_some_and(|current| {
                                !current.cancel.is_cancelled()
                                    && current.update.model.is_none()
                                    && current.update.sources.len() == current.versions.len()
                                    && current.versions == versions
                            }))
                        .then(|| owner.clone())
                    })
                });
                if let Some(Some(owner_id)) = coalesced {
                    if let Some(mut duplicate) = state.pending.remove(id)
                        && let Some(current) = state.pending.get_mut(&owner_id)
                    {
                        current.reply.append(&mut duplicate.reply);
                    }
                    return Ok(());
                }
                let mut replaced = BTreeSet::new();
                for target in &update.sources {
                    if let Some(previous) = state
                        .owners
                        .get(&(target.source.clone(), target.scope.clone()))
                    {
                        replaced.insert(previous.clone());
                    }
                }
                if update.model.is_some()
                    && let Some(previous) = &state.configuration_owner
                {
                    replaced.insert(previous.clone());
                }
                for previous in replaced {
                    Self::supersede(&mut state, &previous);
                }
                for target in &update.sources {
                    state
                        .owners
                        .insert((target.source.clone(), target.scope.clone()), id.to_owned());
                }
                if update.model.is_some() {
                    state.configuration_owner = Some(id.to_owned());
                }
            }
            let pending = state.pending.get_mut(id).unwrap();
            if std::mem::replace(&mut pending.started, true) {
                return Err(AgentError::fault(
                    "Prompt",
                    "configure request consumed twice",
                ));
            }
            (update, cancel, std::mem::take(&mut pending.given))
        };
        let owner = self.clone();
        let id = id.to_owned();
        self.tasks.spawn(async move {
            let result = if cancel.is_cancelled() {
                Err(PromptConfigureError::Cancelled {
                    message: "prompt load".into(),
                })
            } else {
                owner.load(&update, given, cancel.clone()).await
            };
            {
                let mut state = owner.state.lock().unwrap();
                let Some(pending) = state.pending.get_mut(&id) else {
                    return;
                };
                pending.loaded = Some(result);
            }
            if let Err(error) = owner.timeline.append_registered(
                EventKind::PromptConfigureResult(PromptConfigureControlData {
                    operation_id: id.clone(),
                })
                .into(),
                |event| {
                    let EventKind::PromptConfigureResult(data) = &event.kind else {
                        unreachable!("before preserves event kind")
                    };
                    if data.operation_id != id {
                        let mut state = owner.state.lock().unwrap();
                        if state.pending.contains_key(&data.operation_id) {
                            return Err(AgentError::InvalidInput(
                                "prompt operation is already registered".into(),
                            ));
                        }
                        let pending = state.pending.remove(&id).expect("registered prompt load");
                        state.pending.insert(data.operation_id.clone(), pending);
                        for operation in state.owners.values_mut() {
                            if operation == &id {
                                *operation = data.operation_id.clone();
                            }
                        }
                        if state.configuration_owner.as_ref() == Some(&id) {
                            state.configuration_owner = Some(data.operation_id.clone());
                        }
                    }
                    Ok(())
                },
            ) {
                owner.finish(&id, Err(PromptConfigureError::from(error)));
            }
        });
        Ok(())
    }

    async fn adopt_tools_inner(
        &self,
        tools: ToolSetAdoption,
        cancel: CancellationToken,
    ) -> Result<ToolAdoptOutcome> {
        let (reply, result) = oneshot::channel();
        self.adoption
            .send(Adoption::Tools {
                tools,
                cancel,
                reply,
            })
            .map_err(|_| AgentError::Closed("Prompt".into()))?;
        result
            .await
            .map_err(|_| AgentError::Closed("Prompt".into()))?
    }

    async fn publish_tools(
        &self,
        tools: ToolSetAdoption,
        cancel: &CancellationToken,
    ) -> Result<ToolAdoptOutcome> {
        if cancel.is_cancelled() {
            return Ok(ToolAdoptOutcome::Superseded);
        }
        self.advance(self.timeline.sequence()).await?;
        let published = self
            .adopt(
                Vec::new(),
                None,
                Some(tools),
                |_, _| Vec::new(),
                |_| {
                    if cancel.is_cancelled() {
                        Err(AgentError::Cancelled("tool adoption superseded".into()))
                    } else {
                        Ok(())
                    }
                },
            )
            .await;
        match published {
            Ok(Some(sequence)) => Ok(ToolAdoptOutcome::Adopted { sequence }),
            Ok(None) => Ok(ToolAdoptOutcome::Unchanged),
            Err(AgentError::Cancelled(_)) => Ok(ToolAdoptOutcome::Superseded),
            Err(error) => Err(error),
        }
    }

    fn guide_baseline(&self) -> SystemPrompt {
        self.guide.compose(GuideComposeRequest {
            branch: self.branch_phase.identity().branch_id,
            base: None,
        })
    }

    fn listen_guide(self: &Arc<Self>, composed: SystemPrompt) {
        let branch_id = self.branch_phase.identity().branch_id;
        let branch_phase = self.branch_phase.clone();
        let owner = self.clone();
        self.tasks.spawn(async move {
            let seen = Arc::new(Mutex::new(composed));
            let moving = owner.clone();
            let delivery = move |system: SystemPrompt| -> BoxFuture<
                'static,
                std::result::Result<(), crate::prompt_guide::GuideObserveError>,
            > {
                let owner = moving.clone();
                let seen = seen.clone();
                Box::pin(async move {
                    if owner.branch_phase.phase() >= BranchPhase::Closing {
                        return Ok(());
                    }
                    {
                        let mut seen = seen.lock().unwrap();
                        if *seen == system {
                            return Ok(());
                        }
                        *seen = system;
                    }
                    let _ = owner.adoption.send(Adoption::Guide);
                    Ok(())
                })
            };
            let listening = owner.guide.observe(
                &owner.ctx,
                GuideComposeRequest {
                    branch: branch_id,
                    base: None,
                },
                delivery,
            );
            tokio::select! {
                biased;
                _ = branch_phase.closing() => {}
                _ = owner.lifecycle.cancelled() => {}
                result = listening => {
                    if let Err(error) = result {
                        tracing::debug!(%error, "the guide listener ended");
                    }
                }
            }
        });
    }

    async fn adopt_guide(&self) -> Result<()> {
        if self.projection.lock().unwrap().configuration.is_none() {
            return Ok(());
        }
        AssertUnwindSafe(async {
            self.advance(self.timeline.sequence()).await?;
            let (snapshot, configuration) = {
                let projection = self.projection.lock().unwrap();
                (
                    projection.snapshot.clone(),
                    projection.configuration.clone(),
                )
            };
            self.publisher
                .adopt_guide(&snapshot, configuration.as_ref())
                .await?;
            self.advance(self.timeline.sequence()).await.map(|_| ())
        })
        .catch_unwind()
        .await
        .unwrap_or_else(|panic| Err(AgentError::fault("Prompt", panic_message(panic))))
    }

    fn schedule_adoption(self: &Arc<Self>, event: Arc<AgentEvent>) -> Result<()> {
        match self.adoption.send(Adoption::Event(event)) {
            Ok(()) => Ok(()),
            Err(_) if self.lifecycle.is_cancelled() => Ok(()),
            Err(_) => Err(AgentError::Closed("Prompt".into())),
        }
    }

    async fn consume_result(&self, id: &str) -> Result<()> {
        let (update, loaded, valid) = {
            let mut state = self.state.lock().unwrap();
            let Some(pending) = state.pending.get_mut(id) else {
                return Ok(());
            };
            let (update, cancelled, loaded) = {
                let update = pending.update.clone();
                let cancelled = pending.cancel.is_cancelled();
                let loaded = pending.loaded.take().ok_or_else(|| {
                    AgentError::fault(
                        "Prompt",
                        "configure result consumed before loading completed",
                    )
                })?;
                (update, cancelled, loaded)
            };
            let valid = !state.closed
                && !cancelled
                && update.sources.iter().all(|target| {
                    state
                        .owners
                        .get(&(target.source.clone(), target.scope.clone()))
                        .is_some_and(|owner| owner == id)
                })
                && (update.model.is_none() || state.configuration_owner.as_deref() == Some(id));
            (update, loaded, valid)
        };
        if !valid {
            self.finish(id, Ok(ConfigureOutcome::Superseded));
            return Ok(());
        }
        let loaded = match loaded {
            Ok(value) => value,
            Err(error) => {
                self.finish(id, Err(error));
                return Ok(());
            }
        };
        if loaded.len() != update.sources.len() {
            self.finish(id, Ok(ConfigureOutcome::Superseded));
            return Ok(());
        }
        if let Err(error) = self.advance(self.timeline.sequence()).await {
            self.finish(id, Err(PromptConfigureError::from(error.clone())));
            return Err(error);
        }
        let scopes: Vec<_> = update
            .sources
            .iter()
            .map(|target| target.scope.clone())
            .collect();
        self.ensure_scopes(&scopes, self.timeline.sequence())
            .await?;
        let changes = {
            let projection = self.projection.lock().unwrap();
            let current = &projection.snapshot;
            if update
                .sources
                .iter()
                .any(|target| !current.active(&target.scope))
            {
                self.finish(id, Ok(ConfigureOutcome::Superseded));
                return Ok(());
            }
            let mut changes = Vec::new();
            for (target, value) in loaded {
                let key = (target.source.clone(), target.scope.clone());
                match value {
                    Some(entry) if current.entries.get(&key) != Some(&entry) => {
                        changes.push(PromptChange::Set { entry });
                    }
                    None if current.entries.contains_key(&key) => {
                        changes.push(PromptChange::Revoke {
                            source: target.source,
                            scope: target.scope,
                        })
                    }
                    _ => {}
                }
            }
            changes
        };
        match self
            .adopt(changes, update.model, None, context_rules, |events| {
                let mut state = self.state.lock().unwrap();
                let valid = !state.closed
                    && state.pending.get(id).is_some_and(|pending| {
                        !pending.cancel.is_cancelled()
                            && pending.versions.iter().all(|(key, version)| {
                                state
                                    .adopted_versions
                                    .get(key)
                                    .is_none_or(|&adopted| *version >= adopted)
                            })
                    });
                if !valid {
                    return Err(AgentError::Cancelled("prompt adoption superseded".into()));
                }
                state
                    .pending
                    .get_mut(id)
                    .expect("valid pending adoption")
                    .waiting_through = events
                    .iter()
                    .rev()
                    .find(|event| !matches!(event.kind, EventKind::InputMessage(_)))
                    .map(|event| event.sequence);
                Ok(())
            })
            .await
        {
            Ok(Some(_)) => self.finish(id, Ok(ConfigureOutcome::Adopted)),
            Ok(None) => self.finish(id, Ok(ConfigureOutcome::Unchanged)),
            Err(AgentError::Cancelled(_)) => self.finish(id, Ok(ConfigureOutcome::Superseded)),
            Err(error) => {
                self.finish(id, Err(PromptConfigureError::from(error.clone())));
                return Err(error);
            }
        }
        Ok(())
    }

    async fn adopt(
        &self,
        changes: Vec<PromptChange>,
        model: Option<ModelSelection>,
        tools: Option<ToolSetAdoption>,
        inputs: impl FnOnce(&PromptSnapshot, &[PromptChange]) -> Vec<InputBlock> + Send,
        register: impl FnOnce(&[Arc<AgentEvent>]) -> Result<()> + Send,
    ) -> Result<Option<u64>> {
        let sequence = {
            let projection = self.projection.lock().unwrap();
            self.publisher.publish(
                (&projection.snapshot, projection.configuration.as_ref()),
                changes,
                model,
                tools,
                inputs,
                register,
            )?
        };
        if let Some(sequence) = sequence {
            self.publisher.await_published(sequence).await?;
            self.advance(sequence).await?;
        }
        Ok(sequence)
    }

    async fn configure_inner(
        self: Arc<Self>,
        request: PromptConfigure,
    ) -> std::result::Result<ConfigureOutcome, PromptConfigureError> {
        self.ensure_open()?;
        let mut targets = Vec::with_capacity(request.sources.len() + request.reload.len());
        for source in &request.sources {
            if let Some(entry) = &source.entry {
                validate_entry(&source.target, entry).map_err(PromptConfigureError::from)?;
            }
            targets.push(source.target.clone());
        }
        targets.extend(request.reload);
        let update = ConfigureUpdate {
            sources: targets,
            model: request.model,
        };
        Self::validate_update(&update).map_err(PromptConfigureError::from)?;
        let mut given = BTreeMap::new();
        let mut versions = BTreeMap::new();
        for source in request.sources {
            let key = (source.target.source, source.target.scope);
            if let Some(version) = source.version {
                versions.insert(key.clone(), version);
            }
            given.insert(key, source.entry);
        }
        if !versions.is_empty() {
            let coalesced = {
                let mut state = self.state.lock().unwrap();
                self.ensure_open_locked(&state)?;
                let stale = versions.iter().any(|(key, version)| {
                    state
                        .adopted_versions
                        .get(key)
                        .is_some_and(|&adopted| adopted > *version)
                        || state.pending.values().any(|pending| {
                            !pending.cancel.is_cancelled()
                                && pending
                                    .versions
                                    .get(key)
                                    .is_some_and(|&pending_version| pending_version > *version)
                        })
                });
                if stale {
                    return Ok(ConfigureOutcome::Superseded);
                }
                if update.model.is_none() && update.sources.len() == versions.len() {
                    state
                        .pending
                        .values_mut()
                        .find(|pending| {
                            !pending.cancel.is_cancelled()
                                && pending.update.model.is_none()
                                && pending.update.sources.len() == pending.versions.len()
                                && pending.versions == versions
                        })
                        .map(|pending| {
                            let (send, receive) = oneshot::channel();
                            pending.reply.push(send);
                            receive
                        })
                } else {
                    None
                }
            };
            if let Some(receive) = coalesced {
                return receive.await.map_err(|_| PromptConfigureError::Commit {
                    message: "configure operation ended without result".into(),
                })?;
            }
        }
        self.submit(update, given, versions).await
    }

    async fn submit(
        &self,
        update: ConfigureUpdate,
        given: BTreeMap<Key, Option<PromptEntry>>,
        versions: BTreeMap<Key, u64>,
    ) -> std::result::Result<ConfigureOutcome, PromptConfigureError> {
        let id = Uuid::new_v4().to_string();
        let (send, receive) = oneshot::channel();
        self.timeline
            .append_registered(
                EventKind::PromptConfigureRequest(PromptConfigureControlData { operation_id: id })
                    .into(),
                |event| {
                    let EventKind::PromptConfigureRequest(data) = &event.kind else {
                        unreachable!("before preserves event kind")
                    };
                    self.register(
                        data.operation_id.clone(),
                        update,
                        given,
                        versions,
                        Some(send),
                    )
                },
            )
            .map_err(PromptConfigureError::from)?;
        receive.await.map_err(|_| PromptConfigureError::Commit {
            message: "configure operation ended without result".into(),
        })?
    }
}

pub struct PromptPlugin {
    timeline: rutis::host::Key<Timeline>,
    dispatcher: rutis::host::Key<Dispatcher>,
    sources: rutis::host::Key<PromptSources>,
    publisher: rutis::host::Key<ConfigurationPublisher>,
    lifecycle: rutis::host::Key<BranchLifecycle>,
    scope: rutis::host::Key<dim_agent_runtime::SessionScope>,
    branch_phase: rutis::host::Key<BranchLifecycle>,
    opening: rutis::host::Key<BranchOpening>,
    guide: rutis::host::Key<GuideEntries>,
    state: rutis::host::Key<StateCell<PromptSnapshot>>,
    prompt: rutis::host::Key<Prompt>,
}
impl PromptPlugin {
    pub fn new(names: &Names<'_>) -> std::result::Result<Self, Error> {
        Ok(Self {
            timeline: names.key()?,
            dispatcher: names.key()?,
            sources: names.key()?,
            publisher: names.key()?,
            lifecycle: names.key()?,
            scope: names.key()?,
            branch_phase: names.key()?,
            opening: rutis::host::Key::of().instance(names.instance(BRANCH_GROUP)?),
            guide: names.key()?,
            state: names.state_cell()?,
            prompt: names.key()?,
        })
    }
}
impl DynPlugin for PromptPlugin {
    fn name(&self) -> &str {
        "Prompt"
    }
    fn injects(&self) -> Vec<TypeKey> {
        vec![
            self.lifecycle.erase(),
            self.timeline.erase(),
            self.dispatcher.erase(),
            self.sources.erase(),
            self.publisher.erase(),
            self.scope.erase(),
            self.branch_phase.erase(),
            self.opening.erase(),
            self.guide.erase(),
        ]
    }
    fn apply<'a>(&'a self, ctx: &'a Ctx) -> BoxFuture<'a, rutis::Result<Effect>> {
        Box::pin(async move {
            let timeline = ctx.require_at(&self.timeline)?;
            let dispatcher = ctx.require_at(&self.dispatcher)?;
            let sources = ctx.require_at(&self.sources)?;
            let publisher = ctx.require_at(&self.publisher)?;
            let _lifecycle = ctx.require_at(&self.lifecycle)?;
            let scope = ctx.require_at(&self.scope)?;
            let branch_phase = ctx.require_at(&self.branch_phase)?;
            let opening = ctx.require_at(&self.opening)?;
            let guide = ctx.require_at(&self.guide)?;
            if ctx.cancellation_token().is_cancelled() {
                return Ok(Effect::Done);
            }
            let (adoption, mut adoptions) = tokio::sync::mpsc::unbounded_channel();
            let state = Arc::new(StateCell::new(PromptSnapshot::default()));
            let service = Arc::new(Prompt {
                this: std::sync::OnceLock::new(),
                sources,
                publisher,
                timeline: timeline.clone(),
                dispatcher: dispatcher.clone(),
                scope,
                lifecycle: ctx.cancellation_token(),
                branch_phase,
                opening,
                opened: tokio::sync::watch::channel(None).0,
                guide,
                ctx: ctx.clone(),
                tasks: TaskTracker::new(),
                state: Mutex::new(PromptState::default()),
                snapshot: state.clone(),
                projection: Mutex::new(recovery::Projection::default()),
                adoption,
            });

            let _ = service.this.set(std::sync::Arc::downgrade(&service));
            let owner = service.clone();
            ctx.effect(move || async move {
                owner.lifecycle.cancel();
                {
                    let mut state = owner.state.lock().unwrap();
                    state.closed = true;
                    for pending in state.pending.values() {
                        pending.cancel.cancel();
                    }
                }
                owner.tasks.close();
                owner.tasks.wait().await;
                let ids = owner
                    .state
                    .lock()
                    .unwrap()
                    .pending
                    .keys()
                    .cloned()
                    .collect::<Vec<_>>();
                let error = if owner.branch_phase.phase() >= BranchPhase::Closing {
                    PromptConfigureError::Closed {
                        message: "Prompt is closed".into(),
                    }
                } else {
                    PromptConfigureError::Reloading {
                        message: CAPABILITY_RELOADING.into(),
                    }
                };
                for id in ids {
                    owner.finish(&id, Err(error.clone()));
                }
                Ok(())
            })?;

            let gate = Arc::new(tokio::sync::Mutex::new(0u64));
            let mut projecting = gate.lock().await;
            let handler_gate = gate.clone();
            let prompt = service.clone();
            dispatcher.listen(
                ctx,
                "Prompt".to_owned(),
                vec![
                    "prompt/configure-request".to_owned(),
                    "prompt/configure-result".to_owned(),
                    "prompt/changed".to_owned(),
                    "context/configured".to_owned(),
                    "turn/start".to_owned(),
                    "turn/end".to_owned(),
                    "branch/start".to_owned(),
                    "branch/resume".to_owned(),
                    "context/scope".to_owned(),
                    "stop/interrupt".to_owned(),
                    recovery::KEY.to_owned(),
                ],
                Arc::new(move |event| {
                    let prompt = prompt.clone();
                    let gate = handler_gate.clone();
                    Box::pin(async move {
                        let result: std::result::Result<(), AgentError> = async move {
                            let projected_through = *gate.lock().await;
                            if event.sequence <= projected_through {
                                return Ok(());
                            }
                            {
                                let state = prompt.state.lock().unwrap();
                                for pending in state.pending.values() {
                                    let sources = &pending.update.sources;
                                    let expired = sources.iter().any(|target| match &event.kind {
                                        EventKind::TurnEnd(data) => matches!(
                                            &target.scope,
                                            PromptScope::Turn { id, .. } if id == &data.turn_id
                                        ),
                                        EventKind::BranchStart(_) => {
                                            matches!(target.scope, PromptScope::Turn { .. })
                                        }
                                        EventKind::ContextScope(data)
                                            if data.status == ContextScopeStatus::Ended =>
                                        {
                                            target.scope == data.scope
                                        }
                                        _ => false,
                                    });
                                    let interrupted = matches!(
                                        &event.kind,
                                        EventKind::StopInterrupt(data)
                                            if data.scope == InterruptScope::Branch
                                    );
                                    if expired || interrupted {
                                        pending.cancel.cancel();
                                    }
                                }
                            }
                            let delivered = match &event.kind {
                                EventKind::PromptChanged(data) => {
                                    recovery::delivered(
                                        &prompt.timeline,
                                        &prompt.branch_phase.identity().branch_id,
                                        data,
                                        event.sequence,
                                    )
                                    .await?
                                }
                                _ => true,
                            };
                            let opening = {
                                let mut projection = prompt.projection.lock().unwrap();
                                if event.kind.key() == recovery::KEY {
                                    let EventKind::Extension(data) = &event.kind else {
                                        unreachable!("private recovery event")
                                    };
                                    if data
                                        .data()
                                        .get("schema")
                                        .and_then(serde_json::Value::as_str)
                                        != Some(recovery::SCHEMA)
                                    {
                                        return Err(AgentError::fault(
                                            "Prompt",
                                            "unsupported recovery schema",
                                        ));
                                    }
                                    projection.publish(&prompt, event.sequence);
                                } else {
                                    projection.step(
                                        &prompt,
                                        &event.id,
                                        event.sequence,
                                        &event.kind,
                                        delivered,
                                    )?;
                                }
                                if matches!(
                                    event.kind,
                                    EventKind::BranchStart(_) | EventKind::BranchResume(_)
                                ) {
                                    let (sequence, snapshot) =
                                        projection.opening.take().ok_or_else(|| {
                                            AgentError::fault("Prompt", "missing opening snapshot")
                                        })?;
                                    if sequence != event.sequence {
                                        return Err(AgentError::fault(
                                            "Prompt",
                                            "opening snapshot has advanced",
                                        ));
                                    }
                                    Some(snapshot)
                                } else {
                                    None
                                }
                            };
                            if let Some(snapshot) = opening {
                                let (reply, opened) = oneshot::channel();
                                prompt.opening.admit(Box::pin(async move {
                                    opened
                                        .await
                                        .map_err(|_| AgentError::Closed("Prompt".into()))?
                                }))?;
                                prompt
                                    .adoption
                                    .send(Adoption::Open {
                                        event: event.clone(),
                                        snapshot: Box::new(snapshot),
                                        reply,
                                    })
                                    .map_err(|_| AgentError::Closed("Prompt".into()))?;
                            } else if matches!(
                                event.kind,
                                EventKind::PromptConfigureRequest(_)
                                    | EventKind::PromptConfigureResult(_)
                            ) {
                                prompt.schedule_adoption(event)?;
                            }
                            Ok(())
                        }
                        .await;
                        result.map_err(Into::into)
                    })
                }),
            )?;
            let projected_through = timeline.sequence();
            #[cfg(feature = "testing")]
            testing::rebuild_stopped(
                &service.branch_phase.identity().session_id,
                &service.branch_phase.identity().branch_id,
            )
            .await;
            let projection = recovery::Projection::restore(&service, projected_through).await?;
            state.set(projection.snapshot.clone());
            *service.projection.lock().unwrap() = projection;
            *projecting = projected_through;
            drop(projecting);
            let owner = service.clone();
            service.tasks.spawn(async move {
                loop {
                    let item = tokio::select! {
                        biased;
                        _ = owner.lifecycle.cancelled() => break,
                        item = adoptions.recv() => item,
                    };
                    let result = match item {
                        None => break,
                        Some(Adoption::Event(event)) => AssertUnwindSafe(async {
                            match &event.kind {
                                EventKind::PromptConfigureRequest(data) => {
                                    owner.start(&data.operation_id)
                                }
                                EventKind::PromptConfigureResult(data) => {
                                    owner.consume_result(&data.operation_id).await
                                }
                                _ => unreachable!("only configure controls retain an event"),
                            }
                        })
                        .catch_unwind()
                        .await
                        .unwrap_or_else(|panic| {
                            Err(AgentError::fault("Prompt", panic_message(panic)))
                        }),
                        Some(Adoption::Open {
                            event,
                            snapshot,
                            reply,
                        }) => {
                            let composed = owner.guide_baseline();
                            let mut result =
                                AssertUnwindSafe(async { owner.open(&event, *snapshot).await })
                                    .catch_unwind()
                                    .await
                                    .unwrap_or_else(|panic| {
                                        Err(AgentError::fault("Prompt", panic_message(panic)))
                                    });
                            if result.is_ok() {
                                owner.listen_guide(composed);
                                result = owner.adopt_guide().await;
                            }
                            owner.opened.send_replace(Some(result.clone()));
                            let _ = reply.send(result.clone());
                            result
                        }
                        Some(Adoption::Guide) => owner.adopt_guide().await,
                        Some(Adoption::Tools {
                            tools,
                            cancel,
                            reply,
                        }) => {
                            let result = AssertUnwindSafe(owner.publish_tools(tools, &cancel))
                                .catch_unwind()
                                .await
                                .unwrap_or_else(|panic| {
                                    Err(AgentError::fault("Prompt", panic_message(panic)))
                                });
                            let _ = reply.send(result.clone());
                            result.map(|_| ())
                        }
                    };
                    if let Err(error) = result
                        && !matches!(
                            error,
                            AgentError::Cancelled(_)
                                | AgentError::Closed(_)
                                | AgentError::InvalidInput(_)
                        )
                    {
                        owner.scope.report_fault(error.into());
                        break;
                    }
                }
            });

            ctx.provide_at(self.state.clone(), state)?;
            ctx.provide_at(
                rutis::host::Key::<Prompt>::of().instance(rutis::host::CtxHost::instance(ctx)),
                service.clone(),
            )?;
            ctx.provide_at::<Prompt>(self.prompt.clone(), service)?;
            Ok(Effect::Done)
        })
    }
}

#[derive(Clone, Debug, Default, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct PromptConfigure {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<ModelSelection>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub sources: Vec<PromptSourceAdoption>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub reload: Vec<PromptSourceTarget>,
}

#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct PromptSourceAdoption {
    pub target: PromptSourceTarget,
    #[serde(default)]
    pub entry: Option<PromptEntry>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub version: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize, thiserror::Error)]
#[serde(tag = "code", rename_all = "snake_case")]
pub enum PromptConfigureError {
    #[error("{message}")]
    InvalidInput { message: String },
    #[error("{message}")]
    SourceFailed { message: String },
    #[error("{message}")]
    Closed { message: String },
    #[error("{message}")]
    Reloading { message: String },
    #[error("{message}")]
    Cancelled { message: String },
    #[error("{message}")]
    Commit { message: String },
}

impl From<AgentError> for PromptConfigureError {
    fn from(error: AgentError) -> Self {
        let message = error.to_string();
        match error {
            AgentError::InvalidInput(_) => Self::InvalidInput { message },
            AgentError::Closed(_) | AgentError::BranchEnded(_) => Self::Closed { message },
            AgentError::Reloading(_) => Self::Reloading { message },
            AgentError::Cancelled(_) => Self::Cancelled { message },
            _ => Self::Commit { message },
        }
    }
}

#[rutis::service]
impl Prompt {
    pub fn adopted_version(&self, target: PromptSourceTarget) -> Option<u64> {
        self.state
            .lock()
            .unwrap()
            .adopted_versions
            .get(&(target.source, target.scope))
            .copied()
    }

    pub async fn configure(
        &self,
        request: PromptConfigure,
    ) -> std::result::Result<ConfigureOutcome, PromptConfigureError> {
        let this = self
            .this
            .get()
            .and_then(std::sync::Weak::upgrade)
            .ok_or_else(|| PromptConfigureError::Closed {
                message: "Prompt is closed".into(),
            })?;
        this.configure_inner(request).await
    }
}

impl Prompt {
    fn snapshot_inner(&self) -> crate::prompt_state::PromptSnapshot {
        self.snapshot.get()
    }

    async fn adopted_configuration_inner(&self) -> Result<(Option<ModelConfiguration>, u64)> {
        let captured = self.timeline.committed();
        #[cfg(feature = "testing")]
        testing::read_captured(
            &self.branch_phase.identity().session_id,
            &self.branch_phase.identity().branch_id,
        )
        .await;
        if self.branch_phase.phase() >= BranchPhase::Closing {
            return Err(AgentError::Cancelled("prompt adoption".into()));
        }
        #[cfg(feature = "testing")]
        testing::read_checked(
            &self.branch_phase.identity().session_id,
            &self.branch_phase.identity().branch_id,
        )
        .await;
        let through = self.advance_active(captured).await?;
        let projection = self.projection.lock().unwrap();
        let configuration = projection
            .configuration
            .as_ref()
            .map(|data| (*data.settings).clone());
        Ok((configuration, projection.source_through.max(through)))
    }

    async fn initial_completion_inner(&self) -> Result<()> {
        let mut opened = self.opened.subscribe();
        loop {
            if let Some(result) = opened.borrow_and_update().clone() {
                return result;
            }
            tokio::select! {
                _ = self.branch_phase.closing() => return Err(AgentError::Cancelled("initial prompt".into())),
                _ = self.lifecycle.cancelled() => return Err(AgentError::Closed("Prompt".into())),
                changed = opened.changed() => changed.map_err(|_| AgentError::Closed("Prompt".into()))?,
            }
        }
    }

    async fn open(&self, event: &AgentEvent, mut current: PromptSnapshot) -> Result<()> {
        let Some(initial) = self.sources.initial() else {
            return Ok(());
        };
        let new_session = matches!(
            &event.kind,
            EventKind::BranchStart(BranchStartData { parent: None, .. })
        );
        let adopt_initial =
            new_session || (current.configuration.is_none() && initial.model.is_some());
        let update = if adopt_initial {
            initial
        } else {
            ConfigureUpdate {
                sources: initial.sources.clone(),
                model: None,
            }
        };
        Self::validate_update(&update)?;
        let scopes: Vec<_> = update
            .sources
            .iter()
            .map(|target| target.scope.clone())
            .collect();
        self.opening_scopes(&mut current, &scopes, event.sequence)
            .await?;
        let cancel = self.lifecycle.child_token();
        let load = self.load(&update, BTreeMap::new(), cancel.clone());
        tokio::pin!(load);
        let loaded = tokio::select! {
            result = &mut load => result.map_err(|error| match error {
                PromptConfigureError::InvalidInput { message }
                | PromptConfigureError::SourceFailed { message } => {
                    AgentError::InvalidInput(message)
                }
                PromptConfigureError::Closed { message } => AgentError::Closed(message),
                PromptConfigureError::Reloading { message } => AgentError::Reloading(message),
                PromptConfigureError::Cancelled { message } => AgentError::Cancelled(message),
                PromptConfigureError::Commit { message } => AgentError::fault("Prompt", message),
            })?,
            _ = self.branch_phase.closing() => {
                cancel.cancel();
                let _ = load.await;
                return Err(AgentError::Cancelled("initial prompt".into()));
            }
        };
        if cancel.is_cancelled()
            || matches!(
                self.branch_phase.phase(),
                BranchPhase::Closing | BranchPhase::Closed
            )
        {
            return Err(AgentError::Cancelled("initial prompt".into()));
        }
        if update
            .sources
            .iter()
            .any(|target| !current.active(&target.scope))
        {
            return Err(AgentError::InvalidInput(
                "initial prompt contains an inactive scope".into(),
            ));
        }
        let system = |entry: Option<&PromptEntry>| {
            entry.is_some_and(|entry| entry.delivery == PromptDelivery::System)
        };
        let changes = loaded
            .into_iter()
            .filter_map(|(target, value)| {
                let key = (target.source, target.scope);
                let old = current.entries.get(&key);
                if !adopt_initial && (system(old) || system(value.as_ref())) {
                    return None;
                }
                match value {
                    Some(entry) if old != Some(&entry) => Some(PromptChange::Set { entry }),
                    None if old.is_some() => Some(PromptChange::Revoke {
                        source: key.0,
                        scope: key.1,
                    }),
                    _ => None,
                }
            })
            .collect();
        self.advance(self.timeline.sequence()).await?;
        self.ensure_scopes(&scopes, self.timeline.sequence())
            .await?;
        self.adopt(changes, update.model.clone(), None, context_rules, |_| {
            if cancel.is_cancelled()
                || matches!(
                    self.branch_phase.phase(),
                    BranchPhase::Closing | BranchPhase::Closed
                )
            {
                Err(AgentError::Cancelled("initial prompt".into()))
            } else {
                Ok(())
            }
        })
        .await?;
        Ok(())
    }
}

fn context_changes(
    before: &PromptSnapshot,
    adopted: &[PromptChange],
    ended: bool,
) -> Vec<InputBlock> {
    let mut targets = BTreeMap::new();
    for change in adopted {
        match change {
            PromptChange::Set { entry } => {
                targets.insert((&entry.source, &entry.scope), Some(entry));
            }
            PromptChange::Revoke { source, scope } => {
                targets.insert((source, scope), None);
            }
        }
    }
    let mut changes = Vec::new();
    for ((source, scope), new) in targets {
        let key = (source.clone(), scope.clone());
        let old = before
            .entries
            .get(&key)
            .filter(|entry| entry.delivery != PromptDelivery::System);
        let new = new.filter(|entry| entry.delivery != PromptDelivery::System);
        if old != new
            && let Some(entry) = new.or(old)
        {
            changes.push((entry, old.is_some(), new));
        }
    }
    changes.sort_by_key(|(entry, _, _)| (entry.order, &entry.source, &entry.scope));
    changes
        .into_iter()
        .map(|(entry, old, new)| context_input(entry, old, new, ended))
        .collect()
}

fn context_input(
    entry: &PromptEntry,
    old: bool,
    new: Option<&PromptEntry>,
    ended: bool,
) -> InputBlock {
    let (source, scope) = (&entry.source, &entry.scope);
    let key = format!(
        "{}:{source}:{}",
        if entry.delivery == PromptDelivery::State {
            "state"
        } else {
            "rule"
        },
        serde_json::to_string(scope).expect("prompt scope serializes")
    );
    match (entry.delivery, new) {
        (PromptDelivery::State, Some(new)) => context_block::raw(
            format!(
                "<dim-state source=\"{}\">{}</dim-state>",
                context_block::attr(source),
                new.body
            ),
            Some(key),
        ),
        (PromptDelivery::State, None) => context_block::retire(
            format!(
                "<dim-state source=\"{}\" cleared=\"true\"></dim-state>",
                context_block::attr(source)
            ),
            key,
        ),
        (_, Some(new)) => context_block::raw(
            rule_text(
                source,
                scope,
                if old { "replace" } else { "set" },
                &new.body,
            ),
            Some(key),
        ),
        (_, None) => {
            let scope_text = context_block::text(&scope_text(scope));
            let (op, body) = if ended {
                (
                    "expired",
                    format!(
                        "{scope_text} has ended, so this rule no longer applies there. Other scopes are unaffected."
                    ),
                )
            } else {
                (
                    "revoke",
                    format!(
                        "This rule no longer applies to {scope_text}. Other scopes are unaffected."
                    ),
                )
            };
            context_block::retire(rule_text(source, scope, op, &body), key)
        }
    }
}

fn rule_text(source: &str, scope: &PromptScope, op: &str, body: &str) -> String {
    context_block::element(
        "dim-rule",
        &[
            ("source", source),
            ("scope", &scope_text(scope)),
            ("op", op),
        ],
        body,
    )
}

fn scope_text(scope: &PromptScope) -> String {
    match scope {
        PromptScope::Branch { .. } => "branch".into(),
        PromptScope::Turn { id, .. } => format!("turn {id}"),
        PromptScope::Task { id, .. } => format!("task {id}"),
    }
}

pub(crate) fn adopt_tools<'a>(
    prompt: &'a Prompt,
    tools: ToolSetAdoption,
    cancel: CancellationToken,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<ToolAdoptOutcome>> + Send + 'a>> {
    Box::pin(prompt.adopt_tools_inner(tools, cancel))
}

pub async fn initial_completion(prompt: &Prompt) -> Result<()> {
    prompt.initial_completion_inner().await
}

pub fn snapshot(prompt: &Prompt) -> crate::prompt_state::PromptSnapshot {
    prompt.snapshot_inner()
}

pub async fn adopted_configuration(prompt: &Prompt) -> Result<(Option<ModelConfiguration>, u64)> {
    prompt.adopted_configuration_inner().await
}
