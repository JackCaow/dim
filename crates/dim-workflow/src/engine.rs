//! Declarative run execution: admission, stage launch, input delivery,
//! history polling, stop and reporting.

use crate::document::DefinitionSource;
use crate::owner::{
    Caller, Shared, WorkflowError, need, now, policy, read_store, read_token, update_store,
};
use crate::store::{
    MAX_LOG_MESSAGE_BYTES, MAX_LOGS, MAX_STAGE_REASON_BYTES, MAX_STAGE_RESULT_BYTES,
    MAX_STAGE_RESULTS_BYTES, MAX_STORE_BYTES, Report, ReportTo, Run, RunSource, RunState, RunStore,
    Stage, StageState, StartedBy, committed_bytes,
};
use dim_agent_types::markup::escaped;
use dim_agent_types::{
    ContentBlock, DEFAULT_BRANCH_ID, InputBlock, InputMessageData, InputMode, PermissionPolicy,
    UserInput,
};
use rutis_bridge::session::{HostDispatch, settle};
use serde_json::{Map, Value, json};
use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;
use tokio::time::sleep;

const POLL: Duration = Duration::from_secs(1);
const CLOSE_GRACE: Duration = Duration::from_secs(10);
const REPORT_PREVIEW_BYTES: usize = 4 * 1024;

pub struct StartRequest {
    pub name: String,
    pub source: Option<DefinitionSource>,
    pub cwd: String,
    pub params: Map<String, Value>,
    pub report_to: Option<ReportTo>,
    pub started_by: StartedBy,
    pub cancel: Option<tokio_util::sync::CancellationToken>,
}

pub async fn restore(
    shared: &Shared,
    runs: crate::store::RunStore,
) -> Result<Vec<String>, WorkflowError> {
    let mut store = runs;
    let mut pending = Vec::new();
    let mut interrupted = false;
    for run in &mut store.runs {
        if run.state.is_terminal() {
            continue;
        }
        interrupted = true;
        for stage in &mut run.stages {
            match stage.state {
                StageState::Launching | StageState::Running => {
                    stage.state = StageState::Lost;
                    stage.reason = Some("owner_interrupted".into());
                }
                StageState::Waiting => stage.state = StageState::Skipped,
                _ => {}
            }
        }
        finish(run, RunState::Interrupted);
    }
    for run in &store.runs {
        if matches!(run.report, Report::Pending { .. }) {
            pending.push(run.run_id.clone());
        }
    }
    if interrupted {
        update_store(shared, move |current| {
            *current = store;
            Ok(())
        })
        .await?;
    }
    Ok(pending)
}

pub async fn start(
    shared: &std::sync::Arc<Shared>,
    request: StartRequest,
) -> Result<Run, WorkflowError> {
    shared.available()?;
    let loaded = shared.catalog.load(&request.cwd).await?;
    let entry = shared
        .catalog
        .select_entry(&loaded, &request.name, request.source)
        .map_err(|error| {
            if error.message().starts_with("definition_not_found") {
                WorkflowError::new("definition_not_found", error.message())
            } else {
                error.into()
            }
        })?;
    let definition = entry
        .definition
        .clone()
        .ok_or_else(|| WorkflowError::invalid_definition("definition is invalid"))?;
    for step in definition.steps() {
        for stage in step.stages() {
            if !stage.is_local() {
                return Err(WorkflowError::new(
                    "member_target_unavailable",
                    "no member target provider is installed",
                ));
            }
        }
    }
    let params = definition.accept_parameters(Some(&request.params))?;
    let stages: Vec<Stage> = definition
        .steps()
        .iter()
        .enumerate()
        .flat_map(|(index, step)| {
            step.stages().iter().map(move |stage| Stage {
                id: stage.id.clone(),
                step: index as u32,
                state: StageState::Waiting,
                session_id: None,
                agent_id: None,
                submission_id: None,
                input_event_id: None,
                result_text: None,
                reason: None,
                legacy: false,
            })
        })
        .collect();
    let run = Run {
        run_id: uuid::Uuid::new_v4().to_string(),
        name: definition.name.clone(),
        source: match entry.source {
            DefinitionSource::User => RunSource::User,
            DefinitionSource::Project => RunSource::Project,
            DefinitionSource::Plugin => RunSource::Plugin,
        },
        definition,
        params,
        cwd: request.cwd,
        resource_node: None,
        policy_cap: None,
        report_to: request.report_to,
        started_by: request.started_by,
        created_at: now(),
        ended_at: None,
        state: RunState::Running,
        stages,
        log: Vec::new(),
        report: Report::None,
        result_text: None,
    };
    let max_runs = loaded.document.max_concurrent_runs as usize;
    let max_stages = loaded.document.max_concurrent_stages as usize;
    let max_stage_ms = loaded.document.max_stage_ms;
    let max_run_ms = loaded.document.max_run_ms;
    if shared.closing.is_cancelled() {
        return Err(WorkflowError::service_reloading());
    }
    if request
        .cancel
        .as_ref()
        .is_some_and(|cancel| cancel.is_cancelled())
    {
        return Err(WorkflowError::new("cancelled", "start was cancelled"));
    }
    ensure_room(shared, &run).await?;
    let stored = run.clone();
    let closing = shared.closing.clone();
    let cancel = request.cancel.clone();
    if let Err(error) = update_store(shared, move |store| {
        if closing.is_cancelled() {
            return Err(WorkflowError::service_reloading());
        }
        if cancel.as_ref().is_some_and(|cancel| cancel.is_cancelled()) {
            return Err(WorkflowError::new("cancelled", "start was cancelled"));
        }
        let active = store
            .runs
            .iter()
            .filter(|run| !run.state.is_terminal())
            .count();
        if active >= max_runs {
            return Err(WorkflowError::new(
                "limit_exceeded",
                "max_concurrent_runs is reached",
            ));
        }
        let mut stored = stored;
        log(&mut stored, "Run accepted");
        store.runs.push(stored);
        if store.projected_bytes() > MAX_STORE_BYTES {
            return Err(WorkflowError::new(
                "limit_exceeded",
                "the run store has no room for this run",
            ));
        }
        Ok(())
    })
    .await
    {
        let admitted = read_store(shared).await.ok().is_some_and(|store| {
            store
                .runs
                .iter()
                .any(|candidate| candidate.run_id == run.run_id)
        });
        if admitted {
            return Err(WorkflowError::new(
                "storage_failure",
                format!(
                    "run {} was admitted but its store publication failed: {}",
                    run.run_id, error.message
                ),
            ));
        }
        return Err(error);
    }
    shared.run_token(&run.run_id);
    let owner = shared.clone();
    let id = run.run_id.clone();
    if !shared.spawn(async move {
        drive(owner, &id, max_stages, max_stage_ms, max_run_ms).await;
    }) {
        let id = run.run_id.clone();
        return match update_store(shared, move |store| {
            let run = store
                .runs
                .iter_mut()
                .find(|run| run.run_id == id)
                .ok_or_else(WorkflowError::run_not_found)?;
            for stage in &mut run.stages {
                if !stage.state.is_terminal() {
                    stage.state = StageState::Lost;
                    stage.reason = Some("owner_interrupted".into());
                }
            }
            finish(run, RunState::Interrupted);
            Ok(run.clone())
        })
        .await
        {
            Ok(settled) => Ok(settled),
            Err(error) => Err(WorkflowError::new(
                "storage_failure",
                format!(
                    "run {} was admitted but its settlement failed: {}",
                    run.run_id, error.message
                ),
            )),
        };
    }
    Ok(run)
}

async fn ensure_room(shared: &Shared, new_run: &Run) -> Result<(), WorkflowError> {
    read_token(shared).await?;
    let store = read_store(shared).await?;
    let mut projected = store.runs.clone();
    projected.push(new_run.clone());
    if (RunStore { runs: projected }).projected_bytes() <= MAX_STORE_BYTES {
        return Ok(());
    }
    let candidates: Vec<String> = store
        .settled_terminals()
        .into_iter()
        .map(|run| run.run_id.clone())
        .collect();
    let mut remaining = store.runs.clone();
    for candidate in candidates {
        let Some(run) = remaining
            .iter()
            .find(|run| run.run_id == candidate)
            .cloned()
        else {
            continue;
        };
        let referenced: BTreeSet<String> = remaining
            .iter()
            .filter(|run| run.run_id != candidate)
            .flat_map(|run| {
                run.stages
                    .iter()
                    .filter_map(|stage| stage.session_id.clone())
            })
            .collect();
        if run
            .stages
            .iter()
            .filter_map(|stage| stage.session_id.as_deref())
            .any(|session| referenced.contains(session))
        {
            continue;
        }
        if !delete_run_sessions(shared, &run).await {
            continue;
        }
        remaining.retain(|run| run.run_id != candidate);
        let mut projected = remaining.clone();
        projected.push(new_run.clone());
        if (RunStore { runs: projected }).projected_bytes() <= MAX_STORE_BYTES {
            break;
        }
    }
    let mut projected = remaining.clone();
    projected.push(new_run.clone());
    if (RunStore { runs: projected }).projected_bytes() > MAX_STORE_BYTES {
        let removed: BTreeSet<String> = store
            .runs
            .iter()
            .filter(|run| !remaining.iter().any(|kept| kept.run_id == run.run_id))
            .map(|run| run.run_id.clone())
            .collect();
        if !removed.is_empty() {
            update_store(shared, move |store| {
                store.runs.retain(|run| !removed.contains(&run.run_id));
                Ok(())
            })
            .await?;
        }
        return Err(WorkflowError::new(
            "limit_exceeded",
            "the run store has no room for this run",
        ));
    }
    if remaining.len() != store.runs.len() {
        let removed: BTreeSet<String> = store
            .runs
            .iter()
            .filter(|run| !remaining.iter().any(|kept| kept.run_id == run.run_id))
            .map(|run| run.run_id.clone())
            .collect();
        update_store(shared, move |store| {
            store.runs.retain(|run| !removed.contains(&run.run_id));
            Ok(())
        })
        .await?;
    }
    Ok(())
}

async fn delete_run_sessions(shared: &Shared, run: &Run) -> bool {
    for session_id in run
        .stages
        .iter()
        .filter_map(|stage| stage.session_id.clone())
        .collect::<BTreeSet<_>>()
    {
        match sessions(
            shared.sessions.as_ref(),
            "delete",
            json!({"sessionId": session_id}),
        )
        .await
        {
            Ok(Ok(_)) => {}
            Ok(Err(error)) if error.recorded() == "session_closed" => {}
            _ => return false,
        }
    }
    true
}

async fn drive(
    shared: std::sync::Arc<Shared>,
    run_id: &str,
    max_stages: usize,
    max_stage_ms: u64,
    max_run_ms: u64,
) {
    let cancel = shared.run_token(run_id);
    let mut step = 0usize;
    let mut timed_out = false;
    loop {
        let runs = match read_store(&shared).await {
            Ok(runs) => runs,
            Err(error) => {
                shared.fail(error.message).await;
                return;
            }
        };
        let run = match need(&runs, run_id, None) {
            Ok(run) => run.clone(),
            Err(_) => return,
        };
        if run_expired(&run, max_run_ms) {
            timed_out = true;
            break;
        }
        if run.definition.is_script() {
            let outcome = crate::script::execute(
                shared.clone(),
                run_id,
                max_stages,
                max_stage_ms,
                max_run_ms,
            )
            .await;
            let mut state = outcome.state;
            if shared.closing.is_cancelled() {
                state = RunState::Interrupted;
            }
            let id = run_id.to_string();
            let result = outcome.result;
            let reason = outcome.reason;
            settle_unfinished_stages(&shared, run_id).await;
            if let Err(error) = update_store(&shared, move |store| {
                let run = store
                    .runs
                    .iter_mut()
                    .find(|run| run.run_id == id)
                    .ok_or_else(WorkflowError::run_not_found)?;
                let state = if run.state == RunState::Stopping {
                    RunState::Stopped
                } else {
                    state
                };
                for stage in &mut run.stages {
                    if stage.state.is_terminal() {
                        continue;
                    }
                    match state {
                        RunState::Stopped => stage.state = StageState::Stopped,
                        RunState::Interrupted => {
                            stage.state = StageState::Lost;
                            stage.reason = Some("owner_interrupted".into());
                        }
                        _ => stage.state = StageState::Lost,
                    }
                }
                run.result_text = if state == RunState::Completed {
                    result
                } else {
                    None
                };
                if let Some(reason) = reason {
                    run.log.push(crate::store::LogEntry {
                        at: now(),
                        message: bounded_encoded(&reason, MAX_STAGE_REASON_BYTES),
                    });
                    if run.log.len() > crate::store::MAX_LOGS {
                        let excess = run.log.len() - crate::store::MAX_LOGS;
                        run.log.drain(..excess);
                    }
                }
                finish(run, state);
                Ok(())
            })
            .await
            {
                shared.fail(error.message).await;
                return;
            }
            shared.remove_run(run_id);
            if !shared.paused() {
                report(&shared, run_id).await;
            }
            return;
        }
        if shared.paused() || run.state == RunState::Stopping || failed(&run) {
            break;
        }
        if step >= run.definition.steps().len() {
            break;
        }
        let results: BTreeMap<String, String> = run
            .stages
            .iter()
            .filter(|stage| stage.state == StageState::Completed)
            .filter_map(|stage| {
                stage
                    .result_text
                    .clone()
                    .map(|text| (stage.id.clone(), text))
            })
            .collect();
        let definitions = run.definition.steps()[step].stages();
        let mut prompts = BTreeMap::new();
        let mut oversized = BTreeSet::new();
        for stage in definitions {
            match run.definition.render(stage, &run.params, &results) {
                Ok(prompt) => {
                    prompts.insert(stage.id.clone(), prompt);
                }
                Err(error) if error.code() == "prompt_too_large" => {
                    oversized.insert(stage.id.clone());
                }
                Err(error) => {
                    shared.fail(error.message()).await;
                    return;
                }
            }
        }
        if !oversized.is_empty() {
            let ids = oversized.clone();
            let step_index = step as u32;
            let id = run_id.to_string();
            if let Err(error) = update_store(&shared, move |store| {
                let run = store
                    .runs
                    .iter_mut()
                    .find(|run| run.run_id == id)
                    .ok_or_else(WorkflowError::run_not_found)?;
                for stage in run
                    .stages
                    .iter_mut()
                    .filter(|stage| stage.step == step_index)
                {
                    if ids.contains(&stage.id) {
                        stage.state = StageState::Failed;
                        stage.reason = Some("prompt_too_large".into());
                    } else {
                        stage.state = StageState::Skipped;
                    }
                }
                Ok(())
            })
            .await
            {
                shared.fail(error.message).await;
            }
            break;
        }
        if definitions.len() == 1 {
            let stage = &definitions[0];
            let deadline =
                std::time::Instant::now() + std::time::Duration::from_millis(max_stage_ms);
            admit(&shared, run_id, stage, true, max_run_ms, deadline, &cancel).await;
            execute(
                &shared,
                run_id,
                &stage.id,
                prompts.remove(&stage.id).unwrap_or_default(),
                deadline,
                max_run_ms,
                &cancel,
            )
            .await;
        } else {
            let first = &definitions[0];
            let first_deadline =
                std::time::Instant::now() + std::time::Duration::from_millis(max_stage_ms);
            admit(
                &shared,
                run_id,
                first,
                true,
                max_run_ms,
                first_deadline,
                &cancel,
            )
            .await;
            let permits = std::sync::Arc::new(tokio::sync::Semaphore::new(max_stages));
            let mut tasks = tokio::task::JoinSet::new();
            for (index, stage) in definitions.iter().cloned().enumerate() {
                let owner = shared.clone();
                let run_id = run_id.to_string();
                let prompt = prompts.remove(&stage.id).unwrap_or_default();
                let permits = permits.clone();
                let cancel = cancel.clone();
                tasks.spawn(async move {
                    let _permit = permits.acquire().await.expect("stage permit");
                    let deadline = if index == 0 {
                        first_deadline
                    } else {
                        std::time::Instant::now() + std::time::Duration::from_millis(max_stage_ms)
                    };
                    if index != 0 {
                        admit(
                            &owner, &run_id, &stage, false, max_run_ms, deadline, &cancel,
                        )
                        .await;
                    }
                    execute(
                        &owner, &run_id, &stage.id, prompt, deadline, max_run_ms, &cancel,
                    )
                    .await;
                });
            }
            while tasks.join_next().await.is_some() {}
        }
        step += 1;
    }
    let failed_run = match read_store(&shared).await {
        Ok(runs) => runs
            .runs
            .iter()
            .find(|run| run.run_id == run_id)
            .map(failed)
            .unwrap_or(false),
        Err(error) => {
            shared.fail(error.message).await;
            return;
        }
    };
    let finishing = if timed_out || shared.faulted() {
        RunState::Failed
    } else if shared.closing.is_cancelled() {
        RunState::Interrupted
    } else {
        match read_store(&shared).await {
            Ok(runs) => {
                let Some(run) = runs.runs.iter().find(|run| run.run_id == run_id) else {
                    return;
                };
                if run.state == RunState::Stopping {
                    RunState::Stopped
                } else if failed_run {
                    RunState::Failed
                } else {
                    RunState::Completed
                }
            }
            Err(error) => {
                shared.fail(error.message).await;
                return;
            }
        }
    };
    settle_unfinished_stages(&shared, run_id).await;
    let id = run_id.to_string();
    if let Err(error) = update_store(&shared, move |store| {
        let run = store
            .runs
            .iter_mut()
            .find(|run| run.run_id == id)
            .ok_or_else(WorkflowError::run_not_found)?;
        for stage in &mut run.stages {
            let run_bound = !stage.state.is_terminal()
                || (stage.state == StageState::Stopped
                    && stage.reason.as_deref() == Some("workflow closing"));
            if timed_out && run_bound {
                stage.state = StageState::Failed;
                stage.reason = Some("limit_exceeded: max_run_ms".into());
                continue;
            }
            if stage.state.is_terminal() {
                continue;
            }
            match finishing {
                RunState::Stopped => stage.state = StageState::Stopped,
                RunState::Interrupted => {
                    stage.state = StageState::Lost;
                    stage.reason = Some("owner_interrupted".into());
                }
                _ if timed_out => {
                    stage.state = StageState::Failed;
                    stage.reason = Some("limit_exceeded: max_run_ms".into());
                }
                _ => stage.state = StageState::Lost,
            }
        }
        let finishing = if run.state == RunState::Stopping {
            RunState::Stopped
        } else if finishing == RunState::Completed && failed(run) {
            RunState::Failed
        } else {
            finishing
        };
        if finishing != RunState::Completed {
            run.result_text = None;
        }
        if timed_out {
            log(run, "limit_exceeded: max_run_ms");
        }
        finish(run, finishing);
        Ok(())
    })
    .await
    {
        shared.fail(error.message).await;
        return;
    }
    shared.remove_run(run_id);
    if !shared.paused() {
        report(&shared, run_id).await;
    }
}

pub(crate) async fn admit(
    shared: &Shared,
    run_id: &str,
    stage: &crate::definition::Stage,
    first: bool,
    max_run_ms: u64,
    deadline: std::time::Instant,
    cancel: &tokio_util::sync::CancellationToken,
) {
    if shared.paused() || cancel.is_cancelled() {
        return;
    }
    let definition = stage.clone();
    let id = run_id.to_string();
    let run = match update_store(shared, move |store| {
        let run = store
            .runs
            .iter_mut()
            .find(|run| run.run_id == id)
            .ok_or_else(WorkflowError::run_not_found)?;
        let blocked = run.state != RunState::Running || failed(run);
        let stage = run
            .stages
            .iter_mut()
            .find(|entry| entry.id == definition.id)
            .ok_or_else(|| WorkflowError::new("invalid_data", "stage is missing"))?;
        if blocked {
            stage.state = StageState::Skipped;
            return Ok(None);
        }
        stage.state = StageState::Launching;
        if let Some(agent) = &definition.agent {
            stage.agent_id = Some(agent.clone());
        }
        Ok(Some(run.clone()))
    })
    .await
    {
        Ok(Some(run)) => run,
        Ok(None) => return,
        Err(error) => {
            shared.fail(error.message).await;
            return;
        }
    };

    if cancel.is_cancelled() || shared.paused() {
        set_lost(shared, run_id, &stage.id).await;
        return;
    }
    if std::time::Instant::now() >= run_deadline(&run, max_run_ms) {
        fail_stage(shared, run_id, &stage.id, "limit_exceeded: max_run_ms").await;
        return;
    }

    let starter = if !first || run.policy_cap.is_some() {
        None
    } else {
        match &run.started_by {
            StartedBy::Tool {
                session_id,
                branch_id,
                ..
            } => Some(json!({"sessionId": session_id, "branchId": branch_id})),
            StartedBy::Management => None,
        }
    };
    let requested = run.policy_cap.clone().or_else(|| policy(&run.definition));
    let mut args = json!({"cwd": run.cwd});
    if let Some(starter) = starter {
        args["starter"] = starter;
    }
    if let Some(policy) = requested {
        args["policy"] = serde_json::to_value(policy).unwrap_or(Value::Null);
    }
    if let Some(agent) = &stage.agent {
        args["agent"] = json!(agent);
    }
    if let Some(model) = &stage.model {
        args["model"] = serde_json::to_value(model).unwrap_or(Value::Null);
    }
    let run_deadline = crate::engine::run_deadline(&run, max_run_ms);
    let launch_deadline = deadline.min(run_deadline);
    let _admission = tokio::select! {
        biased;
        _ = cancel.cancelled() => {
            set_stopped(shared, run_id, &stage.id).await;
            return;
        }
        _ = tokio::time::sleep_until(tokio::time::Instant::from_std(launch_deadline)) => {
            let reason = if run_deadline <= deadline {
                "limit_exceeded: max_run_ms"
            } else {
                "limit_exceeded: max_stage_ms"
            };
            fail_stage(shared, run_id, &stage.id, reason).await;
            return;
        }
        admission = shared.admission.lock() => admission,
    };
    let fault_guard = tokio::select! {
        biased;
        _ = cancel.cancelled() => {
            set_stopped(shared, run_id, &stage.id).await;
            return;
        }
        _ = tokio::time::sleep_until(tokio::time::Instant::from_std(launch_deadline)) => {
            let reason = if run_deadline <= deadline {
                "limit_exceeded: max_run_ms"
            } else {
                "limit_exceeded: max_stage_ms"
            };
            fail_stage(shared, run_id, &stage.id, reason).await;
            return;
        }
        guard = shared.fault_lock.read() => guard,
    };
    if shared.faulted() {
        drop(fault_guard);
        fail_stage(shared, run_id, &stage.id, "service_unavailable").await;
        return;
    }
    if cancel.is_cancelled() {
        drop(fault_guard);
        set_stopped(shared, run_id, &stage.id).await;
        return;
    }
    let id = run_id.to_string();
    let stage_id = stage.id.clone();
    if std::time::Instant::now() >= launch_deadline {
        drop(fault_guard);
        let reason = if run_deadline <= deadline {
            "limit_exceeded: max_run_ms"
        } else {
            "limit_exceeded: max_stage_ms"
        };
        fail_stage(shared, &id, &stage_id, reason).await;
        return;
    }
    let reply = tokio::select! {
        _ = cancel.cancelled() => {
            drop(fault_guard);
            set_stopped(shared, &id, &stage_id).await;
            return;
        }
        reply = tokio::time::timeout(
            launch_deadline.saturating_duration_since(std::time::Instant::now()),
            sessions(shared.sessions.as_ref(), "launch", args),
        ) => match reply {
            Ok(reply) => reply,
            Err(_) => {
                drop(fault_guard);
                let reason = if run_deadline <= deadline {
                    "limit_exceeded: max_run_ms"
                } else {
                    "limit_exceeded: max_stage_ms"
                };
                fail_stage(shared, &id, &stage_id, reason).await;
                return;
            }
        },
    };
    drop(fault_guard);
    let update = match reply {
        Ok(Ok(Some(value))) => {
            let Some(session_id) = value["sessionId"].as_str() else {
                return fail_stage(shared, &id, &stage_id, "launch_reply_unknown").await;
            };
            let policy: PermissionPolicy = match serde_json::from_value(value["policy"].clone()) {
                Ok(policy) => policy,
                Err(_) => {
                    return fail_stage(shared, &id, &stage_id, "launch_reply_unknown").await;
                }
            };
            (Some(session_id.to_string()), Some(policy))
        }
        Ok(Ok(None)) => {
            return fail_stage(shared, &id, &stage_id, "launch_reply_unknown").await;
        }
        Ok(Err(refusal)) => {
            return fail_stage(shared, &id, &stage_id, &refusal.recorded()).await;
        }
        Err(_) => {
            return fail_stage(shared, &id, &stage_id, "launch_reply_unknown").await;
        }
    };
    if let Err(error) = update_store(shared, move |store| {
        let run = store
            .runs
            .iter_mut()
            .find(|run| run.run_id == id)
            .ok_or_else(WorkflowError::run_not_found)?;
        let stage = run
            .stages
            .iter_mut()
            .find(|stage| stage.id == stage_id)
            .ok_or_else(|| WorkflowError::new("invalid_data", "stage is missing"))?;
        if let Some(session_id) = update.0 {
            stage.session_id = Some(session_id);
        }
        if run.policy_cap.is_none() {
            run.policy_cap = update.1;
        }
        Ok(())
    })
    .await
    {
        shared.fail(error.message).await;
    }
}

async fn fail_stage(shared: &Shared, run_id: &str, stage_id: &str, reason: &str) {
    let id = run_id.to_string();
    let reason = reason.to_string();
    let stage_id = stage_id.to_string();
    if let Err(error) = update_store(shared, move |store| {
        let run = store
            .runs
            .iter_mut()
            .find(|run| run.run_id == id)
            .ok_or_else(WorkflowError::run_not_found)?;
        let stopping = run.state == RunState::Stopping;
        let stage = run
            .stages
            .iter_mut()
            .find(|stage| stage.id == stage_id)
            .ok_or_else(|| WorkflowError::new("invalid_data", "stage is missing"))?;
        if stopping {
            stage.state = StageState::Lost;
            stage.reason = Some(bounded_encoded(&reason, MAX_STAGE_REASON_BYTES));
        } else {
            stage.state = StageState::Failed;
            stage.reason = Some(bounded_encoded(&reason, MAX_STAGE_REASON_BYTES));
        }
        Ok(())
    })
    .await
    {
        shared.fail(error.message).await;
    }
}

pub(crate) async fn execute(
    shared: &Shared,
    run_id: &str,
    stage_id: &str,
    prompt: String,
    deadline: std::time::Instant,
    max_run_ms: u64,
    cancel: &tokio_util::sync::CancellationToken,
) {
    let runs = match read_store(shared).await {
        Ok(runs) => runs,
        Err(error) => {
            shared.fail(error.message).await;
            return;
        }
    };
    let run = match need(&runs, run_id, None) {
        Ok(run) => run.clone(),
        Err(_) => return,
    };
    let run_deadline = run_deadline(&run, max_run_ms);
    let deadline = deadline.min(run_deadline);
    let Some(stage) = run.stages.iter().find(|stage| stage.id == stage_id) else {
        return;
    };
    if stage.state.is_terminal() {
        return;
    }
    if cancel.is_cancelled() || shared.paused() || run.state == RunState::Stopping || failed(&run) {
        set_stopped(shared, run_id, stage_id).await;
        return;
    }
    let Some(session_id) = stage.session_id.clone() else {
        fail_stage(shared, run_id, stage_id, "launch_reply_unknown").await;
        return;
    };
    let submission_id = format!("workflow:{}", uuid::Uuid::new_v4());
    let accepted = match update_store(shared, {
        let id = run_id.to_string();
        let stage_id = stage_id.to_string();
        let submission_id = submission_id.clone();
        move |store| {
            let run = store
                .runs
                .iter_mut()
                .find(|run| run.run_id == id)
                .ok_or_else(WorkflowError::run_not_found)?;
            let blocked = run.state != RunState::Running || failed(run);
            let stage = run
                .stages
                .iter_mut()
                .find(|stage| stage.id == stage_id)
                .ok_or_else(|| WorkflowError::new("invalid_data", "stage is missing"))?;
            if blocked {
                stage.state = StageState::Stopped;
                return Ok(false);
            }
            stage.submission_id = Some(submission_id);
            Ok(true)
        }
    })
    .await
    {
        Ok(accepted) => accepted,
        Err(error) => {
            shared.fail(error.message).await;
            return;
        }
    };
    if !accepted {
        return;
    }
    let input = InputMessageData {
        ios_execution_policy: None,
        submission_id: Some(submission_id.clone()),
        mode: Some(InputMode::Queue),
        blocks: vec![InputBlock::Raw {
            text: format!(
                "<dim-workflow kind=\"stage\" run=\"{}\" stage=\"{}\"></dim-workflow>",
                escaped(run_id),
                escaped(stage_id)
            ),
            key: None,
            retire: false,
        }],
        user: Some(UserInput {
            content: vec![ContentBlock::Text { text: prompt }],
        }),
        handover: None,
    };
    let delivered_id = std::sync::Arc::new(std::sync::Mutex::new(None));
    let deliver_deadline = deadline.min(run_deadline);
    let mut receipt = if std::time::Instant::now() >= deliver_deadline {
        Err(WorkflowError::new(
            "limit_exceeded",
            "stage delivery reached its deadline",
        ))
    } else {
        tokio::select! {
            biased;
            _ = cancel.cancelled() => Err(WorkflowError::new("cancelled", "stage delivery was cancelled")),
            result = tokio::time::timeout_at(
                tokio::time::Instant::from_std(deliver_deadline),
                deliver(
                    shared,
                    &session_id,
                    DEFAULT_BRANCH_ID,
                    input.clone(),
                    Some(&delivered_id),
                ),
            ) => result.unwrap_or_else(|_| {
                Err(WorkflowError::new(
                    "limit_exceeded",
                    "stage delivery reached its deadline",
                ))
            }),
        }
    };
    let input_id;
    loop {
        if let Ok(answer) = &receipt {
            input_id = Some(answer.input_id.clone());
            break;
        }
        if receipt.is_err()
            && (cancel.is_cancelled()
                || shared.paused()
                || std::time::Instant::now() >= run_deadline
                || std::time::Instant::now() >= deadline)
        {
            match lookup_before(
                shared,
                &session_id,
                &submission_id,
                run_deadline,
                deadline,
                cancel,
            )
            .await
            {
                Ok(Some(id)) => {
                    input_id = Some(id);
                    break;
                }
                Ok(None) => {}
                Err(error) if reloading(&error.code) => {}
                Err(error) => {
                    let written = delivered_id.lock().expect("delivery id").is_some();
                    if written {
                        defer_stage_to_settlement(
                            shared,
                            run_id,
                            stage_id,
                            &session_id,
                            &submission_id,
                            &delivered_id,
                            &error.code,
                        )
                        .await;
                        return;
                    }
                    if error.code == "cancelled" {
                        defer_stage_to_settlement(
                            shared,
                            run_id,
                            stage_id,
                            &session_id,
                            &submission_id,
                            &delivered_id,
                            "reloading",
                        )
                        .await;
                        return;
                    }
                    if !uncertain_delivery(&error.code) {
                        fail_stage(shared, run_id, stage_id, &error.code).await;
                        return;
                    }
                    if std::time::Instant::now() >= run_deadline {
                        fail_stage(shared, run_id, stage_id, "limit_exceeded: max_run_ms").await;
                    } else if std::time::Instant::now() >= deadline {
                        fail_stage(shared, run_id, stage_id, "limit_exceeded: max_stage_ms").await;
                    } else {
                        fail_stage(shared, run_id, stage_id, &error.code).await;
                    }
                    return;
                }
            }
        }
        if cancel.is_cancelled()
            || shared.paused()
            || std::time::Instant::now() >= run_deadline
            || std::time::Instant::now() >= deadline
        {
            let written = delivered_id.lock().expect("delivery id").is_some();
            if written {
                let code = if cancel.is_cancelled() {
                    "reloading"
                } else if shared.paused() {
                    "service_unavailable"
                } else if std::time::Instant::now() >= run_deadline {
                    "limit_exceeded: max_run_ms"
                } else {
                    "limit_exceeded: max_stage_ms"
                };
                defer_stage_to_settlement(
                    shared,
                    run_id,
                    stage_id,
                    &session_id,
                    &submission_id,
                    &delivered_id,
                    code,
                )
                .await;
                return;
            }
        }
        if cancel.is_cancelled() {
            defer_stage_to_settlement(
                shared,
                run_id,
                stage_id,
                &session_id,
                &submission_id,
                &delivered_id,
                "reloading",
            )
            .await;
            return;
        }
        if std::time::Instant::now() >= run_deadline {
            fail_stage(shared, run_id, stage_id, "limit_exceeded: max_run_ms").await;
            return;
        }
        if std::time::Instant::now() >= deadline {
            fail_stage(shared, run_id, stage_id, "limit_exceeded: max_stage_ms").await;
            return;
        }
        match &receipt {
            Ok(answer) => {
                input_id = Some(answer.input_id.clone());
                break;
            }
            Err(error) if publication_unknown(&error.code) || reloading(&error.code) => {
                if cancel.is_cancelled() || shared.paused() {
                    defer_stage_to_settlement(
                        shared,
                        run_id,
                        stage_id,
                        &session_id,
                        &submission_id,
                        &delivered_id,
                        if cancel.is_cancelled() {
                            "reloading"
                        } else {
                            "service_unavailable"
                        },
                    )
                    .await;
                    return;
                }
                if std::time::Instant::now() >= run_deadline {
                    fail_stage(shared, run_id, stage_id, "limit_exceeded: max_run_ms").await;
                    return;
                }
                match lookup_before(
                    shared,
                    &session_id,
                    &submission_id,
                    run_deadline,
                    deadline,
                    cancel,
                )
                .await
                {
                    Ok(Some(id)) => {
                        input_id = Some(id);
                        break;
                    }
                    Ok(None) => {}
                    Err(error) if reloading(&error.code) => {}
                    Err(error) => {
                        let written = delivered_id.lock().expect("delivery id").is_some();
                        if written {
                            defer_stage_to_settlement(
                                shared,
                                run_id,
                                stage_id,
                                &session_id,
                                &submission_id,
                                &delivered_id,
                                &error.code,
                            )
                            .await;
                            return;
                        }
                        if error.code == "cancelled" {
                            defer_stage_to_settlement(
                                shared,
                                run_id,
                                stage_id,
                                &session_id,
                                &submission_id,
                                &delivered_id,
                                "reloading",
                            )
                            .await;
                            return;
                        }
                        if !uncertain_delivery(&error.code) {
                            fail_stage(shared, run_id, stage_id, &error.code).await;
                            return;
                        }
                        if std::time::Instant::now() >= run_deadline {
                            fail_stage(shared, run_id, stage_id, "limit_exceeded: max_run_ms")
                                .await;
                        } else if std::time::Instant::now() >= deadline {
                            fail_stage(shared, run_id, stage_id, "limit_exceeded: max_stage_ms")
                                .await;
                        } else {
                            fail_stage(shared, run_id, stage_id, &error.code).await;
                        }
                        return;
                    }
                }
                if cancel.is_cancelled()
                    || shared.paused()
                    || std::time::Instant::now() >= run_deadline
                    || std::time::Instant::now() >= deadline
                {
                    continue;
                }
                receipt = tokio::select! {
                    biased;
                    _ = cancel.cancelled() => Err(WorkflowError::new("cancelled", "stage delivery was cancelled")),
                    result = tokio::time::timeout_at(
                        tokio::time::Instant::from_std(deliver_deadline),
                        deliver(
                            shared,
                            &session_id,
                            DEFAULT_BRANCH_ID,
                            input.clone(),
                            Some(&delivered_id),
                        ),
                    ) => result.unwrap_or_else(|_| {
                        Err(WorkflowError::new(
                            "limit_exceeded",
                            "stage delivery reached its deadline",
                        ))
                    }),
                };
                sleep(POLL).await;
            }
            Err(error) => {
                let written = delivered_id.lock().expect("delivery id").is_some();
                if written {
                    defer_stage_to_settlement(
                        shared,
                        run_id,
                        stage_id,
                        &session_id,
                        &submission_id,
                        &delivered_id,
                        &error.code,
                    )
                    .await;
                    return;
                }
                fail_stage(shared, run_id, stage_id, &error.code).await;
                return;
            }
        }
    }
    let Some(input_id) = input_id else {
        return;
    };
    let event_id = input_id.clone();
    if let Err(error) = update_store(shared, {
        let id = run_id.to_string();
        let stage_id = stage_id.to_string();
        move |store| {
            let run = store
                .runs
                .iter_mut()
                .find(|run| run.run_id == id)
                .ok_or_else(WorkflowError::run_not_found)?;
            let stage = run
                .stages
                .iter_mut()
                .find(|stage| stage.id == stage_id)
                .ok_or_else(|| WorkflowError::new("invalid_data", "stage is missing"))?;
            stage.input_event_id = Some(event_id);
            stage.state = StageState::Running;
            Ok(())
        }
    })
    .await
    {
        shared.fail(error.message).await;
        return;
    }

    let mut history = History::new(session_id.clone(), input_id.clone());
    let mut stop_sent = false;
    let mut closing_since = None;
    let mut token = match read_token(shared).await {
        Ok(token) => token,
        Err(error) => {
            shared.fail(error.message).await;
            return;
        }
    };
    let mut runs = match read_store(shared).await {
        Ok(runs) => runs,
        Err(error) => {
            shared.fail(error.message).await;
            return;
        }
    };
    let run_deadline = crate::engine::run_deadline(&run, max_run_ms);
    loop {
        let run_timed_out = std::time::Instant::now() >= run_deadline;
        if cancel.is_cancelled() || shared.closing.is_cancelled() || shared.paused() {
            if reconcile_stage(shared, run_id, stage_id, &mut history).await {
                return;
            }
            if stop_stage_wait(shared, &mut history, &session_id, &input_id).await {
                set_stopped(shared, run_id, stage_id).await;
            } else {
                set_lost(shared, run_id, stage_id).await;
            }
            return;
        }
        if run_timed_out {
            if reconcile_stage(shared, run_id, stage_id, &mut history).await {
                return;
            }
            let _ = stop_stage_wait(shared, &mut history, &session_id, &input_id).await;
            fail_stage(shared, run_id, stage_id, "limit_exceeded: max_run_ms").await;
            return;
        }
        if std::time::Instant::now() >= deadline {
            if reconcile_stage(shared, run_id, stage_id, &mut history).await {
                return;
            }
            let _ = stop_stage_wait(shared, &mut history, &session_id, &input_id).await;
            fail_stage(shared, run_id, stage_id, "limit_exceeded: max_stage_ms").await;
            return;
        }
        let complete = match history.read(shared).await {
            Ok(complete) => complete,
            Err(error) => {
                shared.fail(error.message).await;
                return;
            }
        };
        if complete && history.outcome.is_some() {
            persist_outcome(shared, run_id, stage_id, &history).await;
            return;
        }
        match read_token(shared).await {
            Ok(current) if current != token => {
                token = current;
                match read_store(shared).await {
                    Ok(current) => runs = current,
                    Err(error) => {
                        shared.fail(error.message).await;
                        return;
                    }
                }
            }
            Ok(_) => {}
            Err(error) => {
                shared.fail(error.message).await;
                return;
            }
        }
        let run = match need(&runs, run_id, None) {
            Ok(run) => run.clone(),
            Err(_) => return,
        };
        if shared.closing.is_cancelled() {
            let since = closing_since.get_or_insert_with(std::time::Instant::now);
            if since.elapsed() >= CLOSE_GRACE {
                set_lost(shared, run_id, stage_id).await;
                return;
            }
        }
        if complete && (shared.paused() || run.state == RunState::Stopping || failed(&run)) {
            if !history.consumed {
                match withdraw(shared, &session_id, DEFAULT_BRANCH_ID, &input_id).await {
                    Ok(true) => {
                        set_stopped(shared, run_id, stage_id).await;
                        return;
                    }
                    Ok(false) => {}
                    Err(error) if reloading(&error.code) => {}
                    Err(error) => {
                        fail_stage(shared, run_id, stage_id, &error.code).await;
                        return;
                    }
                }
            } else if !stop_sent {
                match stop_line(shared, &session_id, DEFAULT_BRANCH_ID, "workflow stopping").await {
                    Ok(()) => stop_sent = true,
                    Err(error) if reloading(&error.code) => {}
                    Err(error) => {
                        fail_stage(shared, run_id, stage_id, &error.code).await;
                        return;
                    }
                }
            }
        }
        sleep(POLL).await;
    }
}

async fn reconcile_stage(
    shared: &Shared,
    run_id: &str,
    stage_id: &str,
    history: &mut History,
) -> bool {
    match history.read(shared).await {
        Ok(true) if history.outcome.is_some() => {
            persist_outcome(shared, run_id, stage_id, history).await;
            true
        }
        Ok(_) => false,
        Err(error) => {
            shared.fail(error.message).await;
            false
        }
    }
}

async fn stop_stage_wait(
    shared: &Shared,
    history: &mut History,
    session_id: &str,
    input_id: &str,
) -> bool {
    if !history.consumed {
        match withdraw(shared, session_id, DEFAULT_BRANCH_ID, input_id).await {
            Ok(true) => return true,
            Ok(false) => {}
            Err(error) if reloading(&error.code) => {}
            Err(_) => return false,
        }
    }
    stop_line(shared, session_id, DEFAULT_BRANCH_ID, "workflow closing")
        .await
        .is_ok()
}

async fn persist_outcome(shared: &Shared, run_id: &str, stage_id: &str, history: &History) {
    let Some((state, result, reason)) = history.outcome.clone() else {
        return;
    };
    let id = run_id.to_string();
    let stage_id = stage_id.to_string();
    if let Err(error) = update_store(shared, move |store| {
        let run = store
            .runs
            .iter_mut()
            .find(|run| run.run_id == id)
            .ok_or_else(WorkflowError::run_not_found)?;
        let stored = result.map(|text| stored_result(run, &stage_id, &text));
        let stage = run
            .stages
            .iter_mut()
            .find(|stage| stage.id == stage_id)
            .ok_or_else(|| WorkflowError::new("invalid_data", "stage is missing"))?;
        stage.state = state;
        if let Some(text) = stored {
            stage.result_text = Some(text);
        }
        if let Some(reason) = reason {
            stage.reason = Some(bounded_encoded(&reason, MAX_STAGE_REASON_BYTES));
        }
        Ok(())
    })
    .await
    {
        shared.fail(error.message).await;
    }
}

fn stored_result(run: &Run, stage_id: &str, text: &str) -> String {
    let used: usize = run
        .stages
        .iter()
        .filter(|stage| stage.id != stage_id)
        .map(|stage| stage.result_text.as_deref().map_or(0, committed_bytes))
        .sum();
    let limit = MAX_STAGE_RESULTS_BYTES
        .saturating_sub(used)
        .min(MAX_STAGE_RESULT_BYTES);
    bounded_encoded(text, limit)
}

fn bounded_encoded(text: &str, limit: usize) -> String {
    if committed_bytes(text) <= limit {
        return text.to_string();
    }
    let mut low = 0usize;
    let mut high = text.len().min(limit);
    while low < high {
        let middle = (low + high).div_ceil(2);
        let middle = floor_boundary(text, middle);
        if middle <= low {
            break;
        }
        if committed_bytes(&text[..middle]) <= limit {
            low = middle;
        } else {
            high = middle.saturating_sub(1);
        }
    }
    text[..low].to_string()
}

fn floor_boundary(text: &str, mut end: usize) -> usize {
    end = end.min(text.len());
    while end > 0 && !text.is_char_boundary(end) {
        end -= 1;
    }
    end
}

/// Leaves a stage for settlement after delivery became uncertain or the run
/// stopped. The short lookup covers a write whose acknowledgment raced the
/// stop: the input may already be committed even though its id was not
/// recorded, and settlement can then withdraw it instead of losing it.
async fn defer_stage_to_settlement(
    shared: &Shared,
    run_id: &str,
    stage_id: &str,
    session_id: &str,
    submission_id: &str,
    delivered_id: &std::sync::Arc<std::sync::Mutex<Option<String>>>,
    code: &str,
) {
    let written = delivered_id.lock().expect("delivery id").take();
    let input_id = match written {
        Some(id) => Some(id),
        None => tokio::time::timeout(
            std::time::Duration::from_millis(250),
            lookup(shared, session_id, DEFAULT_BRANCH_ID, submission_id),
        )
        .await
        .ok()
        .and_then(Result::ok)
        .flatten(),
    };
    if let Some(input_id) = input_id {
        record_input_event(shared, run_id, stage_id, input_id).await;
    }
    let reason = if uncertain_delivery(code) {
        code
    } else {
        "reloading"
    };
    set_stage(shared, run_id, stage_id, StageState::Lost, Some(reason)).await;
}

async fn settle_unfinished_stages(shared: &Shared, run_id: &str) {
    let Ok(runs) = read_store(shared).await else {
        return;
    };
    let Some(run) = runs.runs.iter().find(|run| run.run_id == run_id) else {
        return;
    };
    for stage in &run.stages {
        let reason = stage.reason.as_deref().unwrap_or_default();
        let uncertain = reason.starts_with("limit_exceeded")
            || matches!(
                reason,
                "publication_unknown" | "service_unavailable" | "reloading" | "session_reloading"
            );
        let recoverable = matches!(stage.state, StageState::Failed | StageState::Lost)
            && uncertain
            && (stage.input_event_id.is_some() || stage.submission_id.is_some());
        if stage.state.is_terminal() && !recoverable {
            continue;
        }
        let Some(session_id) = stage.session_id.as_deref() else {
            set_lost(shared, run_id, &stage.id).await;
            continue;
        };
        let mut input_id = stage.input_event_id.clone();
        if input_id.is_none()
            && let Some(submission_id) = stage.submission_id.as_deref()
            && let Ok(Some(found)) =
                lookup(shared, session_id, DEFAULT_BRANCH_ID, submission_id).await
        {
            input_id = Some(found);
        }
        let mut settled = false;
        if let Some(input_id) = input_id.as_deref() {
            let mut history = History::new(session_id.to_string(), input_id.to_string());
            if matches!(history.read(shared).await, Ok(true)) && history.outcome.is_some() {
                persist_outcome(shared, run_id, &stage.id, &history).await;
                continue;
            }
            settled = matches!(
                withdraw(shared, session_id, DEFAULT_BRANCH_ID, input_id).await,
                Ok(true)
            );
        }
        if settled {
            set_stopped(shared, run_id, &stage.id).await;
        } else {
            set_lost(shared, run_id, &stage.id).await;
        }
    }
}

async fn set_stopped(shared: &Shared, run_id: &str, stage_id: &str) {
    set_stage(shared, run_id, stage_id, StageState::Stopped, None).await;
}

async fn set_lost(shared: &Shared, run_id: &str, stage_id: &str) {
    set_stage(
        shared,
        run_id,
        stage_id,
        StageState::Lost,
        Some("owner_interrupted"),
    )
    .await;
}

async fn set_stage(
    shared: &Shared,
    run_id: &str,
    stage_id: &str,
    state: StageState,
    reason: Option<&str>,
) {
    let id = run_id.to_string();
    let stage_id = stage_id.to_string();
    let reason = reason.map(str::to_string);
    if let Err(error) = update_store(shared, move |store| {
        let run = store
            .runs
            .iter_mut()
            .find(|run| run.run_id == id)
            .ok_or_else(WorkflowError::run_not_found)?;
        let stage = run
            .stages
            .iter_mut()
            .find(|stage| stage.id == stage_id)
            .ok_or_else(|| WorkflowError::new("invalid_data", "stage is missing"))?;
        stage.state = state;
        if let Some(reason) = reason {
            stage.reason = Some(bounded_encoded(&reason, MAX_STAGE_REASON_BYTES));
        }
        Ok(())
    })
    .await
    {
        shared.fail(error.message).await;
    }
}

struct History {
    session_id: String,
    input_id: String,
    after: u64,
    through: Option<u64>,
    applied: bool,
    consumed: bool,
    deleted: bool,
    interrupted: bool,
    turn: Option<String>,
    text: String,
    outcome: Option<(StageState, Option<String>, Option<String>)>,
}

impl History {
    fn new(session_id: String, input_id: String) -> Self {
        Self {
            session_id,
            input_id,
            after: 0,
            through: None,
            applied: false,
            consumed: false,
            deleted: false,
            interrupted: false,
            turn: None,
            text: String::new(),
            outcome: None,
        }
    }

    async fn read(&mut self, shared: &Shared) -> Result<bool, WorkflowError> {
        loop {
            let mut args = json!({
                "sessionId": self.session_id,
                "branchId": DEFAULT_BRANCH_ID,
                "after": self.after,
                "limit": 256,
            });
            if let Some(through) = self.through {
                args["through"] = json!(through);
            }
            let reply = sessions(shared.sessions.as_ref(), "history", args).await;
            let page = match reply {
                Ok(Ok(Some(page))) => page,
                Ok(Ok(None)) => {
                    return Err(WorkflowError::new(
                        "invalid_data",
                        "history answered nothing",
                    ));
                }
                Ok(Err(refusal)) if refusal.retryable && reloading(&refusal.recorded()) => {
                    return Ok(false);
                }
                Ok(Err(refusal)) => {
                    let code = refusal.recorded();
                    if matches!(code.as_str(), "session_closed" | "branch_missing") {
                        self.outcome =
                            Some((StageState::Failed, None, Some("session_closed".into())));
                    } else {
                        self.outcome = Some((StageState::Failed, None, Some(code)));
                    }
                    return Ok(true);
                }
                Err(message) => {
                    return Err(WorkflowError::new("service_unavailable", message));
                }
            };
            let through = page["through"].as_u64().unwrap_or(self.after);
            self.through = Some(through);
            let events = page["events"].as_array().cloned().unwrap_or_default();
            for event in &events {
                let sequence = event["sequence"].as_u64().unwrap_or(self.after);
                self.after = sequence;
                let kind = event["type"].as_str().unwrap_or_default();
                let name = event["name"].as_str().unwrap_or_default();
                let data = &event["data"];
                if kind == "input" && data["input_id"].as_str() == Some(&self.input_id) {
                    match name {
                        "applied" => self.applied = true,
                        "consumed" => self.consumed = true,
                        "deleted" => self.deleted = true,
                        _ => {}
                    }
                }
                if self.applied && !self.consumed && kind == "stop" && name == "interrupt" {
                    self.interrupted = true;
                }
                if !self.consumed || self.outcome.is_some() {
                    continue;
                }
                if kind == "step" && name == "model-start" {
                    self.turn = data["turn_id"].as_str().map(str::to_string);
                    self.text.clear();
                }
                if kind == "step"
                    && name == "text"
                    && data["turn_id"].as_str() == self.turn.as_deref()
                    && let Some(delta) = data["delta"].as_str()
                {
                    self.text.push_str(delta);
                    if self.text.len() > MAX_STAGE_RESULT_BYTES {
                        self.text = bounded_encoded(&self.text, MAX_STAGE_RESULT_BYTES);
                    }
                }
                if kind == "turn" && name == "end" {
                    match data["status"].as_str() {
                        Some("completed") => {
                            self.outcome =
                                Some((StageState::Completed, Some(self.text.clone()), None));
                        }
                        Some("failed") => {
                            self.outcome = Some((
                                StageState::Failed,
                                None,
                                data["error"].as_str().map(str::to_string),
                            ));
                        }
                        _ => {
                            self.outcome = Some((
                                StageState::Stopped,
                                None,
                                data["reason"].as_str().map(str::to_string),
                            ));
                        }
                    }
                }
            }
            if events.is_empty() || self.after >= through {
                self.after = through;
                self.through = None;
                if !self.consumed && (self.deleted || (self.applied && self.interrupted)) {
                    self.outcome = Some((StageState::Stopped, None, None));
                }
                return Ok(true);
            }
        }
    }
}

struct ReplyError {
    code: String,
    retryable: bool,
    owner_code: Option<String>,
}

impl ReplyError {
    fn recorded(&self) -> String {
        self.owner_code.clone().unwrap_or_else(|| self.code.clone())
    }
}

async fn sessions(
    service: &dyn HostDispatch,
    method: &str,
    args: Value,
) -> Result<Result<Option<Value>, ReplyError>, String> {
    let call = service
        .invoke(method, json!([args]).into())
        .map_err(|error| error.to_string())?;
    let envelope = settle(call)
        .await
        .map_err(|error| error.to_string())?
        .json()
        .map_err(|error| error.to_string())?;
    if envelope["ok"] == json!(true) {
        return Ok(Ok(envelope.get("value").cloned()));
    }
    let error = &envelope["error"];
    Ok(Err(ReplyError {
        code: error["code"].as_str().unwrap_or("unknown").to_owned(),
        retryable: error["retryable"] == json!(true),
        owner_code: error["owner_code"].as_str().map(str::to_owned),
    }))
}

async fn line(
    shared: &Shared,
    session_id: &str,
    line_id: &str,
    method: &str,
    args: Vec<Value>,
) -> Result<Result<Option<Value>, ReplyError>, String> {
    sessions(
        shared.sessions.as_ref(),
        "call",
        json!({
            "sessionId": session_id,
            "lineId": line_id,
            "service": "timelineContext",
            "method": method,
            "args": args,
        }),
    )
    .await
}

struct Answer {
    input_id: String,
}

fn uncertain_delivery(code: &str) -> bool {
    matches!(
        code,
        "publication_unknown" | "reloading" | "session_reloading" | "service_unavailable"
    )
}

async fn deliver(
    shared: &Shared,
    session_id: &str,
    branch_id: &str,
    input: InputMessageData,
    delivered_slot: Option<&std::sync::Arc<std::sync::Mutex<Option<String>>>>,
) -> Result<Answer, WorkflowError> {
    let written = line(
        shared,
        session_id,
        branch_id,
        "input",
        vec![serde_json::to_value(input).unwrap_or(Value::Null)],
    )
    .await
    .map_err(|message| WorkflowError::new("service_unavailable", message))?;
    let event = match written {
        Ok(Some(value)) => value["event"].clone(),
        Ok(None) => {
            return Err(WorkflowError::new("invalid_data", "input answered nothing"));
        }
        Err(error) => return Err(refusal(error)),
    };
    let Some(input_id) = event["id"].as_str() else {
        return Err(WorkflowError::new("invalid_data", "input has no id"));
    };
    let Some(sequence) = event["sequence"].as_u64() else {
        return Err(WorkflowError::new("invalid_data", "input has no sequence"));
    };
    if let Some(slot) = delivered_slot {
        *slot.lock().expect("delivery id") = Some(input_id.to_string());
    }
    loop {
        let published = line(
            shared,
            session_id,
            branch_id,
            "waitPublished",
            vec![json!(sequence)],
        )
        .await
        .map_err(|message| WorkflowError::new("service_unavailable", message))?;
        match published {
            Ok(_) => {
                return Ok(Answer {
                    input_id: input_id.to_string(),
                });
            }
            Err(error) => {
                let code = error.recorded();
                if matches!(
                    code.as_str(),
                    "no_session" | "no_line" | "Closed" | "UnknownBranch" | "BranchEnded"
                ) {
                    return Err(refusal(error));
                }
                if error.retryable {
                    sleep(POLL).await;
                    continue;
                }
                return Err(WorkflowError::new(
                    "publication_unknown",
                    "publication is unknown",
                ));
            }
        }
    }
}

async fn record_input_event(shared: &Shared, run_id: &str, stage_id: &str, input_id: String) {
    let id = run_id.to_string();
    let stage_id = stage_id.to_string();
    if let Err(error) = update_store(shared, move |store| {
        if let Some(run) = store.runs.iter_mut().find(|run| run.run_id == id)
            && let Some(stage) = run.stages.iter_mut().find(|stage| stage.id == stage_id)
        {
            stage.input_event_id = Some(input_id);
        }
        Ok(())
    })
    .await
    {
        shared.fail(error.message).await;
    }
}

async fn lookup_before(
    shared: &Shared,
    session_id: &str,
    submission_id: &str,
    run_deadline: std::time::Instant,
    deadline: std::time::Instant,
    cancel: &tokio_util::sync::CancellationToken,
) -> Result<Option<String>, WorkflowError> {
    let bound = run_deadline.min(deadline);
    tokio::select! {
        biased;
        _ = cancel.cancelled() => Err(WorkflowError::new("cancelled", "stage lookup was cancelled")),
        _ = tokio::time::sleep_until(tokio::time::Instant::from_std(bound)) => {
            Err(WorkflowError::new(
                if run_deadline <= deadline {
                    "limit_exceeded: max_run_ms"
                } else {
                    "limit_exceeded: max_stage_ms"
                },
                "stage lookup reached its deadline",
            ))
        }
        found = lookup(shared, session_id, DEFAULT_BRANCH_ID, submission_id) => found,
    }
}

async fn lookup(
    shared: &Shared,
    session_id: &str,
    branch_id: &str,
    submission_id: &str,
) -> Result<Option<String>, WorkflowError> {
    let reply = line(
        shared,
        session_id,
        branch_id,
        "lookup",
        vec![json!(submission_id)],
    )
    .await
    .map_err(|message| WorkflowError::new("service_unavailable", message))?;
    match reply {
        Ok(Some(value)) => Ok(value["id"].as_str().map(str::to_string)),
        Ok(None) => Ok(None),
        Err(error) => Err(refusal(error)),
    }
}

async fn withdraw(
    shared: &Shared,
    session_id: &str,
    branch_id: &str,
    input_id: &str,
) -> Result<bool, WorkflowError> {
    let reply = sessions(
        shared.sessions.as_ref(),
        "call",
        json!({
            "sessionId": session_id,
            "lineId": branch_id,
            "service": "inputQueue",
            "method": "withdraw",
            "args": [{"input_id": input_id, "reason": "workflow stopping"}],
        }),
    )
    .await
    .map_err(|message| WorkflowError::new("service_unavailable", message))?;
    match reply {
        Ok(Some(value)) => Ok(value["status"].as_str() == Some("deleted")),
        Ok(None) => Ok(false),
        Err(error) => Err(refusal(error)),
    }
}

async fn stop_line(
    shared: &Shared,
    session_id: &str,
    branch_id: &str,
    reason: &str,
) -> Result<(), WorkflowError> {
    let reply = line(shared, session_id, branch_id, "stop", vec![json!(reason)])
        .await
        .map_err(|message| WorkflowError::new("service_unavailable", message))?;
    match reply {
        Ok(_) => Ok(()),
        Err(error) => Err(refusal(error)),
    }
}

fn refusal(error: ReplyError) -> WorkflowError {
    WorkflowError::new(&error.recorded(), "the line refused the operation")
}

fn reloading(code: &str) -> bool {
    matches!(code, "reloading" | "session_reloading" | "Reloading")
}

fn publication_unknown(code: &str) -> bool {
    matches!(code, "publication_unknown" | "PublicationUnknown")
}

pub(crate) fn run_deadline(run: &Run, max_run_ms: u64) -> std::time::Instant {
    let elapsed = run
        .created_at
        .parse::<jiff::Timestamp>()
        .map(|started| {
            jiff::Timestamp::now()
                .as_millisecond()
                .saturating_sub(started.as_millisecond())
                .max(0) as u64
        })
        .unwrap_or(0);
    std::time::Instant::now()
        .checked_add(std::time::Duration::from_millis(
            max_run_ms.saturating_sub(elapsed),
        ))
        .unwrap_or_else(std::time::Instant::now)
}

pub(crate) fn run_expired(run: &Run, max_run_ms: u64) -> bool {
    let Ok(started) = run.created_at.parse::<jiff::Timestamp>() else {
        return false;
    };
    jiff::Timestamp::now()
        .as_millisecond()
        .saturating_sub(started.as_millisecond())
        >= max_run_ms as i64
}

fn failed(run: &Run) -> bool {
    !run.definition.is_script()
        && run.stages.iter().any(|stage| {
            matches!(
                stage.state,
                StageState::Failed | StageState::Stopped | StageState::Lost
            )
        })
}

pub(crate) fn log(run: &mut Run, message: &str) {
    run.log.push(crate::store::LogEntry {
        at: now(),
        message: bounded_encoded(message, MAX_LOG_MESSAGE_BYTES),
    });
    if run.log.len() > MAX_LOGS {
        let excess = run.log.len() - MAX_LOGS;
        run.log.drain(..excess);
    }
}

fn finish(run: &mut Run, state: RunState) {
    run.state = state;
    run.ended_at = Some(now());
    log(run, &format!("Run {}", state.state_name()));
    run.report = if run.report_to.is_some() && state != RunState::Stopped {
        Report::Pending {
            submission_id: format!("workflow:{}", uuid::Uuid::new_v4()),
            attempt_open: false,
        }
    } else {
        Report::None
    };
}

pub async fn stop(
    shared: &Shared,
    run_id: &str,
    caller: Option<&Caller>,
) -> Result<Run, WorkflowError> {
    let id = run_id.to_string();
    let caller_owned = caller.cloned();
    let active = match update_store(shared, move |store| {
        if let Some(caller) = &caller_owned {
            let _ = need(store, &id, Some(caller))?;
        }
        let run = store
            .runs
            .iter_mut()
            .find(|run| run.run_id == id)
            .ok_or_else(WorkflowError::run_not_found)?;
        if run.state.is_terminal() {
            return Ok(false);
        }
        run.state = RunState::Stopping;
        log(run, "Stop requested");
        for stage in &mut run.stages {
            if stage.state == StageState::Waiting {
                stage.state = StageState::Skipped;
            }
        }
        Ok(true)
    })
    .await
    {
        Ok(active) => active,
        Err(error) => {
            shared.cancel_run(run_id);
            return Err(error);
        }
    };
    if active {
        shared.cancel_run(run_id);
        for _ in 0..300 {
            let runs = read_store(shared).await?;
            let run = need(&runs, run_id, caller)?;
            if run.state.is_terminal() {
                return Ok(run.clone());
            }
            sleep(Duration::from_millis(100)).await;
        }
    }
    let runs = read_store(shared).await?;
    Ok(need(&runs, run_id, caller)?.clone())
}

pub async fn report(shared: &Shared, run_id: &str) {
    loop {
        if shared.closing.is_cancelled() || shared.paused() {
            return;
        }
        let runs = match read_store(shared).await {
            Ok(runs) => runs,
            Err(error) => {
                shared.fail(error.message).await;
                return;
            }
        };
        let Some(run) = runs.runs.iter().find(|run| run.run_id == run_id) else {
            return;
        };
        let Report::Pending { submission_id, .. } = run.report.clone() else {
            return;
        };
        let Some(address) = run.report_to.clone() else {
            return;
        };
        let text = report_text(run);
        let id = run_id.to_string();
        if let Err(error) = update_store(shared, move |store| {
            if let Some(run) = store.runs.iter_mut().find(|run| run.run_id == id)
                && let Report::Pending { attempt_open, .. } = &mut run.report
            {
                *attempt_open = true;
            }
            Ok(())
        })
        .await
        {
            shared.fail(error.message).await;
            return;
        }
        let input = InputMessageData {
            ios_execution_policy: None,
            submission_id: Some(submission_id.clone()),
            mode: Some(InputMode::Steer),
            blocks: vec![InputBlock::Raw {
                text,
                key: None,
                retire: false,
            }],
            user: None,
            handover: None,
        };
        let reply = deliver(shared, &address.session_id, &address.branch_id, input, None).await;
        let retry = match reply {
            Ok(_) => {
                if settle_report(shared, run_id, Report::Delivered, "Report delivered").await {
                    false
                } else {
                    return;
                }
            }
            Err(error) if publication_unknown(&error.code) => {
                if !close_report_attempt(shared, run_id, &error.code).await {
                    return;
                }
                true
            }
            Err(error) if matches!(error.code.as_str(), "AmbiguousSubmission" | "ambiguous") => {
                settle_report(
                    shared,
                    run_id,
                    Report::Delivered,
                    "Duplicate report violation: input ambiguous",
                )
                .await;
                false
            }
            Err(error)
                if matches!(
                    error.code.as_str(),
                    "InvalidInput"
                        | "rejected"
                        | "session_closed"
                        | "branch_missing"
                        | "no_session"
                        | "no_line"
                        | "Closed"
                        | "UnknownBranch"
                        | "BranchEnded"
                ) =>
            {
                let reason = if matches!(error.code.as_str(), "InvalidInput" | "rejected") {
                    "rejected".to_string()
                } else {
                    error.code.clone()
                };
                settle_report(
                    shared,
                    run_id,
                    Report::Undeliverable {
                        reason: reason.clone(),
                    },
                    &format!("Report undeliverable: {reason}"),
                )
                .await;
                false
            }
            Err(error) => {
                if !close_report_attempt(shared, run_id, &error.code).await {
                    return;
                }
                reloading(&error.code)
            }
        };
        if !retry {
            return;
        }
        sleep(POLL).await;
    }
}

async fn settle_report(shared: &Shared, run_id: &str, report: Report, message: &str) -> bool {
    let id = run_id.to_string();
    let message = message.to_string();
    match update_store(shared, move |store| {
        let run = store
            .runs
            .iter_mut()
            .find(|run| run.run_id == id)
            .ok_or_else(WorkflowError::run_not_found)?;
        run.report = report;
        log(run, &message);
        Ok(())
    })
    .await
    {
        Ok(()) => true,
        Err(error) => {
            shared.fail(error.message).await;
            false
        }
    }
}

async fn close_report_attempt(shared: &Shared, run_id: &str, code: &str) -> bool {
    let id = run_id.to_string();
    let code = code.to_string();
    match update_store(shared, move |store| {
        if let Some(run) = store.runs.iter_mut().find(|run| run.run_id == id) {
            if let Report::Pending { attempt_open, .. } = &mut run.report {
                *attempt_open = false;
            }
            log(run, &format!("Report input failed: {code}"));
        }
        Ok(())
    })
    .await
    {
        Ok(()) => true,
        Err(error) => {
            shared.fail(error.message).await;
            false
        }
    }
}

fn report_text(run: &Run) -> String {
    let preview = if run.definition.is_script() {
        run.result_text.clone().unwrap_or_default()
    } else {
        let last = run.definition.steps().len().saturating_sub(1);
        run.stages
            .iter()
            .filter(|stage| stage.step as usize == last)
            .map(|stage| {
                format!(
                    "{}: {}",
                    stage.id,
                    stage
                        .result_text
                        .as_deref()
                        .or(stage.reason.as_deref())
                        .unwrap_or(stage.state_name())
                )
            })
            .collect::<Vec<_>>()
            .join("\n")
    };
    let preview = truncate(&preview, REPORT_PREVIEW_BYTES);
    let text = format!(
        "Workflow {}: {}.\n{}\n{preview}\nUse workflow status with run_id {} for stored stage results.",
        run.run_id,
        run.state.state_name(),
        run.stages
            .iter()
            .map(|stage| format!("{}: {}", stage.id, stage.state_name()))
            .collect::<Vec<_>>()
            .join("\n"),
        run.run_id
    );
    format!(
        "<dim-workflow kind=\"report\" run=\"{}\" status=\"{}\">{}</dim-workflow>",
        escaped(&run.run_id),
        escaped(run.state.state_name()),
        escaped(&text)
    )
}

pub fn status_value(run: &Run, tool: bool) -> Value {
    let preview = if run.definition.is_script() {
        run.result_text.clone().unwrap_or_default()
    } else {
        let last = run.definition.steps().len().saturating_sub(1);
        run.stages
            .iter()
            .filter(|stage| stage.step as usize == last)
            .map(|stage| {
                format!(
                    "{}: {}",
                    stage.id,
                    stage
                        .result_text
                        .as_deref()
                        .or(stage.reason.as_deref())
                        .unwrap_or(stage.state_name())
                )
            })
            .collect::<Vec<_>>()
            .join("\n")
    };
    if !tool {
        return serde_json::to_value(run).unwrap_or(Value::Null);
    }
    json!({
        "run_id": run.run_id,
        "state": run.state,
        "stages": run.stages.iter().map(|stage| json!({
            "id": stage.id,
            "state": stage.state,
            "session_id": stage.session_id,
        })).collect::<Vec<_>>(),
        "result_preview": truncate(&preview, REPORT_PREVIEW_BYTES),
        "log": run.log.iter().rev().take(10).rev().map(|entry| json!({
            "at": entry.at,
            "message": truncate(&entry.message, 512),
        })).collect::<Vec<_>>(),
    })
}

fn truncate(text: &str, limit: usize) -> String {
    if text.len() <= limit {
        return text.to_string();
    }
    let mut end = limit;
    while end > 0 && !text.is_char_boundary(end) {
        end -= 1;
    }
    format!("{}…", &text[..end])
}

pub async fn retain(shared: &Shared) {
    if let Err(error) = read_token(shared).await {
        shared.fail(error.message).await;
        return;
    }
    let runs = match read_store(shared).await {
        Ok(runs) => runs,
        Err(error) => {
            shared.fail(error.message).await;
            return;
        }
    };
    let candidates: Vec<String> = runs
        .retention_candidates()
        .into_iter()
        .map(|run| run.run_id.clone())
        .collect();
    if candidates.is_empty() {
        return;
    }
    let referenced: BTreeSet<String> = runs
        .runs
        .iter()
        .filter(|run| !candidates.contains(&run.run_id))
        .flat_map(|run| {
            run.stages
                .iter()
                .filter_map(|stage| stage.session_id.clone())
        })
        .collect();
    let mut removed = Vec::new();
    for run_id in candidates {
        let Some(run) = runs.runs.iter().find(|run| run.run_id == run_id) else {
            continue;
        };
        if run
            .stages
            .iter()
            .filter_map(|stage| stage.session_id.as_deref())
            .any(|session| referenced.contains(session))
        {
            continue;
        }
        let mut ok = true;
        for session_id in run
            .stages
            .iter()
            .filter_map(|stage| stage.session_id.clone())
            .collect::<BTreeSet<_>>()
        {
            let reply = sessions(
                shared.sessions.as_ref(),
                "delete",
                json!({"sessionId": session_id}),
            )
            .await;
            match reply {
                Ok(Ok(_)) => {}
                Ok(Err(error)) if error.recorded() == "session_closed" => {}
                Ok(Err(error)) => {
                    if let Err(error) = update_store(shared, {
                        let run_id = run_id.clone();
                        let code = error.recorded();
                        move |store| {
                            if let Some(run) =
                                store.runs.iter_mut().find(|run| run.run_id == run_id)
                            {
                                run.log.push(crate::store::LogEntry {
                                    at: now(),
                                    message: format!("Retention delete failed: {code}"),
                                });
                                if run.log.len() > crate::store::MAX_LOGS {
                                    let excess = run.log.len() - crate::store::MAX_LOGS;
                                    run.log.drain(..excess);
                                }
                            }
                            Ok(())
                        }
                    })
                    .await
                    {
                        shared.fail(error.message).await;
                    }
                    ok = false;
                    break;
                }
                Err(_) => {
                    ok = false;
                    break;
                }
            }
        }
        if ok {
            removed.push(run_id);
        }
    }
    if removed.is_empty() {
        return;
    }
    if let Err(error) = update_store(shared, move |store| {
        store.runs.retain(|run| !removed.contains(&run.run_id));
        Ok(())
    })
    .await
    {
        shared.fail(error.message).await;
    }
}

trait StageName {
    fn state_name(&self) -> &'static str;
}

impl StageName for Stage {
    fn state_name(&self) -> &'static str {
        match self.state {
            StageState::Waiting => "waiting",
            StageState::Launching => "launching",
            StageState::Running => "running",
            StageState::Completed => "completed",
            StageState::Failed => "failed",
            StageState::Stopped => "stopped",
            StageState::Skipped => "skipped",
            StageState::Lost => "lost",
        }
    }
}

trait RunName {
    fn state_name(&self) -> &'static str;
}

impl RunName for RunState {
    fn state_name(&self) -> &'static str {
        match self {
            RunState::Running => "running",
            RunState::Stopping => "stopping",
            RunState::Completed => "completed",
            RunState::Failed => "failed",
            RunState::Stopped => "stopped",
            RunState::Interrupted => "interrupted",
        }
    }
}
