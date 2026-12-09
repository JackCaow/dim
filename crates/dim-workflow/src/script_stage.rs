use crate::run_archive::{MAX_STAGE_OUTPUT_BYTES, RunArchive, RunRecord, StartedBy};
use crate::script_engine::{
    StageError, StageFuture, StageLaunch, StageReference, StageRequest, StageRunner, StageSession,
    StarterStatus,
};
use crate::script_owner::WorkflowError;
use dim_agent_types::markup::escaped;
use dim_agent_types::{
    ContentBlock, DEFAULT_BRANCH_ID, InputBlock, InputMessageData, InputMode, ModelId,
    PermissionPolicy, UserInput,
};
use dim_app_server::{SessionPermissions, SessionRef};
use rutis_bridge::session::{HostDispatch, settle};
use serde::Serialize;
use serde_json::{Value, json};
use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Duration;
use tokio::time::sleep;
use tokio_util::sync::CancellationToken;

const POLL: Duration = Duration::from_secs(1);
const HISTORY_LIMIT: u64 = 256;

pub(crate) struct ReplyError {
    pub(crate) code: String,
    pub(crate) message: String,
    pub(crate) retryable: bool,
    pub(crate) owner_code: Option<String>,
}

impl ReplyError {
    pub(crate) fn recorded(&self) -> String {
        self.owner_code.clone().unwrap_or_else(|| self.code.clone())
    }

    pub(crate) fn detail(&self) -> String {
        if self.message.is_empty() {
            self.recorded()
        } else {
            format!("{}: {}", self.recorded(), self.message)
        }
    }
}

pub(crate) async fn sessions(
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
        message: error["message"].as_str().unwrap_or_default().to_owned(),
        retryable: error["retryable"] == json!(true),
        owner_code: error["owner_code"].as_str().map(str::to_owned),
    }))
}

async fn line(
    service: &dyn HostDispatch,
    session_id: &str,
    line_id: &str,
    method: &str,
    args: Vec<Value>,
) -> Result<Result<Option<Value>, ReplyError>, String> {
    sessions(
        service,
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

pub(crate) fn retryable_refusal(code: &str) -> bool {
    matches!(
        code,
        "publication_unknown"
            | "reloading"
            | "session_reloading"
            | "session_closing"
            | "service_unavailable"
            | "ambiguous"
            | "PublicationUnknown"
            | "Reloading"
            | "AmbiguousSubmission"
            | "PartialSubmission"
            | "StorageBusy"
    )
}

pub(crate) fn uncertain_delivery(code: &str) -> bool {
    retryable_refusal(code) || code == "session_unavailable"
}

fn child_gone(code: &str) -> bool {
    matches!(
        code,
        "no_session"
            | "no_line"
            | "session_closed"
            | "branch_missing"
            | "branch_ended"
            | "Closed"
            | "UnknownBranch"
            | "BranchEnded"
    )
}

pub(crate) async fn deliver(
    service: &dyn HostDispatch,
    session_id: &str,
    branch_id: &str,
    input: InputMessageData,
    cancel: &CancellationToken,
) -> Result<(), WorkflowError> {
    let written = tokio::select! {
        _ = cancel.cancelled() => return Err(cancelled()),
        written = line(
            service,
            session_id,
            branch_id,
            "input",
            vec![serde_json::to_value(input).unwrap_or(Value::Null)],
        ) => written,
    };
    let written = written.map_err(|message| WorkflowError::new("service_unavailable", message))?;
    let event = match written {
        Ok(Some(value)) => value["event"].clone(),
        Ok(None) => return Err(unknown_publication()),
        Err(error) => return Err(refusal(error)),
    };
    let Some(sequence) = event["sequence"].as_u64() else {
        return Err(unknown_publication());
    };
    loop {
        let published = tokio::select! {
            _ = cancel.cancelled() => return Err(cancelled()),
            published = line(
                service,
                session_id,
                branch_id,
                "waitPublished",
                vec![json!(sequence)],
            ) => published,
        };
        let published =
            published.map_err(|message| WorkflowError::new("service_unavailable", message))?;
        match published {
            Ok(_) => return Ok(()),
            Err(error) => {
                let code = error.recorded();
                if child_gone(&code) {
                    return Err(refusal(error));
                }
                if error.retryable {
                    tokio::select! {
                        _ = cancel.cancelled() => return Err(cancelled()),
                        _ = sleep(POLL) => {}
                    }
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

fn cancelled() -> WorkflowError {
    WorkflowError::new("cancelled", "the input delivery was cancelled")
}

fn unknown_publication() -> WorkflowError {
    WorkflowError::new("publication_unknown", "publication is unknown")
}

pub(crate) async fn lookup(
    service: &dyn HostDispatch,
    session_id: &str,
    branch_id: &str,
    submission_id: &str,
) -> Result<Option<String>, WorkflowError> {
    let reply = line(
        service,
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

async fn lookup_while(
    service: &dyn HostDispatch,
    session_id: &str,
    branch_id: &str,
    submission_id: &str,
    cancel: &CancellationToken,
) -> Result<Option<String>, WorkflowError> {
    tokio::select! {
        _ = cancel.cancelled() => Err(cancelled()),
        reply = lookup(service, session_id, branch_id, submission_id) => reply,
    }
}

pub(crate) async fn withdraw(
    service: &dyn HostDispatch,
    session_id: &str,
    branch_id: &str,
    input_id: &str,
) -> Result<bool, WorkflowError> {
    let reply = sessions(
        service,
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

pub(crate) async fn stop_line(
    service: &dyn HostDispatch,
    session_id: &str,
    branch_id: &str,
    reason: &str,
) -> Result<(), WorkflowError> {
    let reply = line(service, session_id, branch_id, "stop", vec![json!(reason)])
        .await
        .map_err(|message| WorkflowError::new("service_unavailable", message))?;
    match reply {
        Ok(_) => Ok(()),
        Err(error) => Err(refusal(error)),
    }
}

pub(crate) async fn delete_stage_sessions(
    archive: &RunArchive,
    service: &dyn HostDispatch,
    run_id: &str,
) -> bool {
    let Ok(run) = archive.read_run(run_id) else {
        return false;
    };
    if !run.state.is_terminal() {
        return false;
    }
    if run.stage_sessions_cleaned {
        return true;
    }
    let activities = match archive.list_activities(run_id) {
        Ok(activities) => activities,
        Err(_) => {
            tracing::warn!(run = %run_id, "a terminal run's activities could not be read");
            return false;
        }
    };
    let mut seen = BTreeSet::new();
    let mut cleaned = true;
    for activity in activities {
        let Some(session_id) = activity.session_id else {
            continue;
        };
        if !seen.insert(session_id.clone()) {
            continue;
        }
        let deleted = sessions(service, "delete", json!({"sessionId": &session_id})).await;
        let failure = match deleted {
            Ok(Ok(_)) => continue,
            Ok(Err(error)) => error.detail(),
            Err(message) => message,
        };
        cleaned = false;
        tracing::warn!(
            run = %run_id,
            session = %session_id,
            error = %failure,
            "a terminal run's stage Session was not deleted"
        );
    }
    if !cleaned {
        return false;
    }
    let marked = archive.with_run_lock(run_id, || {
        let mut run = archive.read_run(run_id)?;
        if !run.stage_sessions_cleaned {
            run.stage_sessions_cleaned = true;
            archive.write_run(&run)?;
        }
        Ok::<(), crate::run_archive::ArchiveError>(())
    });
    if let Err(error) = marked {
        tracing::warn!(run = %run_id, %error, "a cleaned run's marker was not stored");
        return false;
    }
    true
}

fn refusal(error: ReplyError) -> WorkflowError {
    WorkflowError::new(&error.recorded(), "the line refused the operation")
}

enum Child {
    Present,
    Absent,
    Unknown,
}

pub struct SessionStages {
    archive: Arc<RunArchive>,
    sessions: Arc<dyn HostDispatch>,
    permissions: Option<Arc<SessionPermissions>>,
}

impl SessionStages {
    pub fn new(
        archive: Arc<RunArchive>,
        sessions: Arc<dyn HostDispatch>,
        permissions: Option<Arc<SessionPermissions>>,
    ) -> Self {
        Self {
            archive,
            sessions,
            permissions,
        }
    }

    async fn starter_status(&self, starter: &SessionRef) -> StarterStatus {
        const TRIES: usize = 3;
        let Some(permissions) = &self.permissions else {
            return StarterStatus::Present;
        };
        for attempt in 0..TRIES {
            match permissions.permission(starter.clone()).await {
                Ok(_) => return StarterStatus::Present,
                Err(error) if error.retryable() && attempt + 1 < TRIES => {
                    sleep(Duration::from_millis(50)).await;
                }
                Err(error) if error.retryable() => return StarterStatus::Unknown,
                Err(_) => return StarterStatus::Gone,
            }
        }
        StarterStatus::Unknown
    }

    async fn launch_session(
        &self,
        run: &RunRecord,
        request: &StageRequest,
        cancel: &CancellationToken,
        use_policy: bool,
    ) -> StageLaunch {
        if cancel.is_cancelled() {
            return StageLaunch::Failed {
                error: StageError::Cancelled,
                session: None,
            };
        }
        let args = match serde_json::to_value(stage_launch(run, request, use_policy)) {
            Ok(args) => args,
            Err(error) => {
                return StageLaunch::Failed {
                    error: StageError::failed(format!(
                        "the stage launch cannot be serialized: {error}"
                    )),
                    session: None,
                };
            }
        };
        match sessions(self.sessions.as_ref(), "launch", args).await {
            Ok(Ok(Some(value))) => {
                let Some(session_id) = value["sessionId"].as_str() else {
                    return StageLaunch::Failed {
                        error: StageError::failed("the launch reply has no session"),
                        session: None,
                    };
                };
                let policy =
                    match serde_json::from_value::<PermissionPolicy>(value["policy"].clone()) {
                        Ok(policy) => policy,
                        Err(error) => {
                            return StageLaunch::Failed {
                                error: StageError::failed(format!(
                                    "the launch reply has no effective policy: {error}"
                                )),
                                session: None,
                            };
                        }
                    };
                StageLaunch::Session {
                    session: StageSession {
                        submission_id: request.submission_id.clone(),
                        session_id: session_id.to_string(),
                    },
                    policy: Some(policy),
                }
            }
            Ok(Ok(None)) => StageLaunch::Failed {
                error: StageError::failed("the launch reply has no session"),
                session: None,
            },
            Ok(Err(error)) => StageLaunch::Failed {
                error: StageError::failed(format!(
                    "the stage Session was not launched: {}",
                    error.detail()
                )),
                session: None,
            },
            Err(message) => StageLaunch::Failed {
                error: StageError::failed(message),
                session: None,
            },
        }
    }

    async fn session_exists(&self, session_id: &str) -> Child {
        match sessions(
            self.sessions.as_ref(),
            "exists",
            json!({"sessionId": session_id}),
        )
        .await
        {
            Ok(Ok(Some(value))) => match value["exists"].as_bool() {
                Some(true) => Child::Present,
                Some(false) => Child::Absent,
                None => Child::Unknown,
            },
            _ => Child::Unknown,
        }
    }

    async fn ensure_input(
        &self,
        session: &StageSession,
        request: &StageRequest,
        cancel: &CancellationToken,
    ) -> Result<(), StageError> {
        if cancel.is_cancelled() {
            return Err(StageError::Cancelled);
        }
        match lookup_while(
            self.sessions.as_ref(),
            &session.session_id,
            DEFAULT_BRANCH_ID,
            &session.submission_id,
            cancel,
        )
        .await
        {
            Ok(Some(_)) => return Ok(()),
            Ok(None) => {}
            Err(error) if error.code == "cancelled" => return Err(StageError::Cancelled),
            Err(error) if uncertain_delivery(&error.code) => {}
            Err(error) if child_gone(&error.code) => return Err(StageError::Lost),
            Err(error) => return Err(StageError::failed(error.message)),
        }
        let input = InputMessageData {
            ios_execution_policy: None,
            submission_id: Some(session.submission_id.clone()),
            mode: Some(InputMode::Queue),
            blocks: vec![InputBlock::Raw {
                text: stage_marker(request),
                key: None,
                retire: false,
            }],
            user: Some(UserInput {
                content: vec![ContentBlock::Text {
                    text: request.input.prompt.clone(),
                }],
            }),
            web_search: None,
            handover: None,
        };
        match deliver(
            self.sessions.as_ref(),
            &session.session_id,
            DEFAULT_BRANCH_ID,
            input,
            cancel,
        )
        .await
        {
            Ok(_) => Ok(()),
            Err(error) if error.code == "cancelled" => Err(StageError::Cancelled),
            Err(error) if uncertain_delivery(&error.code) || child_gone(&error.code) => {
                Err(StageError::Lost)
            }
            Err(error) => Err(StageError::failed(error.message)),
        }
    }

    async fn wait(
        &self,
        session: StageSession,
        cancel: CancellationToken,
    ) -> Result<String, StageError> {
        let input_id = match self.input_id(&session, &cancel).await {
            Ok(input_id) => input_id,
            Err(error) => return Err(self.released(&session, error).await),
        };
        let mut history = Turn {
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
        };
        loop {
            if cancel.is_cancelled() {
                return Err(history
                    .cancel(self.sessions.as_ref(), &session.session_id)
                    .await);
            }
            match history
                .read(self.sessions.as_ref(), &session.session_id)
                .await
            {
                Ok(()) => {}
                Err(error) if retryable_refusal(&error.recorded()) => {}
                Err(error)
                    if child_gone(&error.recorded())
                        || error.recorded() == "session_unavailable" =>
                {
                    return Err(StageError::Lost);
                }
                Err(error) => {
                    return Err(StageError::failed(format!(
                        "the stage history cannot be read: {}",
                        error.recorded()
                    )));
                }
            }
            if let Some(outcome) = history.outcome.take() {
                return outcome;
            }
            tokio::select! {
                _ = cancel.cancelled() => {
                    return Err(history
                        .cancel(self.sessions.as_ref(), &session.session_id)
                        .await);
                }
                _ = tokio::time::sleep(POLL) => {}
            }
        }
    }

    async fn input_id(
        &self,
        session: &StageSession,
        cancel: &CancellationToken,
    ) -> Result<String, StageError> {
        loop {
            if cancel.is_cancelled() {
                return Err(StageError::Cancelled);
            }
            match lookup_while(
                self.sessions.as_ref(),
                &session.session_id,
                DEFAULT_BRANCH_ID,
                &session.submission_id,
                cancel,
            )
            .await
            {
                Ok(Some(input_id)) => return Ok(input_id),
                Ok(None) => return Err(StageError::Lost),
                Err(error) if error.code == "cancelled" => return Err(StageError::Cancelled),
                Err(error) if retryable_refusal(&error.code) => {}
                Err(error) if child_gone(&error.code) || error.code == "session_unavailable" => {
                    return Err(StageError::Lost);
                }
                Err(error) => {
                    return Err(StageError::failed(format!(
                        "the stage input cannot be found: {}",
                        error.code
                    )));
                }
            }
            tokio::select! {
                _ = cancel.cancelled() => return Err(StageError::Cancelled),
                _ = tokio::time::sleep(POLL) => {}
            }
        }
    }

    async fn release_child(&self, session: &StageSession) -> bool {
        let withdrawn = match lookup(
            self.sessions.as_ref(),
            &session.session_id,
            DEFAULT_BRANCH_ID,
            &session.submission_id,
        )
        .await
        {
            Ok(None) => true,
            Ok(Some(input_id)) => withdraw(
                self.sessions.as_ref(),
                &session.session_id,
                DEFAULT_BRANCH_ID,
                &input_id,
            )
            .await
            .is_ok(),
            Err(_) => false,
        };
        let stopped = stop_line(
            self.sessions.as_ref(),
            &session.session_id,
            DEFAULT_BRANCH_ID,
            "workflow stopping",
        )
        .await
        .is_ok();
        withdrawn && stopped
    }

    async fn released(&self, session: &StageSession, error: StageError) -> StageError {
        if !matches!(error, StageError::Cancelled) {
            return error;
        }
        if self.release_child(session).await {
            StageError::Cancelled
        } else {
            StageError::Lost
        }
    }
}

impl StageRunner for SessionStages {
    fn launch<'a>(
        &'a self,
        request: StageRequest,
        prior: Option<StageReference>,
        cancel: CancellationToken,
    ) -> StageFuture<'a, StageLaunch> {
        Box::pin(async move {
            let run = match self.archive.read_run(&request.run_id) {
                Ok(run) => run,
                Err(error) => {
                    return StageLaunch::Failed {
                        error: StageError::failed(format!(
                            "the run record cannot be read: {}",
                            error.code()
                        )),
                        session: None,
                    };
                }
            };
            let carries = carries_policy(&run, prior.as_ref());
            match prior.as_ref().and_then(|prior| prior.session_id.as_deref()) {
                Some(session_id) => match self.session_exists(session_id).await {
                    Child::Present => StageLaunch::Session {
                        session: StageSession {
                            submission_id: request.submission_id.clone(),
                            session_id: session_id.to_string(),
                        },
                        policy: None,
                    },
                    Child::Absent => StageLaunch::Absent,
                    Child::Unknown => StageLaunch::Failed {
                        error: StageError::Lost,
                        session: Some(StageSession {
                            submission_id: request.submission_id.clone(),
                            session_id: session_id.to_string(),
                        }),
                    },
                },
                None => self.launch_session(&run, &request, &cancel, carries).await,
            }
        })
    }

    fn deliver<'a>(
        &'a self,
        request: StageRequest,
        session: StageSession,
        cancel: CancellationToken,
    ) -> StageFuture<'a, Result<(), StageError>> {
        Box::pin(async move {
            match self.ensure_input(&session, &request, &cancel).await {
                Ok(()) => Ok(()),
                Err(error) => Err(self.released(&session, error).await),
            }
        })
    }

    fn release<'a>(&'a self, session: StageSession) -> StageFuture<'a, bool> {
        Box::pin(async move { self.release_child(&session).await })
    }

    fn settle<'a>(
        &'a self,
        session: StageSession,
        cancel: CancellationToken,
    ) -> StageFuture<'a, Result<String, StageError>> {
        Box::pin(async move { self.wait(session, cancel).await })
    }

    fn starter<'a>(&'a self, starter: &'a SessionRef) -> StageFuture<'a, StarterStatus> {
        Box::pin(async move { self.starter_status(starter).await })
    }
}

fn carries_policy(run: &RunRecord, prior: Option<&StageReference>) -> bool {
    match prior {
        Some(prior) if prior.session_id.is_some() => false,
        Some(prior) if prior.reserved => false,
        _ => run.policy_cap.is_some(),
    }
}

fn stage_marker(request: &StageRequest) -> String {
    let mut marker = format!(
        "<dim-workflow kind=\"stage\" run=\"{}\" call=\"{}\"",
        escaped(&request.run_id),
        request.call_index
    );
    if let Some(phase) = &request.phase {
        marker.push_str(&format!(" phase=\"{}\"", escaped(phase)));
    }
    if let Some(label) = &request.label {
        marker.push_str(&format!(" label=\"{}\"", escaped(label)));
    }
    marker.push_str("></dim-workflow>");
    marker
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Launch {
    launch_id: String,
    cwd: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    agent: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    model: Option<ModelId>,
    #[serde(skip_serializing_if = "Option::is_none")]
    tools: Option<Vec<String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    skills: Option<Vec<String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    policy: Option<PermissionPolicy>,
    #[serde(skip_serializing_if = "Option::is_none")]
    starter: Option<Starter>,
}

fn stage_launch(run: &RunRecord, request: &StageRequest, use_policy: bool) -> Launch {
    let starter = match run.started_by {
        StartedBy::Tool => Some(Starter {
            session_id: run.caller.session_id.clone(),
            branch_id: run.caller.branch_id.clone(),
        }),
        StartedBy::Management => None,
    };
    Launch {
        launch_id: request.submission_id.clone(),
        cwd: run.cwd.clone(),
        agent: request.input.agent.clone(),
        model: request.input.model.clone(),
        tools: request.input.tools.clone(),
        skills: request.input.skills.clone(),
        policy: use_policy.then(|| run.policy_cap.clone()).flatten(),
        starter,
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Starter {
    session_id: String,
    branch_id: String,
}

struct Turn {
    input_id: String,
    after: u64,
    through: Option<u64>,
    applied: bool,
    consumed: bool,
    deleted: bool,
    interrupted: bool,
    turn: Option<String>,
    text: String,
    outcome: Option<Result<String, StageError>>,
}

impl Turn {
    async fn read(
        &mut self,
        service: &dyn HostDispatch,
        session_id: &str,
    ) -> Result<(), ReplyError> {
        loop {
            let mut args = json!({
                "sessionId": session_id,
                "branchId": DEFAULT_BRANCH_ID,
                "after": self.after,
                "limit": HISTORY_LIMIT,
            });
            if let Some(through) = self.through {
                args["through"] = json!(through);
            }
            let page = match sessions(service, "history", args).await {
                Ok(Ok(Some(page))) => page,
                Ok(Ok(None)) => return Err(closed()),
                Ok(Err(error)) => return Err(error),
                Err(_) => return Err(closed()),
            };
            let through = page["through"].as_u64().unwrap_or(self.after);
            self.through = Some(through);
            let events = page["events"].as_array().cloned().unwrap_or_default();
            for event in &events {
                self.after = event["sequence"].as_u64().unwrap_or(self.after);
                self.apply(event);
            }
            if events.is_empty() || self.after >= through {
                self.after = through;
                self.through = None;
                if !self.consumed && (self.deleted || (self.applied && self.interrupted)) {
                    self.outcome = Some(Err(StageError::Cancelled));
                }
                return Ok(());
            }
        }
    }

    fn apply(&mut self, event: &Value) {
        let kind = event["type"].as_str().unwrap_or_default();
        let name = event["name"].as_str().unwrap_or_default();
        let data = &event["data"];
        if kind == "input" && data["input_id"].as_str() == Some(self.input_id.as_str()) {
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
            return;
        }
        if kind == "step" && name == "model-start" {
            self.turn = data["turn_id"].as_str().map(str::to_string);
            self.text.clear();
        }
        if kind == "step"
            && name == "text"
            && data["turn_id"].as_str() == self.turn.as_deref()
            && let Some(delta) = data["delta"].as_str()
            && self.text.len() <= MAX_STAGE_OUTPUT_BYTES
        {
            self.text.push_str(delta);
        }
        if kind == "turn" && name == "end" {
            self.outcome = Some(match data["status"].as_str() {
                Some("completed") => Ok(self.text.clone()),
                Some("failed") => Err(StageError::failed(
                    data["error"]
                        .as_str()
                        .unwrap_or("the stage turn failed")
                        .to_string(),
                )),
                _ => Err(StageError::Cancelled),
            });
        }
    }

    async fn cancel(&self, service: &dyn HostDispatch, session_id: &str) -> StageError {
        let mut confirmed = true;
        if !self.consumed {
            confirmed &= withdraw(service, session_id, DEFAULT_BRANCH_ID, &self.input_id)
                .await
                .is_ok();
        }
        confirmed &= stop_line(service, session_id, DEFAULT_BRANCH_ID, "workflow stopping")
            .await
            .is_ok();
        if confirmed {
            StageError::Cancelled
        } else {
            StageError::Lost
        }
    }
}

fn closed() -> ReplyError {
    ReplyError {
        code: "session_closed".into(),
        message: "the stage Session is closed".into(),
        retryable: false,
        owner_code: None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::run_archive::{CallerRef, RunSource, ScriptSnapshot};
    use crate::script_engine::StageInput;
    use dim_agent_types::PermissionPreset;

    fn run(started_by: StartedBy, cap: Option<PermissionPolicy>) -> RunRecord {
        let mut run = RunRecord::new(
            "run-1",
            "review-changes",
            RunSource::Submit,
            started_by,
            "/workspace",
            CallerRef {
                session_id: "session-1".into(),
                branch_id: "main".into(),
                call_id: "call-1".into(),
            },
            ScriptSnapshot::new("a".repeat(64)),
        );
        run.policy_cap = cap;
        run
    }

    fn request() -> StageRequest {
        StageRequest {
            run_id: "run-1".into(),
            call_index: 0,
            attempt: 0,
            submission_id: "run-1:0:0".into(),
            label: None,
            phase: None,
            input: StageInput {
                prompt: "Review a".into(),
                ..StageInput::default()
            },
        }
    }

    #[test]
    fn every_stage_of_a_tool_run_names_the_starter_and_carries_the_recorded_policy() {
        let first = stage_launch(&run(StartedBy::Tool, None), &request(), true);
        let starter = first
            .starter
            .expect("the first launch is capped by its starter");
        assert_eq!(starter.session_id, "session-1");
        assert_eq!(starter.branch_id, "main");
        assert!(first.policy.is_none());
        assert_eq!(first.launch_id, "run-1:0:0");

        let cap = PermissionPolicy {
            preset: PermissionPreset::FullAccess,
            ..PermissionPolicy::default()
        };
        let later = stage_launch(&run(StartedBy::Tool, Some(cap.clone())), &request(), true);
        let starter = later
            .starter
            .expect("every stage of a tool run names its starter");
        assert_eq!(starter.session_id, "session-1");
        assert_eq!(starter.branch_id, "main");
        assert_eq!(later.policy, Some(cap));
    }

    #[test]
    fn a_queued_first_launch_keeps_the_original_policy_shape() {
        let cap = PermissionPolicy {
            preset: PermissionPreset::FullAccess,
            ..PermissionPolicy::default()
        };
        let launch = stage_launch(&run(StartedBy::Tool, Some(cap)), &request(), false);
        assert!(launch.policy.is_none());
        assert_eq!(launch.launch_id, "run-1:0:0");
        assert!(launch.starter.is_some());
    }

    #[test]
    fn only_a_reserved_relaunch_omits_the_recorded_cap() {
        let cap = PermissionPolicy {
            preset: PermissionPreset::FullAccess,
            ..PermissionPolicy::default()
        };
        let capped = run(StartedBy::Management, Some(cap));
        assert!(carries_policy(&capped, None), "a new stage carries the cap");

        let mut prior = StageReference {
            submission_id: "run-1:0:0".into(),
            session_id: None,
            reserved: false,
        };
        assert!(
            carries_policy(&capped, Some(&prior)),
            "a queued stage admitted for the first time carries the recorded cap"
        );
        prior.reserved = true;
        assert!(
            !carries_policy(&capped, Some(&prior)),
            "a reserved launch repeats its original no-policy shape"
        );

        let attached = StageReference {
            submission_id: "run-1:0:0".into(),
            session_id: Some("stage-1".into()),
            reserved: false,
        };
        assert!(!carries_policy(&capped, Some(&attached)));
        assert!(!carries_policy(&run(StartedBy::Tool, None), None));
    }

    #[test]
    fn a_management_started_stage_never_names_a_starter() {
        let first = stage_launch(&run(StartedBy::Management, None), &request(), true);
        assert!(first.starter.is_none());
        assert!(first.policy.is_none());

        let cap = PermissionPolicy {
            preset: PermissionPreset::WorkspaceWrite,
            ..PermissionPolicy::default()
        };
        let later = stage_launch(
            &run(StartedBy::Management, Some(cap.clone())),
            &request(),
            true,
        );
        assert!(later.starter.is_none());
        assert_eq!(later.policy, Some(cap));
    }

    #[test]
    fn the_stage_input_opens_with_the_marker_its_record_names() {
        let mut request = request();
        request.label = Some("review:a".into());
        request.phase = Some("Review".into());
        assert_eq!(
            stage_marker(&request),
            "<dim-workflow kind=\"stage\" run=\"run-1\" call=\"0\" phase=\"Review\" label=\"review:a\"></dim-workflow>"
        );

        request.label = None;
        request.phase = None;
        assert_eq!(
            stage_marker(&request),
            "<dim-workflow kind=\"stage\" run=\"run-1\" call=\"0\"></dim-workflow>"
        );
    }

    #[test]
    fn the_stage_options_reach_the_launch_the_stage_session_creates() {
        let mut request = request();
        request.input.agent = Some("reviewer".into());
        request.input.tools = Some(vec!["read".into(), "exec".into()]);
        request.input.skills = Some(vec!["review".into()]);
        let launch = stage_launch(&run(StartedBy::Management, None), &request, true);
        assert_eq!(launch.agent.as_deref(), Some("reviewer"));
        assert_eq!(launch.tools, Some(vec!["read".into(), "exec".into()]));
        assert_eq!(launch.skills, Some(vec!["review".into()]));
    }
}
