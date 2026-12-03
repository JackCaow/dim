//! Questions ([design](../../../docs/design/plugins/Questions.md)): the model
//! asks the user through the `ask_user` tool and waits; a client answers with
//! the Session method `session.question.respond`. The question is the pending
//! tool call and the answer is its `ToolResult`, which ToolExecutor commits in
//! the batch's `step/tool-result`, so Questions writes no events.
//!
//! `session.question.pending` reads unresolved question batches at a fixed cutoff.
//! One Session part provides these entries and keeps, in memory, the waiters of
//! the Session's running `ask_user` calls keyed by `(branchId, requestId,
//! callId)`: call ids come from model output and may repeat in later model
//! requests, and `requestId`, the `request_id` of the call's `step/tool-call`,
//! tells those calls apart. An entry lives exactly as long as its handler
//! waits. Whoever removes it under the lock decides the call's output, so an
//! answer and a cancellation never both win. Interrupt, close and a ToolExecutor reload reach a waiting call
//! through the cancel token ToolExecutor gives it; this part's own unload
//! drops its sender.
use dim_agent_capabilities::{
    host::{HostError, HostFuture, ToolExecutionContext},
    methods::{Interruption, MethodCall, MethodDecl, RpcError, SessionMethods, params},
    session_broadcast::AttentionSource,
    timeline_tree::TimelineTree,
    tool_registry::{
        ToolCallPublication, ToolClaim, ToolConcurrency, ToolContribution, ToolHandler,
        ToolRegistry, definition,
    },
};
use dim_agent_runtime::{AgentBuilder, CAPABILITY_RELOADING, Names, SessionConfig, SessionScope};
use dim_agent_types::{PendingRequestSummary, ToolCall, ToolDefinition, ToolResult, ToolSource};
use rutis::Ctx;
use rutis::host::{BoxFuture, CtxHost, DynPlugin, Effect, Key, TypeKey};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, HashMap, HashSet},
    sync::{Arc, Mutex},
};
use tokio::sync::oneshot;
use tokio_util::sync::CancellationToken;

const TOOL: &str = "ask_user";
/// The `sessionMethods` namespace Questions provides.
const NAMESPACE: &str = "session.question";
const RESPOND: &str = "session.question.respond";
const PENDING: &str = "session.question.pending";

mod pending;

const MAX_QUESTIONS: usize = 4;
const OPTIONS: std::ops::RangeInclusive<usize> = 2..=6;
const MAX_HEADER_CHARS: usize = 40;

const DECLINED: &str = "User declined to answer. Proceed without these answers.";
const NON_INTERACTIVE: &str =
    "No one is available to answer questions in this session. Proceed without asking.";
const CANCELLED: &str = "The question was cancelled before the user answered.";

/// Installs Questions in the profile. Its Session part registers the
/// `ask_user` tool and the `session.question` namespace; installation never
/// reads `interactive`.
pub fn install(builder: &mut AgentBuilder) {
    builder.catalog_mut().register_shared_instance(
        dim_agent_runtime::names::name_of::<Questions>(),
        dim_agent_runtime::SESSION_GROUP,
    );
    builder.require_feature(
        dim_agent_runtime::Feature::new("Questions").session("Questions", |names| {
            Ok(Box::new(QuestionsPlugin::new(names)?))
        }),
    );
}

/// One question of a call, after the boundary checks of A.1.
struct Question {
    id: String,
    question: String,
    labels: Vec<String>,
    multi_select: bool,
    allow_custom: bool,
}

/// The `ask_user` input as the model writes it (A.1).
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct QuestionToolInput {
    questions: Vec<QuestionInput>,
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct QuestionInput {
    id: Option<String>,
    header: Option<String>,
    question: String,
    options: Vec<OptionInput>,
    #[serde(default)]
    multi_select: bool,
    #[serde(default = "allowed")]
    allow_custom: bool,
}
fn allowed() -> bool {
    true
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct OptionInput {
    label: String,
    #[serde(rename = "description")]
    _description: Option<String>,
}

/// Checks the tool input; the error is the reason the model reads.
fn parse(input: serde_json::Map<String, Value>) -> Result<Vec<Question>, String> {
    let input: QuestionToolInput =
        serde_json::from_value(Value::Object(input)).map_err(|error| error.to_string())?;
    if !(1..=MAX_QUESTIONS).contains(&input.questions.len()) {
        return Err(format!(
            "questions must hold 1 to {MAX_QUESTIONS} questions"
        ));
    }
    let mut ids = HashSet::new();
    input
        .questions
        .into_iter()
        .enumerate()
        .map(|(index, question)| {
            let id = question.id.unwrap_or_else(|| (index + 1).to_string());
            if id.is_empty() || !ids.insert(id.clone()) {
                return Err(format!("question id {id:?} is empty or not unique"));
            }
            if question
                .header
                .is_some_and(|header| header.chars().count() > MAX_HEADER_CHARS)
            {
                return Err(format!(
                    "header of question {id} exceeds {MAX_HEADER_CHARS} characters"
                ));
            }
            if question.question.trim().is_empty() {
                return Err(format!("question {id} has no text"));
            }
            if !OPTIONS.contains(&question.options.len()) {
                return Err(format!(
                    "question {id} must offer {} to {} options",
                    OPTIONS.start(),
                    OPTIONS.end()
                ));
            }
            let mut labels = Vec::with_capacity(question.options.len());
            for option in question.options {
                if option.label.trim().is_empty() || labels.contains(&option.label) {
                    return Err(format!(
                        "option labels of question {id} must be non-empty and unique"
                    ));
                }
                labels.push(option.label);
            }
            Ok(Question {
                id,
                question: question.question,
                labels,
                multi_select: question.multi_select,
                allow_custom: question.allow_custom,
            })
        })
        .collect()
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct QuestionAnswer {
    pub question_id: String,
    pub selected: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub custom: Option<String>,
}

/// The output `respond` hands to a waiting call; also its `structuredContent`.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct QuestionToolOutput {
    pub answers: Vec<QuestionAnswer>,
    declined: bool,
}

/// Checks `answers` against the call's questions (A.3) and returns them in
/// question order; the error is the `invalid_params` reason.
fn check(
    questions: &[Question],
    mut answers: Vec<QuestionAnswer>,
) -> Result<Vec<QuestionAnswer>, String> {
    if let Some(unknown) = answers
        .iter()
        .find(|answer| !questions.iter().any(|q| q.id == answer.question_id))
    {
        return Err(format!("unknown question id {:?}", unknown.question_id));
    }
    questions
        .iter()
        .map(|question| {
            let id = &question.id;
            let mut matching = answers.iter().filter(|answer| answer.question_id == *id);
            if matching.next().is_none() || matching.next().is_some() {
                return Err(format!("question {id} needs exactly one answer"));
            }
            let index = answers
                .iter()
                .position(|answer| answer.question_id == *id)
                .expect("one answer");
            let answer = answers.swap_remove(index);
            let mut seen = HashSet::new();
            if let Some(label) = answer
                .selected
                .iter()
                .find(|label| !question.labels.contains(label) || !seen.insert(*label))
            {
                return Err(format!(
                    "{label:?} is not an option of question {id} or is selected twice"
                ));
            }
            match &answer.custom {
                Some(_) if !question.allow_custom => {
                    return Err(format!("question {id} does not accept a custom answer"));
                }
                Some(custom) if custom.trim().is_empty() => {
                    return Err(format!("the custom answer of question {id} is empty"));
                }
                _ => {}
            }
            let chosen = answer.selected.len() + usize::from(answer.custom.is_some());
            if chosen == 0 {
                return Err(format!("question {id} has no answer"));
            }
            if chosen > 1 && !question.multi_select {
                return Err(format!("question {id} takes a single answer"));
            }
            Ok(answer)
        })
        .collect()
}

/// The `ToolResult` of an answered or declined call (A.1).
fn result(questions: &[Question], answered: QuestionToolOutput) -> ToolResult {
    let content = if answered.declined {
        DECLINED.to_owned()
    } else {
        let mut text = String::from("User answered:");
        for (index, (question, answer)) in questions.iter().zip(&answered.answers).enumerate() {
            let chosen: Vec<_> = answer
                .selected
                .iter()
                .cloned()
                .chain(
                    answer
                        .custom
                        .iter()
                        .map(|custom| format!("(custom) {custom}")),
                )
                .collect();
            text.push_str(&format!(
                "\n{}. {}\n   -> {}",
                index + 1,
                question.question,
                chosen.join(", ")
            ));
        }
        text
    };
    let Ok(Value::Object(structured)) = serde_json::to_value(&answered) else {
        unreachable!("QuestionToolOutput serializes to an object")
    };
    ToolResult {
        structured_content: Some(structured),
        ..ToolResult::text(content)
    }
}

struct Waiter {
    started_at: u64,
    publication: Option<ToolCallPublication>,
    questions: Arc<[Question]>,
    sender: oneshot::Sender<QuestionToolOutput>,
}

#[derive(Default)]
struct Waiters {
    /// Set by the unload; no call registers afterwards.
    closed: bool,
    /// By `(branch_id, request_id, call_id)`.
    table: HashMap<(String, String, String), Waiter>,
}

/// The waiter `ask_user` registered for one call before its batch was
/// published. Dropping it unregisters the call.
struct Claim {
    attention: AttentionSource,
    publication_task: Option<tokio::task::JoinHandle<()>>,
    /// The branch, the `request_id` of the call's `step/tool-call`, and its
    /// call id.
    key: (String, String, String),
    questions: Arc<[Question]>,
    answer: Mutex<Option<oneshot::Receiver<QuestionToolOutput>>>,
    waiters: Arc<Mutex<Waiters>>,
}

impl ToolClaim for Claim {
    fn dispatch(
        self: Box<Self>,
        call: ToolCall,
        _: ToolExecutionContext,
        cancel: CancellationToken,
    ) -> HostFuture<'static, ToolResult> {
        Box::pin(async move {
            let Some(mut answer) = self.answer.lock().unwrap().take() else {
                return Ok(ToolResult::error(format!(
                    "Invalid ask_user input: duplicate call id {}",
                    call.id
                )));
            };
            let answered = tokio::select! {
                biased;
                answered = &mut answer => answered,
                _ = cancel.cancelled() => {
                    if self.waiters.lock().unwrap().table.remove(&self.key).is_some() {
                        self.attention.changed();
                        return Err(HostError::Cancelled(CANCELLED.into()));
                    }
                    answer.await
                }
            };
            let answered =
                answered.map_err(|_| HostError::Cancelled(CAPABILITY_RELOADING.into()))?;
            Ok(result(&self.questions, answered))
        })
    }
}

impl Drop for Claim {
    /// Unregisters the call. `respond` may have removed the entry already, so
    /// this is a no-op then; every path from the claim that does not reach its
    /// dispatch ends here.
    fn drop(&mut self) {
        if let Some(task) = &self.publication_task {
            task.abort();
        }
        if self
            .waiters
            .lock()
            .unwrap()
            .table
            .remove(&self.key)
            .is_some()
        {
            self.attention.changed();
        }
    }
}

pub struct Questions {
    attention: AttentionSource,
    config: Arc<SessionConfig>,
    waiters: Arc<Mutex<Waiters>>,
}

impl dim_agent_runtime::PublicService for Questions {}

#[rutis::service]
impl Questions {
    /// Counts answerable `ask_user` calls across the Session, with the oldest registration time.
    pub fn pending_summary(&self) -> PendingRequestSummary {
        let waiters = self.waiters.lock().unwrap();
        PendingRequestSummary::from_start_times(waiters.published().map(|(_, time)| time))
    }

    /// Counts published waiters by branch, omitting branches without a pending call.
    pub fn pending_by_branch(&self) -> BTreeMap<String, PendingRequestSummary> {
        let waiters = self.waiters.lock().unwrap();
        let mut branches = BTreeMap::<String, PendingRequestSummary>::new();
        for (branch, time) in waiters.published() {
            branches.entry(branch.to_owned()).or_default().include(time);
        }
        branches
    }
}

impl Waiters {
    fn published(&self) -> impl Iterator<Item = (&str, u64)> {
        self.table
            .iter()
            .filter(|(_, waiter)| {
                waiter
                    .publication
                    .as_ref()
                    .is_none_or(ToolCallPublication::is_published)
            })
            .map(|((branch, _, _), waiter)| (branch.as_str(), waiter.started_at))
    }
}

impl Questions {
    /// Registers the waiter of one call, or says why it never waits; the
    /// reason is the result `ask` reports.
    fn register(
        &self,
        call: &ToolCall,
        context: &ToolExecutionContext,
        publication: Option<ToolCallPublication>,
    ) -> Result<Claim, String> {
        let questions: Arc<[Question]> = parse(call.input.clone())
            .map_err(|reason| format!("Invalid ask_user input: {reason}"))?
            .into();
        if !self.config.interactive {
            return Err(NON_INTERACTIVE.to_owned());
        }
        let key = (
            context.branch_id.clone(),
            context.request_id.clone(),
            call.id.clone(),
        );
        let (sender, answer) = oneshot::channel();
        let mut waiters = self.waiters.lock().unwrap();
        if waiters.closed {
            return Err(CAPABILITY_RELOADING.to_owned());
        }
        if waiters.table.contains_key(&key) {
            return Err(format!(
                "Invalid ask_user input: duplicate call id {}",
                key.2
            ));
        }
        waiters.table.insert(
            key.clone(),
            Waiter {
                started_at: dim_agent_runtime::core::unix_millis(),
                publication: publication.clone(),
                questions: questions.clone(),
                sender,
            },
        );
        drop(waiters);
        let publication_task = match publication {
            Some(batch) if !batch.is_published() => {
                let attention = self.attention.clone();
                Some(tokio::spawn(async move {
                    if batch.published().await {
                        attention.changed();
                    }
                }))
            }
            _ => {
                self.attention.changed();
                None
            }
        };
        Ok(Claim {
            attention: self.attention.clone(),
            publication_task,
            key,
            questions,
            answer: Mutex::new(Some(answer)),
            waiters: self.waiters.clone(),
        })
    }
    async fn ask(
        &self,
        call: ToolCall,
        context: ToolExecutionContext,
        cancel: CancellationToken,
        publication: Option<ToolCallPublication>,
    ) -> Result<ToolResult, HostError> {
        if cancel.is_cancelled() {
            return Err(HostError::Cancelled(CANCELLED.into()));
        }
        match self.register(&call, &context, publication) {
            Ok(claim) => Box::new(claim).dispatch(call, context, cancel).await,
            Err(reason) if reason == CAPABILITY_RELOADING => {
                Err(HostError::Cancelled(CAPABILITY_RELOADING.into()))
            }
            Err(reason) => Ok(ToolResult::error(reason)),
        }
    }

    fn respond(&self, value: Value) -> Result<Value, RpcError> {
        #[derive(Deserialize)]
        #[serde(rename_all = "camelCase", deny_unknown_fields)]
        struct Params {
            /// Read by Rpc to route the call; the provider serves this Session.
            #[serde(rename = "sessionId")]
            _session_id: String,
            branch_id: String,
            /// The `request_id` of the call's `step/tool-call`.
            request_id: String,
            call_id: String,
            answers: Option<Vec<QuestionAnswer>>,
            #[serde(default)]
            declined: bool,
        }
        let p: Params = params(value)?;
        let answers = match (p.answers, p.declined) {
            (Some(_), true) => {
                return Err(RpcError::invalid("answers cannot be sent with declined"));
            }
            (None, false) => return Err(RpcError::invalid("answers or declined is required")),
            (answers, _) => answers,
        };
        let mut waiters = self.waiters.lock().unwrap();
        let key = (p.branch_id, p.request_id, p.call_id);
        let waiter = waiters.table.get(&key).ok_or_else(|| {
            RpcError::app(
                -32000,
                "question_not_pending",
                "No ask_user call is waiting for this answer",
            )
        })?;
        let answered = match answers {
            Some(answers) => QuestionToolOutput {
                answers: check(&waiter.questions, answers).map_err(RpcError::invalid)?,
                declined: false,
            },
            None => QuestionToolOutput {
                answers: Vec::new(),
                declined: true,
            },
        };
        let waiter = waiters.table.remove(&key).expect("checked entry");
        drop(waiters);
        self.attention.changed();
        let _ = waiter.sender.send(answered);
        Ok(json!({}))
    }
}

struct AskUser(Arc<Questions>);
impl ToolHandler for AskUser {
    /// A question registers a waiter and waits for the answer; it changes
    /// nothing another call of the batch can observe.
    fn concurrency(&self, _: &ToolCall) -> ToolConcurrency {
        ToolConcurrency::Concurrent
    }
    fn claim(&self, call: &ToolCall, context: &ToolExecutionContext) -> Option<Box<dyn ToolClaim>> {
        self.claim_in_batch(call, context, &ToolCallPublication::default())
    }
    fn claim_in_batch(
        &self,
        call: &ToolCall,
        context: &ToolExecutionContext,
        publication: &ToolCallPublication,
    ) -> Option<Box<dyn ToolClaim>> {
        Some(Box::new(
            self.0
                .register(call, context, Some(publication.clone()))
                .ok()?,
        ))
    }
    fn execute(
        &self,
        call: ToolCall,
        context: ToolExecutionContext,
        cancel: CancellationToken,
    ) -> HostFuture<'_, ToolResult> {
        self.execute_in_batch(call, context, cancel, Some(ToolCallPublication::default()))
    }
    fn execute_in_batch(
        &self,
        call: ToolCall,
        context: ToolExecutionContext,
        cancel: CancellationToken,
        publication: Option<ToolCallPublication>,
    ) -> HostFuture<'_, ToolResult> {
        Box::pin(self.0.ask(call, context, cancel, publication))
    }
}

fn ask_user_definition() -> ToolDefinition {
    let option = json!({
        "type": "object",
        "additionalProperties": false,
        "required": ["label"],
        "properties": {
            "label": {"type": "string", "description": "The answer as the user sees and picks it; unique in the question."},
            "description": {"type": "string", "description": "Optional short explanation of the option."}
        }
    });
    let question = json!({
        "type": "object",
        "additionalProperties": false,
        "required": ["question", "options"],
        "properties": {
            "id": {"type": "string", "description": "Optional id, unique in this call. Default: the question's position, \"1\", \"2\", ..."},
            "header": {"type": "string", "maxLength": MAX_HEADER_CHARS, "description": "Optional short label shown above the question."},
            "question": {"type": "string", "description": "The question, as one complete sentence."},
            "options": {"type": "array", "minItems": OPTIONS.start(), "maxItems": OPTIONS.end(), "items": option},
            "multiSelect": {"type": "boolean", "description": "Whether the user may pick several options. Default: false."},
            "allowCustom": {"type": "boolean", "description": "Whether the user may type an answer of their own. Default: true."}
        }
    });
    let mut definition = definition(
        TOOL,
        "Ask the user one or more multiple-choice questions and wait for the answers. Use it when a decision or a fact only the user can provide blocks the work. The user may pick options, type their own answer where allowed, or decline; the result says which.",
        json!({
            "type": "object",
            "additionalProperties": false,
            "required": ["questions"],
            "properties": {
                "questions": {"type": "array", "minItems": 1, "maxItems": MAX_QUESTIONS, "items": question}
            }
        }),
    );
    definition.source = ToolSource::Extension;
    definition.risk = Some("session".into());
    definition
}

/// The Questions Session part: `ask_user` registered with `toolRegistry` and
/// `session.question` with `sessionMethods`.
pub struct QuestionsPlugin {
    identity: Key<dim_agent_runtime::SessionScope>,
    questions: Key<Questions>,
    config: Key<SessionScope>,
    tools: Key<ToolRegistry>,
    methods: Key<SessionMethods>,
    tree: Key<TimelineTree>,
}
impl QuestionsPlugin {
    pub fn new(names: &Names<'_>) -> rutis::Result<Self> {
        Ok(Self {
            questions: names.key()?,
            identity: names.key()?,
            config: names.key()?,
            tools: names.key()?,
            methods: names.key()?,
            tree: names.key()?,
        })
    }
}
impl DynPlugin for QuestionsPlugin {
    fn name(&self) -> &str {
        "Questions"
    }
    fn injects(&self) -> Vec<TypeKey> {
        vec![
            self.identity.erase(),
            self.config.erase(),
            self.tools.erase(),
            self.methods.erase(),
            self.tree.erase(),
        ]
    }
    fn apply<'a>(&'a self, ctx: &'a Ctx) -> BoxFuture<'a, rutis::Result<Effect>> {
        Box::pin(async move {
            let scope = ctx.require_at(&self.config)?;
            let config = Arc::new(
                scope
                    .describe()
                    .map_err(|error| {
                        rutis::Error::msg(format!("Session description unavailable: {error}"))
                    })?
                    .config,
            );
            let tools = ctx.require_at(&self.tools)?;
            let methods = ctx.require_at(&self.methods)?;
            let tree = ctx.require_at(&self.tree)?;
            let questions = Arc::new(Questions {
                attention: AttentionSource::new(ctx, &ctx.require_at(&self.identity)?.session_id()),
                config,
                waiters: Arc::new(Mutex::default()),
            });
            let owner = questions.clone();
            ctx.effect(move || async move {
                let mut waiters = owner.waiters.lock().unwrap();
                waiters.closed = true;
                let changed = !waiters.table.is_empty();
                waiters.table.clear();
                drop(waiters);
                if changed {
                    owner.attention.changed();
                }
                Ok(())
            })?;
            ctx.provide_at(self.questions.clone(), questions.clone())?;
            tools.register(
                ctx,
                ToolContribution {
                    definition: ask_user_definition(),
                    handler: Arc::new(AskUser(questions.clone())),
                },
            )?;
            methods.register(
                ctx,
                NAMESPACE,
                vec![
                    MethodDecl::new(RESPOND, true, Interruption::Report),
                    MethodDecl::new(PENDING, false, Interruption::Report),
                ],
                Arc::new(move |call, cancel, _| {
                    let MethodCall {
                        method,
                        params: value,
                        ..
                    } = call;
                    let questions = questions.clone();
                    let tree = tree.clone();
                    Box::pin(async move {
                        match method.as_str() {
                            RESPOND => questions.respond(value),
                            PENDING => pending::read(&tree, value, &cancel).await,
                            _ => Err(RpcError::unknown_method()),
                        }
                    })
                }),
            )?;
            Ok(Effect::Done)
        })
    }
}
