use dim_agent_types::{
    AgentEvent, CompactionDiagnosticsRecord, CompactionReason, CompactionStrategyRecord,
    CompactionTrigger, ContentBlock, ContextCompactData, ContextCompactionData,
    ContextCompactionResult, ContextCompactionStartData, EventKind, ExtensionEvent, FinishReason,
    InputAppliedData, InputConsumedData, InputMessageData, InputMode, Message, MessageContent,
    MessagePart, ModelContentData, ModelOutputEndData, ModelOutputOutcome, Role as NativeRole,
    TextData, ThinkingData, ToolCall as NativeToolCall, ToolCallResult,
    ToolResult as NativeToolResult, ToolResultData, ToolUseData, ToolUseStartData, UserInput,
};
use serde::{Deserialize, Serialize};

pub mod face;
pub use face::{FaceError, SessionImport};
use serde_json::json;
use std::collections::BTreeMap;

pub const TRANSCRIPT_VERSION: u32 = 1;

fn in_context_default() -> bool {
    true
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ImportedSession {
    pub version: u32,
    pub source: String,
    pub source_id: String,
    pub cwd: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provenance: Option<Provenance>,
    pub records: Vec<Record>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Provenance {
    pub event: String,
    pub data: serde_json::Value,
    pub tag: String,
    pub record_tag: String,
    pub strategy: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub context_source: Option<String>,
    pub label: String,
}

impl Provenance {
    pub fn for_source(source: &str, source_id: &str) -> Self {
        Self {
            event: "import/imported".into(),
            data: json!({
                "version": TRANSCRIPT_VERSION,
                "source": source,
                "sourceId": source_id,
                "meaning": "Imported history; historical execution is not resumed",
            }),
            tag: format!("import:{source}"),
            record_tag: "import-record".into(),
            strategy: source.to_owned(),
            context_source: None,
            label: source.to_owned(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Record {
    pub role: Role,
    pub at: u64,
    pub source_id: String,
    #[serde(default = "in_context_default")]
    pub in_context: bool,
    pub parts: Vec<MessagePart>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub content: Option<MessageContent>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Role {
    User,
    Assistant,
    Tool,
}

impl Role {
    const fn native(self) -> NativeRole {
        match self {
            Self::User => NativeRole::User,
            Self::Assistant => NativeRole::Assistant,
            Self::Tool => NativeRole::ToolResult,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionPlan {
    pub session: ImportedSession,
    pub refusals: Vec<Refusal>,
}

impl std::ops::Deref for SessionPlan {
    type Target = ImportedSession;

    fn deref(&self) -> &Self::Target {
        &self.session
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Refusal {
    pub record: usize,
    pub kind: RefusalKind,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RefusalKind {
    UnpairedToolResult,
    DuplicateCallId,
    UnfinishedToolCall,
    Unrepresentable,
    OversizedRecord,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ImportError {
    UnsupportedVersion { found: u32 },
    EmptyIdentity { field: &'static str },
    Refused { refusals: Vec<Refusal> },
    OversizedHistory,
    Encoding(String),
    Provenance(String),
}

pub fn preview(session: &ImportedSession) -> Result<SessionPlan, ImportError> {
    let refusals = match facts(session) {
        Ok(_) => Vec::new(),
        Err(ImportError::Refused { refusals }) => refusals,
        Err(other) => return Err(other),
    };
    Ok(SessionPlan {
        session: session.clone(),
        refusals,
    })
}

#[derive(Debug, Clone, PartialEq)]
pub struct Fact {
    pub event: AgentEvent,
    pub batch_end: u64,
}

pub fn facts(session: &ImportedSession) -> Result<Vec<Fact>, ImportError> {
    facts_at(session, unix_millis())
}

pub fn facts_at(session: &ImportedSession, now: u64) -> Result<Vec<Fact>, ImportError> {
    if session.version != TRANSCRIPT_VERSION {
        return Err(ImportError::UnsupportedVersion {
            found: session.version,
        });
    }
    for (field, value) in [
        ("source", &session.source),
        ("sourceId", &session.source_id),
    ] {
        if value.is_empty() {
            return Err(ImportError::EmptyIdentity { field });
        }
    }
    let mut refusals = Vec::new();
    let marking = session
        .provenance
        .clone()
        .unwrap_or_else(|| Provenance::for_source(&session.source, &session.source_id));
    let (domain, name) = marking
        .event
        .split_once('/')
        .filter(|(domain, name)| !domain.is_empty() && !name.is_empty())
        .ok_or_else(|| ImportError::Provenance(marking.event.clone()))?;
    let source_tag = marking.tag.clone();
    let mut events = Vec::new();
    let mut pending: BTreeMap<String, (String, usize)> = BTreeMap::new();

    let provenance =
        ExtensionEvent::new(domain, name, marking.data.clone()).map_err(ImportError::Provenance)?;
    push(
        &mut events,
        EventKind::Extension(provenance),
        now,
        vec![source_tag.clone()],
    );

    if oversized(&events[0])? {
        return Err(ImportError::OversizedHistory);
    }
    for (index, record) in session.records.iter().enumerate() {
        let first = events.len();
        let mut refuse = |record, kind| refusals.push(Refusal { record, kind });
        let same_content = match &record.content {
            None => true,
            Some(MessageContent::Parts(parts)) => *parts == record.parts,
            Some(MessageContent::Text(original)) => {
                matches!(&record.parts[..], [MessagePart::Text { text, .. }] if text == original)
            }
        };
        if !same_content {
            refuse(index, RefusalKind::Unrepresentable);
        }
        let mut tags = vec![
            source_tag.clone(),
            format!("{}:{}", marking.record_tag, record.source_id),
        ];
        if !record.in_context {
            tags.push(format!("{}:context-excluded", marking.strategy));
        }
        let at = record.at;
        let request = format!("import:{}", record.source_id);
        match record.role {
            Role::User => {
                let mut content = Vec::new();
                for part in &record.parts {
                    match part {
                        MessagePart::Text { text, .. } => {
                            content.push(ContentBlock::Text { text: text.clone() })
                        }
                        MessagePart::Image { source } => content.push(ContentBlock::Image {
                            source: source.clone(),
                        }),
                        _ => refuse(index, RefusalKind::Unrepresentable),
                    }
                }
                let id = push(
                    &mut events,
                    EventKind::InputMessage(InputMessageData {
                        user: Some(UserInput { content }),
                        mode: Some(InputMode::Append),
                        ..Default::default()
                    }),
                    at,
                    tags.clone(),
                );
                push(
                    &mut events,
                    EventKind::InputApplied(InputAppliedData {
                        ios_execution: None,
                        input_id: id.clone(),
                        mode: Some(InputMode::Append),
                    }),
                    at,
                    tags.clone(),
                );
                push(
                    &mut events,
                    EventKind::InputConsumed(InputConsumedData { input_id: id }),
                    at,
                    tags,
                );
            }
            Role::Assistant => {
                let mut called = false;
                for part in &record.parts {
                    match part {
                        MessagePart::Text { text, .. } => {
                            push(
                                &mut events,
                                EventKind::Text(TextData {
                                    turn_id: request.clone(),
                                    request_id: request.clone(),
                                    delta: text.clone(),
                                }),
                                at,
                                tags.clone(),
                            );
                        }
                        MessagePart::Thinking { thinking, .. } => {
                            push(
                                &mut events,
                                EventKind::Thinking(ThinkingData {
                                    turn_id: request.clone(),
                                    request_id: request.clone(),
                                    delta: thinking.clone(),
                                }),
                                at,
                                tags.clone(),
                            );
                        }
                        MessagePart::ToolUse {
                            id, name, input, ..
                        } => {
                            called = true;
                            match pending.entry(id.clone()) {
                                std::collections::btree_map::Entry::Vacant(entry) => {
                                    entry.insert((request.clone(), index));
                                }
                                std::collections::btree_map::Entry::Occupied(_) => {
                                    refuse(index, RefusalKind::DuplicateCallId);
                                    continue;
                                }
                            }
                            push(
                                &mut events,
                                EventKind::ToolUseStart(ToolUseStartData {
                                    turn_id: request.clone(),
                                    request_id: request.clone(),
                                    call_id: id.clone(),
                                    name: name.clone(),
                                }),
                                at,
                                tags.clone(),
                            );
                            push(
                                &mut events,
                                EventKind::ToolUse(ToolUseData {
                                    turn_id: request.clone(),
                                    request_id: request.clone(),
                                    call: NativeToolCall {
                                        id: id.clone(),
                                        name: name.clone(),
                                        input: input.clone(),
                                    },
                                }),
                                at,
                                tags.clone(),
                            );
                        }
                        MessagePart::ToolResult { .. } if record.in_context => {
                            refuse(index, RefusalKind::Unrepresentable)
                        }
                        MessagePart::Image { .. } | MessagePart::ToolResult { .. } => {}
                    }
                }
                push(
                    &mut events,
                    EventKind::ModelContent(ModelContentData {
                        turn_id: request.clone(),
                        request_id: request.clone(),
                        content: record.parts.clone(),
                        response_output: None,
                    }),
                    at,
                    tags.clone(),
                );
                push(
                    &mut events,
                    EventKind::ModelOutputEnd(ModelOutputEndData {
                        turn_id: request.clone(),
                        request_id: request,
                        outcome: ModelOutputOutcome::Completed {
                            finish_reason: if called {
                                FinishReason::ToolUse
                            } else {
                                FinishReason::EndTurn
                            },
                        },
                    }),
                    at,
                    tags,
                );
            }
            Role::Tool => {
                if record.in_context && record.parts.is_empty() {
                    refuse(index, RefusalKind::Unrepresentable);
                }
                for part in &record.parts {
                    let MessagePart::ToolResult {
                        tool_use_id,
                        content,
                        structured_content,
                        is_error,
                    } = part
                    else {
                        refuse(index, RefusalKind::Unrepresentable);
                        continue;
                    };
                    let Some((turn, call_index)) = pending.remove(tool_use_id) else {
                        refuse(index, RefusalKind::UnpairedToolResult);
                        continue;
                    };
                    match (session.records[call_index].in_context, record.in_context) {
                        (true, false) => refuse(call_index, RefusalKind::UnfinishedToolCall),
                        (false, true) => refuse(index, RefusalKind::UnpairedToolResult),
                        _ => {}
                    }
                    push(
                        &mut events,
                        EventKind::ToolResult(ToolResultData {
                            turn_id: turn.clone(),
                            request_id: turn,
                            call_event_id: None,
                            results: vec![ToolCallResult {
                                call_id: tool_use_id.clone(),
                                result: NativeToolResult {
                                    content: content.clone(),
                                    structured_content: structured_content.clone(),
                                    is_error: *is_error,
                                    blob_refs: None,
                                    background_task: None,
                                    context_messages: None,
                                    effects: None,
                                },
                            }],
                        }),
                        at,
                        tags.clone(),
                    );
                }
            }
        }
        close_batch(&mut events, first);
        for fact in &events[first..] {
            if oversized(fact)? {
                refuse(index, RefusalKind::OversizedRecord);
                break;
            }
        }
    }

    for (_, record) in pending.into_values() {
        refusals.push(Refusal {
            record,
            kind: RefusalKind::UnfinishedToolCall,
        });
    }
    if !refusals.is_empty() {
        refusals.sort_by_key(|r| (r.record, r.kind));
        refusals.dedup();
        return Err(ImportError::Refused { refusals });
    }

    let through = events.len() as u64;
    let command = through + 1;
    push(
        &mut events,
        EventKind::ContextCompact(ContextCompactData {}),
        now,
        vec![source_tag.clone()],
    );
    push(
        &mut events,
        EventKind::ContextCompactionStart(ContextCompactionStartData {
            turn_id: None,
            request_id: None,
            command: Some(command),
            through,
            trigger: CompactionTrigger::Manual,
            strategy: marking.strategy.clone(),
        }),
        now,
        vec![source_tag.clone()],
    );
    let cut = uuid::Uuid::now_v7().to_string();
    let marker = format!(
        "Imported history from {} Session {}. These messages and tool results were imported; no historical model request or tool was executed by this import.",
        marking.label, session.source_id
    );
    let mut replacement = vec![Message::text(NativeRole::User, marker)];
    replacement.extend(
        session
            .records
            .iter()
            .filter(|record| record.in_context)
            .map(|record| Message {
                role: record.role.native(),
                content: record
                    .content
                    .clone()
                    .unwrap_or_else(|| MessageContent::Parts(record.parts.clone())),
                response_output: None,
            }),
    );
    let context_source = marking.context_source.as_deref().unwrap_or(&session.source);
    let details = [
        ("source".into(), json!(context_source)),
        ("tokenEstimateUnavailable".into(), json!(true)),
    ]
    .into_iter()
    .collect();
    push_with_id(
        &mut events,
        EventKind::ContextCompaction(ContextCompactionData {
            turn_id: None,
            request_id: None,
            command: Some(command),
            start: Some(command + 1),
            through,
            outcome: ContextCompactionResult::Completed {
                retain_from: cut.clone(),
                replacement,
                strategy: marking.strategy.clone(),
                context_baseline: Vec::new(),
                replacement_parts: None,
                pinned_inputs: None,
                digest_entries: None,
                diagnostics: Box::new(CompactionDiagnosticsRecord {
                    reason: CompactionReason::Manual,
                    trigger: CompactionTrigger::Manual,
                    retain_from: Some(cut.clone()),
                    retain_limit: None,
                    estimated_input_tokens: 0.0,
                    estimated_output_tokens: None,
                    entries_replaced: session.records.len() as u64,
                    model_call_count: 0,
                    duration_ms: 0,
                    model_usage: None,
                    insufficient_space: None,
                    strategy: CompactionStrategyRecord {
                        kind: marking.strategy.clone(),
                        details,
                    },
                }),
            },
        }),
        now,
        vec![source_tag],
        Some(cut),
    );
    if oversized(events.last().expect("just appended the compaction"))? {
        return Err(ImportError::OversizedHistory);
    }
    Ok(events)
}

fn oversized(fact: &Fact) -> Result<bool, ImportError> {
    let bytes =
        serde_json::to_vec(&fact.event).map_err(|e| ImportError::Encoding(e.to_string()))?;
    Ok(bytes.len() > 8 * 1024 * 1024)
}

fn push(events: &mut Vec<Fact>, kind: EventKind, create_at: u64, tags: Vec<String>) -> String {
    push_with_id(events, kind, create_at, tags, None)
}

fn push_with_id(
    events: &mut Vec<Fact>,
    kind: EventKind,
    create_at: u64,
    tags: Vec<String>,
    id: Option<String>,
) -> String {
    let id = id.unwrap_or_else(|| uuid::Uuid::now_v7().to_string());
    let sequence = events.len() as u64 + 1;
    events.push(Fact {
        event: AgentEvent {
            id: id.clone(),
            sequence,
            create_at,
            tags: Some(tags),
            parent_call_id: None,
            kind,
        },
        batch_end: sequence,
    });
    id
}

fn close_batch(events: &mut [Fact], first: usize) {
    let Some(last) = events[first..].last().map(|fact| fact.event.sequence) else {
        return;
    };
    for fact in &mut events[first..] {
        fact.batch_end = last;
    }
}

fn unix_millis() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|elapsed| elapsed.as_millis() as u64)
        .unwrap_or(0)
}
