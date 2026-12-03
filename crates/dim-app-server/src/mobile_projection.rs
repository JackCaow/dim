//! The local mobile adapter sees display facts, without ambient runtime input,
//! native resource handles, or arbitrary event payloads.
use dim_agent_capabilities::workspace_tools::files::inline_text_read_display_fields;
use dim_agent_questions::{QuestionToolInput, QuestionToolOutput};
use dim_agent_runtime::{
    QueryComparison, QueryFilter, QueryOperand, QueryOutput, QueryPage, QuerySelect, QuerySpec,
    TimelineQuery, TimelineQueryReply, TimelineQueryScope,
};
use dim_agent_types::{
    AgentEvent, ContentBlock, EventKind, InputMessageData, JsonObject, MessagePart, ToolCall,
    ToolContent, ToolResult, TurnOutcome, markup::runtime_context,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct MobileEvent {
    pub id: String,
    pub sequence: u64,
    pub create_at: u64,
    #[serde(flatten)]
    pub fact: MobileFact,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct MobileQuestionNotice {
    session_id: String,
    branch_id: String,
    event_id: String,
    sequence: u64,
    #[serde(flatten)]
    fact: MobileQuestionFact,
}

#[derive(Debug, Serialize)]
#[serde(
    tag = "kind",
    rename_all = "snake_case",
    rename_all_fields = "camelCase"
)]
enum MobileQuestionFact {
    Requested {
        request_id: String,
        calls: Vec<ToolCall>,
    },
    Settled {
        request_id: String,
        call_event_id: String,
    },
}

impl MobileQuestionNotice {
    pub fn new(session_id: &str, branch_id: &str, event: &AgentEvent) -> Option<Self> {
        event.parent_call_id.as_ref()?;
        let fact = match &event.kind {
            EventKind::ToolCall(data) => {
                let calls: Vec<_> = data
                    .calls
                    .iter()
                    .filter(|call| portable_question(call))
                    .cloned()
                    .collect();
                if calls.is_empty() {
                    return None;
                }
                MobileQuestionFact::Requested {
                    request_id: data.request_id.clone(),
                    calls,
                }
            }
            EventKind::ToolResult(data) => MobileQuestionFact::Settled {
                request_id: data.request_id.clone(),
                call_event_id: data.call_event_id.clone()?,
            },
            _ => return None,
        };
        Some(Self {
            session_id: session_id.to_owned(),
            branch_id: branch_id.to_owned(),
            event_id: event.id.clone(),
            sequence: event.sequence,
            fact,
        })
    }
}

#[derive(Debug, Serialize)]
#[serde(
    tag = "kind",
    rename_all = "snake_case",
    rename_all_fields = "camelCase"
)]
pub enum MobileFact {
    User {
        text: Vec<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        submission_id: Option<String>,
    },
    Text {
        request_id: String,
        delta: String,
    },
    Thinking {
        request_id: String,
        delta: String,
    },
    TurnStart {
        turn_id: String,
    },
    TurnEnd {
        turn_id: String,
        outcome: &'static str,
    },
    ToolCalls {
        request_id: String,
        calls: Vec<ToolCall>,
        dispatched: bool,
    },
    ToolStart {
        request_id: String,
        call_id: String,
        call_event_id: String,
    },
    ToolCompleted {
        request_id: String,
        result: MobileToolResult,
        call_event_id: String,
    },
    ToolResults {
        request_id: String,
        results: Vec<MobileToolResult>,
        #[serde(skip_serializing_if = "Option::is_none")]
        call_event_id: Option<String>,
    },
    Incomplete,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct MobileToolResult {
    call_id: String,
    content: ToolContent,
    #[serde(skip_serializing_if = "Option::is_none")]
    structured_content: Option<JsonObject>,
    #[serde(skip_serializing_if = "Option::is_none")]
    is_error: Option<bool>,
}

impl MobileToolResult {
    fn new(call_id: &str, result: &ToolResult) -> Option<Self> {
        let content_supported = match &result.content {
            ToolContent::Text(text) => portable_tool_text(text),
            ToolContent::Blocks(blocks) => blocks.iter().all(
                |block| matches!(block, ContentBlock::Text { text } if portable_tool_text(text)),
            ),
        };
        if !content_supported
            || result
                .blob_refs
                .as_ref()
                .is_some_and(|blobs| !blobs.is_empty())
        {
            return None;
        }
        let structured_content = match result.structured_content.as_ref() {
            Some(fields) if portable_tool_fields(fields, &[]) => Some(fields.clone()),
            Some(fields)
                if result.is_error == Some(true) && portable_tool_fields(fields, &["code"]) =>
            {
                Some(fields.clone())
            }
            Some(fields)
                if QuestionToolOutput::deserialize(Value::Object(fields.clone())).is_ok_and(
                    |output| {
                        output.answers.iter().all(|answer| {
                            portable_tool_text(&answer.question_id)
                                && answer
                                    .selected
                                    .iter()
                                    .all(|label| portable_tool_text(label))
                                && answer.custom.as_deref().is_none_or(portable_tool_text)
                        })
                    },
                ) =>
            {
                Some(fields.clone())
            }
            Some(fields) => Some(inline_text_read_display_fields(fields)?),
            None => None,
        };
        Some(Self {
            call_id: call_id.to_owned(),
            content: result.content.clone(),
            structured_content,
            is_error: result.is_error,
        })
    }
}

/// A tool can expose human-visible text and portable JSON values. Local files
/// and native resource handles cannot be represented by an old mobile client.
fn portable_tool_text(text: &str) -> bool {
    !text.contains('\0') && text.split(|c: char| c.is_whitespace() || "\"'=`()[]{}<>,;|".contains(c)).all(|word| {
        let bytes = word.as_bytes();
        !word.starts_with('/')
            && !word.starts_with("\\\\")
            && !["file:", "blob:", "resource:", "img:"].into_iter().any(|scheme| {
                word.get(..scheme.len()).is_some_and(|prefix| prefix.eq_ignore_ascii_case(scheme))
            })
            && !matches!(bytes, [drive, b':', b'/' | b'\\', ..] if drive.is_ascii_alphabetic())
    })
}

// Unowned JSON is limited to scalar display values. Text-bearing fields use
// the owning tool's known shape. A string inside an arbitrary object may be
// a native handle even when it does not look like a filesystem path.
fn portable_tool_fields(object: &JsonObject, text_fields: &[&str]) -> bool {
    object.iter().all(|(key, value)| {
        let field = key.replace('_', "").to_ascii_lowercase();
        !matches!(
            field.as_str(),
            "fileid"
                | "blobid"
                | "resourceid"
                | "resourceuri"
                | "imageid"
                | "attachmentid"
                | "absolutepath"
                | "outputpath"
        ) && !key.is_empty()
            && key.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
            && match value {
                Value::String(text) => {
                    text_fields.contains(&key.as_str()) && portable_tool_text(text)
                }
                Value::Array(values) => values.iter().all(portable_tool_value),
                Value::Object(object) => portable_tool_fields(object, &[]),
                _ => true,
            }
    })
}

fn portable_tool_value(value: &Value) -> bool {
    match value {
        Value::String(_) => false,
        Value::Array(values) => values.iter().all(portable_tool_value),
        Value::Object(object) => portable_tool_fields(object, &[]),
        _ => true,
    }
}

fn portable_question(call: &ToolCall) -> bool {
    call.name == "ask_user"
        && QuestionToolInput::deserialize(Value::Object(call.input.clone())).is_ok()
}

fn portable_tool_calls(request_id: &str, calls: &[ToolCall], dispatched: bool) -> MobileFact {
    if calls.iter().all(|call| {
        if portable_question(call) {
            return true;
        }
        let fields: &[_] = match call.name.as_str() {
            "read" => &["path", "encoding"],
            "exec" => &["command", "title", "cwd"],
            "write" => &["path", "content"],
            "glob" | "grep" => &["pattern", "path", "glob"],
            "codemode" => &["code"],
            _ => &[],
        };
        portable_tool_text(&call.name) && portable_tool_fields(&call.input, fields)
    }) {
        MobileFact::ToolCalls {
            request_id: request_id.to_owned(),
            calls: calls.to_vec(),
            dispatched,
        }
    } else {
        MobileFact::Incomplete
    }
}

impl MobileEvent {
    pub async fn project<F, E>(
        event: &AgentEvent,
        read: impl FnOnce(TimelineQuery) -> F,
    ) -> Result<Option<Self>, E>
    where
        F: Future<Output = Result<TimelineQueryReply, E>>,
    {
        let EventKind::InputApplied(applied) = &event.kind else {
            return Ok(Self::new(event));
        };
        if applied.ios_execution.is_none() {
            return Ok(None);
        }
        let original = read(TimelineQuery {
            scope: TimelineQueryScope::Branch,
            from: None,
            through: Some(event.sequence.saturating_sub(1)),
            include_publishing: false,
            query: QuerySpec {
                filter: Some(QueryFilter::Compare {
                    left: QueryOperand::Field { path: "id".into() },
                    comparison: QueryComparison::Eq,
                    right: QueryOperand::Value {
                        value: applied.input_id.clone().into(),
                    },
                }),
                select: QuerySelect::Events,
                group_by: vec![],
                pick: None,
                order_by: vec![],
            },
            page: Some(QueryPage {
                limit: std::num::NonZeroU64::MIN,
                after: None,
            }),
        })
        .await?;
        let QueryOutput::Events { events } = original.result else {
            unreachable!("original submission selects events")
        };
        let Some(input) = events.first().map(|row| &row.event) else {
            return Ok(Some(Self::incomplete(event)));
        };
        let EventKind::InputMessage(data) = &input.kind else {
            return Ok(Some(Self::incomplete(event)));
        };
        Ok(Self::user(data).map(|fact| Self {
            id: input.id.clone(),
            sequence: event.sequence,
            create_at: input.create_at,
            fact,
        }))
    }

    pub fn incomplete(event: &AgentEvent) -> Self {
        Self {
            id: event.id.clone(),
            sequence: event.sequence,
            create_at: event.create_at,
            fact: MobileFact::Incomplete,
        }
    }

    pub(crate) fn user(input: &InputMessageData) -> Option<MobileFact> {
        let user = input.user.as_ref()?;
        let text = user
            .content
            .iter()
            .enumerate()
            .filter_map(|(index, content)| match content {
                ContentBlock::Text { text } if runtime_context(index, text) => None,
                ContentBlock::Text { text } => Some(Ok(text.clone())),
                _ => Some(Err(())),
            })
            .collect::<Result<Vec<_>, _>>();
        match text {
            Ok(text) if text.iter().all(String::is_empty) => None,
            Ok(text) => Some(MobileFact::User {
                text,
                submission_id: input.submission_id.clone(),
            }),
            Err(()) => Some(MobileFact::Incomplete),
        }
    }

    pub fn new(event: &AgentEvent) -> Option<Self> {
        if event.parent_call_id.is_some() {
            return None;
        }
        let fact = match &event.kind {
            EventKind::InputMessage(input) if input.ios_execution_policy.is_none() => {
                Self::user(input)?
            }
            EventKind::Text(data) => MobileFact::Text {
                request_id: data.request_id.clone(),
                delta: data.delta.clone(),
            },
            EventKind::Thinking(data) => MobileFact::Thinking {
                request_id: data.request_id.clone(),
                delta: data.delta.clone(),
            },
            EventKind::TurnStart(data) => MobileFact::TurnStart {
                turn_id: data.turn_id.clone(),
            },
            EventKind::TurnEnd(data) => MobileFact::TurnEnd {
                turn_id: data.turn_id.clone(),
                outcome: match data.outcome {
                    TurnOutcome::Completed { .. } => "completed",
                    TurnOutcome::Failed { .. } => "failed",
                    TurnOutcome::Cancelled { .. } => "cancelled",
                },
            },
            EventKind::ToolUse(data) => {
                portable_tool_calls(&data.request_id, std::slice::from_ref(&data.call), false)
            }
            EventKind::ToolCall(data) => portable_tool_calls(&data.request_id, &data.calls, true),
            EventKind::ToolStart(data) => MobileFact::ToolStart {
                request_id: data.request_id.clone(),
                call_id: data.call_id.clone(),
                call_event_id: data.call_event_id.clone(),
            },
            EventKind::ToolCompleted(data) => {
                match MobileToolResult::new(&data.call_id, &data.result) {
                    Some(result) => MobileFact::ToolCompleted {
                        request_id: data.request_id.clone(),
                        result,
                        call_event_id: data.call_event_id.clone(),
                    },
                    None => MobileFact::Incomplete,
                }
            }
            EventKind::ToolResult(data) => match data
                .results
                .iter()
                .map(|call| MobileToolResult::new(&call.call_id, &call.result))
                .collect::<Option<Vec<_>>>()
            {
                Some(results) => MobileFact::ToolResults {
                    request_id: data.request_id.clone(),
                    results,
                    call_event_id: data.call_event_id.clone(),
                },
                None => MobileFact::Incomplete,
            },
            EventKind::ModelContent(data) => {
                // Output::content commits only after checking the terminal copy
                // against the already committed text, thinking and tool calls.
                if data.content.iter().all(|part| {
                    matches!(
                        part,
                        MessagePart::Text { .. }
                            | MessagePart::Thinking { .. }
                            | MessagePart::ToolUse { .. }
                    )
                }) {
                    return None;
                }
                MobileFact::Incomplete
            }

            _ => return None,
        };
        Some(Self {
            id: event.id.clone(),
            sequence: event.sequence,
            create_at: event.create_at,
            fact,
        })
    }
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct MobileNotice {
    pub session_id: String,
    pub branch_id: String,
    pub event: MobileEvent,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct MobileHistory {
    #[serde(flatten)]
    pub page: crate::tree_protocol::DisplayResult,
    pub history_source: HistorySource,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub execution: Option<Execution>,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Execution {
    Idle,
    Running,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum HistorySource {
    LiveOwner,
    Persisted,
}

#[cfg(test)]
mod tests {
    use super::*;
    use dim_agent_types::{ToolCallResult, ToolResultData};
    use serde_json::json;

    #[test]
    fn portable_tool_result_excludes_native_payloads() {
        let event_with = |structured, text: &str| AgentEvent {
            id: "result".into(),
            sequence: 30,
            create_at: 10,
            tags: None,
            parent_call_id: None,
            kind: EventKind::ToolResult(ToolResultData {
                turn_id: "turn".into(),
                request_id: "request".into(),
                call_event_id: Some("batch".into()),
                results: vec![ToolCallResult {
                    call_id: "call".into(),
                    result: ToolResult {
                        content: ToolContent::Text(text.into()),
                        structured_content: Some(structured),
                        is_error: Some(false),
                        blob_refs: None,
                        background_task: None,
                        context_messages: None,
                        effects: None,
                    },
                }],
            }),
        };
        let fields = |value: serde_json::Value| value.as_object().unwrap().clone();
        let safe = MobileEvent::new(&event_with(fields(json!({ "count": 4 })), "done")).unwrap();
        let wire = serde_json::to_value(safe).unwrap();
        assert_eq!(wire["kind"], "tool_results");
        assert_eq!(wire["callEventId"], "batch");
        assert_eq!(wire["results"][0]["structuredContent"]["count"], 4);
        assert_eq!(wire["results"][0]["content"], "done");
        let read = event_with(
            fields(json!({
                "path":"/private/native/path", "kind":"text", "size":27,
                "revision": "f".repeat(64), "encoding":{"kind":"utf8"},
                "encodingSource":"utf8-policy", "bom":"none", "eol":"none"
            })),
            "1\tdim2446-fixture-tool-output",
        );
        let wire = serde_json::to_value(MobileEvent::new(&read).unwrap()).unwrap();
        assert_eq!(
            wire["results"][0]["content"],
            "1\tdim2446-fixture-tool-output"
        );
        assert_eq!(
            wire["results"][0]["structuredContent"],
            json!({"kind":"text","size":27})
        );
        assert!(!wire.to_string().contains("/private/native/path"));
        for native in [
            event_with(
                fields(json!({ "nested": [{ "path": "/private/native" }] })),
                "done",
            ),
            event_with(fields(json!({ "fileId": "native-file" })), "done"),
            event_with(
                fields(json!({ "unfamiliar": { "handle": "opaque" } })),
                "done",
            ),
            event_with(fields(json!({ "nested": { "resource_id": 123 } })), "done"),
            event_with(fields(json!({})), r"Generated (`C:\private\native`)"),
            event_with(fields(json!({})), "Generated file:///private/native"),
        ] {
            let wire = serde_json::to_string(&MobileEvent::new(&native).unwrap()).unwrap();
            assert!(wire.contains("incomplete"));
            assert!(!wire.contains("private"));
            assert!(!wire.contains("fileId"));
        }
    }
}
