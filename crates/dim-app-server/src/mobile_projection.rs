//! The local mobile adapter sees display facts, without ambient runtime input,
//! native resource handles, or arbitrary event payloads.
use dim_agent_types::{AgentEvent, ContentBlock, EventKind, TurnOutcome, markup::runtime_context};
use serde::Serialize;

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
    Incomplete,
}

impl MobileEvent {
    pub fn new(event: &AgentEvent) -> Option<Self> {
        if event.parent_call_id.is_some() {
            return None;
        }
        let fact = match &event.kind {
            EventKind::InputMessage(input) => {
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
                    Ok(text) if text.iter().all(String::is_empty) => return None,
                    Ok(text) => MobileFact::User {
                        text,
                        submission_id: input.submission_id.clone(),
                    },
                    Err(()) => MobileFact::Incomplete,
                }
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
            EventKind::ToolUse(_)
            | EventKind::ToolCall(_)
            | EventKind::ToolStart(_)
            | EventKind::ToolCompleted(_)
            | EventKind::ToolResult(_)
            | EventKind::ModelContent(_) => MobileFact::Incomplete,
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
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum HistorySource {
    LiveOwner,
    Persisted,
}
