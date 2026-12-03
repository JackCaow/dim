use crate::mobile_projection::{MobileEvent, MobileFact};
use crate::protocol::ForkAnchor;
use dim_agent_capabilities::workspace_tools::background::unposted_filter;
use dim_agent_runtime::{
    AgentError, QueryComparison, QueryFilter, QueryOperand, QueryOutput, QueryPage, QueryPick,
    QuerySelect, QuerySpec, Result, TimelineQuery, TimelineQueryScope,
};
use dim_agent_types::{AgentEvent, EventKind};
use std::{num::NonZeroU64, sync::Arc};

pub(super) async fn validate_cut(line: &dim_agent_runtime::Line, at: u64) -> Result<()> {
    dim_agent_capabilities::history::validate_context_boundary_at(line.timeline(), at)
        .await?
        .map_err(AgentError::InvalidInput)?;
    validate_rest_point(line, at).await
}

const ASSISTANT_ROW: &[&str] = &[
    "step/text",
    "step/thinking",
    "step/tool-use",
    "step/tool-call",
];

fn field(path: &str, comparison: QueryComparison, value: serde_json::Value) -> QueryFilter {
    QueryFilter::Compare {
        left: QueryOperand::Field { path: path.into() },
        comparison,
        right: QueryOperand::Value { value },
    }
}

fn root_fact(condition: QueryFilter) -> QueryFilter {
    QueryFilter::And {
        conditions: vec![
            QueryFilter::Not {
                condition: Box::new(QueryFilter::Present {
                    value: QueryOperand::Field {
                        path: "parent_call_id".into(),
                    },
                }),
            },
            condition,
        ],
    }
}

fn unavailable() -> AgentError {
    AgentError::InvalidInput("the selected message has no exact fork position".into())
}

fn visible_rows() -> QueryFilter {
    let with = |kind, property: &str| QueryFilter::And {
        conditions: vec![
            in_field("kind", &[kind]),
            QueryFilter::Present {
                value: QueryOperand::Field {
                    path: property.into(),
                },
            },
        ],
    };
    QueryFilter::Or {
        conditions: vec![
            with("input/message", "data.user"),
            with("input/applied", "data.ios_execution"),
            in_field("kind", ASSISTANT_ROW),
            in_field("kind", &["step/tool-result"]),
        ],
    }
}

pub(super) async fn message_cut(
    line: &dim_agent_runtime::Line,
    through: u64,
    anchor: &ForkAnchor,
) -> Result<u64> {
    let (kind, path, id) = match anchor {
        ForkAnchor::User { id } => (&["input/message"][..], "id", id),
        ForkAnchor::Assistant { id } => (ASSISTANT_ROW, "data.request_id", id),
        ForkAnchor::Result { id } => (&["step/tool-result"][..], "id", id),
    };
    if id.is_empty() {
        return Err(unavailable());
    }
    let row_filter = root_fact(QueryFilter::And {
        conditions: vec![
            in_field("kind", kind),
            field(path, QueryComparison::Eq, id.clone().into()),
        ],
    });
    let first = read_one(
        line,
        TimelineQueryScope::Branch,
        through,
        row_filter.clone(),
        QueryPick::First,
    )
    .await?
    .ok_or_else(unavailable)?;
    if let EventKind::InputMessage(input) = &first.kind {
        if !matches!(MobileEvent::user(input), Some(MobileFact::User { .. })) {
            return Err(unavailable());
        }
        if input.ios_execution_policy.is_some() {
            let posted = root_fact(QueryFilter::And {
                conditions: vec![
                    in_field("kind", &["input/applied"]),
                    field("data.input_id", QueryComparison::Eq, id.clone().into()),
                    QueryFilter::Present {
                        value: QueryOperand::Field {
                            path: "data.ios_execution".into(),
                        },
                    },
                ],
            });
            let applied = read_one(
                line,
                TimelineQueryScope::Branch,
                through,
                posted,
                QueryPick::First,
            )
            .await?
            .ok_or_else(unavailable)?;
            let between = root_fact(QueryFilter::And {
                conditions: vec![
                    field(
                        "position.sequence",
                        QueryComparison::Gt,
                        first.sequence.into(),
                    ),
                    visible_rows(),
                ],
            });
            if applied.sequence <= first.sequence
                || read_one(
                    line,
                    TimelineQueryScope::Branch,
                    applied.sequence - 1,
                    between,
                    QueryPick::First,
                )
                .await?
                .is_some()
            {
                return Err(unavailable());
            }
        }
        return first.sequence.checked_sub(1).ok_or_else(unavailable);
    }
    let last = if matches!(anchor, ForkAnchor::Assistant { .. }) {
        read_one(
            line,
            TimelineQueryScope::Branch,
            through,
            row_filter.clone(),
            QueryPick::Last,
        )
        .await?
        .ok_or_else(unavailable)?
    } else {
        first.clone()
    };
    if [&first, &last].into_iter().any(|event| {
        MobileEvent::new(event).is_none_or(|view| matches!(view.fact, MobileFact::Incomplete))
    }) {
        return Err(unavailable());
    }
    let turn_id = match &last.kind {
        EventKind::Text(data) | EventKind::Thinking(data) => &data.turn_id,
        EventKind::ToolUse(data) => &data.turn_id,
        EventKind::ToolCall(data) => &data.turn_id,
        EventKind::ToolResult(data) => &data.turn_id,
        _ => return Err(unavailable()),
    };
    let turn_end = root_fact(QueryFilter::And {
        conditions: vec![
            in_field("kind", &["turn/end"]),
            field("data.turn_id", QueryComparison::Eq, turn_id.clone().into()),
            field(
                "position.sequence",
                QueryComparison::Gt,
                last.sequence.into(),
            ),
        ],
    });
    let end = read_one(
        line,
        TimelineQueryScope::Branch,
        through,
        turn_end,
        QueryPick::First,
    )
    .await?;
    let at = line
        .timeline()
        .batch_end_at(end.map_or(last.sequence, |event| event.sequence))
        .await?;
    if at > through {
        return Err(unavailable());
    }
    let other_rows = root_fact(QueryFilter::And {
        conditions: vec![
            field(
                "position.sequence",
                QueryComparison::Gt,
                first.sequence.into(),
            ),
            QueryFilter::Not {
                condition: Box::new(row_filter),
            },
            visible_rows(),
        ],
    });
    if read_one(
        line,
        TimelineQueryScope::Branch,
        at,
        other_rows,
        QueryPick::First,
    )
    .await?
    .is_some()
    {
        return Err(unavailable());
    }
    Ok(at)
}

pub(super) async fn validate_rest_point(line: &dim_agent_runtime::Line, at: u64) -> Result<()> {
    if read_one(
        line,
        TimelineQueryScope::Branch,
        at,
        in_field("kind", &["turn/start", "turn/end"]),
        QueryPick::Last,
    )
    .await?
    .is_some_and(|event| matches!(event.kind, EventKind::TurnStart(_)))
    {
        return reject("a turn is open");
    }
    let interrupted_at = read_one(
        line,
        TimelineQueryScope::Branch,
        at,
        in_field("kind", &["stop/interrupt"]),
        QueryPick::Last,
    )
    .await?
    .map_or(0, |event| event.sequence);
    let pending = QueryFilter::Or {
        conditions: [false, true]
            .into_iter()
            .map(|handover| {
                let present = QueryFilter::Present {
                    value: QueryOperand::Field {
                        path: "data.handover".into(),
                    },
                };
                QueryFilter::And {
                    conditions: vec![
                        in_field("kind", &["input/message"]),
                        if handover {
                            present
                        } else {
                            QueryFilter::Not {
                                condition: Box::new(present),
                            }
                        },
                        QueryFilter::Not {
                            condition: Box::new(QueryFilter::Exists {
                                condition: Box::new(input_relation(&[
                                    "input/consumed",
                                    "input/deleted",
                                ])),
                            }),
                        },
                        QueryFilter::Or {
                            conditions: vec![
                                in_field("data.mode", &["queue", "steer"]),
                                QueryFilter::And {
                                    conditions: vec![
                                        QueryFilter::Not {
                                            condition: Box::new(QueryFilter::Present {
                                                value: QueryOperand::Field {
                                                    path: "data.mode".into(),
                                                },
                                            }),
                                        },
                                        QueryFilter::Present {
                                            value: QueryOperand::Field {
                                                path: "data.user".into(),
                                            },
                                        },
                                        QueryFilter::Not {
                                            condition: Box::new(QueryFilter::In {
                                                value: QueryOperand::Field {
                                                    path: "data.user".into(),
                                                },
                                                values: vec![serde_json::Value::Null],
                                            }),
                                        },
                                    ],
                                },
                            ],
                        },
                        QueryFilter::Or {
                            conditions: vec![
                                QueryFilter::Not {
                                    condition: Box::new(QueryFilter::Exists {
                                        condition: Box::new(input_relation(&["input/applied"])),
                                    }),
                                },
                                QueryFilter::Exists {
                                    condition: Box::new(QueryFilter::And {
                                        conditions: vec![
                                            input_relation(&["input/applied"]),
                                            QueryFilter::Compare {
                                                left: QueryOperand::Field {
                                                    path: "position.sequence".into(),
                                                },
                                                comparison: QueryComparison::Gt,
                                                right: QueryOperand::Value {
                                                    value: interrupted_at.into(),
                                                },
                                            },
                                        ],
                                    }),
                                },
                            ],
                        },
                    ],
                }
            })
            .collect(),
    };
    if read_one(
        line,
        TimelineQueryScope::Branch,
        at,
        pending,
        QueryPick::First,
    )
    .await?
    .is_some()
    {
        return reject("an input is waiting to be consumed");
    }
    let running = QueryFilter::And {
        conditions: vec![
            in_field("kind", &["exec/started"]),
            QueryFilter::Not {
                condition: Box::new(QueryFilter::Exists {
                    condition: Box::new(QueryFilter::And {
                        conditions: vec![
                            in_field("kind", &["exec/ended"]),
                            QueryFilter::Compare {
                                left: QueryOperand::Field {
                                    path: "data.task_id".into(),
                                },
                                comparison: QueryComparison::Eq,
                                right: QueryOperand::Outer {
                                    path: "data.task_id".into(),
                                },
                            },
                        ],
                    }),
                }),
            },
        ],
    };
    if read_one(
        line,
        TimelineQueryScope::Branch,
        at,
        running,
        QueryPick::First,
    )
    .await?
    .is_some()
    {
        return reject("a background task is running");
    }
    if read_one(
        line,
        TimelineQueryScope::Branch,
        at,
        unposted_filter(),
        QueryPick::First,
    )
    .await?
    .is_some()
    {
        return reject("a background task has not woken the branch");
    }
    Ok(())
}

fn reject(cause: &str) -> Result<()> {
    Err(AgentError::InvalidInput(format!(
        "the fork position is not a rest point: {cause}"
    )))
}

/// The one-event query both a fork's rest-point check and an attach's
/// configuration check read: the named line's facts at a fixed cursor, with
/// nothing still being published.
pub(super) fn one_event(
    scope: TimelineQueryScope,
    through: u64,
    filter: QueryFilter,
    pick: QueryPick,
) -> TimelineQuery {
    TimelineQuery {
        scope,
        from: None,
        through: Some(through),
        include_publishing: false,
        query: QuerySpec {
            filter: Some(filter),
            select: QuerySelect::Events,
            group_by: vec![],
            pick: Some(pick),
            order_by: vec![],
        },
        page: Some(QueryPage {
            limit: NonZeroU64::MIN,
            after: None,
        }),
    }
}

pub(super) fn in_field(path: &str, values: &[&str]) -> QueryFilter {
    QueryFilter::In {
        value: QueryOperand::Field { path: path.into() },
        values: values.iter().map(|value| (*value).into()).collect(),
    }
}

fn input_relation(kinds: &[&str]) -> QueryFilter {
    QueryFilter::And {
        conditions: vec![
            in_field("kind", kinds),
            QueryFilter::Compare {
                left: QueryOperand::Field {
                    path: "data.input_id".into(),
                },
                comparison: QueryComparison::Eq,
                right: QueryOperand::Outer { path: "id".into() },
            },
        ],
    }
}

pub(super) async fn read_one(
    line: &dim_agent_runtime::Line,
    scope: TimelineQueryScope,
    at: u64,
    filter: QueryFilter,
    pick: QueryPick,
) -> Result<Option<Arc<AgentEvent>>> {
    let reply = line.query(one_event(scope, at, filter, pick)).await?;
    let QueryOutput::Events { events } = reply.result else {
        unreachable!("event selection returns events")
    };
    Ok(events.into_iter().next().map(|row| row.event))
}
