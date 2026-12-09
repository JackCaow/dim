use super::*;
use dim_agent_runtime::{
    QueryComparison, QueryFilter, QueryOperand, QueryOutput, QueryPage, QueryPick, QuerySelect,
    QuerySpec, QueryValue, TimelineQuery, TimelineQueryScope,
};
use serde::de::DeserializeOwned;
use serde_json::{Value, json};
use std::num::NonZeroU64;

fn field(path: &str, values: Vec<Value>) -> QueryFilter {
    QueryFilter::In {
        value: QueryOperand::Field { path: path.into() },
        values,
    }
}

fn query(through: u64, kinds: &[&str], fields: &[&str]) -> TimelineQuery {
    TimelineQuery {
        scope: TimelineQueryScope::Branch,
        from: None,
        through: Some(through),
        include_publishing: false,
        query: QuerySpec {
            filter: Some(field(
                "kind",
                kinds.iter().map(|kind| json!(kind)).collect(),
            )),
            select: QuerySelect::Fields {
                fields: fields.iter().map(|field| (*field).into()).collect(),
            },
            group_by: Vec::new(),
            pick: None,
            order_by: Vec::new(),
        },
        page: Some(QueryPage {
            limit: NonZeroU64::new(128).unwrap(),
            after: None,
        }),
    }
}

fn decode<T: DeserializeOwned>(value: QueryValue) -> Result<T> {
    let QueryValue::Value { value } = value else {
        return Err(AgentError::fault(
            "InputQueue",
            "missing queue control field",
        ));
    };
    serde_json::from_value(value)
        .map_err(|error| AgentError::fault("InputQueue", error.to_string()))
}

impl InputQueue {
    pub(super) fn write(
        self: &Arc<Self>,
        decisions: Vec<Decision>,
        through: u64,
    ) -> Result<(u64, WithdrawalAnswer)> {
        if decisions.is_empty() {
            return Ok((through, (Withdrawal::NotHeld, None)));
        }
        let mut deleted = None;
        let mut replacement = None;
        let mut authorization = None;
        let mut drafts = Vec::new();
        for decision in decisions {
            match decision {
                Decision::Apply(data) => {
                    drafts.push(EventKind::InputApplied(data).into());
                }
                Decision::Delete(input_id, steer) => {
                    if let Some(input) = steer {
                        replacement = Some(drafts.len());
                        drafts.push(EventKind::InputMessage(input).into());
                    }
                    deleted = Some(drafts.len());
                    drafts.push(
                        EventKind::InputDeleted(InputDeletedData {
                            input_id,
                            reason: None,
                        })
                        .into(),
                    );
                }
                Decision::Authorize(id, policy, cancel) => {
                    authorization = Some((id, policy, cancel));
                }
                Decision::RejectExecution(input_id, reason) => {
                    drafts.push(
                        EventKind::InputDeleted(InputDeletedData {
                            input_id,
                            reason: Some(reason),
                        })
                        .into(),
                    );
                }
            }
        }
        let events = if drafts.is_empty() {
            Vec::new()
        } else {
            self.timeline.append_batch_registered(drafts, |_| Ok(()))?
        };
        if let Some((id, policy, cancel)) = authorization {
            self.authorize(id, policy, cancel);
        }
        Ok((
            events.last().map_or(through, |event| event.sequence),
            (
                deleted.map_or(Withdrawal::NotHeld, |index| Withdrawal::Deleted {
                    sequence: events[index].sequence,
                }),
                replacement.map(|index| events[index].clone()),
            ),
        ))
    }

    pub(super) async fn restore_candidate(
        &self,
        command: &str,
        sequence: u64,
        candidate: &mut InputMessageData,
    ) -> Result<()> {
        if sequence <= 1 {
            return Ok(());
        }
        let previous = sequence - 1;
        if self.timeline.batch_end_at(previous).await? == previous {
            return Ok(());
        }
        let mut request = query(previous, &["attachments/steer-candidate"], &["data"]);
        request.from = Some(TimelinePosition {
            branch_id: self.timeline.branch_id(),
            sequence: previous,
        });
        if let Some(row) = self.last(request).await? {
            let [value] = <[_; 1]>::try_from(row).expect("candidate reference payload");
            let fact: SteerCandidateAttachments = decode(value)?;
            if fact.withdraw_id == command {
                candidate
                    .restore_attachment_refs(fact.attachments)
                    .map_err(|reason| AgentError::fault("InputQueue", reason))?;
            }
        }
        Ok(())
    }

    pub(super) async fn load_original(&self, id: &str, sequence: u64) -> Result<InputMessageData> {
        let reply = self
            .timeline
            .query(TimelineQuery {
                scope: TimelineQueryScope::Branch,
                from: Some(TimelinePosition {
                    branch_id: self.timeline.branch_id(),
                    sequence: sequence.saturating_sub(1).max(1),
                }),
                through: Some(sequence),
                include_publishing: true,
                query: QuerySpec {
                    filter: None,
                    select: QuerySelect::Events,
                    group_by: Vec::new(),
                    pick: None,
                    order_by: vec![dim_agent_runtime::QueryOrder {
                        key: dim_agent_runtime::QueryOrderKey::Position,
                        direction: dim_agent_runtime::TimelineQueryDirection::Descending,
                    }],
                },
                page: Some(QueryPage {
                    limit: NonZeroU64::new(2).unwrap(),
                    after: None,
                }),
            })
            .await?;
        let QueryOutput::Events { events } = reply.result else {
            unreachable!("original input selection")
        };
        let input = events
            .first()
            .map(|row| row.event.as_ref())
            .filter(|event| event.id == id && event.sequence == sequence)
            .ok_or_else(|| {
                AgentError::fault(
                    "InputQueue",
                    format!("held input {id} missing at sequence {sequence}"),
                )
            })?;
        let EventKind::InputMessage(data) = &input.kind else {
            return Err(AgentError::fault(
                "InputQueue",
                format!("held input {id} at sequence {sequence} is not an input message"),
            ));
        };
        let mut data = data.clone();
        if let Some(refs) =
            ReferencedAttachments::preceding(input, events.get(1).map(|row| row.event.as_ref()))
                .map_err(|error| AgentError::Storage(error.to_string()))?
        {
            data.restore_attachment_refs(refs.attachments)
                .map_err(|error| AgentError::fault("InputQueue", error))?;
        }
        Ok(data)
    }

    async fn last(&self, mut request: TimelineQuery) -> Result<Option<Vec<QueryValue>>> {
        request.query.pick = Some(QueryPick::Last);
        request.page.as_mut().unwrap().limit = NonZeroU64::MIN;
        let QueryOutput::Rows { mut rows } = self.timeline.query(request).await?.result else {
            unreachable!("queue control fields")
        };
        Ok(rows.pop().map(|row| row.values))
    }

    async fn await_publication(&self, through: u64) -> Result<()> {
        tokio::select! {
            result = self.timeline.published(through) => result.map_err(AgentError::from)?,
            _ = self.lifecycle.cancelled() => return Err(AgentError::Closed("InputQueue".into())),
        }
        Ok(())
    }

    pub(super) async fn rebuild(self: &Arc<Self>, context: &rutis::Ctx) -> Result<u64> {
        let through = self.timeline.committed();
        self.await_publication(through).await?;
        let mut state = QueueState::default();
        let mut boundary = 0;
        for kind in ["turn/start", "turn/end"] {
            if let Some(row) = self
                .last(query(
                    through,
                    &[kind],
                    &["position.sequence", "data.turn_id"],
                ))
                .await?
            {
                let [sequence, turn] = <[_; 2]>::try_from(row).expect("turn control fields");
                let sequence: u64 = decode(sequence)?;
                if sequence > boundary {
                    boundary = sequence;
                    state.turn = if kind == "turn/start" {
                        TurnSlot::Open(decode(turn)?)
                    } else {
                        TurnSlot::Idle
                    };
                }
            }
        }
        let mut entries = Vec::new();
        let mut decisions = Vec::new();
        let mut latest_driver = 0;
        for handover in [false, true] {
            let mut request = query(
                through,
                &["input/message"],
                &[
                    "id",
                    "position.sequence",
                    "data.mode",
                    "data.handover.turn_id",
                    "data.ios_execution_policy",
                ],
            );
            let present = QueryFilter::Present {
                value: QueryOperand::Field {
                    path: "data.handover".into(),
                },
            };
            request.query.filter = Some(QueryFilter::And {
                conditions: vec![
                    request.query.filter.take().unwrap(),
                    if handover {
                        present
                    } else {
                        QueryFilter::Not {
                            condition: Box::new(present),
                        }
                    },
                    QueryFilter::Not {
                        condition: Box::new(QueryFilter::Exists {
                            condition: Box::new(QueryFilter::And {
                                conditions: vec![
                                    field(
                                        "kind",
                                        vec![json!("input/consumed"), json!("input/deleted")],
                                    ),
                                    QueryFilter::Compare {
                                        left: QueryOperand::Field {
                                            path: "data.input_id".into(),
                                        },
                                        comparison: QueryComparison::Eq,
                                        right: QueryOperand::Outer { path: "id".into() },
                                    },
                                ],
                            }),
                        }),
                    },
                ],
            });
            loop {
                let reply = self.timeline.query(request.clone()).await?;
                dim_agent_runtime::opening_advanced(context);
                let QueryOutput::Rows { rows } = reply.result else {
                    unreachable!("current queue members")
                };
                let ids = rows
                    .iter()
                    .map(|row| match &row.values[0] {
                        QueryValue::Value { value } => Ok(value.clone()),
                        _ => Err(AgentError::fault(
                            "InputQueue",
                            "missing current input identity",
                        )),
                    })
                    .collect::<Result<Vec<_>>>()?;
                let mut applied = std::collections::HashMap::new();
                let mut withdrawn = std::collections::HashMap::new();
                if !ids.is_empty() {
                    let mut controls = query(
                        through,
                        if handover {
                            &["input/withdraw"]
                        } else {
                            &["input/applied", "input/withdraw"]
                        },
                        &[
                            "kind",
                            "data.input_id",
                            "position.sequence",
                            "data.mode",
                            "id",
                        ],
                    );
                    controls.query.filter = Some(QueryFilter::And {
                        conditions: vec![
                            controls.query.filter.take().expect("input controls"),
                            field("data.input_id", ids),
                        ],
                    });
                    controls.query.group_by = vec!["kind".into(), "data.input_id".into()];
                    controls.query.pick = Some(QueryPick::First);
                    controls.page.as_mut().expect("control page").limit =
                        NonZeroU64::new(256).unwrap();
                    let controls = self.timeline.query(controls).await?;
                    if controls.next.is_some() {
                        return Err(AgentError::fault(
                            "InputQueue",
                            "too many grouped input controls",
                        ));
                    }
                    let QueryOutput::Rows { rows } = controls.result else {
                        unreachable!("input control fields")
                    };
                    for row in rows {
                        let [kind, id, at, mode, command] =
                            <[_; 5]>::try_from(row.values).expect("input control fields");
                        let id: String = decode(id)?;
                        let at: u64 = decode(at)?;
                        match decode::<String>(kind)?.as_str() {
                            "input/applied" => {
                                applied.insert(id, (at, mode));
                            }
                            "input/withdraw" => {
                                withdrawn.insert(id, (at, decode::<String>(command)?));
                            }
                            _ => unreachable!("selected input controls"),
                        }
                    }
                }
                let mut user_inputs = std::collections::HashSet::new();
                if !handover {
                    let missing: Vec<_> = rows
                        .iter()
                        .filter_map(|row| {
                            let QueryValue::Value { value } = &row.values[0] else {
                                unreachable!("current input identity")
                            };
                            let id = value.as_str().expect("current input id");
                            (row.values[2] == QueryValue::Missing
                                && !applied.contains_key(id)
                                && !withdrawn.contains_key(id))
                            .then(|| value.clone())
                        })
                        .collect();
                    if !missing.is_empty() {
                        let mut user = query(through, &["input/message"], &["id"]);
                        user.query.filter = Some(QueryFilter::And {
                            conditions: vec![
                                field("id", missing),
                                QueryFilter::Present {
                                    value: QueryOperand::Field {
                                        path: "data.user".into(),
                                    },
                                },
                            ],
                        });
                        let QueryOutput::Rows { rows } = self.timeline.query(user).await?.result
                        else {
                            unreachable!("user identities")
                        };
                        for row in rows {
                            user_inputs.insert(decode::<String>(
                                row.values.into_iter().next().expect("input id"),
                            )?);
                        }
                    }
                }
                for row in rows {
                    let [id, sequence, mode, target, ios_policy] =
                        <[_; 5]>::try_from(row.values).expect("input control fields");
                    let id: String = decode(id)?;
                    let sequence: u64 = decode(sequence)?;
                    let ios_policy = match ios_policy {
                        QueryValue::Missing => None,
                        value => Some(decode(value)?),
                    };
                    let withdraw = withdrawn.remove(&id);
                    let mut steer = None;
                    if !applied.contains_key(&id)
                        && let Some((at, command)) = &withdraw
                    {
                        let mut candidate = query(through, &["input/withdraw"], &["data.steer"]);
                        candidate.query.filter = Some(field("id", vec![json!(command)]));
                        let [value] = <[_; 1]>::try_from(
                            self.last(candidate)
                                .await?
                                .expect("the selected withdrawal"),
                        )
                        .expect("withdrawal candidate field");
                        if value != QueryValue::Missing {
                            let mut input = decode::<InputMessageData>(value)?;
                            self.restore_candidate(command, *at, &mut input).await?;
                            steer = Some(input);
                        }
                    }
                    if handover {
                        let turn_id: String = decode(target)?;
                        if withdraw.is_some() || !state.turn.is_open_id(&turn_id) {
                            decisions.push((
                                withdraw.as_ref().map_or(boundary, |(at, _)| *at),
                                Decision::Delete(id, steer),
                            ));
                        } else {
                            entries.push((
                                sequence,
                                Entry {
                                    id,
                                    sequence,
                                    kind: EntryKind::Handover { turn_id },
                                },
                            ));
                        }
                        continue;
                    }
                    let (released, applied_at, mode) = if let Some((at, mode)) = applied.remove(&id)
                    {
                        if let Some((withdraw, _)) = &withdraw
                            && *withdraw < at
                        {
                            return Err(AgentError::fault(
                                "InputQueue",
                                "an input was applied after its withdrawal",
                            ));
                        }
                        (
                            true,
                            at,
                            if mode == QueryValue::Missing {
                                QueryValue::Value {
                                    value: json!(InputMode::default()),
                                }
                            } else {
                                mode
                            },
                        )
                    } else if let Some((at, _)) = withdraw {
                        decisions.push((at, Decision::Delete(id, steer)));
                        continue;
                    } else {
                        (false, 0, mode)
                    };
                    let mode = match mode {
                        QueryValue::Missing => {
                            if user_inputs.contains(&id) {
                                InputMode::Queue
                            } else {
                                InputMode::Append
                            }
                        }
                        value => decode(value)?,
                    };
                    if released && mode != InputMode::Append {
                        latest_driver = latest_driver.max(applied_at);
                    }
                    state.queued += 1;
                    entries.push((
                        sequence,
                        Entry {
                            id,
                            sequence,
                            kind: EntryKind::Input {
                                mode,
                                released,
                                ios_policy,
                            },
                        },
                    ));
                }
                let Some(next) = reply.next else { break };
                request.page.as_mut().unwrap().after = Some(next);
            }
        }
        if state.turn.is_idle() && latest_driver > boundary {
            let interrupted = match self
                .last(query(through, &["stop/interrupt"], &["position.sequence"]))
                .await?
            {
                Some(row) => {
                    let [at] = <[_; 1]>::try_from(row).expect("interrupt position");
                    decode(at)?
                }
                None => 0,
            };
            if latest_driver > interrupted {
                state.turn = TurnSlot::Starting;
            }
        }
        entries.sort_by_key(|(sequence, _)| *sequence);
        state.entries = entries.into_iter().map(|(_, entry)| entry).collect();
        let mut held = false;
        let release: Vec<_> = state
            .entries
            .iter()
            .filter_map(|entry| {
                let EntryKind::Input {
                    mode,
                    released: false,
                    ..
                } = entry.kind
                else {
                    return None;
                };
                if mode == InputMode::Queue {
                    if !state.turn.is_idle() || held {
                        return None;
                    }
                    held = true;
                }
                Some(entry.id.clone())
            })
            .collect();
        decisions.sort_by_key(|(at, _)| *at);
        let mut published = through;
        for (_, decision) in decisions {
            (published, _) = self.write(vec![decision], published)?;
        }
        let releases = release
            .into_iter()
            .flat_map(|id| state.release(&id))
            .collect();
        let published = {
            let mut current = self.state.lock().unwrap();
            *current = state;
            let (published, _) = self.write(releases, published)?;
            self.publish(published, current.queued);
            published
        };
        self.await_publication(published).await?;
        Ok(through)
    }
}
