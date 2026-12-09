use super::*;
use crate::mcp_identity::ToolIdentities;
use crate::session_tree::ended_head;
use crate::tree_protocol as wire;
use dim_agent_capabilities::host::{SessionFileErrorCode, SessionFiles};
use dim_agent_capabilities::images::RequestImageBudget;
use dim_agent_capabilities::input_queue::{
    CheckInterrupted, SubmitCheckRequest, SubmitChecks, SubmitDecision, SubmitEntry, append_blocks,
};
use dim_agent_capabilities::prompt::Prompt;
use dim_agent_capabilities::timeline_tree::TimelineTree;
use dim_agent_runtime::{
    AgentError, BranchOptions, InputCommit, QueryComparison, QueryFilter, QueryOperand, QueryOrder,
    QueryOrderKey, QueryOutput, QueryPage, QueryPick, QueryRow, QuerySelect, QuerySpec, QueryValue,
    TimelineQuery, TimelineQueryDirection, TimelineQueryScope,
};
use dim_agent_types::{
    AgentEvent, BranchSource, EventKind, InputBlock, InputMode, IosExecutionPolicy,
    McpToolIdentity, TimelinePosition,
};
use std::collections::{BTreeMap, HashMap};

fn publication_unknown() -> RpcError {
    RpcError::app(
        -32000,
        "submission_unknown",
        "Input was queued but publication could not be confirmed",
    )
}

impl Connection {
    async fn submit_check(
        &self,
        rpc: &RpcService,
        session: &Session,
        request: SubmitCheckRequest,
    ) -> Result<SubmitDecision, RpcError> {
        let checks = session
            .session_service::<SubmitChecks>()
            .map_err(RpcError::from)?;
        checks
            .check(&request, &rpc.unloading.child_token())
            .await
            .map_err(|CheckInterrupted| RpcError::reloading())
    }

    pub(super) async fn submit(
        &self,
        rpc: &RpcService,
        params: Submit,
        ios_execution_policy: Option<IosExecutionPolicy>,
    ) -> Result<Reply, RpcError> {
        if params.text.is_some() && params.user.is_some() {
            return Err(RpcError::invalid("text and user are mutually exclusive"));
        }
        let session = self.session(rpc, &params.session_id)?;
        let branch = match params.branch_id {
            Some(branch) => branch,
            None => self.unnamed_branch(&session).map_err(RpcError::from)?,
        };
        let publication = self
            .line_ended_aware(&session, &branch)
            .map(|line| line.publication())?;
        let adopted = session
            .line(&branch)
            .map(|owner| owner.get::<dim_agent_capabilities::prompt_state::PromptSnapshot>())?
            .and_then(|state| state.configuration);
        let selected = &session.config().model;
        let (provider_id, model_id, metadata, snapshot) = match &adopted {
            Some(model) => (
                &model.provider_id,
                &model.model_id,
                model.metadata.as_ref(),
                model.capability_snapshot.as_ref(),
            ),
            None => (
                &selected.provider_id,
                &selected.model_id,
                selected.metadata.as_ref(),
                selected.capability_snapshot.as_ref(),
            ),
        };
        if let Some(provider) = rpc.ctx.get::<crate::provider::ProviderService>() {
            provider.scoped_connection_owner(&self.id, metadata, false)?;
        }
        let user = params.user.or_else(|| {
            params.text.map(|text| UserInput {
                content: vec![ContentBlock::Text { text }],
            })
        });
        let mut data = InputMessageData {
            submission_id: params.submission_id,
            user,
            mode: params.mode,
            web_search: params.web_search,
            ios_execution_policy,
            ..InputMessageData::default()
        };
        data.validate()
            .map_err(|reason| RpcError::from(AgentError::InvalidInput(reason.into())))?;
        if let Some(user) = &data.user {
            let count = user
                .content
                .iter()
                .filter(|block| matches!(block, ContentBlock::Image { .. }))
                .count();
            if count > 20 {
                return Err(RpcError::invalid("At most 20 images may be submitted"));
            }
            let mut destination = rpc
                .config
                .model_catalog
                .as_ref()
                .and_then(|models| models.image_destination(provider_id, model_id))
                .unwrap_or_else(|| crate::provider::image_destination(provider_id, metadata));
            let vision = snapshot.is_none_or(|snapshot| snapshot.capabilities.vision);
            let limits = snapshot.and_then(|snapshot| snapshot.capabilities.input_limits);
            let interrupted = || {
                if data.submission_id.is_some() {
                    publication_unknown()
                } else {
                    RpcError::reloading()
                }
            };
            SessionFiles::validate_uploads(
                rpc.ctx.get::<SessionFiles>().as_deref(),
                &params.session_id,
                &user.content,
                &rpc.unloading,
            )
            .await
            .map_err(|error| match error {
                AgentError::Cancelled(_) => interrupted(),
                error => RpcError::from(error),
            })?;
            let mut images = Vec::with_capacity(count);
            for block in &user.content {
                if let ContentBlock::Image { source } = block {
                    if source.source_type != dim_agent_types::ImageSourceType::File {
                        return Err(RpcError::invalid(
                            "Import images before submitting their file references",
                        ));
                    }
                    let file_id = source
                        .file_id
                        .clone()
                        .ok_or_else(|| RpcError::invalid("Image file id is missing"))?;
                    if source.data.is_some() || source.url.is_some() {
                        return Err(RpcError::invalid(
                            "A file image carries only a file reference",
                        ));
                    }
                    let files = rpc
                        .ctx
                        .get::<SessionFiles>()
                        .ok_or_else(|| RpcError::invalid("Session file service is unavailable"))?;
                    let bytes = files
                        .0
                        .size(
                            params.session_id.clone(),
                            file_id,
                            rpc.unloading.child_token(),
                        )
                        .await
                        .map_err(|error| match error.code {
                            SessionFileErrorCode::Cancelled => interrupted(),
                            SessionFileErrorCode::Storage
                            | SessionFileErrorCode::NodeUnavailable => {
                                RpcError::from(AgentError::Storage(error.to_string()))
                            }
                            _ => RpcError::invalid(error.to_string()),
                        })?;
                    if vision {
                        images.push((source.media_type.as_str(), bytes));
                    }
                }
            }
            let check_budget = |destination| {
                RequestImageBudget::new(limits).check_submission(&images, destination)
            };
            if let Err(overflow) = check_budget(destination) {
                let admission = async {
                    if let Some(id) = &data.submission_id
                        && let Some(event) = self
                            .line_ended_aware(&session, &branch)?
                            .context()
                            .lookup(id.clone())
                            .await?
                    {
                        return Ok(Some(event));
                    }
                    if destination.protocol.is_none()
                        && let Some(provider) = rpc.ctx.get::<crate::provider::ProviderService>()
                    {
                        destination.protocol = provider
                            .stored_protocol(provider_id, model_id, &rpc.unloading)
                            .await
                            .map_err(provider_error)?;
                        check_budget(destination)
                            .map_err(|error| RpcError::invalid(error.to_string()))?;
                        return Ok(None);
                    }
                    Err(RpcError::invalid(overflow.to_string()))
                };
                let event = tokio::select! {
                    biased;
                    _ = self.closed.cancelled() => return Err(interrupted()),
                    _ = rpc.unloading.cancelled() => return Err(interrupted()),
                    result = admission => result?,
                };
                if let Some(event) = event {
                    return Ok(Reply::Submit(SubmitResult {
                        event: wire::ProductEvent::input_message(
                            event,
                            self.protocol_version(),
                            self.web_search_input(),
                        ),
                        warnings: Vec::new(),
                    }));
                }
            }
        }
        let checked = self
            .submit_check(
                rpc,
                &session,
                SubmitCheckRequest {
                    entry: SubmitEntry::Submit,
                    branch_id: branch.clone(),
                    user: data.user.clone(),
                    mode: data.effective_mode(),
                },
            )
            .await?;
        let checked = match checked {
            SubmitDecision::Block { message } => {
                return Err(RpcError::app(-32000, "input_blocked", message));
            }
            SubmitDecision::Proceed { blocks, warnings } => {
                append_blocks(&mut data.user, blocks);
                warnings
            }
        };
        let written = self
            .line_ended_aware(&session, &branch)?
            .context()
            .input(data)
            .await
            .map_err(RpcError::from)?;
        let (event, commit) = (
            written.event,
            if written.written {
                InputCommit::Written
            } else {
                InputCommit::Existing
            },
        );
        let warnings = match commit {
            InputCommit::Written => checked,
            InputCommit::Existing => Vec::new(),
        }
        .into_iter()
        .filter(|_| self.protocol_version() >= 3)
        .collect();
        if self.protocol_version() >= 3 {
            let mut published = publication.watch();
            tokio::select! {
                biased;
                _ = self.closed.cancelled() => {},
                _ = rpc.unloading.cancelled() => {},
                result = published
                    .wait_for(|&(sequence, closed)| sequence >= event.sequence || closed) =>
                {
                    let _ = result;
                }
            }
            let failure = publication.failure();
            if publication.sequence() < event.sequence {
                if let Some(error) = failure {
                    return Err(RpcError::from(error));
                }
                return Err(publication_unknown());
            }
        }
        Ok(Reply::Submit(SubmitResult {
            event: wire::ProductEvent::input_message(
                event,
                self.protocol_version(),
                self.web_search_input(),
            ),
            warnings,
        }))
    }

    pub(super) async fn input_lookup(
        &self,
        rpc: &RpcService,
        params: InputLookup,
    ) -> Result<Reply, RpcError> {
        let session = self.session(rpc, &params.session_id)?;
        let branch = params.branch_id.as_deref().expect("validated branchId");
        let line = self.line_ended_aware(&session, branch)?;
        let Some(event) = line.context().lookup(params.submission_id).await? else {
            return Ok(Reply::InputLookup(InputLookupResult::Unknown));
        };
        let (execution_authorized, execution_rejection) = if matches!(&event.kind, EventKind::InputMessage(input) if input.ios_execution_policy.is_some())
        {
            let receipt = line
                .query(TimelineQuery {
                    scope: dim_agent_runtime::TimelineQueryScope::Branch,
                    from: None,
                    through: None,
                    include_publishing: false,
                    query: QuerySpec {
                        filter: Some(QueryFilter::And {
                            conditions: vec![
                                QueryFilter::In {
                                    value: QueryOperand::Field {
                                        path: "kind".into(),
                                    },
                                    values: vec!["input/applied".into(), "input/deleted".into()],
                                },
                                QueryFilter::Compare {
                                    left: QueryOperand::Field {
                                        path: "data.input_id".into(),
                                    },
                                    comparison: QueryComparison::Eq,
                                    right: QueryOperand::Value {
                                        value: event.id.clone().into(),
                                    },
                                },
                            ],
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
            let QueryOutput::Events { events } = receipt.result else {
                unreachable!("execution decision query returns events")
            };
            match events.first().map(|row| &row.event.kind) {
                Some(EventKind::InputApplied(data)) => (data.ios_execution.is_some(), None),
                Some(EventKind::InputDeleted(data)) => (false, data.reason),
                _ => (false, None),
            }
        } else {
            (false, None)
        };
        Ok(Reply::InputLookup(InputLookupResult::Accepted {
            event: wire::ProductEvent::input_message(
                event,
                self.protocol_version(),
                self.web_search_input(),
            ),
            execution_authorized,
            execution_rejection,
        }))
    }

    #[tracing::instrument(parent = None, target = "dim_app_server::startup_timing", level = "trace", name = "session.history", skip_all)]
    pub(super) async fn history(
        &self,
        rpc: &RpcService,
        params: History,
        display: bool,
        options: crate::protocol::DisplayOptions,
    ) -> Result<Reply, RpcError> {
        let crate::protocol::DisplayOptions {
            tail,
            transcript,
            entries,
            mobile,
        } = options;
        if let Some(entries) = entries {
            if !tail || !transcript {
                return Err(RpcError::invalid("entries requires tail and transcript"));
            }
            if !(1..=HISTORY_ENTRY_LIMIT).contains(&entries) {
                return Err(RpcError::invalid(format!(
                    "entries must be between 1 and {HISTORY_ENTRY_LIMIT}"
                )));
            }
        }
        if transcript && !tail {
            return Err(RpcError::invalid("transcript requires tail"));
        }
        if transcript && params.limit.is_some_and(|limit| limit > HISTORY_PAGE_LIMIT) {
            return Err(RpcError::invalid(format!(
                "transcript limit must be between 1 and {HISTORY_PAGE_LIMIT}"
            )));
        }
        if tail && (params.latest_turn || params.after.is_some()) {
            return Err(RpcError::invalid(
                "tail cannot be combined with latestTurn or after",
            ));
        }
        if params.latest_turn && params.after.is_some() {
            return Err(RpcError::invalid(
                "latestTurn and after are mutually exclusive",
            ));
        }
        if params.before.is_some() && params.after.is_some() {
            return Err(RpcError::invalid("before and after are mutually exclusive"));
        }
        if params.before == Some(0) {
            return Err(RpcError::invalid("before must be at least 1"));
        }
        if (params.latest_turn || tail)
            && params.limit.is_some_and(|limit| limit > HISTORY_TURN_LIMIT)
        {
            return Err(RpcError::invalid(format!(
                "latestTurn limit must be between 1 and {HISTORY_TURN_LIMIT}"
            )));
        }
        let limit = if transcript {
            params.limit.unwrap_or(HISTORY_PAGE_LIMIT)
        } else if params.latest_turn || tail {
            params.limit.unwrap_or(HISTORY_TURN_LIMIT)
        } else {
            params.limit.unwrap_or(HISTORY_PAGE_LIMIT)
        };
        let window = tail || params.latest_turn || params.before.is_some();
        if window && !rpc.index.has_session_store() {
            return Err(RpcError::invalid(
                "history windows require the native Session store",
            ));
        }
        let session = self.session(rpc, &params.session_id)?;
        let branch = params.branch_id.as_deref().expect("validated branchId");
        let line = self.line(&session, branch).ok();
        let dispatched = line.as_ref().map(|line| line.dispatch());
        let head = match &line {
            Some(line) => line.sequence(),
            None => ended_head(&session, branch)
                .map_err(RpcError::from_session_read)?
                .ok_or_else(RpcError::closed)?,
        };
        let position = dispatched
            .as_ref()
            .map_or(head, |dispatched| dispatched.sequence);
        let through = match params.through {
            Some(through) => {
                if through > position {
                    return Err(RpcError::invalid("Future dispatched history position"));
                }
                through
            }
            None => head,
        };
        let after = params.after.unwrap_or(0);
        if after > through {
            return Err(RpcError::invalid("History cursor exceeds fixed position"));
        }
        if params.before.is_some_and(|before| before > through) {
            return Err(RpcError::invalid("History cursor exceeds fixed position"));
        }
        if let Some(line) = &line
            && dispatched.as_ref().is_some_and(|dispatched| {
                dispatched.sequence < through || dispatched.failure.is_some()
            })
        {
            tokio::select! {
                biased;
                _ = self.closed.cancelled() => return Err(RpcError::wire(-32000, "Connection closed")),
                _ = rpc.unloading.cancelled() => return Err(RpcError::reloading()),
                reached = line.reached(through) => match reached {
                    Ok(()) => {}
                    Err(error) => {
                        if let Some(failure) = line.dispatch().failure {
                            return Err(
                                RpcError::from(dim_agent_runtime::AgentError::from(failure))
                                    .for_failed_read(),
                            );
                        }
                        let ended = ended_head(&session, branch)
                            .map_err(RpcError::from_session_read)?;
                        if ended.is_none() {
                            return Err(
                                RpcError::from(dim_agent_runtime::AgentError::from(error))
                                    .for_failed_read(),
                            );
                        }
                    }
                }
            }
        }
        if window {
            let tree = session
                .session_service::<TimelineTree>()
                .map_err(history_error)?;
            let turn = if params.latest_turn {
                turn_window(&tree, branch, through).await?
            } else {
                crate::storage::TurnWindow {
                    turn_start: None,
                    window_start: 1,
                }
            };
            let before = params.before.unwrap_or_else(|| through.saturating_add(1));
            let open = match ended_head(&session, branch).map_err(RpcError::from_session_read)? {
                Some(_) => None,
                None => match &line {
                    Some(line) => Some(line.clone()),
                    None => Some(self.line(&session, branch)?),
                },
            };
            let read = match &open {
                Some(line) => HistoryRead::Open(
                    line,
                    self.protocol_version(),
                    self.mcp_identity(),
                    self.web_search_input(),
                ),
                None => HistoryRead::Ended(
                    &tree,
                    self.protocol_version(),
                    self.mcp_identity(),
                    self.web_search_input(),
                ),
            };
            let mut persisted = open.is_none();
            let reply = if transcript {
                display_transcript(&read, branch, before, limit, through, entries, mobile).await
            } else if tail {
                display_tail(&read, branch, before, limit, through).await
            } else {
                window_at(&read, branch, before, limit, through, turn, display).await
            };
            let reply = match reply {
                Err(error)
                    if error
                        .data
                        .as_ref()
                        .is_some_and(|data| data.app_error == "branch_ended") =>
                {
                    persisted = true;
                    let ended = HistoryRead::Ended(
                        &tree,
                        self.protocol_version(),
                        self.mcp_identity(),
                        self.web_search_input(),
                    );
                    if transcript {
                        display_transcript(&ended, branch, before, limit, through, entries, mobile)
                            .await
                    } else if tail {
                        display_tail(&ended, branch, before, limit, through).await
                    } else {
                        window_at(&ended, branch, before, limit, through, turn, display).await
                    }
                }
                other => other,
            };
            let page = reply?;
            if mobile {
                use crate::mobile_projection::{HistorySource, MobileHistory};
                let execution = if params.through.is_none() && params.before.is_none() {
                    let state_read = if persisted {
                        HistoryRead::Ended(
                            &tree,
                            self.protocol_version(),
                            self.mcp_identity(),
                            self.web_search_input(),
                        )
                    } else {
                        read
                    };
                    Some(mobile_execution_at(&state_read, branch, through).await?)
                } else {
                    None
                };
                return Ok(Reply::HistoryMobile(MobileHistory {
                    page: page.into(),
                    execution,
                    history_source: if persisted {
                        HistorySource::Persisted
                    } else {
                        HistorySource::LiveOwner
                    },
                }));
            }
            return Ok(if display {
                Reply::HistoryDisplay(page.into())
            } else {
                Reply::History(page)
            });
        }
        let tree = session
            .session_service::<TimelineTree>()
            .map_err(history_error)?;
        let open = match ended_head(&session, branch).map_err(RpcError::from_session_read)? {
            Some(_) => None,
            None => match &line {
                Some(line) => Some(line.clone()),
                None => Some(self.line(&session, branch)?),
            },
        };
        let read = match &open {
            Some(line) => HistoryRead::Open(
                line,
                self.protocol_version(),
                self.mcp_identity(),
                self.web_search_input(),
            ),
            None => HistoryRead::Ended(
                &tree,
                self.protocol_version(),
                self.mcp_identity(),
                self.web_search_input(),
            ),
        };
        let reply = forward_page(&read, branch, after, limit, through, display).await;
        let reply = match reply {
            Err(error)
                if error
                    .data
                    .as_ref()
                    .is_some_and(|data| data.app_error == "branch_ended") =>
            {
                forward_page(
                    &HistoryRead::Ended(
                        &tree,
                        self.protocol_version(),
                        self.mcp_identity(),
                        self.web_search_input(),
                    ),
                    branch,
                    after,
                    limit,
                    through,
                    display,
                )
                .await
            }
            other => other,
        };
        reply.map(|page| {
            if display {
                Reply::HistoryDisplay(page.into())
            } else {
                Reply::History(page)
            }
        })
    }

    pub(super) async fn history_detail(
        &self,
        rpc: &RpcService,
        params: HistoryDetail,
    ) -> Result<Reply, RpcError> {
        if params.event_id.is_empty() || params.sequence == 0 {
            return Err(RpcError::invalid(
                "A detail requires an event identity and positive sequence",
            ));
        }
        let session = self.session(rpc, &params.session_id)?;
        let branch = params.branch_id.as_deref().expect("validated branchId");
        let head = match self.line(&session, branch) {
            Ok(line) => line.sequence(),
            Err(error) => ended_head(&session, branch)
                .map_err(RpcError::from_session_read)?
                .ok_or(error)?,
        };
        if params.sequence > head {
            return Err(RpcError::invalid("Future detail position"));
        }
        let query = TimelineQuery {
            scope: TimelineQueryScope::Branch,
            from: Some(dim_agent_types::TimelinePosition {
                branch_id: branch.into(),
                sequence: params.sequence,
            }),
            through: Some(params.sequence),
            include_publishing: false,
            query: QuerySpec {
                filter: Some(QueryFilter::And {
                    conditions: vec![
                        completed_compaction(),
                        QueryFilter::In {
                            value: QueryOperand::Field { path: "id".into() },
                            values: vec![params.event_id.clone().into()],
                        },
                    ],
                }),
                select: QuerySelect::Fields {
                    fields: vec!["data".into()],
                },
                group_by: vec![],
                pick: None,
                order_by: vec![],
            },
            page: Some(QueryPage {
                limit: std::num::NonZeroU64::MIN,
                after: None,
            }),
        };
        let reply = match self.line(&session, branch) {
            Ok(line) => match line.query(query.clone()).await {
                Ok(reply) => Ok(reply),
                Err(AgentError::BranchEnded(_) | AgentError::UnknownBranch(_)) => {
                    session
                        .session_service::<TimelineTree>()
                        .map_err(history_error)?
                        .read(branch.to_owned(), query)
                        .await
                }
                other => other,
            },
            Err(_) => {
                session
                    .session_service::<TimelineTree>()
                    .map_err(history_error)?
                    .read(branch.to_owned(), query)
                    .await
            }
        }
        .map_err(history_error)?;
        let QueryOutput::Rows { rows } = reply.result else {
            unreachable!("detail selects data")
        };
        let Some(row) = rows.into_iter().next() else {
            return Err(RpcError::app(
                -32000,
                "detail_not_found",
                "The completed compaction is not visible at this position",
            ));
        };
        let [QueryValue::Value { value }]: [_; 1] =
            row.values.try_into().expect("compaction detail data")
        else {
            unreachable!("compaction data is present")
        };
        let detail = dim_agent_types::CompactionDetail {
            event_id: params.event_id,
            sequence: params.sequence,
            data: serde_json::from_value(value)
                .map_err(|error| RpcError::wire(-32603, error.to_string()))?,
        };
        let encoded = serde_json::value::to_raw_value(&detail)
            .map_err(|error| RpcError::wire(-32603, error.to_string()))?;
        if encoded.get().len() > REPLY_FRAME_BYTES {
            return Err(RpcError::app(
                -32000,
                "detail_too_large",
                "The compaction exceeds the display budget; export the Timeline to read the complete fact",
            ));
        }
        Ok(Reply::HistoryDetail(encoded))
    }

    pub(super) async fn keys(&self, rpc: &RpcService, params: Keys) -> Result<Reply, RpcError> {
        let session = self.session(rpc, &params.session_id)?;
        let branch = params.branch_id.as_deref().expect("validated branchId");
        let ended = ended_head(&session, branch)?;
        let line = match ended {
            Some(_) => None,
            None => Some(self.line(&session, branch)?),
        };
        let head = match (&line, ended) {
            (Some(line), _) => line.sequence(),
            (None, Some(head)) => head,
            (None, None) => return Err(RpcError::closed()),
        };
        let through = match params.through {
            Some(through) if through > head => {
                return Err(RpcError::invalid("Future keyed-block position"));
            }
            Some(through) => through,
            None => head,
        };
        let entries = if let Some(line) = &line {
            match scan_keys(
                &HistoryRead::Open(
                    line,
                    self.protocol_version(),
                    self.mcp_identity(),
                    self.web_search_input(),
                ),
                branch,
                through,
            )
            .await
            {
                Err(error)
                    if error
                        .data
                        .as_ref()
                        .is_some_and(|data| data.app_error == "branch_ended") =>
                {
                    let tree = session
                        .session_service::<TimelineTree>()
                        .map_err(keys_error)?;
                    scan_keys(
                        &HistoryRead::Ended(
                            &tree,
                            self.protocol_version(),
                            self.mcp_identity(),
                            self.web_search_input(),
                        ),
                        branch,
                        through,
                    )
                    .await?
                }
                other => other?,
            }
        } else {
            let tree = session
                .session_service::<TimelineTree>()
                .map_err(keys_error)?;
            scan_keys(
                &HistoryRead::Ended(
                    &tree,
                    self.protocol_version(),
                    self.mcp_identity(),
                    self.web_search_input(),
                ),
                branch,
                through,
            )
            .await?
        };
        let result = wire::KeysResult { through, entries };
        let bytes = serde_json::to_vec(&result)
            .map_err(|error| RpcError::wire(-32603, error.to_string()))?
            .len();
        if bytes > REPLY_FRAME_BYTES {
            return Err(keys_too_large(bytes));
        }
        Ok(Reply::Keys(result))
    }

    pub(super) async fn branches(
        &self,
        rpc: &RpcService,
        params: Branches,
    ) -> Result<Reply, RpcError> {
        let session = self.session(rpc, &params.session_id)?;
        #[cfg(feature = "testing")]
        if let Some(hold) = self.hub.take_branches_hold() {
            hold.entered.notify_one();
            hold.release.notified().await;
        }
        let directory = crate::session_tree::directory(&session).map_err(RpcError::from)?;
        Ok(Reply::Branches(wire::BranchesResult {
            branches: directory.lines.into_iter().map(Into::into).collect(),
            default_branch_id: directory.default,
        }))
    }

    pub(super) async fn branch_get(
        &self,
        rpc: &RpcService,
        params: BranchRequest,
    ) -> Result<Reply, RpcError> {
        let session = self.session(rpc, &params.session_id)?;
        let tree = session
            .session_service::<TimelineTree>()
            .map_err(RpcError::from)?;
        let read = tree
            .display(params.branch_id)
            .await
            .map_err(RpcError::from)?;
        let mut entry = wire::BranchDirectoryView::from(read.entry);
        entry.purpose = read.purpose;
        entry.end = read.end;
        Ok(Reply::BranchGet(entry))
    }

    pub(super) async fn model_get(
        &self,
        rpc: &RpcService,
        params: GetModel,
    ) -> Result<Reply, RpcError> {
        let session = self.session(rpc, &params.session_id)?;
        let branch = params.branch_id;
        let tree = session
            .session_service::<TimelineTree>()
            .map_err(RpcError::from)?;
        let live = match params.through {
            Some(_) => None,
            None if tree.end_committed(branch.clone()).map_err(RpcError::from)? => None,
            None => match session
                .line(&branch)
                .and_then(|owner| owner.service::<Prompt>())
            {
                Ok(prompt) => {
                    match dim_agent_capabilities::prompt::adopted_configuration(&prompt).await {
                        Err(AgentError::BranchEnded(_))
                        | Err(AgentError::Cancelled(_))
                        | Err(AgentError::Closed(_)) => None,
                        read => Some(read),
                    }
                }
                Err(error) => match tree.end_committed(branch.clone()) {
                    Ok(true) => None,
                    _ => return Err(RpcError::from(error)),
                },
            },
        };
        let (configuration, through) = match live {
            Some(read) => read.map_err(RpcError::from)?,
            None => {
                let adopted = tree
                    .adopted_configuration(branch.clone(), params.through)
                    .await
                    .map_err(RpcError::from)?;
                (adopted.configuration, adopted.through)
            }
        };
        Ok(Reply::ModelGet(ModelGetResult {
            branch_id: branch,
            through,
            configuration: configuration.map(|settings| {
                let model_preferences = crate::provider::adopted_selection_preferences(
                    settings.config.as_ref(),
                    settings.metadata.as_ref(),
                );
                let startup = settings
                    .metadata
                    .as_ref()
                    .and_then(|metadata| metadata.startup.as_ref());
                ModelConfigurationView {
                    model: dim_agent_types::ModelId {
                        provider_id: settings.provider_id,
                        model_id: settings.model_id,
                    },
                    catalog_provider_id: crate::provider::scoped_routes::logical_provider(
                        settings.metadata.as_ref(),
                    )
                    .map(str::to_owned),
                    capability_snapshot: settings.capability_snapshot.map(Box::new),
                    model_preferences,
                    auto_compact_window: startup.and_then(|startup| startup.auto_compact_window),
                    auto_compact_window_explicit: startup
                        .is_some_and(|startup| startup.auto_compact_window_explicit),
                }
            }),
        }))
    }

    pub(super) async fn end_branch(
        &self,
        rpc: &RpcService,
        params: BranchEnd,
    ) -> Result<Reply, RpcError> {
        let session = self.session(rpc, &params.session_id)?;
        crate::session_tree::tree(&session)?
            .end(
                params.branch_id,
                BranchSource::Host {
                    operation_id: uuid::Uuid::new_v4().to_string(),
                },
                None,
            )
            .await
            .map_err(RpcError::from)?;
        Ok(Reply::empty())
    }

    pub(super) async fn set_default_branch(
        &self,
        rpc: &RpcService,
        params: BranchSetDefault,
    ) -> Result<Reply, RpcError> {
        let session = self.session(rpc, &params.session_id)?;
        let default_branch_id = crate::session_tree::tree(&session)?
            .set_default(
                params.branch_id,
                BranchSource::User {
                    operation_id: uuid::Uuid::new_v4().to_string(),
                },
            )
            .await
            .map_err(RpcError::from)?;
        Ok(Reply::BranchSetDefault(wire::SetDefaultResult {
            default_branch_id,
        }))
    }

    pub(super) async fn create_branch(
        &self,
        rpc: &RpcService,
        params: BranchCreate,
    ) -> Result<Reply, RpcError> {
        let session = self.session(rpc, &params.session_id)?;
        self.line_ended_aware(&session, &params.parent_branch_id)?
            .context()
            .state()
            .map_err(RpcError::from)?;
        if params.prompt.trim().is_empty() {
            return Err(RpcError::invalid("Branch prompt must not be empty"));
        }
        if let Some(title) = params.title.as_deref()
            && !dim_agent_types::is_valid_branch_title(title)
        {
            return Err(RpcError::invalid(format!(
                "Branch title must be a single non-empty line of at most {} characters",
                dim_agent_types::BRANCH_TITLE_LIMIT
            )));
        }
        if !session
            .config()
            .tools
            .as_ref()
            .is_none_or(|tools| tools.iter().any(|name| name == "branch"))
        {
            return Err(RpcError::invalid("Branch tool is not enabled"));
        }
        let boundary = dim_agent_capabilities::history::validate_context_boundary_at(
            self.line(&session, &params.parent_branch_id)?.timeline(),
            params.at,
        )
        .await
        .map_err(RpcError::from)?;
        boundary.map_err(RpcError::invalid)?;
        if let Some(provider) = rpc.ctx.get::<crate::provider::ProviderService>() {
            let adopted = session
                .session_service::<TimelineTree>()?
                .adopted_configuration(params.parent_branch_id.clone(), Some(params.at))
                .await?
                .configuration;
            let metadata = match &adopted {
                Some(model) => model.metadata.as_ref(),
                None => session.config().model.metadata.as_ref(),
            };
            provider.scoped_connection_owner(&self.id, metadata, false)?;
        }
        let checked = self
            .submit_check(
                rpc,
                &session,
                SubmitCheckRequest {
                    entry: SubmitEntry::Branch,
                    branch_id: params.parent_branch_id.clone(),
                    user: Some(UserInput {
                        content: vec![ContentBlock::Text {
                            text: params.prompt.clone(),
                        }],
                    }),
                    mode: InputMode::Queue,
                },
            )
            .await?;
        let warnings = match checked {
            SubmitDecision::Block { message } => {
                return Err(RpcError::app(-32000, "input_blocked", message));
            }
            SubmitDecision::Proceed { blocks, warnings } => {
                if !blocks.is_empty() {
                    tracing::warn!(
                        contexts = blocks.len(),
                        "submit check contexts dropped: a branch's first input is its prompt"
                    );
                }
                warnings
                    .into_iter()
                    .filter(|_| self.protocol_version() >= 3)
                    .collect()
            }
        };
        let tree = crate::session_tree::tree(&session)?;
        let id = tree
            .create(
                dim_agent_capabilities::timeline_tree::CreateLine {
                    parent: params.parent_branch_id,
                    at: params.at,
                    options: BranchOptions {
                        prompt: params.prompt,
                        source: BranchSource::User {
                            operation_id: uuid::Uuid::new_v4().to_string(),
                        },
                        title: params.title,
                    },
                    open: None,
                },
                dim_agent_capabilities::timeline_tree::never_cancelled(),
            )
            .await
            .map_err(RpcError::from)?;
        let branch = tree
            .line(id)
            .map(|entry| entry.info)
            .map_err(RpcError::from)?;
        let mut branch: wire::BranchInfo = branch.into();
        if self.protocol_version() < 3 {
            branch.title = None;
        }
        Ok(Reply::BranchCreate(wire::CreateResult { branch, warnings }))
    }
}

const HISTORY_PAGE_LIMIT: usize = 256;
const HISTORY_ENTRY_LIMIT: u32 = 64;
const DISPLAY_ANCHOR_KINDS: [&str; 13] = [
    "input/message",
    "input/withdraw",
    "input/deleted",
    "step/model-output-end",
    "step/tool-result",
    "turn/end",
    "exec/ended",
    "collaboration/result",
    "branch/create",
    "branch/create-failed",
    "branch/end",
    "branch/ended",
    "context/compaction",
];
const HISTORY_TURN_LIMIT: usize = 4096;
const MOBILE_HISTORY_BYTES: usize = 512 * 1024;
const HISTORY_TURN_BYTES: usize = 4 * 1024 * 1024;
const REPLY_FRAME_BYTES: usize = crate::outbound::MAX_FRAME_BYTES - 64 * 1024;
const KEYS_PAGE: u64 = 256;
const KEYS_ENTRY_LIMIT: usize = 1024;

fn history_error(error: AgentError) -> RpcError {
    match error {
        AgentError::InvalidInput(message) => RpcError::invalid(message),
        error => RpcError::from_session_read(error),
    }
}

fn keys_error(error: AgentError) -> RpcError {
    match error {
        AgentError::InvalidInput(message) => RpcError::invalid(message),
        error => error.into(),
    }
}

fn too_many_keys() -> RpcError {
    RpcError::app(
        -32000,
        "too_many_keys",
        format!(
            "The branch has more than {KEYS_ENTRY_LIMIT} live keyed blocks; the read refuses to truncate live state"
        ),
    )
}

fn keys_too_large(bytes: usize) -> RpcError {
    RpcError::app(
        -32000,
        "keys_too_large",
        format!("The reply is {bytes} bytes; a reply frame allows {REPLY_FRAME_BYTES}"),
    )
}

async fn turn_window(
    tree: &TimelineTree,
    branch: &str,
    through: u64,
) -> Result<crate::storage::TurnWindow, RpcError> {
    if through == 0 {
        return Ok(crate::storage::TurnWindow {
            turn_start: None,
            window_start: 1,
        });
    }
    let query = |filter, pick| TimelineQuery {
        scope: TimelineQueryScope::Branch,
        from: None,
        through: Some(through),
        include_publishing: false,
        query: QuerySpec {
            filter: Some(filter),
            select: QuerySelect::Fields {
                fields: vec!["position.sequence".into()],
            },
            group_by: vec![],
            pick: Some(pick),
            order_by: vec![],
        },
        page: Some(QueryPage {
            limit: std::num::NonZeroU64::MIN,
            after: None,
        }),
    };
    let turned = tree
        .read(
            branch.to_owned(),
            query(
                QueryFilter::In {
                    value: QueryOperand::Field {
                        path: "kind".into(),
                    },
                    values: vec!["turn/start".into()],
                },
                QueryPick::Last,
            ),
        )
        .await
        .map_err(history_error)?;
    let QueryOutput::Rows { rows } = turned.result else {
        unreachable!("field selection returns rows")
    };
    let Some(row) = rows.first() else {
        return Ok(crate::storage::TurnWindow {
            turn_start: None,
            window_start: 1,
        });
    };
    let [QueryValue::Value { value: start }] = row.values.as_slice() else {
        unreachable!("turn start has a sequence")
    };
    let turn_start = start.as_u64().expect("event sequence is unsigned");
    let mut first_model = query(
        QueryFilter::In {
            value: QueryOperand::Field {
                path: "kind".into(),
            },
            values: vec!["step/model-start".into()],
        },
        QueryPick::First,
    );
    first_model.from = Some(TimelinePosition {
        branch_id: branch.into(),
        sequence: turn_start + 1,
    });
    let rows = if turn_start < through {
        let step = tree
            .read(branch.to_owned(), first_model)
            .await
            .map_err(history_error)?;
        let QueryOutput::Rows { rows } = step.result else {
            unreachable!("field selection returns rows")
        };
        rows
    } else {
        Vec::new()
    };
    let mut window_start = turn_start;
    let mut consumed = false;
    if let Some(row) = rows.first() {
        let [QueryValue::Value { value: first_step }] = row.values.as_slice() else {
            unreachable!("model start has a sequence")
        };
        let mut adopted = query(
            QueryFilter::In {
                value: QueryOperand::Field {
                    path: "kind".into(),
                },
                values: vec!["input/consumed".into()],
            },
            QueryPick::First,
        );
        adopted.from = Some(TimelinePosition {
            branch_id: branch.into(),
            sequence: turn_start + 1,
        });
        adopted.through = Some(first_step.as_u64().expect("model sequence is unsigned") - 1);
        adopted.query.pick = None;
        adopted.query.select = QuerySelect::Fields {
            fields: vec!["data.input_id".into()],
        };
        adopted.page.as_mut().unwrap().limit = std::num::NonZeroU64::new(128).unwrap();
        while adopted.from.as_ref().unwrap().sequence <= adopted.through.unwrap() {
            let reply = tree
                .read(branch.to_owned(), adopted.clone())
                .await
                .map_err(history_error)?;
            let QueryOutput::Rows { rows } = reply.result else {
                unreachable!("consumed identities")
            };
            let ids = rows
                .into_iter()
                .map(|row| {
                    let [QueryValue::Value { value }] = <[_; 1]>::try_from(row.values).unwrap()
                    else {
                        unreachable!("input identity")
                    };
                    value
                })
                .collect::<Vec<_>>();
            if !ids.is_empty() {
                let inputs = tree
                    .read(
                        branch.to_owned(),
                        query(
                            QueryFilter::In {
                                value: QueryOperand::Field { path: "id".into() },
                                values: ids,
                            },
                            QueryPick::First,
                        ),
                    )
                    .await
                    .map_err(history_error)?;
                let QueryOutput::Rows { rows } = inputs.result else {
                    unreachable!("input position")
                };
                if let Some(row) = rows.first() {
                    let [QueryValue::Value { value: sequence }] = row.values.as_slice() else {
                        unreachable!("input sequence")
                    };
                    window_start =
                        window_start.min(sequence.as_u64().expect("input sequence is unsigned"));
                    consumed = true;
                }
            }
            let Some(next) = reply.next else { break };
            adopted.page.as_mut().unwrap().after = Some(next);
        }
    }
    if !consumed {
        let newest = tree
            .read(
                branch.to_owned(),
                query(
                    QueryFilter::And {
                        conditions: vec![
                            QueryFilter::In {
                                value: QueryOperand::Field {
                                    path: "kind".into(),
                                },
                                values: vec!["input/message".into()],
                            },
                            QueryFilter::Compare {
                                left: QueryOperand::Field {
                                    path: "position.sequence".into(),
                                },
                                comparison: QueryComparison::Le,
                                right: QueryOperand::Value {
                                    value: turn_start.into(),
                                },
                            },
                        ],
                    },
                    QueryPick::Last,
                ),
            )
            .await
            .map_err(history_error)?;
        let QueryOutput::Rows { rows } = newest.result else {
            unreachable!("field selection returns rows")
        };
        if let Some(row) = rows.first() {
            let [QueryValue::Value { value: sequence }] = row.values.as_slice() else {
                unreachable!("input has a sequence")
            };
            window_start = window_start.min(sequence.as_u64().expect("event sequence is unsigned"));
        }
    }
    Ok(crate::storage::TurnWindow {
        turn_start: Some(turn_start),
        window_start,
    })
}

enum HistoryRead<'a> {
    Open(&'a dim_agent_runtime::Line, u32, bool, bool),
    Ended(&'a TimelineTree, u32, bool, bool),
}

impl HistoryRead<'_> {
    async fn read(
        &self,
        branch: &str,
        query: TimelineQuery,
    ) -> Result<dim_agent_runtime::TimelineQueryReply, AgentError> {
        match self {
            Self::Open(line, _, _, _) => line.query(query).await,
            Self::Ended(tree, _, _, _) => tree.read(branch.to_owned(), query).await,
        }
    }

    async fn batch_end(&self, branch: &str, sequence: u64) -> Result<(), AgentError> {
        match self {
            Self::Open(line, _, _, _) => line.batch_end(sequence).await,
            Self::Ended(tree, _, _, _) => tree.batch_end(branch.to_owned(), sequence).await,
        }
    }

    fn mcp_identity(&self) -> bool {
        match self {
            Self::Open(_, _, mcp, _) | Self::Ended(_, _, mcp, _) => *mcp,
        }
    }

    fn web_search_input(&self) -> bool {
        match self {
            Self::Open(_, _, _, web_search) | Self::Ended(_, _, _, web_search) => *web_search,
        }
    }
}

async fn scan_keys(
    read: &HistoryRead<'_>,
    branch: &str,
    through: u64,
) -> Result<Vec<wire::KeyEntry>, RpcError> {
    let mut found: HashMap<String, (u64, usize, wire::KeyEntry)> = HashMap::new();
    let mut closed: HashSet<String> = HashSet::new();
    let opened = read
        .read(
            branch,
            TimelineQuery {
                scope: TimelineQueryScope::Branch,
                from: None,
                through: Some(through),
                include_publishing: false,
                query: QuerySpec {
                    filter: Some(QueryFilter::In {
                        value: QueryOperand::Field {
                            path: "kind".into(),
                        },
                        values: vec!["branch/start".into(), "session/forked".into()],
                    }),
                    select: QuerySelect::Fields {
                        fields: vec!["position.sequence".into()],
                    },
                    group_by: vec![],
                    pick: Some(QueryPick::Last),
                    order_by: vec![],
                },
                page: Some(QueryPage {
                    limit: std::num::NonZeroU64::MIN,
                    after: None,
                }),
            },
        )
        .await
        .map_err(keys_error)?;
    let QueryOutput::Rows { rows } = opened.result else {
        unreachable!("field selection returns rows")
    };
    let from = rows.first().map(|row| {
        let [QueryValue::Value { value: sequence }] = row.values.as_slice() else {
            unreachable!("opening has a sequence")
        };
        dim_agent_types::TimelinePosition {
            branch_id: branch.into(),
            sequence: sequence.as_u64().expect("event sequence is unsigned"),
        }
    });
    let mut after = None;
    loop {
        let page = read
            .read(
                branch,
                TimelineQuery {
                    scope: TimelineQueryScope::Branch,
                    from: from.clone(),
                    through: Some(through),
                    include_publishing: false,
                    query: QuerySpec {
                        filter: Some(QueryFilter::And {
                            conditions: vec![
                                QueryFilter::In {
                                    value: QueryOperand::Field {
                                        path: "kind".into(),
                                    },
                                    values: vec!["input/message".into()],
                                },
                                QueryFilter::Any {
                                    field: "data.blocks".into(),
                                    condition: Box::new(QueryFilter::Present {
                                        value: QueryOperand::Element { path: "key".into() },
                                    }),
                                },
                                QueryFilter::Not {
                                    condition: Box::new(QueryFilter::Exists {
                                        condition: Box::new(QueryFilter::And {
                                            conditions: vec![
                                                QueryFilter::In {
                                                    value: QueryOperand::Field {
                                                        path: "kind".into(),
                                                    },
                                                    values: vec!["input/deleted".into()],
                                                },
                                                QueryFilter::Compare {
                                                    left: QueryOperand::Field {
                                                        path: "data.input_id".into(),
                                                    },
                                                    comparison: QueryComparison::Eq,
                                                    right: QueryOperand::Outer {
                                                        path: "id".into(),
                                                    },
                                                },
                                            ],
                                        }),
                                    }),
                                },
                            ],
                        }),
                        select: QuerySelect::Fields {
                            fields: vec![
                                "id".into(),
                                "position.sequence".into(),
                                "data.blocks".into(),
                            ],
                        },
                        group_by: vec![],
                        pick: None,
                        order_by: vec![QueryOrder {
                            key: QueryOrderKey::Position,
                            direction: TimelineQueryDirection::Descending,
                        }],
                    },
                    page: Some(QueryPage {
                        limit: std::num::NonZeroU64::new(KEYS_PAGE).unwrap(),
                        after,
                    }),
                },
            )
            .await
            .map_err(keys_error)?;
        let QueryOutput::Rows { rows } = page.result else {
            unreachable!("field selection returns rows")
        };
        for row in rows {
            let [
                QueryValue::Value {
                    value: serde_json::Value::String(id),
                },
                QueryValue::Value { value: sequence },
                QueryValue::Value { value: blocks },
            ] = row.values.as_slice()
            else {
                unreachable!("keyed input has id, sequence and blocks")
            };
            let sequence = sequence.as_u64().expect("event sequence is unsigned");
            let blocks: Vec<InputBlock> = serde_json::from_value(blocks.clone())
                .expect("input blocks follow their event contract");
            for (index, block) in blocks.iter().enumerate().rev() {
                let InputBlock::Raw {
                    text,
                    key: Some(key),
                    retire,
                } = block
                else {
                    continue;
                };
                if found.contains_key(key) {
                    continue;
                }
                if *retire {
                    closed.insert(key.clone());
                    continue;
                }
                if closed.contains(key) {
                    continue;
                }
                found.insert(
                    key.clone(),
                    (
                        sequence,
                        index,
                        wire::KeyEntry {
                            key: key.clone(),
                            sequence,
                            input_id: id.clone(),
                            text: text.clone(),
                        },
                    ),
                );
                if found.len() > KEYS_ENTRY_LIMIT {
                    return Err(too_many_keys());
                }
            }
        }
        after = page.next;
        if after.is_none() {
            break;
        }
    }
    let mut entries: Vec<_> = found.into_values().collect();
    entries.sort_by_key(|(sequence, index, _)| (*sequence, *index));
    Ok(entries.into_iter().map(|(_, _, entry)| entry).collect())
}

async fn window_at(
    read: &HistoryRead<'_>,
    branch: &str,
    before: u64,
    limit: usize,
    through: u64,
    turn: crate::storage::TurnWindow,
    display: bool,
) -> Result<wire::HistoryResult, RpcError> {
    let events = window_page(
        read,
        branch,
        before,
        limit,
        through,
        turn.window_start,
        display,
    )
    .await?;
    history_window(read, branch, events, through, turn).await
}

async fn mobile_execution_at(
    read: &HistoryRead<'_>,
    branch: &str,
    through: u64,
) -> Result<crate::mobile_projection::Execution, RpcError> {
    use crate::mobile_projection::Execution;
    let page = read
        .read(
            branch,
            TimelineQuery {
                scope: TimelineQueryScope::Branch,
                from: None,
                through: Some(through),
                include_publishing: false,
                query: QuerySpec {
                    filter: Some(QueryFilter::And {
                        conditions: vec![
                            QueryFilter::In {
                                value: QueryOperand::Field {
                                    path: "kind".into(),
                                },
                                values: vec!["turn/start".into(), "turn/end".into()],
                            },
                            QueryFilter::Not {
                                condition: Box::new(QueryFilter::Present {
                                    value: QueryOperand::Field {
                                        path: "parent_call_id".into(),
                                    },
                                }),
                            },
                        ],
                    }),
                    select: QuerySelect::Fields {
                        fields: vec!["kind".into()],
                    },
                    group_by: vec![],
                    pick: Some(QueryPick::Last),
                    order_by: vec![],
                },
                page: Some(QueryPage {
                    limit: std::num::NonZeroU64::MIN,
                    after: None,
                }),
            },
        )
        .await
        .map_err(history_error)?;
    let QueryOutput::Rows { rows } = page.result else {
        unreachable!("root turn state selects fields")
    };
    match rows.first().map(|row| row.values.as_slice()) {
        Some([QueryValue::Value { value }]) if value == "turn/start" => Ok(Execution::Running),
        Some([QueryValue::Value { value }]) if value == "turn/end" => Ok(Execution::Idle),
        None => Ok(Execution::Idle),
        _ => Err(RpcError::wire(
            -32603,
            "Could not read the root turn at the history position",
        )),
    }
}

async fn display_transcript(
    read: &HistoryRead<'_>,
    branch: &str,
    before: u64,
    limit: usize,
    through: u64,
    entries: Option<u32>,
    mobile: bool,
) -> Result<wire::HistoryResult, RpcError> {
    let top = before.saturating_sub(1).min(through);
    if top == 0 {
        return Ok(wire::HistoryResult {
            events: Vec::new(),
            through,
            next_after: through,
            done: true,
            next_before: None,
            turn_start: None,
        });
    }
    let kinds = |values: &[&str]| QueryFilter::In {
        value: QueryOperand::Field {
            path: "kind".into(),
        },
        values: values.iter().map(|value| (*value).into()).collect(),
    };
    let mut template = TimelineQuery {
        scope: TimelineQueryScope::Branch,
        from: None,
        through: Some(top),
        include_publishing: false,
        query: QuerySpec {
            filter: None,
            select: QuerySelect::Fields {
                fields: vec!["position.sequence".into()],
            },
            group_by: Vec::new(),
            pick: None,
            order_by: vec![QueryOrder {
                key: QueryOrderKey::Position,
                direction: TimelineQueryDirection::Descending,
            }],
        },
        page: Some(QueryPage {
            limit: std::num::NonZeroU64::new(limit as u64).unwrap(),
            after: None,
        }),
    };
    let mut more = false;
    if let Some(entries) = entries {
        let anchor_limit = u64::from(entries) + 1;
        let mut anchor_query = template.clone();
        anchor_query.query.filter = Some(kinds(&DISPLAY_ANCHOR_KINDS));
        anchor_query.page = Some(QueryPage {
            limit: std::num::NonZeroU64::new(anchor_limit).unwrap(),
            after: None,
        });
        let page = read
            .read(branch, anchor_query)
            .await
            .map_err(history_error)?;
        let QueryOutput::Rows { rows } = page.result else {
            unreachable!("entry anchor positions")
        };
        if rows.len() == anchor_limit as usize {
            let [QueryValue::Value { value }] =
                <[_; 1]>::try_from(rows.into_iter().last().expect("anchor").values)
                    .expect("one anchor position")
            else {
                unreachable!("anchor position value")
            };
            let boundary = value.as_u64().expect("anchor event position");
            template.from = Some(TimelinePosition {
                branch_id: branch.to_owned(),
                sequence: boundary + 1,
            });
            more = true;
        }
    }
    let standard = [
        (
            false,
            kinds(&[
                "input/message",
                "input/applied",
                "input/consumed",
                "input/withdraw",
                "input/deleted",
                "step/text",
                "step/thinking",
                "step/tool-use",
                "step/tool-use-start",
                "step/tool-call",
                "step/tool-start",
                "step/tool-completed",
                "step/tool-result",
                "step/model-output-end",
                "turn/end",
                "exec/started",
                "exec/ended",
                "collaboration/request",
                "collaboration/delivered",
                "collaboration/result",
                "branch/create",
                "branch/create-failed",
                "branch/ended",
                "branch/end",
                "context/compaction-start",
            ]),
        ),
        (true, kinds(&["context/compaction"])),
    ];
    let mobile_only = [(
        false,
        QueryFilter::Or {
            conditions: vec![
                kinds(&[
                    "step/text",
                    "step/thinking",
                    "step/model-content",
                    "step/tool-use",
                    "step/tool-call",
                    "step/tool-start",
                    "step/tool-completed",
                    "step/tool-result",
                    "turn/start",
                    "turn/end",
                ]),
                QueryFilter::And {
                    conditions: vec![
                        kinds(&["input/message"]),
                        QueryFilter::Not {
                            condition: Box::new(QueryFilter::Present {
                                value: QueryOperand::Field {
                                    path: "data.ios_execution_policy".into(),
                                },
                            }),
                        },
                    ],
                },
                QueryFilter::And {
                    conditions: vec![
                        kinds(&["input/applied"]),
                        QueryFilter::Present {
                            value: QueryOperand::Field {
                                path: "data.ios_execution".into(),
                            },
                        },
                    ],
                },
            ],
        },
    )];
    let filters: &[_] = if mobile { &mobile_only } else { &standard };
    let mut candidates = std::collections::BTreeMap::new();
    for (compaction, filter) in filters {
        let mut query = template.clone();
        query.query.filter = Some(filter.clone());
        let page = read.read(branch, query).await.map_err(history_error)?;
        more |= page.next.is_some();
        let QueryOutput::Rows { rows } = page.result else {
            unreachable!("transcript positions")
        };
        for row in rows {
            let [QueryValue::Value { value }] =
                <[_; 1]>::try_from(row.values).expect("one position")
            else {
                unreachable!("position value")
            };
            candidates.insert(value.as_u64().expect("event position"), *compaction);
        }
    }
    more |= candidates.len() > limit;
    let positions: Vec<_> = candidates.into_iter().rev().take(limit).collect();
    let (Some((_newest, _)), Some((oldest, _))) = (positions.first(), positions.last()) else {
        return Ok(wire::HistoryResult {
            events: Vec::new(),
            through,
            next_after: through,
            done: !more,
            next_before: None,
            turn_start: None,
        });
    };
    let version = match read {
        HistoryRead::Open(_, v, _, _) | HistoryRead::Ended(_, v, _, _) => *v,
    };
    let byte_limit = if mobile {
        MOBILE_HISTORY_BYTES
    } else {
        HISTORY_TURN_BYTES
    };
    let frame_limit = if mobile {
        byte_limit
    } else {
        REPLY_FRAME_BYTES
    };
    let mut kept = Vec::new();
    let mut bytes = 0;
    let mut resolver = IdentityResolver::new(*oldest);
    'body: for batch in positions.chunks(8) {
        let ordinary: Vec<_> = batch
            .iter()
            .filter(|(_, compaction)| !compaction)
            .map(|(sequence, _)| serde_json::Value::from(*sequence))
            .collect();
        let mut items = Vec::new();
        if !ordinary.is_empty() {
            let mut query = template.clone();
            query.query.filter = Some(QueryFilter::In {
                value: QueryOperand::Field {
                    path: "position.sequence".into(),
                },
                values: ordinary,
            });
            query.query.select = QuerySelect::Events;
            query.query.order_by.clear();
            let page = read.read(branch, query).await.map_err(history_error)?;
            let QueryOutput::Events { events } = page.result else {
                unreachable!("selected transcript events")
            };
            if mobile {
                for row in events {
                    let event =
                        crate::mobile_projection::MobileEvent::project(&row.event, |query| {
                            read.read(branch, query)
                        })
                        .await
                        .map_err(history_error)?
                        .map(|item| serde_json::value::to_raw_value(&item))
                        .transpose()
                        .map_err(|error| RpcError::wire(-32603, error.to_string()))?;
                    items.push(HistoryItem {
                        sequence: row.event.sequence,
                        bytes: event.as_ref().map_or(0, |raw| raw.get().len()),
                        event,
                    });
                }
            } else {
                let events: Vec<_> = events.into_iter().map(|row| row.event).collect();
                let identities = resolver.resolve(read, branch, &events, version).await?;
                items.extend(history_items(
                    events,
                    version,
                    &identities,
                    read.mcp_identity(),
                    read.web_search_input(),
                )?);
            }
        }
        let summaries: Vec<_> = batch
            .iter()
            .filter(|(_, compaction)| *compaction)
            .map(|(sequence, _)| serde_json::Value::from(*sequence))
            .collect();
        if !summaries.is_empty() {
            let low = batch.last().unwrap().0;
            let high = batch.first().unwrap().0;
            items.extend(
                compaction_items(
                    read,
                    branch,
                    low,
                    high,
                    batch.len() as u64,
                    QueryFilter::And {
                        conditions: vec![
                            kinds(&["context/compaction"]),
                            QueryFilter::In {
                                value: QueryOperand::Field {
                                    path: "position.sequence".into(),
                                },
                                values: summaries,
                            },
                        ],
                    },
                )
                .await?,
            );
        }
        items.sort_by_key(|item| std::cmp::Reverse(item.sequence));
        for item in items {
            if item.bytes > frame_limit {
                return Err(RpcError::app(
                    -32000,
                    "history_too_large",
                    "A display event exceeds the reply frame budget",
                ));
            }
            if bytes > 0 && bytes + item.bytes > byte_limit {
                more = true;
                break 'body;
            }
            bytes += item.bytes;
            kept.push(item);
        }
    }
    let next_before = kept.last().map(|item| item.sequence);
    kept.sort_by_key(|item| item.sequence);
    Ok(wire::HistoryResult {
        events: kept.into_iter().filter_map(|item| item.event).collect(),
        through,
        next_after: through,
        done: !more,
        next_before,
        turn_start: None,
    })
}

async fn display_tail(
    read: &HistoryRead<'_>,
    branch: &str,
    before: u64,
    limit: usize,
    through: u64,
) -> Result<wire::HistoryResult, RpcError> {
    let top = before.saturating_sub(1).min(through);
    let low = top.saturating_sub(limit.saturating_sub(1) as u64).max(1);
    let mut next = top;
    let mut bytes = 0;
    let mut kept = Vec::new();
    let mut resolver = IdentityResolver::new(low);
    'page: while next >= low && next > 0 {
        let start = next.saturating_sub(7).max(low);
        let items = window_items(read, branch, start, next, true, false, &mut resolver).await?;
        for item in items.into_iter().rev() {
            if item.bytes > REPLY_FRAME_BYTES {
                return Err(RpcError::app(
                    -32000,
                    "history_too_large",
                    "A display event exceeds the reply frame budget",
                ));
            }
            if bytes > 0 && bytes + item.bytes > HISTORY_TURN_BYTES {
                break 'page;
            }
            bytes += item.bytes;
            kept.push(item);
        }
        next = start - 1;
    }
    kept.reverse();
    let next_before = kept.first().map(|item| item.sequence);
    let next_after = kept.last().map_or(through, |item| item.sequence);
    Ok(wire::HistoryResult {
        events: kept.into_iter().filter_map(|item| item.event).collect(),
        through,
        next_after,
        done: next_before.is_none_or(|sequence| sequence <= 1),
        next_before,
        turn_start: None,
    })
}

async fn window_page(
    read: &HistoryRead<'_>,
    branch: &str,
    before: u64,
    limit: usize,
    through: u64,
    window_start: u64,
    display: bool,
) -> Result<Vec<HistoryItem>, RpcError> {
    if through > 0 {
        read.batch_end(branch, through)
            .await
            .map_err(history_error)?;
    }
    let top = before.saturating_sub(1).min(through);
    if top == 0 || top < window_start || limit == 0 {
        return Ok(Vec::new());
    }
    let Some(end) = batch_end_at_or_below(read, branch, top, window_start).await? else {
        return Ok(Vec::new());
    };
    let low = end
        .saturating_sub(limit.saturating_sub(1) as u64)
        .max(1)
        .max(window_start);
    let low = batch_start(read, branch, low, window_start).await?;
    let mut resolver = IdentityResolver::new(low);
    window_items(read, branch, low, end, display, true, &mut resolver).await
}

async fn batch_end_at_or_below(
    read: &HistoryRead<'_>,
    branch: &str,
    top: u64,
    floor: u64,
) -> Result<Option<u64>, RpcError> {
    let mut probe = top;
    while probe >= floor && probe > 0 {
        match read.batch_end(branch, probe).await {
            Ok(()) => return Ok(Some(probe)),
            Err(AgentError::InvalidInput(_)) => probe -= 1,
            Err(error) => return Err(history_error(error)),
        }
    }
    Ok(None)
}

async fn batch_start(
    read: &HistoryRead<'_>,
    branch: &str,
    sequence: u64,
    floor: u64,
) -> Result<u64, RpcError> {
    let mut probe = sequence.saturating_sub(1);
    while probe >= floor && probe > 0 {
        match read.batch_end(branch, probe).await {
            Ok(()) => return Ok(probe + 1),
            Err(AgentError::InvalidInput(_)) => probe -= 1,
            Err(error) => return Err(history_error(error)),
        }
    }
    Ok(floor)
}

async fn window_items(
    read: &HistoryRead<'_>,
    branch: &str,
    low: u64,
    end: u64,
    display: bool,
    configuration: bool,
    resolver: &mut IdentityResolver,
) -> Result<Vec<HistoryItem>, RpcError> {
    let limit = end.saturating_sub(low).saturating_add(1).max(1);
    let filter = if display {
        QueryFilter::And {
            conditions: vec![
                wire::ProductEvent::query_filter(),
                QueryFilter::Not {
                    condition: Box::new(QueryFilter::In {
                        value: QueryOperand::Field {
                            path: "kind".into(),
                        },
                        values: if configuration {
                            vec!["context/compaction".into()]
                        } else {
                            vec!["context/compaction".into(), "context/configured".into()]
                        },
                    }),
                },
            ],
        }
    } else {
        wire::ProductEvent::query_filter()
    };
    let reply = read
        .read(
            branch,
            TimelineQuery {
                scope: TimelineQueryScope::Branch,
                from: Some(dim_agent_types::TimelinePosition {
                    branch_id: branch.into(),
                    sequence: low,
                }),
                through: Some(end),
                include_publishing: false,
                query: QuerySpec {
                    filter: Some(filter),
                    select: QuerySelect::Events,
                    group_by: vec![],
                    pick: None,
                    order_by: vec![],
                },
                page: Some(QueryPage {
                    limit: std::num::NonZeroU64::new(limit).unwrap(),
                    after: None,
                }),
            },
        )
        .await
        .map_err(history_error)?;
    let QueryOutput::Events { events } = reply.result else {
        unreachable!("event selection returns events")
    };
    let version = match read {
        HistoryRead::Open(_, version, _, _) | HistoryRead::Ended(_, version, _, _) => *version,
    };
    let events: Vec<_> = events.into_iter().map(|row| row.event).collect();
    let identities = resolver.resolve(read, branch, &events, version).await?;
    let mut visible = history_items(
        events,
        version,
        &identities,
        read.mcp_identity(),
        read.web_search_input(),
    )?;
    if display {
        visible.extend(
            compaction_items(
                read,
                branch,
                low,
                end,
                limit,
                QueryFilter::In {
                    value: QueryOperand::Field {
                        path: "kind".into(),
                    },
                    values: vec!["context/compaction".into()],
                },
            )
            .await?,
        );
    }
    visible.sort_unstable_by_key(|item| item.sequence);
    let mut visible = visible.into_iter().peekable();
    Ok((low..=end)
        .map(|sequence| {
            if visible.peek().is_some_and(|item| item.sequence == sequence) {
                visible.next().unwrap()
            } else {
                HistoryItem {
                    sequence,
                    bytes: 0,
                    event: None,
                }
            }
        })
        .collect())
}

fn completed_compaction() -> QueryFilter {
    QueryFilter::And {
        conditions: [("kind", "context/compaction"), ("data.status", "completed")]
            .into_iter()
            .map(|(path, value)| QueryFilter::In {
                value: QueryOperand::Field { path: path.into() },
                values: vec![value.into()],
            })
            .collect(),
    }
}

async fn compaction_items(
    read: &HistoryRead<'_>,
    branch: &str,
    low: u64,
    end: u64,
    limit: u64,
    filter: QueryFilter,
) -> Result<Vec<HistoryItem>, RpcError> {
    let version = match read {
        HistoryRead::Open(_, v, _, _) | HistoryRead::Ended(_, v, _, _) => *v,
    };
    let mut visible = Vec::new();
    let reply = read
        .read(
            branch,
            TimelineQuery {
                scope: TimelineQueryScope::Branch,
                from: Some(dim_agent_types::TimelinePosition {
                    branch_id: branch.into(),
                    sequence: low,
                }),
                through: Some(end),
                include_publishing: false,
                query: QuerySpec {
                    filter: Some(filter),
                    select: QuerySelect::Fields {
                        fields: [
                            "id",
                            "position.sequence",
                            "create_at",
                            "data.start",
                            "data.strategy",
                            "data.diagnostics.insufficientSpace",
                            "data.status",
                        ]
                        .map(String::from)
                        .to_vec(),
                    },
                    group_by: vec![],
                    pick: None,
                    order_by: vec![],
                },
                page: Some(QueryPage {
                    limit: std::num::NonZeroU64::new(limit).unwrap(),
                    after: None,
                }),
            },
        )
        .await
        .map_err(history_error)?;
    let QueryOutput::Rows { rows } = reply.result else {
        unreachable!("display selects summary fields")
    };
    let mut other = Vec::new();
    for row in rows {
        let [
            id,
            sequence,
            create_at,
            start,
            strategy,
            insufficient_space,
            status,
        ]: [_; 7] = row.values.try_into().expect("compaction summary fields");
        let value = |value| match value {
            QueryValue::Value { value } => value,
            _ => unreachable!("required compaction summary field"),
        };
        let optional = |value| match value {
            QueryValue::Missing => None,
            QueryValue::Value { value } => Some(value),
            _ => unreachable!("scalar compaction summary field"),
        };
        if value(status) != "completed" {
            other.push(value(id));
            continue;
        }
        let item = wire::CompactionItem {
            id: serde_json::from_value(value(id)).expect("event id"),
            sequence: serde_json::from_value(value(sequence)).expect("event sequence"),
            create_at: serde_json::from_value(value(create_at)).expect("event creation time"),
            data: dim_agent_types::CompactionSummary {
                start: optional(start)
                    .map(|value| serde_json::from_value(value).expect("compaction start")),
                strategy: serde_json::from_value(value(strategy)).expect("compaction strategy"),
                insufficient_space: optional(insufficient_space)
                    .map(|value| serde_json::from_value(value).expect("insufficient space")),
            },
        };
        let encoded = serde_json::value::to_raw_value(&item)
            .map_err(|error| RpcError::wire(-32603, error.to_string()))?;
        visible.push(HistoryItem {
            sequence: item.sequence,
            bytes: encoded.get().len(),
            event: Some(encoded),
        });
    }
    if !other.is_empty() {
        let reply = read
            .read(
                branch,
                TimelineQuery {
                    scope: TimelineQueryScope::Branch,
                    from: Some(TimelinePosition {
                        branch_id: branch.into(),
                        sequence: low,
                    }),
                    through: Some(end),
                    include_publishing: false,
                    query: QuerySpec {
                        filter: Some(QueryFilter::In {
                            value: QueryOperand::Field { path: "id".into() },
                            values: other,
                        }),
                        select: QuerySelect::Events,
                        group_by: vec![],
                        pick: None,
                        order_by: vec![],
                    },
                    page: Some(QueryPage {
                        limit: std::num::NonZeroU64::new(limit).unwrap(),
                        after: None,
                    }),
                },
            )
            .await
            .map_err(history_error)?;
        let QueryOutput::Events { events } = reply.result else {
            unreachable!("compaction events")
        };
        visible.extend(history_items(
            events.into_iter().map(|event| event.event).collect(),
            version,
            &HashMap::new(),
            read.mcp_identity(),
            read.web_search_input(),
        )?);
    }
    visible.sort_unstable_by_key(|item| item.sequence);

    Ok(visible)
}

struct HistoryItem {
    sequence: u64,
    bytes: usize,
    event: Option<Box<serde_json::value::RawValue>>,
}

fn history_items(
    events: Vec<Arc<AgentEvent>>,
    version: u32,
    identities: &HashMap<u64, Arc<ToolIdentities>>,
    mcp_identity: bool,
    web_search: bool,
) -> Result<Vec<HistoryItem>, RpcError> {
    let mut items = Vec::with_capacity(events.len());
    for event in events {
        let sequence = event.sequence;
        let encoded = match wire::ProductEvent::with_identities(
            event,
            version,
            identities.get(&sequence).cloned(),
            mcp_identity,
            web_search,
        ) {
            Some(product) => Some(
                serde_json::value::to_raw_value(&product)
                    .map_err(|error| RpcError::wire(-32603, error.to_string()))?,
            ),
            None => None,
        };
        let bytes = encoded.as_ref().map_or(0, |raw| raw.get().len());
        items.push(HistoryItem {
            sequence,
            bytes,
            event: encoded,
        });
    }
    Ok(items)
}

enum InitialConfig {
    Unloaded,
    Loaded(Option<ResolvedConfiguration>),
}

struct IdentityResolver {
    low: u64,
    start: InitialConfig,
    resolved: BTreeMap<u64, Option<ResolvedConfiguration>>,
}

#[derive(Clone)]
struct ResolvedConfiguration {
    branch: String,
    sequence: u64,
    identities: Arc<ToolIdentities>,
}

impl IdentityResolver {
    fn new(low: u64) -> Self {
        Self {
            low,
            start: InitialConfig::Unloaded,
            resolved: BTreeMap::new(),
        }
    }

    async fn resolve(
        &mut self,
        read: &HistoryRead<'_>,
        branch: &str,
        events: &[Arc<AgentEvent>],
        version: u32,
    ) -> Result<HashMap<u64, Arc<ToolIdentities>>, RpcError> {
        let mut tool_sequences: Vec<u64> = events
            .iter()
            .filter(|event| names_identity(&event.kind))
            .map(|event| event.sequence)
            .collect();
        tool_sequences.sort_unstable();
        tool_sequences.dedup();
        if version < 3 || !read.mcp_identity() || tool_sequences.is_empty() {
            return Ok(HashMap::new());
        }
        if matches!(self.start, InitialConfig::Unloaded) {
            let loaded = self
                .configuration(
                    read,
                    branch,
                    configured_query(TimelineQueryScope::Chain, branch, None, Some(self.low)),
                )
                .await?;
            self.start = InitialConfig::Loaded(loaded);
        }
        for sequence in &tool_sequences {
            if !self.resolved.contains_key(sequence) {
                let adopted = self.predecessor(read, branch, *sequence).await?;
                self.resolved.insert(*sequence, adopted);
            }
        }
        let mut identities = HashMap::new();
        for sequence in tool_sequences {
            if let Some(Some(adopted)) = self.resolved.get(&sequence) {
                identities.insert(sequence, adopted.identities.clone());
            }
        }
        Ok(identities)
    }

    async fn configuration(
        &self,
        read: &HistoryRead<'_>,
        branch: &str,
        query: TimelineQuery,
    ) -> Result<Option<ResolvedConfiguration>, RpcError> {
        let reply = read.read(branch, query).await.map_err(history_error)?;
        let QueryOutput::Rows { rows } = reply.result else {
            unreachable!("configured rows")
        };
        Ok(rows.into_iter().next().map(configured_configuration))
    }

    async fn predecessor(
        &self,
        read: &HistoryRead<'_>,
        branch: &str,
        sequence: u64,
    ) -> Result<Option<ResolvedConfiguration>, RpcError> {
        if let Some((&below_sequence, below)) = self.resolved.range(..sequence).next_back() {
            let Some(below) = below else {
                return self
                    .branch_between(read, branch, below_sequence, sequence)
                    .await;
            };
            if below.branch == branch {
                if let Some(found) = self
                    .branch_between(read, branch, below.sequence, sequence)
                    .await?
                {
                    return Ok(Some(found));
                }
                return Ok(Some(below.clone()));
            }
            return Ok(self
                .branch_through(read, branch, sequence)
                .await?
                .or_else(|| Some(below.clone())));
        }
        if let Some((_, above)) = self.resolved.range(sequence..).next() {
            let Some(above) = above else {
                return Ok(None);
            };
            if above.branch != branch || above.sequence <= sequence {
                return Ok(Some(above.clone()));
            }
            return self.first_at_or_before(read, branch, sequence).await;
        }
        self.first_at_or_before(read, branch, sequence).await
    }

    async fn first_at_or_before(
        &self,
        read: &HistoryRead<'_>,
        branch: &str,
        sequence: u64,
    ) -> Result<Option<ResolvedConfiguration>, RpcError> {
        let start = match &self.start {
            InitialConfig::Loaded(start) => start.as_ref(),
            InitialConfig::Unloaded => None,
        };
        match start {
            Some(start) if start.branch == branch => Ok(self
                .branch_between(read, branch, start.sequence, sequence)
                .await?
                .or_else(|| Some(start.clone()))),
            _ => Ok(self
                .branch_through(read, branch, sequence)
                .await?
                .or_else(|| start.cloned())),
        }
    }

    async fn branch_through(
        &self,
        read: &HistoryRead<'_>,
        branch: &str,
        sequence: u64,
    ) -> Result<Option<ResolvedConfiguration>, RpcError> {
        self.configuration(
            read,
            branch,
            configured_query(TimelineQueryScope::Branch, branch, None, Some(sequence)),
        )
        .await
    }

    async fn branch_between(
        &self,
        read: &HistoryRead<'_>,
        branch: &str,
        below: u64,
        sequence: u64,
    ) -> Result<Option<ResolvedConfiguration>, RpcError> {
        if below >= sequence {
            return Ok(None);
        }
        self.configuration(
            read,
            branch,
            configured_query(
                TimelineQueryScope::Branch,
                branch,
                Some(below + 1),
                Some(sequence),
            ),
        )
        .await
    }
}

fn configured_query(
    scope: TimelineQueryScope,
    branch: &str,
    from: Option<u64>,
    through: Option<u64>,
) -> TimelineQuery {
    TimelineQuery {
        scope,
        from: from.map(|sequence| dim_agent_types::TimelinePosition {
            branch_id: branch.to_owned(),
            sequence,
        }),
        through,
        include_publishing: false,
        query: QuerySpec {
            filter: Some(QueryFilter::In {
                value: QueryOperand::Field {
                    path: "kind".into(),
                },
                values: vec!["context/configured".into()],
            }),
            select: QuerySelect::Fields {
                fields: [
                    "position.branch_id",
                    "position.sequence",
                    "data.settings.tools[].name",
                    "data.settings.tools[].metadata.mcpServerId",
                    "data.settings.tools[].metadata.mcpOriginalToolName",
                ]
                .map(String::from)
                .to_vec(),
            },
            group_by: vec![],
            pick: None,
            order_by: vec![QueryOrder {
                key: QueryOrderKey::Position,
                direction: TimelineQueryDirection::Descending,
            }],
        },
        page: Some(QueryPage {
            limit: std::num::NonZeroU64::MIN,
            after: None,
        }),
    }
}

fn configured_configuration(row: QueryRow) -> ResolvedConfiguration {
    let [branch, sequence, names, servers, originals]: [_; 5] =
        row.values.try_into().expect("configured identity fields");
    let QueryValue::Value {
        value: serde_json::Value::String(branch),
    } = branch
    else {
        unreachable!("configured branch")
    };
    let QueryValue::Value { value } = sequence else {
        unreachable!("configured event sequence")
    };
    let names = match names {
        QueryValue::Missing => Vec::new(),
        QueryValue::Elements { values } => values,
        _ => unreachable!("optional adopted tool array"),
    };
    let elements = |value: QueryValue| match value {
        QueryValue::Missing => Vec::new(),
        QueryValue::Elements { values } => values,
        _ => unreachable!("optional tool metadata array"),
    };
    let servers = elements(servers);
    let originals = elements(originals);
    let text = |value: &QueryValue| match value {
        QueryValue::Value {
            value: serde_json::Value::String(value),
        } => Some(value.clone()),
        QueryValue::Missing => None,
        _ => unreachable!("optional tool identity string"),
    };
    let mut identities = ToolIdentities::new();
    for (index, name) in names.iter().enumerate() {
        let QueryValue::Value {
            value: serde_json::Value::String(name),
        } = name
        else {
            unreachable!("tool name")
        };
        let server = servers.get(index).and_then(&text);
        let original = originals.get(index).and_then(&text);
        if let Some(identity) = server
            .zip(original)
            .and_then(|(server, tool)| McpToolIdentity::new(server, tool))
        {
            identities.insert(name.clone(), identity);
        }
    }
    ResolvedConfiguration {
        branch,
        sequence: value.as_u64().expect("event sequence is unsigned"),
        identities: Arc::new(identities),
    }
}

fn names_identity(kind: &EventKind) -> bool {
    matches!(
        kind,
        EventKind::ToolUseStart(_) | EventKind::ToolUse(_) | EventKind::ToolCall(_)
    )
}

async fn bounded_batches(
    read: &HistoryRead<'_>,
    branch: &str,
    items: &[HistoryItem],
    newest_first: bool,
) -> Result<std::ops::Range<usize>, RpcError> {
    if items.iter().map(|item| item.bytes).sum::<usize>() <= HISTORY_TURN_BYTES {
        return Ok(0..items.len());
    }
    let (first, first_bytes) = if newest_first {
        let begin = batch_begin(read, branch, items, items.len()).await?;
        (
            begin,
            items[begin..].iter().map(|item| item.bytes).sum::<usize>(),
        )
    } else {
        let end = batch_end_from(read, branch, items, 0).await?;
        (
            end,
            items[..end].iter().map(|item| item.bytes).sum::<usize>(),
        )
    };
    if first_bytes > REPLY_FRAME_BYTES {
        return Err(RpcError::app(
            -32000,
            "history_too_large",
            format!(
                "A history batch is {first_bytes} bytes; a reply frame allows {REPLY_FRAME_BYTES}"
            ),
        ));
    }
    if newest_first {
        let mut start = items.len();
        let mut bytes = 0;
        for index in (0..items.len()).rev() {
            if bytes + items[index].bytes > HISTORY_TURN_BYTES {
                break;
            }
            bytes += items[index].bytes;
            start = index;
        }
        let mut kept = start;
        while kept < items.len() {
            match read.batch_end(branch, items[kept - 1].sequence).await {
                Ok(()) => return Ok(kept..items.len()),
                Err(AgentError::InvalidInput(_)) => kept += 1,
                Err(error) => return Err(history_error(error)),
            }
        }
        return Ok(first..items.len());
    }
    let mut end = 0;
    let mut bytes = 0;
    for item in items {
        if bytes + item.bytes > HISTORY_TURN_BYTES {
            break;
        }
        bytes += item.bytes;
        end += 1;
    }
    if end <= first {
        return Ok(0..first);
    }
    let mut kept = end - 1;
    loop {
        match read.batch_end(branch, items[kept].sequence).await {
            Ok(()) => return Ok(0..kept + 1),
            Err(AgentError::InvalidInput(_)) => kept -= 1,
            Err(error) => return Err(history_error(error)),
        }
    }
}

async fn batch_end_from(
    read: &HistoryRead<'_>,
    branch: &str,
    items: &[HistoryItem],
    start: usize,
) -> Result<usize, RpcError> {
    let mut end = start;
    loop {
        match read.batch_end(branch, items[end].sequence).await {
            Ok(()) => return Ok(end + 1),
            Err(AgentError::InvalidInput(_)) => end += 1,
            Err(error) => return Err(history_error(error)),
        }
    }
}

async fn forward_page(
    read: &HistoryRead<'_>,
    branch: &str,
    after: u64,
    limit: usize,
    through: u64,
    display: bool,
) -> Result<wire::HistoryResult, RpcError> {
    if after > 0 {
        read.batch_end(branch, after).await.map_err(history_error)?;
    }
    read.batch_end(branch, through)
        .await
        .map_err(history_error)?;
    let mut end = after.saturating_add(limit as u64).min(through);
    while end < through && end > after {
        match read.batch_end(branch, end).await {
            Ok(()) => break,
            Err(AgentError::InvalidInput(_)) => end += 1,
            Err(error) => return Err(history_error(error)),
        }
    }
    let mut resolver = IdentityResolver::new(after + 1);
    let items = if end > after {
        window_items(read, branch, after + 1, end, display, true, &mut resolver).await?
    } else {
        Vec::new()
    };
    let keep = bounded_batches(read, branch, &items, false).await?;
    let next_after = keep
        .end
        .checked_sub(1)
        .map_or(after, |last| items[last].sequence);
    Ok(wire::HistoryResult {
        events: items
            .into_iter()
            .take(keep.end)
            .filter_map(|item| item.event)
            .collect(),
        through,
        next_after,
        done: next_after == through,
        next_before: None,
        turn_start: None,
    })
}

async fn history_window(
    read: &HistoryRead<'_>,
    branch: &str,
    mut items: Vec<HistoryItem>,
    through: u64,
    turn: crate::storage::TurnWindow,
) -> Result<wire::HistoryResult, RpcError> {
    let keep = bounded_batches(read, branch, &items, true).await?;
    let kept = items.split_off(keep.start);
    let next_before = kept.first().map(|item| item.sequence);
    let next_after = kept.last().map_or(through, |item| item.sequence);
    let done = next_before.is_none_or(|sequence| sequence <= turn.window_start);
    Ok(wire::HistoryResult {
        events: kept.into_iter().filter_map(|item| item.event).collect(),
        through,
        next_after,
        done,
        next_before,
        turn_start: turn.turn_start,
    })
}

async fn batch_begin(
    read: &HistoryRead<'_>,
    branch: &str,
    items: &[HistoryItem],
    end: usize,
) -> Result<usize, RpcError> {
    let mut begin = end - 1;
    while begin > 0 {
        match read.batch_end(branch, items[begin - 1].sequence).await {
            Ok(()) => break,
            Err(AgentError::InvalidInput(_)) => begin -= 1,
            Err(error) => return Err(history_error(error)),
        }
    }
    Ok(begin)
}
