use super::*;
use dim_agent_runtime::{
    QueryFilter, QueryOperand, QueryOutput, QueryPage, QueryPick, QuerySelect, QuerySpec,
    TimelineQuery, TimelineQueryScope,
};
use std::num::NonZeroU64;

pub(crate) async fn read_configuration(
    timeline: &Timeline,
    through: u64,
    reference: Option<&PromptReference>,
) -> Result<Option<ContextConfiguredData>> {
    let field = |path: &str, value: &str| QueryFilter::In {
        value: QueryOperand::Field { path: path.into() },
        values: vec![value.into()],
    };
    let mut conditions = vec![field("kind", "context/configured")];
    if let Some(reference) = reference {
        conditions.extend([
            field("data.timeline", &reference.timeline),
            field("data.revision", &reference.revision),
        ]);
    }
    let found = timeline
        .query(TimelineQuery {
            scope: TimelineQueryScope::Chain,
            from: None,
            through: Some(through),
            include_publishing: false,
            query: QuerySpec {
                filter: Some(QueryFilter::And { conditions }),
                select: QuerySelect::Events,
                group_by: vec![],
                pick: Some(QueryPick::Last),
                order_by: vec![],
            },
            page: Some(QueryPage {
                limit: NonZeroU64::MIN,
                after: None,
            }),
        })
        .await?;
    let QueryOutput::Events { events } = found.result else {
        unreachable!("configuration query selects events");
    };
    Ok(events.first().map(|row| match &row.event.kind {
        EventKind::ContextConfigured(data) => data.clone(),
        _ => unreachable!("configuration query selects adopted configuration"),
    }))
}

impl InputQueue {
    pub(super) fn authorize(
        self: &Arc<Self>,
        id: String,
        policy: IosExecutionPolicy,
        cancel: CancellationToken,
    ) {
        let owner = self.clone();
        self.tasks.spawn(async move {
            let work = async {
                if !owner.branch.activated().await {
                    return;
                }
                let result = owner.authorize_model(policy, &cancel).await;
                if let Err(error) = owner.finish_authorization(id, &cancel, result) {
                    owner.dispatcher.fail(error.into());
                }
            };
            tokio::select! {
                biased;
                _ = owner.lifecycle.cancelled() => {},
                _ = owner.branch.closing() => {},
                _ = cancel.cancelled() => {},
                _ = work => {},
            }
        });
    }

    async fn authorize_model(
        &self,
        policy: IosExecutionPolicy,
        cancel: &CancellationToken,
    ) -> std::result::Result<IosInputExecution, InputDeletionReason> {
        use InputDeletionReason::{
            ExecutionAuthorizationDenied, ExecutionAuthorizationUnavailable,
        };
        let resolver = self
            .resolver
            .as_ref()
            .ok_or(ExecutionAuthorizationUnavailable)?;
        let adopted = read_configuration(&self.timeline, self.timeline.sequence(), None)
            .await
            .map_err(|_| ExecutionAuthorizationUnavailable)?
            .ok_or(ExecutionAuthorizationUnavailable)?;
        let mut request = ModelRequest::new(
            &adopted.settings.provider_id,
            &adopted.settings.model_id,
            vec![],
        );
        request.capability_snapshot = adopted.settings.capability_snapshot.clone();
        request.metadata = adopted.settings.metadata.clone();
        let metadata = request.metadata.get_or_insert_default();
        metadata.ios_execution_policies = vec![policy.clone()];
        metadata.session_id = Some(self.branch.identity().session_id);
        let request = Arc::new(request);
        let resolved = resolver
            .0
            .resolve(request.clone(), cancel.clone())
            .await
            .map_err(|_| ExecutionAuthorizationDenied)?;
        resolved
            .recovery
            .as_ref()
            .and_then(|credential| credential.authorize_attempt(&request, cancel.clone()))
            .ok_or(ExecutionAuthorizationUnavailable)?
            .await
            .map_err(|_| ExecutionAuthorizationDenied)?;
        Ok(IosInputExecution {
            configuration: PromptReference {
                timeline: adopted.timeline,
                revision: adopted.revision,
            },
            policy,
        })
    }

    fn finish_authorization(
        self: &Arc<Self>,
        id: String,
        cancel: &CancellationToken,
        result: std::result::Result<IosInputExecution, InputDeletionReason>,
    ) -> Result<()> {
        let mut state = self.state.lock().unwrap();
        if cancel.is_cancelled()
            || self.lifecycle.is_cancelled()
            || self.branch.is_ended()
            || !state
                .authorizing
                .as_ref()
                .is_some_and(|(pending, _)| pending == &id)
        {
            return Ok(());
        }
        state.authorizing = None;
        if !state.turn.is_idle() {
            return Ok(());
        }
        let index = state
            .entries
            .iter()
            .position(|entry| entry.id == id)
            .expect("authorizing input is queued");
        let decisions = match result {
            Ok(authorization) => {
                let EntryKind::Input { released, .. } = &mut state.entries[index].kind else {
                    unreachable!("authorizing entry is an input");
                };
                *released = true;
                state.turn = super::TurnSlot::Starting;
                vec![Decision::Apply(InputAppliedData {
                    input_id: id,
                    mode: Some(InputMode::Queue),
                    ios_execution: Some(authorization),
                })]
            }
            Err(reason) => {
                state.entries.remove(index);
                state.queued -= 1;
                let mut rejected = vec![Decision::RejectExecution(id, reason)];
                rejected.extend(state.release_next());
                rejected
            }
        };
        let (published, _) = self.write(decisions, self.timeline.sequence())?;
        self.publish(published, state.queued);
        Ok(())
    }
}
