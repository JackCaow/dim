use crate::{
    error::EventHubError,
    model::{
        DeclareRequest, ListSubscriptionsRequest, SourcesReply, SubscribeReply, SubscribeRequest,
        SubscriptionsReply, UnsubscribeRequest, validate_declaration,
    },
    state::InstanceState,
    store::{Store, Subscription},
};
use dim_app_server::{SessionRequest, Sessions};
use rutis::Ctx;
use std::sync::Arc;
use tokio_util::sync::CancellationToken;

pub(crate) struct Shared {
    pub(crate) ctx: Ctx,
    pub(crate) activity: Arc<dim_app_server::ProcessActivity>,
    pub(crate) sessions: Arc<Sessions>,
    pub(crate) state: Arc<InstanceState>,
    pub(crate) store: Arc<Store>,
    pub(crate) stop: CancellationToken,
}

impl Shared {
    pub(crate) async fn declare(
        &self,
        ctx: &Ctx,
        request: DeclareRequest,
    ) -> Result<(), EventHubError> {
        if self.stop.is_cancelled() {
            return Err(EventHubError::service_reloading("EventHub is closing"));
        }
        validate_declaration(&request)?;
        self.state.catalog().declare(ctx, &request)
    }

    pub(crate) fn sources(&self) -> SourcesReply {
        SourcesReply {
            sources: self.state.catalog().report(),
        }
    }

    pub(crate) fn subscriptions(&self, request: ListSubscriptionsRequest) -> SubscriptionsReply {
        let subscriptions: Vec<Subscription> = self
            .store
            .read()
            .into_iter()
            .filter(|subscription| {
                request
                    .session_id
                    .as_deref()
                    .is_none_or(|session_id| subscription.target.session_id == session_id)
            })
            .collect();
        SubscriptionsReply { subscriptions }
    }

    pub(crate) async fn default_branch(&self, session_id: &str) -> Result<String, EventHubError> {
        self.sessions
            .default_branch_id(SessionRequest {
                session_id: session_id.to_owned(),
            })
            .await
            .into_result()
            .map(|reply| reply.default_branch_id)
            .map_err(EventHubError::from_sessions)
    }

    pub(crate) async fn remove_session(&self, session_id: &str) {
        let _session = self.state.session_lock(session_id).await;
        let target = session_id.to_owned();
        let result = self
            .store
            .change(move |document| {
                let before = document.subscriptions.len();
                document
                    .subscriptions
                    .retain(|subscription| subscription.target.session_id != target);
                Ok((document.subscriptions.len() != before, ()))
            })
            .await;
        if let Err(error) = result {
            tracing::warn!(%error, session_id, "EventHub could not remove a deleted Session's subscriptions");
        }
    }

    pub(crate) async fn session_deleted(&self, session_id: &str) {
        self.remove_session(session_id).await;
    }

    pub(crate) async fn subscribe(
        self: &Arc<Self>,
        request: SubscribeRequest,
    ) -> Result<SubscribeReply, EventHubError> {
        if self.stop.is_cancelled() {
            return Err(EventHubError::service_reloading("EventHub is closing"));
        }
        dim_app_server::ProcessActivity::keep_typed(&self.activity, &self.ctx, || {
            crate::subscribe::subscribe(self, request)
        })
        .await
        .map_err(admission_error)?
    }

    pub(crate) async fn unsubscribe(
        self: &Arc<Self>,
        request: UnsubscribeRequest,
    ) -> Result<(), EventHubError> {
        if self.stop.is_cancelled() {
            return Err(EventHubError::service_reloading("EventHub is closing"));
        }
        dim_app_server::ProcessActivity::keep_typed(&self.activity, &self.ctx, || {
            crate::subscribe::unsubscribe(self, &request.session_id, &request.subscription_id)
        })
        .await
        .map_err(admission_error)?
    }
}

pub(crate) fn admission_error(error: dim_app_server::ProcessActivityError) -> EventHubError {
    match error {
        dim_app_server::ProcessActivityError::Paused { message } => {
            EventHubError::service_reloading(message)
        }
        dim_app_server::ProcessActivityError::Cancelled { message } => {
            EventHubError::cancelled(message)
        }
        dim_app_server::ProcessActivityError::WorkFailed { message, .. } => {
            EventHubError::failed(message)
        }
    }
}
