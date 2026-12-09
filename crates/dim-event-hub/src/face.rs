use crate::{
    error::EventHubError,
    hub::Shared,
    model::{
        DeclareRequest, ListSubscriptionsRequest, PublishRequest, SourcesReply, SubscribeReply,
        SubscribeRequest, SubscriptionsReply, UnsubscribeRequest,
    },
    publish::Receipt,
};
use rutis::Ctx;
use std::sync::Arc;

pub struct EventHub {
    shared: Arc<Shared>,
}

impl EventHub {
    pub(crate) fn new(shared: Arc<Shared>) -> Self {
        Self { shared }
    }
}

#[rutis::service]
impl EventHub {
    pub async fn declare(
        &self,
        caller: &Ctx,
        request: DeclareRequest,
    ) -> Result<(), EventHubError> {
        self.shared.declare(caller, request).await
    }

    pub async fn publish(
        &self,
        caller: &Ctx,
        request: PublishRequest,
    ) -> Result<Receipt, EventHubError> {
        crate::publish::publish(self.shared.clone(), caller, request).await
    }

    pub fn sources(&self) -> SourcesReply {
        self.shared.sources()
    }

    pub async fn subscribe(
        &self,
        request: SubscribeRequest,
    ) -> Result<SubscribeReply, EventHubError> {
        self.shared.subscribe(request).await
    }

    pub async fn unsubscribe(&self, request: UnsubscribeRequest) -> Result<(), EventHubError> {
        self.shared.unsubscribe(request).await
    }

    pub fn list(&self, request: ListSubscriptionsRequest) -> SubscriptionsReply {
        self.shared.subscriptions(request)
    }
}
