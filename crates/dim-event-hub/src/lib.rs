mod catalog;
mod error;
mod face;
mod hub;
mod model;
mod publish;
mod session;
mod state;
mod store;
mod subscribe;
mod text;

use dim_agent_runtime::{AgentBuilder, Names, PartRegistry, PartScope};
use dim_app_server::{ProcessActivity, Sessions};
pub use face::EventHub;
use hub::Shared;
use rutis::Ctx;
use rutis::host::{BoxFuture, CtxHost, DynPlugin, Effect, Key, TypeKey};
use std::sync::Arc;

pub use catalog::{SourceReport, TypeReport};
pub use error::EventHubError;
pub use model::{
    DeclareRequest, ListSubscriptionsRequest, Origin, PublishRequest, SourcesReply, SubscribeReply,
    SubscribeRequest, SubscribeTarget, SubscriptionsReply, ToTarget, TypeDeclaration,
    UnsubscribeRequest,
};
pub use publish::{Delivery, FailedCode, GoneCode, Receipt};
pub use state::InstanceState;
pub use store::{GuideRecord, LastFailure, SUBSCRIPTIONS_FILE, Subscription};
pub use text::{ENTRY, EventHubTexts};

#[derive(Debug, serde::Serialize, serde::Deserialize)]
pub struct Ready;
impl rutis::Event for Ready {
    const NAME: &'static str = "eventhub/ready";
    type Value = ();
}

struct ReadyAnnouncer {
    hub: Key<EventHub>,
}

impl DynPlugin for ReadyAnnouncer {
    fn name(&self) -> &str {
        "eventhub-ready"
    }
    fn injects(&self) -> Vec<TypeKey> {
        vec![self.hub.erase()]
    }
    fn apply<'a>(&'a self, ctx: &'a Ctx) -> BoxFuture<'a, rutis::Result<Effect>> {
        Box::pin(async move {
            if let Err(error) = ctx.parallel(Ready).await {
                tracing::warn!(%error, "EventHub could not announce that it is ready");
            }
            Ok(Effect::Done)
        })
    }
}

pub fn install(builder: &mut AgentBuilder) {
    install_with(builder, EventHubTexts::default());
}

pub fn install_with(builder: &mut AgentBuilder, texts: EventHubTexts) {
    dim_agent_runtime::names::register::<EventHub>(builder.catalog_mut(), None);
    builder
        .catalog_mut()
        .register_shared(dim_agent_runtime::names::name_of::<EventHub>());
    let texts = Arc::new(texts);
    let state = Arc::new(InstanceState::default());
    let host_state = state.clone();
    builder.plugin(move |names| {
        Ok(Box::new(EventHubAdmissionHost {
            activity: names.key()?,
            state: host_state.clone(),
        }) as Box<dyn DynPlugin>)
    });
    builder.optional_plugin(move |names| {
        Ok(
            Box::new(EventHubPlugin::new(names, texts.clone(), state.clone())?)
                as Box<dyn DynPlugin>,
        )
    });
}

struct EventHubAdmissionHost {
    activity: Key<ProcessActivity>,
    state: Arc<InstanceState>,
}

impl DynPlugin for EventHubAdmissionHost {
    fn name(&self) -> &str {
        "EventHubAdmissionHost"
    }
    fn injects(&self) -> Vec<TypeKey> {
        vec![self.activity.erase()]
    }
    fn apply<'a>(&'a self, ctx: &'a Ctx) -> BoxFuture<'a, rutis::Result<Effect>> {
        Box::pin(async move {
            let _ = ctx.require_at(&self.activity)?;
            self.state.set_admission_ctx(ctx.clone());
            let state = self.state.clone();
            ctx.effect(move || async move {
                state.clear_admission_ctx();
                Ok(())
            })?;
            Ok(Effect::Done)
        })
    }
}

pub struct EventHubPlugin {
    files: Key<dim_app_server::plugin_files::PluginFiles>,
    sessions: Key<Sessions>,
    parts: Key<PartRegistry>,
    hub: Key<EventHub>,
    activity: Key<ProcessActivity>,
    state: Arc<InstanceState>,
    texts: Arc<EventHubTexts>,
}

impl EventHubPlugin {
    pub fn new(
        names: &Names<'_>,
        texts: Arc<EventHubTexts>,
        state: Arc<InstanceState>,
    ) -> rutis::Result<Self> {
        Ok(Self {
            files: names.key()?,
            sessions: names.key()?,
            parts: names.key()?,
            hub: names.key()?,
            activity: names.key()?,
            state,
            texts,
        })
    }
}

impl DynPlugin for EventHubPlugin {
    fn name(&self) -> &str {
        "eventhub"
    }
    fn injects(&self) -> Vec<TypeKey> {
        vec![
            self.files.erase(),
            self.sessions.erase(),
            self.parts.erase(),
            self.activity.erase(),
        ]
    }
    fn apply<'a>(&'a self, ctx: &'a Ctx) -> BoxFuture<'a, rutis::Result<Effect>> {
        Box::pin(async move {
            let files = ctx.require_at(&self.files)?;
            let sessions = ctx.require_at(&self.sessions)?;
            let store = Arc::new(store::Store::new(files, self.state.clone()));
            store.reload().await.map_err(|error| {
                rutis::Error::from(rutis::host::ErrorKind::PluginFailed(
                    format!("event hub subscriptions: {error}").into(),
                ))
            })?;
            let shared = Arc::new(Shared {
                ctx: ctx.clone(),
                activity: ctx.require_at(&self.activity)?,
                sessions: sessions.clone(),
                state: self.state.clone(),
                store,
                stop: ctx.cancellation_token(),
            });
            ctx.provide_as::<EventHub>(Arc::new(EventHub::new(shared.clone())))?;
            {
                let shared = shared.clone();
                let reconciliation = tokio::spawn(publish::reconcile(shared));
                ctx.effect(move || async move {
                    reconciliation.await.map_err(|error| {
                        rutis::Error::from(rutis::host::ErrorKind::PluginFailed(
                            error.to_string().into(),
                        ))
                    })?;
                    Ok(())
                })?;
            }
            {
                let shared = shared.clone();
                ctx.listen::<dim_app_server::SessionDeleted>()
                    .on(move |event, _| {
                        let shared = shared.clone();
                        let session_id = event.session_id.clone();
                        async move {
                            shared.session_deleted(&session_id).await;
                            Ok(None)
                        }
                    })?;
            }
            let texts = self.texts.clone();
            ctx.require_at(&self.parts)?.register(
                ctx,
                PartScope::Session,
                "EventHubSession",
                move |mount| {
                    Ok(Some(Box::new(crate::session::EventHubSession::new(
                        mount.names,
                        texts.clone(),
                    )?)))
                },
            )?;
            ctx.plugin(ReadyAnnouncer {
                hub: self.hub.clone(),
            });
            Ok(Effect::Done)
        })
    }
}
