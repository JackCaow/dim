use crate::{
    face::EventHub,
    model::{
        ListSubscriptionsRequest, Origin, SubscribeRequest, SubscribeTarget, UnsubscribeRequest,
    },
    text::EventHubTexts,
};
use dim_agent_capabilities::{
    host::{HostFuture, ToolExecutionContext},
    prompt_guide::{GuideEntries, GuideEntry, GuideScope},
    tool_registry::{ToolContribution, ToolHandler, ToolRegistry, definition},
};
use dim_agent_runtime::{Names, SessionScope};
use dim_agent_types::{InputMode, ToolCall, ToolDefinition, ToolResult, ToolSource};
use rutis::Ctx;
use rutis::host::{BoxFuture, CtxHost, DynPlugin, Effect, Key, TypeKey};
use serde::Deserialize;
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::sync::Arc;
use tokio_util::sync::CancellationToken;

const UNLOADING_BEFORE_CALL: &str = "tool provider generation is unloading; this call was not made. The tool is offered again once its provider is active; a later request uses the current provider.";
const CANCELLED_BEFORE_HANDOVER: &str = "events: cancelled before handover";
const UNLOADING_AFTER_CALL: &str = "tool provider generation is unloading; this call may already have taken effect. Check the operation's state before repeating it with the current provider.";

fn declaration(description: &str) -> ToolDefinition {
    let mut tool = definition(
        "events",
        description,
        json!({
            "type": "object",
            "required": ["action"],
            "additionalProperties": false,
            "properties": {
                "action": {
                    "type": "string",
                    "enum": ["sources", "subscribe", "unsubscribe", "list"]
                },
                "types": {
                    "type": "array",
                    "items": {"type": "string"},
                    "minItems": 1,
                    "maxItems": 16
                },
                "match": {
                    "type": "object",
                    "additionalProperties": {"type": "string"},
                    "maxProperties": 16
                },
                "mode": {"type": "string", "enum": ["queue", "steer", "append"]},
                "branchId": {"type": "string"},
                "subscriptionId": {"type": "string"}
            }
        }),
    );
    tool.source = ToolSource::Extension;
    tool.risk = Some("session".into());
    tool
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct EventsArgs {
    action: Action,
    #[serde(default)]
    types: Option<Vec<String>>,
    #[serde(default, rename = "match")]
    matches: Option<BTreeMap<String, String>>,
    #[serde(default)]
    mode: Option<InputMode>,
    #[serde(default)]
    branch_id: Option<String>,
    #[serde(default)]
    subscription_id: Option<String>,
}

#[derive(Clone, Copy, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
enum Action {
    Sources,
    Subscribe,
    Unsubscribe,
    List,
}

impl Action {
    fn name(self) -> &'static str {
        match self {
            Self::Sources => "sources",
            Self::Subscribe => "subscribe",
            Self::Unsubscribe => "unsubscribe",
            Self::List => "list",
        }
    }
}

impl EventsArgs {
    fn only(&self, allowed: &[&str]) -> Result<(), crate::EventHubError> {
        let present = [
            ("types", self.types.is_some()),
            ("match", self.matches.is_some()),
            ("mode", self.mode.is_some()),
            ("branchId", self.branch_id.is_some()),
            ("subscriptionId", self.subscription_id.is_some()),
        ];
        let extra: Vec<&str> = present
            .into_iter()
            .filter(|(name, present)| *present && !allowed.contains(name))
            .map(|(name, _)| name)
            .collect();
        if extra.is_empty() {
            return Ok(());
        }
        Err(crate::EventHubError::invalid_params(format!(
            "{} does not take {}",
            self.action.name(),
            extra.join(", ")
        )))
    }
}

pub struct EventHubSession {
    guide: Key<GuideEntries>,
    tools: Key<ToolRegistry>,
    identity: Key<SessionScope>,
    hub: Key<EventHub>,
    texts: Arc<EventHubTexts>,
}

impl EventHubSession {
    pub fn new(names: &Names<'_>, texts: Arc<EventHubTexts>) -> rutis::Result<Self> {
        Ok(Self {
            guide: names.key()?,
            tools: names.key()?,
            identity: names.key()?,
            hub: names.key()?,
            texts,
        })
    }
}

impl DynPlugin for EventHubSession {
    fn name(&self) -> &str {
        "EventHubSession"
    }
    fn injects(&self) -> Vec<TypeKey> {
        vec![
            self.guide.erase(),
            self.tools.erase(),
            self.identity.erase(),
            self.hub.erase(),
        ]
    }
    fn apply<'a>(&'a self, ctx: &'a Ctx) -> BoxFuture<'a, rutis::Result<Effect>> {
        Box::pin(async move {
            let identity = ctx.require_at(&self.identity)?;
            ctx.require_at(&self.guide)?.register(
                ctx,
                GuideScope::Session,
                GuideEntry {
                    markers: vec!["dim-event".into(), "dim-event-guide".into()],
                    order: 130,
                    text: self.texts.entry.clone(),
                },
            )?;
            let tools = ctx.require_at(&self.tools)?;
            ToolRegistry::register_contribution(
                &tools,
                ctx,
                ToolContribution {
                    definition: declaration(&self.texts.tool),
                    handler: Arc::new(EventsTool {
                        hub: ctx.require_at(&self.hub)?,
                        session_id: identity.session_id().clone(),
                        closing: ctx.cancellation_token(),
                    }),
                },
            )?;
            Ok(Effect::Done)
        })
    }
}

struct EventsTool {
    hub: Arc<EventHub>,
    session_id: String,
    closing: CancellationToken,
}

impl EventsTool {
    fn sources(&self, args: &EventsArgs) -> Result<String, crate::EventHubError> {
        args.only(&[])?;
        Ok(render(&self.hub.sources()))
    }

    async fn subscribe(
        &self,
        args: &EventsArgs,
        branch_id: &str,
    ) -> Result<String, crate::EventHubError> {
        args.only(&["types", "match", "mode", "branchId"])?;
        let reply = self
            .hub
            .subscribe(SubscribeRequest {
                origin: Origin::Tool,
                types: args.types.clone().unwrap_or_default(),
                matches: args.matches.clone(),
                target: SubscribeTarget {
                    session_id: self.session_id.clone(),
                    branch_id: Some(branch_id.to_owned()),
                },
                mode: args.mode,
            })
            .await?;
        Ok(render(&reply))
    }

    async fn unsubscribe(&self, args: &EventsArgs) -> Result<String, crate::EventHubError> {
        args.only(&["subscriptionId"])?;
        let Some(subscription_id) = args.subscription_id.as_deref() else {
            return Err(crate::EventHubError::invalid_params(
                "unsubscribe needs a subscriptionId",
            ));
        };
        self.hub
            .unsubscribe(UnsubscribeRequest {
                session_id: self.session_id.clone(),
                subscription_id: subscription_id.to_owned(),
            })
            .await?;
        Ok("{}".into())
    }

    fn list(&self, args: &EventsArgs) -> Result<String, crate::EventHubError> {
        args.only(&[])?;
        Ok(render(&self.hub.list(ListSubscriptionsRequest {
            session_id: Some(self.session_id.clone()),
        })))
    }
}

fn render(reply: &impl serde::Serialize) -> String {
    serde_json::to_string(reply).expect("an eventHub reply serializes")
}

impl ToolHandler for EventsTool {
    fn risk(&self, call: &ToolCall) -> Option<&'static str> {
        matches!(
            call.input.get("action").and_then(Value::as_str),
            Some("subscribe" | "unsubscribe")
        )
        .then_some("persistent_configuration")
    }
    fn execute(
        &self,
        call: ToolCall,
        context: ToolExecutionContext,
        cancel: CancellationToken,
    ) -> HostFuture<'_, ToolResult> {
        Box::pin(async move {
            if self.closing.is_cancelled() {
                return Ok(ToolResult::error(UNLOADING_BEFORE_CALL));
            }
            let args: EventsArgs = match serde_json::from_value(Value::Object(call.input)) {
                Ok(args) => args,
                Err(error) => {
                    return Ok(refusal(crate::EventHubError::invalid_params(
                        error.to_string(),
                    )));
                }
            };
            if self.closing.is_cancelled() {
                return Ok(ToolResult::error(UNLOADING_BEFORE_CALL));
            }
            if cancel.is_cancelled() {
                return Ok(ToolResult::error(CANCELLED_BEFORE_HANDOVER));
            }
            let outcome = match args.action {
                Action::Sources => self.sources(&args),
                Action::Subscribe => {
                    let branch = args
                        .branch_id
                        .clone()
                        .unwrap_or_else(|| context.branch_id.clone());
                    self.subscribe(&args, &branch).await
                }
                Action::Unsubscribe => self.unsubscribe(&args).await,
                Action::List => self.list(&args),
            };
            if self.closing.is_cancelled() {
                return Ok(ToolResult::error(UNLOADING_AFTER_CALL));
            }
            Ok(match outcome {
                Ok(reply) => ToolResult::text(reply),
                Err(error) => refusal(error),
            })
        })
    }
}

fn refusal(error: crate::EventHubError) -> ToolResult {
    ToolResult::error(format!("{}: {}", error.code(), error.message()))
}
