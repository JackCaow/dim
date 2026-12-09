use crate::storage::SessionStore;
use dim_agent_capabilities::{
    methods::{Interruption, MethodCall, MethodDecl, RpcError, SessionMethods, params},
    tool_registry::ToolRegistry,
};
use dim_agent_runtime::{Names, ToolMode};
use rutis::host::{BoxFuture, CtxHost, DynPlugin, Effect, Key, TypeKey};
use rutis::{Ctx, Error};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::sync::Arc;

pub(crate) const NAMESPACE: &str = "session.tool_mode";
const FAILED: &str = "tool_mode_failed";

pub(crate) struct SessionToolModePlugin {
    tools: Key<ToolRegistry>,
    methods: Key<SessionMethods>,
    store: Option<Key<SessionStore>>,
}
impl SessionToolModePlugin {
    pub(crate) fn new(names: &Names<'_>, stored: bool) -> Result<Self, Error> {
        Ok(Self {
            tools: names.key()?,
            methods: names.key()?,
            store: stored.then(|| names.key()).transpose()?,
        })
    }
}
impl DynPlugin for SessionToolModePlugin {
    fn name(&self) -> &str {
        "SessionToolMode"
    }
    fn injects(&self) -> Vec<TypeKey> {
        let mut injects = vec![self.tools.erase(), self.methods.erase()];
        if let Some(store) = &self.store {
            injects.push(store.erase());
        }
        injects
    }
    fn apply<'a>(&'a self, ctx: &'a Ctx) -> BoxFuture<'a, rutis::Result<Effect>> {
        Box::pin(async move {
            let tools = ctx.require_at(&self.tools)?;
            let methods = ctx.require_at(&self.methods)?;
            let store = match &self.store {
                Some(key) => Some(ctx.require_at(key)?),
                None => None,
            };
            let gate = Arc::new(tokio::sync::Mutex::new(()));
            SessionMethods::register_handler(
                &methods,
                ctx,
                NAMESPACE,
                vec![
                    MethodDecl::new("session.tool_mode.get", false, Interruption::Report),
                    MethodDecl::new("session.tool_mode.update", true, Interruption::Report),
                ],
                Arc::new(move |call, _cancel, _| {
                    let tools = tools.clone();
                    let store = store.clone();
                    let gate = gate.clone();
                    let MethodCall { method, params, .. } = call;
                    Box::pin(async move {
                        match method.as_str() {
                            "session.tool_mode.get" => Ok(value(&tools)),
                            _ => change(&tools, &gate, store.as_deref(), params).await,
                        }
                    })
                }),
            )?;
            Ok(Effect::Done)
        })
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct ModeValue {
    mode: ToolMode,
    effective: ToolMode,
}

fn value(tools: &ToolRegistry) -> Value {
    serde_json::to_value(ModeValue {
        mode: tools.mode(),
        effective: tools.effective_mode(),
    })
    .expect("the tool mode reply is valid JSON")
}

async fn change(
    tools: &ToolRegistry,
    gate: &tokio::sync::Mutex<()>,
    store: Option<&SessionStore>,
    input: Value,
) -> Result<Value, RpcError> {
    #[derive(Deserialize)]
    #[serde(rename_all = "camelCase", deny_unknown_fields)]
    struct Params {
        session_id: String,
        mode: ToolMode,
    }
    let Params { session_id, mode } = params(input)?;
    let _gate = gate.lock().await;
    if let Some(store) = store {
        store
            .set_session_tool_mode(&session_id, mode)
            .await
            .map_err(|error| RpcError::app(-32000, FAILED, error.to_string()))?;
    }
    tools
        .set_mode(mode)
        .map_err(|error| RpcError::app(-32000, FAILED, error.to_string()))?;
    Ok(value(tools))
}
