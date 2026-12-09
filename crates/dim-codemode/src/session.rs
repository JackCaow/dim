use crate::{CODEMODE_TOOL, branch::RunProgram};
use dim_agent_capabilities::{
    host::{HostError, HostFuture, ToolExecutionContext},
    tool_registry::{ToolContribution, ToolHandler, ToolRegistry, definition},
};
use dim_agent_runtime::{LineCall, Names, RouteError, SessionScope};
use dim_agent_types::{ToolCall, ToolResult, ToolSource};
use rutis::host::{BoxFuture, CtxHost, DynPlugin, Effect, Key, TypeKey};
use rutis::{Ctx, Error};
use serde::Deserialize;
use serde_json::json;
use std::sync::Arc;
use tokio_util::sync::CancellationToken;

const DESCRIPTION: &str = "Run a raw JavaScript async function body in a fresh context. Top-level await and return are supported.

Give every program a title: one short line, at most 20 characters, saying what it does. The transcript shows it instead of `Ran code`, so write it for the person watching.

tools.list() -> [{name, description}]
tools.describe(name) -> full declaration | undefined
tools.call(name, args) -> the whole tool result
  args is a JSON object.
  {content, structuredContent?, isError?, and other optional fields}: content is a string or content blocks, structuredContent is the tool's structured data; neither replaces the other.
  Return content unless you need the structured fields.
  A failed tool throws ToolCallError with code, message and optional data.
  Only the request's tools are callable; codemode is excluded.

No Node, filesystem, network, timers or console. The only host surface is `tools`.
Return a JSON-serializable value; undefined becomes null. Do not JSON.stringify.
The returned value becomes the outer result content, serialized as JSON.
Child results never enter the model context.";

pub struct CodeModeSessionPlugin {
    tools: Key<ToolRegistry>,
    identity: Key<SessionScope>,
}

impl CodeModeSessionPlugin {
    pub fn new(names: &Names<'_>) -> Result<Self, Error> {
        Ok(Self {
            tools: names.key()?,
            identity: names.key()?,
        })
    }
}

impl DynPlugin for CodeModeSessionPlugin {
    fn name(&self) -> &str {
        "CodeModeSession"
    }

    fn injects(&self) -> Vec<TypeKey> {
        vec![self.tools.erase(), self.identity.erase()]
    }

    fn apply<'a>(&'a self, ctx: &'a Ctx) -> BoxFuture<'a, rutis::Result<Effect>> {
        Box::pin(async move {
            let tools = ctx.require_at(&self.tools)?;
            let identity = ctx.require_at(&self.identity)?;
            ToolRegistry::register_contribution(
                &tools,
                ctx,
                ToolContribution {
                    definition: codemode_definition(),
                    handler: Arc::new(CodeModeTool { identity }),
                },
            )?;
            Ok(Effect::Done)
        })
    }
}

fn codemode_definition() -> dim_agent_types::ToolDefinition {
    let mut definition = definition(
        CODEMODE_TOOL,
        DESCRIPTION,
        json!({
            "type": "object",
            "properties": {
                "title": {
                    "type": "string",
                    "description": "One short line, at most 20 characters, saying what the program does; the transcript shows it instead of `Ran code`."
                },
                "code": {
                    "type": "string",
                    "minLength": 1,
                    "description": "Raw JavaScript async function body. Return a JSON-serializable value."
                }
            },
            "required": ["code"],
            "additionalProperties": false
        }),
    );
    definition.source = ToolSource::Extension;
    definition.risk = Some("session".into());
    definition
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct CodeModeInput {
    code: String,
    #[allow(
        dead_code,
        reason = "the call's Timeline input carries the label to clients; the handler never reads it"
    )]
    title: Option<String>,
}

struct CodeModeTool {
    identity: Arc<SessionScope>,
}

impl ToolHandler for CodeModeTool {
    fn execute(
        &self,
        call: ToolCall,
        context: ToolExecutionContext,
        cancel: CancellationToken,
    ) -> HostFuture<'_, ToolResult> {
        Box::pin(async move {
            if cancel.is_cancelled() {
                return Err(HostError::Cancelled("Code Mode program cancelled".into()));
            }
            let input: CodeModeInput =
                serde_json::from_value(serde_json::Value::Object(call.input)).map_err(|error| {
                    HostError::failed(format!("Invalid codemode arguments: {error}"))
                })?;
            let line = context.branch_id.clone();
            let request = RunProgram {
                outer_call_id: call.id,
                code: input.code,
                context,
            };
            let reply = self
                .identity
                .line_call(LineCall::new(
                    line,
                    "codeModeLine",
                    "run",
                    vec![serde_json::to_value(&request).expect("Code Mode request is data")],
                ))
                .await
                .map_err(routed)?;
            serde_json::from_value::<ToolResult>(reply.unwrap_or_default())
                .map_err(|error| HostError::failed(error.to_string()))
        })
    }
}

fn routed(error: RouteError) -> HostError {
    match error {
        RouteError::NoLine { .. } | RouteError::LineEnded { .. } | RouteError::NoService { .. } => {
            HostError::failed("Code Mode is not available on the calling line")
        }
        RouteError::Owner {
            code: Some(code),
            message,
            ..
        } if code == "cancelled" => HostError::Cancelled(message),
        RouteError::Owner { message, .. } => HostError::failed(message),
        other => HostError::failed(other.to_string()),
    }
}
