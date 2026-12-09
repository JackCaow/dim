use crate::{
    host::{HostError, HostFuture, ToolExecutionContext},
    host_platform::{HostInfo, HostPlatform, ISOLATION_SUMMARY},
    shell_session::{CallContext, ShellCommandRequest},
    tool_registry::{ToolContribution, ToolHandler, ToolRegistry},
};
use dim_agent_runtime::{AgentBuilder, LineCall, Names, SessionScope};
use dim_agent_types::{ToolCall, ToolResult};
use rutis::Ctx;
use rutis::host::{BoxFuture, CtxHost, DynPlugin, Effect, Key, TypeKey};
use serde_json::json;
use std::sync::Arc;

fn execute_definition(platform: &HostInfo) -> dim_agent_types::ToolDefinition {
    let mut env_line = format!(
        "Environment: {}/{}",
        platform.os.node_platform(),
        platform.arch
    );
    if let Some(isolation) = ISOLATION_SUMMARY {
        env_line = format!("{env_line}\n{isolation}");
    }
    crate::tool_registry::definition(
        "execute",
        &format!(
            "{env_line}\n\nRun commands in a persistent shell. Working directory, environment variables, shell variables and background jobs persist across calls.\n\n- runInBackground returns a taskId and an output file path at once; the session wakes when the command completes.\n- If a command is still running at the timeout, the call returns its output so far with a taskId and an output file path. The command keeps running and occupies the shell; the session wakes when it completes.\n- While the shell is occupied, a call does not run its command: it waits up to timeoutMs for the running command and returns its new output.\n- In PowerShell, background commands run in a separate process: environment variables and the working directory are inherited, PowerShell variables and functions are not."
        ),
        json!({
            "type": "object",
            "properties": {
                "command": { "type": "string", "description": "Shell command to execute." },
                "runInBackground": { "type": "boolean", "description": "Run in background without waiting. Returns a taskId and an output file path; the session wakes when the command completes." },
                "timeoutMs": { "type": "number", "description": "Optional milliseconds to wait before returning; a command still running keeps running. Default 300000." }
            },
            "required": ["command"]
        }),
    )
}

struct ShellTool {
    scope: Arc<SessionScope>,
}

impl ToolHandler for ShellTool {
    fn execute(
        &self,
        call: ToolCall,
        context: ToolExecutionContext,
        cancel: tokio_util::sync::CancellationToken,
    ) -> HostFuture<'_, ToolResult> {
        Box::pin(async move {
            let input = call.input;
            let command = input
                .get("command")
                .and_then(serde_json::Value::as_str)
                .unwrap_or_default()
                .to_owned();
            let run_in_background = input
                .get("runInBackground")
                .and_then(serde_json::Value::as_bool)
                .unwrap_or(false);
            let timeout_ms = input
                .get("timeoutMs")
                .and_then(serde_json::Value::as_u64)
                .unwrap_or(300_000);
            let call_context = CallContext {
                turn_id: context.turn_id,
                request_id: context.request_id,
                call_id: call.id,
            };
            let request = ShellCommandRequest {
                command,
                context: call_context,
                timeout_ms,
                run_in_background,
            };
            let reply = tokio::select! {
                reply = self.scope.line_call(LineCall::new(
                    context.branch_id.clone(),
                    "shellSession",
                    "runCommand",
                    vec![serde_json::to_value(&request).expect("a shell request is data")],
                )) => reply.map_err(|error| HostError::failed(error.to_string()))?,
                _ = cancel.cancelled() => return Err(HostError::Cancelled("shell command cancelled".into())),
            };
            serde_json::from_value::<ToolResult>(reply.unwrap_or_default())
                .map_err(|error| HostError::failed(error.to_string()))
        })
    }
}

pub fn install(builder: &mut AgentBuilder) {
    builder.require_feature(
        dim_agent_runtime::Feature::new("ShellTools").session("ShellTools", |names| {
            Ok(Box::new(ShellToolsPlugin::new(names)?))
        }),
    );
}

pub struct ShellToolsPlugin {
    tools: Key<ToolRegistry>,
    platform: Key<HostPlatform>,
    scope: Key<SessionScope>,
}

impl ShellToolsPlugin {
    pub fn new(names: &Names<'_>) -> rutis::Result<Self> {
        Ok(Self {
            tools: names.key()?,
            platform: names.key()?,
            scope: names.key()?,
        })
    }
}

impl DynPlugin for ShellToolsPlugin {
    fn name(&self) -> &str {
        "ShellTools"
    }
    fn injects(&self) -> Vec<TypeKey> {
        vec![
            self.tools.erase(),
            self.platform.erase(),
            self.scope.erase(),
        ]
    }
    fn apply<'a>(&'a self, ctx: &'a Ctx) -> BoxFuture<'a, rutis::Result<Effect>> {
        Box::pin(async move {
            let tools = ctx.require_at(&self.tools)?;
            let platform = ctx.require_at(&self.platform)?;
            let host = platform
                .info()
                .await
                .map_err(|error| rutis::Error::msg(error.to_string()))?;
            let scope = ctx.require_at(&self.scope)?;
            let mut definition = execute_definition(&host);
            definition.risk = Some("execute_process".into());
            ToolRegistry::register_contribution(
                &tools,
                ctx,
                ToolContribution {
                    definition,
                    handler: Arc::new(ShellTool { scope }),
                },
            )?;
            Ok(Effect::Done)
        })
    }
}
