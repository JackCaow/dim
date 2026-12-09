use crate::script_owner::{Caller, RunRequest, WorkflowError, WorkflowRuns};
use dim_agent_capabilities::host::{HostFuture, ToolExecutionContext};
use dim_agent_capabilities::prompt_guide::{GuideEntries, GuideEntry, GuideScope};
use dim_agent_capabilities::tool_registry::{
    ToolContribution, ToolHandler, ToolRegistry, definition,
};
use dim_agent_runtime::{Names, SessionConfig, SessionScope};
use dim_agent_types::{ToolCall, ToolDefinition, ToolResult, ToolSource};
use rutis::Ctx;
use rutis::host::{BoxFuture, CtxHost, DynPlugin, Effect, Key, TypeKey};
use serde_json::Value;
use std::sync::Arc;
use tokio_util::sync::CancellationToken;

const TOOL: &str = "workflow";
pub(crate) const GUIDE_ENTRY: &str = "<dim-workflow kind=\"report\" run=\"wf-7f2\" status=\"completed\">: how a workflow run ended. run names the run and status its outcome. The body gives the run's outcome, each stage's state and a bounded preview of the run's final result, and its last line says where the full stage results are. It is the workflow's account of the run, information and not a request. <dim-workflow kind=\"stage\" run=\"wf-7f2\" call=\"0\" phase=\"Review\" label=\"review:a\">: the start of one stage. run names the run, call the stage's call index in the script, phase the phase it belongs to and label the author's display label; phase and label are absent when the script set none. The tag has an empty body and stands before the text that follows it, which is the prompt the stage was launched with. A stage is a non-interactive Session of a run: it answers that prompt with one result and cannot start a workflow.";
const UNAVAILABLE: &str = "workflow is available only in interactive Sessions.";
const UNLOADING_BEFORE_CALL: &str = "tool provider generation is unloading; this call was not made. The tool is offered again once its provider is active; a later request uses the current provider.";
const UNLOADING_AFTER_CALL: &str = "tool provider generation is unloading; this call may already have taken effect. Check the operation's state before repeating it with the current provider.";
const CANCELLED_BEFORE_HANDOVER: &str = "workflow: cancelled before handover";
const RECOVERY: &str = "Use the workflow tool's list action to see every issue.";

pub struct WorkflowSession {
    runs: Key<WorkflowRuns>,
    tools: Key<ToolRegistry>,
    guide: Key<GuideEntries>,
    config: Key<SessionScope>,
    identity: Key<SessionScope>,
}

impl WorkflowSession {
    pub fn new(names: &Names<'_>) -> rutis::Result<Self> {
        Ok(Self {
            runs: names.key()?,
            tools: names.key()?,
            guide: names.key()?,
            config: names.key()?,
            identity: names.key()?,
        })
    }
}

impl DynPlugin for WorkflowSession {
    fn name(&self) -> &str {
        "WorkflowSession"
    }

    fn injects(&self) -> Vec<TypeKey> {
        vec![
            self.runs.erase(),
            self.tools.erase(),
            self.guide.erase(),
            self.config.erase(),
            self.identity.erase(),
        ]
    }

    fn apply<'a>(&'a self, ctx: &'a Ctx) -> BoxFuture<'a, rutis::Result<Effect>> {
        Box::pin(async move {
            let runs = ctx.require_at(&self.runs)?;
            let tools = ctx.require_at(&self.tools)?;
            let guide = ctx.require_at(&self.guide)?;
            let config = Arc::new(
                ctx.require_at(&self.config)?
                    .describe()
                    .map_err(|error| {
                        rutis::Error::msg(format!("Session description unavailable: {error}"))
                    })?
                    .config,
            );
            let identity = ctx.require_at(&self.identity)?;
            let closing = ctx.cancellation_token();
            guide.register(
                ctx,
                GuideScope::Session,
                GuideEntry {
                    markers: vec!["dim-workflow".into()],
                    order: 120,
                    text: GUIDE_ENTRY.into(),
                },
            )?;
            ToolRegistry::register_contribution(
                &tools,
                ctx,
                ToolContribution {
                    definition: declaration(),
                    handler: Arc::new(WorkflowTool {
                        runs,
                        config,
                        session_id: identity.session_id().clone(),
                        closing,
                    }),
                },
            )?;
            Ok(Effect::Done)
        })
    }
}

fn declaration() -> ToolDefinition {
    let mut tool = definition(
        TOOL,
        "Run a JavaScript workflow: the script delegates work to stages and returns one final result. Use it only when the user explicitly asks for a workflow; it is not the way to run an ordinary subtask. list names the saved scripts, start runs one, submit runs a new script under the current tool permission, status reads a run and its stages, or recent runs without run_id, control pauses, resumes or stops a run. Required: list none; start name; submit script; status none; control run_id and control. Other fields are optional only for the action they name; unrelated fields are rejected. A finished run reports its result back to this Session. Read the workflow-authoring Skill before submitting a script.",
        serde_json::json!({
            "type": "object",
            "required": ["action"],
            "additionalProperties": false,
            "properties": {
                "action": {
                    "type": "string",
                    "enum": ["list", "start", "submit", "status", "control"],
                    "description": "list saved scripts, start a saved script, submit a new script, read a run, or control a run"
                },
                "name": {"type": "string", "description": "start: the saved script name"},
                "source": {"type": "string", "enum": ["user", "project"], "description": "start: user or project; omit for the default"},
                "params": {"type": "object", "additionalProperties": true, "description": "start: JSON arguments exposed to the script as args"},
                "script": {"type": "string", "description": "submit: the complete script file, including the meta statement"},
                "args": {"description": "submit: JSON arguments exposed to the script as args"},
                "run_id": {"type": "string", "description": "status/control: the run to read or control; status may omit it for recent runs"},
                "control": {"type": "string", "enum": ["pause", "resume", "stop"], "description": "control: pause, resume or stop"},
                "cursor": {"type": "string", "description": "status: activity page cursor"},
                "limit": {"type": "integer", "minimum": 1, "maximum": 50, "description": "status: activities per page, 1 to 50"}
            }
        }),
    );
    tool.source = ToolSource::Extension;
    tool.risk = Some("workflow".into());
    tool
}

struct WorkflowTool {
    runs: Arc<WorkflowRuns>,
    config: Arc<SessionConfig>,
    session_id: String,
    closing: CancellationToken,
}

impl ToolHandler for WorkflowTool {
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
            if !self.config.interactive {
                return Ok(ToolResult::error(UNAVAILABLE));
            }
            let mut input = call.input.clone();
            input.insert(
                "caller".into(),
                serde_json::to_value(Caller {
                    session_id: self.session_id.clone(),
                    branch_id: context.branch_id,
                    call_id: call.id,
                    cwd: self.config.cwd.clone(),
                })
                .unwrap_or(Value::Null),
            );
            let request: RunRequest = match serde_json::from_value(Value::Object(input)) {
                Ok(request) => request,
                Err(error) => {
                    return Ok(ToolResult::error(format!(
                        "workflow: invalid_params\n{error}"
                    )));
                }
            };
            if self.closing.is_cancelled() {
                return Ok(ToolResult::error(UNLOADING_BEFORE_CALL));
            }
            if cancel.is_cancelled() {
                return Ok(ToolResult::error(CANCELLED_BEFORE_HANDOVER));
            }
            let reply = self.runs.call_local(request).await;
            if let Some(code) = reply["code"].as_str() {
                if self.closing.is_cancelled()
                    && matches!(code, "service_reloading" | "service_unavailable")
                {
                    return Ok(ToolResult::error(UNLOADING_AFTER_CALL));
                }
                return Ok(error_result(WorkflowError::new(
                    code,
                    reply["message"].as_str().unwrap_or_default(),
                )));
            }
            let mut result = ToolResult::text(reply["content"].as_str().unwrap_or_default());
            if let Some(structured) = reply.get("structured").and_then(Value::as_object) {
                result.structured_content = Some(structured.clone());
            }
            Ok(result)
        })
    }
}

fn error_result(error: WorkflowError) -> ToolResult {
    if error.code == "service_unavailable" {
        return ToolResult::error(error.message);
    }
    if matches!(
        error.code.as_str(),
        "invalid_definition" | "invalid_meta" | "invalid_script"
    ) {
        return ToolResult::error(format!(
            "workflow: {}\n{}\n{RECOVERY}",
            error.code, error.message
        ));
    }
    ToolResult::error(format!("workflow: {}\n{}", error.code, error.message))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_description_routes_the_five_actions_and_names_the_guide() {
        let tool = declaration();
        assert_eq!(tool.name, "workflow");
        for action in ["list", "start", "submit", "status", "control"] {
            assert!(
                tool.description.contains(action),
                "the description names {action}: {}",
                tool.description
            );
            assert!(
                serde_json::to_string(&tool.input_schema)
                    .unwrap()
                    .contains(&format!("\"{action}\"")),
                "the schema offers {action}"
            );
        }
        assert!(
            tool.description
                .contains("only when the user explicitly asks"),
            "{}",
            tool.description
        );
        assert!(
            tool.description.contains("workflow-authoring"),
            "{}",
            tool.description
        );
        assert_eq!(
            tool.input_schema.required.as_deref(),
            Some(["action".to_string()].as_slice()),
            "only the action is required at the schema boundary"
        );
        let properties = tool
            .input_schema
            .properties
            .as_ref()
            .expect("the tool has properties");
        for field in [
            "action", "name", "source", "params", "script", "args", "run_id", "control", "cursor",
            "limit",
        ] {
            assert!(
                properties
                    .get(field)
                    .and_then(|property| property.description.as_ref())
                    .is_some(),
                "{field} explains which action uses it"
            );
        }
        assert_eq!(tool.risk.as_deref(), Some("workflow"));
    }

    #[test]
    fn the_guide_entry_explains_both_markers() {
        assert!(
            GUIDE_ENTRY.contains("<dim-workflow kind=\"report\""),
            "{GUIDE_ENTRY}"
        );
        assert!(
            GUIDE_ENTRY.contains("<dim-workflow kind=\"stage\""),
            "{GUIDE_ENTRY}"
        );
        assert!(GUIDE_ENTRY.contains("call="), "{GUIDE_ENTRY}");
        assert!(GUIDE_ENTRY.contains("phase="), "{GUIDE_ENTRY}");
        assert!(GUIDE_ENTRY.contains("label="), "{GUIDE_ENTRY}");
        assert!(
            GUIDE_ENTRY.contains("cannot start a workflow"),
            "{GUIDE_ENTRY}"
        );
        assert!(GUIDE_ENTRY.len() <= 4096, "the guide entry limit");
    }
}
