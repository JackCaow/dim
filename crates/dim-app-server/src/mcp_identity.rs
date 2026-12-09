use dim_agent_capabilities::prompt_state::PromptSnapshot;
use dim_agent_capabilities::tool_registry::ToolRegistry;
use dim_agent_runtime::Session;
use dim_agent_types::{McpToolIdentity, ToolDefinition};
use std::{collections::HashMap, sync::Arc};

pub(crate) type ToolIdentities = HashMap<String, McpToolIdentity>;

pub(crate) fn from_definitions(tools: &[ToolDefinition]) -> ToolIdentities {
    tools
        .iter()
        .filter_map(|tool| {
            let identity = McpToolIdentity::from_metadata(tool.metadata.as_ref())?;
            Some((tool.name.clone(), identity))
        })
        .collect()
}

pub(crate) fn live(session: &Session, branch: &str) -> Option<Arc<ToolIdentities>> {
    if let Ok(Some(snapshot)) = session
        .line(branch)
        .map(|owner| owner.get::<PromptSnapshot>())
        && let Some(configuration) = snapshot.configuration
    {
        return Some(Arc::new(
            configuration
                .tools
                .as_deref()
                .map(from_definitions)
                .unwrap_or_default(),
        ));
    }
    let registry = session.session_service::<ToolRegistry>().ok()?;
    Some(Arc::new(from_definitions(&registry.declarations().tools)))
}

pub(crate) fn identity(
    identities: Option<&Arc<ToolIdentities>>,
    name: &str,
) -> Option<McpToolIdentity> {
    identities?.get(name).cloned()
}
