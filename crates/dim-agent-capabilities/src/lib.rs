pub mod adapters;
pub mod agent_loop;
pub mod approval;
pub mod auxiliary_model;
pub(crate) mod branch_input;
pub mod build;
pub mod compaction_settings;
pub mod context_block;
pub mod context_methods;
pub mod context_model;
mod context_policy;
pub mod context_preparation;
mod context_usage;
pub mod defaults;
pub mod environment_clients;
pub mod execution_settings;
pub mod file_access;
pub mod file_storage;
pub mod history;
pub mod hooks;
pub mod host;
pub mod host_platform;
pub mod images;
pub mod input_queue;
pub mod mcp_names;
pub mod methods;
pub mod model_provider;
pub mod narrative;
mod os_string;
mod output;
pub mod permission;
mod port_faces;
pub use port_faces::Empty;
pub mod prompt;
pub mod prompt_guide;
pub mod prompt_settings;
pub mod prompt_sources;
pub mod prompt_state;
pub mod prompt_suggestion;
pub mod provider_service;
pub mod recall;
pub mod session_broadcast;
pub mod session_grants;
pub mod settings;
pub mod shell_input;
pub mod shell_session;
pub mod shell_tools;
pub mod skill_settings;
pub mod skills;
pub mod steer;
pub mod summary_strategy;
pub mod timeline_tree;
pub mod timestamp;
pub mod tool_binding;
pub mod tool_executor;
pub mod tool_registry;
pub mod toolchain;
pub mod wait;
pub mod workspace_tools;

use dim_agent_runtime::PublicService;
pub fn register_names(builder: &mut dim_agent_runtime::AgentBuilder) {
    register_names_in(builder.catalog_mut());
}

pub fn catalog() -> dim_agent_runtime::names::ServiceCatalog {
    let mut catalog = dim_agent_runtime::names::catalog();
    register_names_in(&mut catalog);
    catalog
}

fn register_names_in(catalog: &mut dim_agent_runtime::names::ServiceCatalog) {
    use dim_agent_runtime::{
        BRANCH_GROUP, SESSION_GROUP,
        names::{name_of, register},
    };
    let session = Some(SESSION_GROUP);
    register::<timeline_tree::TimelineTree>(catalog, session);
    catalog.register_shared_instance("timelineTree", SESSION_GROUP);
    register::<tool_registry::ToolRegistry>(catalog, session);
    catalog.register_shared_instance("toolRegistry", SESSION_GROUP);
    register::<tool_registry::ToolSourcesView>(catalog, session);
    catalog.register_shared_instance("toolSourcesView", SESSION_GROUP);
    register::<history::HistoryRenderer>(catalog, session);
    register::<prompt_guide::GuideEntries>(catalog, session);
    catalog.register_shared_instance("guideEntries", SESSION_GROUP);
    register::<prompt_sources::PromptSources>(catalog, session);
    catalog.register_shared_instance("promptSources", SESSION_GROUP);
    register::<prompt_sources::SessionLanguage>(catalog, session);
    catalog.register_shared_instance("sessionLanguage", SESSION_GROUP);
    register::<host::PrepareModelHost>(catalog, session);
    register::<host::PrepareContextHost>(catalog, session);
    register::<host::ContextModelHost>(catalog, session);
    register::<host::CompactionStrategyHost>(catalog, session);
    register::<host::ToolHost>(catalog, session);
    catalog.register_shared_instance("toolHost", SESSION_GROUP);
    register::<permission::PermissionRules>(catalog, session);
    catalog.register_shared_instance(name_of::<permission::PermissionRules>(), SESSION_GROUP);
    register::<execution_settings::ExecutionSettings>(catalog, None);
    catalog.register_shared(name_of::<execution_settings::ExecutionSettings>());
    register::<prompt_settings::PromptSettings>(catalog, None);
    catalog.register_shared(name_of::<prompt_settings::PromptSettings>());
    register::<hooks::HookSourcesHost>(catalog, session);
    register::<hooks::HooksRuntime>(catalog, session);
    register::<input_queue::SubmitChecks>(catalog, session);
    catalog.register_shared_instance("submitChecks", SESSION_GROUP);
    register::<session_grants::SessionGrantsHost>(catalog, session);
    register::<file_access::FileAccessFacts>(catalog, session);
    catalog.register_shared(dim_agent_runtime::names::name_of::<
        file_access::WorktreeAssociations,
    >());
    register::<methods::SessionMethods>(catalog, session);
    let branch = Some(BRANCH_GROUP);
    register::<input_queue::InputQueue>(catalog, branch);
    catalog.register_shared_instance("inputQueue", BRANCH_GROUP);
    register::<agent_loop::AgentLoop>(catalog, branch);
    register::<prompt::Prompt>(catalog, branch);
    catalog.register_shared_instance("prompt", BRANCH_GROUP);
    register::<context_preparation::ContextPreparation>(catalog, branch);
    catalog.register_shared_instance("contextPreparation", BRANCH_GROUP);
    catalog.register_shared_instance(
        dim_agent_runtime::names::name_of::<agent_loop::AgentLoop>(),
        BRANCH_GROUP,
    );
    register::<context_usage::ContextUsage>(catalog, branch);
    register::<model_provider::ModelProvider>(catalog, branch);
    catalog.register_shared_instance("modelProvider", BRANCH_GROUP);
    register::<context_preparation::ConfigurationPublisher>(catalog, branch);
    register::<tool_executor::ToolExecutor>(catalog, branch);
    register::<tool_binding::ToolBinding>(catalog, branch);
    register::<permission::Permission>(catalog, branch);
    register::<approval::Approval>(catalog, branch);
    catalog.register_shared_instance("approval", BRANCH_GROUP);
    register::<skills::SkillsBranch>(catalog, branch);
    catalog.register_shared_instance("skillsBranch", BRANCH_GROUP);
    register::<workspace_tools::background::BackgroundExec>(catalog, branch);
    catalog.register_shared_instance("backgroundExec", BRANCH_GROUP);
    register::<shell_session::ShellSession>(catalog, branch);
    catalog.register_shared_instance("shellSession", BRANCH_GROUP);
    register::<wait::Wait>(catalog, branch);
    catalog.register_shared_instance("wait", BRANCH_GROUP);
    register::<workspace_tools::file_reads::FileReads>(catalog, branch);
    catalog.register_shared_instance("branchLine", BRANCH_GROUP);
    register::<host_platform::HostPlatform>(catalog, None);
    catalog.register_shared("hostPlatform");
    catalog.register::<file_storage::FileStorage>("fsHost");
    catalog.register_shared("fsHost");
    register::<host::ModelHost>(catalog, None);
    register::<host::ProviderConnectionResolver>(catalog, None);
    register::<provider_service::ProviderService>(catalog, None);
    catalog.register_shared("providerService");
    catalog.register_shared(name_of::<host::CredentialVariablesHost>());
    catalog.register_shared("sessionFiles");
    register::<workspace_tools::mentions::MentionIndex>(catalog, None);
    register::<skill_settings::SkillSettingsHost>(catalog, None);
    register::<skills::SkillsCatalog>(catalog, None);
    catalog.register_shared(name_of::<environment_clients::Connection>());
    catalog.register_shared(name_of::<toolchain::ToolchainSourceHost>());
    catalog.register_shared("skillsCatalog");
}
impl PublicService for approval::Approval {}
impl PublicService for input_queue::InputQueue {}
impl PublicService for input_queue::SubmitChecks {}
impl PublicService for permission::Permission {}
impl PublicService for workspace_tools::background::BackgroundExec {}
impl PublicService for shell_session::ShellSession {}
impl PublicService for workspace_tools::file_reads::FileReads {}
impl PublicService for timeline_tree::BranchLine {}
impl PublicService for tool_registry::ToolRegistry {}
impl PublicService for timeline_tree::TimelineTree {}
impl PublicService for wait::Wait {}
impl PublicService for skills::SkillsBranch {}
impl PublicService for skills::SkillsCatalog {}
impl PublicService for prompt::Prompt {}
impl PublicService for prompt_guide::GuideEntries {}
impl PublicService for prompt_sources::PromptSources {}
impl PublicService for prompt_sources::SessionLanguage {}
impl PublicService for tool_registry::ToolSourcesView {}
impl PublicService for methods::SessionMethods {}
impl PublicService for agent_loop::AgentLoop {}
impl PublicService for context_preparation::ContextPreparation {}
impl PublicService for model_provider::ModelProvider {}

pub mod session_files;
