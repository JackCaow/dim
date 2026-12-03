use crate::history::HistoryEntry;
use dim_agent_runtime::{AgentError, CAPABILITY_RELOADING, PromptSourceTarget};
use dim_agent_types::*;
use futures_util::Stream;
use rutis::Ctx;
use rutis::host::{CtxHost, Key};
use rutis_bridge::session::{HostDispatch, Reply, Value as BridgeValue};
use serde_json::json;
use std::{collections::HashMap, future::Future, path::PathBuf, pin::Pin, sync::Arc};
use tokio_util::sync::CancellationToken;

pub(crate) use dim_agent_runtime::panic_message;

pub type HostFuture<'a, T> = Pin<Box<dyn Future<Output = Result<T, HostError>> + Send + 'a>>;
pub type ModelStream = Pin<Box<dyn Stream<Item = Result<ModelChunk, HostError>> + Send>>;

#[derive(Debug, Clone, thiserror::Error)]
pub enum HostError {
    #[error("{message}")]
    Failed {
        message: String,
        budget: Option<ProviderOutputBudgetFacts>,
        kind: HostErrorKind,
        model: Option<Box<ModelFailureFacts>>,
        presentation: Option<Box<ProviderPresentation>>,
    },
    #[error("{0}")]
    Cancelled(String),
}
#[derive(Debug, Clone)]
pub struct ModelFailureFacts {
    /// A non-success HTTP response rejected this exchange before its stream opened.
    pub http_rejection: bool,
    /// Decided where the provider error is read; retry reads it.
    pub kind: ModelFailureKind,
    /// One specific sentence: the provider's message, or the innermost
    /// transport cause. One line.
    pub reason: Option<String>,
    /// The HTTP status, when a response arrived.
    pub status: Option<u16>,
    /// Trimmed, ASCII lowercase, and nonempty when present; normalized at ingress.
    pub provider_code: Option<String>,
    pub request_id: Option<String>,
    /// The cause chain, outermost first; each one line.
    pub cause: Vec<String>,
    /// The provider's `Retry-After`, when it sent a usable one.
    pub retry_after: Option<std::time::Duration>,
    /// How many attempts the request took, at least 1.
    pub attempts: u8,
    /// The total backoff slept.
    pub waited: std::time::Duration,
    /// Set only when the provider asked to wait longer than the budget left,
    /// which is why the request stopped.
    pub retry_after_stop: Option<std::time::Duration>,
    /// The failure policy forbids retrying this failure.
    pub retry_forbidden: bool,
}
impl ModelFailureFacts {
    /// A failure from a host with no provider boundary: nothing is known
    /// beyond the message it already carries.
    pub fn unknown(reason: Option<String>) -> Self {
        Self {
            http_rejection: false,
            kind: dim_agent_types::ModelFailureKind::Unknown,
            reason: reason.as_deref().and_then(|text| {
                dim_agent_types::one_line(text, dim_agent_types::FAILURE_REASON_CHARS)
            }),
            status: None,
            provider_code: None,
            request_id: None,
            cause: Vec::new(),
            retry_after: None,
            attempts: 1,
            waited: std::time::Duration::ZERO,
            retry_after_stop: None,
            retry_forbidden: false,
        }
    }
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HostErrorKind {
    Other,
    Http {
        status: Option<u16>,
        /// Trimmed, ASCII lowercase, and nonempty when present; normalized at ingress.
        code: Option<String>,
    },
    InvalidRequest,
    RequestTooLarge,
    Unsupported,
    NoAvailableModel,
    Transport,
    OwnerClosed,
}
impl HostError {
    pub fn failed(message: impl Into<String>) -> Self {
        Self::Failed {
            message: message.into(),
            budget: None,
            kind: HostErrorKind::Other,
            model: None,
            presentation: None,
        }
    }
    pub fn classified(kind: HostErrorKind, message: impl Into<String>) -> Self {
        Self::Failed {
            message: message.into(),
            budget: None,
            kind,
            model: None,
            presentation: None,
        }
    }
    /// A reloading capability reads as cancelled with the reload reason, and
    /// anything else as a failure carrying the error's text.
    pub(crate) fn from_agent(error: AgentError) -> Self {
        match error {
            AgentError::Reloading(_) => Self::Cancelled(CAPABILITY_RELOADING.into()),
            error => Self::failed(error.to_string()),
        }
    }
}

/// Request settings deliberately omit messages: the loop owns the fixed prefix.
#[derive(Debug, Clone)]
pub struct ModelSettings {
    pub provider_id: String,
    pub model_id: String,
    pub capability_snapshot: Option<ModelCapabilitySnapshot>,
    pub tools: Option<Vec<ToolDefinition>>,
    pub system: Option<SystemPrompt>,
    pub config: Option<ModelConfig>,
    pub metadata: Option<RequestMetadata>,
}
impl ModelSettings {
    pub fn new(provider_id: impl Into<String>, model_id: impl Into<String>) -> Self {
        Self {
            provider_id: provider_id.into(),
            model_id: model_id.into(),
            capability_snapshot: None,
            tools: None,
            system: None,
            config: None,
            metadata: None,
        }
    }
    pub fn request(self, messages: Vec<Arc<Message>>) -> ModelRequest {
        ModelRequest {
            provider_id: self.provider_id,
            model_id: self.model_id,
            capability_snapshot: self.capability_snapshot,
            messages,
            tools: self.tools.map(Arc::new),
            system: self.system.map(Arc::new),
            config: self.config,
            metadata: self.metadata,
        }
    }
}

pub trait PrepareModel: Send + Sync + 'static {
    /// Prepares settings against the request's pinned available tools.
    /// Returned tools must match these definitions; `None` declares no tools.
    fn prepare(
        &self,
        turn_id: &str,
        request_id: &str,
        history: &[Arc<Message>],
        available_tools: &[ToolDefinition],
    ) -> Result<ModelSettings, HostError>;
}
pub struct PrepareModelHost(pub Arc<dyn PrepareModel>);

#[derive(Debug, Clone)]
pub struct ContextSource {
    pub turn_id: String,
    pub request_id: String,
    pub through: u64,
}
pub trait PrepareContext: Send + Sync + 'static {
    fn prepare(
        &self,
        request: Arc<ModelRequest>,
        source: ContextSource,
        cancel: CancellationToken,
    ) -> HostFuture<'_, Arc<ModelRequest>>;
}
pub struct PrepareContextHost(pub Arc<dyn PrepareContext>);

pub trait LoadPrompt: Send + Sync + 'static {
    fn load(
        &self,
        target: PromptSourceTarget,
        cancel: CancellationToken,
    ) -> HostFuture<'_, Option<PromptEntry>>;
}
#[derive(Clone)]
pub struct PromptHost(pub Arc<dyn LoadPrompt>);

impl PromptHost {
    /// Loads one source using its existing cancellation and settlement contract.
    pub fn load(
        &self,
        target: PromptSourceTarget,
        cancel: CancellationToken,
    ) -> HostFuture<'_, Option<PromptEntry>> {
        self.0.load(target, cancel)
    }
}

impl HostDispatch for PromptHost {
    fn methods(&self) -> Option<serde_json::Value> {
        Some(json!({"load": "async"}))
    }

    fn invoke(&self, method: &str, args: BridgeValue) -> Reply {
        if method != "load" {
            return Err(crate::port_faces::unknown_method("promptHost", method));
        }
        let args = args.list()?;
        let [target, BridgeValue::Reference(cancelled)] = args.as_slice() else {
            return Err(crate::port_faces::invalid(
                "promptHost",
                "load needs its target and cancellation function",
            ));
        };
        if !cancelled.is_function() {
            return Err(crate::port_faces::invalid(
                "promptHost",
                "cancellation must be a function",
            ));
        }
        let target = serde_json::from_value(target.clone().json()?)
            .map_err(|error| crate::port_faces::invalid("promptHost", error))?;
        let cancelled = cancelled.clone();
        let caller = rutis_bridge::session::caller_row()
            .map(|row| row.ctx().cancellation_token())
            .unwrap_or_default();
        let owner = self.clone();
        Ok(BridgeValue::future(async move {
            let cancel = caller.child_token();
            let _finished = cancel.clone().drop_guard();
            let cancelled: CancelledFn = Arc::new(move || {
                let cancelled = cancelled.clone();
                let caller = caller.clone();
                Box::pin(async move {
                    tokio::select! {
                        _ = caller.cancelled() => {},
                        _ = async {
                            let reply = cancelled.call_async(BridgeValue::List(vec![])).await?;
                            rutis_bridge::session::settle(reply).await
                        } => {},
                    }
                    Ok(())
                })
            });
            let result =
                call_until_cancelled(cancelled, cancel.clone(), owner.load(target, cancel)).await;
            match result {
                Ok(entry) => rutis_bridge::session::arg(&entry),
                Err(error) => {
                    let code = match &error {
                        HostError::Cancelled(_) => "cancelled",
                        HostError::Failed { .. } => "failed",
                    };
                    Err(rutis_bridge::exports::failure(
                        "PromptLoadError",
                        code,
                        error.to_string(),
                        None,
                    ))
                }
            }
        }))
    }
}

pub struct EmptyPromptHost;
impl LoadPrompt for EmptyPromptHost {
    fn load(
        &self,
        target: PromptSourceTarget,
        cancel: CancellationToken,
    ) -> HostFuture<'_, Option<PromptEntry>> {
        Box::pin(async move {
            if cancel.is_cancelled() {
                Err(HostError::Cancelled("Prompt loading cancelled".into()))
            } else {
                Err(HostError::failed(format!(
                    "unknown prompt source: {}",
                    target.source
                )))
            }
        })
    }
}

/// Host adapters validate external wire chunks before producing this type.
#[derive(Debug, Clone)]
pub enum ModelChunk {
    MessageStart {
        message_id: String,
    },
    /// A streamed fragment of the current thinking block, for display.
    Thinking(String),
    /// The current thinking block is complete, with its whole content.
    ThinkingEnd {
        thinking: String,
    },
    /// A streamed fragment of the current text block.
    Text(String),
    /// The current text block is complete.
    TextEnd,
    /// A tool call has started; it precedes the call's arguments and `ToolUse`.
    ToolStart {
        id: String,
        name: String,
    },
    /// A fragment of a started call's argument text, for display.
    ToolArguments {
        id: String,
        name: String,
        delta: String,
    },
    ToolUse(ToolCall),
    /// Complete native blocks, including continuation metadata, before MessageStop.
    Content(Vec<MessagePart>),
    MessageStop {
        message_id: String,
        reason: ModelStopReason,
    },
    Usage(Usage),
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ModelStopReason {
    EndTurn,
    ToolUse,
    StopSequence,
    MaxTokens,
}
/// Connection facts are resolved for one final request and never serialized.
/// Local is the explicit development host profile, with no network credentials.
#[derive(Clone)]
pub enum ModelConnection {
    Local,
    Http(HttpModelConnection),
    Bedrock(BedrockModelConnection),
}
pub use dim_agent_types::ModelProtocol;
/// The reasoning-effort mapping of the model catalog, applied to a copied
/// configuration: the configuration's own reasoning fields are reset, then the
/// model's declaration for this protocol is set (ContextCompaction §13.2).
/// Effort `none` uses the model's reasoning-off declaration or a native `none`;
/// any other effort must be one of the model's `effort_options`. The error is
/// the caller-visible reason the effort is not supported.
pub fn reasoning_config(
    base: &ModelConfig,
    snapshot: &ModelCapabilitySnapshot,
    protocol: ModelProtocol,
    effort: &str,
) -> Result<ModelConfig, &'static str> {
    if protocol == ModelProtocol::Bedrock {
        return Err("Model preferences are not supported by Bedrock");
    }
    let mut config = base.clone();
    let reasoning = snapshot
        .reasoning
        .as_ref()
        .filter(|reasoning| reasoning.supported && snapshot.capabilities.reasoning)
        .ok_or("Model does not support reasoning preferences")?;
    let native = reasoning
        .effort_options
        .as_ref()
        .is_some_and(|options| options.iter().any(|option| option == effort));
    if let Some(previous) = &mut config.reasoning {
        previous.effort = None;
        previous.enabled = None;
        previous.budget_tokens = None;
    }
    if let Some(options) = &mut config.provider_options {
        match protocol {
            ModelProtocol::Anthropic => {
                if let Some(options) = &mut options.anthropic {
                    options.effort = None;
                    options.thinking = None;
                }
            }
            ModelProtocol::OpenaiCompatible => {
                if let Some(options) = &mut options.openai_compatible {
                    options.reasoning_effort = None;
                    options.thinking = None;
                    options.enable_thinking = None;
                }
            }
            ModelProtocol::Gemini => {
                if let Some(thinking) = options
                    .gemini
                    .as_mut()
                    .and_then(|options| options.thinking_config.as_mut())
                {
                    thinking.thinking_budget = None;
                }
            }
            ModelProtocol::OpenaiChat | ModelProtocol::OpenaiResponses => {
                if let Some(options) = &mut options.openai {
                    options.reasoning_effort = None;
                }
            }
            // Bedrock is rejected above, before the configuration is copied.
            ModelProtocol::Bedrock => {}
            ModelProtocol::Xai | ModelProtocol::XaiResponses => {
                if let Some(options) = &mut options.xai {
                    options.reasoning_effort = None;
                }
            }
        }
    }
    if effort == "none" {
        match (&reasoning.off, protocol) {
            (Some(ReasoningOff::ThinkingType { value }), ModelProtocol::Anthropic)
                if value == "disabled" =>
            {
                config
                    .provider_options
                    .get_or_insert_default()
                    .anthropic
                    .get_or_insert_default()
                    .thinking = Some(AnthropicThinking {
                    thinking_type: Some(AnthropicThinkingType::Disabled),
                    ..Default::default()
                });
            }
            (Some(ReasoningOff::ThinkingType { value }), ModelProtocol::OpenaiCompatible)
                if value == "disabled" =>
            {
                config
                    .provider_options
                    .get_or_insert_default()
                    .openai_compatible
                    .get_or_insert_default()
                    .thinking = Some(CompatibleThinking {
                    thinking_type: Some(ThinkingType::Disabled),
                });
            }
            (Some(ReasoningOff::ThinkingBudget { value: 0 }), ModelProtocol::Gemini) => {
                config
                    .provider_options
                    .get_or_insert_default()
                    .gemini
                    .get_or_insert_default()
                    .thinking_config
                    .get_or_insert_default()
                    .thinking_budget = Some(0.);
            }
            (
                Some(ReasoningOff::EnableThinking { value: false }),
                ModelProtocol::OpenaiCompatible,
            ) => {
                config
                    .provider_options
                    .get_or_insert_default()
                    .openai_compatible
                    .get_or_insert_default()
                    .enable_thinking = Some(false);
            }
            (None, _) if native => {
                config.reasoning.get_or_insert_default().effort = Some(effort.to_owned());
            }
            _ => {
                return Err("Model reasoning-off declaration is not supported by this protocol");
            }
        }
    } else if native && !effort.is_empty() {
        config.reasoning.get_or_insert_default().effort = Some(effort.to_owned());
    } else {
        return Err("Reasoning effort is not supported by this model");
    }
    if config
        .reasoning
        .as_ref()
        .is_some_and(|reasoning| *reasoning == ProviderReasoningConfig::default())
    {
        config.reasoning = None;
    }
    Ok(config)
}
/// The inverse of [`reasoning_config`], and of a model's own declared
/// configuration: the preferences a configuration sends, in the spelling a
/// client requests them. It names the value the configuration carries for this
/// protocol — a native effort, a protocol option, or the reasoning-off
/// declaration — and nothing when it carries none.
pub fn adopted_preferences(
    config: &ModelConfig,
    protocol: ModelProtocol,
) -> Option<ModelPreferences> {
    let options = config.provider_options.as_ref();
    let effort = config
        .reasoning
        .as_ref()
        .and_then(|reasoning| reasoning.effort.clone())
        .filter(|effort| !effort.is_empty() && effort != "provider-default")
        .or_else(|| match protocol {
            ModelProtocol::OpenaiChat | ModelProtocol::OpenaiResponses => options
                .and_then(|options| options.openai.as_ref())
                .and_then(|options| options.reasoning_effort.clone()),
            ModelProtocol::OpenaiCompatible => options
                .and_then(|options| options.openai_compatible.as_ref())
                .and_then(|options| options.reasoning_effort.clone()),
            ModelProtocol::Anthropic => options
                .and_then(|options| options.anthropic.as_ref())
                .and_then(|options| options.effort.clone()),
            ModelProtocol::Xai | ModelProtocol::XaiResponses => options
                .and_then(|options| options.xai.as_ref())
                .and_then(|options| options.reasoning_effort.clone()),
            ModelProtocol::Gemini | ModelProtocol::Bedrock => None,
        })
        .or_else(|| reasoning_off(options, protocol).then(|| "none".to_owned()));
    let service_tier = match protocol {
        ModelProtocol::OpenaiChat | ModelProtocol::OpenaiResponses => options
            .and_then(|options| options.openai.as_ref())
            .and_then(|options| options.service_tier.clone()),
        ModelProtocol::OpenaiCompatible => options
            .and_then(|options| options.openai_compatible.as_ref())
            .and_then(|options| options.service_tier.clone()),
        _ => None,
    };
    (effort.is_some() || service_tier.is_some()).then_some(ModelPreferences {
        reasoning_effort: effort,
        service_tier,
    })
}
/// Whether the configuration carries the protocol's own reasoning-off
/// declaration.
fn reasoning_off(options: Option<&ProviderOptions>, protocol: ModelProtocol) -> bool {
    match protocol {
        ModelProtocol::Anthropic => options
            .and_then(|options| options.anthropic.as_ref())
            .and_then(|options| options.thinking.as_ref())
            .is_some_and(|thinking| {
                thinking.thinking_type == Some(AnthropicThinkingType::Disabled)
            }),
        ModelProtocol::OpenaiCompatible => options
            .and_then(|options| options.openai_compatible.as_ref())
            .is_some_and(|options| {
                options.enable_thinking == Some(false)
                    || options
                        .thinking
                        .as_ref()
                        .and_then(|thinking| thinking.thinking_type)
                        == Some(ThinkingType::Disabled)
            }),
        ModelProtocol::Gemini => options
            .and_then(|options| options.gemini.as_ref())
            .and_then(|options| options.thinking_config.as_ref())
            .is_some_and(|config| config.thinking_budget.is_some_and(|budget| budget == 0.)),
        _ => false,
    }
}
/// Request-local transport facts. Providers validate these at their input
/// boundary; the model host owns clients, not persisted provider records.
#[derive(Clone, Default, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ModelNetwork {
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "optional_non_null"
    )]
    pub proxy: Option<String>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "optional_non_null"
    )]
    pub timeout_ms: Option<u64>,
    /// A hard limit on the serialized HTTP body for this resolved request, in bytes.
    #[serde(skip)]
    pub max_request_body_bytes: Option<std::num::NonZeroUsize>,
}
#[derive(Clone)]
pub struct HttpModelConnection {
    pub protocol: ModelProtocol,
    pub base_url: String,
    pub network: ModelNetwork,
    pub headers: std::collections::HashMap<String, String>,
    pub bearer: Option<String>,
    pub api_key: Option<String>,
    pub preset: Option<String>,
}
#[derive(Clone, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct AwsCredentials {
    pub access_key_id: String,
    pub secret_access_key: String,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "optional_non_null"
    )]
    pub session_token: Option<String>,
}
#[derive(Clone)]
pub enum BedrockAuth {
    Bearer(String),
    SigV4 {
        credentials: AwsCredentials,
        region: String,
    },
}
#[derive(Clone)]
pub struct BedrockModelConnection {
    pub base_url: String,
    pub network: ModelNetwork,
    pub headers: HashMap<String, String>,
    pub auth: BedrockAuth,
}
fn optional_non_null<'de, D, T>(deserializer: D) -> Result<Option<T>, D::Error>
where
    D: serde::Deserializer<'de>,
    T: serde::Deserialize<'de>,
{
    T::deserialize(deserializer).map(Some)
}
impl ModelConnection {
    pub fn image_destination(&self) -> crate::images::ImageDestination<'_> {
        let (protocol, preset) = match self {
            Self::Http(connection) => (Some(connection.protocol), connection.preset.as_deref()),
            Self::Bedrock(_) => (Some(ModelProtocol::Bedrock), None),
            Self::Local => (None, None),
        };
        crate::images::ImageDestination { protocol, preset }
    }
}

/// Request-local credentials stay with the caller, never with the transport.
pub struct ResolvedModelConnection {
    pub connection: ModelConnection,
    pub failure_policy: Option<Arc<dyn ModelFailurePolicy>>,
    pub recovery: Option<Arc<dyn RecoverModelConnection>>,
}
/// Recovery replaces credentials, never the request's product policy.
pub struct RecoveredModelConnection {
    pub connection: ModelConnection,
    pub recovery: Arc<dyn RecoverModelConnection>,
}
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum CredentialRecoveryPhase {
    #[default]
    Initial,
    Recovered,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CredentialRejection {
    Unrelated,
    Recoverable,
    Terminal,
}
pub trait RecoverModelConnection: Send + Sync + 'static {
    /// An optional check against the exact credentials this attempt will use.
    fn authorize_attempt<'a>(
        &'a self,
        _request: &'a ModelRequest,
        _cancel: CancellationToken,
    ) -> Option<HostFuture<'a, ()>> {
        None
    }
    /// Pure authority-specific interpretation; a terminal rejection requires
    /// settlement even when output or policy prevents replay.
    fn rejection(&self, error: &HostError, phase: CredentialRecoveryPhase) -> CredentialRejection;
    fn recover(&self, cancel: CancellationToken) -> HostFuture<'_, RecoveredModelConnection>;
    fn finish_rejected(&self, cancel: CancellationToken) -> HostFuture<'_, ()>;
}
/// Pure request policy, independent of credential recovery support.
pub trait ModelFailurePolicy: Send + Sync + 'static {
    fn forbids_retry(&self, _error: &HostError) -> bool {
        false
    }
    fn presentation(&self, _error: &HostError) -> Option<ProviderPresentation> {
        None
    }
}
pub trait ResolveModelConnection: Send + Sync + 'static {
    fn resolve(
        &self,
        request: Arc<ModelRequest>,
        cancel: CancellationToken,
    ) -> HostFuture<'_, ResolvedModelConnection>;
}
pub struct ProviderConnectionResolver(pub Arc<dyn ResolveModelConnection>);

/// One non-conversational call of a model: the catalogued model a process
/// adapter routes work to, and the `<category>.<operation>` it serves.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ModalityTarget {
    pub target: ModelId,
    pub operation: String,
}

/// The realtime transport a catalog model declares in its entry's
/// `metadata.raw.realtime`: the protocol the adapter speaks and the path under
/// the connection's base URL. The path is declared, never derived from the
/// base URL.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RealtimeDeclaration {
    pub protocol: String,
    pub path: String,
}

/// A model's connection for one non-conversational call. The adapter holds it
/// for that call only: its owner never persists it, never returns it to a
/// client and never formats its credential material.
pub struct ModalityConnection {
    /// The connection a chat call to the same model would use, with its
    /// failure policy and a managed account's credential recovery.
    pub resolved: ResolvedModelConnection,
    /// The route the catalog carries for this model.
    pub protocol: ModelProtocol,
    /// The model id a request sends to the provider.
    pub model: String,
    /// The realtime transport the model's catalog entry declares, for a
    /// `realtime.*` operation. `None` on every other use, and on a model that
    /// declares no transport.
    pub realtime: Option<RealtimeDeclaration>,
}
impl std::fmt::Debug for ModalityConnection {
    /// Redacted: only the identifying facts and whether a credential is
    /// present, never a header value, bearer or key.
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("ModalityConnection")
            .field("model", &self.model)
            .field("protocol", &self.protocol)
            .field("connection", &RedactedConnection(&self.resolved.connection))
            .field("recovery", &self.resolved.recovery.is_some())
            .field("failure_policy", &self.resolved.failure_policy.is_some())
            .field("realtime", &self.realtime)
            .finish()
    }
}
struct RedactedConnection<'a>(&'a ModelConnection);
impl std::fmt::Debug for RedactedConnection<'_> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        fn header_names(headers: &HashMap<String, String>) -> Vec<&str> {
            let mut names: Vec<&str> = headers.keys().map(String::as_str).collect();
            names.sort_unstable();
            names
        }
        match self.0 {
            ModelConnection::Local => formatter.write_str("Local"),
            ModelConnection::Http(http) => formatter
                .debug_struct("Http")
                .field("protocol", &http.protocol)
                .field("base_url", &http.base_url)
                .field("header_names", &header_names(&http.headers))
                .field("bearer", &http.bearer.is_some())
                .field("api_key", &http.api_key.is_some())
                .finish(),
            ModelConnection::Bedrock(bedrock) => formatter
                .debug_struct("Bedrock")
                .field("base_url", &bedrock.base_url)
                .field("header_names", &header_names(&bedrock.headers))
                .finish(),
        }
    }
}

/// Resolves a model's connection for one non-conversational call. The owner
/// applies the rules of its [`SelectableModels::selectable_for_modality`] read
/// and additionally requires the model to declare [`ModalityTarget::operation`],
/// refusing every model it would not serve before any network call.
pub trait ResolveModalityConnection: Send + Sync + 'static {
    fn resolve_for_modality(
        &self,
        target: ModalityTarget,
        cancel: CancellationToken,
    ) -> HostFuture<'_, ModalityConnection>;
}
pub struct ModalityConnectionHost(pub Arc<dyn ResolveModalityConnection>);

/// The refusal for a model whose catalog entry does not declare `operation`.
pub fn undeclared_modality_operation(operation: &str) -> HostError {
    HostError::classified(
        HostErrorKind::InvalidRequest,
        format!("Model does not declare the {operation} operation"),
    )
}

/// What a process model port fails with: `{code, message}`. The owner's
/// [`HostError`] becomes one of these codes where the face is served, so a
/// caller of any language reads the same vocabulary.
#[derive(Debug, Clone, serde::Serialize, thiserror::Error)]
#[serde(tag = "code", rename_all = "snake_case")]
pub enum ModelPortError {
    /// The caller's request is not one the owner admits.
    #[error("{message}")]
    InvalidRequest { message: String },
    /// The model named is not one the owner serves for this use.
    #[error("{message}")]
    ModelUnavailable { message: String },
    /// The caller ended the call.
    #[error("{message}")]
    Cancelled { message: String },
    /// The owner is unloading; the call can succeed once it reloads.
    #[error("{message}")]
    OwnerClosed { message: String },
    /// The owner's read failed.
    #[error("{message}")]
    Failed { message: String },
}
impl From<HostError> for ModelPortError {
    /// The failure as the face reports it: the kind a caller acts on becomes
    /// its own code, and every other failure is `failed`.
    fn from(error: HostError) -> Self {
        let message = error.to_string();
        match error {
            HostError::Cancelled(_) => Self::Cancelled { message },
            HostError::Failed {
                kind: HostErrorKind::OwnerClosed,
                ..
            } => Self::OwnerClosed { message },
            HostError::Failed {
                kind: HostErrorKind::InvalidRequest | HostErrorKind::RequestTooLarge,
                ..
            } => Self::InvalidRequest { message },
            HostError::Failed {
                kind: HostErrorKind::Unsupported,
                ..
            } => Self::ModelUnavailable { message },
            HostError::Failed { .. } => Self::Failed { message },
        }
    }
}

/// The `resolve` request of `modelSelectionHost`: the model the caller names,
/// if any, and the directory a project's configuration is read from.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ModelSelectionRequest {
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "optional_non_null"
    )]
    pub explicit: Option<ModelId>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "optional_non_null"
    )]
    pub cwd: Option<String>,
}

impl ModelSelectionRequest {
    /// The request of a Rust caller: `cwd` crosses as its UTF-8 path, as every
    /// path that crosses does.
    pub fn at(
        explicit: Option<ModelId>,
        cwd: Option<&std::path::Path>,
    ) -> std::result::Result<Self, ModelPortError> {
        let cwd = cwd
            .map(|path| {
                path.to_str()
                    .map(str::to_owned)
                    .ok_or_else(|| ModelPortError::InvalidRequest {
                        message: format!("the working directory is not UTF-8: {}", path.display()),
                    })
            })
            .transpose()?;
        Ok(Self { explicit, cwd })
    }
}

/// An owner's resolution of one configuration, as the face's one operation.
/// Resolved once: executing an adopted request must not call the owner again
/// to replace its capabilities with the latest catalog.
pub type ResolveModelSelection = Arc<
    dyn Fn(
            Option<ModelId>,
            Option<std::path::PathBuf>,
            CancellationToken,
        ) -> HostFuture<'static, ModelSelection>
        + Send
        + Sync,
>;

/// The `modelSelectionHost` face: `resolve` is the one operation, served under
/// the name for any language and called directly by a Rust reader through the
/// binding that holds it.
#[derive(Clone)]
pub struct ModelSelectionHost(ResolveModelSelection);

impl ModelSelectionHost {
    /// Binds an owner's resolution as the face's operation.
    pub fn new(resolve: ResolveModelSelection) -> Self {
        Self(resolve)
    }

    /// The model one request resolves to.
    pub async fn resolve(
        &self,
        request: ModelSelectionRequest,
        cancel: CancellationToken,
    ) -> std::result::Result<ModelSelection, ModelPortError> {
        crate::port_faces::read(
            cancel,
            || ModelPortError::Cancelled {
                message: format!("{MODEL_SELECTION}: cancelled"),
            },
            |cancel| async move {
                (self.0)(
                    request.explicit,
                    request.cwd.map(std::path::PathBuf::from),
                    cancel,
                )
                .await
                .map_err(ModelPortError::from)
            },
        )
        .await
    }
}

/// Provides one owner's [`ModelSelectionHost`]: the binding its Rust readers
/// hold and the face any other language calls by name.
pub fn provide_model_selection(ctx: &Ctx, host: &ModelSelectionHost) -> rutis::Result<()> {
    let host = Arc::new(host.clone());
    ctx.provide_at(Key::<ModelSelectionHost>::of(), host.clone())?;
    ctx.provide_at(crate::port_faces::face_key::<ModelSelectionHost>(), host)?;
    Ok(())
}

const MODEL_SELECTION: &str = "modelSelectionHost";

impl HostDispatch for ModelSelectionHost {
    fn methods(&self) -> Option<serde_json::Value> {
        Some(json!({"resolve": "async"}))
    }

    fn invoke(&self, method: &str, args: BridgeValue) -> Reply {
        if method != "resolve" {
            return Err(crate::port_faces::unknown_method(MODEL_SELECTION, method));
        }
        let request: ModelSelectionRequest = crate::port_faces::request(MODEL_SELECTION, args)?;
        let host = self.clone();
        crate::port_faces::serving(MODEL_SELECTION, async move {
            host.resolve(request, CancellationToken::new()).await
        })
    }
}

/// The environment variable names the owner reads credentials from, bound as
/// the face's one operation. It answers from the owner's current state on
/// every call, so a later owner can add a name without a consumer change.
pub type CredentialVariableNames =
    Arc<dyn Fn() -> std::collections::BTreeSet<String> + Send + Sync>;

/// The `variables` reply: the names only, never a credential value.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct CredentialVariablesReply {
    pub variables: std::collections::BTreeSet<String>,
}

/// The `credentialVariablesHost` face: the names of the environment variables
/// the owner reads credentials from. The owner binds its read; a Rust reader
/// calls [`Self::variables`] directly and a part of another language calls the
/// same operation by name.
pub struct CredentialVariablesHost(CredentialVariableNames);

impl CredentialVariablesHost {
    /// Binds an owner's read as the face's operation.
    pub fn new(variables: CredentialVariableNames) -> Self {
        Self(variables)
    }
}

#[rutis::service]
impl CredentialVariablesHost {
    /// The names, in the owner's set order.
    pub fn variables(&self) -> CredentialVariablesReply {
        CredentialVariablesReply {
            variables: (self.0)(),
        }
    }
}

/// The `selectableModels` reply: the models the owner would serve, with the
/// rules execution applies.
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SelectableModelsReply {
    pub models: Vec<ModelCapabilitySnapshot>,
}

/// The `selectableForModality` reply: the models the owner would serve for a
/// non-conversational use.
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ModalityModelsReply {
    pub models: Vec<ModalityModelSnapshot>,
}

/// An owner's enumeration of the models it would serve: the same
/// selectability rules as execution, one read, no live request.
pub type SelectableModelsRead = Arc<
    dyn Fn(CancellationToken) -> HostFuture<'static, Vec<ModelCapabilitySnapshot>> + Send + Sync,
>;

/// An owner's enumeration of the models it would serve for a
/// non-conversational use, with the modality operation ids each declares.
pub type ModalityModelsRead =
    Arc<dyn Fn(CancellationToken) -> HostFuture<'static, Vec<ModalityModelSnapshot>> + Send + Sync>;

/// The `selectableModelsHost` face: its two reads are its operations, served
/// under the name for any language and called directly by a Rust reader
/// through the binding that holds them.
#[derive(Clone)]
pub struct SelectableModelsHost {
    selectable: SelectableModelsRead,
    modality: ModalityModelsRead,
}

impl SelectableModelsHost {
    /// Binds an owner's two enumerations as the face's operations.
    pub fn new(selectable: SelectableModelsRead, modality: ModalityModelsRead) -> Self {
        Self {
            selectable,
            modality,
        }
    }

    /// The models the owner would serve, as execution would select them.
    pub async fn selectable_models(
        &self,
        cancel: CancellationToken,
    ) -> std::result::Result<SelectableModelsReply, ModelPortError> {
        crate::port_faces::read(
            cancel,
            || ModelPortError::Cancelled {
                message: format!("{SELECTABLE_MODELS}: cancelled"),
            },
            |cancel| async move {
                let models = (self.selectable)(cancel)
                    .await
                    .map_err(ModelPortError::from)?;
                Ok(SelectableModelsReply { models })
            },
        )
        .await
    }

    /// The models the owner would select for a non-conversational use, with
    /// the modality operation ids each declares: the same provider, account,
    /// model, route, credential and status rules as [`Self::selectable_models`],
    /// without its text-modality, chat-kind and declared-text-limit
    /// requirements. A model that declares no modality operation is omitted.
    pub async fn selectable_for_modality(
        &self,
        cancel: CancellationToken,
    ) -> std::result::Result<ModalityModelsReply, ModelPortError> {
        crate::port_faces::read(
            cancel,
            || ModelPortError::Cancelled {
                message: format!("{SELECTABLE_MODELS}: cancelled"),
            },
            |cancel| async move {
                let models = (self.modality)(cancel)
                    .await
                    .map_err(ModelPortError::from)?;
                Ok(ModalityModelsReply { models })
            },
        )
        .await
    }
}

/// Provides one owner's [`SelectableModelsHost`]: the binding its Rust readers
/// hold and the face any other language calls by name.
pub fn provide_selectable_models(ctx: &Ctx, host: &SelectableModelsHost) -> rutis::Result<()> {
    let host = Arc::new(host.clone());
    ctx.provide_at(Key::<SelectableModelsHost>::of(), host.clone())?;
    ctx.provide_at(crate::port_faces::face_key::<SelectableModelsHost>(), host)?;
    Ok(())
}

const SELECTABLE_MODELS: &str = "selectableModelsHost";

impl HostDispatch for SelectableModelsHost {
    fn methods(&self) -> Option<serde_json::Value> {
        Some(json!({"selectableModels": "async", "selectableForModality": "async"}))
    }

    fn invoke(&self, method: &str, args: BridgeValue) -> Reply {
        if !matches!(method, "selectableModels" | "selectableForModality") {
            return Err(crate::port_faces::unknown_method(SELECTABLE_MODELS, method));
        }
        let crate::port_faces::Empty {} = crate::port_faces::request(SELECTABLE_MODELS, args)?;
        let host = self.clone();
        if method == "selectableModels" {
            crate::port_faces::serving(SELECTABLE_MODELS, async move {
                host.selectable_models(CancellationToken::new()).await
            })
        } else {
            crate::port_faces::serving(SELECTABLE_MODELS, async move {
                host.selectable_for_modality(CancellationToken::new()).await
            })
        }
    }
}

/// One non-streaming request outside any Session: no tools, no Timeline.
#[derive(Debug, Clone, serde::Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct AuxiliaryRequest {
    pub system: Option<String>,
    pub messages: Vec<Message>,
    pub max_output_tokens: Option<u32>,
}
#[derive(Debug, Clone, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct AuxiliaryReply {
    /// The text blocks only; thinking output is dropped.
    pub text: String,
    pub stop_reason: ModelStopReason,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub usage: Option<Usage>,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AuxiliaryErrorCode {
    InvalidRequest,
    ModelUnavailable,
    Failed,
    Cancelled,
}
#[derive(Debug, Clone, thiserror::Error)]
#[error("{message}")]
pub struct AuxiliaryError {
    pub code: AuxiliaryErrorCode,
    pub message: String,
}
impl From<HostError> for AuxiliaryError {
    /// A closed owner or a cancelled call is `cancelled`; every other host
    /// failure is `failed`. The caller's request errors keep their own code.
    fn from(error: HostError) -> Self {
        match error {
            HostError::Cancelled(message) => Self {
                code: AuxiliaryErrorCode::Cancelled,
                message,
            },
            HostError::Failed {
                kind: HostErrorKind::OwnerClosed,
                message,
                ..
            } => Self {
                code: AuxiliaryErrorCode::Cancelled,
                message,
            },
            error => Self {
                code: AuxiliaryErrorCode::Failed,
                message: error.to_string(),
            },
        }
    }
}
/// The caller chooses the model; the owner of credentials never falls back
/// to another one and never returns the connection.
pub trait CompleteAuxiliary: Send + Sync + 'static {
    fn complete(
        &self,
        model: ModelId,
        request: AuxiliaryRequest,
        cancel: CancellationToken,
    ) -> Pin<Box<dyn Future<Output = Result<AuxiliaryReply, AuxiliaryError>> + Send + '_>>;
}
pub struct AuxiliaryModel(pub Arc<dyn CompleteAuxiliary>);

pub trait ModelDriver: Send + Sync + 'static {
    fn invoke(
        &self,
        request: Arc<ModelRequest>,
        connection: ModelConnection,
        cancel: CancellationToken,
    ) -> HostFuture<'_, ModelStream>;
}
pub struct ModelHost(pub Arc<dyn ModelDriver>);

/// The caller's cancellation as a function it passes, the form a data method
/// takes it in ([service faces §1](../../../docs/design/service-faces.md#1-规则)):
/// it completes when the caller cancels the call, and the result the call
/// produces after observing it stands.
pub type CancelledFn = Arc<
    dyn Fn() -> rutis::host::BoxFuture<'static, std::result::Result<(), rutis::Error>>
        + Send
        + Sync,
>;

/// Runs `call`, which observes `cancel`, until it returns or the caller's
/// `cancelled` function completes: then `cancel` ends the call and the call's
/// own result is the answer.
pub async fn call_until_cancelled<'a, T, E, F>(
    cancelled: CancelledFn,
    cancel: CancellationToken,
    call: F,
) -> Result<T, E>
where
    F: Future<Output = Result<T, E>> + Send + 'a,
{
    tokio::pin!(call);
    tokio::select! {
        result = &mut call => result,
        _ = cancelled() => {
            cancel.cancel();
            call.await
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ToolExecutionContext {
    pub turn_id: String,
    pub request_id: String,
    pub branch_id: String,
}
pub trait ToolDriver: Send + Sync + 'static {
    fn definitions(&self) -> Vec<ToolDefinition> {
        Vec::new()
    }
    /// Resolve a filesystem write's target without effects. The returned call
    /// is the one Approval admits and the handler executes.
    fn resolve_write(&self, call: ToolCall, _: CancellationToken) -> HostFuture<'_, ToolCall> {
        Box::pin(async move { Ok(call) })
    }
    /// Whether this call may run beside other calls of its batch. One driver
    /// serves every host tool of a Session, so the answer is per call; the
    /// default is [`crate::tool_registry::ToolConcurrency::Exclusive`].
    fn concurrency(&self, _: &ToolCall) -> crate::tool_registry::ToolConcurrency {
        crate::tool_registry::ToolConcurrency::Exclusive
    }
    fn execute(
        &self,
        call: ToolCall,
        context: ToolExecutionContext,
        cancel: CancellationToken,
    ) -> HostFuture<'_, ToolResult>;
}
pub struct ToolHost(pub Arc<dyn ToolDriver>);

#[rutis::service]
impl ToolHost {
    /// Runs one call through the host's tools as `caller` names the branch's
    /// execution. The driver is the implementation; this is the `toolHost`
    /// face ([tool contributions §2.1](../../../docs/architecture/rust-agent/tool-contributions.md#21-宿主工具的-toolhost-数据面)).
    ///
    /// This is raw driver execution: it does not resolve write targets or run
    /// Permission or Approval. The caller owns admission; model-driven calls
    /// must use the branch ToolExecutor flow before reaching the driver.
    /// `caller` identifies execution context and does not grant authority.
    pub async fn execute(
        &self,
        call: ToolCall,
        caller: ToolExecutionContext,
        cancelled: CancelledFn,
    ) -> Result<ToolResult, HostError> {
        let cancel = CancellationToken::new();
        let _dropped = cancel.clone().drop_guard();
        call_until_cancelled(
            cancelled,
            cancel.clone(),
            self.0.execute(call, caller, cancel),
        )
        .await
    }
}

/// What ContextPolicy hands a strategy: the entries from the previous cut
/// on, the previous result, the request whose context is compacted and the
/// cuts the retention rule allows.
#[derive(Clone)]
pub struct CompactionInput {
    /// The projected entries from the previous `retain_from` on.
    pub history: Vec<HistoryEntry>,
    pub checkpoint: Option<CompactionCheckpoint>,
    pub request: Arc<ModelRequest>,
    pub model: Arc<dyn ContextModel>,
    /// `retain_from` of the earliest cut whose kept tail fits the retention
    /// budget (for a manual step, at least the latest turn's start).
    pub retain_limit: Option<String>,
    /// Every legal cut, in order; a strategy returns one of their
    /// `retain_from`.
    pub cuts: Vec<CompactionCut>,
    pub trigger: CompactionTrigger,
    pub estimated_input_tokens: f64,
    pub baseline_source: BaselineSource,
    pub baseline_prompt_tokens: Option<f64>,
    pub delta_tokens: Option<f64>,
    pub provider_budget: Option<ProviderOutputBudgetFacts>,
    /// The earlier pass of a compaction ContextPolicy re-planned (§5.3), as
    /// it reported it: a pass given it continues the same request budget and
    /// its own counts, and the policy adds its model calls and usage to the
    /// earlier pass's.
    pub prior: Option<StrategyDiagnostics>,
}
/// A legal cut: `history[..entry]` is replaced, `history[entry..]` is kept.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CompactionCut {
    pub retain_from: String,
    pub entry: usize,
    /// At or before `retain_limit`.
    pub within_limit: bool,
}
impl CompactionInput {
    /// The latest cut within the retention limit or, when none is within it
    /// (a single long turn), the latest cut that keeps something, so the
    /// branch compacts instead of skipping until overflow. The cut that
    /// replaces everything is within the limit whenever no kept tail fits the
    /// bound (ContextCompaction §5.3).
    pub fn cut(&self) -> Option<&CompactionCut> {
        self.cuts
            .iter()
            .rev()
            .find(|cut| cut.within_limit)
            .or_else(|| {
                self.cuts
                    .iter()
                    .rev()
                    .find(|cut| self.may_fall_back_to(cut))
            })
    }
    /// Whether a cut outside the retention limit is allowed when none is
    /// within it.
    pub fn may_fall_back_to(&self, cut: &CompactionCut) -> bool {
        self.provider_budget.is_some() || cut.entry < self.history.len()
    }
}
#[derive(Debug, Clone)]
pub struct CompactionCheckpoint {
    pub retain_from: String,
    pub replacement: Arc<[Message]>,
    pub context_baseline: Arc<[ContextBaselineEntry]>,
    /// The parts of `replacement`: the strategy's messages, then the digest;
    /// the rest are the pinned inputs (ContextCompaction §4.3).
    pub replacement_parts: Option<ReplacementParts>,
}
/// Window facts of the model whose context is prepared.
pub trait ContextModel: Send + Sync + 'static {
    fn context_window(&self) -> f64;
    fn output_tokens(&self) -> f64;
    fn threshold_tokens(&self) -> f64;
    /// The budget that shapes automatic compaction (ContextCompaction §5.1):
    /// the input budget `context_window − output_tokens`, narrowed by a
    /// configured compaction window to at most that window minus the output
    /// allowance. The default is the physical input budget, which is what a
    /// model without a configured window shapes with.
    fn compaction_budget(&self) -> f64 {
        (self.context_window() - self.output_tokens()).max(0.)
    }
    fn count_tokens(&self, request: &ModelRequest) -> f64;
    /// Additive counting for persisted context statistics, or `None` when this
    /// model's complete-request count cannot be composed from contributions.
    fn contribution_counter(&self) -> Option<&dyn ContextCounter> {
        None
    }
}

/// A contribution counted with one [`ContextCounter::algorithm`]. Contributions
/// may be summed component by component only within that algorithm.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ContextContribution {
    pub serialized_bytes: u64,
    pub images: u64,
}

/// Additive counts whose fixed contribution is included exactly once per
/// request. For every request, estimating its fixed contribution plus its
/// message contributions must equal [`ContextModel::count_tokens`].
pub trait ContextCounter: Send + Sync {
    /// Stable identity of the counting rules, including serialization ranges.
    fn algorithm(&self) -> &str;
    fn fixed(
        &self,
        system: Option<&SystemPrompt>,
        tools: Option<&[ToolDefinition]>,
    ) -> ContextContribution;
    fn message(&self, message: &Message) -> ContextContribution;
    fn estimate(&self, contribution: ContextContribution) -> f64;
}
/// A strategy's diagnostics: its model calls, their summed usage and its own
/// record.
#[derive(Debug, Clone)]
pub struct StrategyDiagnostics {
    pub model_call_count: u64,
    pub model_usage: Option<Usage>,
    pub record: CompactionStrategyRecord,
}
impl StrategyDiagnostics {
    /// Two passes of one compaction: the model calls and the usage summed,
    /// and the later pass's own record, which a strategy continues from
    /// `prior` (ContextCompaction §5.3).
    pub fn sum(&self, next: &Self) -> Self {
        let mut model_usage = self.model_usage.clone();
        if let Some(next) = next.model_usage.clone() {
            add_usage(&mut model_usage, next);
        }
        Self {
            model_call_count: self.model_call_count + next.model_call_count,
            model_usage,
            record: next.record.clone(),
        }
    }
}

/// Adds one reply's usage into a compaction's running sum.
pub(crate) fn add_usage(total: &mut Option<Usage>, usage: Usage) {
    match total {
        None => *total = Some(usage),
        Some(sum) => {
            sum.prompt_tokens += usage.prompt_tokens;
            sum.completion_tokens += usage.completion_tokens;
            sum.total_tokens += usage.total_tokens;
            let cache = |a: Option<f64>, b: Option<f64>| match (a, b) {
                (None, None) => None,
                (a, b) => Some(a.unwrap_or(0.) + b.unwrap_or(0.)),
            };
            sum.cache_read_tokens = cache(sum.cache_read_tokens, usage.cache_read_tokens);
            sum.cache_write_tokens = cache(sum.cache_write_tokens, usage.cache_write_tokens);
            sum.reasoning_tokens = cache(sum.reasoning_tokens, usage.reasoning_tokens);
        }
    }
}
#[derive(Debug, Clone)]
pub enum StrategyOutcome {
    Completed {
        retain_from: String,
        replacement: Vec<Message>,
        diagnostics: StrategyDiagnostics,
    },
    Skipped {
        reason: String,
        diagnostics: StrategyDiagnostics,
    },
    /// The strategy failed after it ran; the diagnostics carry its calls,
    /// usage and duration (ContextCompaction §4.2).
    Failed {
        error: String,
        diagnostics: StrategyDiagnostics,
    },
}
/// Produces the replacement of the history before a cut. Replay never calls
/// it: a committed result is replayed by its record alone.
pub trait CompactionStrategy: Send + Sync + 'static {
    /// Written into `context/compaction-start` and the result.
    fn name(&self) -> &str;
    /// The planned token count of the messages `compact` returns: the summary's
    /// target plus its wrapper (ContextCompaction §4.2). The retention rule
    /// reserves it before the strategy runs; a reply that overshoots it is
    /// kept and reported (ContextCompaction §5.2). `budget` is the step's
    /// shaping budget: the physical input budget for manual cuts and output
    /// budget recovery, the compaction budget for the automatic trigger
    /// (ContextCompaction §5.3, #2236).
    fn replacement_size(&self, model: &dyn ContextModel, budget: f64) -> f64;
    fn compact(
        &self,
        input: CompactionInput,
        cancel: CancellationToken,
    ) -> HostFuture<'_, StrategyOutcome>;
}
/// An explicit optional binding, like `ContextModelHost`; the policy exists
/// when both are `Some`.
pub struct CompactionStrategyHost(pub Option<Arc<dyn CompactionStrategy>>);
pub trait ResolveContextModel: Send + Sync + 'static {
    /// A model exposing a contribution counter must resolve its algorithm and
    /// limits from provider/model, capabilities, config and metadata alone.
    /// Statistics recovery passes empty messages and absent system/tools;
    /// their saved contributions are not read again to resolve the counter.
    fn resolve(
        &self,
        request: Arc<ModelRequest>,
        cancel: CancellationToken,
    ) -> HostFuture<'_, Arc<dyn ContextModel>>;
}
/// An explicit optional policy binding keeps dependencies visible in every profile.
pub struct ContextModelHost(pub Option<Arc<dyn ResolveContextModel>>);

/// A Session file SessionStore stored. `path` is absolute on the Session's
/// resource node and names the same bytes for the file's whole life.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StoredSessionFile {
    pub file_id: String,
    pub path: PathBuf,
    pub bytes: u64,
}
/// The `sessionFiles` error codes: `not_found`, `invalid`, `too_large`,
/// `node_unavailable`, `cancelled` and `storage`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SessionFileErrorCode {
    NotFound,
    Invalid,
    TooLarge,
    NodeUnavailable,
    Cancelled,
    Storage,
}
#[derive(Debug, Clone, thiserror::Error)]
#[error("{message}")]
pub struct SessionFileError {
    pub code: SessionFileErrorCode,
    pub message: String,
}
/// The process service `sessionFiles`, provided by SessionStore: it stores a
/// Session file and answers which artifacts a Session owns (ADR 013 D1).
pub trait SessionFilesService: Send + Sync + 'static {
    /// Imports an authorized local source into an immutable Session file.
    fn import(
        &self,
        session_id: String,
        name: String,
        source: String,
        cancel: CancellationToken,
    ) -> Pin<Box<dyn Future<Output = Result<StoredSessionFile, SessionFileError>> + Send + '_>>
    {
        let _ = (session_id, name, source, cancel);
        Box::pin(async {
            Err(SessionFileError {
                code: SessionFileErrorCode::Invalid,
                message: "File import is unavailable".into(),
            })
        })
    }
    /// Returns the byte length of an immutable file owned by the Session.
    fn size(
        &self,
        session_id: String,
        file_id: String,
        cancel: CancellationToken,
    ) -> Pin<Box<dyn Future<Output = Result<u64, SessionFileError>> + Send + '_>> {
        Box::pin(async move {
            let mut offset = 0;
            loop {
                let chunk = self
                    .read(session_id.clone(), file_id.clone(), offset, cancel.clone())
                    .await?;
                if chunk.is_empty() {
                    return Ok(offset);
                }
                offset += chunk.len() as u64;
            }
        })
    }

    /// Reads at most 64 KiB from an immutable file owned by the Session.
    fn read(
        &self,
        session_id: String,
        file_id: String,
        offset: u64,
        cancel: CancellationToken,
    ) -> Pin<Box<dyn Future<Output = Result<Vec<u8>, SessionFileError>> + Send + '_>> {
        let _ = (session_id, file_id, offset, cancel);
        Box::pin(async {
            Err(SessionFileError {
                code: SessionFileErrorCode::Invalid,
                message: "File reading is unavailable".into(),
            })
        })
    }

    /// Stores `content` once, read-only, as the file `name` owned by
    /// `session_id`. Cancellation takes effect until the file is committed;
    /// afterwards the reply stands.
    fn put(
        &self,
        session_id: String,
        name: String,
        content: Vec<u8>,
        cancel: CancellationToken,
    ) -> Pin<Box<dyn Future<Output = Result<StoredSessionFile, SessionFileError>> + Send + '_>>;
    /// Records `path` as output owned by `session_id`; a repeated path is a
    /// no-op. The caller has checked the path against its own output root.
    fn register(
        &self,
        session_id: String,
        path: PathBuf,
    ) -> Pin<Box<dyn Future<Output = Result<(), SessionFileError>> + Send + '_>>;
    /// Whether `session_id` owns the artifact at `path`, a resolved absolute
    /// path: an exact registered output path, or an attachment path inside
    /// the directory of an owned file id (ADR 013 D3). A query failure is an
    /// error, which denies access.
    fn owns(
        &self,
        session_id: String,
        path: PathBuf,
    ) -> Pin<Box<dyn Future<Output = Result<bool, SessionFileError>> + Send + '_>>;
    /// Every path `session_id` owns: a Session file's directory and each
    /// registered output path.
    fn owned_paths(
        &self,
        session_id: String,
    ) -> Pin<Box<dyn Future<Output = Result<Vec<PathBuf>, SessionFileError>> + Send + '_>>;
}
/// The process service `sessionFiles`, provided by SessionStore, so that its
/// consumers name no App Server type.
pub struct SessionFiles(pub Arc<dyn SessionFilesService>);

pub struct IdentityContext;
impl PrepareContext for IdentityContext {
    fn prepare(
        &self,
        request: Arc<ModelRequest>,
        _: ContextSource,
        cancel: CancellationToken,
    ) -> HostFuture<'_, Arc<ModelRequest>> {
        Box::pin(async move {
            if cancel.is_cancelled() {
                Err(HostError::Cancelled("Context preparation cancelled".into()))
            } else {
                Ok(request)
            }
        })
    }
}
