use crate::*;
use serde::{Deserialize, Serialize};
use std::collections::HashSet;
use std::sync::Arc;

/// Whether the model id names `word` as a whole word: case-insensitively, on
/// the `.`, `/`, `_` and `-` boundaries the Provider layer recognizes. The
/// operation recognizer and the adapter router read the same word families
/// through this one predicate, so an id the recognizer serves and an id the
/// router refuses cannot disagree about what a family is: `seedancechat`
/// names no family, and `doubao-seedance` names `seedance`.
pub fn in_word_family(model_id: &str, word: &str) -> bool {
    model_id
        .to_ascii_lowercase()
        .split(['.', '/', '_', '-'])
        .any(|part| part == word)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum ModelProtocol {
    #[serde(rename = "openai-chat")]
    OpenaiChat,
    #[serde(rename = "openai-compatible")]
    OpenaiCompatible,
    #[serde(rename = "openai-responses")]
    OpenaiResponses,
    #[serde(rename = "xai")]
    Xai,
    #[serde(rename = "xai-responses")]
    XaiResponses,
    #[serde(rename = "anthropic")]
    Anthropic,
    #[serde(rename = "gemini")]
    Gemini,
    #[serde(rename = "bedrock")]
    Bedrock,
}

/// Non-secret connection declaration. Credentials are rebound in Provider
/// memory; this identity remains valid across Session unload and restore.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct StartupConnectionSource {
    pub id: String,
    pub api_format: ModelProtocol,
    pub base_url: String,
    pub auth: StartupAuth,
    pub header_names: Vec<String>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum StartupAuth {
    Anonymous,
    ApiKey,
    Bearer,
}

/// Adopted startup policy, copied with the model at a branch cut and into
/// newly created native members and summary requests. Contains no secrets.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ModelStartup {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub connection: Option<StartupConnectionSource>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub auto_compact_window: Option<u64>,
    /// The startup window was adopted from an explicit `--autocompact auto`:
    /// it holds no value, yet it is a deliberate choice a persisted
    /// compaction setting may not override (#2235 PR 1b). False for explicit
    /// token and percentage values, which `auto_compact_window` already
    /// carries, so their serialization stays unchanged.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub auto_compact_window_explicit: bool,
}

/// Declared limits of one model request on the selected provider.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ModelInputLimits {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_images: Option<std::num::NonZeroU32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_request_bytes: Option<std::num::NonZeroU32>,
}

/// The adopted capabilities of a model: an exact value a Session carries and
/// ContextCompaction reads. Both limits are required and positive; absence is
/// a property of the catalog, which carries [`CatalogCapabilities`] and
/// converts through [`CatalogCapabilities::declared`].
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ModelCapabilities {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub input_limits: Option<ModelInputLimits>,
    pub modalities: Vec<String>,
    pub tool_calling: bool,
    pub streaming: bool,
    pub structured_output: bool,
    pub vision: bool,
    pub audio: bool,
    pub reasoning: bool,
    pub context_window: u64,
    pub max_output_tokens: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provider_state: Option<JsonObject>,
}

impl ModelCapabilities {
    /// A capability value that states both limits; there is no default one,
    /// because a model's window is a declared fact.
    pub fn with_limits(context_window: u64, max_output_tokens: u64) -> Self {
        Self {
            input_limits: None,
            modalities: vec!["text".into()],
            tool_calling: true,
            streaming: true,
            structured_output: true,
            vision: false,
            audio: false,
            reasoning: false,
            context_window,
            max_output_tokens,
            provider_state: None,
        }
    }
}

/// The capabilities of a catalog entry. It has the same fields as
/// [`ModelCapabilities`], but either limit is absent until a source declares
/// it (the provider descriptor, a bundled-catalog match, or a user override).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CatalogCapabilities {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub input_limits: Option<ModelInputLimits>,
    pub modalities: Vec<String>,
    pub tool_calling: bool,
    pub streaming: bool,
    pub structured_output: bool,
    pub vision: bool,
    pub audio: bool,
    pub reasoning: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub context_window: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_output_tokens: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provider_state: Option<JsonObject>,
}

impl Default for CatalogCapabilities {
    fn default() -> Self {
        Self {
            input_limits: None,
            modalities: vec!["text".into()],
            tool_calling: true,
            streaming: true,
            structured_output: true,
            vision: false,
            audio: false,
            reasoning: false,
            context_window: None,
            max_output_tokens: None,
            provider_state: None,
        }
    }
}

impl CatalogCapabilities {
    /// A catalog value with both limits declared.
    pub fn with_limits(context_window: u64, max_output_tokens: u64) -> Self {
        Self {
            context_window: Some(context_window),
            max_output_tokens: Some(max_output_tokens),
            ..Self::default()
        }
    }

    /// The wire names of the limits no source declares, in a stable order.
    pub fn missing_limits(&self) -> Vec<String> {
        let mut missing = Vec::new();
        if self.context_window.is_none() {
            missing.push("contextWindow".into());
        }
        if self.max_output_tokens.is_none() {
            missing.push("maxOutputTokens".into());
        }
        missing
    }

    /// The adopted value, or `None` while a limit is undeclared. This is the
    /// only conversion into [`ModelCapabilities`], so it is where adoption
    /// refuses a model with no declared window.
    pub fn declared(&self) -> Option<ModelCapabilities> {
        Some(ModelCapabilities {
            input_limits: self.input_limits,
            modalities: self.modalities.clone(),
            tool_calling: self.tool_calling,
            streaming: self.streaming,
            structured_output: self.structured_output,
            vision: self.vision,
            audio: self.audio,
            reasoning: self.reasoning,
            context_window: self.context_window?,
            max_output_tokens: self.max_output_tokens?,
            provider_state: self.provider_state.clone(),
        })
    }
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ModelReasoning {
    pub supported: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_enabled: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mode: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub effort: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub effort_options: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub level: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub level_options: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub verbosity: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub verbosity_options: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub interleaved: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub summaries: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub visibility: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub continuation: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub budget: Option<ReasoningBudget>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub notes: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub off: Option<ReasoningOff>,
}

impl ModelReasoning {
    /// The efforts this declaration offers: its `effortOptions`, plus `none`
    /// when it carries a reasoning-off mapping and does not already list that
    /// value. A caller that also requires reasoning to be supported reads
    /// [`Self::supported`] beside it.
    pub fn offered_efforts(&self) -> Vec<String> {
        let mut efforts = self.effort_options.clone().unwrap_or_default();
        if self.off.is_some() && !efforts.iter().any(|effort| effort == "none") {
            efforts.push("none".into());
        }
        efforts
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ReasoningBudget {
    pub min: Option<f64>,
    pub max: Option<f64>,
    pub default: Option<f64>,
    pub unit: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum ReasoningOff {
    ThinkingType { value: String },
    ThinkingBudget { value: u64 },
    EnableThinking { value: bool },
    ChatTemplateKwargs { keys: Vec<String> },
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ModelServiceTier {
    pub supported: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub options: Vec<String>,
}

impl ModelServiceTier {
    /// A declaration that offers nothing: no tiers, and no default.
    pub fn unavailable() -> Self {
        Self {
            supported: false,
            default: None,
            options: Vec::new(),
        }
    }

    /// The capability this declaration states: `supported` means a usable set.
    /// An option is a tier name, so surrounding space is dropped and an empty
    /// one is no tier; a declaration left with none is unavailable. A default
    /// the options do not offer is dropped, because it names no tier the model
    /// offers and another value would be a choice nobody declared, and a
    /// declaration that names no default keeps none.
    pub fn usable(self) -> Self {
        let Self {
            supported,
            default,
            options,
        } = self;
        let mut seen = HashSet::new();
        let options: Vec<String> = options
            .into_iter()
            .map(|option| option.trim().to_owned())
            .filter(|option| !option.is_empty() && seen.insert(option.clone()))
            .collect();
        if !supported || options.is_empty() {
            return Self::unavailable();
        }
        let default = default.map(|default| default.trim().to_owned());
        Self {
            supported: true,
            default: default.filter(|default| options.contains(default)),
            options,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ModelCapabilitySnapshot {
    pub target: ModelId,
    pub capabilities: ModelCapabilities,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "crate::optional_non_null"
    )]
    pub reasoning: Option<ModelReasoning>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "crate::optional_non_null"
    )]
    pub service_tier: Option<ModelServiceTier>,
}

impl ModelCapabilitySnapshot {
    pub fn validate_for(&self, provider_id: &str, model_id: &str) -> Result<(), &'static str> {
        if provider_id.is_empty()
            || model_id.is_empty()
            || self.target.provider_id.is_empty()
            || self.target.model_id.is_empty()
        {
            return Err("model identity must be nonempty");
        }
        if self.target.provider_id != provider_id || self.target.model_id != model_id {
            return Err("capability snapshot target does not match request");
        }
        if self.capabilities.context_window == 0
            || self.capabilities.max_output_tokens == 0
            || self.capabilities.context_window > crate::JS_MAX_SAFE_INTEGER
            || self.capabilities.max_output_tokens > crate::JS_MAX_SAFE_INTEGER
        {
            return Err("model limits must be positive safe JSON integers");
        }
        Ok(())
    }
}

/// One model Provider would select for a non-conversational use, with the
/// `<category>.<operation>` ids its catalog entry declares (Modality §9.2).
/// It carries no limits: such a use does not run a chat request. `protocol`
/// is the model's route: the adapter row a provider resolves to is read from
/// it when its catalog id names no row (Modality A.2).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ModalityModelSnapshot {
    pub target: ModelId,
    /// The declared operation ids, in the catalog's order.
    pub operations: Vec<String>,
    pub protocol: ModelProtocol,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum SummaryStyle {
    #[serde(rename = "auto")]
    Auto,
    #[serde(rename = "concise")]
    Concise,
    #[serde(rename = "detailed")]
    Detailed,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ThinkingType {
    #[serde(rename = "enabled")]
    Enabled,
    #[serde(rename = "disabled")]
    Disabled,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum AnthropicThinkingType {
    #[serde(rename = "adaptive")]
    Adaptive,
    #[serde(rename = "enabled")]
    Enabled,
    #[serde(rename = "disabled")]
    Disabled,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum BaselineSource {
    #[serde(rename = "provider_baseline")]
    ProviderBaseline,
    #[serde(rename = "full_estimate")]
    FullEstimate,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum CompactionReason {
    #[serde(rename = "auto")]
    Auto,
    #[serde(rename = "manual")]
    Manual,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum CompactionTrigger {
    #[serde(rename = "threshold")]
    Threshold,
    #[serde(rename = "provider_output_budget_exhausted")]
    ProviderOutputBudgetExhausted,
    #[serde(rename = "manual")]
    Manual,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum CompactionCoverage {
    #[serde(rename = "full")]
    Full,
    #[serde(rename = "partial_recent")]
    PartialRecent,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum BudgetEstimateSource {
    #[serde(rename = "actual")]
    Actual,
    #[serde(rename = "estimated")]
    Estimated,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum CompactionFallbackReason {
    #[serde(rename = "chunk_overflow")]
    ChunkOverflow,
    #[serde(rename = "empty_summary")]
    EmptySummary,
    #[serde(rename = "budget_preflight_empty")]
    BudgetPreflightEmpty,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ProviderOutputBudgetFacts {
    #[serde(with = "crate::finite_number")]
    pub input_tokens: f64,
    #[serde(with = "crate::finite_number")]
    pub context_window: f64,
    #[serde(with = "crate::finite_number")]
    pub requested_max_tokens: f64,
    #[serde(with = "crate::finite_number")]
    pub allowed_max_tokens: f64,
    #[serde(with = "crate::finite_number")]
    pub ratio: f64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Usage {
    #[serde(with = "crate::finite_number")]
    pub prompt_tokens: f64,
    #[serde(with = "crate::finite_number")]
    pub completion_tokens: f64,
    #[serde(with = "crate::finite_number")]
    pub total_tokens: f64,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "crate::optional_non_null"
    )]
    #[serde(serialize_with = "crate::finite_number::serialize_optional")]
    pub cache_read_tokens: Option<f64>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "crate::optional_non_null"
    )]
    #[serde(serialize_with = "crate::finite_number::serialize_optional")]
    pub cache_write_tokens: Option<f64>,
    /// The part of `completion_tokens` spent thinking, already inside the
    /// completion and the total. It is the count the protocol adapter gives:
    /// absent when the adapter gives none, and zero when Gemini or a Responses
    /// adapter reads a missing field as zero, as it does for the cached count.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "crate::optional_non_null"
    )]
    #[serde(serialize_with = "crate::finite_number::serialize_optional")]
    pub reasoning_tokens: Option<f64>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "crate::optional_non_null"
    )]
    #[serde(serialize_with = "crate::finite_number::serialize_optional")]
    pub cost: Option<f64>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "crate::optional_non_null"
    )]
    pub currency: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct OpenAiProviderOptions {
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "crate::optional_non_null"
    )]
    pub reasoning_effort: Option<String>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "crate::optional_non_null"
    )]
    pub service_tier: Option<String>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "crate::optional_non_null"
    )]
    pub summary: Option<SummaryStyle>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "crate::optional_non_null"
    )]
    pub interleaved_thinking: Option<bool>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct CompatibleThinking {
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "crate::optional_non_null"
    )]
    #[serde(rename = "type")]
    pub thinking_type: Option<ThinkingType>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct OpenAiCompatibleProviderOptions {
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "crate::optional_non_null"
    )]
    pub reasoning_effort: Option<String>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "crate::optional_non_null"
    )]
    pub service_tier: Option<String>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "crate::optional_non_null"
    )]
    pub interleaved_thinking: Option<bool>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "crate::optional_non_null"
    )]
    pub thinking: Option<CompatibleThinking>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "crate::optional_non_null"
    )]
    #[serde(rename = "enable_thinking")]
    pub enable_thinking: Option<bool>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct AnthropicThinking {
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "crate::optional_non_null"
    )]
    #[serde(rename = "type")]
    pub thinking_type: Option<AnthropicThinkingType>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "crate::optional_non_null"
    )]
    #[serde(serialize_with = "crate::finite_number::serialize_optional")]
    pub budget_tokens: Option<f64>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct AnthropicProviderOptions {
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "crate::optional_non_null"
    )]
    pub effort: Option<String>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "crate::optional_non_null"
    )]
    pub thinking: Option<AnthropicThinking>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "crate::optional_non_null"
    )]
    pub send_reasoning: Option<bool>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "crate::optional_non_null"
    )]
    pub interleaved_thinking: Option<bool>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct EffortProviderOptions {
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "crate::optional_non_null"
    )]
    pub reasoning_effort: Option<String>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "crate::optional_non_null"
    )]
    pub interleaved_thinking: Option<bool>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct GeminiThinkingConfig {
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "crate::optional_non_null"
    )]
    #[serde(serialize_with = "crate::finite_number::serialize_optional")]
    pub thinking_budget: Option<f64>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "crate::optional_non_null"
    )]
    pub include_thoughts: Option<bool>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct GeminiProviderOptions {
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "crate::optional_non_null"
    )]
    pub thinking_config: Option<GeminiThinkingConfig>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ProviderOptions {
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "crate::optional_non_null"
    )]
    pub openai: Option<OpenAiProviderOptions>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "crate::optional_non_null"
    )]
    #[serde(rename = "openai-compatible")]
    pub openai_compatible: Option<OpenAiCompatibleProviderOptions>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "crate::optional_non_null"
    )]
    pub anthropic: Option<AnthropicProviderOptions>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "crate::optional_non_null"
    )]
    pub gemini: Option<GeminiProviderOptions>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "crate::optional_non_null"
    )]
    pub deepseek: Option<EffortProviderOptions>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "crate::optional_non_null"
    )]
    pub moonshotai: Option<EffortProviderOptions>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "crate::optional_non_null"
    )]
    pub xai: Option<EffortProviderOptions>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "crate::optional_non_null"
    )]
    pub zenmux: Option<EffortProviderOptions>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "crate::optional_non_null"
    )]
    pub aihubmix: Option<EffortProviderOptions>,
}

/// The preferences an adoption applies on top of a model's base configuration,
/// in the spelling a client requests them. Derived from an adopted
/// configuration and its protocol when a client reads them back; absent when
/// there are none.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ModelPreferences {
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "crate::optional_non_null"
    )]
    pub reasoning_effort: Option<String>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "crate::optional_non_null"
    )]
    pub service_tier: Option<String>,
}

/// One field of a Session preference update: a value sets it and
/// `{action:"clear"}` removes the Session's value.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum PreferenceUpdate {
    Value(String),
    Clear(ClearPreference),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ClearPreference {
    action: ClearAction,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
enum ClearAction {
    Clear,
}

/// A per-field request to set a preference or use its model-declared value.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ModelPreferenceUpdate {
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "crate::optional_non_null"
    )]
    pub reasoning_effort: Option<PreferenceUpdate>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "crate::optional_non_null"
    )]
    pub service_tier: Option<PreferenceUpdate>,
}

impl ModelPreferenceUpdate {
    pub fn is_empty(&self) -> bool {
        self.reasoning_effort.is_none() && self.service_tier.is_none()
    }

    /// The values to apply; a cleared field contributes none.
    pub fn values(&self) -> ModelPreferences {
        ModelPreferences {
            reasoning_effort: self
                .reasoning_effort
                .as_ref()
                .and_then(PreferenceUpdate::value)
                .cloned(),
            service_tier: self
                .service_tier
                .as_ref()
                .and_then(PreferenceUpdate::value)
                .cloned(),
        }
    }

    pub fn clears_reasoning(&self) -> bool {
        self.reasoning_effort
            .as_ref()
            .is_some_and(PreferenceUpdate::is_clear)
    }

    pub fn clears_service_tier(&self) -> bool {
        self.service_tier
            .as_ref()
            .is_some_and(PreferenceUpdate::is_clear)
    }
}

impl PreferenceUpdate {
    pub const CLEAR: Self = Self::Clear(ClearPreference {
        action: ClearAction::Clear,
    });

    pub fn value(&self) -> Option<&String> {
        match self {
            Self::Value(value) => Some(value),
            Self::Clear(_) => None,
        }
    }

    fn is_clear(&self) -> bool {
        matches!(self, Self::Clear(_))
    }
}

impl From<ModelPreferences> for ModelPreferenceUpdate {
    fn from(preferences: ModelPreferences) -> Self {
        Self {
            reasoning_effort: preferences.reasoning_effort.map(PreferenceUpdate::Value),
            service_tier: preferences.service_tier.map(PreferenceUpdate::Value),
        }
    }
}

/// An assertion on the configuration inherited at a native Session cut.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SessionConfigExpectation {
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "crate::optional_non_null"
    )]
    pub model_id: Option<String>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "crate::optional_non_null"
    )]
    pub permission_preset: Option<crate::PermissionPreset>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "crate::optional_non_null"
    )]
    pub reasoning_effort: Option<PreferenceUpdate>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ProviderReasoningConfig {
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "crate::optional_non_null"
    )]
    pub enabled: Option<EnabledReasoning>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "crate::optional_non_null"
    )]
    pub effort: Option<String>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "crate::optional_non_null"
    )]
    #[serde(serialize_with = "crate::finite_number::serialize_optional")]
    pub budget_tokens: Option<f64>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "crate::optional_non_null"
    )]
    pub summary: Option<SummaryStyle>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "crate::optional_non_null"
    )]
    pub include_thoughts: Option<bool>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "crate::optional_non_null"
    )]
    pub interleaved_thinking: Option<bool>,
}

/// The TypeScript contract permits `true` or omission, but never `false`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EnabledReasoning;
impl Serialize for EnabledReasoning {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_bool(true)
    }
}
impl<'de> Deserialize<'de> for EnabledReasoning {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        if bool::deserialize(deserializer)? {
            Ok(Self)
        } else {
            Err(serde::de::Error::custom(
                "reasoning.enabled must be true when present",
            ))
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ModelConfig {
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "crate::optional_non_null"
    )]
    #[serde(serialize_with = "crate::finite_number::serialize_optional")]
    pub temperature: Option<f64>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "crate::optional_non_null"
    )]
    #[serde(serialize_with = "crate::finite_number::serialize_optional")]
    pub max_tokens: Option<f64>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "crate::optional_non_null"
    )]
    #[serde(serialize_with = "crate::finite_number::serialize_optional")]
    pub top_p: Option<f64>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "crate::optional_non_null"
    )]
    #[serde(serialize_with = "crate::finite_number::serialize_optional")]
    pub top_k: Option<f64>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "crate::optional_non_null"
    )]
    pub stop_sequences: Option<Vec<String>>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "crate::optional_non_null"
    )]
    pub reasoning: Option<ProviderReasoningConfig>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "crate::optional_non_null"
    )]
    pub provider_options: Option<ProviderOptions>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type")]
pub enum CacheControl {
    #[serde(rename = "ephemeral")]
    Ephemeral,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", deny_unknown_fields)]
pub enum SystemPromptPart {
    #[serde(rename = "text")]
    Text {
        text: String,
        #[serde(
            default,
            skip_serializing_if = "Option::is_none",
            deserialize_with = "crate::optional_non_null"
        )]
        cache_control: Option<CacheControl>,
    },
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum SystemPrompt {
    Text(String),
    Parts(Vec<SystemPromptPart>),
}

/// The active turn's adopted operator input in the projected model request.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum TurnInput {
    Background,
    Operator(usize),
}

impl From<Option<usize>> for TurnInput {
    fn from(index: Option<usize>) -> Self {
        index.map_or(Self::Background, Self::Operator)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum IosPolicyName {
    #[serde(rename = "ios_nano_v1")]
    Nano,
    #[serde(rename = "ios_store_v1")]
    Store,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct IosClientPolicy {
    pub name: IosPolicyName,
    pub issuer: String,
    pub subject: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct IosExecutionPolicy {
    pub owner: String,
    pub client_policy: IosClientPolicy,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct RequestMetadata {
    /// Operator message position for this turn, or background when it has no operator input.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub turn_input: Option<TurnInput>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "crate::optional_non_null"
    )]
    pub session_id: Option<String>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "crate::optional_non_null"
    )]
    pub run_id: Option<String>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "crate::optional_non_null"
    )]
    pub trace_id: Option<String>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "crate::optional_non_null"
    )]
    pub turn_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub startup: Option<ModelStartup>,
    /// Shared-host ticket constraints for the inputs carried by this request.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub ios_execution_policies: Vec<IosExecutionPolicy>,
    /// The Agent profile whose prompt the branch runs: the profile it last
    /// adopted. An adoption from a profile records it; a model selection and a
    /// preference update carry it into the new configuration, and only
    /// another adoption replaces it.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "crate::optional_non_null"
    )]
    pub agent_id: Option<String>,
    #[serde(flatten)]
    pub extensions: JsonObject,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ModelRequest {
    pub provider_id: String,
    pub model_id: String,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "crate::optional_non_null"
    )]
    pub capability_snapshot: Option<ModelCapabilitySnapshot>,
    pub messages: Vec<Arc<Message>>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "crate::optional_non_null"
    )]
    pub tools: Option<Arc<Vec<ToolDefinition>>>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "crate::optional_non_null"
    )]
    pub system: Option<Arc<SystemPrompt>>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "crate::optional_non_null"
    )]
    pub config: Option<ModelConfig>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "crate::optional_non_null"
    )]
    pub metadata: Option<RequestMetadata>,
}

impl ModelRequest {
    /// The active operator message. Requests predating turn provenance use their last user role.
    pub fn operator_message(&self) -> Option<usize> {
        match self
            .metadata
            .as_ref()
            .and_then(|metadata| metadata.turn_input)
        {
            Some(TurnInput::Background) => None,
            Some(TurnInput::Operator(index)) => Some(index),
            None => self
                .messages
                .iter()
                .rposition(|message| message.role == crate::Role::User),
        }
    }

    pub fn new(
        provider_id: impl Into<String>,
        model_id: impl Into<String>,
        messages: Vec<Message>,
    ) -> Self {
        Self {
            provider_id: provider_id.into(),
            model_id: model_id.into(),
            capability_snapshot: None,
            messages: messages.into_iter().map(Arc::new).collect(),
            tools: None,
            system: None,
            config: None,
            metadata: None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct CompactionUsage {
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "crate::optional_non_null"
    )]
    #[serde(serialize_with = "crate::finite_number::serialize_optional")]
    pub input_tokens: Option<f64>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "crate::optional_non_null"
    )]
    #[serde(serialize_with = "crate::finite_number::serialize_optional")]
    pub output_tokens: Option<f64>,
}

/// Strategy-neutral diagnostics of a compaction: ContextPolicy fills the
/// common part, the strategy owns `strategy`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct CompactionDiagnosticsRecord {
    pub reason: CompactionReason,
    pub trigger: CompactionTrigger,
    /// Timeline event id of the first event kept verbatim; absent when the
    /// strategy found no cut.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "crate::optional_non_null"
    )]
    pub retain_from: Option<String>,
    /// Timeline event id the cut must not pass, unless under recovery.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "crate::optional_non_null"
    )]
    pub retain_limit: Option<String>,
    /// The request before compaction, from `count_tokens`.
    #[serde(with = "crate::finite_number")]
    pub estimated_input_tokens: f64,
    /// The projected candidate request, from `count_tokens`, including one
    /// rejected by validation; absent when no candidate could be projected.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "crate::optional_non_null"
    )]
    #[serde(serialize_with = "crate::finite_number::serialize_optional")]
    pub estimated_output_tokens: Option<f64>,
    #[serde(with = "crate::safe_integer")]
    pub entries_replaced: u64,
    #[serde(with = "crate::safe_integer")]
    pub model_call_count: u64,
    #[serde(with = "crate::safe_integer")]
    pub duration_ms: u64,
    /// The usage the strategy's replies reported, summed; absent when it sent
    /// no request.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "crate::optional_non_null"
    )]
    pub model_usage: Option<Usage>,
    /// Present on a completed compaction whose parts it cannot shrink exceed
    /// `0.5 × B` on their own; descriptive, and no decision reads it.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "crate::optional_non_null"
    )]
    pub insufficient_space: Option<InsufficientSpace>,
    pub strategy: CompactionStrategyRecord,
}

/// The parts that keep a completed compaction above `0.5 × B`: the largest
/// first, until their sizes cover the excess.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct InsufficientSpace {
    pub parts: Vec<InsufficientSpacePart>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct InsufficientSpacePart {
    pub part: InsufficientSpacePartName,
    #[serde(with = "crate::finite_number")]
    pub tokens: f64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum InsufficientSpacePartName {
    SystemPrompt,
    Tools,
    AppendedMessages,
    KeyedBaseline,
    PinnedInputs,
    Digest,
    Summary,
}

impl InsufficientSpacePartName {
    /// The part's name as the record spells it.
    pub fn name(self) -> &'static str {
        match self {
            Self::SystemPrompt => "systemPrompt",
            Self::Tools => "tools",
            Self::AppendedMessages => "appendedMessages",
            Self::KeyedBaseline => "keyedBaseline",
            Self::PinnedInputs => "pinnedInputs",
            Self::Digest => "digest",
            Self::Summary => "summary",
        }
    }
}

/// The strategy's own diagnostics: `kind` names the strategy, the other
/// fields are its own.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CompactionStrategyRecord {
    pub kind: String,
    #[serde(flatten)]
    pub details: JsonObject,
}

/// The completed compaction's folded display; its body is read separately.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct CompactionSummary {
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        with = "crate::optional_safe_integer"
    )]
    pub start: Option<u64>,
    pub strategy: String,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "crate::optional_non_null"
    )]
    pub insufficient_space: Option<InsufficientSpace>,
}

/// One completed compaction's complete detail response.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct CompactionDetail {
    pub event_id: String,
    #[serde(with = "crate::safe_integer")]
    pub sequence: u64,
    pub data: ContextCompactionData,
}
