mod drivers;
mod editing;
mod face;
mod legacy;
pub(crate) mod management;
mod models;
pub(crate) mod naming;
mod new_api;
pub(crate) mod persistence;
mod preferences;
pub(crate) use preferences::expresses_service_tier;
mod query;
#[cfg(feature = "testing")]
pub mod read_work;
mod remote;
pub use query::{ModelPage, ModelQuery};
pub(crate) mod scoped_routes;
mod secrets;
mod startup;
mod view;
use crate::protocol::optional_non_null;
pub use dim_agent_capabilities::provider_service::{
    AutoCompactWindow, AutoCompactWindowElevation, StartupConnectionInput, StartupInput,
};
pub use dim_agent_types::ModelPreferences;
pub use editing::{
    ConnectionInput, CreateProvider, ManagementUpdateSummary, ProbeProvider, ProbeResult,
    ProviderPatch, UpdateReply, UpdateReplyKind,
};
pub use legacy::{
    ImportResult, LEGACY_METADATA_FIELDS, LEGACY_PROVIDER_FIELDS, LegacyConversion, LegacyRow,
    LegacySelection, LegacySnapshot, convert_legacy_provider, convert_legacy_selection,
    legacy_omitted_fields, read_legacy_source,
};
pub use models::{ModelUpdateReply, PreferencesPatch, PreferencesUpdateReply, VersionReply};
use secrets::StaticCredential;
pub use secrets::{ProviderSecret, ProviderSecretHost, ResolveProviderSecret};
pub use startup::StartupSelection;
pub use view::{
    ManagementInfo, ManagementModelPage, ManagementPage, ManagementPageRequest, ManagementProvider,
    ManagementView, ModelsListed,
};

use crate::{
    codex_oauth::OpenAICodexOAuthService,
    grok_oauth::GrokOAuthService,
    managed_oauth,
    managed_provider::{
        AccountSnapshot, CredentialLease, ManagedModel, ManagedProviders, SubscriptionExpiration,
        reason_excludes_modality,
    },
    model_catalog::{
        BundledCatalog, CatalogCapabilities, CatalogProvider, ModelEdit, ModelEntry, ModelMetadata,
        ModelSource, NewApiEndpoint, ProviderProjection, declarations_hold, declare,
        declare_supplied_limits, declared_limit_values, drop_undeclared_limits,
        infer_capability_edits, limit_valid, limits_valid, rebase_override,
    },
    storage::SqliteStorage,
};
use dim_agent_capabilities::context_model::output_allowance;
use dim_agent_capabilities::host::*;
use dim_agent_runtime::{AgentError, Names};
use dim_agent_types::{
    IosExecutionPolicy, MessageContent, MessagePart, ModalityModelSnapshot,
    ModelCapabilitySnapshot, ModelConfig, ModelFailureKind, ModelId, ModelRequest, ModelSelection,
    ProviderPresentation, in_word_family,
};
use futures_util::future::BoxFuture as SharedFuture;
use reqwest::Client;
use rusqlite::{OptionalExtension, params};
use rutis::Ctx;
use rutis::host::{BoxFuture, CtxHost, DynPlugin, Effect, ErrorKind, Key, TypeKey};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet, HashMap, HashSet},
    num::NonZeroUsize,
    path::Path,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::sync::OnceCell;
use tokio_util::{sync::CancellationToken, task::TaskTracker};

#[derive(Debug, thiserror::Error)]
pub enum ProviderError {
    #[error("Provider or model was not found")]
    NotFound,
    #[error("{0}")]
    Conflict(String),
    #[error("Managed provider catalog is stale; refresh or sign in before retrying")]
    CatalogStale {
        provider_id: String,
        expected_version: u32,
        current_version: u32,
        issuer: Option<String>,
        subject: Option<String>,
    },
    #[error("Managed account changed during the operation; reread account status")]
    AccountChanged,
    #[error("{0}")]
    InvalidConfig(String),
    #[error("{0}")]
    Unsupported(String),
    #[error("Provider authentication is required")]
    AuthRequired,
    #[error("Provider authentication was rejected")]
    AuthFailed,
    #[error("Provider request failed")]
    TransportFailed,
    #[error("Provider operation cancelled")]
    Cancelled,
    #[error("Provider operation failed")]
    Failed,
}

impl From<HostError> for ProviderError {
    fn from(error: HostError) -> Self {
        match error {
            HostError::Cancelled(_) => Self::Cancelled,
            HostError::Failed {
                kind: HostErrorKind::OwnerClosed,
                ..
            } => Self::Cancelled,
            HostError::Failed {
                kind: HostErrorKind::InvalidRequest,
                message,
                ..
            } => Self::InvalidConfig(message),
            HostError::Failed {
                kind: HostErrorKind::Unsupported,
                message,
                ..
            } => Self::Unsupported(message),
            HostError::Failed {
                kind:
                    HostErrorKind::Http {
                        status: Some(401 | 403),
                        ..
                    },
                ..
            } => Self::AuthFailed,
            HostError::Failed {
                kind: HostErrorKind::Transport | HostErrorKind::Http { .. },
                ..
            } => Self::TransportFailed,
            _ => Self::Failed,
        }
    }
}

impl From<AgentError> for ProviderError {
    fn from(_: AgentError) -> Self {
        Self::Failed
    }
}
impl From<managed_oauth::OAuthError> for ProviderError {
    fn from(error: managed_oauth::OAuthError) -> Self {
        use managed_oauth::OAuthError;
        match error {
            OAuthError::Missing | OAuthError::RecoveryRequired => Self::AuthRequired,
            OAuthError::Rejected => Self::AuthFailed,
            OAuthError::AccountChanged => Self::AccountChanged,
            OAuthError::Transient(Some(401 | 403)) => Self::AuthFailed,
            OAuthError::Transient(_) => Self::TransportFailed,
            OAuthError::Closed => Self::Cancelled,
            _ => Self::Failed,
        }
    }
}
impl From<crate::managed_provider::ManagedProviderError> for ProviderError {
    fn from(error: crate::managed_provider::ManagedProviderError) -> Self {
        match error.code {
            "account_required" | "account_recovery_required" => Self::AuthRequired,
            "account_changed" => Self::AccountChanged,
            "account_cancelled" | "service_reloading" => Self::Cancelled,
            "account_identity_rejected" => Self::AuthFailed,
            _ => Self::Failed,
        }
    }
}
impl From<rusqlite::Error> for ProviderError {
    fn from(_: rusqlite::Error) -> Self {
        Self::Failed
    }
}
impl From<serde_json::Error> for ProviderError {
    fn from(_: serde_json::Error) -> Self {
        Self::Failed
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProviderModel {
    pub id: String,
    pub name: String,
    pub endpoint: Option<ModelProtocol>,
    pub config: ModelConfig,
    pub capabilities: CatalogCapabilities,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub missing_limits: Vec<String>,
    pub unavailable_reason: Option<String>,
    #[serde(skip)]
    pub(crate) modality_unavailable_reason: Option<String>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub zdr: bool,
    pub metadata: Option<ModelMetadata>,
}

fn undeclared_limits(provider_id: &str, model: &ProviderModel) -> String {
    let missing = model.capabilities.missing_limits().join(" or ");
    let candidates = model
        .metadata
        .as_ref()
        .and_then(|metadata| metadata.identification.as_ref())
        .filter(|identification| identification.rule == "ambiguous")
        .map(|identification| {
            identification
                .candidates
                .iter()
                .map(|candidate| format!("{}/{}", candidate.provider_id, candidate.model_id))
                .collect::<Vec<_>>()
                .join(", ")
        })
        .filter(|candidates| !candidates.is_empty());
    let disagreement = match candidates {
        Some(candidates) => format!(", and the rows that name it disagree ({candidates})"),
        None => String::new(),
    };
    format!(
        "Model {provider_id}/{} declares no {missing}{disagreement}; declare the missing limits with provider.models.edit",
        model.id
    )
}

fn capability_snapshot(
    model: &ProviderModel,
    target: ModelId,
) -> Result<ModelCapabilitySnapshot, ProviderError> {
    let capabilities = model.capabilities.declared().ok_or_else(|| {
        ProviderError::InvalidConfig(undeclared_limits(&target.provider_id, model))
    })?;
    Ok(ModelCapabilitySnapshot {
        target,
        capabilities,
        reasoning: model.metadata.as_ref().and_then(|m| m.reasoning.clone()),
        service_tier: model.metadata.as_ref().and_then(|m| m.service_tier.clone()),
    })
}

#[derive(Clone, Debug, PartialEq)]
pub struct StoredSelection {
    pub protocol: ModelProtocol,
    pub snapshot: ModelCapabilitySnapshot,
}

#[derive(Clone, Debug, thiserror::Error, PartialEq, Eq)]
pub enum StoredSelectionError {
    #[error("Managed provider selection belongs to its account owner")]
    AccountOwned,
    #[error("Model was not found")]
    NotFound,
    #[error("Model is unavailable")]
    Unavailable {
        reason: Option<String>,
        disabled: bool,
        missing_limits: Vec<String>,
    },
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ProviderRecord {
    kind: ManagedRecordKind,
    account: AccountSnapshot,
    models: Vec<ManagedModel>,
    model_config_overrides: Vec<ModelEntry>,
    disabled_model_ids: Vec<String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    model_preferences: BTreeMap<String, ModelPreferences>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    glued_prefix: Option<String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    model_aliases: BTreeMap<String, String>,
    version: u32,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
enum ManagedRecordKind {
    Managed,
}
#[derive(Serialize, Deserialize)]
#[serde(untagged)]
enum PersistedProviderRecord {
    Managed(Box<ProviderRecord>),
    Static(Box<StaticProviderRecord>),
}
fn parse_provider_row(
    id: &str,
    version: u32,
    body: &str,
) -> Result<PersistedProviderRecord, HostError> {
    let record: PersistedProviderRecord =
        serde_json::from_str(body).map_err(|_| failure("Invalid persisted provider record"))?;
    match record {
        PersistedProviderRecord::Managed(record) => {
            validate_catalog(version, &record).map_err(failure)?;
            Ok(PersistedProviderRecord::Managed(record))
        }
        PersistedProviderRecord::Static(mut record) => {
            if record.version != version {
                return Err(failure("Provider version mismatch"));
            }
            validate_static_record(id, &mut record)?;
            Ok(PersistedProviderRecord::Static(record))
        }
    }
}
#[derive(Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StaticProviderRecord {
    kind: StaticRecordKind,
    display_name: String,
    driver_kind: String,
    auth: StaticAuth,
    #[serde(default)]
    credential_authority: CredentialAuthority,
    base_url: String,
    #[serde(default)]
    network: ModelNetwork,
    #[serde(default)]
    headers: HashMap<String, String>,
    credential: Option<StaticCredential>,
    models: Vec<ModelEntry>,
    #[serde(default)]
    remote_models: bool,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    endpoint_types: BTreeMap<String, NewApiEndpoint>,
    #[serde(skip)]
    routes: HashMap<String, ModelProtocol>,
    #[serde(skip)]
    bedrock_region: Option<String>,
    #[serde(default)]
    model_config_overrides: Vec<ModelEntry>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    user_models: Vec<ModelEntry>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    model_preferences: BTreeMap<String, ModelPreferences>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    endpoint_overrides: BTreeMap<String, NewApiEndpoint>,
    #[serde(default)]
    disabled_model_ids: Vec<String>,
    enabled: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    glued_prefix: Option<String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    model_aliases: BTreeMap<String, String>,
    #[serde(default)]
    definition_fingerprint: Option<String>,
    version: u32,
}

#[derive(Clone, Copy, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "lowercase")]
enum StaticRecordKind {
    Builtin,
    Custom,
}

impl StaticProviderRecord {
    pub fn is_builtin(&self) -> bool {
        self.kind == StaticRecordKind::Builtin
    }
    pub fn is_pristine_builtin(&self) -> bool {
        self.is_builtin() && self.version == 1
    }
    pub fn version(&self) -> u32 {
        self.version
    }
    pub fn with_version(mut self, version: u32) -> Self {
        self.version = version;
        self
    }
}

#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum CredentialAuthority {
    #[default]
    Static,
    OpenaiCodex,
    Grok,
}

const LEGACY_CODEX_ID: &str = "openai-codex";

fn managed_authority(provider_id: &str) -> CredentialAuthority {
    match provider_id {
        LEGACY_CODEX_ID => CredentialAuthority::OpenaiCodex,
        "grok-build" => CredentialAuthority::Grok,
        _ => CredentialAuthority::Static,
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(
    tag = "type",
    rename_all = "snake_case",
    rename_all_fields = "camelCase",
    deny_unknown_fields
)]
pub enum StaticAuth {
    ApiKey { header_name: String, prefix: String },
    Bearer,
    CustomHeader { header_name: String },
    Anonymous,
    AwsBedrock,
}

#[derive(Clone, Deserialize)]
#[serde(tag = "action", rename_all = "lowercase", deny_unknown_fields)]
pub enum CredentialUpdate {
    Keep,
    Clear,
    Set {
        value: String,
    },
    #[serde(rename = "set_aws")]
    SetAws {
        value: AwsCredentials,
    },
    #[serde(rename = "set_ref")]
    SetRef {
        reference: String,
    },
}

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ProviderSummary {
    pub provider_id: String,
    pub source: &'static str,
    pub display_name: String,
    pub driver_kind: String,
    pub auth: StaticAuth,
    pub credential_authority: CredentialAuthority,
    pub base_url: String,
    pub proxy_configured: bool,
    pub timeout_ms: Option<u64>,
    pub header_names: Vec<String>,
    pub credential_configured: bool,
    pub remote_model_list: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub glued_prefix: Option<String>,
    pub enabled: bool,
    pub version: u32,
}

#[derive(Clone, Debug, Serialize)]
pub struct ProviderList {
    pub providers: Vec<ProviderSummary>,
    pub errors: Vec<ProviderRecordError>,
}

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ProviderRecordError {
    pub provider_id: String,
    pub message: String,
}

impl ProviderRecord {
    fn check_write(
        &self,
        provider_id: &str,
        expected_version: u32,
        account: &AccountSnapshot,
    ) -> Result<(), ProviderError> {
        if self.version != expected_version {
            return Err(ProviderError::Conflict(
                "Provider version changed; reread before retrying".into(),
            ));
        }
        if account.account.is_none() || !same_account(&self.account, account) {
            return Err(ProviderError::CatalogStale {
                provider_id: provider_id.into(),
                expected_version,
                current_version: self.version,
                issuer: account
                    .account
                    .as_ref()
                    .map(|account| account.issuer.clone()),
                subject: account
                    .account
                    .as_ref()
                    .map(|account| account.subject.clone()),
            });
        }
        Ok(())
    }

    pub(crate) fn effective_models(&self, bundled: &BundledCatalog) -> Vec<EffectiveModel<'_>> {
        let projection = ProviderProjection {
            glued_prefix: self.glued_prefix.clone(),
            model_aliases: self.model_aliases.clone(),
            ..Default::default()
        };
        self.models
            .iter()
            .map(|source| {
                let replacement = self
                    .model_config_overrides
                    .iter()
                    .find(|entry| entry.model_id == source.entry.model_id);
                let mut entry = match replacement {
                    Some(replacement) => {
                        let mut pinned = replacement.clone();
                        infer_capability_edits(&source.entry, &mut pinned);
                        rebase_override(&source.entry, &pinned)
                    }
                    None => source.entry.clone(),
                };
                bundled.identify_entry(&projection, &mut entry);
                entry.resolve_service_tier(Some(source.protocol));
                let missing_limits = entry.capabilities.missing_limits();
                let unavailable = if source.excluded_from_every_use() {
                    Some(Unavailable::every_use(
                        source
                            .unavailable_reason
                            .as_deref()
                            .filter(|reason| *reason != "limits_undeclared")
                            .unwrap_or("provider_unavailable"),
                    ))
                } else {
                    limits_reason(source.unavailable_reason.clone(), &missing_limits)
                };
                EffectiveModel {
                    source,
                    entry,
                    missing_limits,
                    unavailable,
                    overridden: replacement.is_some(),
                }
            })
            .collect()
    }

    pub(super) fn model(&self, bundled: &BundledCatalog, model_id: &str) -> Option<ProviderModel> {
        let model = self
            .effective_models(bundled)
            .into_iter()
            .find(|model| model.entry.model_id == model_id)?;
        let name = model.entry.display_name.clone();
        Some(project_model(model, name))
    }

    fn catalog(&self, bundled: &BundledCatalog) -> ProviderCatalog {
        #[cfg(feature = "testing")]
        read_work::catalog_projection();
        let effective = self.effective_models(bundled);
        let names = naming::unique(effective.iter().map(|model| &model.entry));
        let models = effective
            .into_iter()
            .zip(names)
            .map(|(model, name)| project_model(model, name))
            .collect();
        ProviderCatalog {
            account: Some(self.account.clone()),
            version: self.version,
            disabled_model_ids: self.disabled_model_ids.clone(),
            models,
        }
    }
}

fn project_model(model: EffectiveModel<'_>, name: String) -> ProviderModel {
    let (unavailable_reason, modality_unavailable_reason) = catalog_reasons(&model.unavailable);
    ProviderModel {
        id: model.entry.model_id,
        name,
        endpoint: Some(model.source.protocol),
        config: ModelConfig {
            max_tokens: model.entry.capabilities.declared().map(|capabilities| {
                output_allowance(capabilities.context_window, capabilities.max_output_tokens) as f64
            }),
            ..Default::default()
        },
        capabilities: model.entry.capabilities,
        missing_limits: model.missing_limits,
        unavailable_reason,
        modality_unavailable_reason,
        zdr: model.source.zdr,
        metadata: model.entry.metadata,
    }
}

pub(crate) struct EffectiveModel<'a> {
    pub source: &'a ManagedModel,
    pub entry: ModelEntry,
    pub missing_limits: Vec<String>,
    pub unavailable: Option<Unavailable>,
    pub overridden: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Unavailable {
    pub reason: String,
    pub excludes_modality: bool,
}

impl Unavailable {
    fn every_use(reason: &str) -> Self {
        Self {
            reason: reason.to_owned(),
            excludes_modality: true,
        }
    }

    fn conversational(reason: &str) -> Self {
        Self {
            reason: reason.to_owned(),
            excludes_modality: false,
        }
    }

    fn of(reason: String) -> Self {
        Self {
            excludes_modality: reason_excludes_modality(&reason),
            reason,
        }
    }

    fn modality_reason(&self) -> Option<String> {
        self.excludes_modality.then(|| self.reason.clone())
    }
}

fn catalog_reasons(unavailable: &Option<Unavailable>) -> (Option<String>, Option<String>) {
    (
        unavailable
            .as_ref()
            .map(|unavailable| unavailable.reason.clone()),
        unavailable.as_ref().and_then(Unavailable::modality_reason),
    )
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProviderCatalog {
    pub account: Option<AccountSnapshot>,
    pub models: Vec<ProviderModel>,
    pub disabled_model_ids: Vec<String>,
    pub version: u32,
}
impl ProviderCatalog {
    fn apply_startup_limits(&mut self, context: Option<u64>, output: Option<u64>) {
        for model in &mut self.models {
            if let Some(limit) = context {
                model.capabilities.context_window = Some(limit);
            }
            if let Some(limit) = output {
                model.capabilities.max_output_tokens = Some(limit);
            }
            model.missing_limits = model.capabilities.missing_limits();
            if model.unavailable_reason.as_deref() == Some("limits_undeclared")
                && model.missing_limits.is_empty()
            {
                model.unavailable_reason = None;
            }
            if let (Some(window), Some(declared)) = (
                model.capabilities.context_window,
                model.capabilities.max_output_tokens,
            ) {
                model.config.max_tokens = Some(output_allowance(window, declared) as f64);
            }
        }
    }

    fn selectable(&self, id: &str) -> Option<&ProviderModel> {
        self.models.iter().find(|model| {
            model.id == id
                && model.unavailable_reason.is_none()
                && !self.disabled_model_ids.contains(&model.id)
        })
    }

    fn selectable_modality(&self, id: &str) -> Option<&ProviderModel> {
        self.models.iter().find(|model| {
            model.id == id
                && model.modality_unavailable_reason.is_none()
                && !self.disabled_model_ids.contains(&model.id)
        })
    }
}

const KNOWN_IMAGE_MODELS: &[&str] = &[
    "arcship-image",
    "gpt-image-2",
    "gpt-image-2.5-flare",
    "gpt-image-2.5-sunburst",
    "gpt-image-2.5-flare-2026-09-08",
    "gpt-image-2.5-sunburst-2026-09-08",
    "grok-imagine-image",
    "grok-imagine-image-2.0",
    "grok-imagine-image-quality",
];

impl ProviderModel {
    fn modality_operations(&self) -> Option<Vec<String>> {
        let raw = self.metadata.as_ref().map(|metadata| &metadata.raw);
        let field = |name: &str| raw.and_then(|raw| raw.get(name));
        if let Some(values) = field("modalityCapabilities").and_then(serde_json::Value::as_array) {
            let operations: Vec<String> = values
                .iter()
                .filter_map(serde_json::Value::as_str)
                .map(str::to_owned)
                .collect();
            return (!operations.is_empty()).then_some(operations);
        }
        let modalities = |direction: &str| -> Vec<&str> {
            field("modalities")
                .and_then(|modalities| modalities.get(direction))
                .and_then(serde_json::Value::as_array)
                .map(|values| {
                    values
                        .iter()
                        .filter_map(serde_json::Value::as_str)
                        .collect()
                })
                .unwrap_or_default()
        };
        let (input, output) = (modalities("input"), modalities("output"));
        let kind = field("type")
            .and_then(serde_json::Value::as_str)
            .and_then(crate::model_catalog::kind_of);
        let image_opt_out = field("imageGeneration") == Some(&serde_json::Value::Bool(false));
        let image_operations = || -> Vec<&'static str> {
            let mut operations = vec!["image.generate"];
            if input.contains(&"image")
                || KNOWN_IMAGE_MODELS.contains(&self.id.as_str())
                || in_word_family(&self.id, "seedream")
            {
                operations.push("image.edit");
            }
            operations
        };
        match kind.as_deref() {
            Some("video" | "video-generation") => Some(vec!["video.generate".to_owned()]),
            Some("speech" | "speech-synthesis" | "tts") => {
                Some(vec!["speech.synthesize".to_owned()])
            }
            Some("transcription" | "speech-transcription" | "stt") => {
                Some(vec!["speech.transcribe".to_owned()])
            }
            Some("image" | "image-generation")
                if output.is_empty() || output.contains(&"image") =>
            {
                (!image_opt_out)
                    .then(|| image_operations().into_iter().map(str::to_owned).collect())
            }
            Some("image-edit") => (!image_opt_out).then_some(vec!["image.edit".to_owned()]),
            Some("chat" | "other") | None => {
                let mut operations: Vec<&str> = Vec::new();
                if !image_opt_out {
                    let image = KNOWN_IMAGE_MODELS.contains(&self.id.as_str())
                        || in_word_family(&self.id, "seedream")
                        || field("imageGeneration") == Some(&serde_json::Value::Bool(true))
                        || output == ["image"];
                    if image {
                        operations.extend(image_operations());
                    }
                }
                let minimax_h3 = in_word_family(&self.id, "minimax")
                    && in_word_family(&self.id, "h3")
                    && !in_word_family(&self.id, "image");
                if output == ["video"] || in_word_family(&self.id, "seedance") || minimax_h3 {
                    operations.push("video.generate");
                }
                if output == ["audio"] {
                    operations.push("speech.synthesize");
                }
                (!operations.is_empty())
                    .then_some(operations.iter().map(|id| (*id).to_owned()).collect())
            }
            Some(_) => None,
        }
    }

    fn realtime(&self) -> Result<Option<RealtimeDeclaration>, String> {
        let Some(value) = self.metadata.as_ref().and_then(|metadata| {
            metadata
                .raw
                .get("realtime")
                .filter(|value| !value.is_null())
        }) else {
            return Ok(None);
        };
        serde_json::from_value(value.clone())
            .map(Some)
            .map_err(|_| "The model's realtime declaration needs a protocol and a path".to_owned())
    }
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ProviderSelection {
    pub provider_id: String,
    pub model_id: String,
    pub version: u32,
}

pub fn read_stored_static(
    connection: &rusqlite::Connection,
    provider_id: &str,
) -> dim_agent_runtime::Result<Option<StaticProviderRecord>> {
    persistence::static_read(connection, provider_id, persistence::Models::All)
}

pub fn write_stored_static(
    connection: &rusqlite::Connection,
    provider_id: &str,
    record: &StaticProviderRecord,
) -> dim_agent_runtime::Result<()> {
    persistence::write_pinned(
        connection,
        provider_id,
        record.version,
        &serde_json::to_string(record).map_err(storage)?,
    )?;
    Ok(())
}

pub fn parse_static(
    provider_id: &str,
    version: u32,
    body: &str,
) -> Result<StaticProviderRecord, HostError> {
    let mut record: StaticProviderRecord =
        serde_json::from_str(body).map_err(|_| failure("Invalid persisted provider record"))?;
    if record.version != version {
        return Err(failure("Provider version mismatch"));
    }
    validate_static_record(provider_id, &mut record)?;
    Ok(record)
}

fn validate_static_record(
    provider_id: &str,
    record: &mut StaticProviderRecord,
) -> Result<(), HostError> {
    if record.credential_authority != managed_authority(provider_id) {
        return Err(failure("Invalid provider credential authority"));
    }
    let managed = record.credential_authority != CredentialAuthority::Static;
    if managed {
        let (driver, base_url) = match record.credential_authority {
            CredentialAuthority::OpenaiCodex => {
                ("openai-codex", "https://chatgpt.com/backend-api/codex")
            }
            CredentialAuthority::Grok => ("xai-grok-build", "https://api.x.ai/v1"),
            CredentialAuthority::Static => unreachable!(),
        };
        if record.kind != StaticRecordKind::Builtin
            || record.auth != StaticAuth::Bearer
            || record.driver_kind != driver
            || record.base_url != base_url
            || !record.headers.is_empty()
            || record.credential.is_some()
        {
            return Err(failure("Managed provider binding is read-only"));
        }
    } else if matches!(
        record.driver_kind.as_str(),
        "openai-codex" | "xai-grok-build"
    ) {
        return Err(failure(
            "Subscription driver requires its managed authority",
        ));
    }
    if provider_id.trim().is_empty() || record.display_name.trim().is_empty() {
        return Err(failure("Provider identity and name must not be empty"));
    }
    if let Some(proxy) = &record.network.proxy {
        let url = reqwest::Url::parse(proxy).map_err(|_| failure("Invalid provider proxy URL"))?;
        if !matches!(url.scheme(), "http" | "https")
            || url.host_str().is_none()
            || url.query().is_some()
            || url.fragment().is_some()
            || !matches!(url.path(), "" | "/")
        {
            return Err(failure("Provider proxy must be an HTTP or HTTPS root URL"));
        }
    }
    if record
        .network
        .timeout_ms
        .is_some_and(|value| value == 0 || value > dim_agent_types::JS_MAX_SAFE_INTEGER)
    {
        return Err(failure(
            "Provider timeout must be a positive safe JSON integer",
        ));
    }
    record.bedrock_region = None;
    if record.kind == StaticRecordKind::Custom || !record.base_url.is_empty() || record.enabled {
        let url = reqwest::Url::parse(&record.base_url)
            .map_err(|_| failure("Invalid provider base URL"))?;
        if !matches!(url.scheme(), "http" | "https")
            || !url.username().is_empty()
            || url.password().is_some()
            || url.query().is_some()
            || url.fragment().is_some()
        {
            return Err(failure(
                "Provider base URL must be HTTP(S) without credentials, query or fragment",
            ));
        }
        if record.driver_kind == "azure-openai"
            && (url.scheme() != "https"
                || !url.host_str().is_some_and(|host| {
                    host.ends_with(".openai.azure.com") || host.ends_with(".services.ai.azure.com")
                })
                || url.path().trim_end_matches('/') != "/openai")
        {
            return Err(failure(
                "Azure OpenAI base URL must be an official resource /openai endpoint",
            ));
        }
        if record.driver_kind == "amazon-bedrock" {
            let host = url.host_str().unwrap_or_default();
            let region = host
                .strip_prefix("bedrock-runtime.")
                .and_then(|value| value.strip_suffix(".amazonaws.com"))
                .filter(|value| {
                    !value.is_empty()
                        && value.bytes().all(|byte| {
                            byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-'
                        })
                });
            if url.scheme() != "https"
                || url.port().is_some()
                || url.path() != "/"
                || region.is_none()
            {
                return Err(failure(
                    "Amazon Bedrock base URL must be an official regional runtime endpoint",
                ));
            }
            record.bedrock_region = region.map(str::to_owned);
        }
    }
    if (record.auth == StaticAuth::AwsBedrock) != (record.driver_kind == "amazon-bedrock") {
        return Err(failure(
            "AWS Bedrock auth is only valid for the Amazon Bedrock driver",
        ));
    }
    if (record.kind == StaticRecordKind::Custom || record.enabled)
        && !drivers::supported(&record.driver_kind)
    {
        return Err(failure("Unsupported provider driver"));
    }
    for models in [
        &record.models,
        &record.model_config_overrides,
        &record.user_models,
    ] {
        let mut ids = HashSet::new();
        if models.iter().any(|model| {
            model.model_id.trim().is_empty()
                || model.display_name.trim().is_empty()
                || !ids.insert(&model.model_id)
                || !limits_valid(&model.capabilities)
                || !declarations_hold(model)
        }) {
            return Err(failure(
                "Provider contains invalid or duplicate model descriptors",
            ));
        }
    }
    if record.user_models.iter().any(|user| {
        record
            .models
            .iter()
            .chain(&record.model_config_overrides)
            .any(|model| model.model_id == user.model_id)
    }) {
        return Err(failure(
            "User models conflict with default models or descriptor overrides",
        ));
    }
    if !record.endpoint_overrides.is_empty()
        && (record.driver_kind != "new-api-router"
            || record.credential_authority != CredentialAuthority::Static
            || record
                .endpoint_overrides
                .values()
                .any(|endpoint| endpoint.protocol().is_none()))
    {
        return Err(failure(
            "Endpoint overrides require an executable static New API route",
        ));
    }
    let credential_header = match &record.auth {
        StaticAuth::ApiKey { header_name, .. } | StaticAuth::CustomHeader { header_name } => {
            Some(header_name.as_str())
        }
        StaticAuth::Bearer => Some("Authorization"),
        StaticAuth::Anonymous | StaticAuth::AwsBedrock => None,
    };
    let mut names = HashSet::new();
    for (name, value) in &record.headers {
        let header = reqwest::header::HeaderName::from_bytes(name.as_bytes())
            .map_err(|_| failure("Invalid HTTP header name"))?;
        let signer_owned = record.auth == StaticAuth::AwsBedrock
            && matches!(
                name.to_ascii_lowercase().as_str(),
                "authorization"
                    | "content-type"
                    | "host"
                    | "x-amz-date"
                    | "x-amz-content-sha256"
                    | "x-amz-security-token"
            );
        if !names.insert(header)
            || credential_header.is_some_and(|h| h.eq_ignore_ascii_case(name))
            || signer_owned
        {
            return Err(failure("Duplicate or conflicting credential header"));
        }
        reqwest::header::HeaderValue::from_str(value)
            .map_err(|_| failure("Invalid HTTP header value"))?;
    }
    if let Some(name) = credential_header {
        reqwest::header::HeaderName::from_bytes(name.as_bytes())
            .map_err(|_| failure("Invalid credential header"))?;
    }
    if let StaticAuth::ApiKey { prefix, .. } = &record.auth {
        reqwest::header::HeaderValue::from_str(prefix)
            .map_err(|_| failure("Invalid credential header prefix"))?;
    }
    if let Some(value) = &record.credential {
        match value {
            StaticCredential::Inline(value) => value.validate(&record.auth)?,
            StaticCredential::Reference { reference } => {
                if reference.trim().is_empty() || reference.chars().any(char::is_control) {
                    return Err(failure("Invalid provider secret reference"));
                }
            }
        }
    } else if !managed && record.enabled && record.auth != StaticAuth::Anonymous {
        return Err(failure("Enabled provider credential is required"));
    }
    let models = record
        .models
        .iter()
        .chain(&record.user_models)
        .map(|model| {
            record
                .model_config_overrides
                .iter()
                .find(|entry| entry.model_id == model.model_id)
                .unwrap_or(model)
        });
    record.routes = drivers::routes(
        &record.driver_kind,
        models,
        &record.endpoint_types,
        &record.endpoint_overrides,
    )?;
    Ok(())
}

fn static_entries(
    bundled: &BundledCatalog,
    provider_id: &str,
    record: &StaticProviderRecord,
) -> Vec<ModelEntry> {
    static_entries_with_overrides(bundled, provider_id, record, &record.model_config_overrides)
}

fn static_entries_with_overrides(
    bundled: &BundledCatalog,
    provider_id: &str,
    record: &StaticProviderRecord,
    overrides: &[ModelEntry],
) -> Vec<ModelEntry> {
    let models: Vec<_> = record
        .models
        .iter()
        .chain(&record.user_models)
        .cloned()
        .collect();
    bundled
        .effective_models(
            &ProviderProjection {
                provider_id: provider_id.to_owned(),
                source: Some(if record.kind == StaticRecordKind::Builtin {
                    ModelSource::Builtin
                } else {
                    ModelSource::Custom
                }),
                models: if record.remote_models {
                    record.user_models.clone()
                } else {
                    models.clone()
                },
                admitted_defaults: !record.remote_models,
                glued_prefix: record.glued_prefix.clone(),
                model_aliases: record.model_aliases.clone(),
                ..Default::default()
            },
            &models,
            overrides,
        )
        .into_iter()
        .filter(|entry| {
            record
                .models
                .iter()
                .chain(&record.user_models)
                .any(|m| m.model_id == entry.model_id)
        })
        .collect()
}

fn normalize_overrides(
    before: &[ModelEntry],
    after: &[ModelEntry],
    overrides: Vec<ModelEntry>,
) -> Vec<ModelEntry> {
    overrides
        .into_iter()
        .map(|mut pinned| {
            let base = after.iter().find(|entry| entry.model_id == pinned.model_id);
            let old = before
                .iter()
                .find(|entry| entry.model_id == pinned.model_id);
            let normalized = old.or(base).is_some();
            if let Some(comparison) = old.or(base) {
                infer_capability_edits(comparison, &mut pinned);
            }
            let mut result = match base {
                Some(base) => rebase_override(base, &pinned),
                None => pinned,
            };
            if normalized {
                result.normalized_override = true;
            }
            result
        })
        .collect()
}

fn normalize_static_overrides(
    bundled: &BundledCatalog,
    provider_id: &str,
    before: &StaticProviderRecord,
    after: &StaticProviderRecord,
) -> Vec<ModelEntry> {
    if before.model_config_overrides.is_empty() {
        return before.model_config_overrides.clone();
    }
    let before_entries = static_entries_with_overrides(bundled, provider_id, before, &[]);
    let after_entries = static_entries_with_overrides(bundled, provider_id, after, &[]);
    normalize_overrides(
        &before_entries,
        &after_entries,
        before.model_config_overrides.clone(),
    )
}

fn static_models(
    bundled: &BundledCatalog,
    provider_id: &str,
    record: &StaticProviderRecord,
    account_available: bool,
    chat_destination: Option<&str>,
) -> Vec<ProviderModel> {
    let entries = static_entries(bundled, provider_id, record);
    let chat_unavailable = bundled_chat_unavailable(bundled, provider_id, record, chat_destination);
    static_models_from_entries(record, account_available, entries, &chat_unavailable)
}

fn bundled_chat_unavailable(
    bundled: &BundledCatalog,
    provider_id: &str,
    record: &StaticProviderRecord,
    chat_destination: Option<&str>,
) -> BTreeSet<String> {
    if record.kind == StaticRecordKind::Builtin {
        bundled.chat_unavailable(provider_id, chat_destination.unwrap_or(&record.base_url))
    } else {
        BTreeSet::new()
    }
}

fn credential_header_name(auth: &StaticAuth) -> Option<&str> {
    match auth {
        StaticAuth::ApiKey {
            header_name,
            prefix,
        } if !(header_name.eq_ignore_ascii_case("authorization") && prefix == "Bearer ") => {
            Some(header_name)
        }
        StaticAuth::CustomHeader { header_name } => Some(header_name),
        StaticAuth::ApiKey { .. } => None,
        StaticAuth::Anonymous | StaticAuth::Bearer | StaticAuth::AwsBedrock => None,
    }
}

const PROVIDER_WEB_SEARCH: &str = "providerWebSearch";

fn static_official_route(record: &StaticProviderRecord, model_id: &str) -> bool {
    record.routes.get(model_id).is_some_and(|protocol| {
        dim_agent_types::deepseek_responses_base_url(
            *protocol,
            &record.base_url,
            model_id,
            record
                .headers
                .keys()
                .any(|name| name.eq_ignore_ascii_case("host"))
                || credential_header_name(&record.auth)
                    .is_some_and(|name| name.eq_ignore_ascii_case("host")),
        )
        .is_some()
    })
}

fn adopted_route(
    metadata: Option<&dim_agent_types::RequestMetadata>,
    snapshot: Option<&ModelCapabilitySnapshot>,
) -> Option<bool> {
    metadata
        .and_then(|metadata| metadata.extensions.get(PROVIDER_WEB_SEARCH))
        .and_then(Value::as_bool)
        .or_else(|| {
            snapshot
                .filter(|snapshot| snapshot.capabilities.provider_web_search)
                .map(|_| true)
        })
}

fn admitted_route(adopted: Option<bool>, live: bool) -> Result<bool, HostError> {
    if adopted.is_some_and(|adopted| adopted != live) {
        return Err(HostError::classified(
            HostErrorKind::InvalidRequest,
            "Model route changed; select the model again",
        ));
    }
    Ok(live)
}

fn static_models_from_entries(
    record: &StaticProviderRecord,
    account_available: bool,
    entries: Vec<ModelEntry>,
    chat_unavailable: &BTreeSet<String>,
) -> Vec<ProviderModel> {
    let names = naming::unique(&entries);
    entries
        .into_iter()
        .zip(names)
        .map(|(mut entry, name)| {
            entry.capabilities.provider_web_search = static_official_route(record, &entry.model_id);
            entry.resolve_service_tier(record.routes.get(&entry.model_id).copied());
            let missing_limits = entry.capabilities.missing_limits();
            let status_unavailable =
                matches!(entry.status, crate::model_catalog::ModelStatus::Unavailable);
            let chat_route_unavailable = chat_unavailable.contains(&entry.model_id);
            let chat_only_unavailable = !entry.capabilities.modalities.iter().any(|m| m == "text")
                || (record.driver_kind != "new-api-router"
                    && entry
                        .metadata
                        .as_ref()
                        .and_then(crate::model_catalog::model_kind)
                        .is_some_and(|kind| kind != "chat"));
            let provider_unavailable = !record.enabled
                || !record.routes.contains_key(&entry.model_id)
                || !account_available
                || (record.credential_authority == CredentialAuthority::Static
                    && record.auth != StaticAuth::Anonymous
                    && record.credential.is_none());
            let unavailable = if status_unavailable || provider_unavailable {
                Some(Unavailable::every_use("provider_unavailable"))
            } else if chat_only_unavailable || chat_route_unavailable {
                Some(Unavailable::conversational("provider_unavailable"))
            } else if !missing_limits.is_empty() {
                Some(Unavailable::conversational("limits_undeclared"))
            } else {
                None
            };
            let (unavailable_reason, modality_unavailable_reason) = catalog_reasons(&unavailable);
            let endpoint = record.routes.get(&entry.model_id).copied();
            ProviderModel {
                id: entry.model_id,
                name,
                endpoint,
                config: ModelConfig {
                    max_tokens: entry.capabilities.declared().map(|capabilities| {
                        output_allowance(
                            capabilities.context_window,
                            capabilities.max_output_tokens,
                        ) as f64
                    }),
                    ..Default::default()
                },
                capabilities: entry.capabilities,
                unavailable_reason,
                modality_unavailable_reason,
                missing_limits,
                zdr: false,
                metadata: entry.metadata,
            }
        })
        .collect()
}

fn can_list_models(
    bundled: &BundledCatalog,
    provider_id: &str,
    record: &StaticProviderRecord,
) -> bool {
    record.credential_authority == CredentialAuthority::Static
        && drivers::remote_model_list(&record.driver_kind)
        && !bundled
            .provider_header(provider_id)
            .and_then(|provider| provider.metadata)
            .is_some_and(|metadata| metadata.remote_model_list == Some(false))
}

fn reject_user_model_conflicts(
    record: &StaticProviderRecord,
    models: &[ModelEntry],
) -> Result<(), ProviderError> {
    let colliding: Vec<&str> = models
        .iter()
        .filter(|model| {
            record
                .user_models
                .iter()
                .any(|user| user.model_id == model.model_id)
        })
        .map(|model| model.model_id.as_str())
        .collect();
    if colliding.is_empty() {
        return Ok(());
    }
    Err(ProviderError::Conflict(format!(
        "Discovered models conflict with user-added models: {}. Delete them through provider.models.delete, then retry.",
        colliding.join(", ")
    )))
}

fn static_summary(
    bundled: &BundledCatalog,
    provider_id: String,
    record: StaticProviderRecord,
) -> ProviderSummary {
    let remote_model_list = can_list_models(bundled, &provider_id, &record);
    ProviderSummary {
        provider_id,
        source: if record.kind == StaticRecordKind::Builtin {
            "builtin"
        } else {
            "custom"
        },
        display_name: record.display_name,
        driver_kind: record.driver_kind,
        auth: record.auth,
        credential_authority: record.credential_authority,
        base_url: record.base_url,
        header_names: {
            let mut names: Vec<_> = record.headers.into_keys().collect();
            names.sort();
            names
        },
        credential_configured: record.credential.is_some(),
        remote_model_list,
        proxy_configured: record.network.proxy.is_some(),
        timeout_ms: record.network.timeout_ms,
        glued_prefix: record.glued_prefix,
        enabled: record.enabled,
        version: record.version,
    }
}

fn static_catalog(
    bundled: &BundledCatalog,
    provider_id: &str,
    record: &StaticProviderRecord,
    account_available: bool,
    chat_destination: Option<&str>,
) -> ProviderCatalog {
    #[cfg(feature = "testing")]
    read_work::catalog_projection();
    ProviderCatalog {
        account: None,
        models: static_models(
            bundled,
            provider_id,
            record,
            account_available,
            chat_destination,
        ),
        disabled_model_ids: record.disabled_model_ids.clone(),
        version: record.version,
    }
}

pub fn stored_selection(
    bundled: &BundledCatalog,
    provider_id: &str,
    record: &StaticProviderRecord,
    model_id: &str,
) -> Result<StoredSelection, StoredSelectionError> {
    if record.credential_authority != CredentialAuthority::Static {
        return Err(StoredSelectionError::AccountOwned);
    }
    let catalog = static_catalog(bundled, provider_id, record, true, None);
    let model = catalog
        .models
        .iter()
        .find(|model| model.id == model_id)
        .ok_or(StoredSelectionError::NotFound)?;
    let Some(selectable) = catalog.selectable(model_id) else {
        return Err(StoredSelectionError::Unavailable {
            reason: model.unavailable_reason.clone(),
            disabled: catalog.disabled_model_ids.iter().any(|id| id == model_id),
            missing_limits: model.missing_limits.clone(),
        });
    };
    let unavailable = StoredSelectionError::Unavailable {
        reason: Some("provider_unavailable".into()),
        disabled: false,
        missing_limits: selectable.missing_limits.clone(),
    };
    let protocol = selectable.endpoint.ok_or_else(|| unavailable.clone())?;
    let snapshot = capability_snapshot(
        selectable,
        ModelId {
            provider_id: provider_id.into(),
            model_id: model_id.into(),
        },
    )
    .map_err(|_| unavailable)?;
    Ok(StoredSelection { protocol, snapshot })
}

fn seeded(provider: &CatalogProvider) -> bool {
    matches!(provider.auth.kind.as_str(), "api_key" | "aws_bedrock")
        || managed_authority(&provider.provider_id) != CredentialAuthority::Static
}

fn bundled_seed(provider: CatalogProvider) -> Result<StaticProviderRecord, HostError> {
    let authority = managed_authority(&provider.provider_id);
    let endpoint_types = provider
        .metadata
        .as_ref()
        .and_then(|metadata| metadata.raw.as_ref())
        .map(|raw| raw.endpoint_type_by_model.clone())
        .unwrap_or_default();
    Ok(StaticProviderRecord {
        kind: StaticRecordKind::Builtin,
        display_name: provider.display_name.clone(),
        driver_kind: provider.driver_kind.clone(),
        auth: if authority == CredentialAuthority::Static {
            if provider.auth.kind == "aws_bedrock" {
                StaticAuth::AwsBedrock
            } else {
                StaticAuth::ApiKey {
                    header_name: provider
                        .auth
                        .header_name
                        .clone()
                        .unwrap_or_else(|| "Authorization".into()),
                    prefix: provider.auth.prefix.clone(),
                }
            }
        } else {
            StaticAuth::Bearer
        },
        credential_authority: authority,
        base_url: provider.default_base_url.clone().unwrap_or_default(),
        network: ModelNetwork::default(),
        headers: HashMap::new(),
        credential: None,
        models: provider.models,
        remote_models: false,
        endpoint_types,
        routes: HashMap::new(),
        bedrock_region: None,
        model_config_overrides: Vec::new(),
        user_models: Vec::new(),
        model_preferences: BTreeMap::new(),
        endpoint_overrides: BTreeMap::new(),
        disabled_model_ids: Vec::new(),
        enabled: authority != CredentialAuthority::Static,
        glued_prefix: None,
        model_aliases: BTreeMap::new(),
        definition_fingerprint: None,
        version: 1,
    })
}

fn bundled_seed_for(
    bundled: &BundledCatalog,
    provider_id: &str,
) -> Result<Option<StaticProviderRecord>, HostError> {
    let Some(mut provider) = bundled.provider_header(provider_id).filter(seeded) else {
        return Ok(None);
    };
    provider.models = bundled
        .bundled_models(provider_id)
        .expect("a bundled provider's models");
    let mut record = bundled_seed(provider)?;
    record.definition_fingerprint = bundled.fingerprint(provider_id).map(str::to_owned);
    Ok(Some(record))
}

fn reseed_candidate(
    previous: &StaticProviderRecord,
    mut definition: StaticProviderRecord,
) -> StaticProviderRecord {
    definition.base_url = previous.base_url.clone();
    definition.network = previous.network.clone();
    definition.headers = previous.headers.clone();
    definition.credential = previous.credential.clone();
    if previous.remote_models {
        definition.models = previous.models.clone();
        definition.remote_models = true;
    }
    definition.model_config_overrides = previous.model_config_overrides.clone();
    definition.user_models = previous.user_models.clone();
    definition.model_preferences = previous.model_preferences.clone();
    definition.endpoint_overrides = previous.endpoint_overrides.clone();
    definition.model_aliases = previous.model_aliases.clone();
    definition.glued_prefix = previous.glued_prefix.clone();
    definition.disabled_model_ids = previous.disabled_model_ids.clone();
    definition.enabled = previous.enabled && drivers::supported(&definition.driver_kind);
    definition
}

type AdoptionKey = (String, i64);
type AdoptionWaiter = tokio::sync::watch::Receiver<Option<Result<(), String>>>;

pub struct ProviderService {
    db: Arc<SqliteStorage>,
    sessions: Option<Arc<crate::storage::SessionStore>>,
    index: Option<Arc<crate::agents::AgentIndex>>,
    oauth: Arc<ManagedProviders>,
    codex: Arc<OpenAICodexOAuthService>,
    grok: Arc<GrokOAuthService>,
    secret_host: Option<Arc<ProviderSecretHost>>,
    host: Arc<ModelHost>,
    bundled: Arc<BundledCatalog>,
    client: OnceCell<Client>,
    stop: CancellationToken,
    tasks: TaskTracker,
    admission: Mutex<()>,
    adoptions: Mutex<HashMap<AdoptionKey, AdoptionWaiter>>,
    startup: Mutex<startup::StartupBindings>,
    #[cfg(feature = "testing")]
    before_retain_hold: Mutex<Option<Arc<testing::StartupRetainHold>>>,
    #[cfg(feature = "testing")]
    after_retain_hold: Mutex<Option<Arc<testing::StartupRetainHold>>>,
}
fn failure(error: impl std::fmt::Display) -> HostError {
    HostError::failed(error.to_string())
}
fn storage(error: impl std::fmt::Display) -> AgentError {
    AgentError::Storage(error.to_string())
}
fn same_account(a: &AccountSnapshot, b: &AccountSnapshot) -> bool {
    a.credential_epoch == b.credential_epoch && a.generation == b.generation
}
fn read_model_record(
    connection: &rusqlite::Connection,
    provider_id: &str,
    model_id: &str,
) -> dim_agent_runtime::Result<Option<PersistedProviderRecord>> {
    persistence::read(connection, provider_id, persistence::Models::One(model_id))
}

fn read_catalog(
    connection: &rusqlite::Connection,
    provider_id: &str,
) -> dim_agent_runtime::Result<Option<ProviderRecord>> {
    match persistence::read(connection, provider_id, persistence::Models::All)? {
        Some(PersistedProviderRecord::Managed(record)) => Ok(Some(*record)),
        Some(_) => Err(storage("Invalid managed catalog")),
        None => Ok(None),
    }
}
fn validate_catalog(version: u32, catalog: &ProviderRecord) -> dim_agent_runtime::Result<()> {
    if catalog.version != version {
        return Err(storage("Provider version mismatch"));
    }
    let mut ids = HashSet::new();
    if catalog.account.account.is_none()
        || catalog.models.iter().any(|model| {
            model.entry.model_id.trim().is_empty()
                || !ids.insert(&model.entry.model_id)
                || !limits_valid(&model.entry.capabilities)
                || (model.unavailable_reason.is_none()
                    && !model.entry.capabilities.missing_limits().is_empty())
        })
    {
        return Err(storage("Invalid persisted provider catalog"));
    }
    let mut overrides = HashSet::new();
    if catalog.model_config_overrides.iter().any(|model| {
        model.model_id.trim().is_empty()
            || !overrides.insert(&model.model_id)
            || !limits_valid(&model.capabilities)
            || !declarations_hold(model)
    }) {
        return Err(storage("Invalid persisted model override"));
    }
    Ok(())
}
pub(crate) fn rewrite_stored_limits(
    connection: &rusqlite::Connection,
) -> dim_agent_runtime::Result<()> {
    let mut query = connection
        .prepare("SELECT provider_id, record FROM providers")
        .map_err(storage)?;
    let rows = query
        .query_map([], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
        })
        .map_err(storage)?
        .collect::<rusqlite::Result<Vec<_>>>()
        .map_err(storage)?;
    for (id, body) in rows {
        let Ok(record) = serde_json::from_str::<PersistedProviderRecord>(&body) else {
            continue;
        };
        let (changed, body) = match record {
            PersistedProviderRecord::Static(mut record) => {
                let mut changed = false;
                for model in &mut record.models {
                    changed |= if record.remote_models || record.kind == StaticRecordKind::Builtin {
                        drop_undeclared_limits(model)
                    } else {
                        declare_supplied_limits(model)
                    };
                }
                for model in &mut record.model_config_overrides {
                    changed |= declare_supplied_limits(model);
                }
                for model in &mut record.user_models {
                    changed |= declare_supplied_limits(model);
                }
                (changed, serde_json::to_string(&*record).map_err(storage)?)
            }
            PersistedProviderRecord::Managed(mut record) => {
                let mut changed = false;
                for model in &mut record.models {
                    changed |= drop_undeclared_limits(&mut model.entry);
                    if !model.entry.capabilities.missing_limits().is_empty()
                        && model.unavailable_reason.is_none()
                    {
                        model.unavailable_reason = Some("limits_undeclared".into());
                        changed = true;
                    }
                }
                for model in &mut record.model_config_overrides {
                    changed |= drop_undeclared_limits(model);
                }
                (changed, serde_json::to_string(&*record).map_err(storage)?)
            }
        };
        if changed {
            connection
                .execute(
                    "UPDATE providers SET record=?2 WHERE provider_id=?1",
                    params![id, body],
                )
                .map_err(storage)?;
        }
    }
    Ok(())
}

pub(crate) fn limits_reason(
    reason: Option<String>,
    missing_limits: &[String],
) -> Option<Unavailable> {
    reason
        .filter(|reason| reason != "limits_undeclared")
        .or_else(|| (!missing_limits.is_empty()).then(|| "limits_undeclared".to_owned()))
        .map(Unavailable::of)
}

fn save_catalog(
    connection: &rusqlite::Connection,
    provider_id: &str,
    catalog: &ProviderRecord,
) -> dim_agent_runtime::Result<()> {
    persistence::write(
        connection,
        provider_id,
        catalog.version,
        &serde_json::to_string(catalog).map_err(storage)?,
    )
    .map_err(storage)?;
    Ok(())
}
impl SqliteStorage {
    pub(crate) async fn read_preferences(
        self: &Arc<Self>,
        provider_id: String,
        model_id: String,
    ) -> dim_agent_runtime::Result<Option<ModelPreferences>> {
        self.run_read(move |connection| {
            let value: Option<String> = connection
                .query_row(
                    "SELECT value FROM provider_model_state
                     WHERE provider_id=?1 AND model_id=?2 AND field='modelPreferences'",
                    params![provider_id, model_id],
                    |row| row.get(0),
                )
                .optional()
                .map_err(storage)?;
            value
                .map(|text| serde_json::from_str(&text).map_err(storage))
                .transpose()
        })
        .await
    }

    pub(crate) async fn read_selection(
        self: &Arc<Self>,
        scope: String,
    ) -> dim_agent_runtime::Result<Option<ProviderSelection>> {
        self.run_read(move |connection| {
            connection
                .query_row(
                    "SELECT provider_id, model_id, version FROM provider_selections WHERE scope=?1",
                    [scope],
                    |row| {
                        Ok(ProviderSelection {
                            provider_id: row.get(0)?,
                            model_id: row.get(1)?,
                            version: row.get(2)?,
                        })
                    },
                )
                .optional()
                .map_err(storage)
        })
        .await
    }

    pub(crate) async fn write_selection(
        self: &Arc<Self>,
        scope: String,
        expected_version: Option<u32>,
        target: ModelId,
    ) -> Result<ProviderSelection, ProviderError> {
        self.run(move |connection| {
            let tx = connection.transaction().map_err(storage)?;
            let version: Option<u32> = tx.query_row(
                "SELECT version FROM provider_selections WHERE scope=?1",
                [&scope], |row| row.get(0),
            ).optional().map_err(storage)?;
            if version != expected_version {
                return Ok(None);
            }
            let version = version.unwrap_or(0).checked_add(1)
                .ok_or_else(|| storage("selection version overflow"))?;
            tx.execute(
                "INSERT INTO provider_selections(scope,version,provider_id,model_id) VALUES (?1,?2,?3,?4)
                 ON CONFLICT(scope) DO UPDATE SET version=excluded.version,provider_id=excluded.provider_id,model_id=excluded.model_id",
                params![scope, version, target.provider_id, target.model_id],
            ).map_err(storage)?;
            tx.commit().map_err(storage)?;
            Ok(Some(ProviderSelection {
                provider_id: target.provider_id,
                model_id: target.model_id,
                version,
            }))
        }).await?.ok_or_else(|| ProviderError::Conflict("Selection version changed".into()))
    }
}

fn selection_scope(cwd: Option<&Path>) -> Result<String, HostError> {
    match cwd {
        None => Ok("global".into()),
        Some(path) if path.is_absolute() => Ok(format!(
            "workspace:{}",
            path.to_str()
                .ok_or_else(|| failure("Workspace path is not UTF-8"))?
        )),
        Some(_) => Err(failure("Workspace path must be absolute")),
    }
}
#[derive(Clone, Copy, PartialEq, Eq)]
enum Saved {
    Apply {
        clear_reasoning: bool,
        clear_service_tier: bool,
    },
    Withhold,
}

impl Saved {
    const ALL: Self = Self::Apply {
        clear_reasoning: false,
        clear_service_tier: false,
    };
}

impl ProviderService {
    async fn saved_preferences(
        self: &Arc<Self>,
        provider_id: &str,
        model_id: &str,
        cancel: &CancellationToken,
    ) -> Result<ModelPreferences, HostError> {
        let db = self.db.clone();
        let (provider_id, model_id) = (provider_id.to_owned(), model_id.to_owned());
        self.owned(cancel, move |_| {
            Box::pin(async move {
                db.read_preferences(provider_id, model_id)
                    .await
                    .map(Option::unwrap_or_default)
                    .map_err(failure)
            })
        })
        .await
    }

    async fn legacy_codex_visible(self: &Arc<Self>, cancel: &CancellationToken) -> bool {
        if !matches!(self.oauth.legacy_codex_hidden(cancel).await, Ok(false)) {
            return false;
        }
        if self
            .codex
            .status(cancel)
            .await
            .is_ok_and(|status| status.expires_at.is_some() || status.recovery_required)
        {
            return true;
        }
        let db = self.db.clone();
        let visible: Result<bool, HostError> = self.owned(cancel, move |_| {
            Box::pin(async move {
                db.run_read(|connection| {
                    connection.query_row(
                        "SELECT EXISTS(SELECT 1 FROM provider_model_state WHERE provider_id=?1)
                            OR EXISTS(SELECT 1 FROM provider_models WHERE provider_id=?1 AND source IN ('user','override'))
                            OR EXISTS(SELECT 1 FROM provider_selections WHERE provider_id=?1)",
                        [LEGACY_CODEX_ID], |row| row.get(0),
                    ).map_err(storage)
                }).await.map_err(failure)
            })
        }).await;
        visible.is_ok_and(|configured| configured)
    }

    async fn account_available(
        self: &Arc<Self>,
        provider_id: &str,
        cancel: &CancellationToken,
    ) -> Result<bool, HostError> {
        self.check(cancel)?;
        let authority = managed_authority(provider_id);
        if authority == CredentialAuthority::Static {
            return Ok(true);
        }
        let owner = self.clone();
        self.owned(cancel, move |cancel| {
            Box::pin(async move {
                let status = match authority {
                    CredentialAuthority::OpenaiCodex => owner.codex.status(&cancel).await,
                    CredentialAuthority::Grok => owner.grok.status(&cancel).await,
                    CredentialAuthority::Static => unreachable!(),
                };
                owner.check(&cancel)?;
                Ok(status.map_err(failure)?.authenticated)
            })
        })
        .await
    }

    async fn managed_credential(
        self: &Arc<Self>,
        authority: CredentialAuthority,
        rejected: Option<managed_oauth::CredentialLease>,
        cancel: &CancellationToken,
    ) -> Result<managed_oauth::CredentialLease, HostError> {
        let owner = self.clone();
        self.owned(cancel, move |cancel| {
            Box::pin(async move {
                let lease = match authority {
                    CredentialAuthority::OpenaiCodex => {
                        owner.codex.credential(rejected.as_ref(), &cancel).await
                    }
                    CredentialAuthority::Grok => {
                        owner.grok.credential(rejected.as_ref(), &cancel).await
                    }
                    CredentialAuthority::Static => unreachable!(),
                };
                owner.check(&cancel)?;
                lease.map_err(failure)
            })
        })
        .await
    }

    pub async fn catalog_for(
        self: &Arc<Self>,
        provider_id: String,
        cancel: &CancellationToken,
    ) -> Result<Option<ProviderCatalog>, HostError> {
        self.adopt_provider(&provider_id, cancel).await?;
        if self
            .oauth
            .contains(&provider_id, cancel)
            .await
            .map_err(failure)?
        {
            return self.catalog(provider_id, cancel).await;
        }
        let available = self.account_available(&provider_id, cancel).await?;
        let db = self.db.clone();
        let bundled = self.bundled.clone();
        self.owned(cancel, move |_| {
            Box::pin(async move {
                db.run_read(move |connection| {
                    Ok(read_stored_static(connection, &provider_id)?.map(|record| {
                        static_catalog(&bundled, &provider_id, &record, available, None)
                    }))
                })
                .await
                .map_err(failure)
            })
        })
        .await
    }
    pub(crate) async fn stored_protocol(
        self: &Arc<Self>,
        provider_id: &str,
        model_id: &str,
        cancel: &CancellationToken,
    ) -> Result<Option<ModelProtocol>, HostError> {
        self.adopt_provider(provider_id, cancel).await?;
        let provider_id = provider_id.to_owned();
        let model_id = model_id.to_owned();
        let db = self.db.clone();
        self.owned(cancel, move |_| {
            Box::pin(async move {
                db.run_read(move |connection| {
                    let Some(record) = read_model_record(connection, &provider_id, &model_id)?
                    else {
                        return Ok(None);
                    };
                    Ok(match record {
                        PersistedProviderRecord::Static(record) => record
                            .routes
                            .get(&model_id)
                            .copied()
                            .or_else(|| drivers::protocol(&record.driver_kind, &model_id)),
                        PersistedProviderRecord::Managed(record) => record
                            .models
                            .iter()
                            .find(|source| source.entry.model_id == model_id)
                            .map(|source| source.protocol),
                    })
                })
                .await
                .map_err(failure)
            })
        })
        .await
    }

    async fn catalog_target(
        self: &Arc<Self>,
        provider_id: String,
        model_id: String,
        chat_destination: Option<String>,
        cancel: &CancellationToken,
    ) -> Result<Option<ProviderCatalog>, HostError> {
        self.adopt_provider(&provider_id, cancel).await?;
        let account = if self
            .oauth
            .contains(&provider_id, cancel)
            .await
            .map_err(failure)?
        {
            Some(
                self.oauth
                    .status(&provider_id, cancel)
                    .await
                    .map_err(failure)?,
            )
        } else {
            None
        };
        let available = self.account_available(&provider_id, cancel).await?;
        let db = self.db.clone();
        let bundled = self.bundled.clone();
        self.owned(cancel, move |_| {
            Box::pin(async move {
                db.run_read(move |connection| {
                    let tx = connection.transaction().map_err(storage)?;
                    let Some(record) = read_model_record(&tx, &provider_id, &model_id)? else {
                        return Ok(None);
                    };
                    let mut catalog = match record {
                        PersistedProviderRecord::Static(record) => Some(static_catalog(
                            &bundled,
                            &provider_id,
                            &record,
                            available,
                            chat_destination.as_deref(),
                        )),
                        PersistedProviderRecord::Managed(record) => account
                            .filter(|a| a.account.is_some() && same_account(&record.account, a))
                            .map(|_| record.catalog(&bundled)),
                    };
                    if let Some(model) = catalog
                        .as_mut()
                        .and_then(|c| c.models.iter_mut().find(|m| m.id == model_id))
                    {
                        model.name = persistence::names(
                            &tx,
                            &bundled,
                            &provider_id,
                            std::slice::from_ref(&model_id),
                        )?
                        .remove(&model_id)
                        .ok_or_else(|| storage("Selected model disappeared"))?;
                    }
                    Ok(catalog)
                })
                .await
                .map_err(failure)
            })
        })
        .await
    }

    async fn activate_source(self: &Arc<Self>) -> Result<(), HostError> {
        let bundled = self.bundled.clone();
        let db = self.db.clone();
        self.owned(&CancellationToken::new(), move |_| Box::pin(async move {
            db.run(move |connection| {
                let tx = connection.transaction().map_err(storage)?;
                if !tx.query_row("SELECT EXISTS(SELECT 1 FROM provider_sources WHERE revision=?1)", [bundled.revision()], |r| r.get::<_,bool>(0)).map_err(storage)? {
                    tx.execute("INSERT INTO provider_sources VALUES (?1,?2)", params![bundled.revision(),bundled.image()]).map_err(storage)?;
                }
                tx.execute("INSERT INTO provider_catalog_revision VALUES (1,?1,1) ON CONFLICT(id) DO UPDATE SET revision=excluded.revision,activation=activation+1", [bundled.revision()]).map_err(storage)?;
                tx.execute("DELETE FROM provider_sources WHERE revision!=?1 AND NOT EXISTS (SELECT 1 FROM provider_bases WHERE provider_bases.revision=provider_sources.revision)",[bundled.revision()]).map_err(storage)?;
                tx.commit().map_err(storage)
            }).await.map_err(failure)
        })).await
    }

    async fn adopt_provider(
        self: &Arc<Self>,
        provider_id: &str,
        cancel: &CancellationToken,
    ) -> Result<(), HostError> {
        let id = provider_id.to_owned();
        let db = self.db.clone();
        let bundled = self.bundled.clone();
        let (activation, needed) = self
            .owned(cancel, move |_| {
                Box::pin(async move {
                    db.run_read(move |connection| {
                        let activation = persistence::catalog_activation(connection)?;
                        let needed =
                            persistence::needs_adopt(connection, &id, &bundled, activation)?;
                        Ok((activation, needed))
                    })
                    .await
                    .map_err(failure)
                })
            })
            .await?;
        if !needed {
            return Ok(());
        }
        self.adopt_provider_at(provider_id, activation, cancel)
            .await
    }

    async fn adopt_provider_at(
        self: &Arc<Self>,
        provider_id: &str,
        activation: i64,
        cancel: &CancellationToken,
    ) -> Result<(), HostError> {
        self.check(cancel)?;
        let key = (provider_id.to_owned(), activation);
        let mut rx = {
            let _admission = self.admission.lock().unwrap();
            self.check(cancel)?;
            let mut flights = self
                .adoptions
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if let Some(existing) = flights.get(&key) {
                existing.clone()
            } else {
                let (tx, rx) = tokio::sync::watch::channel(None);
                flights.insert(key.clone(), rx.clone());
                let owner = self.clone();
                let id = provider_id.to_owned();
                let stop = self.stop.clone();
                let flight_key = key.clone();
                self.tasks.spawn(async move {
                    struct ClearFlight {
                        owner: Arc<ProviderService>,
                        key: AdoptionKey,
                    }
                    impl Drop for ClearFlight {
                        fn drop(&mut self) {
                            self.owner
                                .adoptions
                                .lock()
                                .unwrap_or_else(std::sync::PoisonError::into_inner)
                                .remove(&self.key);
                        }
                    }
                    let clear = ClearFlight {
                        owner: owner.clone(),
                        key: flight_key,
                    };
                    let bundled = owner.bundled.clone();
                    let result = owner
                        .db
                        .run(move |connection| {
                            let tx = connection.transaction().map_err(storage)?;
                            persistence::adopt(&tx, &id, &bundled, &stop)?;
                            tx.commit().map_err(storage)
                        })
                        .await
                        .map_err(|error| error.to_string());
                    drop(clear);
                    let _ = tx.send(Some(result));
                });
                rx
            }
        };
        loop {
            if let Some(outcome) = rx.borrow_and_update().clone() {
                return outcome.map_err(failure);
            }
            tokio::select! {
                biased;
                _ = cancel.cancelled() => {
                    return Err(HostError::Cancelled("Provider operation cancelled".into()));
                }
                _ = self.stop.cancelled() => {
                    return Err(HostError::Cancelled("Provider service stopped".into()));
                }
                changed = rx.changed() => {
                    if changed.is_err() {
                        return Err(failure("Provider adoption task ended"));
                    }
                }
            }
        }
    }

    pub async fn list(
        self: &Arc<Self>,
        cancel: &CancellationToken,
    ) -> Result<ProviderList, HostError> {
        let db = self.db.clone();
        let bundled = self.bundled.clone();
        let show_legacy = self.legacy_codex_visible(cancel).await;
        let mut list = self
            .owned(cancel, move |_| {
                Box::pin(async move {
                    db.run_read(move |connection| {
                        let tx = connection.transaction().map_err(storage)?;
                        let mut result = ProviderList {
                            providers: Vec::new(),
                            errors: Vec::new(),
                        };
                        for id in persistence::ids(&tx, &bundled)? {
                            if id == LEGACY_CODEX_ID && !show_legacy {
                                continue;
                            }
                            match persistence::read(&tx, &id, persistence::Models::Header) {
                                Ok(Some(PersistedProviderRecord::Static(record))) => {
                                    result.providers.push(static_summary(&bundled, id, *record))
                                }
                                Ok(_) => {}
                                Err(error) => result.errors.push(ProviderRecordError {
                                    provider_id: id,
                                    message: error.to_string(),
                                }),
                            }
                        }
                        Ok(result)
                    })
                    .await
                    .map_err(failure)
                })
            })
            .await?;
        for provider in &mut list.providers {
            if provider.credential_authority != CredentialAuthority::Static {
                match self.account_available(&provider.provider_id, cancel).await {
                    Ok(available) => provider.credential_configured = available,
                    Err(error) => list.errors.push(ProviderRecordError {
                        provider_id: provider.provider_id.clone(),
                        message: error.to_string(),
                    }),
                }
            }
        }
        self.check(cancel)?;
        Ok(list)
    }

    pub async fn selectable_models(
        self: &Arc<Self>,
        cancel: &CancellationToken,
    ) -> Result<Vec<ModelCapabilitySnapshot>, HostError> {
        let mut models = Vec::new();
        let mut candidates = self.candidate_models(cancel).await?;
        candidates.sort_by(|a, b| a.provider_id.cmp(&b.provider_id));
        for target in candidates {
            let provider_id = target.provider_id;
            let catalog = match self
                .catalog_target(provider_id.clone(), target.model_id, None, cancel)
                .await
            {
                Ok(Some(catalog)) => catalog,
                _ => {
                    self.check(cancel)?;
                    continue;
                }
            };
            for model in &catalog.models {
                let Some(model) = catalog.selectable(&model.id) else {
                    continue;
                };
                models.push(
                    capability_snapshot(
                        model,
                        ModelId {
                            provider_id: provider_id.clone(),
                            model_id: model.id.clone(),
                        },
                    )
                    .map_err(|error| failure(error.to_string()))?,
                );
            }
        }
        Ok(models)
    }

    pub async fn selectable_modality_models(
        self: &Arc<Self>,
        cancel: &CancellationToken,
    ) -> Result<Vec<ModalityModelSnapshot>, HostError> {
        let mut models = Vec::new();
        let mut candidates = self.candidate_models(cancel).await?;
        candidates.sort_by(|a, b| a.provider_id.cmp(&b.provider_id));
        for target in candidates {
            let provider_id = target.provider_id;
            let catalog = match self
                .catalog_target(provider_id.clone(), target.model_id, None, cancel)
                .await
            {
                Ok(Some(catalog)) => catalog,
                _ => {
                    self.check(cancel)?;
                    continue;
                }
            };
            for model in &catalog.models {
                let Some(model) = catalog.selectable_modality(&model.id) else {
                    continue;
                };
                let Some(operations) = model.modality_operations() else {
                    continue;
                };
                let protocol = model.endpoint.expect("a modality-selectable model routes");
                models.push(ModalityModelSnapshot {
                    target: ModelId {
                        provider_id: provider_id.clone(),
                        model_id: model.id.clone(),
                    },
                    operations,
                    protocol,
                });
            }
        }
        Ok(models)
    }

    pub async fn delete_static(
        self: &Arc<Self>,
        provider_id: String,
        expected_version: u32,
        cancel: &CancellationToken,
    ) -> Result<(), ProviderError> {
        if self.oauth.contains(&provider_id, cancel).await? {
            return Err(ProviderError::Unsupported(
                "Managed Provider belongs to its account owner".into(),
            ));
        }
        let db = self.db.clone();
        let bundled = self.bundled.clone();
        self.owned(cancel, move |_| {
            Box::pin(async move {
                db.run(move |connection| {
                    Ok((|| -> Result<_, ProviderError> {
                        let tx = connection.transaction()?;
                        let mut record = persistence::static_read(
                            &tx,
                            &provider_id,
                            persistence::Models::Header,
                        )?
                        .ok_or(ProviderError::NotFound)?;
                        if record.version != expected_version {
                            return Err(ProviderError::Conflict("Provider version changed".into()));
                        }
                        if record.kind == StaticRecordKind::Builtin {
                            record.enabled = false;
                            record.version =
                                record.version.checked_add(1).ok_or(ProviderError::Failed)?;
                            let first_configuration = persistence::write_header(
                                &tx,
                                &provider_id,
                                record.version,
                                &serde_json::to_string(&record)?,
                            )?;
                            if first_configuration {
                                persistence::admit_base(&tx, &provider_id, &record, &bundled)?;
                            }
                        } else {
                            tx.execute(
                                "DELETE FROM provider_selections WHERE provider_id=?1",
                                [&provider_id],
                            )?;
                            tx.execute(
                                "DELETE FROM provider_bundle WHERE provider_id=?1",
                                [&provider_id],
                            )?;
                            tx.execute(
                                "DELETE FROM providers WHERE provider_id=?1",
                                [&provider_id],
                            )?;
                        }
                        tx.commit()?;
                        Ok(())
                    })())
                })
                .await?
            })
        })
        .await
    }

    fn check(&self, cancel: &CancellationToken) -> Result<(), HostError> {
        if self.stop.is_cancelled() {
            return Err(HostError::classified(
                HostErrorKind::OwnerClosed,
                "Provider is closed",
            ));
        }
        if cancel.is_cancelled() {
            return Err(HostError::Cancelled("Provider operation cancelled".into()));
        }
        Ok(())
    }
    async fn owned<T: Send + 'static, E: From<HostError> + Send + 'static>(
        self: &Arc<Self>,
        cancel: &CancellationToken,
        operation: impl FnOnce(CancellationToken) -> SharedFuture<'static, Result<T, E>>
        + Send
        + 'static,
    ) -> Result<T, E> {
        let task = {
            let _guard = self.admission.lock().unwrap();
            self.check(cancel).map_err(E::from)?;
            let caller = cancel.clone();
            let stop = self.stop.clone();
            self.tasks.spawn(async move {
                let cancel = stop.child_token();
                let mut operation = operation(cancel.clone());
                tokio::select! {
                    result = &mut operation => return result,
                    _ = caller.cancelled() => cancel.cancel(),
                    _ = stop.cancelled() => {},
                }
                operation.await
            })
        };
        let result = task
            .await
            .map_err(|_| E::from(failure("Provider worker failed")))?;
        if result.is_err() {
            self.check(cancel).map_err(E::from)?;
        }
        result
    }
    pub async fn catalog(
        self: &Arc<Self>,
        provider_id: String,
        cancel: &CancellationToken,
    ) -> Result<Option<ProviderCatalog>, HostError> {
        let account = self
            .oauth
            .status(&provider_id, cancel)
            .await
            .map_err(failure)?;
        let db = self.db.clone();
        let bundled = self.bundled.clone();
        self.owned(cancel, move |_| {
            Box::pin(async move {
                db.run_read(move |c| {
                    Ok(read_catalog(c, &provider_id)?
                        .filter(|r| account.account.is_some() && same_account(&r.account, &account))
                        .map(|r| r.catalog(&bundled)))
                })
                .await
                .map_err(failure)
            })
        })
        .await
    }

    pub(crate) async fn expired_subscription(
        self: &Arc<Self>,
        provider_id: String,
        deadline: tokio::time::Instant,
        cancel: &CancellationToken,
    ) -> Option<SubscriptionExpiration> {
        let account = self.oauth.status(&provider_id, cancel).await.ok()?;
        account.account.as_ref()?;
        let db = self.db.clone();
        let catalog_account = self
            .owned(cancel, move |_| {
                Box::pin(async move {
                    db.run_read(move |connection| {
                        Ok(
                            match persistence::read(
                                connection,
                                &provider_id,
                                persistence::Models::Header,
                            )? {
                                Some(PersistedProviderRecord::Managed(catalog)) => {
                                    Some(catalog.account)
                                }
                                _ => None,
                            },
                        )
                    })
                    .await
                    .map_err(failure)
                })
            })
            .await
            .ok()??;
        if !same_account(&catalog_account, &account) {
            return None;
        }
        self.oauth
            .expired_subscription(account, deadline, cancel)
            .await
    }

    pub async fn refresh(
        self: &Arc<Self>,
        provider_id: String,
        cancel: &CancellationToken,
    ) -> Result<ProviderCatalog, ProviderError> {
        if !self.oauth.contains(&provider_id, cancel).await? {
            return Err(ProviderError::Unsupported(
                "Managed Provider package is unavailable".into(),
            ));
        }
        let db = self.db.clone();
        let id = provider_id.clone();
        let expected_version = self
            .owned(cancel, move |_| {
                Box::pin(async move {
                    db.run_read(move |connection| {
                        Ok(persistence::header(connection, &id)?.map(|(version, _)| version))
                    })
                    .await
                    .map_err(ProviderError::from)
                })
            })
            .await?;
        let catalog = self.oauth.catalog(&provider_id, cancel).await?;
        let current = self.oauth.status(&provider_id, cancel).await?;
        if !same_account(&current, &catalog.account) {
            return Err(ProviderError::AccountChanged);
        }
        let db = self.db.clone();
        let bundled = self.bundled.clone();
        let id = provider_id.clone();
        let result = self
            .owned(cancel, move |_| {
                Box::pin(async move {
                    db.run(move |connection| {
                        Ok((|| -> Result<_, ProviderError> {
                            let tx = connection.transaction()?;
                            let old = read_catalog(&tx, &provider_id)?;
                            if old.as_ref().map(|record| record.version) != expected_version {
                                return Err(ProviderError::Conflict(
                                    "Provider version changed".into(),
                                ));
                            }
                            let version = old
                                .as_ref()
                                .map_or(0, |record| record.version)
                                .checked_add(1)
                                .ok_or(ProviderError::Failed)?;
                            let old = old
                                .filter(|record| same_account(&record.account, &catalog.account));
                            let old_rows: Vec<ModelEntry> = old
                                .as_ref()
                                .map(|record| {
                                    record
                                        .models
                                        .iter()
                                        .map(|model| model.entry.clone())
                                        .collect()
                                })
                                .unwrap_or_default();
                            let (
                                disabled_model_ids,
                                model_config_overrides,
                                model_preferences,
                                glued_prefix,
                                model_aliases,
                            ) = old.map_or_else(
                                || {
                                    (
                                        Vec::new(),
                                        Vec::new(),
                                        BTreeMap::new(),
                                        None,
                                        BTreeMap::new(),
                                    )
                                },
                                |record| {
                                    (
                                        record.disabled_model_ids,
                                        record.model_config_overrides,
                                        record.model_preferences,
                                        record.glued_prefix,
                                        record.model_aliases,
                                    )
                                },
                            );
                            let new_rows: Vec<ModelEntry> = catalog
                                .models
                                .iter()
                                .map(|model| model.entry.clone())
                                .collect();
                            let model_config_overrides =
                                normalize_overrides(&old_rows, &new_rows, model_config_overrides);
                            let record = ProviderRecord {
                                kind: ManagedRecordKind::Managed,
                                account: catalog.account,
                                models: catalog.models,
                                disabled_model_ids,
                                model_config_overrides,
                                model_preferences,
                                glued_prefix,
                                model_aliases,
                                version,
                            };
                            save_catalog(&tx, &provider_id, &record)?;
                            tx.commit()?;
                            Ok(record.catalog(&bundled))
                        })())
                    })
                    .await?
                })
            })
            .await?;
        let settled = self.oauth.status(&id, cancel).await?;
        if !same_account(&current, &settled) {
            return Err(ProviderError::AccountChanged);
        }
        Ok(result)
    }
    pub async fn selection(
        self: &Arc<Self>,
        cwd: Option<&Path>,
        cancel: &CancellationToken,
    ) -> Result<Option<ProviderSelection>, HostError> {
        let scope = selection_scope(cwd)?;
        let db = self.db.clone();
        self.owned(cancel, move |_cancel| {
            Box::pin(async move { db.read_selection(scope).await.map_err(failure) })
        })
        .await
    }
    pub async fn select(
        self: &Arc<Self>,
        cwd: Option<&Path>,
        target: ModelId,
        expected_version: Option<u32>,
        cancel: &CancellationToken,
    ) -> Result<ProviderSelection, ProviderError> {
        let scope = selection_scope(cwd)?;
        let catalog = self
            .catalog_target(
                target.provider_id.clone(),
                target.model_id.clone(),
                None,
                cancel,
            )
            .await?
            .ok_or(ProviderError::NotFound)?;
        if !catalog
            .models
            .iter()
            .any(|model| model.id == target.model_id)
        {
            return Err(ProviderError::NotFound);
        }
        if catalog.selectable(&target.model_id).is_none() {
            let model = catalog
                .models
                .iter()
                .find(|model| model.id == target.model_id)
                .ok_or(ProviderError::NotFound)?;
            return Err(ProviderError::InvalidConfig(
                if model.missing_limits.is_empty() {
                    "Model is unavailable".into()
                } else {
                    undeclared_limits(&target.provider_id, model)
                },
            ));
        }
        let db = self.db.clone();
        self.owned(cancel, move |_| {
            Box::pin(async move { db.write_selection(scope, expected_version, target).await })
        })
        .await
    }
    pub async fn configuration(
        self: &Arc<Self>,
        explicit: Option<ModelId>,
        cwd: Option<&Path>,
        preferences: ModelPreferences,
        cancel: &CancellationToken,
    ) -> Result<ModelSelection, HostError> {
        self.configuration_with_preference_update(explicit, cwd, preferences.into(), None, cancel)
            .await
    }

    pub(super) async fn configuration_with_preference_update(
        self: &Arc<Self>,
        explicit: Option<ModelId>,
        cwd: Option<&Path>,
        preferences: crate::protocol::ModelPreferenceUpdate,
        selection_scope: Option<&str>,
        cancel: &CancellationToken,
    ) -> Result<ModelSelection, HostError> {
        self.configuration_with_limits(
            explicit,
            cwd,
            preferences.values(),
            Saved::Apply {
                clear_reasoning: preferences.clears_reasoning(),
                clear_service_tier: preferences.clears_service_tier(),
            },
            (None, None),
            selection_scope,
            cancel,
        )
        .await
        .map(|(selection, _)| selection)
    }

    pub(super) async fn configuration_at_defaults(
        self: &Arc<Self>,
        explicit: Option<ModelId>,
        cwd: Option<&Path>,
        reasoning_effort: Option<String>,
        cancel: &CancellationToken,
    ) -> Result<ModelSelection, HostError> {
        let (mut selection, protocol) = self
            .configuration_with_limits(
                explicit,
                cwd,
                ModelPreferences::default(),
                Saved::Withhold,
                (None, None),
                None,
                cancel,
            )
            .await?;
        if let Some(effort) = reasoning_effort {
            let config = preferences::configure(
                &ModelPreferences {
                    reasoning_effort: Some(effort),
                    ..Default::default()
                },
                selection
                    .capability_snapshot
                    .as_ref()
                    .expect("Provider adopts capabilities"),
                protocol,
                selection
                    .config
                    .as_ref()
                    .expect("Provider adopts configuration"),
            )
            .map_err(|message| HostError::classified(HostErrorKind::InvalidRequest, message))?;
            selection.config = Some(config);
        }
        Ok(selection)
    }

    async fn candidate_provider_ids(
        self: &Arc<Self>,
        model_id: Option<String>,
        cancel: &CancellationToken,
    ) -> Result<Vec<String>, HostError> {
        let show_legacy = self.legacy_codex_visible(cancel).await;
        let db = self.db.clone();
        let bundled = self.bundled.clone();
        self.owned(cancel, move |_| {
            Box::pin(async move {
                db.run_read(move |connection| {
                    let tx = connection.transaction().map_err(storage)?;
                    let mut selected = Vec::new();
                    let ids = if let Some(model) = &model_id {
                        persistence::providers_for_model(&tx, &bundled, model)?
                    } else {
                        persistence::ids(&tx, &bundled)?
                    };
                    for id in ids {
                        if id == LEGACY_CODEX_ID && !show_legacy {
                            continue;
                        }
                        match persistence::read(&tx, &id, persistence::Models::Header) {
                            Ok(Some(PersistedProviderRecord::Managed(_))) => selected.push((0, id)),
                            Ok(Some(PersistedProviderRecord::Static(r)))
                                if r.enabled
                                    && (r.auth == StaticAuth::Anonymous
                                        || r.credential.is_some()
                                        || r.credential_authority
                                            != CredentialAuthority::Static) =>
                            {
                                selected.push((1, id))
                            }
                            _ => {}
                        }
                    }
                    selected.sort();
                    Ok(selected.into_iter().map(|(_, id)| id).collect())
                })
                .await
                .map_err(failure)
            })
        })
        .await
    }

    async fn candidate_models(
        self: &Arc<Self>,
        cancel: &CancellationToken,
    ) -> Result<Vec<ModelId>, HostError> {
        let providers = self.candidate_provider_ids(None, cancel).await?;
        let db = self.db.clone();
        let bundled = self.bundled.clone();
        self.owned(cancel, move |_| {
            Box::pin(async move {
                db.run_read(move |connection| {
                    let tx = connection.transaction().map_err(storage)?;
                    let mut result = Vec::new();
                    for provider_id in providers {
                        for model in persistence::ordered_models(
                            &tx,
                            &bundled,
                            &provider_id,
                            None,
                            usize::MAX,
                        )? {
                            result.push(ModelId {
                                provider_id: provider_id.clone(),
                                model_id: model.model_id,
                            });
                        }
                    }
                    Ok(result)
                })
                .await
                .map_err(failure)
            })
        })
        .await
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "one selection carries its target, saved policy, limits and route together"
    )]
    async fn configuration_with_limits(
        self: &Arc<Self>,
        explicit: Option<ModelId>,
        cwd: Option<&Path>,
        preferences: ModelPreferences,
        saved: Saved,
        limits: (Option<u64>, Option<u64>),
        selection_scope: Option<&str>,
        cancel: &CancellationToken,
    ) -> Result<(ModelSelection, ModelProtocol), HostError> {
        self.check(cancel)?;
        let explicit_target = explicit.is_some();
        let mut candidates = std::collections::VecDeque::new();
        let mut providers = std::collections::VecDeque::new();
        let mut selection_failed = false;
        let mut after = None;
        if let Some(id) = explicit {
            candidates.push_back(id);
        } else {
            for scope in [cwd, None] {
                if let Some(selection) = self.selection(scope, cancel).await? {
                    match Box::pin(self.configuration_with_limits(
                        Some(ModelId {
                            provider_id: selection.provider_id,
                            model_id: selection.model_id,
                        }),
                        cwd,
                        preferences.clone(),
                        saved,
                        limits,
                        selection_scope,
                        cancel,
                    ))
                    .await
                    {
                        Ok(selection) => return Ok(selection),
                        Err(HostError::Cancelled(message)) => {
                            return Err(HostError::Cancelled(message));
                        }
                        Err(HostError::Failed {
                            kind: HostErrorKind::NoAvailableModel,
                            ..
                        }) => {}
                        Err(_) => {
                            self.check(cancel)?;
                            selection_failed = true;
                        }
                    }
                }
            }
            providers = self.candidate_provider_ids(None, cancel).await?.into();
        }
        loop {
            let target = if let Some(target) = candidates.pop_front() {
                target
            } else {
                let Some(id) = providers.front().cloned() else {
                    break;
                };
                self.adopt_provider(&id, cancel).await?;
                let db = self.db.clone();
                let bundled = self.bundled.clone();
                let provider = id.clone();
                let rows = self
                    .owned(cancel, move |_| {
                        Box::pin(async move {
                            db.run_read(move |connection| {
                                let tx = connection.transaction().map_err(storage)?;
                                persistence::ordered_models(
                                    &tx,
                                    &bundled,
                                    &provider,
                                    after.as_ref(),
                                    32,
                                )
                            })
                            .await
                            .map_err(failure)
                        })
                    })
                    .await?;
                after = None;
                if rows.is_empty() {
                    providers.pop_front();
                    continue;
                }
                for row in rows {
                    candidates.push_back(ModelId {
                        provider_id: id.clone(),
                        model_id: row.model_id.clone(),
                    });
                    after = Some(row);
                }
                continue;
            };
            let id = target.provider_id;
            let model_id = target.model_id;
            let chat_destination =
                selection_scope.and_then(|scope| self.scoped_route_destination(scope, &id));
            let read = self
                .catalog_target(id.clone(), model_id.clone(), chat_destination, cancel)
                .await;
            let mut catalog = match read {
                Ok(Some(c)) => c,
                Ok(None) => continue,
                Err(HostError::Cancelled(message)) => return Err(HostError::Cancelled(message)),
                Err(_) if !explicit_target => {
                    selection_failed = true;
                    continue;
                }
                Err(e) => return Err(e),
            };
            catalog.apply_startup_limits(limits.0, limits.1);
            let model = catalog.selectable(&model_id);
            let Some(model) = model else { continue };
            let protocol = model
                .endpoint
                .ok_or_else(|| failure("Missing model protocol"))?;
            let snapshot = capability_snapshot(
                model,
                ModelId {
                    provider_id: id.clone(),
                    model_id: model.id.clone(),
                },
            )
            .map_err(|error| failure(error.to_string()))?;
            let base = preferences::catalog_defaults(&model.config, &snapshot, protocol);
            let config = match saved {
                Saved::Apply {
                    clear_reasoning,
                    clear_service_tier,
                } => {
                    let mut saved = self.saved_preferences(&id, &model.id, cancel).await?;
                    if clear_reasoning {
                        saved.reasoning_effort = None;
                    }
                    if clear_service_tier {
                        saved.service_tier = None;
                    }
                    preferences::effective(
                        &preferences,
                        &saved,
                        &snapshot,
                        protocol,
                        &base,
                        &id,
                        &model.id,
                    )
                }
                Saved::Withhold => preferences::configure(&preferences, &snapshot, protocol, &base),
            }
            .map_err(failure)?;
            return Ok((
                ModelSelection {
                    provider_id: id.clone(),
                    model_id: model.id.clone(),
                    capability_snapshot: Some(snapshot),
                    config: Some(config),
                    metadata: Some(dim_agent_types::RequestMetadata {
                        extensions: serde_json::Map::from_iter([
                            ("providerProtocol".into(), serde_json::json!(protocol)),
                            (
                                PROVIDER_WEB_SEARCH.into(),
                                serde_json::json!(model.capabilities.provider_web_search),
                            ),
                        ]),
                        ..Default::default()
                    }),
                },
                protocol,
            ));
        }
        Err(HostError::classified(
            if selection_failed {
                HostErrorKind::Other
            } else {
                HostErrorKind::NoAvailableModel
            },
            if explicit_target {
                "Explicit model is unavailable"
            } else {
                "No available model"
            },
        ))
    }

    pub async fn apply_preferences(
        self: &Arc<Self>,
        current: &dim_agent_types::ModelConfiguration,
        update: &crate::protocol::ModelPreferenceUpdate,
        cancel: &CancellationToken,
    ) -> Result<ModelSelection, HostError> {
        self.check(cancel)?;
        let source = current
            .metadata
            .as_ref()
            .and_then(|metadata| metadata.startup.as_ref())
            .and_then(|startup| startup.connection.as_ref());
        let (protocol, declared, snapshot, live_route) = if let Some(source) = source {
            self.startup_connection(source)?;
            (
                source.api_format,
                ModelConfig::default(),
                current
                    .capability_snapshot
                    .clone()
                    .ok_or_else(|| failure("Model capabilities are not adopted"))?,
                None,
            )
        } else {
            let mut catalog = self
                .catalog_target(
                    current.provider_id.clone(),
                    current.model_id.clone(),
                    None,
                    cancel,
                )
                .await?
                .ok_or_else(|| failure("Provider is unavailable"))?;
            if current
                .metadata
                .as_ref()
                .is_some_and(|metadata| metadata.startup.is_some())
            {
                let snapshot = current
                    .capability_snapshot
                    .as_ref()
                    .ok_or_else(|| failure("Model capabilities are not adopted"))?;
                snapshot
                    .validate_for(&current.provider_id, &current.model_id)
                    .map_err(failure)?;
                catalog.apply_startup_limits(
                    Some(snapshot.capabilities.context_window),
                    Some(snapshot.capabilities.max_output_tokens),
                );
            }
            let model = catalog
                .selectable(&current.model_id)
                .ok_or_else(|| failure("Model is unavailable"))?;
            (
                model
                    .endpoint
                    .ok_or_else(|| failure("Missing model protocol"))?,
                model.config.clone(),
                capability_snapshot(
                    model,
                    ModelId {
                        provider_id: current.provider_id.clone(),
                        model_id: current.model_id.clone(),
                    },
                )
                .map_err(|error| failure(error.to_string()))?,
                Some(model.capabilities.provider_web_search),
            )
        };
        if current
            .metadata
            .as_ref()
            .and_then(|metadata| metadata.extensions.get("providerProtocol"))
            .is_some_and(|adopted| adopted != &serde_json::json!(protocol))
        {
            return Err(HostError::classified(
                HostErrorKind::InvalidRequest,
                "Model route changed; select the model again",
            ));
        }
        if let Some(live) = live_route {
            admitted_route(
                adopted_route(
                    current.metadata.as_ref(),
                    current.capability_snapshot.as_ref(),
                ),
                live,
            )?;
        }
        let declared = preferences::catalog_defaults(&declared, &snapshot, protocol);
        let mut base = current.config.clone().unwrap_or_default();
        if update.clears_reasoning() {
            preferences::restore_reasoning(&mut base, &declared, protocol);
        }
        if update.clears_service_tier() {
            preferences::restore_service_tier(&mut base, &declared, protocol);
        }
        let config = preferences::configure(&update.values(), &snapshot, protocol, &base)
            .map_err(failure)?;
        let unchanged = current
            .config
            .as_ref()
            .map_or(config == ModelConfig::default(), |current| {
                current == &config
            });
        Ok(ModelSelection {
            provider_id: current.provider_id.clone(),
            model_id: current.model_id.clone(),
            capability_snapshot: current.capability_snapshot.clone(),
            config: if unchanged {
                current.config.clone()
            } else {
                Some(config)
            },
            metadata: match live_route {
                Some(live) => current.metadata.clone().map(|mut metadata| {
                    metadata
                        .extensions
                        .insert(PROVIDER_WEB_SEARCH.into(), live.into());
                    metadata
                }),
                None => current.metadata.clone(),
            },
        })
    }
}
#[derive(Clone, Copy)]
enum ConnectionUse<'a> {
    Chat(&'a ModelRequest),
    Modality { operation: &'a str },
}
impl ConnectionUse<'_> {
    fn select<'a>(
        &self,
        catalog: &'a ProviderCatalog,
        provider_id: &str,
        model_id: &str,
    ) -> Result<&'a ProviderModel, HostError> {
        match self {
            Self::Chat(_) => catalog.selectable(model_id).ok_or_else(|| {
                let message = catalog
                    .models
                    .iter()
                    .find(|model| model.id == model_id)
                    .filter(|model| !model.missing_limits.is_empty())
                    .map(|model| undeclared_limits(provider_id, model))
                    .unwrap_or_else(|| "Model is unavailable".into());
                failure(message)
            }),
            Self::Modality { operation } => {
                let model = catalog
                    .selectable_modality(model_id)
                    .ok_or_else(|| failure("Model is unavailable"))?;
                if !model
                    .modality_operations()
                    .is_some_and(|operations| operations.iter().any(|id| id == operation))
                {
                    return Err(undeclared_modality_operation(operation));
                }
                Ok(model)
            }
        }
    }

    fn startup_limits(&self) -> Option<(u64, u64)> {
        let Self::Chat(request) = self else {
            return None;
        };
        let snapshot = request.capability_snapshot.as_ref()?;
        request.metadata.as_ref()?.startup.as_ref()?;
        Some((
            snapshot.capabilities.context_window,
            snapshot.capabilities.max_output_tokens,
        ))
    }

    fn adopted_protocol(&self) -> Option<&serde_json::Value> {
        let Self::Chat(request) = self else {
            return None;
        };
        request
            .metadata
            .as_ref()?
            .extensions
            .get("providerProtocol")
    }

    fn session_id(&self) -> Option<&str> {
        let Self::Chat(request) = self else {
            return None;
        };
        request.metadata.as_ref()?.session_id.as_deref()
    }

    fn ios_execution_policies(&self) -> &[IosExecutionPolicy] {
        match self {
            Self::Chat(request) => request
                .metadata
                .as_ref()
                .map_or(&[], |metadata| metadata.ios_execution_policies.as_slice()),
            Self::Modality { .. } => &[],
        }
    }

    fn realtime(&self, model: &ProviderModel) -> Result<Option<RealtimeDeclaration>, HostError> {
        match self {
            Self::Modality { operation } if operation.starts_with("realtime.") => model
                .realtime()
                .map_err(|message| HostError::classified(HostErrorKind::InvalidRequest, message)),
            _ => Ok(None),
        }
    }
}

struct Resolution {
    connection: ResolvedModelConnection,
    protocol: ModelProtocol,
    realtime: Option<RealtimeDeclaration>,
}

impl ProviderService {
    pub async fn official_route(
        self: &Arc<Self>,
        provider_id: &str,
        model_id: &str,
        cancel: &CancellationToken,
    ) -> Option<bool> {
        let lookup = provider_id.to_owned();
        let target = model_id.to_owned();
        let db = self.db.clone();
        self.owned(cancel, move |_| {
            Box::pin(async move {
                db.run_read(move |connection| {
                    Ok(match read_model_record(connection, &lookup, &target)? {
                        Some(PersistedProviderRecord::Static(record)) => {
                            Some(static_official_route(&record, &target))
                        }
                        _ => None,
                    })
                })
                .await
                .map_err(failure)
            })
        })
        .await
        .ok()
        .flatten()
    }

    async fn resolve_connection(
        self: &Arc<Self>,
        provider_id: &str,
        model_id: &str,
        use_: ConnectionUse<'_>,
        cancel: &CancellationToken,
    ) -> Result<Resolution, HostError> {
        if !self
            .oauth
            .contains(provider_id, cancel)
            .await
            .map_err(failure)?
        {
            if !use_.ios_execution_policies().is_empty() {
                return Err(ios_execution_denied());
            }
            let lookup = provider_id.to_owned();
            let target = model_id.to_owned();
            let db = self.db.clone();
            let record = self
                .owned(cancel, move |_| {
                    Box::pin(async move {
                        db.run_read(move |connection| {
                            Ok(match read_model_record(connection, &lookup, &target)? {
                                Some(PersistedProviderRecord::Static(record)) => Some(*record),
                                _ => None,
                            })
                        })
                        .await
                        .map_err(failure)
                    })
                })
                .await?
                .ok_or_else(|| failure("Provider not found"))?;
            self.check(cancel)?;
            if let ConnectionUse::Chat(request) = use_
                && request
                    .metadata
                    .as_ref()
                    .and_then(|metadata| metadata.startup.as_ref())
                    .and_then(|startup| startup.connection.as_ref())
                    .is_none()
            {
                let live = static_official_route(&record, model_id);
                admitted_route(
                    adopted_route(
                        request.metadata.as_ref(),
                        request.capability_snapshot.as_ref(),
                    ),
                    live,
                )?;
            }
            let mut catalog = static_catalog(&self.bundled, provider_id, &record, true, None);
            if let Some((window, output)) = use_.startup_limits() {
                catalog.apply_startup_limits(Some(window), Some(output));
            }
            let model = use_.select(&catalog, provider_id, model_id)?;
            let protocol = model
                .endpoint
                .ok_or_else(|| failure("Model is unavailable"))?;
            let realtime = use_.realtime(model)?;
            if record.driver_kind == "new-api-router"
                && use_
                    .adopted_protocol()
                    .is_some_and(|adopted| adopted != &serde_json::json!(protocol))
            {
                return Err(HostError::classified(
                    HostErrorKind::InvalidRequest,
                    "Model route changed; select the model again",
                ));
            }
            if record.credential_authority != CredentialAuthority::Static {
                let lease = self
                    .managed_credential(record.credential_authority, None, cancel)
                    .await?;
                let recovered = managed_connection(
                    self.clone(),
                    record.credential_authority,
                    lease,
                    record.network,
                );
                return Ok(Resolution {
                    connection: ResolvedModelConnection {
                        connection: recovered.connection,
                        recovery: Some(recovered.recovery),
                        failure_policy: None,
                    },
                    protocol,
                    realtime,
                });
            }
            let credential = self
                .credential(provider_id, &record.credential, &record.auth, cancel)
                .await?;
            let mut headers = record.headers;
            let mut bearer = None;
            match record.auth {
                StaticAuth::Anonymous => {}
                StaticAuth::Bearer => {
                    let ProviderSecret::Token(value) =
                        credential.ok_or_else(|| failure("Provider credential is required"))?
                    else {
                        return Err(failure("Invalid provider credential type"));
                    };
                    bearer = Some(value)
                }
                StaticAuth::ApiKey {
                    header_name,
                    prefix,
                } => {
                    let ProviderSecret::Token(value) =
                        credential.ok_or_else(|| failure("Provider credential is required"))?
                    else {
                        return Err(failure("Invalid provider credential type"));
                    };
                    if header_name.eq_ignore_ascii_case("authorization") && prefix == "Bearer " {
                        bearer = Some(value);
                    } else {
                        headers.insert(header_name, format!("{prefix}{value}"));
                    }
                }
                StaticAuth::CustomHeader { header_name } => {
                    let ProviderSecret::Token(value) =
                        credential.ok_or_else(|| failure("Provider credential is required"))?
                    else {
                        return Err(failure("Invalid provider credential type"));
                    };
                    headers.insert(header_name, value);
                }
                StaticAuth::AwsBedrock => {
                    let auth = match credential
                        .ok_or_else(|| failure("Provider credential is required"))?
                    {
                        ProviderSecret::Token(value) => BedrockAuth::Bearer(value),
                        ProviderSecret::Aws(credentials) => BedrockAuth::SigV4 {
                            credentials,
                            region: record
                                .bedrock_region
                                .ok_or_else(|| failure("Amazon Bedrock region is missing"))?,
                        },
                    };
                    return Ok(Resolution {
                        connection: ResolvedModelConnection {
                            connection: ModelConnection::Bedrock(BedrockModelConnection {
                                base_url: record.base_url,
                                network: record.network,
                                headers,
                                auth,
                            }),
                            failure_policy: None,
                            recovery: None,
                        },
                        protocol,
                        realtime,
                    });
                }
            }
            let mut connection =
                drivers::connection(&record.driver_kind, protocol, &record.base_url, headers);
            if provider_id == "xai" {
                connection.preset = Some("xai".into());
            }
            if provider_id == "opencode-go" {
                let session_id = use_
                    .session_id()
                    .filter(|id| {
                        !id.is_empty()
                            && id.trim() == *id
                            && id.bytes().all(|b| (0x20..=0x7e).contains(&b))
                    })
                    .ok_or_else(|| failure("OpenCode Go requires a printable session ID"))?;
                connection
                    .headers
                    .retain(|name, _| !name.eq_ignore_ascii_case("x-opencode-session"));
                connection
                    .headers
                    .insert("x-opencode-session".into(), session_id.into());
            }
            connection.bearer = bearer;
            connection.network = record.network;
            if protocol == ModelProtocol::OpenaiCompatible
                && connection.base_url == "https://api.deepseek.com"
                && model.id == "deepseek-flash"
                && !connection
                    .headers
                    .keys()
                    .any(|name| name.eq_ignore_ascii_case("host"))
                && let ConnectionUse::Chat(request) = &use_
                && request.messages.iter().any(|message| {
                    matches!(&message.content, MessageContent::Parts(parts)
                        if parts.iter().any(|part| matches!(part, MessagePart::Image { .. })))
                })
            {
                connection.network.max_request_body_bytes = NonZeroUsize::new(48 * 1024 * 1024);
            }
            return Ok(Resolution {
                connection: ResolvedModelConnection {
                    connection: ModelConnection::Http(connection),
                    failure_policy: None,
                    recovery: None,
                },
                protocol,
                realtime,
            });
        }
        if provider_id == crate::managed_provider::chatgpt::ID {
            let (Some(sessions), Some(session_id)) = (&self.sessions, use_.session_id()) else {
                return Err(chatgpt_requires_client_session());
            };
            let (origin, _) = sessions
                .creation_record(session_id)
                .await
                .map_err(failure)?;
            if origin != crate::protocol::SessionOrigin::Client {
                return Err(chatgpt_requires_client_session());
            }
        }
        let mut catalog = self
            .catalog_target(provider_id.to_owned(), model_id.to_owned(), None, cancel)
            .await?
            .ok_or_else(|| failure("No current managed catalog"))?;
        if let Some((window, output)) = use_.startup_limits() {
            catalog.apply_startup_limits(Some(window), Some(output));
        }
        let model = use_.select(&catalog, provider_id, model_id)?;
        let realtime = use_.realtime(model)?;
        let lease = self
            .oauth
            .credential(provider_id, model_id, cancel)
            .await
            .map_err(failure)?;
        if catalog.account.as_ref() != Some(&lease.account)
            || model.endpoint != Some(lease.protocol)
        {
            return Err(failure("Managed account or model route changed"));
        }
        let failure_policy = (provider_id == "dimcode-api-oauth"
            && matches!(use_, ConnectionUse::Chat(_)))
        .then(|| Arc::new(DimRelayPlanRecovery) as Arc<dyn ModelFailurePolicy>);
        let protocol = lease.protocol;
        let recovered = plugin_connection(
            self.clone(),
            lease,
            ModelId {
                provider_id: provider_id.to_owned(),
                model_id: model_id.to_owned(),
            },
            match provider_id {
                crate::managed_provider::chatgpt::ID => Some(crate::managed_provider::chatgpt::ID),
                crate::managed_oauth::google::ID => Some(crate::managed_oauth::google::ID),
                _ => None,
            },
        );
        Ok(Resolution {
            connection: ResolvedModelConnection {
                connection: recovered.connection,
                recovery: Some(recovered.recovery),
                failure_policy,
            },
            protocol,
            realtime,
        })
    }
}

struct DimRelayPlanRecovery;

impl ModelFailurePolicy for DimRelayPlanRecovery {
    fn presentation(&self, error: &HostError) -> Option<ProviderPresentation> {
        let HostError::Failed {
            kind: HostErrorKind::Http { code, .. },
            model: Some(facts),
            ..
        } = error
        else {
            return None;
        };
        let reason = match code.as_deref() {
            Some(
                code @ ("quota_exhausted"
                | "subscription_expired"
                | "no_subscription"
                | "insufficient_balance"
                | "insufficient_subscription_credit"
                | "feature_not_entitled"
                | "feature_exhausted"
                | "feature_quota_exhausted"),
            ) => code,
            None if facts.kind == ModelFailureKind::QuotaExhausted => "insufficient_balance",
            _ => return None,
        };
        Some(ProviderPresentation {
            source: "dim_oauth_relay".into(),
            reason: reason.into(),
            server_message: None,
            request_id: None,
            action: Some("view_plan".into()),
        })
    }
}

fn chatgpt_requires_client_session() -> HostError {
    HostError::classified(
        HostErrorKind::InvalidRequest,
        "ChatGPT plan usage requires an interactive Dim session",
    )
}

pub type ProviderRouteHost = Arc<
    dyn Fn(String, String, CancellationToken) -> BoxFuture<'static, Option<bool>> + Send + Sync,
>;

#[derive(Clone, Default)]
pub struct ProviderRouteCell {
    host: Arc<Mutex<Option<ProviderRouteHost>>>,
}

impl ProviderRouteCell {
    pub fn set(&self, host: ProviderRouteHost) {
        *self.host.lock().unwrap() = Some(host);
    }

    pub fn clear(&self) {
        *self.host.lock().unwrap() = None;
    }

    pub async fn official_route(
        &self,
        provider_id: &str,
        model_id: &str,
        cancel: &CancellationToken,
    ) -> Option<bool> {
        let host = self.host.lock().unwrap().clone()?;
        host(provider_id.to_owned(), model_id.to_owned(), cancel.clone()).await
    }
}

impl std::fmt::Debug for ProviderRouteCell {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("ProviderRouteCell")
    }
}

pub struct RouteContextModel {
    inner: Arc<dyn ResolveContextModel>,
    routes: ProviderRouteCell,
}

impl RouteContextModel {
    pub fn new(inner: Arc<dyn ResolveContextModel>, routes: ProviderRouteCell) -> Self {
        Self { inner, routes }
    }
}

impl ResolveContextModel for RouteContextModel {
    fn resolve(
        &self,
        request: Arc<ModelRequest>,
        cancel: CancellationToken,
    ) -> HostFuture<'_, Arc<dyn ContextModel>> {
        Box::pin(async move {
            if request.model_id == dim_agent_types::DEEPSEEK_RESPONSES_MODEL
                && request
                    .metadata
                    .as_ref()
                    .and_then(|metadata| metadata.startup.as_ref())
                    .and_then(|startup| startup.connection.as_ref())
                    .is_none()
                && let Some(live) = self
                    .routes
                    .official_route(&request.provider_id, &request.model_id, &cancel)
                    .await
            {
                let route = admitted_route(
                    adopted_route(
                        request.metadata.as_ref(),
                        request.capability_snapshot.as_ref(),
                    ),
                    live,
                )?;
                return dim_agent_capabilities::context_model::window_facts_for_request(
                    &request, route,
                );
            }
            self.inner.resolve(request, cancel).await
        })
    }
}

fn ios_execution_denied() -> HostError {
    HostError::classified(
        HostErrorKind::InvalidRequest,
        "The selected model is unavailable for this iOS channel",
    )
}

struct ProductResolver(Arc<ProviderService>);
impl ResolveModelConnection for ProductResolver {
    fn resolve(
        &self,
        request: Arc<ModelRequest>,
        cancel: CancellationToken,
    ) -> HostFuture<'_, ResolvedModelConnection> {
        Box::pin(async move {
            self.0.check(&cancel)?;
            let snapshot = request.capability_snapshot.as_ref().ok_or_else(|| {
                HostError::classified(
                    HostErrorKind::InvalidRequest,
                    "Model capabilities are not adopted; select the model again",
                )
            })?;
            snapshot
                .validate_for(&request.provider_id, &request.model_id)
                .map_err(|message| HostError::classified(HostErrorKind::InvalidRequest, message))?;
            if let Some(source) = request
                .metadata
                .as_ref()
                .and_then(|metadata| metadata.startup.as_ref())
                .and_then(|startup| startup.connection.as_ref())
            {
                if !ConnectionUse::Chat(&request)
                    .ios_execution_policies()
                    .is_empty()
                {
                    return Err(ios_execution_denied());
                }
                if source.id != request.provider_id {
                    return Err(failure(
                        "Temporary model connection identity does not match request",
                    ));
                }
                return Ok(ResolvedModelConnection {
                    connection: ModelConnection::Http(self.0.startup_connection(source)?),
                    recovery: None,
                    failure_policy: None,
                });
            }
            self.0
                .resolve_connection(
                    &request.provider_id,
                    &request.model_id,
                    ConnectionUse::Chat(&request),
                    &cancel,
                )
                .await
                .map(|resolution| resolution.connection)
        })
    }
}
impl ResolveModalityConnection for ProductResolver {
    fn resolve_for_modality(
        &self,
        target: ModalityTarget,
        cancel: CancellationToken,
    ) -> HostFuture<'_, ModalityConnection> {
        Box::pin(async move {
            self.0.check(&cancel)?;
            let resolution = self
                .0
                .resolve_connection(
                    &target.target.provider_id,
                    &target.target.model_id,
                    ConnectionUse::Modality {
                        operation: &target.operation,
                    },
                    &cancel,
                )
                .await?;
            Ok(ModalityConnection {
                resolved: resolution.connection,
                protocol: resolution.protocol,
                model: target.target.model_id,
                realtime: resolution.realtime,
            })
        })
    }
}
struct ManagedRecovery {
    owner: Arc<ProviderService>,
    authority: CredentialAuthority,
    lease: managed_oauth::CredentialLease,
    network: ModelNetwork,
}

fn managed_connection(
    owner: Arc<ProviderService>,
    authority: CredentialAuthority,
    lease: managed_oauth::CredentialLease,
    network: ModelNetwork,
) -> RecoveredModelConnection {
    let mut headers = HashMap::new();
    let (protocol, preset) = match authority {
        CredentialAuthority::OpenaiCodex => {
            headers.insert("OAI-Product-Sku".into(), "codex".into());
            headers.insert("originator".into(), "codex-tui".into());
            headers.insert(
                "User-Agent".into(),
                "codex-tui/0.170.0 (Ubuntu 22.4.0; x86_64) xterm-256color (codex-tui; 0.170.0)"
                    .into(),
            );
            if let Some(account_id) = &lease.account_id {
                headers.insert("ChatGPT-Account-ID".into(), account_id.clone());
            }
            (ModelProtocol::OpenaiResponses, Some("openai-codex".into()))
        }
        CredentialAuthority::Grok => (ModelProtocol::OpenaiCompatible, Some("xai".into())),
        CredentialAuthority::Static => unreachable!(),
    };
    RecoveredModelConnection {
        connection: ModelConnection::Http(HttpModelConnection {
            protocol,
            base_url: lease.relay_base_url.clone(),
            headers,
            network: network.clone(),
            bearer: Some(lease.bearer().into()),
            api_key: None,
            preset,
        }),
        recovery: Arc::new(ManagedRecovery {
            owner,
            authority,
            lease,
            network,
        }),
    }
}

impl RecoverModelConnection for ManagedRecovery {
    fn rejection(&self, error: &HostError, phase: CredentialRecoveryPhase) -> CredentialRejection {
        oauth_rejection(error, phase)
    }
    fn recover(&self, cancel: CancellationToken) -> HostFuture<'_, RecoveredModelConnection> {
        Box::pin(async move {
            let lease = self
                .owner
                .managed_credential(self.authority, Some(self.lease.clone()), &cancel)
                .await?;
            Ok(managed_connection(
                self.owner.clone(),
                self.authority,
                lease,
                self.network.clone(),
            ))
        })
    }
    fn finish_rejected(&self, cancel: CancellationToken) -> HostFuture<'_, ()> {
        let owner = self.owner.clone();
        let authority = self.authority;
        let lease = self.lease.clone();
        Box::pin(async move {
            self.owner
                .owned(&cancel, move |cancel| {
                    Box::pin(async move {
                        let result = match authority {
                            CredentialAuthority::OpenaiCodex => {
                                owner.codex.finish_rejected(&lease, &cancel).await
                            }
                            CredentialAuthority::Grok => {
                                owner.grok.finish_rejected(&lease, &cancel).await
                            }
                            CredentialAuthority::Static => unreachable!(),
                        };
                        owner.check(&cancel)?;
                        result.map_err(failure)
                    })
                })
                .await
        })
    }
}

struct PluginRecovery {
    owner: Arc<ProviderService>,
    lease: CredentialLease,
    target: ModelId,
    preset: Option<&'static str>,
}
fn plugin_connection(
    owner: Arc<ProviderService>,
    lease: CredentialLease,
    target: ModelId,
    preset: Option<&'static str>,
) -> RecoveredModelConnection {
    RecoveredModelConnection {
        connection: ModelConnection::Http(HttpModelConnection {
            protocol: lease.protocol,
            base_url: lease.base_url.clone(),
            headers: lease.headers.clone(),
            network: ModelNetwork::default(),
            bearer: Some(lease.bearer.clone()),
            api_key: None,
            preset: preset.map(str::to_owned),
        }),
        recovery: Arc::new(PluginRecovery {
            owner,
            lease,
            target,
            preset,
        }),
    }
}
impl RecoverModelConnection for PluginRecovery {
    fn authorize_attempt<'a>(
        &'a self,
        request: &'a ModelRequest,
        cancel: CancellationToken,
    ) -> Option<HostFuture<'a, ()>> {
        let metadata = request.metadata.as_ref()?;
        Some(Box::pin(async move {
            self.owner.check(&cancel)?;
            if self.target.provider_id != request.provider_id
                || self.target.model_id != request.model_id
            {
                return Err(ios_execution_denied());
            }
            self.owner
                .oauth
                .authorize_ios_execution(
                    &self.lease,
                    &self.target,
                    &metadata.ios_execution_policies,
                    &cancel,
                )
                .await
                .map_err(|_| ios_execution_denied())?;
            self.owner.check(&cancel)
        }))
    }
    fn rejection(&self, error: &HostError, phase: CredentialRecoveryPhase) -> CredentialRejection {
        if self.preset == Some(crate::managed_provider::chatgpt::ID)
            && matches!(phase, CredentialRecoveryPhase::Recovered)
        {
            CredentialRejection::Unrelated
        } else {
            oauth_rejection(error, phase)
        }
    }
    fn recover(&self, cancel: CancellationToken) -> HostFuture<'_, RecoveredModelConnection> {
        Box::pin(async move {
            self.owner.check(&cancel)?;
            let lease = self
                .owner
                .oauth
                .recover(&self.lease, &cancel)
                .await
                .map_err(failure)?;
            self.owner.check(&cancel)?;
            Ok(plugin_connection(
                self.owner.clone(),
                lease,
                self.target.clone(),
                self.preset,
            ))
        })
    }
    fn finish_rejected(&self, cancel: CancellationToken) -> HostFuture<'_, ()> {
        Box::pin(async move {
            self.owner.check(&cancel)?;
            self.owner
                .oauth
                .finish_rejected(&self.lease, &cancel)
                .await
                .map_err(failure)
        })
    }
}

fn oauth_rejection(error: &HostError, phase: CredentialRecoveryPhase) -> CredentialRejection {
    if !matches!(
        error,
        HostError::Failed {
            kind: HostErrorKind::Http {
                status: Some(401),
                ..
            },
            ..
        }
    ) {
        return CredentialRejection::Unrelated;
    }
    match phase {
        CredentialRecoveryPhase::Initial => CredentialRejection::Recoverable,
        CredentialRecoveryPhase::Recovered => CredentialRejection::Terminal,
    }
}

pub struct ProviderPlugin {
    db: Key<SqliteStorage>,
    sessions: Option<Key<crate::storage::SessionStore>>,
    index: Option<Key<crate::agents::AgentIndex>>,
    oauth: Key<ManagedProviders>,
    codex: Key<OpenAICodexOAuthService>,
    grok: Key<GrokOAuthService>,
    secret_host: Option<Key<ProviderSecretHost>>,
    host: Key<ModelHost>,
    methods: Key<crate::methods::ManagementMethods>,
    routes: ProviderRouteCell,
}
impl ProviderPlugin {
    pub fn new(names: &Names<'_>) -> rutis::Result<Self> {
        Self::keyed(names, false, false)
    }
    pub fn with_secret_host(names: &Names<'_>) -> rutis::Result<Self> {
        Self::keyed(names, true, false)
    }
    pub(crate) fn with_session_lifecycle(
        names: &Names<'_>,
        routes: ProviderRouteCell,
    ) -> rutis::Result<Self> {
        let mut plugin = Self::keyed(names, false, true)?;
        plugin.routes = routes;
        Ok(plugin)
    }
    fn keyed(names: &Names<'_>, secret_host: bool, lifecycle: bool) -> rutis::Result<Self> {
        Ok(Self {
            db: names.key()?,
            sessions: lifecycle.then(|| names.key()).transpose()?,
            index: lifecycle.then(|| names.key()).transpose()?,
            oauth: crate::managed_provider::owner_key(),
            codex: names.key()?,
            grok: names.key()?,
            secret_host: secret_host.then(|| names.key()).transpose()?,
            host: names.key()?,
            methods: names.key()?,
            routes: ProviderRouteCell::default(),
        })
    }
}
impl DynPlugin for ProviderPlugin {
    fn name(&self) -> &str {
        "Provider"
    }
    fn injects(&self) -> Vec<TypeKey> {
        let mut keys = vec![
            self.db.erase(),
            self.oauth.erase(),
            self.codex.erase(),
            self.grok.erase(),
            self.host.erase(),
            self.methods.erase(),
        ];
        keys.extend(self.sessions.as_ref().map(Key::erase));
        keys.extend(self.index.as_ref().map(Key::erase));
        keys.extend(self.secret_host.as_ref().map(Key::erase));
        keys
    }
    fn apply<'a>(&'a self, ctx: &'a Ctx) -> BoxFuture<'a, rutis::Result<Effect>> {
        Box::pin(async move {
            let db = ctx.require_at(&self.db)?;
            let sessions = self
                .sessions
                .as_ref()
                .map(|key| ctx.require_at(key))
                .transpose()?;
            let index = self
                .index
                .as_ref()
                .map(|key| ctx.require_at(key))
                .transpose()?;
            let oauth = ctx.require_at(&self.oauth)?;
            let codex = ctx.require_at(&self.codex)?;
            let grok = ctx.require_at(&self.grok)?;
            let secret_host = match &self.secret_host {
                Some(key) => Some(ctx.require_at(key)?),
                None => None,
            };
            let host = ctx.require_at(&self.host)?;
            let methods = ctx.require_at(&self.methods)?;
            let service =
                Arc::new(ProviderService {
                    db,
                    sessions,
                    index: index.clone(),
                    oauth,
                    codex,
                    grok,
                    secret_host,
                    host: host.clone(),
                    bundled: Arc::new(BundledCatalog::load().map_err(|error| {
                        rutis::Error::from(ErrorKind::PluginFailed(error.into()))
                    })?),
                    client: OnceCell::new(),
                    stop: CancellationToken::new(),
                    tasks: TaskTracker::new(),
                    admission: Mutex::new(()),
                    adoptions: Mutex::new(HashMap::new()),
                    startup: Mutex::new(startup::StartupBindings::default()),
                    #[cfg(feature = "testing")]
                    before_retain_hold: Mutex::new(None),
                    #[cfg(feature = "testing")]
                    after_retain_hold: Mutex::new(None),
                });
            let owner = service.clone();
            ctx.effect(move || async move {
                {
                    let _guard = owner.admission.lock().unwrap();
                    owner.stop.cancel();
                    owner.tasks.close();
                }
                owner.tasks.wait().await;
                *owner.startup.lock().unwrap() = startup::StartupBindings::default();
                Ok(())
            })?;
            if let Some(index) = index {
                let restored = service.clone();
                ctx.on::<crate::agents::SessionRestored>(move |event, _| {
                    if let Some((_, session)) = index.session(&event.session_id) {
                        restored.restore_startup(session);
                    }
                    async { Ok(None) }
                })?;
            }
            let deleted = service.clone();
            ctx.on::<crate::agents::UnloadedSessionDeleted>(move |event, _| {
                deleted.forget_startup(&event.session_id);
                async { Ok(None) }
            })?;
            service.activate_source().await.map_err(|error| {
                rutis::Error::from(ErrorKind::PluginFailed(error.to_string().into()))
            })?;
            let route_db = service.db.clone();
            self.routes
                .set(Arc::new(move |provider_id, model_id, cancel| {
                    let db = route_db.clone();
                    Box::pin(async move {
                        if cancel.is_cancelled() {
                            return None;
                        }
                        db.run_read(move |connection| {
                            Ok(
                                match read_model_record(connection, &provider_id, &model_id)? {
                                    Some(PersistedProviderRecord::Static(record)) => {
                                        Some(static_official_route(&record, &model_id))
                                    }
                                    _ => None,
                                },
                            )
                        })
                        .await
                        .ok()
                        .flatten()
                    })
                }));
            let cell = self.routes.clone();
            ctx.effect(move || async move {
                cell.clear();
                Ok(())
            })?;
            let resolver = Arc::new(ProductResolver(service.clone()));
            ctx.provide(ProviderConnectionResolver(resolver.clone()))?;
            ctx.provide(ModalityConnectionHost(resolver))?;
            let face = dim_agent_capabilities::provider_service::ProviderService::new(Arc::new(
                face::Face(service.clone()),
            ));
            ctx.provide(face)?;
            management::provide(ctx, &methods, service.clone())?;
            ctx.provide_as::<ProviderService>(service)?;
            Ok(Effect::Done)
        })
    }
}

pub(crate) fn image_destination(
    provider_id: &str,
    metadata: Option<&dim_agent_types::RequestMetadata>,
) -> dim_agent_capabilities::images::ImageDestination<'static> {
    let provider_id = scoped_routes::logical_provider(metadata).unwrap_or(provider_id);
    let preset = match provider_id {
        "xai" | "grok-build" => Some("xai"),
        _ => None,
    };
    let protocol = metadata
        .and_then(|m| m.startup.as_ref()?.connection.as_ref())
        .map(|source| source.api_format)
        .or_else(|| provider_protocol(metadata))
        .or_else(|| preset.map(|_| ModelProtocol::OpenaiCompatible));
    dim_agent_capabilities::images::ImageDestination { protocol, preset }
}

pub(crate) fn provider_protocol(
    metadata: Option<&dim_agent_types::RequestMetadata>,
) -> Option<ModelProtocol> {
    metadata?
        .extensions
        .get("providerProtocol")
        .and_then(|value| serde_json::from_value(value.clone()).ok())
}

pub(crate) fn adopted_selection_preferences(
    config: Option<&ModelConfig>,
    metadata: Option<&dim_agent_types::RequestMetadata>,
) -> Option<ModelPreferences> {
    dim_agent_capabilities::host::adopted_preferences(config?, provider_protocol(metadata)?)
}

pub(crate) fn declared_reasoning_effort(
    snapshot: Option<&ModelCapabilitySnapshot>,
    metadata: Option<&dim_agent_types::RequestMetadata>,
) -> Option<String> {
    let protocol = provider_protocol(metadata)?;
    let config = preferences::catalog_defaults(&ModelConfig::default(), snapshot?, protocol);
    dim_agent_capabilities::host::adopted_preferences(&config, protocol)?.reasoning_effort
}

#[cfg(feature = "testing")]
pub mod testing {
    use super::*;

    #[derive(Default)]
    pub struct StartupRetainHold {
        pub entered: tokio::sync::Notify,
        pub release: tokio::sync::Notify,
    }

    pub fn hold_before_startup_retain(provider: &ProviderService) -> Arc<StartupRetainHold> {
        let hold = Arc::new(StartupRetainHold::default());
        *provider.before_retain_hold.lock().unwrap() = Some(hold.clone());
        hold
    }

    pub fn hold_after_startup_retain(provider: &ProviderService) -> Arc<StartupRetainHold> {
        let hold = Arc::new(StartupRetainHold::default());
        *provider.after_retain_hold.lock().unwrap() = Some(hold.clone());
        hold
    }

    pub fn startup_binding_counts(provider: &ProviderService) -> (usize, usize) {
        let bindings = provider.startup.lock().unwrap();
        (bindings.connections.len(), bindings.owner_count())
    }

    pub fn cancel_provider_stop(provider: &ProviderService) {
        provider.stop.cancel();
    }

    pub fn catalog_client_initialized(provider: &ProviderService) -> bool {
        provider.client.get().is_some()
    }

    pub fn stored_provider(
        connection: &rusqlite::Connection,
        id: &str,
    ) -> dim_agent_runtime::Result<Option<Value>> {
        persistence::read(connection, id, persistence::Models::All)?
            .map(serde_json::to_value)
            .transpose()
            .map_err(storage)
    }

    pub fn replace_provider(
        connection: &rusqlite::Connection,
        id: &str,
        version: u32,
        body: &str,
    ) -> dim_agent_runtime::Result<()> {
        connection
            .execute("DELETE FROM provider_bases WHERE provider_id=?1", [id])
            .map_err(storage)?;
        persistence::write_pinned(connection, id, version, body)
    }
}

#[cfg(test)]
mod read_isolation_tests {
    use super::*;
    use crate::{
        codex_oauth::OpenAICodexOAuthPlugin,
        grok_oauth::GrokOAuthPlugin,
        managed_provider::ManagedProvidersPlugin,
        methods::ManagementMethodsPlugin,
        storage::{SqliteStorage, SqliteStoragePlugin},
    };
    use dim_agent_capabilities::file_storage::FileStoragePlugin;

    async fn test_root(
        prefix: &str,
    ) -> (
        std::path::PathBuf,
        Ctx,
        Arc<SqliteStorage>,
        Arc<ProviderService>,
    ) {
        let dir = std::env::temp_dir().join(format!("{prefix}-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let dir = dir.canonicalize().unwrap();
        let root = Ctx::root().unwrap();
        let catalog = crate::catalog();
        let build = rutis_loader::resolve::Build::default();
        let names = Names::copy(&catalog, &build);
        root.plugin(ManagementMethodsPlugin::typed(&catalog).unwrap());
        root.plugin(FileStoragePlugin::new(vec![dir.clone()]));
        root.plugin(SqliteStoragePlugin::new(dir.join("native.sqlite")));
        root.plugin(ManagedProvidersPlugin::new(None));
        root.plugin(OpenAICodexOAuthPlugin::new(&names, 0).unwrap());
        root.plugin(GrokOAuthPlugin::new(&names, 0).unwrap());
        root.plugin(dim_agent_aimux::AimuxPlugin::default());
        let view = root.plugin(ProviderPlugin::new(&names).unwrap());
        let mut status = view.watch();
        tokio::time::timeout(Duration::from_secs(30), async {
            while status.borrow().state != rutis::host::FiberState::Active {
                assert_ne!(
                    status.borrow().state,
                    rutis::host::FiberState::Failed,
                    "{:?}",
                    *status.borrow()
                );
                status.changed().await.unwrap();
            }
        })
        .await
        .unwrap();
        let db = root.get::<SqliteStorage>().unwrap();
        let provider = root.get::<ProviderService>().unwrap();
        (dir, root, db, provider)
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn provider_reads_complete_on_pooled_readers_while_writer_is_held() {
        let (dir, root, db, provider) = test_root("dim-provider-read-isolation").await;
        let cancel = CancellationToken::new();

        let target = "openai".to_owned();
        let initial = provider
            .management(target.clone(), None, &cancel)
            .await
            .unwrap();
        provider
            .update(
                target.clone(),
                initial.providers[0].info.version.unwrap(),
                serde_json::from_value(serde_json::json!({
                    "credential": {"action": "set", "value": "fixture-key"},
                    "enabled": true
                }))
                .unwrap(),
                &cancel,
            )
            .await
            .unwrap();
        let warmed = provider
            .management_page(
                ManagementPageRequest {
                    limit: Some(32),
                    ..Default::default()
                },
                &cancel,
            )
            .await
            .unwrap();
        assert_eq!(warmed.providers.len(), 32);
        provider
            .query_models(
                ModelQuery {
                    provider_id: Some(target.clone()),
                    ..Default::default()
                },
                &cancel,
            )
            .await
            .unwrap();

        let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let hold_db = db.clone();
        let holder = tokio::spawn(async move {
            hold_db
                .run(move |_| {
                    let _ = entered_tx.send(());
                    release_rx
                        .recv_timeout(Duration::from_secs(10))
                        .expect("writer lock released");
                    Ok(())
                })
                .await
                .unwrap();
        });
        entered_rx.await.unwrap();

        let page = tokio::time::timeout(
            Duration::from_secs(3),
            provider.management_page(
                ManagementPageRequest {
                    limit: Some(32),
                    ..Default::default()
                },
                &cancel,
            ),
        )
        .await
        .expect("management_page must not wait on the SQLite writer")
        .unwrap();
        assert_eq!(page.providers.len(), 32);

        let detail = tokio::time::timeout(
            Duration::from_secs(3),
            provider.management(target.clone(), None, &cancel),
        )
        .await
        .expect("management view must not wait on the SQLite writer")
        .unwrap();
        assert_eq!(detail.providers[0].info.provider_id, target);

        let models = tokio::time::timeout(
            Duration::from_secs(3),
            provider.query_models(
                ModelQuery {
                    provider_id: Some(target.clone()),
                    ..Default::default()
                },
                &cancel,
            ),
        )
        .await
        .expect("query_models must not wait on the SQLite writer")
        .unwrap();
        assert!(!models.models.is_empty() || !models.empty.is_empty());

        release_tx.send(()).unwrap();
        holder.await.unwrap();
        root.shutdown().await.unwrap();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_adoptions_share_one_inflight_write_and_isolate_cancellation() {
        let (dir, root, db, provider) = test_root("dim-provider-singleflight").await;
        let cancel = CancellationToken::new();

        for id in ["openai", "anthropic", "deepseek"] {
            let detail = provider.management(id.into(), None, &cancel).await.unwrap();
            let version = detail.providers[0].info.version.unwrap();
            provider
                .update(
                    id.into(),
                    version,
                    serde_json::from_value(serde_json::json!({
                        "credential": {"action": "set", "value": "fixture-key"},
                        "enabled": true
                    }))
                    .unwrap(),
                    &cancel,
                )
                .await
                .unwrap();
        }
        db.run(|connection| {
            connection
                .execute_batch(
                    "DELETE FROM provider_bundle; \
                     CREATE TABLE adoption_audit (provider_id TEXT NOT NULL); \
                     CREATE TRIGGER adoption_audit_trigger AFTER INSERT ON provider_bundle \
                     BEGIN INSERT INTO adoption_audit VALUES (NEW.provider_id); END;",
                )
                .map_err(storage)
        })
        .await
        .unwrap();

        let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let hold_db = db.clone();
        let holder = tokio::spawn(async move {
            hold_db
                .run(move |_| {
                    let _ = entered_tx.send(());
                    release_rx
                        .recv_timeout(Duration::from_secs(10))
                        .expect("writer lock released");
                    Ok(())
                })
                .await
                .unwrap();
        });
        entered_rx.await.unwrap();

        let cancel_a = CancellationToken::new();
        let cancel_b = CancellationToken::new();
        let cancel_c = CancellationToken::new();
        let spawn_read = |cancel: CancellationToken| {
            let provider = provider.clone();
            tokio::spawn(async move {
                provider
                    .management_page(
                        ManagementPageRequest {
                            provider_id: Some("anthropic".into()),
                            ..Default::default()
                        },
                        &cancel,
                    )
                    .await
            })
        };
        let call_a = spawn_read(cancel_a.clone());
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(
            !call_a.is_finished(),
            "first caller should block behind the held SQLite writer"
        );
        let call_b = spawn_read(cancel_b.clone());
        let call_c = spawn_read(cancel_c.clone());
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(!call_b.is_finished());
        assert!(!call_c.is_finished());

        cancel_a.cancel();
        let result_a = tokio::time::timeout(Duration::from_secs(2), call_a)
            .await
            .expect("cancelled waiter returns while writer is held")
            .unwrap();
        assert!(matches!(result_a, Err(ProviderError::Cancelled)));

        release_tx.send(()).unwrap();
        holder.await.unwrap();

        for (label, call) in [("call_b", call_b), ("call_c", call_c)] {
            let page = tokio::time::timeout(Duration::from_secs(5), call)
                .await
                .unwrap_or_else(|_| panic!("{label} completes once writer releases"))
                .unwrap()
                .unwrap();
            assert_eq!(page.providers.len(), 1);
            assert_eq!(page.providers[0].provider_id, "anthropic");
        }

        let (adopted, writes) = db
            .run_read(|connection| {
                let adopted: Vec<String> = connection
                    .prepare("SELECT provider_id FROM provider_bundle ORDER BY provider_id")
                    .map_err(storage)?
                    .query_map([], |row| row.get(0))
                    .map_err(storage)?
                    .collect::<rusqlite::Result<_>>()
                    .map_err(storage)?;
                let writes: i64 = connection
                    .query_row(
                        "SELECT COUNT(*) FROM adoption_audit WHERE provider_id='anthropic'",
                        [],
                        |row| row.get(0),
                    )
                    .map_err(storage)?;
                Ok((adopted, writes))
            })
            .await
            .unwrap();
        assert_eq!(adopted, vec!["anthropic".to_owned()]);
        assert_eq!(writes, 1);

        root.shutdown().await.unwrap();
        let _ = std::fs::remove_dir_all(&dir);
    }
}
