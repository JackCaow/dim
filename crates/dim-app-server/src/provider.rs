//! Product catalog, static connections and model selection. OAuth plugins own
//! managed credentials; this plugin owns provider configuration and SQLite records.
mod auxiliary;
mod drivers;
mod editing;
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
pub use models::PreferencesPatch;
use secrets::StaticCredential;
pub use secrets::{ProviderSecret, ProviderSecretHost, ResolveProviderSecret};
pub use startup::{AutoCompactWindowElevation, StartupInput, StartupSelection};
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
    ModelCapabilitySnapshot, ModelConfig, ModelId, ModelRequest, ModelSelection, in_word_family,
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
    /// Why the model cannot serve a non-conversational (modality) use. The
    /// conversational reason above also excludes models a modality operation
    /// may use (text modality, chat kind, text limits), so the two are
    /// separate rules over the same entry, both derived from one
    /// `Unavailable` the catalog builds. This rule is the App Server's own
    /// and is never part of a reply: a client learns what modality can use
    /// from `modality.*`, so the field is skipped on the wire.
    #[serde(skip)]
    pub(crate) modality_unavailable_reason: Option<String>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub zdr: bool,
    pub metadata: Option<ModelMetadata>,
}

/// The error text for a model no source declares limits for: the entry, the
/// limits it lacks and, when a step refused it, the rows that still disagree.
/// Every provider kind declares a limit through `provider.models.edit`, which
/// `ProviderService::update_model_config` serves by calling
/// `BundledCatalog::merge_visible_edit` and storing the result in the record's
/// `model_config_overrides`.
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

/// The adopted capability snapshot of `model`: exactly the catalog fields a
/// selection carries (ContextCompaction §13.2). A model with an undeclared
/// limit cannot be converted, which is where adoption refuses it.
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

/// The effective route and adopted descriptor of an admitted static selection.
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

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ProviderRecord {
    kind: ManagedRecordKind,
    account: AccountSnapshot,
    models: Vec<ManagedModel>,
    model_config_overrides: Vec<ModelEntry>,
    disabled_model_ids: Vec<String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    model_preferences: BTreeMap<String, ModelPreferences>,
    /// The prefix this account's listed ids carry, as the user states it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    glued_prefix: Option<String>,
    /// The listed ids this account states stand for another model.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    model_aliases: BTreeMap<String, String>,
    version: u32,
}

#[derive(Serialize, Deserialize)]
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
    /// Derived at the persistence/input boundary, never read from stored JSON.
    #[serde(skip)]
    routes: HashMap<String, ModelProtocol>,
    /// Derived from an admitted Bedrock endpoint; never trusted from storage.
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
    /// The prefix this Provider's listed ids carry, as the user states it,
    /// stripped once before an id is matched. Absent means the ids carry none.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    glued_prefix: Option<String>,
    /// The listed ids this Provider states stand for another model, keyed by
    /// the id the Provider spells.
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
    /// A builtin at version 1, the version seeding writes: no import or
    /// reseed has replaced it.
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

fn optional_non_null<'de, D, T>(deserializer: D) -> Result<Option<T>, D::Error>
where
    D: serde::Deserializer<'de>,
    T: Deserialize<'de>,
{
    T::deserialize(deserializer).map(Some)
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
    /// Whether `provider.refresh` can list this provider's models.
    pub remote_model_list: bool,
    /// The prefix this provider's listed ids carry, absent when they carry
    /// none.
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

    /// Every model as this record serves it: the base entry with its
    /// override's limits inherited and the bundled limits filled in, and the
    /// reason those effective limits leave it unusable. The catalog, the
    /// management view and the whole-set write all read this one derivation,
    /// so the toggle a view offers is the toggle the write governs.
    ///
    /// The record's own statements about its ids are what identification reads:
    /// its prefix and its aliases, on the same projection a static record
    /// serves, so an account model is identified by the same steps, publishes
    /// the same record of that answer and gains the limits of the row it stands
    /// for exactly as a listed id on any other provider does.
    ///
    /// The stored reason records the base entry: `limits_undeclared` is
    /// derived from the effective limits, so a supplied limit makes the
    /// model available again, while the stored value stays for the reset
    /// that puts the base entry back in force.
    ///
    /// The boundary rule classifies the entry, not only its reason: an
    /// `unavailable` status excludes every use, so the catalog publishes the
    /// stored reason (or the generic every-use one when the status alone is
    /// the cause) for both uses and neither selection lists it.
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
                    // A stored limits reason is the weaker derived fact and
                    // does not name an entry the status excludes.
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

    fn catalog(&self, bundled: &BundledCatalog) -> ProviderCatalog {
        let effective = self.effective_models(bundled);
        let names = naming::unique(effective.iter().map(|model| &model.entry));
        let models = effective
            .into_iter()
            .zip(names)
            .map(|(model, name)| {
                let (unavailable_reason, modality_unavailable_reason) =
                    catalog_reasons(&model.unavailable);
                ProviderModel {
                    id: model.entry.model_id,
                    name,
                    endpoint: Some(model.source.protocol),
                    config: ModelConfig {
                        max_tokens: model.entry.capabilities.declared().map(|capabilities| {
                            output_allowance(
                                capabilities.context_window,
                                capabilities.max_output_tokens,
                            ) as f64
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
            })
            .collect();
        ProviderCatalog {
            account: Some(self.account.clone()),
            version: self.version,
            disabled_model_ids: self.disabled_model_ids.clone(),
            models,
        }
    }
}

/// One model as a record serves it: the effective entry the catalog and the
/// management view publish, and the reason those effective limits leave it
/// unusable. `overridden` says whether an override supplied the entry.
pub(crate) struct EffectiveModel<'a> {
    pub source: &'a ManagedModel,
    pub entry: ModelEntry,
    pub missing_limits: Vec<String>,
    pub unavailable: Option<Unavailable>,
    pub overridden: bool,
}

/// Why a catalog entry cannot serve a use, and whether the same rule also
/// excludes a non-conversational one. Both catalog builders produce it beside
/// the reason they publish, so the conversational and the modality selection
/// rules read one typed fact and neither parses the reason text.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Unavailable {
    /// The text a client reads as `unavailableReason`.
    pub reason: String,
    /// True when the rule excludes a non-conversational use too: the status,
    /// route, credential, provider and account rules do, while text modality,
    /// chat kind and text limits do not.
    pub excludes_modality: bool,
}

impl Unavailable {
    /// A rule that excludes every use, named from the static path.
    fn every_use(reason: &str) -> Self {
        Self {
            reason: reason.to_owned(),
            excludes_modality: true,
        }
    }

    /// A rule that excludes a conversational use only.
    fn conversational(reason: &str) -> Self {
        Self {
            reason: reason.to_owned(),
            excludes_modality: false,
        }
    }

    /// The class of a reason a managed record stored, through the one rule the
    /// managed contract states.
    fn of(reason: String) -> Self {
        Self {
            excludes_modality: reason_excludes_modality(&reason),
            reason,
        }
    }

    /// The reason a non-conversational use sees, `None` when this rule does
    /// not exclude it.
    fn modality_reason(&self) -> Option<String> {
        self.excludes_modality.then(|| self.reason.clone())
    }
}

/// The two reasons a catalog publishes for one derivation: the conversational
/// reason, and the modality one when the same rule excludes that use too.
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

    /// A model selectable for a non-conversational use: the same status,
    /// route, credential and account rules as [`Self::selectable`], without
    /// the text-modality, chat-kind and declared-text-limit requirements.
    fn selectable_modality(&self, id: &str) -> Option<&ProviderModel> {
        self.models.iter().find(|model| {
            model.id == id
                && model.modality_unavailable_reason.is_none()
                && !self.disabled_model_ids.contains(&model.id)
        })
    }
}

/// Image models whose listing may carry no media metadata: a relay or an
/// account catalog lists them under their bare id. The operations are the ones
/// the vendor documents for the id.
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
    /// The `<category>.<operation>` ids this entry serves for modality
    /// (Modality §9.2, provider management §3.6); `None` when it serves none.
    /// An explicit `modalityCapabilities` list is the whole answer, an empty
    /// one included; nothing below it is read. Without one, the entry's kind
    /// is read as the catalog reads it — lowercased, `_` as `-`, `model` as
    /// unspecified — and answers by its own rule alone: `video` or
    /// `video-generation` declares `video.generate`, `speech`,
    /// `speech-synthesis` or `tts` declares `speech.synthesize`,
    /// `transcription`, `speech-transcription` or `stt` declares
    /// `speech.transcribe`, `image` or `image-generation` with image or no
    /// stated output declares the image operations, and `image-edit` declares
    /// `image.edit` alone. `imageGeneration: false` opts the entry out of
    /// image generation, and the opt-out wins over every inferred image
    /// operation, a declared image kind included. The legacy flag says the
    /// model is not an image model at all, so `image.edit` falls with the
    /// generation it serves through; an edit-only model declares
    /// `modalityCapabilities: ["image.edit"]` instead. Only a conversational or
    /// unspecified kind (`chat`, `other` or no `type`) is neutral about
    /// generation, so no output, id or `imageGeneration` marker adds a use a
    /// declared kind contradicts: a transcription entry with a stale image
    /// marker transcribes alone. On a neutral kind the output and the id
    /// speak: a video-only output, or an id naming the `seedance` word
    /// family — a whole word, so `seedancechat` names none — or both `minimax`
    /// and `h3` words without `image` declares `video.generate`, an audio-only
    /// output declares `speech.synthesize`, and the image inference reads the
    /// known ids, the `seedream` family, a true `imageGeneration` flag and an
    /// image-only output, always subject to the opt-out. Image operations are
    /// `image.generate`, plus `image.edit` when the entry also reads images
    /// or is a known or seedream id.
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
            // The opt-out swallows this arm too: the legacy
            // `imageGeneration: false` says the model is no image model at
            // all, and an edit-only model declares
            // `modalityCapabilities: ["image.edit"]` instead.
            Some("image-edit") => (!image_opt_out).then_some(vec!["image.edit".to_owned()]),
            // `chat`, `other` and an absent or `model` kind are neutral about
            // generation: the output and the id speak here.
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
                // Recognition reads its own whole-word table: it shares no
                // family table with the adapter routing, and the two layers
                // can disagree — a recognized seedance video stays refused
                // there. `minimax-h3max` names no h3 word, and the `image`
                // variants are image models.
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
            // Any other declared kind answers by its own rule alone, and
            // none of the kinds above infers another: a row whose kind
            // contradicts the output and id guesses serves nothing.
            Some(_) => None,
        }
    }

    /// The realtime transport this entry's `metadata.raw.realtime` declares,
    /// parsed here where the catalog's external data enters (§3.6); `None`
    /// when the entry declares none.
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

/// Reads a complete native Provider record, including its admitted source base.
/// The caller owns the SQLite read snapshot. Invalid records return an error.
pub fn read_stored_static(
    connection: &rusqlite::Connection,
    provider_id: &str,
) -> dim_agent_runtime::Result<Option<StaticProviderRecord>> {
    persistence::static_read(connection, provider_id, persistence::Models::All)
}

/// Writes an admitted native Provider record and its indexes in the caller's transaction.
/// Without an existing source base, supplied model history remains authoritative.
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

/// The overrides a row-replacing write keeps, rebased onto the rows the write
/// stores (#2189): what the user never edited follows the row it was written
/// against, so the clone the record keeps is never older than the row itself.
/// `before` is the effective base entries the replaced rows served and `after`
/// the ones the replacement serves, in the same shape the read path rebases
/// on. A legacy clone is compared against the entry it was taken from before
/// its pins are applied: a capability value that differs there can only be
/// the user's edit, so it is pinned first. The comparison runs wherever a row
/// remains to compare against — including when the replacement drops the
/// row, which is the last chance to record the pins before the old row is
/// gone — and the override then carries `normalizedOverride`: its pin set
/// is complete, so a later write or read applies exactly those pins and no
/// difference the row's own movement left in the clone. A legacy clone whose
/// row neither side of the replacement lists keeps what it had unflagged:
/// nothing can tell its captured values from the user's edits yet, so the
/// conservative inference stays open until a row returns to compare against.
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
            // The record the write stores is what later reads and writes
            // compare, so the completion mark belongs on the stored clone
            // itself: the rebase output is built from the row, which never
            // carries it.
            if normalized {
                result.normalized_override = true;
            }
            result
        })
        .collect()
}

/// The normalized overrides of a static record whose listed rows the write
/// replaces, computed with the effective entries both sides of the
/// replacement: the record's raw rows are not the base the edit cloned,
/// because the edit starts from the entries identification and the bundle
/// filled in.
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

/// The bundled route's chat statement. It belongs to the destination the
/// selection actually uses: the connection's temporary route when one is
/// configured, otherwise the record's own base URL. A record the user created
/// has no such statement. At the bundled destination the given model id is
/// refused; another destination, or another model id, follows its own route.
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
            entry.resolve_service_tier(record.routes.get(&entry.model_id).copied());
            let missing_limits = entry.capabilities.missing_limits();
            let status_unavailable =
                matches!(entry.status, crate::model_catalog::ModelStatus::Unavailable);
            let chat_route_unavailable = chat_unavailable.contains(&entry.model_id);
            // Rules that exclude a model from chat but not from a
            // non-conversational use: a non-text modality, a non-chat kind, or
            // the bundled route's statement that it does not serve the id.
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

/// Whether `provider.refresh` can list this static provider's models: its
/// driver lists them, and the bundled definition does not opt out.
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

/// The conflict a listing raises when a discovered ID belongs to a user model.
/// `provider.refresh` and an update that lists both fail with it — the catalog
/// is never renamed or merged — and it names every colliding ID and the fix,
/// so the user can delete them and retry.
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

/// The selection an admitted static record would execute, or why it cannot.
/// The caller supplies the record and bundled catalog; this reads no store,
/// account state or network and adds no second route or selectability rule.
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

pub struct ProviderService {
    db: Arc<SqliteStorage>,
    sessions: Option<Arc<crate::storage::Store>>,
    oauth: Arc<ManagedProviders>,
    codex: Arc<OpenAICodexOAuthService>,
    grok: Arc<GrokOAuthService>,
    secret_host: Option<Arc<ProviderSecretHost>>,
    bundled: Arc<BundledCatalog>,
    client: OnceCell<Client>,
    stop: CancellationToken,
    tasks: TaskTracker,
    admission: Mutex<()>,
    startup: Mutex<startup::StartupBindings>,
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
/// The #522 format step. Projection output is re-derived, so a stored limit
/// that neither `capabilityOverrideFields` marks nor `metadata.raw` declares
/// there was the old assumed default and the upgrade deletes it, whatever its
/// value: that is the remote listing of a record with `remoteModels`, a
/// builtin record's bundle-derived `models`, and the managed record's
/// `models[].entry`. A custom record's own models, its user models and its
/// descriptor overrides hold what a client or the legacy importers supplied,
/// which no format before this step marked; each field there is decided by
/// `declare_supplied_limits`: a marked or raw-declared limit is a declaration,
/// an unmarked limit equal to the assumed 128000/16384 may be the probe's fill
/// and is deleted, and any other value was typed and gains the mark. A managed
/// record's overrides are written only by `models.edit`, which marks every
/// limit it edits, so they keep the strict rule. The storage layer calls this
/// inside its startup transaction; this module owns the record's field names.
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
        // A record that does not parse is reported by `list`; the upgrade
        // leaves its bytes untouched.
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
                // A descriptor override holds what a client or the legacy
                // importers supplied, and the importers copy the legacy row
                // without a mark, so the override takes the same per-field
                // rule as the user models.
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
                    // The managed record shape keeps a reason on a model with
                    // an absent limit; the catalog recomputes the reason from
                    // the effective limits.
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

/// A stored reason other than the limit-derived one stands; otherwise an
/// absent limit names `limits_undeclared`, so a supplied limit clears it.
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
/// Whether one resolution also applies the model's saved preferences.
///
/// A closed choice, so every caller of the shared core states which it means:
/// a client adoption applies them, and every other caller withholds them, since
/// a consumer model must not inherit what a person picked in `/models`.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Saved {
    /// Apply the saved value for each field the caller left unstated.
    Apply {
        clear_reasoning: bool,
        clear_service_tier: bool,
    },
    /// Resolve at the model's declared defaults alone.
    Withhold,
}

impl Saved {
    const ALL: Self = Self::Apply {
        clear_reasoning: false,
        clear_service_tier: false,
    };
}

impl ProviderService {
    /// The preferences saved for one model, `{providerId, modelId}`: the
    /// per-model record `/models` writes, and nothing else.
    ///
    /// Static and managed records both own model-scoped preferences. A Provider or model this build does not know answers empty, so
    /// a disappeared record reads as no saved value rather than an error.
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
    /// The persisted route of a selection made before the protocol was recorded in its metadata.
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
        self.owned(cancel, move |cancel| {
            Box::pin(async move {
                db.run(move |connection| {
                    let tx = connection.transaction().map_err(storage)?;
                    persistence::adopt(&tx, &id, &bundled, &cancel)?;
                    tx.commit().map_err(storage)
                })
                .await
                .map_err(failure)
            })
        })
        .await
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

    /// Every model execution would accept, one snapshot per provider.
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

    /// Every model a non-conversational use could select, with the modality
    /// operations each declares (Modality §9.2). The same provider, account,
    /// model, route, credential and status rules as [`Self::selectable_models`],
    /// without its text-modality, chat-kind and declared-text-limit
    /// requirements; a model that declares no operation is omitted.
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
                // A selectable model routes: a missing route already
                // excludes the entry from a non-conversational use, so the
                // endpoint of a selectable one is always present.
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
                                        // A refresh rewrites the account's
                                        // listings, not the user's own
                                        // statements about their ids.
                                        record.glued_prefix,
                                        record.model_aliases,
                                    )
                                },
                            );
                            // The overrides the refresh keeps are rebased onto
                            // the rows it writes, so the clone never falls
                            // behind the row and an edit the clone cannot mark
                            // is pinned before the row moves (#2189).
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
    }

    /// The configuration a consumer model runs at: the model's declared
    /// defaults alone, never the values a person saved in `/models`.
    ///
    /// The host port and every part that resolves a model for its own work
    /// call this rather than [`configuration`], so a consumer never inherits a
    /// chat preference. `sessions.launch` and Scheduler launches reach it
    /// through the port.
    pub(super) async fn configuration_at_defaults(
        self: &Arc<Self>,
        explicit: Option<ModelId>,
        cwd: Option<&Path>,
        cancel: &CancellationToken,
    ) -> Result<ModelSelection, HostError> {
        self.configuration_with_limits(
            explicit,
            cwd,
            ModelPreferences::default(),
            Saved::Withhold,
            (None, None),
            None,
            cancel,
        )
        .await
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
    ) -> Result<ModelSelection, HostError> {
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
            return Ok(ModelSelection {
                provider_id: id.clone(),
                model_id: model.id.clone(),
                capability_snapshot: Some(snapshot),
                config: Some(config),
                metadata: Some(dim_agent_types::RequestMetadata {
                    extensions: serde_json::Map::from_iter([(
                        "providerProtocol".into(),
                        serde_json::json!(protocol),
                    )]),
                    ..Default::default()
                }),
            });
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

    /// Applies a preference patch to the adopted model without reselecting
    /// defaults. A cleared field takes the model's declared configuration.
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
        let (protocol, declared, snapshot) = if let Some(source) = source {
            self.startup_connection(source)?;
            (
                source.api_format,
                ModelConfig::default(),
                current
                    .capability_snapshot
                    .clone()
                    .ok_or_else(|| failure("Model capabilities are not adopted"))?,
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
            metadata: current.metadata.clone(),
        })
    }
}
/// What a connection is resolved for.
#[derive(Clone, Copy)]
enum ConnectionUse<'a> {
    /// A chat request: the catalog's chat selection rule, plus the request
    /// facts that shape its wire connection.
    Chat(&'a ModelRequest),
    /// One non-conversational call of `operation`: the modality selection rule
    /// and the operation the model must declare, with no request facts.
    Modality { operation: &'a str },
}
impl ConnectionUse<'_> {
    /// The catalog entry `model_id` selects under this use's rule, or the
    /// refusal execution reports for it.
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

    /// The declared limits a chat request's temporary startup connection
    /// supplies; no other use has them.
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

    /// The protocol a chat request adopted for its route, which a route change
    /// must keep. Only a chat request records one.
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

    /// The Session a chat request reports to the OpenCode Go gateway. A
    /// non-conversational call reports none.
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

    /// The realtime transport the selected entry declares, for a `realtime.*`
    /// operation only. A declaration that does not parse is an invalid request
    /// naming the field, never a silent absence.
    fn realtime(&self, model: &ProviderModel) -> Result<Option<RealtimeDeclaration>, HostError> {
        match self {
            Self::Modality { operation } if operation.starts_with("realtime.") => model
                .realtime()
                .map_err(|message| HostError::classified(HostErrorKind::InvalidRequest, message)),
            _ => Ok(None),
        }
    }
}

/// What one resolution produced: the connection both ports hand out, the route
/// the catalog carries, and a Modality model's declared realtime transport.
struct Resolution {
    connection: ResolvedModelConnection,
    protocol: ModelProtocol,
    realtime: Option<RealtimeDeclaration>,
}

impl ProviderService {
    /// The one resolution both connection ports run: the static vs managed
    /// (OAuth) split, the record read, the catalog build, selection and the
    /// managed credential lease. `use_` decides the selectability rule; the
    /// temporary startup connection and the adopted capability snapshot stay
    /// with the chat port.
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
            // The built-in xai entry serves xAI over the compatible protocol;
            // its provider id is what says so, since custom providers take a
            // generated UUID and never this id.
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
                // https://api-docs.deepseek.com/guides/vision/#limits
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
        let protocol = lease.protocol;
        let recovered = plugin_connection(
            self.clone(),
            lease,
            provider_id == crate::managed_provider::chatgpt::ID,
        );
        Ok(Resolution {
            connection: ResolvedModelConnection {
                connection: recovered.connection,
                recovery: Some(recovered.recovery),
                failure_policy: None,
            },
            protocol,
            realtime,
        })
    }
}

fn chatgpt_requires_client_session() -> HostError {
    HostError::classified(
        HostErrorKind::InvalidRequest,
        "ChatGPT plan usage requires an interactive Dim session",
    )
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
                // A stored binding is the route the user configured, whatever
                // its base URL: it may be a dedicated deployment on the
                // vendor's official URL. The bundled statement applies to the
                // provider record's own route, which selection has already
                // judged; resolution carries the configured route.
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
impl ProductResolver {
    /// The model one request resolves to, resolved once. A caller's token
    /// reaches the owner's read: dropping the call cancels it.
    pub(crate) fn resolve(
        &self,
        explicit: Option<ModelId>,
        cwd: Option<std::path::PathBuf>,
        cancel: CancellationToken,
    ) -> HostFuture<'static, ModelSelection> {
        let owner = self.0.clone();
        Box::pin(async move {
            owner
                .configuration_at_defaults(explicit, cwd.as_deref(), &cancel)
                .await
        })
    }

    /// Every model execution would accept, read under the caller's token.
    pub(crate) fn selectable(
        &self,
        cancel: CancellationToken,
    ) -> HostFuture<'static, Vec<ModelCapabilitySnapshot>> {
        let owner = self.0.clone();
        Box::pin(async move { owner.selectable_models(&cancel).await })
    }

    /// Every model a non-conversational use could select.
    pub(crate) fn selectable_for_modality(
        &self,
        cancel: CancellationToken,
    ) -> HostFuture<'static, Vec<ModalityModelSnapshot>> {
        let owner = self.0.clone();
        Box::pin(async move { owner.selectable_modality_models(&cancel).await })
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
    chatgpt: bool,
}
fn plugin_connection(
    owner: Arc<ProviderService>,
    lease: CredentialLease,
    chatgpt: bool,
) -> RecoveredModelConnection {
    RecoveredModelConnection {
        connection: ModelConnection::Http(HttpModelConnection {
            protocol: lease.protocol,
            base_url: lease.base_url.clone(),
            headers: lease.headers.clone(),
            network: ModelNetwork::default(),
            bearer: Some(lease.bearer.clone()),
            api_key: None,
            preset: chatgpt.then(|| crate::managed_provider::chatgpt::ID.into()),
        }),
        recovery: Arc::new(PluginRecovery {
            owner,
            lease,
            chatgpt,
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
            let target = ModelId {
                provider_id: request.provider_id.clone(),
                model_id: request.model_id.clone(),
            };
            self.owner
                .oauth
                .authorize_ios_execution(
                    &self.lease,
                    &target,
                    &metadata.ios_execution_policies,
                    &cancel,
                )
                .await
                .map_err(|_| ios_execution_denied())?;
            self.owner.check(&cancel)
        }))
    }
    fn rejection(&self, error: &HostError, phase: CredentialRecoveryPhase) -> CredentialRejection {
        if self.chatgpt && matches!(phase, CredentialRecoveryPhase::Recovered) {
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
            Ok(plugin_connection(self.owner.clone(), lease, self.chatgpt))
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
    sessions: Option<Key<crate::storage::Store>>,
    index: Option<Key<crate::agents::AgentIndex>>,
    oauth: Key<ManagedProviders>,
    codex: Key<OpenAICodexOAuthService>,
    grok: Key<GrokOAuthService>,
    /// ProviderSecretHost only when a plugin supplies it.
    secret_host: Option<Key<ProviderSecretHost>>,
    host: Key<ModelHost>,
    methods: Key<crate::methods::ManagementMethods>,
}
impl ProviderPlugin {
    /// The Provider part without a ProviderSecretHost.
    pub fn new(names: &Names<'_>) -> rutis::Result<Self> {
        Self::keyed(names, false, false)
    }
    /// The supplying plugin must provide ProviderSecretHost before activation.
    pub fn with_secret_host(names: &Names<'_>) -> rutis::Result<Self> {
        Self::keyed(names, true, false)
    }
    pub(crate) fn with_session_lifecycle(names: &Names<'_>) -> rutis::Result<Self> {
        Self::keyed(names, false, true)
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
                    oauth,
                    codex,
                    grok,
                    secret_host,
                    bundled: Arc::new(BundledCatalog::load().map_err(|error| {
                        rutis::Error::from(ErrorKind::PluginFailed(error.into()))
                    })?),
                    client: OnceCell::new(),
                    stop: CancellationToken::new(),
                    tasks: TaskTracker::new(),
                    admission: Mutex::new(()),
                    startup: Mutex::new(startup::StartupBindings::default()),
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
            let resolver = Arc::new(ProductResolver(service.clone()));
            ctx.provide(ProviderConnectionResolver(resolver.clone()))?;
            let selection = resolver.clone();
            dim_agent_capabilities::host::provide_model_selection(
                ctx,
                &ModelSelectionHost::new(Arc::new(move |explicit, cwd, cancel| {
                    selection.resolve(explicit, cwd, cancel)
                })),
            )?;
            ctx.provide(ModalityConnectionHost(resolver.clone()))?;
            let selectable = resolver.clone();
            let modalities = resolver;
            dim_agent_capabilities::host::provide_selectable_models(
                ctx,
                &SelectableModelsHost::new(
                    Arc::new(move |cancel| selectable.selectable(cancel)),
                    Arc::new(move |cancel| modalities.selectable_for_modality(cancel)),
                ),
            )?;
            let auxiliary = Arc::new(auxiliary::AuxiliaryModel {
                owner: service.clone(),
                host,
            });
            dim_agent_capabilities::auxiliary_model::provide(ctx, auxiliary)?;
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

/// The model protocol recorded on an adopted selection, when it carries a
/// readable one. For readback only: the route guards compare the recorded
/// value itself, so an unreadable one is rejected rather than ignored.
pub(crate) fn provider_protocol(
    metadata: Option<&dim_agent_types::RequestMetadata>,
) -> Option<ModelProtocol> {
    metadata?
        .extensions
        .get("providerProtocol")
        .and_then(|value| serde_json::from_value(value.clone()).ok())
}

/// The preferences an adopted configuration sends, derived from the
/// configuration and the protocol recorded beside it. Absent when either is.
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
