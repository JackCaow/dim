pub(crate) mod chatgpt;
pub mod management;
use crate::managed_oauth::{self, google};
use crate::model_catalog::{MAX_MODEL_TOKENS, ModelEntry, ModelStatus};
use dim_agent_capabilities::host::ModelProtocol;
pub use dim_agent_types::{IosClientPolicy, IosExecutionPolicy, IosPolicyName, ModelId};
use management::{
    ApplyReset, BrowserLogin, BrowserLoginBegin, DeviceLogin, LoginBegin, LoginState,
    ManagedBrowserLoginComplete, ManagedLoginAttempt, Referral, ResetApplied, ResetBatches, Usage,
};
use rutis::Ctx;
use rutis::host::{BoxFuture, CtxHost, DynPlugin, Effect, ErrorKind, Key, TypeKey};

use serde::{Deserialize, Serialize};

use std::{
    collections::HashMap,
    sync::{Arc, Mutex, Weak},
    time::Duration,
};
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;

pub const ACCOUNT_OBSERVATION_TIMEOUT: Duration = Duration::from_secs(5);

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ProviderDescriptor {
    pub provider_id: String,
    pub display_name: String,
    pub login_methods: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_directory: Option<String>,
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct AccountSnapshot {
    pub credential_epoch: String,
    pub generation: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub account: Option<AccountView>,
}
#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SubscriptionExpiration {
    pub credential_epoch: String,
    pub generation: u64,
    pub subscription_url: String,
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct AccountView {
    pub issuer: String,
    pub subject: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub uid: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub email: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    pub granted_scopes: Vec<String>,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ManagedModel {
    pub entry: ModelEntry,
    pub protocol: ModelProtocol,
    pub unavailable_reason: Option<String>,
    pub zdr: bool,
}
#[derive(Clone)]
pub struct ManagedCatalog {
    pub account: AccountSnapshot,
    pub models: Vec<ManagedModel>,
}

impl ManagedModel {
    pub fn excluded_from_every_use(&self) -> bool {
        self.entry.status == ModelStatus::Unavailable
            || self
                .unavailable_reason
                .as_deref()
                .is_some_and(reason_excludes_modality)
    }
}

pub fn reason_excludes_modality(reason: &str) -> bool {
    !matches!(reason, "unsupported_model_type" | "limits_undeclared")
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct WebSearchRequest {
    pub query: String,
    pub count: u32,
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct WebSearchHit {
    pub title: String,
    pub url: String,
    pub snippet: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub published_at: Option<String>,
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct WebSearchResponse {
    pub results: Vec<WebSearchHit>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ManagedError {
    InvalidStore,
    StorageError,
    UnsupportedSchema,
    AccountRecoveryRequired,
    AccountResetBlocked,
    AccountChanged,
    IdentityRejected,
    TokenMissing,
    RefreshRejected,
    PlanNotGranted,
    ResetDenied,
    Transient,
    ConfigError,
    InvalidResponse,
    InvalidCallback,
    AttemptNotFound,
    AttemptClosed,
    ServiceReloading,
    Cancelled,
    InvalidInput,
    UnknownModel,
    LeaseNotFound,
    LeaseCapacity,
}

pub trait LeaseOwner: Send + Sync {
    fn release(&self, lease_id: &str);
}
struct LeaseHandle {
    id: String,
    owner: Weak<dyn LeaseOwner>,
}
impl Drop for LeaseHandle {
    fn drop(&mut self) {
        if let Some(owner) = self.owner.upgrade() {
            owner.release(&self.id);
        }
    }
}
pub struct CredentialLease {
    pub account: AccountSnapshot,
    pub protocol: ModelProtocol,
    pub base_url: String,
    pub headers: HashMap<String, String>,
    pub bearer: String,
    handle: LeaseKind,
    binding: u64,
}
enum LeaseKind {
    Managed(LeaseHandle),
    Google {
        id: String,
        lease: managed_oauth::CredentialLease,
    },
}

impl CredentialLease {
    pub fn new(
        account: AccountSnapshot,
        protocol: ModelProtocol,
        base_url: String,
        headers: HashMap<String, String>,
        bearer: String,
        id: String,
        owner: Weak<dyn LeaseOwner>,
    ) -> Self {
        Self {
            account,
            protocol,
            base_url,
            headers,
            bearer,
            handle: LeaseKind::Managed(LeaseHandle { id, owner }),
            binding: 0,
        }
    }
    pub fn id(&self) -> &str {
        match &self.handle {
            LeaseKind::Managed(h) => &h.id,
            LeaseKind::Google { id, .. } => id,
        }
    }
}

pub type ManagedFuture<T> = BoxFuture<'static, Result<T, ManagedError>>;

#[derive(Clone)]
pub struct ManagedProviderRow(pub Arc<RegisterRow>);
pub type RegisterRow = dyn Fn(&mut dim_agent_runtime::Modules, usize) -> String + Send + Sync;
impl std::fmt::Debug for ManagedProviderRow {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("ManagedProviderRow")
    }
}

pub trait ManagedProvider: Send + Sync + 'static {
    fn providers(&self) -> Vec<ProviderDescriptor>;
    fn status(&self, provider: &str) -> ManagedFuture<AccountSnapshot>;
    fn subscribe_account(&self) -> watch::Receiver<Option<bool>>;
    fn observe_account(&self, provider: &str) -> ManagedFuture<()> {
        let _ = provider;
        Box::pin(async { Ok(()) })
    }
    fn recover(&self, provider: &str) -> ManagedFuture<AccountSnapshot>;
    fn begin_browser(&self, login: BrowserLoginBegin) -> ManagedFuture<BrowserLogin>;
    fn complete_browser(
        &self,
        login: ManagedBrowserLoginComplete,
    ) -> ManagedFuture<AccountSnapshot>;
    fn begin_device(&self, login: LoginBegin) -> ManagedFuture<DeviceLogin>;
    fn attempt_status(&self, attempt: &ManagedLoginAttempt) -> Result<LoginState, ManagedError>;
    fn cancel_attempt(&self, attempt: ManagedLoginAttempt) -> ManagedFuture<()>;
    fn logout(&self, provider: &str) -> ManagedFuture<AccountSnapshot>;
    fn usage(&self, provider: &str) -> ManagedFuture<Usage>;
    fn expired_subscription(
        &self,
        _expected: AccountSnapshot,
        _deadline: tokio::time::Instant,
        _cancel: CancellationToken,
    ) -> ManagedFuture<Option<SubscriptionExpiration>> {
        Box::pin(async { Ok(None) })
    }
    fn referral(&self, _provider: &str) -> ManagedFuture<Referral> {
        Box::pin(async { Err(ManagedError::InvalidInput) })
    }
    fn reset_batches(&self, _provider: &str) -> ManagedFuture<ResetBatches> {
        Box::pin(async { Err(ManagedError::InvalidInput) })
    }
    fn apply_reset(&self, _request: ApplyReset) -> ManagedFuture<ResetApplied> {
        Box::pin(async { Err(ManagedError::InvalidInput) })
    }
    fn web_search(
        &self,
        request: WebSearchRequest,
        cancel: CancellationToken,
    ) -> ManagedFuture<WebSearchResponse>;
    fn catalog(&self, provider: &str, cancel: CancellationToken) -> ManagedFuture<ManagedCatalog>;
    fn credential(&self, provider: &str, model: &str) -> ManagedFuture<CredentialLease>;
    fn authorize_ios_execution(
        &self,
        _lease: &CredentialLease,
        _target: &ModelId,
        _policies: &[IosExecutionPolicy],
        _cancel: CancellationToken,
    ) -> ManagedFuture<()> {
        Box::pin(async { Err(ManagedError::InvalidInput) })
    }
    fn recover_rejected(&self, lease: &CredentialLease) -> ManagedFuture<CredentialLease>;
    fn finish_rejected(&self, lease: &CredentialLease) -> ManagedFuture<()>;
    fn quiesce(&self) -> BoxFuture<'static, ()>;
}

#[derive(Debug, thiserror::Error)]
#[error("{message}")]
pub struct ManagedProviderError {
    pub code: &'static str,
    pub message: &'static str,
}
fn unavailable() -> ManagedProviderError {
    ManagedProviderError {
        code: "account_provider_unavailable",
        message: "Managed provider plugin is unavailable",
    }
}
impl From<ManagedError> for ManagedProviderError {
    fn from(error: ManagedError) -> Self {
        let (code, message) = match error {
            ManagedError::AccountChanged => ("account_changed", "Managed account changed"),
            ManagedError::TokenMissing | ManagedError::RefreshRejected => {
                ("account_required", "Provider login is required")
            }
            ManagedError::InvalidStore => {
                ("account_invalid_store", "Managed account store is invalid")
            }
            ManagedError::UnsupportedSchema => (
                "account_unsupported_schema",
                "Managed account schema is unsupported",
            ),
            ManagedError::AccountRecoveryRequired => (
                "account_recovery_required",
                "Managed account requires explicit recovery",
            ),
            ManagedError::AccountResetBlocked => {
                ("account_reset_blocked", "Managed account reset is blocked")
            }
            ManagedError::PlanNotGranted => (
                "chatgpt_plan_not_granted",
                "ChatGPT plan access was not granted. Allow plan usage in ChatGPT and sign in again.",
            ),
            ManagedError::IdentityRejected => (
                "account_identity_rejected",
                "Managed account identity was rejected",
            ),
            ManagedError::InvalidInput
            | ManagedError::InvalidCallback
            | ManagedError::ConfigError => {
                ("account_invalid_input", "Managed account input is invalid")
            }
            ManagedError::AttemptNotFound => ("login_attempt_unknown", "Login attempt is unknown"),
            ManagedError::AttemptClosed => ("login_attempt_closed", "Login attempt is closed"),
            ManagedError::ResetDenied => (
                "account_reset_denied",
                "No applicable usage reset credit is available",
            ),
            ManagedError::InvalidResponse => (
                "account_invalid_response",
                "Managed provider returned an invalid response",
            ),
            ManagedError::Cancelled => ("account_cancelled", "Managed account operation cancelled"),
            ManagedError::ServiceReloading => {
                ("service_reloading", "Managed provider service is reloading")
            }
            ManagedError::StorageError
            | ManagedError::Transient
            | ManagedError::UnknownModel
            | ManagedError::LeaseNotFound
            | ManagedError::LeaseCapacity => {
                ("account_unavailable", "Managed account operation failed")
            }
        };
        Self { code, message }
    }
}

pub struct ManagedProviders {
    provider: Mutex<Option<Bound>>,
    chatgpt: Option<(u64, Arc<chatgpt::ChatGpt>)>,
    google: Option<Arc<managed_oauth::Service>>,
    stop: CancellationToken,
    usable: watch::Sender<bool>,
}
#[derive(Clone)]
struct Bound {
    provider: Arc<dyn ManagedProvider>,
    binding: u64,
    account: watch::Receiver<Option<bool>>,
}
static NEXT_BINDING: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
fn retired() -> ManagedProviderError {
    ManagedProviderError {
        code: "service_reloading",
        message: "Managed provider service is reloading",
    }
}
impl ManagedProviders {
    #[cfg(test)]
    pub(crate) fn for_google_account(google: Arc<managed_oauth::Service>) -> Self {
        Self::new(None, Some(google))
    }

    fn new(
        chatgpt: Option<(u64, Arc<chatgpt::ChatGpt>)>,
        google: Option<Arc<managed_oauth::Service>>,
    ) -> Self {
        Self {
            provider: Mutex::new(None),
            chatgpt,
            google,
            stop: CancellationToken::new(),
            usable: watch::Sender::new(false),
        }
    }

    pub fn usable(&self) -> bool {
        *self.usable.borrow()
    }
    pub fn subscribe_usable(&self) -> watch::Receiver<bool> {
        self.usable.subscribe()
    }
    pub async fn refresh_usable(&self, cancel: &CancellationToken) -> bool {
        let Ok(bound) = self.bound(cancel) else {
            return self.usable();
        };
        for descriptor in bound.provider.providers() {
            let observation = tokio::select! {
                biased;
                _ = cancel.cancelled() => return self.usable(),
                observation = tokio::time::timeout(
                    ACCOUNT_OBSERVATION_TIMEOUT,
                    bound.provider.observe_account(&descriptor.provider_id),
                ) => observation,
            };
            let _ = observation;
        }
        if !cancel.is_cancelled() {
            self.observe_watch(bound.binding);
        }
        self.usable()
    }
    fn observe_watch(&self, binding: u64) {
        let slot = self.provider.lock().unwrap();
        let Some(bound) = slot.as_ref() else {
            return;
        };
        if bound.binding != binding {
            return;
        }
        if let Some(usable) = *bound.account.borrow() {
            self.usable.send_replace(usable);
        }
    }
    pub async fn quiesce(&self) {
        self.stop.cancel();
        if let Some(google) = &self.google {
            google.close().await;
        }
        if let Some((_, chatgpt)) = &self.chatgpt {
            chatgpt.close().await;
        }
        let bound = self.provider.lock().unwrap().clone();
        if let Some(bound) = bound {
            bound.provider.quiesce().await;
        }
    }
    fn bound(&self, cancel: &CancellationToken) -> Result<Bound, ManagedProviderError> {
        if self.stop.is_cancelled() || cancel.is_cancelled() {
            return Err(unavailable());
        }
        self.provider
            .lock()
            .unwrap()
            .clone()
            .ok_or_else(unavailable)
    }
    fn provider(
        &self,
        cancel: &CancellationToken,
    ) -> Result<Arc<dyn ManagedProvider>, ManagedProviderError> {
        Ok(self.bound(cancel)?.provider)
    }
    fn issuer(
        &self,
        lease: &CredentialLease,
        cancel: &CancellationToken,
    ) -> Result<Bound, ManagedProviderError> {
        let bound = self.bound(cancel)?;
        if bound.binding != lease.binding {
            return Err(retired());
        }
        Ok(bound)
    }
    pub async fn providers(
        &self,
        cancel: &CancellationToken,
    ) -> Result<Vec<ProviderDescriptor>, ManagedProviderError> {
        let mut providers = self.external_providers(cancel).await?;
        if self.chatgpt.is_some() {
            providers.push(chatgpt::descriptor());
        }
        if self.google.is_some() {
            providers.push(google::descriptor());
        }
        Ok(providers)
    }
    pub(crate) async fn legacy_codex_hidden(
        &self,
        cancel: &CancellationToken,
    ) -> Result<bool, ManagedProviderError> {
        match &self.chatgpt {
            Some((_, owner)) => Ok(owner.legacy_codex_hidden(cancel).await?),
            None => Ok(false),
        }
    }

    async fn external_providers(
        &self,
        cancel: &CancellationToken,
    ) -> Result<Vec<ProviderDescriptor>, ManagedProviderError> {
        let Some(Bound { provider, .. }) = self.provider.lock().unwrap().clone() else {
            return Ok(vec![]);
        };
        if cancel.is_cancelled() {
            return Err(unavailable());
        }
        let providers = provider.providers();
        if !valid_descriptors(&providers)
            || providers
                .iter()
                .any(|provider| matches!(provider.provider_id.as_str(), chatgpt::ID | google::ID))
        {
            return Err(invalid());
        }
        Ok(providers)
    }
    pub async fn contains(
        &self,
        id: &str,
        cancel: &CancellationToken,
    ) -> Result<bool, ManagedProviderError> {
        Ok(self
            .providers(cancel)
            .await?
            .iter()
            .any(|p| p.provider_id == id))
    }
    pub async fn status(
        &self,
        id: &str,
        cancel: &CancellationToken,
    ) -> Result<AccountSnapshot, ManagedProviderError> {
        if id == google::ID {
            return self
                .google
                .as_ref()
                .ok_or_else(unavailable)?
                .google_status(cancel)
                .await
                .map_err(google_error);
        }
        if id == chatgpt::ID {
            return checked_account(
                self.chatgpt
                    .as_ref()
                    .ok_or_else(unavailable)?
                    .1
                    .status(cancel)
                    .await?,
            );
        }
        checked_account(self.provider(cancel)?.status(id).await?)
    }
    pub async fn recover_account(
        &self,
        id: &str,
        cancel: &CancellationToken,
    ) -> Result<AccountSnapshot, ManagedProviderError> {
        checked_account(self.provider(cancel)?.recover(id).await?)
    }
    pub async fn begin_browser(
        &self,
        login: BrowserLoginBegin,
        cancel: &CancellationToken,
    ) -> Result<BrowserLogin, ManagedProviderError> {
        Ok(self.provider(cancel)?.begin_browser(login).await?)
    }
    pub async fn complete_browser(
        &self,
        login: ManagedBrowserLoginComplete,
        cancel: &CancellationToken,
    ) -> Result<AccountSnapshot, ManagedProviderError> {
        checked_account(self.provider(cancel)?.complete_browser(login).await?)
    }
    pub async fn begin_device(
        &self,
        login: LoginBegin,
        cancel: &CancellationToken,
    ) -> Result<DeviceLogin, ManagedProviderError> {
        Ok(self.provider(cancel)?.begin_device(login).await?)
    }
    pub fn attempt_status(
        &self,
        attempt: &ManagedLoginAttempt,
        cancel: &CancellationToken,
    ) -> Result<LoginState, ManagedProviderError> {
        let state = self.provider(cancel)?.attempt_status(attempt)?;
        if let LoginState::Completed { account } = &state {
            checked_account(account.clone())?;
        }
        Ok(state)
    }
    pub async fn cancel_attempt(
        &self,
        attempt: ManagedLoginAttempt,
        cancel: &CancellationToken,
    ) -> Result<(), ManagedProviderError> {
        Ok(self.provider(cancel)?.cancel_attempt(attempt).await?)
    }
    pub async fn logout(
        &self,
        id: &str,
        cancel: &CancellationToken,
    ) -> Result<AccountSnapshot, ManagedProviderError> {
        checked_account(self.provider(cancel)?.logout(id).await?)
    }
    pub async fn usage(
        &self,
        id: &str,
        cancel: &CancellationToken,
    ) -> Result<Usage, ManagedProviderError> {
        Ok(self.provider(cancel)?.usage(id).await?)
    }
    pub(crate) async fn expired_subscription(
        &self,
        expected: AccountSnapshot,
        deadline: tokio::time::Instant,
        cancel: &CancellationToken,
    ) -> Option<SubscriptionExpiration> {
        self.provider(cancel)
            .ok()?
            .expired_subscription(expected, deadline, cancel.clone())
            .await
            .ok()
            .flatten()
    }
    pub async fn referral(
        &self,
        id: &str,
        cancel: &CancellationToken,
    ) -> Result<Referral, ManagedProviderError> {
        Ok(self.provider(cancel)?.referral(id).await?)
    }
    pub async fn reset_batches(
        &self,
        id: &str,
        cancel: &CancellationToken,
    ) -> Result<ResetBatches, ManagedProviderError> {
        Ok(self.provider(cancel)?.reset_batches(id).await?)
    }
    pub async fn apply_reset(
        &self,
        request: ApplyReset,
        cancel: &CancellationToken,
    ) -> Result<ResetApplied, ManagedProviderError> {
        Ok(self.provider(cancel)?.apply_reset(request).await?)
    }
    pub async fn catalog(
        &self,
        id: &str,
        cancel: &CancellationToken,
    ) -> Result<ManagedCatalog, ManagedProviderError> {
        let catalog = if id == google::ID {
            let account = self.status(id, cancel).await?;
            if account.account.is_none() {
                return Err(ManagedError::TokenMissing.into());
            }
            ManagedCatalog {
                account,
                models: google::models(),
            }
        } else if id == chatgpt::ID {
            self.chatgpt
                .as_ref()
                .ok_or_else(unavailable)?
                .1
                .catalog(cancel)
                .await?
        } else {
            self.provider(cancel)?.catalog(id, cancel.clone()).await?
        };
        if !valid_catalog(&catalog, id == google::ID) {
            return Err(invalid());
        }
        Ok(catalog)
    }
    pub async fn credential(
        &self,
        id: &str,
        model: &str,
        cancel: &CancellationToken,
    ) -> Result<CredentialLease, ManagedProviderError> {
        if id == google::ID {
            return self.google_credential(None, cancel).await;
        }
        let (binding, lease) = if id == chatgpt::ID {
            let (binding, chatgpt) = self.chatgpt.as_ref().ok_or_else(unavailable)?;
            (*binding, chatgpt.credential(None, cancel).await?)
        } else {
            let bound = self.bound(cancel)?;
            (bound.binding, bound.provider.credential(id, model).await?)
        };
        let mut lease = checked_lease(lease)?;
        lease.binding = binding;
        Ok(lease)
    }
    pub async fn recover(
        &self,
        lease: &CredentialLease,
        cancel: &CancellationToken,
    ) -> Result<CredentialLease, ManagedProviderError> {
        if let LeaseKind::Google { lease, .. } = &lease.handle {
            return self.google_credential(Some(lease), cancel).await;
        }
        let (binding, next) = if let Some((binding, chatgpt)) = &self.chatgpt
            && *binding == lease.binding
        {
            (
                *binding,
                chatgpt
                    .credential(Some((&lease.account, &lease.bearer)), cancel)
                    .await?,
            )
        } else {
            let bound = self.issuer(lease, cancel)?;
            (bound.binding, bound.provider.recover_rejected(lease).await?)
        };
        let mut next = checked_lease(next)?;
        next.binding = binding;
        if next.account != lease.account {
            return Err(ManagedProviderError {
                code: "account_changed",
                message: "Managed account changed during recovery",
            });
        }
        Ok(next)
    }
    async fn google_credential(
        &self,
        rejected: Option<&managed_oauth::CredentialLease>,
        cancel: &CancellationToken,
    ) -> Result<CredentialLease, ManagedProviderError> {
        let lease = self
            .google
            .as_ref()
            .ok_or_else(unavailable)?
            .credential(rejected, cancel)
            .await
            .map_err(google_error)?;
        Ok(CredentialLease {
            account: lease.google_account(),
            protocol: ModelProtocol::Gemini,
            base_url: lease.relay_base_url.clone(),
            headers: HashMap::new(),
            bearer: lease.bearer().into(),
            handle: LeaseKind::Google {
                id: uuid::Uuid::new_v4().to_string(),
                lease,
            },
            binding: 0,
        })
    }
    pub(crate) async fn authorize_ios_execution(
        &self,
        lease: &CredentialLease,
        target: &ModelId,
        policies: &[IosExecutionPolicy],
        cancel: &CancellationToken,
    ) -> Result<(), ManagedProviderError> {
        self.issuer(lease, cancel)?
            .provider
            .authorize_ios_execution(lease, target, policies, cancel.clone())
            .await?;
        self.issuer(lease, cancel)?;
        Ok(())
    }
    pub async fn finish_rejected(
        &self,
        lease: &CredentialLease,
        cancel: &CancellationToken,
    ) -> Result<(), ManagedProviderError> {
        if let LeaseKind::Google { lease, .. } = &lease.handle {
            return self
                .google
                .as_ref()
                .ok_or_else(unavailable)?
                .finish_rejected(lease, cancel)
                .await
                .map_err(google_error);
        }
        Ok(self
            .issuer(lease, cancel)?
            .provider
            .finish_rejected(lease)
            .await?)
    }
}

fn google_error(e: managed_oauth::OAuthError) -> ManagedProviderError {
    use managed_oauth::OAuthError as E;
    match e {
        E::Missing | E::Rejected => ManagedError::TokenMissing,
        E::AccountChanged => ManagedError::AccountChanged,
        E::Closed => ManagedError::Cancelled,
        E::Storage(_) => ManagedError::StorageError,
        E::InvalidStore(_) | E::RecoveryRequired | E::UnsupportedSchema => {
            ManagedError::InvalidStore
        }
        E::Transient(_) => ManagedError::Transient,
        _ => ManagedError::InvalidResponse,
    }
    .into()
}

fn invalid() -> ManagedProviderError {
    ManagedError::InvalidResponse.into()
}
fn supported(protocol: ModelProtocol) -> bool {
    matches!(
        protocol,
        ModelProtocol::OpenaiCompatible | ModelProtocol::OpenaiResponses | ModelProtocol::Anthropic
    )
}
fn valid_account(account: &AccountSnapshot) -> bool {
    !account.credential_epoch.is_empty()
        && account.generation <= MAX_MODEL_TOKENS
        && account
            .account
            .as_ref()
            .is_none_or(|a| !a.issuer.is_empty() && !a.subject.is_empty())
}
fn checked_account(account: AccountSnapshot) -> Result<AccountSnapshot, ManagedProviderError> {
    if !valid_account(&account) {
        return Err(invalid());
    }
    Ok(account)
}
fn valid_descriptors(providers: &[ProviderDescriptor]) -> bool {
    let mut ids = std::collections::HashSet::new();
    providers.iter().all(|p| {
        !p.provider_id.is_empty()
            && ids.insert(&p.provider_id)
            && !p.display_name.trim().is_empty()
            && p.login_methods
                .iter()
                .all(|m| matches!(m.as_str(), "browser" | "device"))
            && p.default_directory.as_ref().is_none_or(|directory| {
                url::Url::parse(directory).is_ok_and(|url| {
                    matches!(url.scheme(), "http" | "https")
                        && url.has_host()
                        && url.username().is_empty()
                        && url.password().is_none()
                        && url.query().is_none()
                        && url.fragment().is_none()
                })
            })
    })
}
fn valid_catalog(catalog: &ManagedCatalog, google: bool) -> bool {
    let mut ids = std::collections::HashSet::new();
    valid_account(&catalog.account)
        && catalog.account.account.is_some()
        && catalog.models.iter().all(|m| {
            !m.entry.model_id.is_empty()
                && ids.insert(&m.entry.model_id)
                && !m.entry.display_name.trim().is_empty()
                && (supported(m.protocol) || (google && m.protocol == ModelProtocol::Gemini))
                && crate::model_catalog::limits_valid(&m.entry.capabilities)
                && (m.entry.capabilities.missing_limits().is_empty()
                    || m.unavailable_reason.is_some())
        })
}
fn checked_lease(lease: CredentialLease) -> Result<CredentialLease, ManagedProviderError> {
    let url_ok = url::Url::parse(&lease.base_url).is_ok_and(|url| {
        matches!(url.scheme(), "https" | "http")
            && url.username().is_empty()
            && url.password().is_none()
            && url.query().is_none()
            && url.fragment().is_none()
    });
    let headers_ok = lease
        .headers
        .iter()
        .all(|(k, v)| !k.is_empty() && !k.contains(['\r', '\n']) && !v.contains(['\r', '\n']));
    if lease.id().is_empty()
        || lease.bearer.is_empty()
        || lease.account.account.is_none()
        || !valid_account(&lease.account)
        || !supported(lease.protocol)
        || !url_ok
        || !headers_ok
    {
        return Err(invalid());
    }
    Ok(lease)
}

pub fn owner_key() -> Key<ManagedProviders> {
    Key::named("managedProviderOwner")
}

pub struct ManagedProvidersPlugin {
    account: Option<Key<crate::methods::ManagementMethods>>,
    native_accounts: Option<(
        Key<dim_agent_capabilities::file_storage::FileStorage>,
        usize,
    )>,
}
impl ManagedProvidersPlugin {
    pub fn new(account: Option<Key<crate::methods::ManagementMethods>>) -> Self {
        Self {
            account,
            native_accounts: None,
        }
    }
    pub(crate) fn with_native_accounts(
        mut self,
        files: Key<dim_agent_capabilities::file_storage::FileStorage>,
        root: usize,
    ) -> Self {
        self.native_accounts = Some((files, root));
        self
    }
}
impl DynPlugin for ManagedProvidersPlugin {
    fn name(&self) -> &str {
        "ManagedProviders"
    }
    fn injects(&self) -> Vec<TypeKey> {
        self.account
            .iter()
            .map(Key::erase)
            .chain(self.native_accounts.iter().map(|(files, _)| files.erase()))
            .collect()
    }
    fn apply<'a>(&'a self, ctx: &'a Ctx) -> BoxFuture<'a, rutis::Result<Effect>> {
        Box::pin(async move {
            let chatgpt = match &self.native_accounts {
                Some((files, root)) => {
                    let owner = chatgpt::ChatGpt::new(ctx.require_at(files)?, ctx.clone(), *root)
                        .map_err(|error| {
                        rutis::Error::from(ErrorKind::PluginFailed(
                            std::io::Error::other(ManagedProviderError::from(error).message).into(),
                        ))
                    })?;
                    Some((
                        NEXT_BINDING.fetch_add(1, std::sync::atomic::Ordering::Relaxed),
                        owner,
                    ))
                }
                None => None,
            };
            let google = match (&self.native_accounts, google::CLIENT) {
                (Some((files, root)), Some((id, secret))) => {
                    let config = google::config(id);
                    Some(
                        managed_oauth::Service::new(
                            ctx.require_at(files)?,
                            ctx.clone(),
                            *root,
                            "googleAiUltra",
                            config.clone(),
                            &config,
                            Some(secret.into()),
                        )
                        .map_err(|e| rutis::Error::from(ErrorKind::PluginFailed(e.into())))?,
                    )
                }
                _ => None,
            };
            let service = Arc::new(ManagedProviders::new(chatgpt, google));
            let owner = service.clone();
            ctx.effect(move || async move {
                owner.stop.cancel();
                if let Some(google) = &owner.google {
                    google.close().await;
                }
                if let Some((_, chatgpt)) = &owner.chatgpt {
                    chatgpt.close().await;
                }
                Ok(())
            })?;
            if let Some(methods) = &self.account {
                let methods = ctx.require_at(methods)?;
                management::provide(ctx, &methods, service.clone())?;
                if let Some(google) = &service.google {
                    google::provide(ctx, &methods, google.clone())?;
                }
                if let Some((_, chatgpt)) = &service.chatgpt {
                    chatgpt::provide(ctx, &methods, chatgpt.clone())?;
                }
            }
            ctx.provide_at(owner_key(), service)?;
            Ok(Effect::Done)
        })
    }
}

pub struct ManagedProviderBinding;
impl DynPlugin for ManagedProviderBinding {
    fn name(&self) -> &str {
        "ManagedProviderBinding"
    }
    fn injects(&self) -> Vec<TypeKey> {
        vec![owner_key().erase(), TypeKey::of::<dyn ManagedProvider>()]
    }
    fn apply<'a>(&'a self, ctx: &'a Ctx) -> BoxFuture<'a, rutis::Result<Effect>> {
        Box::pin(async move {
            let owner = ctx.require_at(&owner_key())?;
            let provider = ctx.require::<dyn ManagedProvider>()?;
            let descriptors = provider.providers();
            if !valid_descriptors(&descriptors)
                || descriptors.iter().any(|provider| {
                    matches!(provider.provider_id.as_str(), chatgpt::ID | google::ID)
                })
            {
                return Err(rutis::Error::from(ErrorKind::PluginFailed(
                    "Invalid managed provider description".into(),
                )));
            }
            let binding = NEXT_BINDING.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            let mut account = provider.subscribe_account();
            let initial = *account.borrow();
            {
                let mut slot = owner.provider.lock().unwrap();
                *slot = Some(Bound {
                    provider: provider.clone(),
                    binding,
                    account: account.clone(),
                });
                owner.usable.send_replace(initial.unwrap_or(false));
            }
            let stop = ctx.cancellation_token();
            let mirror = {
                let owner = owner.clone();
                tokio::spawn(async move {
                    loop {
                        tokio::select! {
                            _ = stop.cancelled() => return,
                            moved = account.changed() => if moved.is_err() {
                                return;
                            },
                        }
                        owner.observe_watch(binding);
                    }
                })
            };
            ctx.effect(move || async move {
                mirror.abort();
                let _ = mirror.await;
                {
                    let mut slot = owner.provider.lock().unwrap();
                    if slot.as_ref().is_some_and(|bound| bound.binding == binding) {
                        *slot = None;
                        owner.usable.send_replace(false);
                    }
                }
                provider.quiesce().await;
                Ok(())
            })?;
            Ok(Effect::Done)
        })
    }
}
