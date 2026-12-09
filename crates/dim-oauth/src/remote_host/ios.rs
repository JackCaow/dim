use super::{HostClient, Registration, account_owner};
use crate::{
    PROVIDER_ID, Tokens,
    store::{Grant, Store},
};
use dim_app_server::managed_provider::{
    AccountSnapshot, IosClientPolicy, IosExecutionPolicy, IosPolicyName, ManagedError,
};
use reqwest::{Client, Response, StatusCode};
use serde::{Deserialize, Serialize};
use std::{collections::BTreeMap, fmt};
use url::{Host, Url};

const RESPONSE_LIMIT: usize = 64 * 1024;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct Request {
    account_id: String,
    client_policy: IosClientPolicy,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct Eligible {
    owner: String,
    provider_id: &'static str,
    client_policy: IosClientPolicy,
    allowed_models: Vec<String>,
}

#[derive(Debug, Eq, PartialEq)]
pub(crate) enum Error {
    InvalidRequest,
    AccountChanged,
    OfficialProviderRequired,
    NotEligible,
    Unavailable,
    InvalidResponse,
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::InvalidRequest => "Invalid iOS eligibility request.",
            Self::AccountChanged => "The iOS and host accounts must match the current sign-in.",
            Self::OfficialProviderRequired => "The official Dim OAuth provider is required.",
            Self::NotEligible => "This account is not eligible for the requested iOS policy.",
            Self::Unavailable => "The iOS eligibility service is unavailable.",
            Self::InvalidResponse => "The iOS eligibility response did not confirm the policy.",
        })
    }
}

impl std::error::Error for Error {}

impl From<ManagedError> for Error {
    fn from(error: ManagedError) -> Self {
        match error {
            ManagedError::AccountChanged
            | ManagedError::TokenMissing
            | ManagedError::AccountRecoveryRequired => Self::AccountChanged,
            ManagedError::ConfigError => Self::OfficialProviderRequired,
            _ => Self::Unavailable,
        }
    }
}

#[derive(Deserialize)]
struct Envelope {
    success: bool,
    data: EligibilityData,
}

#[derive(Deserialize)]
struct EligibilityData {
    eligible: bool,
    reason: EligibilityReason,
    issuer: String,
    subject: String,
    allowed_models: Vec<String>,
    client_policy: Option<IosPolicyName>,
}

#[derive(Deserialize)]
#[serde(untagged)]
enum EligibilityReason {
    Clear(()),
    Denied(String),
}

fn same_owner(snapshot: &AccountSnapshot, owner: &str, policy: &IosClientPolicy) -> bool {
    owner == account_owner(snapshot)
        && snapshot.account.as_ref().is_some_and(|account| {
            account.issuer == policy.issuer && account.subject == policy.subject
        })
}

fn trusted_issuer(value: &str) -> Result<Url, Error> {
    let issuer = Url::parse(value).map_err(|_| Error::InvalidRequest)?;
    let loopback = match issuer.host() {
        Some(Host::Ipv4(ip)) => ip.is_loopback(),
        Some(Host::Ipv6(ip)) => ip.is_loopback(),
        _ => false,
    };
    if issuer.host().is_none()
        || !issuer.username().is_empty()
        || issuer.password().is_some()
        || issuer.query().is_some()
        || issuer.fragment().is_some()
        || !(issuer.scheme() == "https" || issuer.scheme() == "http" && loopback)
    {
        return Err(Error::InvalidRequest);
    }
    Ok(issuer)
}

async fn read_eligibility(mut response: Response) -> Result<Envelope, Error> {
    let mut bytes = Vec::new();
    while let Some(chunk) = response.chunk().await.map_err(|_| Error::Unavailable)? {
        if chunk.len() > RESPONSE_LIMIT - bytes.len() {
            return Err(Error::InvalidResponse);
        }
        bytes.extend_from_slice(&chunk);
    }
    serde_json::from_slice(&bytes).map_err(|_| Error::InvalidResponse)
}

pub(super) fn eligibility_issuer(issuer: &str, host: Option<&HostClient>) -> Result<Url, Error> {
    let issuer = trusted_issuer(issuer)?;
    if !host.is_some_and(|host| {
        !host.client_id.trim().is_empty()
            && host.scopes.iter().any(|scope| scope == "remote:daemon")
    }) {
        return Err(Error::OfficialProviderRequired);
    }
    Ok(issuer)
}

pub(super) async fn check(
    store: &Store,
    client: &Client,
    profiles: &BTreeMap<String, Registration>,
    owner: Option<&str>,
    request: &Request,
) -> Result<Eligible, Error> {
    let owner = owner
        .filter(|owner| !owner.is_empty())
        .ok_or(Error::InvalidRequest)?;
    let policy = &request.client_policy;
    if policy.subject.trim().is_empty() || request.account_id != policy.subject {
        return Err(Error::InvalidRequest);
    }
    let host = profiles
        .get(&policy.issuer)
        .and_then(|profile| profile.host.as_ref());
    let check = EligibilityCheck::new(eligibility_issuer(&policy.issuer, host)?, owner, policy)?;
    let validate = |snapshot: &AccountSnapshot, tokens: &Tokens| check.validate(snapshot, tokens);
    let mut grant = store.resolve_checked(None, validate).await?;
    let mut response = check.get(client, &grant).await?;
    if response.status() == StatusCode::UNAUTHORIZED {
        grant = store
            .resolve_checked(Some(&grant.reference()), validate)
            .await?;
        response = check.get(client, &grant).await?;
    }
    let allowed_models = check.confirm(store, response).await?;
    Ok(Eligible {
        owner: owner.into(),
        provider_id: PROVIDER_ID,
        client_policy: policy.clone(),
        allowed_models,
    })
}

pub(crate) async fn authorize_lease(
    store: &Store,
    client: &Client,
    grant: &Grant,
    model_id: &str,
    restriction: &IosExecutionPolicy,
) -> Result<(), Error> {
    let policy = &restriction.client_policy;
    let check = EligibilityCheck::new(trusted_issuer(&policy.issuer)?, &restriction.owner, policy)?;
    check.validate(&grant.account, &grant.tokens)?;
    let response = check.get(client, grant).await?;
    let allowed_models = check.confirm(store, response).await?;
    if allowed_models.iter().any(|model| model == model_id) {
        Ok(())
    } else {
        Err(Error::NotEligible)
    }
}

struct EligibilityCheck<'a> {
    endpoint: Url,
    owner: &'a str,
    policy: &'a IosClientPolicy,
}

impl<'a> EligibilityCheck<'a> {
    fn new(issuer: Url, owner: &'a str, policy: &'a IosClientPolicy) -> Result<Self, Error> {
        if owner.is_empty() || policy.subject.trim().is_empty() {
            return Err(Error::InvalidRequest);
        }
        let mut endpoint = issuer
            .join("/api/me/apple-iap/eligibility")
            .map_err(|_| Error::InvalidRequest)?;
        if policy.name == IosPolicyName::Store {
            endpoint
                .query_pairs_mut()
                .append_pair("client_policy", "ios_store_v1");
        }
        Ok(Self {
            endpoint,
            owner,
            policy,
        })
    }

    fn validate(&self, snapshot: &AccountSnapshot, tokens: &Tokens) -> Result<(), ManagedError> {
        if !same_owner(snapshot, self.owner, self.policy) || tokens.0.contains_key("clientSecret") {
            return Err(ManagedError::AccountChanged);
        }
        let origin = self.endpoint.origin();
        if tokens.str("issuer") != self.policy.issuer
            || ["relayBaseUrl", "tokenEndpoint"].iter().any(|key| {
                Url::parse(tokens.str(key)).map_or(true, |url| {
                    url.origin() != origin
                        || !url.username().is_empty()
                        || url.password().is_some()
                        || url.fragment().is_some()
                })
            })
        {
            return Err(ManagedError::ConfigError);
        }
        Ok(())
    }

    async fn get(&self, client: &Client, grant: &Grant) -> Result<Response, Error> {
        client
            .get(self.endpoint.clone())
            .bearer_auth(grant.tokens.str("access"))
            .send()
            .await
            .map_err(|_| Error::Unavailable)
    }

    async fn confirm(&self, store: &Store, response: Response) -> Result<Vec<String>, Error> {
        if !response.status().is_success() {
            return Err(Error::Unavailable);
        }
        let Envelope { success, data } = read_eligibility(response).await?;
        if !success
            || data.issuer != self.policy.issuer
            || data.subject != self.policy.subject
            || match self.policy.name {
                IosPolicyName::Store => data.client_policy != Some(IosPolicyName::Store),
                IosPolicyName::Nano => data
                    .client_policy
                    .is_some_and(|name| name != IosPolicyName::Nano),
            }
        {
            return Err(Error::InvalidResponse);
        }
        if !data.eligible {
            if let EligibilityReason::Denied(reason) = data.reason
                && !reason.trim().is_empty()
            {
                return Err(Error::NotEligible);
            }
            return Err(Error::InvalidResponse);
        }
        if !matches!(data.reason, EligibilityReason::Clear(()))
            || data.allowed_models.is_empty()
            || data
                .allowed_models
                .iter()
                .any(|model| model.is_empty() || model.trim() != model)
        {
            return Err(Error::InvalidResponse);
        }
        let current = store
            .current_status()
            .await
            .ok_or(Error::AccountChanged)??;
        if !same_owner(&current, self.owner, self.policy) {
            return Err(Error::AccountChanged);
        }
        Ok(data.allowed_models)
    }
}
