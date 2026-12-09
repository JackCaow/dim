use super::{HostClient, Registration, account_owner};
use crate::{PROVIDER_ID, store::Store};
use dim_app_server::managed_provider::{AccountSnapshot, ManagedError};
use reqwest::{Client, Response, StatusCode};
use serde::{Deserialize, Serialize};
use std::{collections::BTreeMap, fmt};
use url::{Host, Url};

const RESPONSE_LIMIT: usize = 64 * 1024;

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
enum PolicyName {
    #[serde(rename = "ios_nano_v1")]
    Nano,
    #[serde(rename = "ios_store_v1")]
    Store,
}

#[derive(Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct ClientPolicy {
    name: PolicyName,
    issuer: String,
    subject: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct Request {
    account_id: String,
    client_policy: ClientPolicy,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct Eligible {
    owner: String,
    provider_id: &'static str,
    client_policy: ClientPolicy,
    allowed_models: Vec<String>,
}

#[derive(Debug, Eq, PartialEq)]
pub(super) enum Error {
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
    client_policy: Option<PolicyName>,
}

#[derive(Deserialize)]
#[serde(untagged)]
enum EligibilityReason {
    Clear(()),
    Denied(String),
}

fn same_owner(snapshot: &AccountSnapshot, owner: &str, policy: &ClientPolicy) -> bool {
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
        .filter(|s| !s.is_empty())
        .ok_or(Error::InvalidRequest)?;
    let policy = &request.client_policy;
    if policy.subject.trim().is_empty() || request.account_id != policy.subject {
        return Err(Error::InvalidRequest);
    }
    let host = profiles
        .get(&policy.issuer)
        .and_then(|profile| profile.host.as_ref());
    let issuer = eligibility_issuer(&policy.issuer, host)?;
    let mut endpoint = issuer
        .join("/api/me/apple-iap/eligibility")
        .map_err(|_| Error::InvalidRequest)?;
    if policy.name == PolicyName::Store {
        endpoint
            .query_pairs_mut()
            .append_pair("client_policy", "ios_store_v1");
    }
    let origin = issuer.origin();
    let validate = |snapshot: &AccountSnapshot, tokens: &crate::Tokens| {
        if !same_owner(snapshot, owner, policy) || tokens.0.contains_key("clientSecret") {
            return Err(ManagedError::AccountChanged);
        }
        if tokens.str("issuer") != policy.issuer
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
    };
    let mut grant = store.resolve_checked(None, validate).await?;
    let get = |grant: &crate::store::Grant| {
        client
            .get(endpoint.clone())
            .bearer_auth(grant.tokens.str("access"))
            .send()
    };
    let mut response = get(&grant).await.map_err(|_| Error::Unavailable)?;
    if response.status() == StatusCode::UNAUTHORIZED {
        grant = store
            .resolve_checked(Some(&grant.reference()), validate)
            .await?;
        response = get(&grant).await.map_err(|_| Error::Unavailable)?;
    }
    if !response.status().is_success() {
        return Err(Error::Unavailable);
    }
    let Envelope { success, data } = read_eligibility(response).await?;
    if !success
        || data.issuer != policy.issuer
        || data.subject != policy.subject
        || match policy.name {
            PolicyName::Store => data.client_policy != Some(PolicyName::Store),
            PolicyName::Nano => data
                .client_policy
                .is_some_and(|name| name != PolicyName::Nano),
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
    if !same_owner(&current, owner, policy) {
        return Err(Error::AccountChanged);
    }
    Ok(Eligible {
        owner: owner.into(),
        provider_id: PROVIDER_ID,
        client_policy: policy.clone(),
        allowed_models: data.allowed_models,
    })
}
