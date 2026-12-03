use crate::store::Store;
use dim_agent_capabilities::file_storage::{FileStorage, FileStoragePlugin};
use dim_app_server::managed_provider::AccountSnapshot;
use reqwest::{Client, StatusCode};
use rutis::host::CtxHost;
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeMap,
    ffi::OsString,
    io::{IsTerminal, Read},
    path::PathBuf,
    time::Duration,
};

pub(super) mod ios;
#[cfg(test)]
#[path = "remote_host/ios_tests.rs"]
mod ios_tests;

type Error = Box<dyn std::error::Error + Send + Sync>;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Request {
    #[serde(default)]
    challenge: Option<String>,
    device_name: Option<String>,
    owner: Option<String>,
    ios_eligibility: Option<ios::Request>,
}

#[derive(Deserialize)]
struct Registration {
    manager: String,
    host: Option<HostClient>,
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct HostClient {
    client_id: String,
    scopes: Vec<String>,
}

#[derive(Serialize, Default)]
#[serde(rename_all = "camelCase")]
struct Status {
    available: bool,
    owner: Option<String>,
    display: Option<String>,
    issuer: Option<String>,
    subject: Option<String>,
    manager: Option<String>,
    host: Option<HostClient>,
    delegation_code: Option<String>,
    ios_eligibility_available: bool,
}

#[derive(Serialize)]
#[serde(untagged)]
enum Reply {
    Host(Status),
    Eligibility(ios::Eligible),
}

#[derive(Serialize)]
struct Delegation<'a> {
    client_id: &'a str,
    scope: String,
    code_challenge: &'a str,
    code_challenge_method: &'static str,
    device_id: String,
    device_name: &'a str,
}

#[derive(Deserialize)]
struct Code {
    delegation_code: String,
}

/// Serves the private sharing pipes for account status, host delegation and iOS eligibility.
pub fn run(
    home: Option<OsString>,
    account_build: bool,
    profiles: Option<&str>,
) -> Result<(), Error> {
    if std::io::stdin().is_terminal() || std::io::stdout().is_terminal() {
        return Err("Local account pipes are required.".into());
    }
    let input: Request = serde_json::from_reader(std::io::stdin().take(8192))?;
    let Some(config) = profiles.filter(|v| account_build && !v.is_empty()) else {
        if input.ios_eligibility.is_some() {
            return Err(ios::Error::OfficialProviderRequired.into());
        }
        serde_json::to_writer(std::io::stdout(), &Status::default())?;
        return Ok(());
    };
    let profiles: BTreeMap<String, Registration> =
        serde_json::from_str(config).map_err(|_| "Invalid account sharing configuration.")?;
    let home = PathBuf::from(home.ok_or("Missing product home.")?).canonicalize()?;
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    rt.block_on(async {
        let root = rutis::Ctx::root()?;
        root.plugin(FileStoragePlugin::new(vec![home])).await?;
        let files = root
            .get::<FileStorage>()
            .ok_or("Account storage is unavailable.")?;
        let client = Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(Duration::from_secs(10))
            .build()?;
        let store = Store::new(files, 0, client.clone());
        let result = dispatch(&store, &client, profiles, input).await;
        root.shutdown().await?;
        serde_json::to_writer(std::io::stdout(), &result?)?;
        Ok(())
    })
}

async fn dispatch(
    store: &Store,
    client: &Client,
    profiles: BTreeMap<String, Registration>,
    input: Request,
) -> Result<Reply, Error> {
    match &input.ios_eligibility {
        Some(_) if input.challenge.is_some() || input.device_name.is_some() => {
            Err(ios::Error::InvalidRequest.into())
        }
        Some(request) => ios::check(store, client, &profiles, input.owner.as_deref(), request)
            .await
            .map(Reply::Eligibility)
            .map_err(Error::from),
        None => operation(store, client, profiles, input)
            .await
            .map(Reply::Host),
    }
}

fn account_owner(snapshot: &AccountSnapshot) -> String {
    format!("{}/{}", snapshot.credential_epoch, snapshot.generation)
}

async fn operation(
    store: &Store,
    client: &Client,
    mut profiles: BTreeMap<String, Registration>,
    input: Request,
) -> Result<Status, Error> {
    let snapshot = store
        .read_status()
        .await
        .map_err(|err| format!("Dim account: {err:?}"))?;
    let mut status = Status {
        available: profiles.values().any(|r| r.host.is_some()),
        ..Default::default()
    };
    let Some(identity) = snapshot.account.as_ref() else {
        return Ok(status);
    };
    let owner = account_owner(&snapshot);
    status.display = Some(
        identity
            .email
            .clone()
            .or_else(|| identity.name.clone())
            .unwrap_or_else(|| identity.subject.clone()),
    );
    status.owner = Some(owner.clone());
    status.issuer = Some(identity.issuer.clone());
    status.subject = Some(identity.subject.clone());
    let registration = profiles.remove(&identity.issuer);
    status.available = registration.as_ref().is_some_and(|r| r.host.is_some());
    let Some(Registration {
        manager,
        host: Some(host),
    }) = registration
    else {
        return Ok(status);
    };
    if let Some(challenge) = input.challenge {
        if input.owner.as_deref() != Some(&owner) {
            return Err("The signed-in account changed.".into());
        }
        let base = url::Url::parse(&identity.issuer).map_err(|_| "Invalid account issuer.")?;
        if !(base.scheme() == "https"
            || base.scheme() == "http"
                && base
                    .host_str()
                    .and_then(|s| s.parse::<std::net::IpAddr>().ok())
                    .is_some_and(|ip| ip.is_loopback()))
        {
            return Err("Invalid account issuer.".into());
        }
        let request = Delegation {
            client_id: &host.client_id,
            scope: host.scopes.join(" "),
            code_challenge: &challenge,
            code_challenge_method: "S256",
            device_id: store
                .device_id()
                .await
                .map_err(|err| format!("Dim account: {err:?}"))?,
            device_name: input
                .device_name
                .as_deref()
                .ok_or("Missing computer name.")?,
        };
        let mut grant = store
            .resolve(None)
            .await
            .map_err(|err| format!("Dim account: {err:?}"))?;
        for attempt in 0..2 {
            if !crate::same_account(&grant.account, &snapshot) {
                return Err("The signed-in account changed.".into());
            }
            let res = client
                .post(base.join("/api/oauth/remote/delegations")?)
                .bearer_auth(grant.tokens.str("access"))
                .json(&request)
                .send()
                .await
                .map_err(|_| "The account service is unavailable.")?;
            if res.status() == StatusCode::UNAUTHORIZED && attempt == 0 {
                grant = store
                    .resolve(Some(&grant))
                    .await
                    .map_err(|err| format!("Dim account: {err:?}"))?;
                continue;
            }
            if !res.status().is_success() {
                return Err("The account did not authorize remote access.".into());
            }
            let code: Code = res
                .json()
                .await
                .map_err(|_| "Invalid authorization response.")?;
            if code.delegation_code.is_empty()
                || !crate::same_account(
                    &store
                        .read_status()
                        .await
                        .map_err(|err| format!("Dim account: {err:?}"))?,
                    &snapshot,
                )
            {
                return Err("The account authorization changed.".into());
            }
            status.delegation_code = Some(code.delegation_code);
            break;
        }
    }
    status.ios_eligibility_available =
        ios::eligibility_issuer(&identity.issuer, Some(&host)).is_ok();
    status.host = Some(host);
    status.manager = Some(manager);
    Ok(status)
}
