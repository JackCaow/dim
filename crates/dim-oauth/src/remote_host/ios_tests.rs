use super::{
    Error, FileStorage, FileStoragePlugin, Registration, Store, account_owner, dispatch, ios,
};
use crate::{Identity, now, store::validate_tokens};
use axum::{
    Json, Router,
    extract::{Request as HttpRequest, State},
    http::{StatusCode, header},
    response::IntoResponse,
    routing::{get, post},
};
use reqwest::Client;
use rutis::{Ctx, host::CtxHost};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    path::PathBuf,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio::{sync::Notify, task::JoinHandle, time::timeout};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

struct Fixture {
    home: PathBuf,
    root: Ctx,
    store: Store,
    client: Client,
    service: Arc<Service>,
    server: JoinHandle<()>,
}

struct Service {
    issuer: String,
    requests: Mutex<Vec<(Option<String>, String)>>,
    response: Mutex<Option<(StatusCode, Value)>>,
    reject_once: AtomicBool,
    refreshes: AtomicUsize,
    hold: AtomicBool,
    received: Notify,
    release: Notify,
    redirected: AtomicUsize,
}

fn eligibility(issuer: &str, subject: &str) -> Value {
    json!({"success": true, "data": {
        "eligible": true, "reason": null, "issuer": issuer, "subject": subject,
        "allowed_models": ["fixture-model"]
    }})
}

impl Fixture {
    async fn start() -> Self {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let issuer = format!("http://{}", listener.local_addr().unwrap());
        let service = Arc::new(Service {
            issuer,
            requests: Mutex::new(Vec::new()),
            response: Mutex::new(None),
            reject_once: AtomicBool::new(false),
            refreshes: AtomicUsize::new(0),
            hold: AtomicBool::new(false),
            received: Notify::new(),
            release: Notify::new(),
            redirected: AtomicUsize::new(0),
        });
        let app = Router::new()
            .route(
                "/api/me/apple-iap/eligibility",
                get(|State(s): State<Arc<Service>>, request: HttpRequest| async move {
                    let query = request.uri().query();
                    let authorization = request.headers()[header::AUTHORIZATION].to_str().unwrap();
                    s.requests
                        .lock()
                        .unwrap()
                        .push((query.map(str::to_owned), authorization.into()));
                    if s.hold.swap(false, Ordering::SeqCst) {
                        s.received.notify_one();
                        s.release.notified().await;
                    }
                    if s.reject_once.swap(false, Ordering::SeqCst) {
                        return StatusCode::UNAUTHORIZED.into_response();
                    }
                    if let Some((status, body)) = s.response.lock().unwrap().clone() {
                        if status.is_redirection() {
                            return (status, [(header::LOCATION, "/redirect")]).into_response();
                        }
                        return (status, Json(body)).into_response();
                    }
                    let mut result = eligibility(&s.issuer, "person");
                    if query == Some("client_policy=ios_store_v1") {
                        result["data"]["client_policy"] = json!("ios_store_v1");
                    }
                    Json(result).into_response()
                }),
            )
            .route(
                "/oauth/token",
                post(|State(s): State<Arc<Service>>, body: String| async move {
                    assert!(body.contains("grant_type=refresh_token"));
                    assert!(body.contains("refresh_token=fixture-refresh"));
                    s.refreshes.fetch_add(1, Ordering::SeqCst);
                    Json(json!({
                        "token_type":"Bearer", "access_token":"fixture-renewed", "refresh_token":"fixture-rotated", "expires_in": 3600
                    }))
                }),
            )
            .route("/redirect", get(|State(s): State<Arc<Service>>| async move {
                s.redirected.fetch_add(1, Ordering::SeqCst);
                StatusCode::OK
            }))
            .with_state(service.clone());
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let home = std::env::temp_dir().join(format!("dim-ios-{}", Uuid::new_v4()));
        std::fs::create_dir(&home).unwrap();
        let home = home.canonicalize().unwrap();
        let root = Ctx::root().unwrap();
        root.plugin(FileStoragePlugin::new(vec![home.clone()]))
            .await
            .unwrap();
        let client = Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(Duration::from_secs(5))
            .build()
            .unwrap();
        let store = Store::new(
            root.get::<FileStorage>().unwrap(),
            root.clone(),
            0,
            client.clone(),
        );
        Self {
            home,
            root,
            store,
            client,
            service,
            server,
        }
    }

    async fn login(&self, subject: &str, token_endpoint: &str, expires: u64) -> String {
        let issuer = &self.service.issuer;
        let tokens = validate_tokens(&json!({
            "type": "oauth", "access": "fixture-access", "refresh": "fixture-refresh", "clientId": "fixture-client",
            "issuer": issuer, "tokenEndpoint": token_endpoint, "relayBaseUrl": format!("{issuer}/v1"), "expires": expires,
        })).unwrap();
        let revision = self.store.login_revision().await.unwrap();
        let snapshot = self
            .store
            .commit(
                &revision,
                &tokens,
                &Identity {
                    issuer: issuer.clone(),
                    subject: subject.into(),
                    uid: None,
                    email: None,
                    name: None,
                },
                &CancellationToken::new(),
            )
            .await
            .unwrap();
        account_owner(&snapshot)
    }

    fn profiles(&self) -> BTreeMap<String, Registration> {
        serde_json::from_value(json!({ (self.service.issuer.clone()): {
            "manager": self.service.issuer,
            "host": {"clientId": "fixture-daemon", "scopes": ["remote:daemon"]}
        }}))
        .unwrap()
    }

    fn request(&self, owner: &str, name: &str) -> Value {
        json!({"owner": owner, "iosEligibility": { "accountId": "person", "clientPolicy": {
            "name": name, "issuer": self.service.issuer, "subject": "person"
        }}})
    }

    async fn invoke(&self, request: Value) -> Result<Value, Error> {
        let reply = dispatch(
            &self.store,
            &self.client,
            self.profiles(),
            serde_json::from_value(request)?,
        )
        .await?;
        Ok(serde_json::to_value(reply)?)
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        self.server.abort();
        let _ = std::fs::remove_dir_all(&self.home);
    }
}

fn reject(result: Result<Value, Error>, expected: ios::Error) {
    let error = result.unwrap_err();
    assert_eq!(error.downcast_ref::<ios::Error>(), Some(&expected));
}

#[tokio::test]
async fn private_eligibility_returns_only_the_current_provider_and_models() {
    let fixture = Fixture::start().await;
    let issuer = &fixture.service.issuer;
    let signed_out = fixture.invoke(json!({})).await.unwrap();
    assert_eq!(signed_out["iosEligibilityAvailable"], false);
    let owner = fixture
        .login(
            "person",
            &format!("{issuer}/oauth/token"),
            now() + 3_600_000,
        )
        .await;
    let status = fixture.invoke(json!({})).await.unwrap();
    assert_eq!(status["iosEligibilityAvailable"], true);
    assert_eq!(status["owner"], owner);
    fixture.service.reject_once.store(true, Ordering::SeqCst);
    for name in ["ios_nano_v1", "ios_store_v1"] {
        let input = fixture.request(&owner, name);
        assert_eq!(
            fixture.invoke(input.clone()).await.unwrap(),
            json!({
                "owner": owner, "providerId": "dimcode-api-oauth", "allowedModels": ["fixture-model"],
                "clientPolicy": input["iosEligibility"]["clientPolicy"],
            })
        );
    }
    let status = fixture.invoke(json!({})).await.unwrap();
    assert_eq!(status["owner"], owner);
    assert_eq!(status["issuer"], *issuer);
    assert!(status.get("allowedModels").is_none());
    assert_eq!(fixture.service.refreshes.load(Ordering::SeqCst), 1);
    assert_eq!(
        *fixture.service.requests.lock().unwrap(),
        [
            (None, "Bearer fixture-access".into()),
            (None, "Bearer fixture-renewed".into()),
            (
                Some("client_policy=ios_store_v1".into()),
                "Bearer fixture-renewed".into()
            ),
        ]
    );
    fixture.root.shutdown().await.unwrap();
}

#[tokio::test]
async fn private_store_eligibility_rejects_inconsistent_receipts_and_foreign_credentials() {
    let fixture = Fixture::start().await;
    let issuer = &fixture.service.issuer;
    let owner = fixture
        .login(
            "person",
            &format!("{issuer}/oauth/token"),
            now() + 3_600_000,
        )
        .await;
    let input = fixture.request(&owner, "ios_store_v1");
    for (field, value) in [
        ("issuer", json!("https://another.example")),
        ("subject", json!("another")),
        ("client_policy", json!("ios_nano_v1")),
        ("client_policy", Value::Null),
        ("allowed_models", json!([])),
        ("allowed_models", json!([" "])),
        ("reason", json!("team_account")),
    ] {
        let mut reply = eligibility(issuer, "person");
        reply["data"]["client_policy"] = json!("ios_store_v1");
        reply["data"][field] = value;
        *fixture.service.response.lock().unwrap() = Some((StatusCode::OK, reply));
        reject(
            fixture.invoke(input.clone()).await,
            ios::Error::InvalidResponse,
        );
    }
    let mut denied = eligibility(issuer, "person");
    denied["data"]["client_policy"] = json!("ios_store_v1");
    denied["data"]["eligible"] = json!(false);
    denied["data"]["reason"] = json!("team_account");
    *fixture.service.response.lock().unwrap() = Some((StatusCode::OK, denied));
    reject(fixture.invoke(input.clone()).await, ios::Error::NotEligible);

    *fixture.service.response.lock().unwrap() = Some((StatusCode::TEMPORARY_REDIRECT, Value::Null));
    reject(fixture.invoke(input.clone()).await, ios::Error::Unavailable);
    assert_eq!(fixture.service.redirected.load(Ordering::SeqCst), 0);
    let network_calls = fixture.service.requests.lock().unwrap().len();
    let mut team = input.clone();
    team["iosEligibility"]["accountId"] = json!("team");
    reject(fixture.invoke(team).await, ios::Error::InvalidRequest);
    let mut invalid_command = input.clone();
    invalid_command["challenge"] = json!("mixed-operation");
    reject(
        fixture.invoke(invalid_command).await,
        ios::Error::InvalidRequest,
    );
    let permission = dispatch(
        &fixture.store,
        &fixture.client,
        BTreeMap::new(),
        serde_json::from_value(input.clone()).unwrap(),
    )
    .await;
    assert_eq!(
        permission.err().unwrap().downcast_ref::<ios::Error>(),
        Some(&ios::Error::OfficialProviderRequired)
    );
    let foreign = fixture
        .login("person", "http://127.0.0.1:1/token", now() - 60_000)
        .await;
    reject(fixture.invoke(input).await, ios::Error::AccountChanged);
    reject(
        fixture
            .invoke(fixture.request(&foreign, "ios_store_v1"))
            .await,
        ios::Error::OfficialProviderRequired,
    );
    assert_eq!(
        fixture.service.requests.lock().unwrap().len(),
        network_calls
    );
    assert_eq!(fixture.service.refreshes.load(Ordering::SeqCst), 0);
    fixture.root.shutdown().await.unwrap();
}

#[tokio::test]
async fn private_eligibility_cannot_escape_a_login_change_during_the_request() {
    for (status, next_subject) in [
        (StatusCode::OK, "person"),
        (StatusCode::UNAUTHORIZED, "other"),
    ] {
        let fixture = Fixture::start().await;
        let issuer = &fixture.service.issuer;
        let endpoint = format!("{issuer}/oauth/token");
        let owner = fixture.login("person", &endpoint, now() + 3_600_000).await;
        let mut response = eligibility(issuer, "person");
        response["data"]["client_policy"] = json!("ios_store_v1");
        fixture.service.hold.store(true, Ordering::SeqCst);
        *fixture.service.response.lock().unwrap() = Some((status, response));
        let (result, next_owner) = tokio::join!(
            fixture.invoke(fixture.request(&owner, "ios_store_v1")),
            async {
                timeout(Duration::from_secs(2), fixture.service.received.notified())
                    .await
                    .unwrap();
                let next_owner = fixture.login(next_subject, &endpoint, now() - 60_000).await;
                fixture.service.release.notify_one();
                next_owner
            },
        );
        assert_ne!(owner, next_owner);
        reject(result, ios::Error::AccountChanged);
        assert_eq!(fixture.service.requests.lock().unwrap().len(), 1);
        assert_eq!(fixture.service.refreshes.load(Ordering::SeqCst), 0);
        fixture.root.shutdown().await.unwrap();
    }
}
