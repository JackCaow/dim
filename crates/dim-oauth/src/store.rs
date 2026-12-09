use crate::{
    Identity, Tokens,
    http::{self, MAX_SAFE_INTEGER, http_url, safe_integer, text},
    now,
};
use dim_agent_capabilities::file_storage::{
    Bytes, FileError, FileStorage, ReadRequest, RootRef, UpdateRequest,
};
use dim_app_server::managed_provider::{AccountSnapshot, AccountView, ManagedError};
use reqwest::Client;
use rutis::Ctx;
use rutis::host::CtxHost;
use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

const AUTH_FILE: &str = "auth.json";
const DEVICE_FILE: &str = "device-id";
const TOKENS: &str = "nextApiOauth";
const STATE: &str = "dimAccountState";
const FRESH_MS: u64 = 30_000;

type Result<T> = std::result::Result<T, ManagedError>;
type Doc = Map<String, Value>;

#[derive(Clone)]
struct State {
    epoch: String,
    generation: u64,
    revision: u64,
    identity: Option<Identity>,
}
struct Parsed {
    tokens: Option<Tokens>,
    state: Option<State>,
}

#[derive(Clone, PartialEq, Eq)]
pub(super) enum Revision {
    Managed { epoch: String, revision: u64 },
    Digest(String),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct GrantRef {
    pub epoch: String,
    pub generation: u64,
    pub revision: u64,
}

impl GrantRef {
    pub fn encode(&self) -> String {
        format!("{}:{}:{}", self.epoch, self.generation, self.revision)
    }

    pub fn parse(value: &str) -> Option<Self> {
        let mut parts = value.rsplitn(3, ':');
        let revision = parts.next()?.parse::<u64>().ok()?;
        let generation = parts.next()?.parse::<u64>().ok()?;
        let epoch = parts.next()?.to_owned();
        if epoch.is_empty() {
            return None;
        }
        Some(Self {
            epoch,
            generation,
            revision,
        })
    }
}

#[derive(Clone)]
pub(super) struct Grant {
    pub tokens: Tokens,
    pub account: AccountSnapshot,
    pub revision: u64,
}
impl Grant {
    pub fn reference(&self) -> GrantRef {
        GrantRef {
            epoch: self.account.credential_epoch.clone(),
            generation: self.account.generation,
            revision: self.revision,
        }
    }

    pub fn renews_in(&self) -> Duration {
        let expires = safe_integer(self.tokens.0.get("expires")).unwrap_or(0);
        Duration::from_millis(expires.saturating_sub(now() + FRESH_MS))
    }
}

fn file_error(error: FileError) -> ManagedError {
    match error {
        FileError::Closed { .. } | FileError::Cancelled { .. } => ManagedError::ServiceReloading,
        FileError::Rejected { reason, .. } if reason == "exists" => {
            ManagedError::AccountResetBlocked
        }
        FileError::Rejected { reason, .. } if reason == "invalid" => ManagedError::InvalidStore,
        FileError::TooLarge { .. } => ManagedError::InvalidStore,
        _ => ManagedError::StorageError,
    }
}

pub(super) fn digest(value: &Value) -> Result<String> {
    let bytes = serde_jcs::to_vec(value).map_err(|_| ManagedError::InvalidStore)?;
    Ok(format!("{:x}", Sha256::digest(bytes)))
}
fn next(value: u64) -> Result<u64> {
    if value >= MAX_SAFE_INTEGER {
        return Err(ManagedError::InvalidStore);
    }
    Ok(value + 1)
}

pub(super) fn validate_tokens(value: &Value) -> Result<Tokens> {
    let store = ManagedError::InvalidStore;
    let token = value.as_object().ok_or(store)?;
    if token.get("type") != Some(&json!("oauth")) {
        return Err(store);
    }
    for key in ["access", "refresh", "clientId"] {
        text(token.get(key), store)?;
    }
    for key in ["issuer", "tokenEndpoint", "relayBaseUrl"] {
        http_url(token.get(key), store)?;
    }
    for key in [
        "authorizationEndpoint",
        "deviceAuthorizationEndpoint",
        "deviceTokenEndpoint",
    ] {
        if !matches!(token.get(key), None | Some(Value::Null)) {
            http_url(token.get(key), store)?;
        }
    }
    if !matches!(
        token.get("scope"),
        None | Some(Value::Null | Value::String(_))
    ) {
        return Err(store);
    }
    if !safe_integer(token.get("expires")).is_some_and(|n| n > 0) {
        return Err(store);
    }
    Ok(Tokens(token.clone()))
}

fn parse(doc: &Doc, verify_digest: bool) -> Result<Parsed> {
    let store = ManagedError::InvalidStore;
    let raw = doc.get(STATE);
    if let Some(raw) = raw {
        let schema = raw.as_object().ok_or(store)?.get("schemaVersion");
        if schema.is_some_and(|v| v != &json!(1)) {
            return Err(ManagedError::UnsupportedSchema);
        }
    }
    let tokens = doc.get(TOKENS).map(validate_tokens).transpose()?;
    let Some(raw) = raw else {
        return Ok(Parsed {
            tokens,
            state: None,
        });
    };
    let state = raw.as_object().ok_or(store)?;
    let epoch = state
        .get("credentialEpoch")
        .and_then(Value::as_str)
        .filter(|epoch| epoch.len() == 36 && Uuid::parse_str(epoch).is_ok())
        .ok_or(store)?;
    let generation = safe_integer(state.get("generation"))
        .filter(|n| *n >= 1)
        .ok_or(store)?;
    let revision = safe_integer(state.get("credentialRevision"))
        .filter(|n| *n >= 1)
        .ok_or(store)?;
    if state.get("schemaVersion") != Some(&json!(1)) {
        return Err(store);
    }
    let identity = match state.get("state").and_then(Value::as_str) {
        Some("signed_out") => {
            if tokens.is_some()
                || state.contains_key("identity")
                || state.contains_key("tokenDigest")
            {
                return Err(store);
            }
            None
        }
        Some("authenticated") => {
            let identity = state
                .get("identity")
                .and_then(Value::as_object)
                .ok_or(store)?;
            let tokens = tokens.as_ref().ok_or(store)?;
            let token_digest = state
                .get("tokenDigest")
                .and_then(Value::as_str)
                .filter(|d| {
                    d.len() == 64 && d.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
                })
                .ok_or(store)?;
            if identity.get("issuer").and_then(Value::as_str) != Some(tokens.str("issuer")) {
                return Err(store);
            }
            let subject = text(identity.get("subject"), store)?;
            let issuer =
                http_url(identity.get("issuer"), store).map(|_| tokens.str("issuer").to_owned())?;
            let label = |key: &str| match identity.get(key) {
                None => Ok(None),
                Some(Value::String(s)) => Ok(Some(s.clone())),
                Some(_) => Err(store),
            };
            let identity = Identity {
                issuer,
                subject,
                uid: label("uid")?,
                email: label("email")?,
                name: label("name")?,
            };
            if verify_digest && token_digest != digest(&Value::Object(tokens.0.clone()))? {
                return Err(ManagedError::AccountRecoveryRequired);
            }
            Some(identity)
        }
        _ => return Err(store),
    };
    Ok(Parsed {
        tokens,
        state: Some(State {
            epoch: epoch.to_owned(),
            generation,
            revision,
            identity,
        }),
    })
}

fn signed_out(old: Option<&State>, changed: bool) -> Result<Value> {
    let advance = |value: u64| if changed { next(value) } else { Ok(value) };
    Ok(json!({
        "schemaVersion": 1,
        "credentialEpoch": old.map_or_else(|| Uuid::new_v4().to_string(), |s| s.epoch.clone()),
        "generation": old.map_or(Ok(1), |s| advance(s.generation))?,
        "credentialRevision": old.map_or(Ok(1), |s| advance(s.revision))?,
        "state": "signed_out",
    }))
}
fn authenticated(
    epoch: String,
    generation: u64,
    revision: u64,
    identity: &Identity,
    tokens: &Tokens,
) -> Result<Value> {
    Ok(json!({
        "schemaVersion": 1,
        "credentialEpoch": epoch,
        "generation": generation,
        "credentialRevision": revision,
        "state": "authenticated",
        "identity": identity.value(),
        "tokenDigest": digest(&Value::Object(tokens.0.clone()))?,
    }))
}

fn signed_in(doc: &Doc) -> Option<bool> {
    parse(doc, true)
        .ok()
        .map(|parsed| parsed.state.is_some_and(|state| state.identity.is_some()))
}

fn snapshot(doc: &Doc) -> Result<AccountSnapshot> {
    let Parsed { tokens, state } = parse(doc, true)?;
    let state = state.ok_or(ManagedError::AccountRecoveryRequired)?;
    Ok(AccountSnapshot {
        credential_epoch: state.epoch,
        generation: state.generation,
        account: state.identity.map(|identity| AccountView {
            issuer: identity.issuer,
            subject: identity.subject,
            uid: identity.uid,
            email: identity.email,
            name: identity.name,
            granted_scopes: tokens
                .as_ref()
                .and_then(|t| t.0.get("scope"))
                .and_then(Value::as_str)
                .map(|scope| scope.split_whitespace().map(str::to_owned).collect())
                .unwrap_or_default(),
        }),
    })
}
fn revision(doc: &Doc) -> Result<Revision> {
    Ok(match parse(doc, true)?.state {
        None => Revision::Digest(digest(doc.get(TOKENS).unwrap_or(&Value::Null))?),
        Some(state) => Revision::Managed {
            epoch: state.epoch,
            revision: state.revision,
        },
    })
}
fn same_grant(state: &State, grant: &GrantRef) -> bool {
    state.epoch == grant.epoch && state.revision == grant.revision
}
fn recoverable(error: ManagedError) -> bool {
    matches!(
        error,
        ManagedError::InvalidStore | ManagedError::AccountRecoveryRequired
    )
}
fn unwrap_record(bytes: &[u8]) -> Option<Vec<u8>> {
    let Ok(Value::Object(mut record)) = serde_json::from_slice::<Value>(bytes) else {
        return None;
    };
    if record.get("version") != Some(&json!(1)) {
        return None;
    }
    let Some(Value::String(text)) = record.remove("text") else {
        return None;
    };
    record.remove("version");
    if record.is_empty() {
        return Some(text.into_bytes());
    }
    let Ok(Value::Object(mut inner)) = serde_json::from_str::<Value>(&text) else {
        return None;
    };
    for (key, value) in record {
        inner.entry(key).or_insert(value);
    }
    serde_json::to_vec(&inner).ok()
}

fn document(bytes: &[u8]) -> Result<Doc> {
    let text = unwrap_record(bytes).unwrap_or_else(|| bytes.to_vec());
    match serde_json::from_slice::<Value>(&text) {
        Ok(Value::Object(doc)) => Ok(doc),
        _ => Err(ManagedError::InvalidStore),
    }
}

struct AuthFile {
    files: Arc<FileStorage>,
    path: String,
    account: watch::Sender<Option<bool>>,
    _queue: tokio::sync::OwnedMutexGuard<()>,
}

impl AuthFile {
    async fn read(&mut self) -> Result<(Doc, Option<Vec<u8>>)> {
        let reply = self
            .files
            .read(ReadRequest {
                path: self.path.clone(),
                offset: None,
                length: None,
            })
            .await
            .map_err(file_error)?;
        let Some(data) = reply.data else {
            return Ok((Map::new(), None));
        };
        let bytes = data.decode().map_err(file_error)?;
        Ok((document(&bytes)?, Some(bytes)))
    }
    async fn write(&mut self, doc: &Doc) -> Result<()> {
        let next = doc.clone();
        match self
            .files
            .update(
                &Ctx::root().unwrap(),
                UpdateRequest {
                    path: self.path.clone(),
                },
                move |current| {
                    let next = next.clone();
                    Box::pin(async move {
                        let mut current = match current {
                            None => Map::new(),
                            Some(data) => {
                                let bytes = data.decode().map_err(|error| {
                                    FileError::rejected("invalid", error.to_string())
                                })?;
                                document(&bytes).map_err(|_| {
                                    FileError::rejected("invalid", "invalid account file")
                                })?
                            }
                        };
                        for field in [TOKENS, STATE] {
                            match next.get(field) {
                                Some(value) => {
                                    current.insert(field.to_owned(), value.clone());
                                }
                                None => {
                                    current.remove(field);
                                }
                            }
                        }
                        let mut bytes = serde_json::to_vec_pretty(&Value::Object(current))
                            .map_err(|_| FileError::rejected("invalid", "cannot encode"))?;
                        bytes.push(b'\n');
                        Ok(Some(Bytes::new(bytes)))
                    })
                },
            )
            .await
        {
            Ok(_) | Err(FileError::Unsynced { .. }) => {}
            Err(error) => return Err(file_error(error)),
        }
        self.publish(doc);
        Ok(())
    }
    fn publish(&self, doc: &Doc) {
        if let Some(signed_in) = signed_in(doc) {
            self.account.send_replace(Some(signed_in));
        }
    }
    async fn normalize(&mut self, doc: &mut Doc) -> Result<()> {
        let Parsed { tokens, state } = parse(doc, true)?;
        let Some(Tokens(mut tokens)) = tokens else {
            return Ok(());
        };
        let before = digest(&Value::Object(tokens.clone()))?;
        tokens.remove("clientSecret");
        let legacy =
            |value: &str| value == "https://dimcode.cn" || value.starts_with("https://dimcode.cn/");
        if state.is_none()
            && tokens.get("issuer").and_then(Value::as_str) == Some("https://dimcode.cn")
            && tokens
                .get("relayBaseUrl")
                .and_then(Value::as_str)
                .is_some_and(legacy)
        {
            for key in [
                "issuer",
                "authorizationEndpoint",
                "tokenEndpoint",
                "deviceAuthorizationEndpoint",
                "deviceTokenEndpoint",
                "relayBaseUrl",
            ] {
                if let Some(Value::String(value)) = tokens.get_mut(key)
                    && legacy(value)
                {
                    *value = format!(
                        "https://dimagent.cn{}",
                        &value["https://dimcode.cn".len()..]
                    );
                }
            }
        }
        let tokens = Value::Object(tokens);
        let after = digest(&tokens)?;
        if after == before {
            return Ok(());
        }
        if let Some(state) = state.filter(|s| s.identity.is_some()) {
            let fields = doc[STATE].as_object_mut().expect("validated account state");
            fields.insert("credentialRevision".into(), next(state.revision)?.into());
            fields.insert("tokenDigest".into(), after.into());
        }
        doc.insert(TOKENS.into(), tokens);
        self.write(doc).await
    }
    async fn reset(&mut self, doc: &mut Doc) -> Result<()> {
        if let Some(state) = doc.get(STATE)
            && state
                .as_object()
                .ok_or(ManagedError::UnsupportedSchema)?
                .get("schemaVersion")
                != Some(&json!(1))
        {
            return Err(ManagedError::UnsupportedSchema);
        }
        let backup = format!("{}.dim-reset-backup", self.path);
        let original = self
            .files
            .read(ReadRequest {
                path: self.path.clone(),
                offset: None,
                length: None,
            })
            .await
            .map_err(file_error)?
            .data
            .ok_or(ManagedError::StorageError)?
            .decode()
            .map_err(file_error)?;
        let original = Arc::new(std::sync::Mutex::new(Some(original)));
        let caller = Ctx::root().map_err(|_| ManagedError::StorageError)?;
        let created = self
            .files
            .update(
                &caller,
                UpdateRequest {
                    path: backup.clone(),
                },
                move |current| {
                    let original = original.clone();
                    Box::pin(async move {
                        if current.is_some() {
                            return Err(FileError::rejected(
                                "exists",
                                "the reset backup already exists",
                            ));
                        }
                        Ok(original.lock().unwrap().take().map(Bytes::new))
                    })
                },
            )
            .await;
        match created {
            Ok(_) | Err(FileError::Unsynced { .. }) => {}
            Err(FileError::Rejected { reason, .. }) if reason == "exists" => {
                return Err(ManagedError::AccountResetBlocked);
            }
            Err(error) => return Err(file_error(error)),
        }
        doc.remove(TOKENS);
        doc.insert(STATE.into(), signed_out(None, false)?);
        self.write(doc).await
    }
}

pub(super) struct Store {
    files: Arc<FileStorage>,
    root: usize,
    client: Client,
    stopping: CancellationToken,
    account: watch::Sender<Option<bool>>,
    queue: Arc<tokio::sync::Mutex<()>>,
}
impl Store {
    pub fn new(files: Arc<FileStorage>, _ctx: Ctx, root: usize, client: Client) -> Self {
        Self {
            files,
            root,
            client,
            stopping: CancellationToken::new(),
            account: watch::Sender::new(None),
            queue: Arc::new(tokio::sync::Mutex::new(())),
        }
    }
    pub fn account(&self) -> watch::Receiver<Option<bool>> {
        self.account.subscribe()
    }
    pub async fn observe_account(&self, cancel: Option<&CancellationToken>) -> Result<()> {
        if let Some(current) = self.observed_current().await
            && *self.account.borrow() == Some(current)
        {
            return Ok(());
        }
        let mut file = self.open(cancel).await?;
        let (doc, _) = file.read().await?;
        if cancel.is_some_and(CancellationToken::is_cancelled) {
            return Err(ManagedError::ServiceReloading);
        }
        file.publish(&doc);
        Ok(())
    }
    pub fn quiesce(&self) {
        self.stopping.cancel();
    }
    async fn path(&self, name: &str) -> Result<String> {
        let base = self
            .files
            .root_path(RootRef { root: self.root })
            .await
            .map_err(file_error)?
            .path;
        Ok(std::path::PathBuf::from(base)
            .join(name)
            .to_string_lossy()
            .into_owned())
    }
    async fn open(&self, cancel: Option<&CancellationToken>) -> Result<AuthFile> {
        let path = self.path(AUTH_FILE).await?;
        let cancel = cancel.cloned().unwrap_or_default();
        if self.stopping.is_cancelled() || cancel.is_cancelled() {
            return Err(ManagedError::ServiceReloading);
        }
        let queue = tokio::select! {
            _ = self.stopping.cancelled() => return Err(ManagedError::ServiceReloading),
            _ = cancel.cancelled() => return Err(ManagedError::ServiceReloading),
            queue = self.queue.clone().lock_owned() => queue,
        };
        Ok(AuthFile {
            files: self.files.clone(),
            path,
            account: self.account.clone(),
            _queue: queue,
        })
    }

    async fn observed_current(&self) -> Option<bool> {
        let path = self.path(AUTH_FILE).await.ok()?;
        let reply = self
            .files
            .read(ReadRequest {
                path,
                offset: None,
                length: None,
            })
            .await
            .ok()?;
        let Some(data) = reply.data else {
            return Some(false);
        };
        let bytes = data.decode().ok()?;
        let doc = document(&bytes).ok()?;
        signed_in(&doc)
    }

    async fn read_current(&self) -> Option<Doc> {
        let path = self.path(AUTH_FILE).await.ok()?;
        let reply = self
            .files
            .read(ReadRequest {
                path,
                offset: None,
                length: None,
            })
            .await
            .ok()?;
        let bytes = reply.data?.decode().ok()?;
        document(&bytes).ok()
    }

    pub(super) async fn current_status(&self) -> Option<Result<AccountSnapshot>> {
        let doc = self.read_current().await?;
        let Ok(Parsed { tokens, state }) = parse(&doc, true) else {
            return None;
        };
        state.as_ref()?;
        if tokens.is_some_and(|tokens| tokens.0.contains_key("clientSecret")) {
            return None;
        }
        Some(snapshot(&doc))
    }

    pub(super) async fn current(&self, rejected: Option<&GrantRef>) -> Result<Option<Grant>> {
        let Some(doc) = self.read_current().await else {
            return Ok(None);
        };
        let Ok(Parsed {
            tokens: Some(tokens),
            state: Some(state),
        }) = parse(&doc, true)
        else {
            return Ok(None);
        };
        if tokens.0.contains_key("clientSecret") {
            return Ok(None);
        }
        let fresh = safe_integer(tokens.0.get("expires")).unwrap_or(0) > now() + FRESH_MS;
        let reuse = match rejected {
            Some(rejected) => !same_grant(&state, rejected),
            None => fresh,
        };
        if !reuse {
            return Ok(None);
        }
        Ok(Some(Grant {
            tokens,
            account: snapshot(&doc)?,
            revision: state.revision,
        }))
    }

    pub async fn status(&self) -> Result<AccountSnapshot> {
        if let Some(status) = self.current_status().await {
            let status = status?;
            if *self.account.borrow() == Some(status.account.is_some()) {
                return Ok(status);
            }
        }
        let mut file = self.open(None).await?;
        self.status_in(&mut file).await
    }

    pub(super) async fn read_status(&self) -> Result<AccountSnapshot> {
        if let Some(status) = self.current_status().await {
            return status;
        }
        let mut file = self.open(None).await?;
        self.status_in(&mut file).await
    }

    async fn status_in(&self, file: &mut AuthFile) -> Result<AccountSnapshot> {
        let (mut doc, _) = file.read().await?;
        file.normalize(&mut doc).await?;
        if !doc.contains_key(STATE) && !doc.contains_key(TOKENS) {
            doc.insert(STATE.into(), signed_out(None, false)?);
            file.write(&doc).await?;
        }
        let status = snapshot(&doc)?;
        file.publish(&doc);
        Ok(status)
    }

    pub async fn login_revision(&self) -> Result<Revision> {
        let mut file = self.open(None).await?;
        let (mut doc, raw) = file.read().await?;
        if raw.is_none() {
            doc.insert(STATE.into(), signed_out(None, false)?);
            file.write(&doc).await?;
        }
        match revision(&doc) {
            Err(error) if recoverable(error) && raw.is_some() => {
                file.reset(&mut doc).await?;
                revision(&doc)
            }
            result => result,
        }
    }

    pub async fn commit(
        &self,
        expected: &Revision,
        tokens: &Tokens,
        identity: &Identity,
        cancel: &CancellationToken,
    ) -> Result<AccountSnapshot> {
        let mut tokens = validate_tokens(&Value::Object(tokens.0.clone()))?;
        if tokens.str("issuer") != identity.issuer || identity.subject.trim().is_empty() {
            return Err(ManagedError::IdentityRejected);
        }
        tokens.0.remove("clientSecret");
        let mut file = self.open(Some(cancel)).await?;
        let (mut doc, _) = file.read().await?;
        let current = revision(&doc)?;
        if cancel.is_cancelled() {
            return Err(ManagedError::ServiceReloading);
        }
        if *expected != current {
            return Err(ManagedError::AccountChanged);
        }
        let old = doc.get(STATE).and_then(Value::as_object);
        let field = |key: &str| safe_integer(old.and_then(|o| o.get(key))).unwrap_or(0);
        let epoch = old
            .and_then(|o| o.get("credentialEpoch"))
            .and_then(Value::as_str)
            .map_or_else(|| Uuid::new_v4().to_string(), str::to_owned);
        let state = authenticated(
            epoch,
            next(field("generation"))?,
            next(field("credentialRevision"))?,
            identity,
            &tokens,
        )?;
        doc.insert(TOKENS.into(), Value::Object(tokens.0));
        doc.insert(STATE.into(), state);
        file.write(&doc).await?;
        snapshot(&doc)
    }

    pub async fn device_id(&self) -> Result<String> {
        let path = self.path(DEVICE_FILE).await?;
        let id = format!("dim_{}", Uuid::new_v4());
        let answer = Arc::new(std::sync::Mutex::new(String::new()));
        let slot = answer.clone();
        let generated = id.clone();
        self.files
            .update(
                &Ctx::root().unwrap(),
                UpdateRequest { path },
                move |current| {
                    let id = generated.clone();
                    let slot = slot.clone();
                    Box::pin(async move {
                        let current = current
                            .map(|data| data.decode())
                            .transpose()
                            .map_err(|error| FileError::rejected("invalid", error.to_string()))?
                            .map(|bytes| String::from_utf8(unwrap_record(&bytes).unwrap_or(bytes)))
                            .transpose()
                            .map_err(|_| FileError::rejected("invalid", "invalid device id"))?;
                        if let Some(current) = current.filter(|current| !current.trim().is_empty())
                        {
                            *slot.lock().unwrap() = current.trim().to_owned();
                            return Ok(None);
                        }
                        *slot.lock().unwrap() = id.clone();
                        Ok(Some(Bytes::new(format!("{id}\n"))))
                    })
                },
            )
            .await
            .map_err(file_error)?;
        let answer = answer.lock().unwrap().clone();
        Ok(answer)
    }

    pub async fn resolve(&self, rejected: Option<&GrantRef>) -> Result<Grant> {
        self.resolve_in(rejected, true, |_, _| Ok(())).await
    }

    pub(super) async fn renew(&self) -> Result<Grant> {
        self.resolve_in(None, false, |_, _| Ok(())).await
    }

    pub(super) async fn resolve_checked(
        &self,
        rejected: Option<&GrantRef>,
        check: impl Fn(&AccountSnapshot, &Tokens) -> Result<()>,
    ) -> Result<Grant> {
        self.resolve_in(rejected, false, check).await
    }

    async fn resolve_in(
        &self,
        rejected: Option<&GrantRef>,
        normalize: bool,
        check: impl Fn(&AccountSnapshot, &Tokens) -> Result<()>,
    ) -> Result<Grant> {
        if let Some(grant) = self.current(rejected).await? {
            check(&grant.account, &grant.tokens)?;
            return Ok(grant);
        }
        let mut file = self.open(None).await?;
        let (mut doc, _) = file.read().await?;
        if normalize {
            file.normalize(&mut doc).await?;
        }
        let Parsed { tokens, state } = parse(&doc, true)?;
        if tokens.is_none() && state.is_none() {
            return Err(ManagedError::TokenMissing);
        }
        let current = snapshot(&doc)?;
        let (Some(tokens), Some(state)) = (tokens, state) else {
            return Err(ManagedError::TokenMissing);
        };
        check(&current, &tokens)?;
        let fresh = safe_integer(tokens.0.get("expires")).unwrap_or(0) > now() + FRESH_MS;
        let reuse = match rejected {
            Some(rejected) => !same_grant(&state, rejected),
            None => fresh,
        };
        if reuse {
            return Ok(Grant {
                tokens,
                account: current,
                revision: state.revision,
            });
        }
        let rotated = match http::refresh(&self.client, &tokens).await {
            Ok(rotated) => rotated,
            Err(ManagedError::RefreshRejected) => {
                doc.remove(TOKENS);
                doc.insert(STATE.into(), signed_out(Some(&state), true)?);
                file.write(&doc).await?;
                return Err(ManagedError::RefreshRejected);
            }
            Err(error) => return Err(error),
        };
        let mut rotated = validate_tokens(&Value::Object(rotated.0))?;
        rotated.0.remove("clientSecret");
        if state
            .identity
            .as_ref()
            .is_none_or(|identity| identity.issuer != rotated.str("issuer"))
        {
            return Err(ManagedError::InvalidResponse);
        }
        let revision = next(state.revision)?;
        let fields = doc[STATE].as_object_mut().expect("validated account state");
        fields.insert("credentialRevision".into(), revision.into());
        fields.insert(
            "tokenDigest".into(),
            digest(&Value::Object(rotated.0.clone()))?.into(),
        );
        doc.insert(TOKENS.into(), Value::Object(rotated.0.clone()));
        file.write(&doc).await?;
        Ok(Grant {
            tokens: rotated,
            account: snapshot(&doc)?,
            revision,
        })
    }

    pub async fn finish(&self, rejected: &GrantRef) -> Result<()> {
        let mut file = self.open(None).await?;
        let (mut doc, _) = file.read().await?;
        let Parsed { tokens, state } = parse(&doc, true)?;
        if let (Some(_), Some(state)) = (tokens, state)
            && same_grant(&state, rejected)
        {
            doc.remove(TOKENS);
            doc.insert(STATE.into(), signed_out(Some(&state), true)?);
            file.write(&doc).await?;
        }
        Ok(())
    }

    pub async fn logout(&self) -> Result<(AccountSnapshot, Option<Tokens>)> {
        let mut file = self.open(None).await?;
        let (mut doc, raw) = file.read().await?;
        let Parsed { tokens, state } = match parse(&doc, true) {
            Ok(parsed) => parsed,
            Err(error) if recoverable(error) && raw.is_some() => {
                file.reset(&mut doc).await?;
                return Ok((snapshot(&doc)?, None));
            }
            Err(error) => return Err(error),
        };
        doc.remove(TOKENS);
        doc.insert(STATE.into(), signed_out(state.as_ref(), true)?);
        file.write(&doc).await?;
        Ok((snapshot(&doc)?, tokens))
    }

    pub async fn recover(&self) -> Result<AccountSnapshot> {
        let (tokens, raw) = {
            let mut file = self.open(None).await?;
            let (mut doc, _) = file.read().await?;
            let mut legacy = false;
            match parse(&doc, true) {
                Ok(_) if doc.contains_key(STATE) => return snapshot(&doc),
                Ok(_) => legacy = true,
                Err(ManagedError::AccountRecoveryRequired) => {}
                Err(error) => return Err(error),
            }
            if legacy {
                file.normalize(&mut doc).await?;
            }
            let Parsed { tokens, state } = parse(&doc, false)?;
            let Some(mut tokens) = tokens else {
                doc.insert(STATE.into(), signed_out(None, false)?);
                file.write(&doc).await?;
                return snapshot(&doc);
            };
            if safe_integer(tokens.0.get("expires")).unwrap_or(0) <= now() + FRESH_MS {
                tokens = match http::refresh(&self.client, &tokens).await {
                    Ok(rotated) => rotated,
                    Err(ManagedError::RefreshRejected) => {
                        doc.remove(TOKENS);
                        doc.insert(STATE.into(), signed_out(state.as_ref(), true)?);
                        file.write(&doc).await?;
                        return Err(ManagedError::RefreshRejected);
                    }
                    Err(error) => return Err(error),
                };
                doc.insert(TOKENS.into(), Value::Object(tokens.0.clone()));
                doc.remove(STATE);
                file.write(&doc).await?;
            }
            (tokens, file.read().await?.1)
        };
        let identity = http::userinfo(&self.client, &tokens, None).await?;
        let mut file = self.open(None).await?;
        let (mut doc, current) = file.read().await?;
        if current != raw {
            return Err(ManagedError::AccountChanged);
        }
        let mut tokens = tokens;
        tokens.0.remove("clientSecret");
        let state = authenticated(Uuid::new_v4().to_string(), 1, 1, &identity, &tokens)?;
        doc.insert(TOKENS.into(), Value::Object(tokens.0));
        doc.insert(STATE.into(), state);
        file.write(&doc).await?;
        snapshot(&doc)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use dim_agent_capabilities::file_storage::FileStoragePlugin;
    use rutis::Ctx;
    use rutis::host::CtxHost;
    use std::path::Path;

    async fn storage(home: &Path) -> (Ctx, Arc<FileStorage>) {
        let root = Ctx::root().unwrap();
        let view = root.plugin(FileStoragePlugin::new(vec![home.to_path_buf()]));
        view.running(Duration::from_secs(10)).await.unwrap();
        let files = root.get::<FileStorage>().unwrap();
        (root, files)
    }

    fn signed_in_document() -> Value {
        let identity = Identity {
            issuer: "https://accounts.example".into(),
            subject: "subject".into(),
            uid: None,
            email: None,
            name: None,
        };
        let tokens = validate_tokens(&json!({
            "type": "oauth",
            "access": "access",
            "refresh": "refresh",
            "clientId": "client",
            "issuer": identity.issuer,
            "tokenEndpoint": "https://accounts.example/token",
            "relayBaseUrl": "https://relay.example",
            "expires": now() + 3_600_000,
        }))
        .unwrap();
        let state = authenticated(Uuid::new_v4().to_string(), 1, 1, &identity, &tokens).unwrap();
        json!({"nextApiOauth": Value::Object(tokens.0), "dimAccountState": state})
    }

    #[tokio::test]
    async fn a_status_read_publishes_an_uninitialized_account_watch() {
        let home = std::env::temp_dir().join(format!("do-{}", Uuid::new_v4()));
        std::fs::create_dir_all(&home).unwrap();
        let home = home.canonicalize().unwrap();
        std::fs::write(
            home.join("auth.json"),
            serde_json::to_vec_pretty(&signed_in_document()).unwrap(),
        )
        .unwrap();
        let (root, files) = storage(&home).await;
        let store = Store::new(files, root.clone(), 0, Client::new());
        assert_eq!(*store.account.borrow(), None);
        assert!(store.status().await.unwrap().account.is_some());
        assert_eq!(
            *store.account.borrow(),
            Some(true),
            "the status read must publish the account it read"
        );
        root.shutdown().await.unwrap();
        std::fs::remove_dir_all(home).unwrap();
    }

    #[test]
    fn a_digest_mismatch_is_not_published_as_signed_in() {
        let mut doc = signed_in_document();
        assert_eq!(signed_in(doc.as_object().unwrap()), Some(true));
        doc["dimAccountState"]["tokenDigest"] = json!("0".repeat(64));
        assert_eq!(
            signed_in(doc.as_object().unwrap()),
            None,
            "a record whose digest does not match its grant was published signed in"
        );
    }
}
