use crate::{
    error::EventHubError,
    model::{Origin, Target, source_of},
    state::InstanceState,
};
use dim_agent_types::InputMode;
use dim_app_server::plugin_files::{PluginFileError, PluginFiles, WithLock, WithLockChange};
use rutis::Ctx;
use rutis::host::CtxHost;
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, HashSet},
    sync::Arc,
};

pub const SUBSCRIPTIONS_FILE: &str = "eventhub/subscriptions.json";
const FORMAT_VERSION: u32 = 1;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LastFailure {
    pub code: String,
    pub at: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Subscription {
    pub id: String,
    pub types: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none", rename = "match")]
    pub matches: Option<BTreeMap<String, String>>,
    pub target: Target,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mode: Option<InputMode>,
    pub origin: Origin,
    pub created_at: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_failure: Option<LastFailure>,
}

impl Subscription {
    pub(crate) fn effective_mode(&self, declared: InputMode) -> InputMode {
        self.mode.unwrap_or(declared)
    }

    pub(crate) fn selects(
        &self,
        source: &str,
        event_type: &str,
        attributes: &BTreeMap<String, String>,
    ) -> bool {
        let type_matches = self
            .types
            .iter()
            .any(|pattern| crate::model::pattern_matches(pattern, source, event_type));
        type_matches
            && self.matches.as_ref().is_none_or(|matchers| {
                matchers
                    .iter()
                    .all(|(name, value)| attributes.get(name) == Some(value))
            })
    }

    pub(crate) fn names_source(&self, source: &str) -> bool {
        self.types
            .iter()
            .filter_map(|pattern| source_of(pattern))
            .any(|named| named == source)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct GuideRecord {
    pub target: Target,
    pub source: String,
    pub digest: String,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Document {
    pub(crate) subscriptions: Vec<Subscription>,
    pub(crate) guides: Vec<GuideRecord>,
}

impl Document {
    pub(crate) fn guide(&self, target: &Target, source: &str) -> Option<&GuideRecord> {
        self.guides
            .iter()
            .find(|record| record.target == *target && record.source == source)
    }

    pub(crate) fn set_guide(&mut self, target: &Target, source: &str, digest: &str) -> bool {
        match self
            .guides
            .iter_mut()
            .find(|record| record.target == *target && record.source == source)
        {
            Some(record) => {
                if record.digest == digest {
                    return false;
                }
                record.digest = digest.to_owned();
                true
            }
            None => {
                self.guides.push(GuideRecord {
                    target: target.clone(),
                    source: source.to_owned(),
                    digest: digest.to_owned(),
                });
                true
            }
        }
    }

    pub(crate) fn names_source(&self, target: &Target, source: &str) -> bool {
        self.subscriptions
            .iter()
            .any(|subscription| subscription.target == *target && subscription.names_source(source))
    }

    fn prune_guides(&mut self) -> bool {
        let before = self.guides.len();
        let subscriptions = &self.subscriptions;
        self.guides.retain(|record| {
            subscriptions.iter().any(|subscription| {
                subscription.target == record.target && subscription.names_source(&record.source)
            })
        });
        self.guides.len() != before
    }
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct SubscriptionFile {
    version: u32,
    subscriptions: Vec<Subscription>,
    #[serde(default)]
    guides: Vec<GuideRecord>,
}

fn decode(text: Option<&str>) -> Result<Document, String> {
    let Some(text) = text else {
        return Ok(Document::default());
    };
    let file: SubscriptionFile =
        serde_json::from_str(text).map_err(|error| format!("subscriptions.json: {error}"))?;
    if file.version != FORMAT_VERSION {
        return Err(format!(
            "subscriptions.json has unknown version {}",
            file.version
        ));
    }
    let mut seen = HashSet::new();
    for subscription in &file.subscriptions {
        if subscription.id.is_empty() || !seen.insert(subscription.id.as_str()) {
            return Err(format!(
                "subscriptions.json repeats or lacks an id: {}",
                subscription.id
            ));
        }
        if subscription.target.session_id.is_empty() || subscription.target.branch_id.is_empty() {
            return Err(format!(
                "subscription {} has a target without a Session",
                subscription.id
            ));
        }
    }
    let mut recorded = HashSet::new();
    for record in &file.guides {
        if record.source.is_empty() || record.digest.is_empty() {
            return Err("subscriptions.json has a guide record without a source".into());
        }
        if record.target.session_id.is_empty() || record.target.branch_id.is_empty() {
            return Err(format!(
                "guide record of {} has a target without a Session",
                record.source
            ));
        }
        if !recorded.insert((
            &record.target.session_id,
            &record.target.branch_id,
            &record.source,
        )) {
            return Err(format!(
                "subscriptions.json has two guide records for {}/{} of {}",
                record.target.session_id, record.target.branch_id, record.source
            ));
        }
    }
    Ok(Document {
        subscriptions: file.subscriptions,
        guides: file.guides,
    })
}

fn encode(document: &Document) -> String {
    serde_json::to_string(&SubscriptionFile {
        version: FORMAT_VERSION,
        subscriptions: document.subscriptions.clone(),
        guides: document.guides.clone(),
    })
    .expect("subscription records contain only serializable fields")
}

pub(crate) struct Store {
    files: Arc<PluginFiles>,
    state: Arc<InstanceState>,
}

impl Store {
    pub(crate) fn new(files: Arc<PluginFiles>, state: Arc<InstanceState>) -> Self {
        Self { files, state }
    }

    pub(crate) async fn reload(&self) -> Result<(), String> {
        let _guard = self.state.change_lock().await;
        let caller = Ctx::root().map_err(|_| "event hub has no runtime")?;
        let value = self
            .files
            .with_lock(
                &caller,
                WithLock {
                    name: SUBSCRIPTIONS_FILE.into(),
                },
                move |current| {
                    Box::pin(async move {
                        match decode(current.as_deref()) {
                            Ok(document) => Ok(Some(WithLockChange {
                                text: None,
                                value: serde_json::to_value(document)
                                    .map_err(|error| PluginFileError::Io(error.to_string()))?,
                            })),
                            Err(error) => Err(PluginFileError::Rejected {
                                reason: String::new(),
                                message: error,
                            }),
                        }
                    })
                },
            )
            .await
            .map_err(|error| error.to_string())?;
        let document: Document =
            serde_json::from_value(value).map_err(|error| error.to_string())?;
        self.state.replace_subscriptions(document);
        Ok(())
    }

    pub(crate) fn read(&self) -> Vec<Subscription> {
        self.state.subscriptions().subscriptions
    }

    pub(crate) fn document(&self) -> Document {
        self.state.subscriptions()
    }

    pub(crate) async fn change<R>(
        &self,
        change: impl FnOnce(&mut Document) -> Result<(bool, R), EventHubError> + Send + 'static,
    ) -> Result<R, EventHubError>
    where
        R: Send + Serialize + serde::de::DeserializeOwned + 'static,
    {
        let _guard = self.state.change_lock().await;
        let caller = Ctx::root().map_err(|_| EventHubError::storage("event hub has no runtime"))?;
        let change = std::sync::Arc::new(std::sync::Mutex::new(Some(change)));
        let outcome = self
            .files
            .with_lock(
                &caller,
                WithLock {
                    name: SUBSCRIPTIONS_FILE.into(),
                },
                move |current| {
                    let change = change
                        .lock()
                        .unwrap()
                        .take()
                        .expect("one subscription change");
                    Box::pin(async move {
                        let mut document = match decode(current.as_deref()) {
                            Ok(document) => document,
                            Err(error) => {
                                return Err(PluginFileError::Rejected {
                                    reason: String::new(),
                                    message: error,
                                });
                            }
                        };
                        let (text, value) = match change(&mut document) {
                            Ok((true, value)) => {
                                document.prune_guides();
                                (Some(encode(&document)), value)
                            }
                            Ok((false, value)) => (None, value),
                            Err(error) => {
                                return Err(PluginFileError::Rejected {
                                    reason: error.code().into(),
                                    message: error.message().to_owned(),
                                });
                            }
                        };
                        Ok(Some(WithLockChange {
                            text,
                            value: serde_json::to_value((document, value))
                                .map_err(|error| PluginFileError::Io(error.to_string()))?,
                        }))
                    })
                },
            )
            .await
            .map_err(storage_error)?;
        let (document, value): (Document, R) = serde_json::from_value(outcome)
            .map_err(|error| EventHubError::storage(error.to_string()))?;
        self.state.replace_subscriptions(document);
        Ok(value)
    }
}

fn storage_error(error: PluginFileError) -> EventHubError {
    match error {
        PluginFileError::Rejected { reason, message } => {
            EventHubError::from_stored(&reason, message)
        }
        error => EventHubError::storage(error.to_string()),
    }
}
