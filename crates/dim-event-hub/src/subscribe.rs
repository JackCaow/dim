use crate::{
    error::{EventHubError, TRANSPORT},
    hub::Shared,
    model::{SubscribeReply, SubscribeRequest, Target, source_of, validate_subscribe},
    store::Subscription,
    text::{digest, stamp},
};
use dim_agent_types::{InputBlock, InputMessageData, InputMode, markup::escaped};
use dim_app_server::{Sessions, SessionsErrorKind};
use jiff::Timestamp;
use std::collections::{BTreeMap, BTreeSet};

const PER_SESSION_LIMIT: usize = 32;
const TOTAL_LIMIT: usize = 1024;

pub(crate) async fn subscribe(
    shared: &Shared,
    request: SubscribeRequest,
) -> Result<SubscribeReply, EventHubError> {
    let crate::model::CheckedSubscribe { types, matches } = validate_subscribe(&request)?;
    for pattern in &types {
        match source_of(pattern) {
            Some(source) if pattern.ends_with(".*") => {
                if !shared.state.catalog().declares_source(source) {
                    return Err(EventHubError::unknown_type(format!(
                        "no declaration holds source {source}"
                    )));
                }
            }
            Some(_) => {
                if !shared.state.catalog().declares_type(pattern) {
                    return Err(EventHubError::unknown_type(format!(
                        "no declaration holds type {pattern}"
                    )));
                }
            }
            None => {
                return Err(EventHubError::invalid_params(format!(
                    "type {pattern} is not a type or <source>.*"
                )));
            }
        }
    }
    let session_id = request.target.session_id.clone();
    let target = Target {
        session_id: session_id.clone(),
        branch_id: match &request.target.branch_id {
            Some(branch_id) => branch_id.clone(),
            None => {
                let permit = shared.state.delivery_permit().await;
                let branch = shared.default_branch(&session_id).await;
                drop(permit);
                branch?
            }
        },
    };
    let _session = shared.state.session_lock(&session_id).await;
    check_limits(shared, &target)?;
    let subscription = Subscription {
        id: format!("sub_{}", uuid::Uuid::new_v4()),
        types,
        matches,
        target: target.clone(),
        mode: request.mode,
        origin: request.origin,
        created_at: stamp(Timestamp::now()),
        last_failure: None,
    };
    let sources = named_sources(&subscription);
    let mut guides = Vec::new();
    for source in &sources {
        let (guide, digest) = source_guide(shared, source)?;
        guides.push((source.clone(), guide, digest));
    }
    let mut written = BTreeMap::new();
    for (source, guide, digest) in guides {
        let source = &source;
        match write_guide(shared, &target, &subscription.id, source, &guide).await {
            Ok(()) => {
                written.insert(source.clone(), digest);
            }
            Err(error) if error.code() == "publication_unknown" => {
                written.insert(source.clone(), digest);
            }
            Err(error) => {
                let mut retiring: Vec<&String> = written.keys().collect();
                if error.code() == TRANSPORT {
                    retiring.push(source);
                }
                retire_unguarded(shared, &target, &subscription.id, retiring.into_iter()).await;
                return Err(error);
            }
        }
    }
    let created = subscription.clone();
    let records: Vec<(String, String)> = written
        .iter()
        .map(|(source, digest)| (source.clone(), digest.clone()))
        .collect();
    let outcome = shared
        .store
        .change(move |document| {
            check_limits_in(&document.subscriptions, &created.target)?;
            for (source, digest) in &records {
                document.set_guide(&created.target, source, digest);
            }
            document.subscriptions.push(created);
            Ok((true, ()))
        })
        .await;
    match outcome {
        Ok(()) => Ok(SubscribeReply {
            subscription_id: subscription.id,
        }),
        Err(error) => {
            retire_unguarded(shared, &target, &subscription.id, written.keys()).await;
            Err(error)
        }
    }
}

pub(crate) async fn unsubscribe(
    shared: &Shared,
    session_id: &str,
    subscription_id: &str,
) -> Result<(), EventHubError> {
    let Some(target) = shared
        .store
        .read()
        .into_iter()
        .find(|subscription| {
            subscription.id == subscription_id && subscription.target.session_id == session_id
        })
        .map(|subscription| subscription.target)
    else {
        return Err(subscription_unknown(subscription_id));
    };
    let _session = shared.state.session_lock(&target.session_id).await;
    let id = subscription_id.to_owned();
    let owner_session = session_id.to_owned();
    let removed = shared
        .store
        .change(move |document| {
            let Some(index) = document.subscriptions.iter().position(|subscription| {
                subscription.id == id && subscription.target.session_id == owner_session
            }) else {
                return Err(subscription_unknown(&id));
            };
            Ok((true, document.subscriptions.remove(index)))
        })
        .await?;
    for source in named_sources(&removed) {
        if !still_named(shared, &removed.target, &source) {
            retire_guide(shared, &removed.target, &removed.id, &source).await;
        }
    }
    Ok(())
}

pub(crate) fn subscription_unknown(id: &str) -> EventHubError {
    EventHubError::subscription_unknown(format!("no subscription {id}"))
}

fn named_sources(subscription: &Subscription) -> BTreeSet<String> {
    subscription
        .types
        .iter()
        .filter_map(|pattern| source_of(pattern).map(str::to_owned))
        .collect()
}

fn still_named(shared: &Shared, target: &Target, source: &str) -> bool {
    shared.store.document().names_source(target, source)
}

fn check_limits(shared: &Shared, target: &Target) -> Result<(), EventHubError> {
    check_limits_in(&shared.store.read(), target)
}

fn check_limits_in(subscriptions: &[Subscription], target: &Target) -> Result<(), EventHubError> {
    let per_session = subscriptions
        .iter()
        .filter(|subscription| subscription.target.session_id == target.session_id)
        .count();
    if per_session >= PER_SESSION_LIMIT {
        return Err(EventHubError::limit_reached(format!(
            "Session {} has {PER_SESSION_LIMIT} subscriptions",
            target.session_id
        )));
    }
    if subscriptions.len() >= TOTAL_LIMIT {
        return Err(EventHubError::limit_reached(format!(
            "the host has {TOTAL_LIMIT} subscriptions"
        )));
    }
    Ok(())
}

fn source_guide(shared: &Shared, source: &str) -> Result<(String, String), EventHubError> {
    let guide = shared
        .state
        .catalog()
        .source(source)
        .map(|declaration| declaration.guide)
        .ok_or_else(|| {
            EventHubError::unknown_type(format!("no declaration holds source {source}"))
        })?;
    let digest = digest(&guide);
    Ok((guide, digest))
}

async fn write_guide(
    shared: &Shared,
    target: &Target,
    subscription_id: &str,
    source: &str,
    guide: &str,
) -> Result<(), EventHubError> {
    write_live_guide(
        shared.sessions.as_ref(),
        target,
        guide_submission(subscription_id, source),
        source,
        guide,
    )
    .await
}

pub(crate) async fn write_live_guide(
    service: &Sessions,
    target: &Target,
    submission_id: String,
    source: &str,
    guide: &str,
) -> Result<(), EventHubError> {
    let write = InputMessageData {
        submission_id: Some(submission_id),
        mode: Some(InputMode::Append),
        blocks: vec![InputBlock::Raw {
            text: guide_block(source, Some(guide)),
            key: Some(guide_key(source)),
            retire: false,
        }],
        ..Default::default()
    };
    match crate::publish::write_published(service, &target.session_id, &target.branch_id, write)
        .await
    {
        Ok(_) => Ok(()),
        Err(error) => {
            let kind = error.kind();
            let message = if kind == SessionsErrorKind::Transport {
                format!("the guide input was not delivered: {error}")
            } else {
                format!("the guide input was refused: {error}")
            };
            Err(EventHubError::from_sessions_kind(kind, message))
        }
    }
}

async fn retire_guide(shared: &Shared, target: &Target, subscription_id: &str, source: &str) {
    let write = InputMessageData {
        submission_id: Some(retire_submission(subscription_id, source)),
        mode: Some(InputMode::Append),
        blocks: vec![InputBlock::Raw {
            text: guide_block(source, None),
            key: Some(guide_key(source)),
            retire: true,
        }],
        ..Default::default()
    };
    let _ = crate::publish::write_published(
        shared.sessions.as_ref(),
        &target.session_id,
        &target.branch_id,
        write,
    )
    .await;
}

async fn retire_unguarded<'a>(
    shared: &Shared,
    target: &Target,
    subscription_id: &str,
    sources: impl Iterator<Item = &'a String>,
) {
    for source in sources {
        if !still_named(shared, target, source) {
            retire_guide(shared, target, subscription_id, source).await;
        }
    }
}

pub(crate) fn guide_block(source: &str, guide: Option<&str>) -> String {
    format!(
        "<dim-event-guide source=\"{}\">{}</dim-event-guide>",
        escaped(source),
        escaped(guide.unwrap_or(""))
    )
}

pub(crate) fn guide_key(source: &str) -> String {
    format!("eventhub:guide:{source}")
}

fn guide_submission(subscription_id: &str, source: &str) -> String {
    format!("eventhub-guide:{subscription_id}:{source}")
}

fn retire_submission(subscription_id: &str, source: &str) -> String {
    format!("eventhub-guide-retire:{subscription_id}:{source}")
}

pub(crate) fn refresh_submission(source: &str) -> String {
    format!("eventhub-guide-refresh:{source}:{}", uuid::Uuid::new_v4())
}
