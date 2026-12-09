use crate::support;

use dim_agent_types::InputMode;
use dim_event_hub::{
    DeclareRequest, EventHub, PublishRequest, SubscribeRequest, SubscribeTarget, ToTarget,
    TypeDeclaration,
};
use serde_json::{Value, json};
use std::{path::Path, sync::Arc, time::Duration};
use support::fixture::{Fixture, directory};
use support::wait_for;

fn im_declaration() -> DeclareRequest {
    DeclareRequest {
        source: "im".into(),
        guide: "The IM guide.".into(),
        types: vec![TypeDeclaration {
            r#type: "im.message".into(),
            description: "An instant message".into(),
            mode: InputMode::Queue,
        }],
    }
}

fn event(id: &str) -> PublishRequest {
    PublishRequest {
        source: "im".into(),
        r#type: "im.message".into(),
        id: Some(id.into()),
        title: Some("Event".into()),
        body: "body".into(),
        attributes: Default::default(),
        to: Vec::new(),
    }
}

fn event_to(id: &str, sessions: &[&str]) -> PublishRequest {
    let mut request = event(id);
    request.to = sessions
        .iter()
        .map(|session| ToTarget {
            session_id: (*session).to_owned(),
            branch_id: None,
            mode: None,
        })
        .collect();
    request
}

fn app_code(error: &dim_event_hub::EventHubError) -> String {
    error.code().to_owned()
}

fn ci_declaration() -> DeclareRequest {
    DeclareRequest {
        source: "ci".into(),
        guide: "The CI guide.".into(),
        types: vec![TypeDeclaration {
            r#type: "ci.build".into(),
            description: "A build result".into(),
            mode: InputMode::Append,
        }],
    }
}

async fn mounted() -> (tempfile::TempDir, Fixture) {
    let directory = directory();
    let fixture = Fixture::mount(directory.path()).await;
    fixture.producer.declare(im_declaration()).await.unwrap();
    (directory, fixture)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ten_targets_never_run_more_than_eight_inputs() {
    let (_directory, fixture) = mounted().await;
    let sessions: Vec<String> = Vec::from_fn(10, |index| format!("session-{index}"));
    let gate = fixture.sessions.gate();
    let producer = fixture.producer.clone();
    let targets: Vec<&str> = sessions.iter().map(String::as_str).collect();
    let many = event_to("many", &targets);
    let task = tokio::spawn(async move { producer.publish(many).await });
    let mut max = gate.max_watch();
    tokio::time::timeout(Duration::from_secs(10), async {
        while *max.borrow() < 8 {
            max.changed().await.unwrap();
        }
    })
    .await
    .expect("eight deliveries run at once");
    gate.release();
    let receipt = task.await.unwrap().unwrap();
    let deliveries = receipt["deliveries"].as_array().unwrap();
    assert_eq!(deliveries.len(), 10, "{receipt}");
    assert!(
        deliveries
            .iter()
            .all(|entry| entry["status"] == json!("delivered"))
    );
    assert_eq!(gate.max(), 8, "never more than eight at once");
    assert_eq!(fixture.sessions.calls().len(), 10);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_failed_subscription_file_write_retires_the_guide() {
    let (_directory, fixture) = mounted().await;
    let blocked = fixture.block_writes();
    let error = fixture
        .subscribe("session-1", &["im.*"], None)
        .await
        .unwrap_err();
    assert_eq!(app_code(&error), "storage", "{error:?}");
    drop(blocked);
    assert!(fixture.subscriptions(None).is_empty());

    let calls = fixture.sessions.calls();
    assert_eq!(calls.len(), 2, "{calls:?}");
    let guide = &calls[0];
    assert_eq!(guide.mode, "append");
    assert!(
        guide.submission_id.starts_with("eventhub-guide:sub_"),
        "{guide:?}"
    );
    assert!(guide.submission_id.ends_with(":im"), "{guide:?}");
    assert_eq!(guide.key_use(), Some("live"));
    assert_eq!(guide.key_name(), Some("eventhub:guide:im"));
    assert_eq!(
        guide.text,
        "<dim-event-guide source=\"im\">The IM guide.</dim-event-guide>"
    );
    let retire = &calls[1];
    assert_eq!(retire.mode, "append");
    assert!(
        retire
            .submission_id
            .starts_with("eventhub-guide-retire:sub_"),
        "{retire:?}"
    );
    assert!(retire.submission_id.ends_with(":im"), "{retire:?}");
    assert_eq!(retire.key_use(), Some("retire"));
    assert_eq!(
        retire.text,
        "<dim-event-guide source=\"im\"></dim-event-guide>"
    );
    assert!(!fixture.file().exists());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_transport_failure_answers_transport_and_keeps_the_subscription() {
    let (_directory, fixture) = mounted().await;
    let subscription = fixture.subscribe("far", &["im.*"], None).await.unwrap();
    fixture.sessions.fail_transport("eventhub:im:unknown");
    let receipt = fixture.producer.publish(event("unknown")).await.unwrap();
    assert_eq!(receipt["deliveries"][0]["status"], json!("failed"));
    assert_eq!(receipt["deliveries"][0]["code"], json!("transport"));
    let stored = fixture.subscriptions(None);
    assert_eq!(stored.len(), 1, "{stored:?}");
    assert_eq!(stored[0]["id"], json!(subscription));
    assert_eq!(
        stored[0]["lastFailure"]["code"],
        json!("transport"),
        "{stored:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_subscribe_whose_guide_write_fails_in_transport_stores_nothing() {
    let (_directory, fixture) = mounted().await;
    fixture.sessions.fail_transport("eventhub-guide:");
    let error = fixture
        .subscribe("session-1", &["im.*"], None)
        .await
        .unwrap_err();
    assert_eq!(app_code(&error), "transport", "{error:?}");
    assert!(fixture.subscriptions(None).is_empty());
    assert!(!fixture.file().exists());

    let calls = fixture.sessions.calls();
    assert_eq!(calls.len(), 2, "{calls:?}");
    assert_eq!(calls[0].key_use(), Some("live"));
    let retire = calls.last().unwrap();
    assert_eq!(retire.key_use(), Some("retire"));
    assert!(
        retire
            .submission_id
            .starts_with("eventhub-guide-retire:sub_"),
        "{retire:?}"
    );
    assert_eq!(
        retire.text,
        "<dim-event-guide source=\"im\"></dim-event-guide>"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_publish_last_failure_changes_are_one_transaction() {
    let (_directory, fixture) = mounted().await;
    for session in ["a", "b", "c"] {
        fixture.subscribe(session, &["im.*"], None).await.unwrap();
        fixture.sessions.fail(session, "session_closed");
    }
    let receipt = fixture.producer.publish(event("first")).await.unwrap();
    let deliveries = receipt["deliveries"].as_array().unwrap();
    assert_eq!(deliveries.len(), 3, "{receipt}");
    assert!(
        deliveries
            .iter()
            .all(|entry| entry["status"] == json!("failed"))
    );
    let stored = fixture.subscriptions(None);
    let stamps: Vec<&str> = stored
        .iter()
        .map(|subscription| subscription["lastFailure"]["at"].as_str().unwrap())
        .collect();
    assert_eq!(stamps.len(), 3);
    assert!(
        stamps.iter().all(|stamp| *stamp == stamps[0]),
        "one transaction stamps one instant: {stored:?}"
    );
    assert!(
        stored
            .iter()
            .all(|subscription| subscription["lastFailure"]["code"] == json!("session_closed"))
    );

    fixture.sessions.fail("a", "reloading");
    fixture.sessions.fail("b", "reloading");
    fixture.sessions.accept("c");
    let blocked = fixture.block_writes();
    let before = std::fs::read(fixture.file()).unwrap();
    let receipt = fixture.producer.publish(event("second")).await.unwrap();
    assert_eq!(receipt["deliveries"][0]["status"], json!("failed"));
    assert_eq!(receipt["deliveries"][2]["status"], json!("delivered"));
    let stored = fixture.subscriptions(None);
    assert!(
        stored
            .iter()
            .all(|subscription| subscription["lastFailure"]["code"] == json!("session_closed")),
        "a failed write keeps the old set: {stored:?}"
    );
    drop(blocked);
    assert_eq!(std::fs::read(fixture.file()).unwrap(), before);

    let receipt = fixture.producer.publish(event("third")).await.unwrap();
    assert_eq!(receipt["deliveries"][2]["status"], json!("delivered"));
    let stored = fixture.subscriptions(None);
    let codes: Vec<Value> = stored
        .iter()
        .map(|subscription| subscription["lastFailure"]["code"].clone())
        .collect();
    assert_eq!(
        codes,
        vec![json!("reloading"), json!("reloading"), Value::Null],
        "{stored:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_subscription_limits_answer_limit_reached() {
    let per_session = directory();
    seed(per_session.path(), 32, "full");
    let full = Fixture::mount(per_session.path()).await;
    full.producer.declare(im_declaration()).await.unwrap();
    let error = full.subscribe("full", &["im.*"], None).await.unwrap_err();
    assert_eq!(app_code(&error), "limit_reached");
    full.subscribe("room", &["im.*"], None).await.unwrap();
    assert_eq!(full.subscriptions(Some("full")).len(), 32);

    let total = directory();
    seed(total.path(), 1024, "many");
    let host = Fixture::mount(total.path()).await;
    host.producer.declare(im_declaration()).await.unwrap();
    let error = host.subscribe("new", &["im.*"], None).await.unwrap_err();
    assert_eq!(app_code(&error), "limit_reached");
}

fn seed(directory: &Path, count: usize, session: &str) {
    let subscriptions: Vec<Value> = (0..count)
        .map(|index| {
            let target = if index < 32 {
                session.to_owned()
            } else {
                format!("{session}-{}", index / 32)
            };
            json!({
                "id": format!("sub_{index}"),
                "types": ["im.*"],
                "target": {"sessionId": target, "branchId": "main"},
                "origin": "client",
                "createdAt": "2026-11-08T09:15:04.120Z",
            })
        })
        .collect();
    std::fs::create_dir_all(directory.join("eventhub")).unwrap();
    let text = json!({"version": 1, "subscriptions": subscriptions}).to_string();
    std::fs::write(
        directory.join("eventhub/subscriptions.json"),
        serde_json::to_vec(&json!({"version": 1, "text": text})).unwrap(),
    )
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn another_rows_source_is_duplicate_and_an_unloaded_source_loses_its_types() {
    let (_directory, fixture) = mounted().await;
    let (second, view) = fixture.producer_row("EventHubSecondProducer").await;
    let ci = DeclareRequest {
        source: "ci".into(),
        guide: String::new(),
        types: vec![TypeDeclaration {
            r#type: "ci.build".into(),
            description: String::new(),
            mode: InputMode::Append,
        }],
    };
    second.declare(ci.clone()).await.unwrap();
    second.declare(ci.clone()).await.unwrap();
    let error = fixture.producer.declare(ci).await.unwrap_err();
    assert_eq!(error.code(), "duplicate_source");

    let subscription = fixture
        .subscribe("subscriber", &["ci.*"], None)
        .await
        .unwrap();
    assert_eq!(fixture.subscriptions(None).len(), 1);
    view.shutdown().await.unwrap();
    let sources = serde_json::to_value(
        fixture
            .root
            .get::<EventHub>()
            .expect("EventHub provides its face")
            .sources(),
    )
    .unwrap();
    let sources = sources["sources"].as_array().unwrap();
    assert!(
        sources.iter().all(|source| source["source"] != json!("ci")),
        "{sources:?}"
    );
    assert!(
        sources.iter().any(|source| source["source"] == json!("im")),
        "{sources:?}"
    );
    let stored = fixture.subscriptions(None);
    assert_eq!(stored.len(), 1);
    assert_eq!(stored[0]["id"], json!(subscription));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_subscribe_reads_every_guide_before_it_writes_one() {
    let (_directory, fixture) = mounted().await;
    let (second, view) = fixture.producer_row("EventHubLateProducer").await;
    let mut other = im_declaration();
    other.source = "other".into();
    other.guide = "The other guide.".into();
    other.types = vec![TypeDeclaration {
        r#type: "other.note".into(),
        description: "A note".into(),
        mode: InputMode::Queue,
    }];
    second.declare(other).await.unwrap();
    let fixture = Arc::new(fixture);
    fixture.sessions.clear();
    let gate = fixture.sessions.gate();
    let subscribing = {
        let fixture = fixture.clone();
        tokio::spawn(async move {
            fixture
                .subscribe("branch", &["im.*", "other.*"], None)
                .await
        })
    };
    wait_for("the first guide write held", || gate.max() >= 1).await;
    view.shutdown().await.unwrap();
    gate.release();
    let subscription = subscribing.await.unwrap().unwrap();
    let calls = fixture.sessions.calls();
    assert_eq!(calls.len(), 2, "both guides were written: {calls:?}");
    assert!(
        calls.iter().all(|call| call.key_use() == Some("live")),
        "no guide is retired: {calls:?}"
    );
    let written: Vec<&str> = calls.iter().filter_map(|call| call.key_name()).collect();
    assert_eq!(
        written,
        vec!["eventhub:guide:im", "eventhub:guide:other"],
        "{calls:?}"
    );
    assert_eq!(
        fixture.subscriptions(None).len(),
        1,
        "the subscription is stored"
    );
    assert_eq!(fixture.subscriptions(None)[0]["id"], json!(subscription));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_producer_that_applied_first_declares_on_the_notice() {
    let directory = directory();
    let fixture = Fixture::mount_producer_first(directory.path()).await;
    wait_for("the ready notice", || fixture.producer.hub().is_some()).await;
    let im = tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            let sources = serde_json::to_value(
                fixture
                    .root
                    .get::<EventHub>()
                    .expect("EventHub provides its face")
                    .sources(),
            )
            .unwrap();
            if let Some(im) = sources["sources"]
                .as_array()
                .unwrap()
                .iter()
                .find(|source| source["source"] == json!("im"))
            {
                break im.clone();
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the notice's declaration is listed");
    assert_eq!(im["guide"], json!("The IM guide."), "{im}");
    fixture.subscribe("noticed", &["im.*"], None).await.unwrap();
    let receipt = fixture.producer.publish(event("noticed")).await.unwrap();
    assert_eq!(
        receipt["deliveries"][0]["status"],
        json!("delivered"),
        "{receipt}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_concurrent_unsubscribe_does_not_retire_a_guide_being_written() {
    let (_directory, fixture) = mounted().await;
    let fixture = Arc::new(fixture);
    let other = fixture.subscribe("branch", &["im.*"], None).await.unwrap();
    fixture.sessions.clear();
    let gate = fixture.sessions.gate_live();
    let subscribing = {
        let fixture = fixture.clone();
        tokio::spawn(async move { fixture.subscribe("branch", &["im.*"], None).await })
    };
    wait_for("the guide write in flight", || gate.max() >= 1).await;
    let mut unsubscribing = {
        let fixture = fixture.clone();
        tokio::spawn(async move { fixture.unsubscribe(&other).await })
    };
    let finished = tokio::select! {
        result = &mut unsubscribing => Some(result),
        _ = tokio::time::sleep(Duration::from_millis(500)) => None,
    };
    gate.release();
    let created = subscribing.await.unwrap().unwrap();
    match finished {
        Some(result) => result.unwrap().unwrap(),
        None => unsubscribing.await.unwrap().unwrap(),
    }

    let calls = fixture.sessions.calls();
    let guide: Vec<_> = calls
        .iter()
        .filter(|call| call.key_name() == Some("eventhub:guide:im"))
        .collect();
    let live = guide
        .iter()
        .position(|call| call.key_use() == Some("live"))
        .expect("the new subscription's guide was written");
    assert!(
        guide[live + 1..]
            .iter()
            .all(|call| call.key_use() != Some("retire")),
        "no retire of the key follows the live guide: {calls:?}"
    );
    let stored = fixture.subscriptions(Some("branch"));
    assert_eq!(stored.len(), 1, "{stored:?}");
    assert_eq!(stored[0]["id"], json!(created));
}

#[tokio::test]
async fn an_omitted_branch_is_resolved_before_the_session_lock() {
    let (_directory, fixture) = mounted().await;
    fixture.subscribe("session", &["im.*"], None).await.unwrap();
    let mut redeclared = im_declaration();
    redeclared.guide = "The IM guide, second.".into();
    fixture.producer.declare(redeclared).await.unwrap();
    let fixture = Arc::new(fixture);

    let gate = fixture.sessions.gate_live();
    let holding = {
        let fixture = fixture.clone();
        tokio::spawn(async move { fixture.subscribe("session", &["im.*"], None).await })
    };
    let mut in_flight = gate.max_watch();
    tokio::time::timeout(Duration::from_secs(10), async {
        while *in_flight.borrow() < 1 {
            in_flight.changed().await.unwrap();
        }
    })
    .await
    .expect("the first subscribe holds the Session lock across its guide write");

    let service = fixture.root.get::<EventHub>().unwrap();
    let (called, queued) = tokio::sync::oneshot::channel();
    let subscribing = tokio::spawn(async move {
        let _ = called.send(());
        service
            .subscribe(SubscribeRequest {
                origin: dim_event_hub::Origin::Client,
                types: vec!["im.*".into()],
                matches: None,
                target: SubscribeTarget {
                    session_id: "session".into(),
                    branch_id: None,
                },
                mode: None,
            })
            .await
    });
    queued.await.unwrap();

    let mut publishing = Vec::new();
    for index in 0..8 {
        let producer = fixture.producer.clone();
        let id = format!("held-{index}");
        publishing.push(tokio::spawn(
            async move { producer.publish(event(&id)).await },
        ));
    }
    tokio::time::timeout(Duration::from_secs(10), async {
        while fixture.sessions.lookups() < 8 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("every delivery looked its branch up, then waits for the lock under a permit");

    gate.release();
    let subscribed = tokio::time::timeout(Duration::from_secs(10), subscribing)
        .await
        .expect("the subscribe returns: it never waits for a permit under the Session lock")
        .unwrap()
        .unwrap();
    holding.await.unwrap().unwrap();
    for publish in publishing {
        let receipt = tokio::time::timeout(Duration::from_secs(10), publish)
            .await
            .expect("every delivery returns")
            .unwrap()
            .unwrap();
        assert_eq!(
            receipt["deliveries"][0]["status"],
            json!("delivered"),
            "{receipt}"
        );
    }

    let stored = fixture.subscriptions(Some("session"));
    let created = stored
        .iter()
        .find(|subscription| subscription["id"] == json!(subscribed.subscription_id))
        .expect("the subscribe stored its subscription");
    assert_eq!(
        created["target"]["branchId"],
        json!("main"),
        "the omitted branch is the Session's line: {created}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_refused_partial_creation_retires_the_guides_it_wrote() {
    let (_directory, fixture) = mounted().await;
    fixture.producer.declare(ci_declaration()).await.unwrap();
    fixture.sessions.clear();
    fixture.sessions.refuse(":im", "rejected");
    let error = fixture
        .subscribe("branch", &["ci.*", "im.*"], None)
        .await
        .unwrap_err();
    assert_eq!(app_code(&error), "rejected", "{error:?}");
    assert!(fixture.subscriptions(None).is_empty());

    let calls = fixture.sessions.calls();
    assert_eq!(calls.len(), 3, "{calls:?}");
    assert_eq!(calls[0].key_use(), Some("live"));
    assert!(calls[0].submission_id.ends_with(":ci"), "{:?}", calls[0]);
    assert_eq!(calls[1].key_use(), Some("live"));
    assert!(calls[1].submission_id.ends_with(":im"), "{:?}", calls[1]);
    assert_eq!(calls[2].key_use(), Some("retire"));
    assert!(calls[2].submission_id.ends_with(":ci"), "{:?}", calls[2]);
    assert_eq!(
        calls[2].text,
        "<dim-event-guide source=\"ci\"></dim-event-guide>"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_host_without_session_files_truncates() {
    let (_directory, fixture) = mounted().await;
    let mut request = event_to("huge", &["cold"]);
    request.body = format!("{}\n{}", "x".repeat(6000), "tail");
    let receipt = fixture.producer.publish(request).await.unwrap();
    let delivery = &receipt["deliveries"][0];
    assert_eq!(delivery["status"], json!("delivered"), "{receipt}");
    assert_eq!(delivery["truncated"], json!(true), "{receipt}");
    let calls = fixture.sessions.calls();
    let text = &calls[0].text;
    assert!(text.contains(" truncated=\"true\""), "{text}");
    assert!(!text.contains(" file=\""), "{text}");
    assert!(!text.contains("tail"), "the preview drops the rest: {text}");
    assert_eq!(calls[0].mode, "queue");
}

#[tokio::test]
async fn the_face_answers_the_same_in_process_and_across_the_wire() {
    use dim_event_hub::{
        EventHub, ListSubscriptionsRequest, Origin, SubscribeRequest, SubscribeTarget,
        UnsubscribeRequest,
    };
    use rutis::host::CtxHost;
    use rutis_bridge::session::{HostDispatch, call_service, host_key};

    let directory = directory();
    let fixture = Fixture::mount(directory.path()).await;
    fixture.producer.declare(im_declaration()).await.unwrap();
    assert!(
        fixture
            .root
            .get_at::<dyn HostDispatch>(&host_key("eventSubscriptions"))
            .is_none(),
        "the retired eventSubscriptions face is absent"
    );
    let face = fixture.root.get::<EventHub>().unwrap();

    let sources: Value = call_service(&fixture.root, "eventHub", "sources", ())
        .await
        .unwrap();
    assert_eq!(serde_json::to_value(face.sources()).unwrap(), sources);

    let call = SubscribeRequest {
        origin: Origin::Client,
        types: vec!["im.*".into()],
        matches: Some(std::collections::BTreeMap::from([(
            "channel".into(),
            "review".into(),
        )])),
        target: SubscribeTarget {
            session_id: "session".into(),
            branch_id: Some("main".into()),
        },
        mode: Some(InputMode::Queue),
    };
    let subscribed: Value = call_service(&fixture.root, "eventHub", "subscribe", (call,))
        .await
        .unwrap();
    let id = subscribed["subscriptionId"].as_str().unwrap().to_owned();

    let other: Value = call_service(
        &fixture.root,
        "eventHub",
        "subscribe",
        (SubscribeRequest {
            origin: Origin::Tool,
            types: vec!["im.*".into()],
            matches: None,
            target: SubscribeTarget {
                session_id: "other-session".into(),
                branch_id: Some("main".into()),
            },
            mode: Some(InputMode::Queue),
        },),
    )
    .await
    .unwrap();
    let other_list: Value = call_service(
        &fixture.root,
        "eventHub",
        "list",
        (ListSubscriptionsRequest {
            session_id: Some("other-session".into()),
        },),
    )
    .await
    .unwrap();
    assert!(
        other_list["subscriptions"]
            .as_array()
            .unwrap()
            .iter()
            .any(|row| row["id"] == other["subscriptionId"])
    );
    assert!(
        fixture
            .sessions
            .calls()
            .iter()
            .any(|call| call.session_id == "other-session")
    );
    call_service::<Value>(
        &fixture.root,
        "eventHub",
        "unsubscribe",
        (UnsubscribeRequest {
            session_id: "other-session".into(),
            subscription_id: other["subscriptionId"].as_str().unwrap().into(),
        },),
    )
    .await
    .unwrap();

    let typed = face
        .unsubscribe(UnsubscribeRequest {
            session_id: "other".into(),
            subscription_id: id.clone(),
        })
        .await
        .unwrap_err();
    let through_face = call_service::<Value>(
        &fixture.root,
        "eventHub",
        "unsubscribe",
        (UnsubscribeRequest {
            session_id: "other".into(),
            subscription_id: id.clone(),
        },),
    )
    .await
    .expect_err("another Session's subscription is unknown");
    assert_eq!(through_face.code(), Some("subscription_unknown"));
    assert_eq!(
        through_face.data(),
        Some(json!({"code": typed.code(), "message": typed.message()})),
        "{through_face:?}"
    );

    let unknown_type = call_service::<Value>(
        &fixture.root,
        "eventHub",
        "subscribe",
        (SubscribeRequest {
            origin: Origin::Client,
            types: vec!["im.missing".into()],
            matches: None,
            target: SubscribeTarget {
                session_id: "session".into(),
                branch_id: Some("main".into()),
            },
            mode: None,
        },),
    )
    .await
    .expect_err("undeclared type is refused");
    assert_eq!(unknown_type.code(), Some("unknown_type"));
    assert_eq!(
        unknown_type
            .data()
            .and_then(|data| data["code"].as_str().map(str::to_owned)),
        Some("unknown_type".into()),
        "{unknown_type:?}"
    );

    let extra_arg = call_service::<Value>(&fixture.root, "eventHub", "sources", (json!(1),))
        .await
        .expect_err("extra arguments are refused");
    assert_eq!(extra_arg.code(), Some("bad-argument"), "{extra_arg:?}");

    let list = ListSubscriptionsRequest {
        session_id: Some("session".into()),
    };
    let through_face: Value = call_service(&fixture.root, "eventHub", "list", (list.clone(),))
        .await
        .unwrap();
    assert_eq!(serde_json::to_value(face.list(list)).unwrap(), through_face);
    assert_eq!(
        through_face["subscriptions"][0]["match"],
        json!({"channel": "review"})
    );
    assert!(
        through_face["subscriptions"]
            .as_array()
            .is_some_and(|subscriptions| subscriptions.iter().any(|s| s["id"] == json!(id))),
        "the subscription is listed: {through_face}"
    );

    face.unsubscribe(UnsubscribeRequest {
        session_id: "session".into(),
        subscription_id: id.clone(),
    })
    .await
    .unwrap();
    assert_eq!(
        serde_json::to_value(face.list(ListSubscriptionsRequest {
            session_id: Some("session".into())
        }))
        .unwrap()["subscriptions"]
            .as_array()
            .map(Vec::len),
        Some(0)
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_refused_publish_reads_no_target_default() {
    let (_directory, fixture) = mounted().await;
    let mut unknown_source = event_to("refused-source", &["cold-a"]);
    unknown_source.source = "ci".into();
    unknown_source.r#type = "ci.build".into();
    let error = fixture
        .producer
        .publish(unknown_source)
        .await
        .expect_err("the source is refused");
    assert_eq!(error.code(), "unknown_source", "{error:?}");
    assert_eq!(
        fixture.sessions.default_reads(),
        0,
        "no target branch was resolved"
    );

    let mut unknown_type = event_to("refused-type", &["cold-b"]);
    unknown_type.r#type = "im.other".into();
    let error = fixture
        .producer
        .publish(unknown_type)
        .await
        .expect_err("the type is refused");
    assert_eq!(error.code(), "unknown_type", "{error:?}");
    assert_eq!(
        fixture.sessions.default_reads(),
        0,
        "no target branch was resolved"
    );

    let receipt = fixture
        .producer
        .publish(event_to("admitted", &["cold-c", "cold-c"]))
        .await
        .unwrap();
    assert_eq!(
        receipt["deliveries"].as_array().unwrap().len(),
        1,
        "{receipt}"
    );
    assert_eq!(
        fixture.sessions.default_reads(),
        1,
        "one read for a Session named twice: {receipt}"
    );
}

fn delivery_for<'a>(receipt: &'a Value, session: &str) -> &'a Value {
    receipt["deliveries"]
        .as_array()
        .unwrap()
        .iter()
        .find(|delivery| delivery["sessionId"] == json!(session))
        .unwrap_or_else(|| panic!("a delivery for {session}: {receipt}"))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn one_unresolvable_target_keeps_the_rest_of_the_publish() {
    let (_directory, fixture) = mounted().await;
    fixture
        .subscribe("subscriber", &["im.*"], None)
        .await
        .unwrap();
    fixture.sessions.deleted("gone");
    fixture.sessions.fail_default("reloading", "reloading");
    let mut request = event("partial");
    request.to = vec![
        ToTarget {
            session_id: "valid".into(),
            branch_id: Some("main".into()),
            mode: None,
        },
        ToTarget {
            session_id: "gone".into(),
            branch_id: None,
            mode: None,
        },
        ToTarget {
            session_id: "reloading".into(),
            branch_id: None,
            mode: None,
        },
    ];
    let receipt = fixture.producer.publish(request).await.unwrap();
    assert_eq!(
        delivery_for(&receipt, "valid")["status"],
        json!("delivered"),
        "{receipt}"
    );
    let gone = delivery_for(&receipt, "gone");
    assert_eq!(gone["status"], json!("failed"), "{receipt}");
    assert_eq!(gone["code"], json!("session_closed"), "{receipt}");
    assert!(
        gone.get("branchId").is_none(),
        "a target with no resolved branch names none: {receipt}"
    );
    let reloading = delivery_for(&receipt, "reloading");
    assert_eq!(reloading["status"], json!("failed"), "{receipt}");
    assert_eq!(
        reloading["code"],
        json!("reloading"),
        "the link's own code is the target's receipt entry: {receipt}"
    );
    assert!(
        reloading.get("branchId").is_none(),
        "a target with no resolved branch names none: {receipt}"
    );
    assert_eq!(
        delivery_for(&receipt, "subscriber")["status"],
        json!("delivered"),
        "{receipt}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn duplicate_omitted_targets_read_the_default_once_after_a_failure() {
    let (_directory, fixture) = mounted().await;
    fixture.sessions.fail_default_once("flaky", "reloading");
    let receipt = fixture
        .producer
        .publish(event_to("flaky-targets", &["flaky", "flaky"]))
        .await
        .unwrap();
    assert_eq!(
        fixture.sessions.default_reads(),
        1,
        "one read for a Session named twice: {receipt}"
    );
    let deliveries = receipt["deliveries"].as_array().unwrap();
    assert_eq!(deliveries.len(), 1, "{receipt}");
    let failed = &deliveries[0];
    assert_eq!(failed["status"], json!("failed"), "{receipt}");
    assert_eq!(failed["code"], json!("reloading"), "{receipt}");
    assert!(
        failed.get("branchId").is_none(),
        "a target with no resolved branch names none: {receipt}"
    );
    assert!(
        fixture.sessions.calls().is_empty(),
        "the omitted targets deliver nothing: {receipt}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_subscribe_checks_the_type_before_it_resolves_the_branch() {
    let (_directory, fixture) = mounted().await;
    let before = fixture.sessions.default_reads();
    let error = fixture
        .root
        .get::<EventHub>()
        .expect("EventHub provides its face")
        .subscribe(SubscribeRequest {
            origin: dim_event_hub::Origin::Client,
            types: vec!["im.unknown".into()],
            matches: None,
            target: SubscribeTarget {
                session_id: "cold".into(),
                branch_id: None,
            },
            mode: None,
        })
        .await
        .unwrap_err();
    assert_eq!(error.code(), "unknown_type");
    assert_eq!(
        fixture.sessions.default_reads(),
        before,
        "no target branch was resolved"
    );
}
