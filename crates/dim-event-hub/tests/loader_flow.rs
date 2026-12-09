use crate::support;

use dim_agent_types::InputMode;
use dim_event_hub::{DeclareRequest, PublishRequest, ToTarget, TypeDeclaration};
use serde_json::json;
use std::{sync::Arc, time::Duration};
use support::fixture::{CountingSessionFiles, FailingSessionFiles, LoaderFixture};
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
        title: None,
        body: "body".into(),
        attributes: Default::default(),
        to: Vec::new(),
    }
}

fn event_to(id: &str, sessions: &[String]) -> PublishRequest {
    let mut request = event(id);
    request.to = sessions
        .iter()
        .map(|session| ToTarget {
            session_id: session.clone(),
            branch_id: None,
            mode: None,
        })
        .collect();
    request
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_reapply_keeps_the_declaration() {
    let fixture = LoaderFixture::mount().await;
    fixture.producer.declare(im_declaration()).await.unwrap();
    fixture.subscribe("reload", &["im.*"], None).await.unwrap();

    fixture.host.loader().restart("PluginFiles").await.unwrap();
    wait_for("the factory's next generation", || {
        fixture.producer.hub().is_some()
    })
    .await;

    let receipt = fixture.producer.publish(event("kept")).await.unwrap();
    assert_eq!(
        receipt["deliveries"][0]["status"],
        json!("delivered"),
        "{receipt}"
    );
    assert_eq!(fixture.producer.declares(), 1, "one declaration");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_delete_racing_a_subscribe_leaves_no_subscription() {
    let fixture = Arc::new(LoaderFixture::mount().await);
    fixture.producer.declare(im_declaration()).await.unwrap();
    let gate = fixture.sessions.gate_live();
    let subscribing = {
        let fixture = fixture.clone();
        tokio::spawn(async move { fixture.subscribe("branch", &["im.*"], None).await })
    };
    wait_for("the guide write in flight", || gate.max() >= 1).await;
    let deleting = {
        let fixture = fixture.clone();
        tokio::spawn(async move { fixture.session_deleted("branch").await })
    };
    tokio::time::sleep(Duration::from_millis(200)).await;
    gate.release();
    subscribing.await.unwrap().unwrap();
    deleting.await.unwrap();
    assert!(
        fixture.subscriptions(Some("branch")).is_empty(),
        "the delete removed the record the subscribe stored"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_retry_after_a_failed_put_answers_repeated() {
    let fixture =
        LoaderFixture::mount_with_session_files(Some(Arc::new(FailingSessionFiles))).await;
    fixture.producer.declare(im_declaration()).await.unwrap();
    fixture.subscribe("branch", &["im.*"], None).await.unwrap();
    let mut request = event("huge");
    request.body = format!("{}\n{}", "x".repeat(6000), "tail");

    let first = fixture.producer.publish(request.clone()).await.unwrap();
    let delivery = &first["deliveries"][0];
    assert_eq!(delivery["status"], json!("delivered"), "{first}");
    assert_eq!(delivery["truncated"], json!(true), "{first}");
    assert!(delivery.get("repeated").is_none(), "{first}");
    let (input_id, sequence) = (delivery["inputId"].clone(), delivery["sequence"].clone());
    let calls = fixture.sessions.calls().len();

    let retry = fixture.producer.publish(request).await.unwrap();
    let delivery = &retry["deliveries"][0];
    assert_eq!(delivery["status"], json!("delivered"), "{retry}");
    assert_eq!(delivery["repeated"], json!(true), "{retry}");
    assert!(delivery.get("truncated").is_none(), "{retry}");
    assert_eq!(delivery["inputId"], input_id, "{retry}");
    assert_eq!(delivery["sequence"], sequence, "{retry}");
    assert_eq!(
        fixture.sessions.calls().len(),
        calls,
        "the retry writes nothing"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_retry_while_the_first_append_is_paused_answers_repeated() {
    let files = Arc::new(CountingSessionFiles::default());
    let fixture = LoaderFixture::mount_with_session_files(Some(files.clone())).await;
    fixture.producer.declare(im_declaration()).await.unwrap();
    fixture.subscribe("branch", &["im.*"], None).await.unwrap();
    let gate = fixture.sessions.gate();
    let mut request = event("huge");
    request.body = format!("{}\n{}", "x".repeat(6000), "tail");

    let first = {
        let producer = fixture.producer.clone();
        let request = request.clone();
        tokio::spawn(async move { producer.publish(request).await })
    };
    wait_for("the first input in flight", || gate.max() >= 1).await;

    first.abort();
    let _ = first.await;

    let retry = {
        let producer = fixture.producer.clone();
        let request = request.clone();
        tokio::spawn(async move { producer.publish(request).await })
    };
    gate.release();
    let receipt = retry.await.unwrap().unwrap();
    let delivery = &receipt["deliveries"][0];
    assert_eq!(delivery["status"], json!("delivered"), "{receipt}");
    assert_eq!(delivery["repeated"], json!(true), "{receipt}");
    assert!(delivery.get("truncated").is_none(), "{receipt}");
    assert_eq!(delivery["inputId"], json!("input-2"), "{receipt}");
    assert_eq!(delivery["sequence"], json!(2), "{receipt}");
    assert_eq!(files.puts().len(), 1, "one put for the one event");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_limit_refusal_retires_the_guide_the_subscribe_wrote() {
    let fixture = LoaderFixture::mount().await;
    fixture.producer.declare(im_declaration()).await.unwrap();
    let mut other = im_declaration();
    other.source = "other".into();
    other.guide = "The other guide.".into();
    other.types = vec![TypeDeclaration {
        r#type: "other.note".into(),
        description: "A note".into(),
        mode: InputMode::Queue,
    }];
    fixture.producer.declare(other).await.unwrap();

    let subscriptions: Vec<serde_json::Value> = (0..1023)
        .map(|index| {
            json!({
                "id": format!("sub_seed_{index}"),
                "types": ["im.*"],
                "target": {"sessionId": format!("seed-{index}"), "branchId": "main"},
                "origin": "client",
                "createdAt": "2026-11-08T09:15:04.120Z",
            })
        })
        .collect();
    let text = json!({"version": 1, "subscriptions": subscriptions}).to_string();
    std::fs::write(
        fixture.file(),
        serde_json::to_vec(&json!({"version": 1, "text": text})).unwrap(),
    )
    .unwrap();
    fixture.host.loader().restart("eventhub").await.unwrap();
    assert_eq!(fixture.subscriptions(None).len(), 1023, "the seeded view");

    let (first, second) = tokio::join!(
        fixture.subscribe("a", &["im.*"], None),
        fixture.subscribe("b", &["other.*"], None)
    );
    let (loser_session, loser_source, winner_session) = match (&first, &second) {
        (Ok(_), Err(_)) => ("b", "other", "a"),
        (Err(_), Ok(_)) => ("a", "im", "b"),
        other => panic!("one subscribe wins the last slot: {other:?}"),
    };
    let loser_error = match (&first, &second) {
        (_, Err(error)) | (Err(error), _) => error,
        _ => unreachable!(),
    };
    assert_eq!(loser_error.code(), "limit_reached", "{loser_error:?}");

    let calls = fixture.sessions.calls();
    let loser: Vec<_> = calls
        .iter()
        .filter(|call| call.session_id == loser_session)
        .collect();
    assert_eq!(
        loser.len(),
        2,
        "one guide write and its retire on {loser_session}: {loser:?}"
    );
    assert_eq!(loser[0].key_use(), Some("live"), "{loser:?}");
    assert_eq!(
        loser[0].key_name(),
        Some(format!("eventhub:guide:{loser_source}").as_str())
    );
    assert_eq!(loser[1].key_use(), Some("retire"), "{loser:?}");
    assert_eq!(
        loser[1].key_name(),
        Some(format!("eventhub:guide:{loser_source}").as_str())
    );
    let winner: Vec<_> = calls
        .iter()
        .filter(|call| call.session_id == winner_session)
        .collect();
    assert_eq!(winner.len(), 1, "the winner keeps its guide: {winner:?}");
    assert_eq!(winner[0].key_use(), Some("live"), "{winner:?}");

    assert_eq!(
        fixture.subscriptions(None).len(),
        1024,
        "only the winner's subscription was stored"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_delivery_in_flight_updates_the_view_the_next_generation_reads() {
    let fixture = LoaderFixture::mount().await;
    fixture.producer.declare(im_declaration()).await.unwrap();
    fixture.subscribe("branch", &["im.*"], None).await.unwrap();
    fixture.sessions.fail("branch", "branch_ended");
    let gate = fixture.sessions.gate();
    let publishing = {
        let producer = fixture.producer.clone();
        tokio::spawn(async move { producer.publish(event("gone")).await })
    };
    wait_for("the delivery in flight", || gate.max() >= 1).await;

    fixture.host.loader().restart("eventhub").await.unwrap();
    wait_for("the next generation", || fixture.producer.hub().is_some()).await;

    gate.release();
    let receipt = publishing.await.unwrap().unwrap();
    assert_eq!(
        receipt["deliveries"][0]["status"],
        json!("gone"),
        "{receipt}"
    );
    assert_eq!(
        receipt["deliveries"][0]["code"],
        json!("branch_ended"),
        "{receipt}"
    );

    assert!(
        fixture.subscriptions(None).is_empty(),
        "the next generation lists no subscription the file dropped"
    );
    let receipt = fixture.producer.publish(event("after")).await.unwrap();
    assert_eq!(receipt["deliveries"], json!([]), "{receipt}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_retry_reuses_the_files_of_a_partial_publish() {
    let files = Arc::new(CountingSessionFiles::default());
    let fixture = LoaderFixture::mount_with_session_files(Some(files.clone())).await;
    fixture.producer.declare(im_declaration()).await.unwrap();
    fixture.subscribe("ok", &["im.*"], None).await.unwrap();
    fixture.subscribe("slow", &["im.*"], None).await.unwrap();
    fixture.sessions.fail("slow", "rejected");
    let mut request = event("huge");
    request.body = format!("{}\n{}", "x".repeat(6000), "tail");

    let gate = fixture.sessions.gate();
    let first = {
        let producer = fixture.producer.clone();
        let request = request.clone();
        tokio::spawn(async move { producer.publish(request).await })
    };
    wait_for("the first publish's input in flight", || gate.max() >= 1).await;
    let retry = {
        let producer = fixture.producer.clone();
        tokio::spawn(async move { producer.publish(request).await })
    };
    gate.release();
    let first = first.await.unwrap().unwrap();
    assert_eq!(
        first["deliveries"][0]["status"],
        json!("delivered"),
        "{first}"
    );
    assert_eq!(first["deliveries"][1]["status"], json!("failed"), "{first}");
    assert_eq!(files.puts().len(), 2, "one file per Session");

    let retry = retry.await.unwrap().unwrap();
    assert_eq!(retry["deliveries"][0]["repeated"], json!(true), "{retry}");
    assert_eq!(
        files.puts().len(),
        2,
        "the retry writes no second file: {:?}",
        files.puts()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_changed_guide_is_written_before_the_next_event() {
    let fixture = LoaderFixture::mount().await;
    fixture.producer.declare(im_declaration()).await.unwrap();
    fixture.subscribe("branch", &["im.*"], None).await.unwrap();
    fixture.sessions.clear();

    let mut redeclared = im_declaration();
    redeclared.guide = "The new IM guide.".into();
    fixture.producer.declare(redeclared).await.unwrap();
    fixture.producer.publish(event("refreshed")).await.unwrap();
    let calls = fixture.sessions.calls();
    assert_eq!(calls.len(), 2, "{calls:?}");
    assert!(
        calls[0]
            .submission_id
            .starts_with("eventhub-guide-refresh:im:"),
        "{calls:?}"
    );
    assert_eq!(calls[0].key_use(), Some("live"), "{calls:?}");
    assert!(calls[0].text.contains("The new IM guide."), "{calls:?}");
    assert!(
        calls[1].submission_id.starts_with("eventhub:im:"),
        "{calls:?}"
    );

    fixture.sessions.clear();
    fixture.producer.publish(event("second")).await.unwrap();
    let calls = fixture.sessions.calls();
    assert_eq!(calls.len(), 1, "{calls:?}");
    assert!(
        calls[0].submission_id.starts_with("eventhub:im:"),
        "{calls:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_subscription_matches_an_empty_attribute_value() {
    let fixture = LoaderFixture::mount().await;
    fixture.producer.declare(im_declaration()).await.unwrap();
    let subscription = fixture
        .subscribe_with_matches(
            "branch",
            &["im.*"],
            Some(std::collections::BTreeMap::from([(
                "channel".to_owned(),
                String::new(),
            )])),
        )
        .await
        .unwrap();
    assert!(!subscription.is_empty(), "{subscription}");

    let mut filled = event("filled");
    filled.attributes = [("channel".to_owned(), "general".to_owned())]
        .into_iter()
        .collect();
    let receipt = fixture.producer.publish(filled).await.unwrap();
    assert_eq!(
        receipt["deliveries"].as_array().unwrap().len(),
        0,
        "{receipt}"
    );

    let mut empty = event("empty");
    empty.attributes = [("channel".to_owned(), String::new())]
        .into_iter()
        .collect();
    let receipt = fixture.producer.publish(empty).await.unwrap();
    assert_eq!(
        receipt["deliveries"][0]["status"],
        json!("delivered"),
        "{receipt}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_declaration_cannot_name_one_type_twice() {
    let fixture = LoaderFixture::mount().await;
    let mut duplicate = im_declaration();
    duplicate.types.push(duplicate.types[0].clone());
    let error = fixture.producer.declare(duplicate).await.unwrap_err();
    assert_eq!(error.code(), "invalid_declaration", "{}", error.message());
    fixture.producer.declare(im_declaration()).await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_guide_record_without_a_target_fails_the_load() {
    let fixture = LoaderFixture::mount().await;
    let text = json!({
        "version": 1,
        "subscriptions": [],
        "guides": [{
            "target": {"sessionId": "", "branchId": "main"},
            "source": "im",
            "digest": "d",
        }],
    })
    .to_string();
    let bytes = serde_json::to_vec(&json!({"version": 1, "text": text})).unwrap();
    std::fs::write(fixture.file(), &bytes).unwrap();
    assert!(
        fixture.host.loader().restart("eventhub").await.is_err(),
        "a guide record without a Session fails the part"
    );
    assert_eq!(
        std::fs::read(fixture.file()).unwrap(),
        bytes,
        "the bytes are left unchanged"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_guide_is_written_from_the_declaration_current_at_the_write() {
    let fixture = Arc::new(LoaderFixture::mount().await);
    fixture.producer.declare(im_declaration()).await.unwrap();
    fixture.subscribe("branch", &["im.*"], None).await.unwrap();
    fixture.sessions.clear();
    let gate = fixture.sessions.gate_live();
    let holding = {
        let fixture = fixture.clone();
        tokio::spawn(async move { fixture.subscribe("branch", &["im.*"], None).await })
    };
    wait_for("the subscribe's guide write in flight", || gate.max() >= 1).await;
    let mut second = im_declaration();
    second.guide = "The second guide.".into();
    fixture.producer.declare(second).await.unwrap();
    let redeclaring = {
        let fixture = fixture.clone();
        async move {
            let mut third = im_declaration();
            third.guide = "The third guide.".into();
            fixture.producer.declare(third).await.unwrap();
            gate.release();
        }
    };
    let waiting = async {
        fixture
            .producer
            .publish(event_to("shared", &["branch".to_owned()]))
            .await
    };
    let (receipt, ()) = tokio::join!(waiting, redeclaring);
    receipt.unwrap();
    holding.await.unwrap().unwrap();

    let calls = fixture.sessions.calls();
    let refreshes: Vec<_> = calls
        .iter()
        .filter(|call| call.submission_id.starts_with("eventhub-guide-refresh:im:"))
        .collect();
    assert_eq!(refreshes.len(), 1, "one guide write: {calls:?}");
    assert!(
        refreshes[0].text.contains("The third guide."),
        "the write reads the declaration current at the write: {calls:?}"
    );
    assert!(
        !refreshes[0].text.contains("The second guide."),
        "{calls:?}"
    );

    fixture.sessions.clear();
    fixture
        .producer
        .publish(event_to("later", &["branch".to_owned()]))
        .await
        .unwrap();
    let calls = fixture.sessions.calls();
    assert_eq!(calls.len(), 1, "no second guide write: {calls:?}");
    assert!(
        calls[0].submission_id.starts_with("eventhub:im:"),
        "{calls:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_publishes_share_the_install_delivery_budget() {
    let fixture = LoaderFixture::mount().await;
    fixture.producer.declare(im_declaration()).await.unwrap();
    let gate = fixture.sessions.gate();
    let targets =
        |prefix: &str| -> Vec<String> { Vec::from_fn(8, |index| format!("{prefix}-{index}")) };
    let first = event_to("one", &targets("a"));
    let second = event_to("two", &targets("b"));
    let one = {
        let producer = fixture.producer.clone();
        tokio::spawn(async move { producer.publish(first).await })
    };
    let two = {
        let producer = fixture.producer.clone();
        tokio::spawn(async move { producer.publish(second).await })
    };
    wait_for("eight deliveries in flight", || gate.max() >= 8).await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(
        gate.max(),
        8,
        "one budget for the install, not one per publish"
    );
    gate.release();
    for task in [one, two] {
        let receipt = task.await.unwrap().unwrap();
        let deliveries = receipt["deliveries"].as_array().unwrap();
        assert_eq!(deliveries.len(), 8, "{receipt}");
        assert!(
            deliveries
                .iter()
                .all(|delivery| delivery["status"] == json!("delivered")),
            "{receipt}"
        );
    }
    assert_eq!(gate.max(), 8);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_owner_closed_answer_fails_the_delivery_and_keeps_the_subscription() {
    let fixture = LoaderFixture::mount().await;
    fixture.producer.declare(im_declaration()).await.unwrap();
    fixture.subscribe("branch", &["im.*"], None).await.unwrap();
    fixture.sessions.fail("branch", "Closed");
    let receipt = fixture.producer.publish(event("closed")).await.unwrap();
    assert_eq!(
        receipt["deliveries"][0]["status"],
        json!("failed"),
        "{receipt}"
    );
    assert_eq!(
        receipt["deliveries"][0]["code"],
        json!("session_closed"),
        "{receipt}"
    );
    assert_eq!(
        fixture.subscriptions(None).len(),
        1,
        "a closed Session keeps its subscription"
    );
}
