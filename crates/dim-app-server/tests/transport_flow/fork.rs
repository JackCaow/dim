//! `session.fork` through the wire (S5c §6, acceptance 3 to 8) on
//! disposable native stores.
use super::deletion::{Store, eventually, session, turn};
use super::*;
use dim_agent_capabilities::timeline_tree::SessionTreeExt;
use dim_agent_runtime::Session;
use dim_agent_runtime::SessionLines;
use dim_agent_runtime::testing::{branch_events, chain_events};
use dim_agent_types::AgentEvent;

/// Kinds that would mean the fork ran work on its own.
const WORK: [&str; 6] = [
    "turn/start",
    "step/model-start",
    "model/call",
    "step/tool-call",
    "exec/started",
    "collaboration/request",
];

/// How long a flow waits for one `session.fork` to answer before it fails
/// instead of hanging. A hang guard, not a performance bound: the largest
/// fixture a flow forks (2,050 turns) copies in about 4 s on a quiet machine.
const FORK_ANSWER: Duration = Duration::from_secs(120);

async fn branch(client: &mut Client, session: &str, at: u64, prompt: &str) -> String {
    let created = client
        .rpc(
            "session.branch_create",
            json!({"sessionId":session,"parentBranchId":"main","at":at,"prompt":prompt}),
        )
        .await;
    assert_ok(&created);
    created["result"]["branch"]["branchId"]
        .as_str()
        .unwrap()
        .to_owned()
}
async fn fork(client: &mut Client, session: &str, at: u64) -> Value {
    let request = client
        .send("session.fork", json!({"sessionId":session,"at":at}))
        .await;
    client.response_with_timeout(request, FORK_ANSWER).await
}
fn forked(reply: &Value) -> String {
    assert_ok(reply);
    reply["result"]["sessionId"].as_str().unwrap().to_owned()
}
async fn history(session: &Session, branch: &str) -> Vec<Arc<AgentEvent>> {
    chain_events(session, branch, ..).await.unwrap()
}
/// A line's stored events as a client reads them: an ended line has no live
/// history, so the read goes through `session.history`.
async fn line_events(client: &mut Client, session: &str, branch: &str) -> Vec<Value> {
    let page = client
        .rpc(
            "session.history",
            json!({"sessionId":session,"branchId":branch,"after":0,"limit":256}),
        )
        .await;
    assert_ok(&page);
    page["result"]["events"].as_array().unwrap().clone()
}
/// The end the stored `branch/end` records for a copied line.
fn line_end(events: &[Value]) -> dim_agent_types::BranchEndData {
    let end = events
        .iter()
        .find(|event| event["type"] == "branch" && event["name"] == "end")
        .unwrap_or_else(|| panic!("the line holds its end: {events:?}"));
    serde_json::from_value(end["data"].clone()).expect("a stored end")
}
/// The sequence of the stored `branch/end`, as the directory names it.
fn end_sequence(events: &[Value]) -> Value {
    events
        .iter()
        .find(|event| event["type"] == "branch" && event["name"] == "end")
        .unwrap_or_else(|| panic!("the line holds its end: {events:?}"))["sequence"]
        .clone()
}
fn keys(events: &[Arc<AgentEvent>]) -> Vec<&str> {
    events.iter().map(|event| event.kind.key()).collect()
}
fn failed_creations(events: &[Arc<AgentEvent>]) -> Vec<String> {
    let mut branches: Vec<_> = events
        .iter()
        .filter_map(|event| match &event.kind {
            EventKind::BranchCreateFailed(data) => Some(match data {
                dim_agent_types::BranchCreateFailedData::Failed { branch, .. }
                | dim_agent_types::BranchCreateFailedData::Cancelled { branch, .. } => {
                    branch.clone()
                }
            }),
            _ => None,
        })
        .collect();
    branches.sort();
    branches
}
fn count(store: &Store, sql: &str, params: impl rusqlite::Params) -> i64 {
    store
        .connection()
        .query_row(sql, params, |row| row.get(0))
        .unwrap()
}
fn error(reply: &Value) -> (String, String) {
    (
        reply["error"]["data"]["appError"]
            .as_str()
            .unwrap_or_default()
            .to_owned(),
        reply["error"]["message"]
            .as_str()
            .unwrap_or_else(|| panic!("expected an error reply: {reply}"))
            .to_owned(),
    )
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mobile_fork_resolves_message_boundaries_without_creating_a_session() {
    let store = Store::new();
    let (server, agent) = launch_with_agent(Arc::new(MockTools), store.config()).await;
    let mut client = Client::new_version(&server, false, 4).await;
    let sid = session(&mut client).await;
    let request = |anchor: Value| json!({"sessionId":sid,"branchId":"main","anchor":anchor});
    let unattached = client
        .rpc(
            "session.fork.resolve",
            request(json!({"kind":"user","id":"missing"})),
        )
        .await;
    assert_eq!(error(&unattached).0, "invalid_params");
    assert_ok(
        &client
            .rpc("session.attach", json!({"sessionId":sid,"mobile":true}))
            .await,
    );
    assert!(
        client
            .features
            .as_array()
            .unwrap()
            .contains(&json!("session.fork.resolve"))
    );
    turn(&mut client, &sid, "first phone message").await;
    turn(&mut client, &sid, "second phone message").await;
    turn(&mut client, &sid, "tool:wait {\"millis\":1}").await;
    let source = agent.get_session(&sid).unwrap();
    let events = history(&source, "main").await;
    let second = events.iter().find(|event| {
        matches!(&event.kind, EventKind::InputMessage(data) if data.user.as_ref().is_some_and(|user| user.content == vec![dim_agent_types::ContentBlock::Text { text: "second phone message".into() }]))
    }).unwrap();
    let first_answer = events
        .iter()
        .find_map(|event| match &event.kind {
            EventKind::Text(data) if data.delta.contains("first phone message") => {
                Some((event.sequence, &data.request_id))
            }
            _ => None,
        })
        .unwrap();
    let tool_result = events
        .iter()
        .find(|event| matches!(&event.kind, EventKind::ToolResult(_)))
        .unwrap();
    let before = count(&store, "SELECT count(*) FROM session_catalog", []);
    let head = client
        .rpc(
            "session.fork.resolve",
            json!({"sessionId":sid,"branchId":"main"}),
        )
        .await;
    assert_ok(&head);
    assert_eq!(head["result"]["at"], source.sequence("main").unwrap());
    let user = client
        .rpc(
            "session.fork.resolve",
            request(json!({"kind":"user","id":second.id})),
        )
        .await;
    assert_ok(&user);
    assert_eq!(user["result"]["at"], second.sequence - 1);
    let assistant = client
        .rpc(
            "session.fork.resolve",
            request(json!({"kind":"assistant","id":first_answer.1})),
        )
        .await;
    assert_ok(&assistant);
    let cut = assistant["result"]["at"].as_u64().unwrap();
    assert!(cut >= first_answer.0 && cut < second.sequence);
    for (params, code) in [
        (
            request(json!({"kind":"result","id":tool_result.id})),
            "session_invalid_input",
        ),
        (
            request(json!({"kind":"assistant","id":"missing"})),
            "session_invalid_input",
        ),
        (
            json!({"sessionId":sid,"branchId":"child"}),
            "invalid_params",
        ),
    ] {
        let rejected = client.rpc("session.fork.resolve", params).await;
        assert_eq!(error(&rejected).0, code, "{rejected}");
    }
    assert_eq!(
        count(&store, "SELECT count(*) FROM session_catalog", []),
        before
    );
    let copy = forked(&fork(&mut client, &sid, cut).await);
    let found = client
        .rpc("session.catalog", json!({"sessionIds":[copy],"limit":1}))
        .await;
    assert_ok(&found);
    assert_eq!(found["result"]["sessions"][0]["sessionId"], copy);
    assert_ok(
        &client
            .rpc("session.attach", json!({"sessionId":copy,"mobile":true}))
            .await,
    );
    let read = client
        .rpc(
            "session.history.mobile",
            json!({"sessionId":copy,"branchId":"main"}),
        )
        .await;
    assert_ok(&read);
    assert!(read.to_string().contains("first phone message"));
    assert!(!read.to_string().contains("second phone message"));
    server.shutdown();
    server.join().await.unwrap();
}

/// Acceptance 3, 4 and 5: a fork at a rest point copies `main` through the
/// cut byte for byte with the content rows its events reference, copies no
/// line still open at the cut, and runs nothing until a client sends it
/// input, while the source's children go on unaffected. A restart reloads it
/// without a second failed creation.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_fork_copies_main_through_a_rest_point_and_starts_nothing() {
    let store = Store::new();
    let (server, agent) = launch_with_agent(Arc::new(MockTools), store.config()).await;
    let mut client = Client::new_version(&server, false, 3).await;
    assert!(
        client
            .features
            .as_array()
            .unwrap()
            .contains(&json!("session.fork"))
    );
    let mut params = create(json!(["wait", "branch"]));
    params["interactive"] = json!(false);
    let sid = forked(&client.rpc("session.create", params).await);
    turn(&mut client, &sid, "first").await;
    let source = agent.get_session(&sid).unwrap();

    let head = source.sequence("main").unwrap();
    let done = branch(&mut client, &sid, head, "tool:wait {\"millis\":400}").await;
    let running = branch(&mut client, &sid, head, "tool:wait {\"millis\":60000}").await;
    let steered = branch(&mut client, &sid, head, "hello").await;
    assert_ok(
        &client
            .rpc("session.idle", json!({"sessionId":sid,"branchId":steered}))
            .await,
    );
    tokio::time::timeout(Duration::from_secs(10), async {
        while !keys(&history(&source, &running).await).contains(&"step/tool-call") {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the running child starts its tool before the fork");
    let at = source.sequence("main").unwrap();
    let after = branch(&mut client, &sid, at, "hello").await;
    assert_ok(&client.rpc("session.submit", json!({"sessionId":sid,"branchId":steered,"text":"steer after the cut","mode":"steer"})).await);

    let reply = fork(&mut client, &sid, at).await;
    let fid = forked(&reply);
    assert_eq!(
        store
            .connection()
            .query_row(
                "SELECT preview FROM session_catalog WHERE session_id=?1",
                [&fid],
                |row| row.get::<_, String>(0)
            )
            .unwrap(),
        "first"
    );
    let children = vec![done.clone(), running.clone(), steered.clone()];
    let fork = agent.get_session(&fid).unwrap();
    let reply_sequence = reply["result"]["sequence"].as_u64().unwrap();
    // The reply is read from the published fork after its build returns; branch/resume at at + 2
    // is the floor, and nothing else follows it.
    assert!(
        (at + 2..=fork.sequence("main").unwrap()).contains(&reply_sequence),
        "the reply names the fork's main head when it is read: {reply_sequence}"
    );
    let copied = history(&fork, "main").await;
    let prefix = chain_events(&source, "main", ..=at).await.unwrap();
    let encode = |events: &[Arc<AgentEvent>]| -> Vec<Value> {
        events
            .iter()
            .map(|event| serde_json::to_value(event).unwrap())
            .collect()
    };
    assert_eq!(encode(&copied[..at as usize]), encode(&prefix));

    let rows = |sql: &str| count(&store, sql, [&fid, &sid]);
    assert_eq!(
        rows(
            "SELECT COUNT(*) FROM timeline_events f JOIN timeline_events s ON s.session_id=?2 \
             AND s.branch_id='main' AND s.sequence=f.sequence WHERE f.session_id=?1 \
             AND f.body=s.body AND f.kind=s.kind AND f.last_sequence=s.last_sequence \
             AND f.event_id IS s.event_id"
        ),
        count(
            &store,
            "SELECT COUNT(*) FROM timeline_events WHERE session_id=?1 AND branch_id='main' AND sequence<=?2",
            rusqlite::params![sid, at as i64],
        )
    );
    assert_eq!(
        count(
            &store,
            "SELECT COUNT(*) FROM timeline_events WHERE session_id=?1 AND branch_id<>'main'",
            [&fid]
        ),
        children.len() as i64,
        "a copied line holds its end and nothing of its work"
    );
    assert_eq!(
        count(
            &store,
            "SELECT COUNT(*) FROM timeline_events WHERE session_id=?1 AND branch_id<>'main' \
             AND kind='branch/end'",
            [&fid]
        ),
        children.len() as i64
    );
    assert_eq!(
        rows(
            "SELECT COUNT(*) FROM timeline_content c WHERE c.session_id=?1 AND ?2<>'' AND NOT EXISTS \
             (SELECT 1 FROM timeline_events e WHERE e.session_id=?1 AND instr(e.body, c.hash) > 0) AND NOT EXISTS \
             (SELECT 1 FROM timeline_content n WHERE n.session_id=?1 AND n.kind='node' AND instr(n.body, c.hash) > 0)"
        ),
        0,
        "every copied content row is referenced by a copied event or is the parent of a copied node"
    );
    assert_eq!(
        rows(
            "SELECT COUNT(*) FROM timeline_content f WHERE f.session_id=?1 AND NOT EXISTS \
             (SELECT 1 FROM timeline_content s WHERE s.session_id=?2 AND s.hash=f.hash AND s.body=f.body)"
        ),
        0
    );
    assert!(
        rows("SELECT COUNT(*) FROM timeline_content WHERE session_id=?1 AND ?2<>''")
            < rows("SELECT COUNT(*) FROM timeline_content WHERE session_id=?2 AND ?1<>''"),
        "the children's requests are not copied"
    );
    let configs: Vec<String> = store
        .connection()
        .prepare("SELECT config FROM agent_sessions WHERE session_id IN (?1, ?2)")
        .unwrap()
        .query_map([&fid, &sid], |row| row.get(0))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap();
    assert_eq!(configs.len(), 2);
    assert_eq!(configs[0], configs[1]);
    assert!(
        configs[0].contains("\"interactive\":false"),
        "{}",
        configs[0]
    );
    assert_eq!(
        rows(
            "SELECT COUNT(*) FROM session_owners f JOIN session_owners s ON s.session_id=?2 \
             AND s.agent_id=f.agent_id AND s.protocol_version=f.protocol_version WHERE f.session_id=?1"
        ),
        1
    );

    eventually("the finishing child ends", || {
        source.state(&done).is_ok_and(|state| !state.running)
    })
    .await;
    assert_ok(
        &client
            .rpc("session.idle", json!({"sessionId":sid,"branchId":steered}))
            .await,
    );
    assert!(history(&source, &steered).await.iter().any(|event| {
        matches!(&event.kind, EventKind::InputMessage(data)
            if data.user.as_ref().is_some_and(|user| matches!(&user.content[..],
                [dim_agent_types::ContentBlock::Text { text }] if text == "steer after the cut")))
    }));
    assert!(source.state(&running).unwrap().running);
    // A turn the fork accepts is ordered after everything its opening wrote, so
    // reading once the turn ends settles the opening.
    turn(&mut client, &fid, "in the fork").await;
    let settled = history(&fork, "main").await;
    let tail = &settled[at as usize..];
    assert_eq!(tail[0].kind.key(), "session/forked");
    let own = tail
        .iter()
        .position(
            |event| matches!(&event.kind, EventKind::InputMessage(data) if data.user.is_some()),
        )
        .expect("the fork's own input");
    let opening = &tail[..own];
    assert_eq!(
        opening
            .iter()
            .filter(|event| matches!(event.kind, EventKind::BranchResume(_)))
            .count(),
        1
    );
    assert_eq!(
        failed_creations(opening),
        Vec::<String>::new(),
        "{:?}",
        keys(opening)
    );
    // Every copied child was open at the cut, so the fork ends it: `branch/ended`
    // on main names the child and the source's own end fact, with no final message.
    let mut ends: Vec<&str> = opening
        .iter()
        .filter_map(|event| match &event.kind {
            EventKind::BranchEnded(data) => Some(data.branch.as_str()),
            _ => None,
        })
        .collect();
    ends.sort();
    let mut named: Vec<&str> = children.iter().map(String::as_str).collect();
    named.sort();
    assert_eq!(ends, named, "{:?}", keys(opening));
    for event in opening {
        if let EventKind::BranchEnded(data) = &event.kind {
            assert_eq!(
                data.source,
                dim_agent_types::BranchSource::Host {
                    operation_id: "session.fork".into()
                },
                "the fork's own end names its operation"
            );
        }
    }
    assert_eq!(
        opening
            .iter()
            .filter(|event| {
                !matches!(&event.kind, EventKind::InputMessage(data) if data.user.is_none())
                    && !matches!(event.kind, EventKind::InputApplied(_))
                    && !matches!(
                        event.kind.key(),
                        "input-queue/node" | "input-queue/recovered" | "prompt-state/recovered"
                    )
            })
            .count(),
        2 + children.len(),
        "the fork only initializes state and ends the lines it copied: {:?}",
        keys(opening)
    );
    assert!(
        !keys(opening).iter().any(|key| WORK.contains(key)),
        "the fork starts nothing: {:?}",
        keys(opening)
    );
    assert_eq!(fork.branches().len(), 1, "only main is active in the fork");
    let directories: Vec<(String, i64)> = store
        .connection()
        .prepare("SELECT branch_id, sequence FROM timeline_branches WHERE session_id=?1 ORDER BY branch_id")
        .unwrap()
        .query_map([&fid], |row| Ok((row.get(0)?, row.get(1)?)))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap();
    let mut expected: Vec<String> = children.clone();
    expected.push("main".into());
    expected.sort();
    assert_eq!(
        directories
            .iter()
            .map(|(id, _)| id.clone())
            .collect::<Vec<_>>(),
        expected,
        "a fork keeps every copied line's directory"
    );
    assert_eq!(
        directories
            .iter()
            .find(|(id, _)| id == "main")
            .expect("main's directory row")
            .1,
        fork.sequence("main").unwrap() as i64
    );
    assert!(
        directories
            .iter()
            .filter(|(id, _)| id != "main")
            .all(|(_, head)| *head == 1),
        "a copied line holds only its end: {directories:?}"
    );
    assert!(!directories.iter().any(|(id, _)| *id == after));
    let listed = client
        .rpc("session.branches", json!({"sessionId":fid}))
        .await;
    assert_ok(&listed);
    let rows = listed["result"]["branches"].as_array().unwrap();
    for child in &children {
        let row = rows
            .iter()
            .find(|row| row["branchId"] == child.as_str())
            .unwrap_or_else(|| panic!("{child} is listed: {listed}"));
        assert_eq!(row["state"], "ended", "the fork ends the copied line");
        let end = line_end(&line_events(&mut client, &fid, child).await);
        assert_eq!(
            end.source,
            dim_agent_types::BranchSource::Host {
                operation_id: "session.fork".into()
            }
        );
        assert_eq!(end.final_message, None);
        assert_eq!(
            row["endEvent"],
            end_sequence(&line_events(&mut client, &fid, child).await)
        );
        assert!(
            fork.state(child).is_err(),
            "{child} is not an open line of the fork"
        );
    }

    drop((client, fork, source, agent));
    server.shutdown();
    server.join().await.unwrap();
    let (server, agent) = launch_with_agent(Arc::new(MockTools), store.config()).await;
    let mut client = Client::new_version(&server, false, 3).await;
    assert_ok(&client.rpc("session.attach", json!({"sessionId":fid})).await);
    let fork = agent.get_session(&fid).unwrap();
    // As above, a turn accepted after the reload is ordered after everything the
    // reload wrote.
    turn(&mut client, &fid, "after the reload").await;
    let reloaded = history(&fork, "main").await;
    assert_eq!(
        failed_creations(&reloaded),
        Vec::<String>::new(),
        "a reload records no creation failure"
    );
    for child in &children {
        assert_eq!(
            line_events(&mut client, &fid, child).await.len(),
            1,
            "a reload writes no second end for {child}"
        );
    }
    assert_eq!(
        reloaded
            .iter()
            .filter(|event| matches!(&event.kind, EventKind::BranchEnded(_)))
            .count(),
        children.len(),
        "a reload repeats no end on main"
    );
    let resumed = reloaded
        .iter()
        .rposition(|event| matches!(event.kind, EventKind::BranchResume(_)))
        .expect("the reload resumes the fork's main");
    let input = reloaded
        .iter()
        .rposition(
            |event| matches!(&event.kind, EventKind::InputMessage(data) if data.user.is_some()),
        )
        .expect("the fork's own input");
    assert!(
        !keys(&reloaded[resumed..input])
            .iter()
            .any(|key| WORK.contains(key)),
        "the reload starts nothing: {:?}",
        keys(&reloaded[resumed..input])
    );
    assert!(
        keys(&reloaded).contains(&"turn/start"),
        "the fork runs the turn a client sends it"
    );
    drop((client, fork, agent));
    server.shutdown();
    server.join().await.unwrap();
}

/// A fork copies every child line `main` created by its cut and ends the ones
/// still open there, so nothing is reported as a failed creation and the source
/// keeps its work (S5c §6.3, #1978).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_fork_ends_the_child_branches_that_were_open_at_its_cut() {
    let store = Store::new();
    let (server, agent) = launch_with_agent(Arc::new(MockTools), store.config()).await;
    let mut client = Client::new_version(&server, false, 3).await;
    let mut params = create(json!(["wait", "branch"]));
    params["interactive"] = json!(false);
    let sid = forked(&client.rpc("session.create", params).await);
    turn(&mut client, &sid, "first").await;
    let source = agent.get_session(&sid).unwrap();
    let head = source.sequence("main").unwrap();
    let open = branch(&mut client, &sid, head, "tool:wait {\"millis\":1}").await;
    let ended = branch(&mut client, &sid, head, "tool:wait {\"millis\":1}").await;
    for line in [&open, &ended] {
        assert_ok(
            &client
                .rpc("session.idle", json!({"sessionId":sid,"branchId":line}))
                .await,
        );
        assert!(!history(&source, line).await.is_empty(), "{line} ran");
    }
    assert_ok(
        &client
            .rpc(
                "session.branch_end",
                json!({"sessionId":sid,"branchId":ended}),
            )
            .await,
    );
    tokio::time::timeout(Duration::from_secs(10), async {
        while !history(&source, "main").await.iter().any(
            |event| matches!(&event.kind, EventKind::BranchEnded(data) if data.branch == ended),
        ) {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the tree records the ended line on main");
    let recorded = ended_source(&history(&source, "main").await, &ended);
    let at = source.sequence("main").unwrap();

    let fid = forked(&fork(&mut client, &sid, at).await);
    let fork = agent.get_session(&fid).unwrap();
    // The fork's opening writes its facts before it accepts input, so a turn
    // that ends here settles everything the opening wrote.
    turn(&mut client, &fid, "in the fork").await;
    let copied = history(&fork, "main").await;
    assert_eq!(
        failed_creations(&copied),
        Vec::<String>::new(),
        "opening a fork records no creation failure: {:?}",
        keys(&copied)
    );
    let opening = &copied[at as usize..];
    assert_eq!(opening[0].kind.key(), "session/forked");
    // The line open at the cut is ended by the fork itself; the line already over
    // keeps the end the source recorded.
    assert_eq!(
        ended_source(opening, &open),
        dim_agent_types::BranchSource::Host {
            operation_id: "session.fork".into()
        }
    );
    assert_eq!(ended_source(&copied, &ended), recorded);
    let own = line_events(&mut client, &fid, &open).await;
    assert_eq!(own.len(), 1, "the copied line holds its end: {own:?}");
    let data = line_end(&own);
    assert_eq!(
        data.source,
        dim_agent_types::BranchSource::Host {
            operation_id: "session.fork".into()
        }
    );
    assert_eq!(data.final_message, None, "a fork owes no final message");
    assert!(
        line_events(&mut client, &fid, &ended).await.is_empty(),
        "the line that was over has no events in the fork"
    );
    let listed = client
        .rpc("session.branches", json!({"sessionId":fid}))
        .await;
    assert_ok(&listed);
    let row = |line: &str| -> Value {
        listed["result"]["branches"]
            .as_array()
            .unwrap()
            .iter()
            .find(|row| row["branchId"] == line)
            .cloned()
            .unwrap_or_else(|| panic!("{line} is listed: {listed}"))
    };
    assert_eq!(row(&open)["state"], "ended", "{listed}");
    assert_eq!(row(&ended)["state"], "ended", "{listed}");
    assert_eq!(
        row(&open)["endEvent"],
        end_sequence(&own),
        "the directory names the fork's end: {listed}"
    );
    assert_eq!(
        listed["result"]["branches"].as_array().unwrap().len(),
        3,
        "every copied line is listed: {listed}"
    );

    // The source keeps its work: its line is still open, has no end, and takes
    // input after the fork.
    assert!(
        source.state(&open).is_ok_and(|state| !state.running),
        "the source's line is still open"
    );
    assert!(!keys(&history(&source, &open).await).contains(&"branch/end"));
    let before = history(&source, &open).await.len();
    assert_ok(
        &client
            .rpc(
                "session.submit",
                json!({"sessionId":sid,"branchId":open,"text":"after the fork"}),
            )
            .await,
    );
    assert_ok(
        &client
            .rpc("session.idle", json!({"sessionId":sid,"branchId":open}))
            .await,
    );
    let grown = history(&source, &open).await;
    assert!(grown.len() > before, "the source's line runs its input");
    assert!(!keys(&grown).contains(&"branch/end"));

    // A reload keeps the ends it wrote and writes no second one.
    drop((client, fork, source, agent));
    server.shutdown();
    server.join().await.unwrap();
    let (server, agent) = launch_with_agent(Arc::new(MockTools), store.config()).await;
    let mut client = Client::new_version(&server, false, 3).await;
    assert_ok(&client.rpc("session.attach", json!({"sessionId":fid})).await);
    let fork = agent.get_session(&fid).unwrap();
    turn(&mut client, &fid, "after the reload").await;
    let reloaded = history(&fork, "main").await;
    assert_eq!(
        failed_creations(&reloaded),
        Vec::<String>::new(),
        "a reload records no creation failure"
    );
    assert_eq!(
        line_events(&mut client, &fid, &open).await.len(),
        1,
        "a reload writes no second end"
    );
    assert_eq!(
        reloaded
            .iter()
            .filter(
                |event| matches!(&event.kind, EventKind::BranchEnded(data) if data.branch == open)
            )
            .count(),
        1,
        "a reload repeats no end on main"
    );
    server.shutdown();
    server.join().await.unwrap();
}

/// The source `main` recorded for `line`'s end.
fn ended_source(events: &[Arc<AgentEvent>], line: &str) -> dim_agent_types::BranchSource {
    events
        .iter()
        .find_map(|event| match &event.kind {
            EventKind::BranchEnded(data) if data.branch == line => Some(data.source.clone()),
            _ => None,
        })
        .unwrap_or_else(|| panic!("{line} has an end on main"))
}

/// A fork of a fork copies the ends the first fork wrote: the line stays over
/// with the same `endEvent` and neither fork writes a second one (S5c §6.3).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_fork_of_a_fork_keeps_the_ends_it_copied() {
    let store = Store::new();
    let (server, agent) = launch_with_agent(Arc::new(MockTools), store.config()).await;
    let mut client = Client::new_version(&server, false, 3).await;
    let mut params = create(json!(["wait", "branch"]));
    params["interactive"] = json!(false);
    let sid = forked(&client.rpc("session.create", params).await);
    turn(&mut client, &sid, "first").await;
    let source = agent.get_session(&sid).unwrap();
    let head = source.sequence("main").unwrap();
    let child = branch(&mut client, &sid, head, "tool:wait {\"millis\":1}").await;
    assert_ok(
        &client
            .rpc("session.idle", json!({"sessionId":sid,"branchId":child}))
            .await,
    );
    let at = source.sequence("main").unwrap();
    let fid = forked(&fork(&mut client, &sid, at).await);
    let first = agent.get_session(&fid).unwrap();
    turn(&mut client, &fid, "in the fork").await;
    let first_end = history(&first, "main")
        .await
        .iter()
        .find_map(|event| match &event.kind {
            EventKind::BranchEnded(data) if data.branch == child => Some(data.end_event),
            _ => None,
        })
        .expect("the fork ends the copied line");

    let at = first.sequence("main").unwrap();
    let gid = forked(&fork(&mut client, &fid, at).await);
    let second = agent.get_session(&gid).unwrap();
    turn(&mut client, &gid, "in the fork of the fork").await;
    let copied = history(&second, "main").await;
    assert_eq!(
        failed_creations(&copied),
        Vec::<String>::new(),
        "a fork of a fork records no creation failure: {:?}",
        keys(&copied)
    );
    let ends: Vec<u64> = copied
        .iter()
        .filter_map(|event| match &event.kind {
            EventKind::BranchEnded(data) if data.branch == child => Some(data.end_event),
            _ => None,
        })
        .collect();
    assert_eq!(ends, [first_end], "the copies agree on the end");
    assert!(
        line_events(&mut client, &gid, &child).await.is_empty(),
        "the ended line keeps no events in either fork"
    );
    let listed = client
        .rpc("session.branches", json!({"sessionId":gid}))
        .await;
    assert_ok(&listed);
    let row = listed["result"]["branches"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["branchId"] == child.as_str())
        .cloned()
        .unwrap_or_else(|| panic!("the line is listed: {listed}"));
    assert_eq!(row["state"], "ended", "{listed}");
    assert_eq!(row["endEvent"], first_end, "{listed}");
    server.shutdown();
    server.join().await.unwrap();
}

/// A branch's cut is at most its parent's published head: `session.branch_create`
/// checks it before any read and creates nothing when the cut is a future one.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_branch_create_at_a_future_sequence_is_refused() {
    let store = Store::new();
    let (server, agent) = launch_with_agent(Arc::new(MockTools), store.config()).await;
    let mut client = Client::new_version(&server, false, 3).await;
    let mut params = create(json!(["wait", "branch"]));
    params["interactive"] = json!(false);
    let sid = forked(&client.rpc("session.create", params).await);
    turn(&mut client, &sid, "hello").await;
    let head = agent.get_session(&sid).unwrap().sequence("main").unwrap();
    let branches = |store: &Store| -> i64 {
        store
            .connection()
            .query_row(
                "SELECT COUNT(*) FROM timeline_branches WHERE session_id=?1",
                [&sid],
                |row| row.get(0),
            )
            .unwrap()
    };
    let before = branches(&store);
    let refused = client
        .rpc(
            "session.branch_create",
            json!({"sessionId":sid,"parentBranchId":"main","at":head+1,"prompt":"child"}),
        )
        .await;
    let (code, message) = error(&refused);
    assert_eq!(code, "session_invalid_input", "{message}");
    assert!(message.contains("future"), "{message}");
    assert_eq!(
        branches(&store),
        before,
        "a refused creation adds no branch"
    );
    server.shutdown();
    server.join().await.unwrap();
}

/// Acceptance 6: cuts that are beyond the head, inside a batch, outside a
/// context boundary or not a rest point, unknown sources and other
/// protocols are refused and create nothing. The inputs D1 lets rest at a
/// cut, a withdrawn Queue input and a Steer input stopped before it was
/// consumed, do not refuse it, and the fork runs neither. `at` 0 forks a
/// Session with the source's configuration and no event.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_fork_is_refused_unless_the_cut_is_a_rest_point() {
    let store = Store::new();
    let (server, agent) = launch_with_agent(Arc::new(MockTools), store.config()).await;
    let mut client = Client::new_version(&server, false, 3).await;
    let sid = session(&mut client).await;
    turn(&mut client, &sid, "tool:wait {\"millis\":1}").await;
    let source = agent.get_session(&sid).unwrap();
    let events = history(&source, "main").await;
    let head = source.sequence("main").unwrap();
    let sessions = || count(&store, "SELECT COUNT(*) FROM agent_sessions", []);
    let before = sessions();
    let position = |key: &str| {
        events
            .iter()
            .find(|event| event.kind.key() == key)
            .unwrap()
            .sequence
    };
    for (at, cause) in [
        (head + 1, "future"),
        (position("step/tool-call"), "without results"),
        (
            events
                .iter()
                .find(|event| matches!(&event.kind, EventKind::InputMessage(data) if data.user.is_some()))
                .unwrap()
                .sequence,
            "an input is waiting to be consumed",
        ),
        (position("turn/start"), "a turn is open"),
    ] {
        let (code, message) = error(&fork(&mut client, &sid, at).await);
        assert_eq!(code, "session_invalid_input", "{at}: {message}");
        assert!(message.contains(cause), "{at}: {message}");
    }
    assert_eq!(
        error(&fork(&mut client, &uuid::Uuid::new_v4().to_string(), 0).await).0,
        "session_closed"
    );
    for params in [
        json!({"sessionId":sid}),
        json!({"sessionId":sid,"at":-1}),
        json!({"sessionId":sid,"at":0,"branchId":"main"}),
    ] {
        assert_eq!(
            client.rpc("session.fork", params).await["error"]["code"],
            -32602
        );
    }
    let mut v2 = Client::new_version(&server, false, 2).await;
    assert_eq!(
        error(
            &v2.rpc("session.fork", json!({"sessionId":sid,"at":0}))
                .await
        )
        .0,
        "unknown_method"
    );
    assert_eq!(sessions(), before, "a refused fork creates nothing");

    assert_ok(
        &client
            .rpc(
                "session.submit",
                json!({"sessionId":sid,"branchId":"main","text":"tool:wait {\"millis\":2000}"}),
            )
            .await,
    );
    let held = client
        .rpc(
            "session.submit",
            json!({"sessionId":sid,"branchId":"main","text":"held","mode":"queue"}),
        )
        .await;
    let held = held["result"]["event"]["id"].as_str().unwrap().to_owned();
    let withdrawn = client
        .rpc(
            "session.input.withdraw",
            json!({"sessionId":sid,"branchId":"main","inputId":held}),
        )
        .await;
    assert_eq!(withdrawn["result"]["status"], "deleted", "{withdrawn}");
    assert_ok(
        &client
            .rpc("session.idle", json!({"sessionId":sid,"branchId":"main"}))
            .await,
    );
    let withdrawn_at = source.sequence("main").unwrap();
    assert!(keys(&history(&source, "main").await).contains(&"input/deleted"));
    let rested = forked(&fork(&mut client, &sid, withdrawn_at).await);
    let rested = agent.get_session(&rested).unwrap();

    // A Steer input applied before a stop and not consumed may stay at the
    // cut (D1): a reload does not run it, and it joins the next request a
    // client's input starts in the fork.
    let calls = |events: &[Arc<AgentEvent>]| {
        keys(events)
            .into_iter()
            .filter(|key| *key == "step/tool-call")
            .count()
    };
    let before = calls(&history(&source, "main").await);
    assert_ok(
        &client
            .rpc(
                "session.submit",
                json!({"sessionId":sid,"branchId":"main","text":"tool:wait {\"millis\":60000}"}),
            )
            .await,
    );
    tokio::time::timeout(Duration::from_secs(10), async {
        while calls(&history(&source, "main").await) == before {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the turn runs its tool batch");
    let steer = client
        .rpc(
            "session.submit",
            json!({"sessionId":sid,"branchId":"main","text":"steered","mode":"steer"}),
        )
        .await;
    let steer = steer["result"]["event"]["id"].as_str().unwrap().to_owned();
    let input = |events: &[Arc<AgentEvent>], applied: bool| {
        events.iter().any(|event| match &event.kind {
            EventKind::InputApplied(data) if applied => data.input_id == steer,
            EventKind::InputConsumed(data) if !applied => data.input_id == steer,
            _ => false,
        })
    };
    tokio::time::timeout(Duration::from_secs(10), async {
        while !input(&history(&source, "main").await, true) {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the steer is applied during the tool batch");
    let main = json!({"sessionId":sid,"branchId":"main"});
    assert_ok(&client.rpc("session.stop", main.clone()).await);
    assert_ok(&client.rpc("session.idle", main).await);
    assert!(
        !input(&history(&source, "main").await, false),
        "the stop left the steer unconsumed"
    );
    let at = source.sequence("main").unwrap();
    let fid = forked(&fork(&mut client, &sid, at).await);
    let stopped = agent.get_session(&fid).unwrap();
    tokio::time::sleep(Duration::from_millis(300)).await;
    for (fork, at) in [(&rested, withdrawn_at), (&stopped, at)] {
        let tail = history(fork, "main").await.split_off(at as usize);
        assert!(
            !keys(&tail).iter().any(|key| WORK.contains(key)),
            "{:?}",
            keys(&tail)
        );
    }
    turn(&mut client, &fid, "in the fork").await;
    assert!(
        input(&history(&stopped, "main").await, false),
        "the steer joins the fork's next request"
    );

    let fid = forked(&fork(&mut client, &sid, 0).await);
    let empty = history(&agent.get_session(&fid).unwrap(), "main").await;
    assert_eq!(empty[0].kind.key(), "branch/start");
    assert!(!keys(&empty).iter().any(|key| WORK.contains(key)));
    drop((client, v2, source, rested, stopped, agent));
    server.shutdown();
    server.join().await.unwrap();

    let server = launch(Arc::new(MockTools), ServerConfig::default()).await;
    let mut client = Client::new_version(&server, false, 3).await;
    let features = client.features.as_array().unwrap();
    assert!(features.contains(&json!("session.delete")));
    assert!(!features.contains(&json!("session.fork")));
    let sid = session(&mut client).await;
    assert_eq!(error(&fork(&mut client, &sid, 0).await).0, "unknown_method");
    assert_ok(&client.rpc("session.delete", json!({"sessionId":sid})).await);
    assert!(server.agent().unwrap().get_session(&sid).is_none());
    drop(client);
    server.shutdown();
    server.join().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn fork_checks_rest_points_without_scanning_completed_history() {
    use dim_agent_runtime::{Timeline, TimelineKey};
    use dim_agent_types::{
        BranchResumeData, EventDraft, ExecEndedData, ExecStartedData, ExecStatus, ExtensionEvent,
        InputAppliedData, InputBlock, InputConsumedData, InputDeletedData, InputHandover,
        InputMessageData, InputMode, ToolResult, TurnEndData, TurnStartData,
    };
    use dim_app_server::storage::{SessionStore, SqliteStorage, SqliteTimelineStore};

    let started_task = |id: &str| {
        EventKind::ExecStarted(ExecStartedData {
            turn_id: id.into(),
            request_id: id.into(),
            call_id: id.into(),
            task_id: id.into(),
            description: "completed fixture".into(),
            title: None,
            output_path: String::new(),
        })
    };
    let ended_task = |id: &str| {
        EventKind::ExecEnded(ExecEndedData {
            task_id: id.into(),
            status: ExecStatus::Completed,
            result: ToolResult::text("done"),
        })
    };
    let wake = |id: &str, ended: &str| {
        let mut draft = EventDraft::from(EventKind::InputMessage(InputMessageData::text(
            "done",
            Some(InputMode::Steer),
        )))
        .with_id(id);
        draft.tags = Some(vec![format!("exec-wake-result:{ended}")]);
        draft
    };
    let mut costs = Vec::new();
    for (noise, turns) in [(64, 1), (16_384, 1), (64, 2_050)] {
        let store = Store::new();
        let (server, _) = launch_with_agent(Arc::new(MockTools), store.config()).await;
        let mut client = Client::new_version(&server, false, 3).await;
        let sid = session(&mut client).await;
        turn(&mut client, &sid, "ready").await;
        drop(client);
        server.shutdown();
        server.join().await.unwrap();

        let database = SqliteStorage::open(store.database()).unwrap();
        let native = SqliteTimelineStore::new(database.clone());
        let timeline = Timeline::restore(
            rutis::Ctx::root().unwrap(),
            TimelineKey {
                session_id: sid.clone(),
                branch_id: "main".into(),
            },
            vec![],
            native.clone(),
        )
        .await
        .unwrap();
        timeline
            .append(EventKind::BranchResume(BranchResumeData {}).into())
            .unwrap();
        timeline
            .append(started_task("pending-task").into())
            .unwrap();
        let pending = timeline
            .append(
                EventKind::InputMessage(InputMessageData {
                    mode: Some(InputMode::Queue),
                    handover: (turns > 1).then(|| InputHandover {
                        turn_id: "pending-handover".into(),
                        request_id: "pending-handover".into(),
                    }),
                    blocks: vec![InputBlock::Raw {
                        text: "withdrawn after the historical cut".into(),
                        key: None,
                        retire: false,
                    }],
                    ..Default::default()
                })
                .into(),
            )
            .unwrap();
        let mut facts = (0..noise)
            .map(|index| {
                EventDraft::from(EventKind::Extension(
                    ExtensionEvent::new("fork-probe", "noise", json!({"index":index})).unwrap(),
                ))
            })
            .collect::<Vec<_>>();
        for index in 0..turns {
            let id = format!("completed-{index}");
            let ended = format!("ended-{index}");
            let wake_id = format!("wake-{index}");
            facts.extend([
                EventDraft::from(EventKind::InputMessage(InputMessageData::text(
                    "completed",
                    Some(InputMode::Queue),
                )))
                .with_id(&id),
                EventKind::InputApplied(InputAppliedData {
                    ios_execution: None,
                    input_id: id.clone(),
                    mode: Some(InputMode::Queue),
                })
                .into(),
                EventKind::InputConsumed(InputConsumedData {
                    input_id: id.clone(),
                })
                .into(),
                EventKind::TurnStart(TurnStartData {
                    turn_id: id.clone(),
                })
                .into(),
                started_task(&id).into(),
                EventDraft::from(ended_task(&id)).with_id(&ended),
                wake(&wake_id, &ended),
                EventKind::InputApplied(InputAppliedData {
                    ios_execution: None,
                    input_id: wake_id.clone(),
                    mode: Some(InputMode::Steer),
                })
                .into(),
                EventKind::InputConsumed(InputConsumedData { input_id: wake_id }).into(),
                EventKind::TurnEnd(TurnEndData {
                    turn_id: id,
                    outcome: dim_agent_types::TurnOutcome::Completed {
                        reason: "done".into(),
                    },
                })
                .into(),
            ]);
        }
        for batch in facts.chunks(256) {
            timeline
                .append_batch_registered(batch.to_vec(), |_| Ok(()))
                .unwrap();
        }
        let retained = timeline
            .append(
                EventKind::InputMessage(InputMessageData::text(
                    "retained",
                    Some(InputMode::Append),
                ))
                .into(),
            )
            .unwrap();
        let compaction = serde_json::from_value(json!({
            "through":retained.sequence,"status":"completed","retain_from":retained.id,
            "replacement":[{"role":"user","content":"summary"}],
            "strategy":"summary","diagnostics":{
                "reason":"auto","trigger":"threshold","estimatedInputTokens":1,
                "entriesReplaced":1,"modelCallCount":1,"durationMs":1,"strategy":{"kind":"summary"}
            },"context_baseline":[]
        }))
        .unwrap();
        timeline
            .append(EventKind::ContextCompaction(compaction).into())
            .unwrap();
        let waiting_at = timeline.committed();
        let deleted = timeline
            .append(
                EventKind::InputDeleted(InputDeletedData {
                    reason: None,
                    input_id: pending.id.clone(),
                })
                .into(),
            )
            .unwrap();
        let ended = timeline.append(ended_task("pending-task").into()).unwrap();
        timeline
            .append_batch_registered(
                vec![
                    wake("pending-wake", &ended.id),
                    EventKind::InputApplied(InputAppliedData {
                        ios_execution: None,
                        input_id: "pending-wake".into(),
                        mode: Some(InputMode::Steer),
                    })
                    .into(),
                    EventKind::InputConsumed(InputConsumedData {
                        input_id: "pending-wake".into(),
                    })
                    .into(),
                ],
                |_| Ok(()),
            )
            .unwrap();
        let rested_at = timeline.committed();
        native.close().await.unwrap();
        assert_eq!(timeline.sequence(), rested_at);
        database.close().await.unwrap();
        drop((timeline, native, database));

        let (server, agent) = launch_with_agent(Arc::new(MockTools), store.config()).await;
        let mut client = Client::new_version(&server, false, 3).await;
        assert_ok(&client.rpc("session.attach", json!({"sessionId":sid})).await);
        assert_ok(
            &client
                .rpc("session.idle", json!({"sessionId":sid,"branchId":"main"}))
                .await,
        );
        let storage = server.service::<SessionStore>().unwrap();
        let mut scenario_costs = Vec::new();
        for (at, cause) in [
            (waiting_at, "an input is waiting to be consumed"),
            (deleted.sequence, "a background task is running"),
            (ended.sequence, "a background task has not woken the branch"),
        ] {
            storage.timeline_diagnostics().record_query_statistics();
            let started = std::time::Instant::now();
            let (code, message) = error(&fork(&mut client, &sid, at).await);
            let elapsed = started.elapsed();
            let statements = storage.timeline_diagnostics().take_query_statistics();
            let steps: i64 = statements.iter().map(|stat| i64::from(stat.vm_steps)).sum();
            assert_eq!(code, "session_invalid_input");
            assert!(message.contains(cause), "{at}: {message}");
            assert!(steps > 0, "the wire check must record native query work");
            scenario_costs.push(steps);
            eprintln!(
                "fork rest-point check: noise={noise}, turns={turns}, cause={cause}, vm_steps={steps}, elapsed={elapsed:?}"
            );
        }
        costs.push(scenario_costs);

        let fid = forked(&fork(&mut client, &sid, rested_at).await);
        let target = agent.get_session(&fid).unwrap();
        let copied = history(&target, "main").await;
        assert_eq!(
            copied
                .iter()
                .filter(|event| event.kind.key() == "fork-probe/noise")
                .count(),
            noise,
            "rest-point queries must not change the store-side copy"
        );
        assert!(
            !copied
                .iter()
                .filter(|event| event.sequence > rested_at)
                .any(|event| WORK.contains(&event.kind.key())),
            "the withdrawn input must not run in the fork"
        );
        drop((target, agent, client));
        server.shutdown();
        server.join().await.unwrap();
    }
    assert!(
        costs.iter().all(|scenario| scenario
            .iter()
            .zip(&costs[0])
            .all(|(steps, baseline)| *steps <= baseline * 2)),
        "completed and irrelevant history must not drive fork validation reads: {costs:?}"
    );
}

/// Acceptance 7 (#127): a fork of a leader whose request to a member is
/// open at the cut records a failed result and starts no turn; the source's
/// member keeps working and its result reaches the source.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_fork_of_a_leader_does_not_stop_the_source_member() {
    let store = Store::new();
    let gate = Arc::new(tokio::sync::Semaphore::new(0));
    let mut config = store.config();
    config
        .session_defaults
        .tools
        .get_or_insert_default()
        .push("hold".into());
    let (server, agent) = launch_with_agent(
        Arc::new(super::collaboration::GateTools(gate.clone())),
        config,
    )
    .await;
    let mut client = Client::new_version(&server, false, 3).await;
    let created = client
        .rpc(
            "session.create",
            json!({"cwd": std::env::temp_dir(), "tools": ["echo", "wait", "agent", "hold"],
                "permissionPolicy": {"allowedTools": ["echo", "wait", "agent", "hold"]}}),
        )
        .await;
    let lead = forked(&created);
    let agent_id = client.rpc("agent.list", json!({})).await["result"][0]["agentId"]
        .as_str()
        .unwrap()
        .to_owned();
    let request = json!({"action":"request","agentId":agent_id,"prompt":"tool:hold {}"});
    turn(&mut client, &lead, &format!("tool:agent {request}")).await;
    let leader = agent.get_session(&lead).unwrap();
    let events = history(&leader, "main").await;
    let member = events
        .iter()
        .find_map(|event| match &event.kind {
            EventKind::CollaborationDelivered(data) => match &data.delivery {
                dim_agent_types::CollaborationDelivery::Ok { session_id, .. } => {
                    Some(session_id.clone())
                }
                _ => None,
            },
            _ => None,
        })
        .expect("the request was delivered");
    assert!(
        !keys(&events).contains(&"collaboration/result"),
        "the request is open at the cut"
    );
    let member_session = agent.get_session(&member).unwrap();
    assert!(member_session.state("main").unwrap().running);

    let at = leader.sequence("main").unwrap();
    let fid = forked(&fork(&mut client, &lead, at).await);
    let fork = agent.get_session(&fid).unwrap();
    let mut tail = vec![];
    for _ in 0..500 {
        tail = history(&fork, "main").await.split_off(at as usize);
        if keys(&tail).contains(&"collaboration/result") {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let result = tail
        .iter()
        .find_map(|event| match &event.kind {
            EventKind::CollaborationResult(data) => Some(data.clone()),
            _ => None,
        })
        .expect("the fork settles the copied request");
    assert_eq!(result.session_id, member);
    assert!(matches!(
        result.outcome,
        dim_agent_types::CollaborationOutcome::Failed { ref reason } if reason == "capability reloading"
    ));
    assert!(member_session.state("main").unwrap().running);
    assert!(
        !keys(&history(&member_session, "main").await).contains(&"stop/interrupt"),
        "the fork did not stop the source's member"
    );
    gate.add_permits(1);
    let mut reported = false;
    for _ in 0..500 {
        let events = history(&leader, "main").await;
        reported = events.iter().any(|event| {
            matches!(&event.kind, EventKind::CollaborationResult(data)
                if data.session_id == member
                    && data.outcome == dim_agent_types::CollaborationOutcome::Completed)
        });
        if reported {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(reported, "the member's result reaches the source");
    let tail = history(&fork, "main").await.split_off(at as usize);
    assert!(
        !keys(&tail).iter().any(|key| WORK.contains(key)),
        "{:?}",
        keys(&tail)
    );
    assert!(
        !tail
            .iter()
            .any(|event| matches!(&event.kind, EventKind::InputMessage(data) if data.mode == Some(dim_agent_types::InputMode::Steer)))
    );
    drop((client, fork, leader, member_session, agent));
    server.shutdown();
    server.join().await.unwrap();
}

/// Acceptance 8: a fork owns its source's Session files, keeps them after
/// the source is deleted, and its own delete releases them. A delete and a
/// fork of the same source either leave the fork with the files or refuse
/// the fork; never a fork without them.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_fork_shares_session_files_and_outlives_its_source() {
    let store = Store::new();
    let (server, agent) = launch_with_agent(Arc::new(MockTools), store.config()).await;
    let mut client = Client::new_version(&server, false, 3).await;
    let sid = session(&mut client).await;
    turn(&mut client, &sid, "first").await;
    let file = store.own_file(&sid);
    let at = agent.get_session(&sid).unwrap().sequence("main").unwrap();
    let fid = forked(&fork(&mut client, &sid, at).await);
    let owners = |file: &str| {
        let mut owners: Vec<String> = store
            .connection()
            .prepare(
                "SELECT session_id FROM session_file_owners WHERE file_id=?1 ORDER BY session_id",
            )
            .unwrap()
            .query_map([file], |row| row.get(0))
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap();
        owners.sort();
        owners
    };
    let mut both = vec![sid.clone(), fid.clone()];
    both.sort();
    assert_eq!(owners(&file), both);
    assert_ok(&client.rpc("session.delete", json!({"sessionId":sid})).await);
    assert_eq!(owners(&file), std::slice::from_ref(&fid));
    drop(agent);
    server.shutdown();
    server.join().await.unwrap();
    let (server, agent) = launch_with_agent(Arc::new(MockTools), store.config()).await;
    let mut client = Client::new_version(&server, false, 3).await;
    assert_ok(&client.rpc("session.attach", json!({"sessionId":fid})).await);
    assert_eq!(
        std::fs::read(store.file(&file).join("paste.txt")).unwrap(),
        b"pasted"
    );
    assert_ok(&client.rpc("session.delete", json!({"sessionId":fid})).await);
    eventually("the last owner's file is swept", || {
        store.file_rows(&file) == 0 && !store.file(&file).exists()
    })
    .await;

    let sid = session(&mut client).await;
    let at = agent.get_session(&sid).unwrap().sequence("main").unwrap();
    assert_ok(&client.rpc("session.delete", json!({"sessionId":sid})).await);
    assert_eq!(
        error(&fork(&mut client, &sid, at).await).0,
        "session_closed"
    );
    for _ in 0..8 {
        let sid = session(&mut client).await;
        turn(&mut client, &sid, "raced").await;
        let file = store.own_file(&sid);
        let at = agent.get_session(&sid).unwrap().sequence("main").unwrap();
        let mut deleter = Client::new_version(&server, false, 3).await;
        let (forked, deleted) = tokio::join!(
            fork(&mut client, &sid, at),
            deleter.rpc("session.delete", json!({"sessionId":sid}))
        );
        assert_ok(&deleted);
        assert!(store.rows(&sid).is_empty());
        match forked["result"]["sessionId"].as_str() {
            Some(fid) => {
                assert_eq!(owners(&file), [fid.to_owned()]);
                assert_eq!(store.file_rows(&file), 1);
            }
            None => {
                assert_eq!(error(&forked).0, "session_closed", "{forked}");
                eventually("the source's file is swept", || store.file_rows(&file) == 0).await;
            }
        }
    }
    drop((client, agent));
    server.shutdown();
    server.join().await.unwrap();
}

/// A configured-model daemon with the local execution tools, the mock model
/// and its store in `store`'s directory: the daemon gives WorkspaceTools
/// `command-output/` there, as the product does.
pub(super) async fn launch_configured(
    store: &Store,
    work: &std::path::Path,
) -> (RunningServer, dim_agent_runtime::Agent) {
    use dim_agent_aimux::{AimuxModels, config::ModelConfigFile};
    use dim_agent_capabilities::{
        model_provider::ModelProviderPlugin, workspace_tools::WorkspaceToolsConfig,
    };
    let models = Arc::new(
        AimuxModels::from_config(
            serde_json::from_value::<ModelConfigFile>(json!({
                "defaultModel":{"providerId":"local","modelId":"alpha"},
                "providers":[{"id":"local","kind":"openai-compatible","baseUrl":"http://127.0.0.1:9/v1",
                    "models":[{"id":"alpha","contextWindow":128000,"maxOutputTokens":4096,"config":{"maxTokens":64}},{"id":"beta","contextWindow":128000,"maxOutputTokens":4096,"config":{"maxTokens":64}}]}]
            }))
            .unwrap(),
        )
        .unwrap(),
    );
    let mut builder = AgentBuilder::new(AgentConfig {
        model: models.default_model().clone(),
        ..Default::default()
    });
    defaults::install_local_execution(
        &mut builder,
        ModelProviderPlugin::new,
        WorkspaceToolsConfig {
            boundary: None,
            output_root: store
                .0
                .join(dim_app_server::storage::COMMAND_OUTPUT_DIRECTORY),
        },
        dim_agent_capabilities::timeline_tree::BranchToolConfig::default(),
    );
    dim_app_server::permission_rules::install(&mut builder);
    defaults::mock_model_hosts(&mut builder);
    let server = serve(
        builder,
        ServerConfig {
            target_home: Some(store.0.clone()),
            model_catalog: Some(models.clone()),
            unix_path: Some({
                use std::os::unix::fs::DirBuilderExt;
                let directory = std::path::PathBuf::from("/tmp")
                    .join(format!("ds5c-{}", &uuid::Uuid::new_v4().to_string()[..8]));
                std::fs::DirBuilder::new()
                    .mode(0o700)
                    .create(&directory)
                    .unwrap();
                directory.join("server.sock")
            }),
            file_roots: vec![work.to_path_buf()],
            session_defaults: dim_agent_runtime::SessionConfig {
                cwd: work.to_str().unwrap().into(),
                model: dim_agent_types::ModelSelection {
                    provider_id: "local".into(),
                    model_id: "alpha".into(),
                    capability_snapshot: None,
                    config: None,
                    metadata: None,
                },
                tools: Some(vec!["exec".into()]),
                ..Default::default()
            },
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let agent = server.agent().unwrap();
    (server, agent)
}

/// Acceptance 4, 5 and 6 with the real BackgroundExec: cuts with a task
/// running, its wake not posted or its wake not consumed are refused; a
/// child's running task does not keep `main` from resting, and the fork gets
/// that child as a directory without events; at a rest point the fork keeps
/// the source's permission preset and model and starts no command. Deleting
/// the source removes its real command output.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_fork_waits_for_background_work_and_keeps_preset_and_model() {
    let store = Store::new();
    let work = store.0.join("work");
    std::fs::create_dir_all(&work).unwrap();
    let (server, _) = launch_configured(&store, &work).await;
    let mut client = Client::new_version(&server, false, 3).await;
    let created = client
        .rpc(
            "session.create",
            json!({"cwd":work,"tools":["exec","branch"],"permissionPolicy":{"preset":"workspace-write","allowedTools":["exec"]}}),
        )
        .await;
    let sid = forked(&created);
    drop(client);
    let socket = server.unix_path.clone().unwrap();
    server.shutdown();
    server.join().await.unwrap();
    let _ = std::fs::remove_dir_all(socket.parent().unwrap());
    let (server, agent) = launch_configured(&store, &work).await;
    let mut client = Client::new_version(&server, false, 3).await;
    assert_ok(&client.rpc("session.attach", json!({"sessionId":sid})).await);
    let source = agent.get_session(&sid).unwrap();
    assert!(history(&source, "main").await.iter().any(|event| matches!(
        &event.kind,
        EventKind::StopInterrupt(data) if data.scope == dim_agent_types::InterruptScope::Branch
    )));
    let main = json!({"sessionId":sid,"branchId":"main"});
    assert_ok(&client.rpc("session.submit", json!({"sessionId":sid,"branchId":"main","text":"tool:exec {\"command\":\"sleep 1; printf finished\",\"runInBackground\":true,\"timeoutMs\":-1}"})).await);
    let mut events = vec![];
    for _ in 0..1000 {
        events = history(&source, "main").await;
        let keys = keys(&events);
        let ended = keys.iter().position(|key| *key == "exec/ended");
        if ended.is_some_and(|ended| keys[ended..].contains(&"turn/end")) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_ok(&client.rpc("session.idle", main.clone()).await);
    assert!(store.output(&sid).exists(), "the command wrote its output");
    let position = |key: &str| {
        events
            .iter()
            .find(|event| event.kind.key() == key)
            .unwrap_or_else(|| panic!("{key} in {:?}", keys(&events)))
            .sequence
    };
    let wake = events
        .iter()
        .find(|event| {
            event
                .tags
                .iter()
                .flatten()
                .any(|tag| tag.starts_with("exec-wake-result:"))
        })
        .unwrap()
        .sequence;
    let first_turn_end = position("turn/end");
    assert!(first_turn_end < position("exec/ended"));
    for (at, cause) in [
        (first_turn_end, "a background task is running"),
        (
            position("exec/ended"),
            "a background task has not woken the branch",
        ),
        (wake, "an input is waiting to be consumed"),
    ] {
        let (code, message) = error(&fork(&mut client, &sid, at).await);
        assert_eq!(code, "session_invalid_input", "{at}: {message}");
        assert!(message.contains(cause), "{at}: {message}");
    }

    let head = source.sequence("main").unwrap();
    let child = branch(
        &mut client,
        &sid,
        head,
        "tool:exec {\"command\":\"sleep 60\",\"runInBackground\":true,\"timeoutMs\":-1}",
    )
    .await;
    tokio::time::timeout(Duration::from_secs(10), async {
        while !keys(&branch_events(&source, &child, ..).await.unwrap()).contains(&"exec/started") {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the child starts its background task");

    let policy = client.rpc("session.permission.get", main.clone()).await;
    assert_ok(&client.rpc("session.permission.update", json!({"sessionId":sid,"branchId":"main","expectedVersion":policy["result"]["version"],"policy":{"preset":"read-only","allowedTools":["exec"],"disallowedTools":[]}})).await);
    let updated = client
        .rpc(
            "session.model.update",
            json!({"sessionId":sid,"branchId":"main","providerId":"local","modelId":"beta"}),
        )
        .await;
    assert_ok(&updated);
    assert_ok(&client.rpc("session.idle", main.clone()).await);
    let policy = client.rpc("session.permission.get", main.clone()).await;
    assert_eq!(policy["result"]["policy"]["preset"], "read-only");
    let inside: i64 = store
        .connection()
        .query_row(
            "SELECT sequence FROM timeline_events WHERE session_id=?1 AND branch_id='main' \
             AND json_extract(body, '$.record.batch_end') > sequence LIMIT 1",
            [&sid],
            |row| row.get(0),
        )
        .unwrap();
    let (code, message) = error(&fork(&mut client, &sid, inside as u64).await);
    assert_eq!(code, "session_invalid_input");
    assert!(message.contains("inside an atomic batch"), "{message}");

    let at = source.sequence("main").unwrap();
    let fid = forked(&fork(&mut client, &sid, at).await);
    let fork = agent.get_session(&fid).unwrap();
    let forked_main = json!({"sessionId":fid,"branchId":"main"});
    assert_eq!(
        client
            .rpc("session.permission.get", forked_main.clone())
            .await["result"],
        policy["result"]
    );
    // A turn the fork accepts is ordered after everything its opening wrote, so
    // the tail read once the turn ends settles the opening.
    turn(&mut client, &fid, "in the fork").await;
    let tail = history(&fork, "main").await.split_off(at as usize);
    assert!(!store.output(&fid).exists(), "the fork ran no command");
    assert_eq!(
        failed_creations(&tail),
        Vec::<String>::new(),
        "the fork records no creation failure: {:?}",
        keys(&tail)
    );
    let opening = tail
        .iter()
        .position(
            |event| matches!(&event.kind, EventKind::InputMessage(data) if data.user.is_some()),
        )
        .map_or(&tail[..], |own| &tail[..own]);
    assert!(
        !keys(opening).iter().any(|key| WORK.contains(key)),
        "the fork starts nothing: {:?}",
        keys(opening)
    );
    assert!(
        fork.state(&child).is_err(),
        "the child is not an open line of the fork"
    );
    assert_eq!(
        line_end(&line_events(&mut client, &fid, &child).await).source,
        dim_agent_types::BranchSource::Host {
            operation_id: "session.fork".into()
        },
        "the fork ends the copied line and copies none of its work"
    );
    assert!(
        !keys(&branch_events(&source, &child, ..).await.unwrap()).contains(&"exec/ended"),
        "the source's task still runs"
    );
    let calls: Vec<String> = history(&fork, "main")
        .await
        .iter()
        .filter_map(|event| match &event.kind {
            EventKind::ModelCall(data) => Some(data.request.model_id.clone()),
            _ => None,
        })
        .collect();
    assert_eq!(calls.last().map(String::as_str), Some("beta"), "{calls:?}");

    assert_ok(&client.rpc("session.delete", json!({"sessionId":sid})).await);
    assert!(
        store.output(&sid).exists(),
        "the fork's output rows keep the source directory"
    );
    assert!(store.rows(&sid).is_empty());
    assert!(!store.rows(&fid).is_empty());
    let forked_output: String = store
        .connection()
        .query_row(
            "SELECT path FROM session_output_owners WHERE session_id=?1 ORDER BY path LIMIT 1",
            [&fid],
            |row| row.get(0),
        )
        .unwrap();
    assert!(
        std::fs::read(&forked_output).is_ok(),
        "the fork can read {forked_output}"
    );

    let task_id = events
        .iter()
        .find_map(|event| match &event.kind {
            EventKind::ExecStarted(data) => Some(data.task_id.clone()),
            _ => None,
        })
        .unwrap();
    let output = client
        .rpc(
            "session.exec.output.page",
            json!({"sessionId":fid,"branchId":"main","taskId":task_id,"cursor":0,"limit":4096}),
        )
        .await;
    assert_ok(&output);
    assert!(
        output["result"]["text"]
            .as_str()
            .unwrap()
            .contains("finished"),
        "{output}"
    );
    let stopped = client
        .rpc(
            "session.exec.stop",
            json!({"sessionId":fid,"branchId":"main","taskId":task_id}),
        )
        .await;
    assert_ok(&stopped);
    assert_ok(&client.rpc("session.delete", json!({"sessionId":fid})).await);
    assert!(
        !store.output(&sid).exists(),
        "the last owner's delete removes the directory"
    );
    assert!(store.rows(&fid).is_empty());
    drop((client, fork, source, agent));
    let socket = server.unix_path.clone().unwrap();
    server.shutdown();
    server.join().await.unwrap();
    let _ = std::fs::remove_dir_all(socket.parent().unwrap());
}

/// A v3 connection reads the fork's own opening after the copied facts
/// (fork §6.5, Goal A11). v2 has no history method to read it with; the
/// boundary test in `tree_protocol.rs` pins that v2 does not deliver it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_fork_opening_reaches_v3_clients_after_the_copied_facts() {
    let store = Store::new();
    let (server, agent) = launch_with_agent(Arc::new(MockTools), store.config()).await;
    let mut client = Client::new_version(&server, false, 3).await;
    let sid = forked(&client.rpc("session.create", create(json!(["wait"]))).await);
    turn(&mut client, &sid, "first").await;
    let source = agent.get_session(&sid).unwrap();
    let at = source.sequence("main").unwrap();
    assert!(at > 0, "the cut is past the opening");
    let fid = forked(&fork(&mut client, &sid, at).await);

    async fn read(client: &mut Client, session: &str) -> Value {
        let reply = client
            .rpc(
                "session.history",
                json!({"sessionId":session,"branchId":"main","after":0,"limit":256}),
            )
            .await;
        assert_ok(&reply);
        reply
    }
    fn opening(reply: &Value) -> Option<usize> {
        reply["result"]["events"]
            .as_array()
            .unwrap()
            .iter()
            .position(|event| event["type"] == "session" && event["name"] == "forked")
    }

    let mut v3 = read(&mut client, &fid).await;
    for _ in 0..500 {
        if opening(&v3).is_some() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
        v3 = read(&mut client, &fid).await;
    }
    let events = v3["result"]["events"].as_array().unwrap();
    let index = opening(&v3).unwrap_or_else(|| panic!("v3 reads the fork's opening: {v3}"));
    assert_eq!(events[index]["sequence"], json!(at + 1), "{v3}");
    assert!(
        events[..index]
            .iter()
            .all(|event| event["sequence"].as_u64().unwrap() <= at),
        "every copied fact precedes the opening: {v3}"
    );

    drop((client, source, agent));
    server.shutdown();
    server.join().await.unwrap();
}

/// `session.fork` restores an unloaded source before copying it. A source
/// awaiting prompt migration returns its actionable refusal (#1666).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_fork_of_a_branch_awaiting_prompt_migration_answers_its_instruction() {
    use dim_agent_capabilities::prompt::Prompt;
    use dim_agent_runtime::{ConfigureOutcome, PromptSourceTarget};
    use dim_agent_types::{PromptDelivery, PromptEntry, PromptScope};

    let store = Store::new();
    let (server, agent) = launch_with_agent(Arc::new(MockTools), store.config()).await;
    let mut client = Client::new_version(&server, false, 3).await;
    let sid = forked(&client.rpc("session.create", create(json!(["wait"]))).await);
    turn(&mut client, &sid, "first").await;
    // Two adoptions of one source: the branch's first `prompt/changed` now
    // differs from its last, which is the history the guard refuses to
    // replay without a saved reference (`prompt-state-read.md` §7).
    let prompt = agent
        .get_session(&sid)
        .unwrap()
        .service::<Prompt>("main")
        .unwrap();
    let scope = PromptScope::Branch {
        timeline: "main".into(),
    };
    let target = PromptSourceTarget {
        source: "domain-state".into(),
        scope: scope.clone(),
    };
    for version in ["first", "latest"] {
        let entry = PromptEntry {
            source: target.source.clone(),
            version: version.into(),
            body: format!("{version} domain state"),
            scope: scope.clone(),
            delivery: PromptDelivery::State,
            order: 0,
        };
        assert_eq!(
            dim_agent_capabilities::prompt::configure_loaded(
                prompt.clone(),
                None,
                vec![(target.clone(), Some(entry))]
            )
            .await
            .unwrap(),
            ConfigureOutcome::Adopted
        );
    }
    let at = agent.get_session(&sid).unwrap().sequence("main").unwrap();
    drop((client, prompt, agent));
    server.shutdown();
    server.join().await.unwrap();
    // The store a branch written before `prompt-state/v2` leaves: its
    // adoptions remain and no saved reference does.
    let connection = store.connection();
    let removed = connection
        .execute(
            "DELETE FROM timeline_events WHERE session_id=?1 AND kind='prompt-state/recovered'",
            [&sid],
        )
        .unwrap();
    assert!(removed > 0, "the seed saved references to drop");
    drop(connection);

    // A daemon that starts on that store: the fork is the first thing asked
    // of the source, as it is after an upgrade.
    let (server, agent) = launch_with_agent(Arc::new(MockTools), store.config()).await;
    let mut client = Client::new_version(&server, false, 3).await;
    let refused = fork(&mut client, &sid, at).await;
    assert_eq!(
        refused["error"]["code"],
        json!(-32000),
        "the refusal is the producer's, not the framework's: {refused}"
    );
    assert_eq!(
        refused["error"]["data"]["appError"],
        json!("session_invalid_input"),
        "a migration the user can run is invalid input, not an internal fault: {refused}"
    );
    let message = refused["error"]["message"].as_str().unwrap_or_default();
    assert!(
        message.contains("dimcode --migrate-prompt-references"),
        "the client reads the command that repairs the source: {refused}"
    );

    drop((client, agent));
    server.shutdown();
    server.join().await.unwrap();
}

/// A fork copies the root through its cut, so its `expectedConfig` checks the
/// root even when the Session's conversation is on another line.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_fork_checks_its_expected_configuration_on_the_root() {
    let store = Store::new();
    let (server, agent) = launch_with_agent(Arc::new(MockTools), store.config()).await;
    let mut client = Client::new_version(&server, false, 3).await;
    let sid = forked(
        &client
            .rpc("session.create", create(json!(["branch"])))
            .await,
    );
    let source = agent.get_session(&sid).unwrap();
    source.idle("main").await.unwrap();
    adopt(&source, "main", "alpha").await;

    let head = source.sequence("main").unwrap();
    let line = branch(&mut client, &sid, head, "worker work").await;
    source.idle(&line).await.unwrap();
    adopt(&source, &line, "beta").await;
    assert_ok(
        &client
            .rpc(
                "session.branch_set_default",
                json!({"sessionId":sid,"branchId":line}),
            )
            .await,
    );

    let refused = fork_expecting(&mut client, &sid, head, json!({"modelId":"beta"})).await;
    let (code, message) = error(&refused);
    assert_eq!(code, "session_config_mismatch", "{message}");
    assert!(message.contains("modelId"), "{message}");
    let created = fork_expecting(&mut client, &sid, head, json!({"modelId":"alpha"})).await;
    assert!(!forked(&created).is_empty(), "{created}");

    drop((client, agent));
    server.shutdown();
    server.join().await.unwrap();
}

async fn adopt(session: &Session, branch: &str, model: &str) {
    session
        .configure(
            dim_agent_runtime::ConfigureUpdate {
                model: Some(dim_agent_types::ModelSelection {
                    provider_id: "mock".into(),
                    model_id: model.into(),
                    capability_snapshot: None,
                    config: None,
                    metadata: None,
                }),
                ..Default::default()
            },
            branch,
        )
        .await
        .unwrap();
}

async fn fork_expecting(client: &mut Client, session: &str, at: u64, expected: Value) -> Value {
    let request = client
        .send(
            "session.fork",
            json!({"sessionId":session,"at":at,"expectedConfig":expected}),
        )
        .await;
    client.response_with_timeout(request, FORK_ANSWER).await
}
