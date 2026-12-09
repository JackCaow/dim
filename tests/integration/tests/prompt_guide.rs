use crate::local_support;
use dim_agent_capabilities::timeline_tree::SessionTreeExt;

use crate::compaction_support;

use dim_agent_capabilities::{
    adapters::{DefaultPrepareModelPlugin, EchoModel},
    defaults,
    history::HistoryRenderer,
    host::*,
    host_platform::{HostPlatform, testing},
    model_provider::ModelProviderPlugin,
    permission::PermissionRules,
    prompt_guide::{GuideEntries, GuideEntry, GuideScope},
    prompt_sources,
    tool_registry::{
        ToolContribution, ToolHandler, ToolProvider, ToolRegistry, ToolSourceSet, definition,
    },
    workspace_tools::{self, WorkspaceToolsConfig},
};
use dim_agent_runtime::testing::chain_events;
use dim_agent_runtime::{testing::MinimalHost, *};
use dim_agent_types::*;
use local_support::{Dirs, HoldingStore, platform, run, system_text};
use rutis::host::{BoxFuture, CtxHost, DynPlugin, Effect, FiberView, Key, TypeKey};
use rutis::{Ctx, Plugin};
use std::{
    collections::BTreeMap,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;

const FRAME_FIRST: &str = "# How to read your input";
const FRAME_LAST: &str = "they do not renew any permission.";

const CHANNEL_RULE: &str = "The operator is the person running this session. The operator's words always arrive in their own user messages. Everything the runtime adds arrives in separate user messages, wrapped in the tags below. The one exception is an input a compaction shortened: it ends with an [input <id>], and the recall tool opens that id for the input's full text.";

const PROBE_ENTRY: &str = r#"<dim-probe source="test">: an entry a contributor registered for this flow; the composition places it between the state and the rule entries."#;

const IDENTITY_ENTRY: &str = r#"<dim-branch-line branch="C" parent="P" source="tool">: which line of this session you are, placed by the runtime at the start of a line's own history. A later block of this name replaces the earlier one; a block carrying `default` is the note a move writes. Both are state about the line, not requests."#;
const ROSTER_ENTRY: &str = r#"<dim-branch-lines branch="O">: the lines you opened, under the key `branch:roster` and apart from your own identity under `branch:line`: the runtime lists the tool lines you opened that are still open, each with the first line of its purpose. A later block of this name replaces the earlier one; it is state about the lines, not a request."#;

fn configuration(model: &str) -> ModelSelection {
    ModelSelection {
        provider_id: "test".into(),
        model_id: model.into(),
        capability_snapshot: Some(ModelCapabilitySnapshot {
            target: ModelId {
                provider_id: "test".into(),
                model_id: model.into(),
            },
            capabilities: ModelCapabilities::with_limits(135791, 6789),
            reasoning: None,
            service_tier: None,
        }),
        config: None,
        metadata: None,
    }
}

fn mock_model_hosts(builder: &mut AgentBuilder) {
    builder
        .session_value(Arc::new(HistoryRenderer::default()))
        .process_value(Arc::new(ModelHost(Arc::new(EchoModel))))
        .session_value(Arc::new(PrepareContextHost(Arc::new(IdentityContext))))
        .session_value(Arc::new(ContextModelHost(None)))
        .session_value(Arc::new(CompactionStrategyHost(None)))
        .require_feature(
            Feature::new("PrepareModelHost").session("PrepareModelHost", |names| {
                Ok(Box::new(DefaultPrepareModelPlugin::new(names)?))
            }),
        );
}

async fn platform_host(builder: &AgentBuilder, dirs: &Dirs) -> MinimalHost {
    MinimalHost::start_with(builder, |root, _| {
        root.provide_as::<HostPlatform>(Arc::new(testing::platform_with(platform(&dirs.home))))?;
        Ok(())
    })
    .await
    .unwrap()
}

fn workspace(builder: &mut AgentBuilder, dirs: &Dirs) {
    workspace_tools::install(
        builder,
        WorkspaceToolsConfig {
            boundary: None,
            output_root: dirs.dir("output"),
        },
    );
}

fn work_config(dirs: &Dirs) -> SessionConfig {
    SessionConfig {
        cwd: dirs.dir("work").display().to_string(),
        tools: Some(vec!["exec".into()]),
        ..SessionConfig::default()
    }
}

async fn last_call(session: &Session, branch: &str) -> ModelCallData {
    chain_events(session, branch, ..)
        .await
        .unwrap()
        .into_iter()
        .rev()
        .find_map(|event| match &event.kind {
            EventKind::ModelCall(data) => Some(data.clone()),
            _ => None,
        })
        .unwrap_or_else(|| panic!("no model call on {branch}"))
}

async fn last_configured(session: &Session, branch: &str) -> ContextConfiguredData {
    chain_events(session, branch, ..)
        .await
        .unwrap()
        .into_iter()
        .rev()
        .find_map(|event| match &event.kind {
            EventKind::ContextConfigured(data) => Some(data.clone()),
            _ => None,
        })
        .unwrap_or_else(|| panic!("no adopted configuration on {branch}"))
}

async fn configurations(session: &Session, branch: &str) -> Vec<ContextConfiguredData> {
    chain_events(session, branch, ..)
        .await
        .unwrap()
        .into_iter()
        .filter_map(|event| match &event.kind {
            EventKind::ContextConfigured(data) => Some(data.clone()),
            _ => None,
        })
        .collect()
}

async fn wait_for_configurations(
    session: &Session,
    branch: &str,
    count: usize,
) -> Vec<ContextConfiguredData> {
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let published = configurations(session, branch).await;
            if published.len() > count {
                return published;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("{branch} adopted no configuration beyond {count}"))
}

async fn configure_prompt(
    session: &Session,
    branch: &str,
    request: dim_agent_capabilities::prompt::PromptConfigure,
) -> std::result::Result<ConfigureOutcome, dim_agent_capabilities::prompt::PromptConfigureError> {
    session
        .line(branch)
        .and_then(|owner| owner.service::<dim_agent_capabilities::prompt::Prompt>())
        .unwrap()
        .configure(request)
        .await
}

async fn drain_adoptions(session: &Session, branch: &str) {
    assert_eq!(
        configure_prompt(session, branch, Default::default())
            .await
            .unwrap(),
        ConfigureOutcome::Unchanged,
        "the empty configure behind the adoption queue settles unchanged"
    );
}

async fn last_system(session: &Session, branch: &str) -> String {
    let call = last_call(session, branch).await;
    system_text(
        call.request
            .system
            .as_deref()
            .unwrap_or_else(|| panic!("no system on {branch}")),
    )
}

fn guide_of(system: &str) -> &str {
    let at = system
        .find(FRAME_FIRST)
        .unwrap_or_else(|| panic!("the guide is missing from: {system:?}"));
    &system[at..]
}

fn assert_guide_shape(guide: &str, markers: &[&str]) {
    assert_eq!(
        guide.matches(FRAME_FIRST).count(),
        1,
        "one composition: {guide:?}"
    );
    assert!(guide.ends_with(FRAME_LAST), "{guide:?}");
    for marker in markers {
        assert!(
            guide.contains(marker),
            "{marker} entry missing from: {guide:?}"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn both_paths_carry_one_composition() {
    let dirs = Dirs::new();

    let mut builder = AgentBuilder::new(AgentConfig::default());
    mock_model_hosts(&mut builder);
    builder.session_value(Arc::new(PermissionRules::empty()));
    defaults::install_with_prompt_capability(&mut builder, ModelProviderPlugin::new);
    prompt_sources::install_with_clock(
        &mut builder,
        Arc::new(|| "2026-09-30".into()),
        Duration::from_secs(60),
    );
    workspace(&mut builder, &dirs);
    let agent = platform_host(&builder, &dirs).await;
    let session = agent
        .create_session(
            SessionConfig {
                system_prompt: "configured rules".into(),
                ..work_config(&dirs)
            },
            Default::default(),
        )
        .await
        .unwrap();
    configure_prompt(
        &session,
        "main",
        dim_agent_capabilities::prompt::PromptConfigure {
            model: Some(configuration("configured")),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    run(&session, "hello").await;
    let events = chain_events(&session, "main", ..).await.unwrap();
    let adopted_call = events
        .iter()
        .rev()
        .find_map(|event| match &event.kind {
            EventKind::ModelCall(data) => Some(data.clone()),
            _ => None,
        })
        .unwrap();
    assert!(
        adopted_call.configuration.is_some(),
        "the adopted path carries the adopted System"
    );
    let published = events
        .iter()
        .rev()
        .find_map(|event| match &event.kind {
            EventKind::ContextConfigured(data) => Some(data.clone()),
            _ => None,
        })
        .unwrap();
    assert_eq!(
        adopted_call.request.system.as_deref(),
        published.system.as_ref(),
        "the request carries the System the branch adopted"
    );
    let adopted = system_text(adopted_call.request.system.as_deref().unwrap());
    agent.close().await.unwrap();

    let mut builder = AgentBuilder::new(AgentConfig::default());
    mock_model_hosts(&mut builder);
    workspace(&mut builder, &dirs);
    defaults::install_with_prompt(&mut builder, Arc::new(EmptyPromptHost), None);
    let agent = platform_host(&builder, &dirs).await;
    let session = agent
        .create_session(
            SessionConfig {
                system_prompt: "host rules".into(),
                ..work_config(&dirs)
            },
            Default::default(),
        )
        .await
        .unwrap();
    run(&session, "hello").await;
    let events = chain_events(&session, "main", ..).await.unwrap();
    let hosted_call = events
        .iter()
        .rev()
        .find_map(|event| match &event.kind {
            EventKind::ModelCall(data) => Some(data.clone()),
            _ => None,
        })
        .unwrap();
    assert!(
        hosted_call.configuration.is_none(),
        "the host-prepared path has no adopted configuration"
    );
    let hosted = system_text(hosted_call.request.system.as_deref().unwrap());
    agent.close().await.unwrap();

    assert!(
        adopted.contains("configured rules\n\n# How to read your input"),
        "{adopted:?}"
    );
    assert!(
        hosted.starts_with("host rules\n\n# How to read your input"),
        "{hosted:?}"
    );
    let (adopted, hosted) = (guide_of(&adopted), guide_of(&hosted));
    assert_eq!(adopted, hosted, "one composition on both paths");
    assert_guide_shape(
        adopted,
        &[
            "<dim-notification",
            "<dim-branch-line",
            "<dim-branch-message",
            "<dim-state source=\"dim/environment/date\">",
            "<dim-rule source=\"dim/instructions/project\"",
        ],
    );
    assert_eq!(
        adopted.matches(IDENTITY_ENTRY).count(),
        1,
        "the entry of the identity block is the one its writer registers: {adopted:?}"
    );
    assert_eq!(
        adopted.matches(ROSTER_ENTRY).count(),
        1,
        "the entry of the roster is the one its writer registers: {adopted:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_adopted_request_and_the_summarizers_request_carry_one_system() {
    let dirs = Dirs::new();
    let (strategy, requests) = compaction_support::Window::recording();
    let strategy = Arc::new(strategy);
    let mut builder = AgentBuilder::new(AgentConfig::default());
    builder
        .session_value(Arc::new(HistoryRenderer::default()))
        .process_value(Arc::new(ModelHost(Arc::new(EchoModel))))
        .session_value(Arc::new(PrepareContextHost(Arc::new(IdentityContext))))
        .session_value(Arc::new(ContextModelHost(Some(
            strategy.clone() as Arc<dyn ResolveContextModel>
        ))))
        .session_value(Arc::new(CompactionStrategyHost(Some(
            strategy as Arc<dyn CompactionStrategy>,
        ))))
        .require_feature(
            Feature::new("PrepareModelHost").session("PrepareModelHost", |names| {
                Ok(Box::new(DefaultPrepareModelPlugin::new(names)?))
            }),
        );
    builder.session_value(Arc::new(PermissionRules::empty()));
    defaults::install_with_prompt_capability(&mut builder, ModelProviderPlugin::new);
    prompt_sources::install_with_clock(
        &mut builder,
        Arc::new(|| "2026-09-30".into()),
        Duration::from_secs(60),
    );
    workspace(&mut builder, &dirs);
    let agent = platform_host(&builder, &dirs).await;
    let session = agent
        .create_session(
            SessionConfig {
                system_prompt: "configured rules".into(),
                ..work_config(&dirs)
            },
            Default::default(),
        )
        .await
        .unwrap();
    configure_prompt(
        &session,
        "main",
        dim_agent_capabilities::prompt::PromptConfigure {
            model: Some(configuration("configured")),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let text = "work: ".to_owned() + &"the quick brown fox jumps over the lazy dog. ".repeat(30);
    run(&session, &text).await;

    let published = last_configured(&session, "main").await;
    let call = last_call(&session, "main").await;
    assert_eq!(
        call.request.system.as_deref(),
        published.system.as_ref(),
        "the request carries the adopted System with nothing added"
    );
    let system = system_text(call.request.system.as_deref().unwrap());
    let markers = [
        "<dim-notification",
        "<dim-branch-line",
        "<dim-branch-message",
        "<dim-state source=\"dim/environment/date\">",
        "<dim-rule source=\"dim/instructions/project\"",
        "<dim-digest",
    ];
    assert_guide_shape(guide_of(&system), &markers);

    compaction_support::compact_now(&session).await;
    let summarizer = requests
        .lock()
        .unwrap()
        .last()
        .cloned()
        .expect("the summarizer's request");
    assert_eq!(
        summarizer.system.as_deref(),
        call.request.system.as_deref(),
        "the summarizer's request carries the same System"
    );
    assert_guide_shape(
        guide_of(&system_text(summarizer.system.as_deref().unwrap())),
        &markers,
    );

    run(&session, &text).await;
    let after = last_call(&session, "main").await;
    assert_eq!(
        after.request.system, call.request.system,
        "a compaction moves no System text"
    );
    agent.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_entry_takes_effect_when_its_writer_loads_and_ends_when_it_unloads() {
    let target = PromptSourceTarget {
        source: "rules".into(),
        scope: PromptScope::Branch {
            timeline: "main".into(),
        },
    };
    let hosts = Arc::new(Prompts(Mutex::new(BTreeMap::from([(
        "rules".to_string(),
        PromptEntry {
            source: "rules".into(),
            version: "1".into(),
            body: "rules one".into(),
            scope: PromptScope::Branch {
                timeline: "main".into(),
            },
            delivery: PromptDelivery::System,
            order: 0,
        },
    )]))));
    let flag = Arc::new(AtomicBool::new(false));
    let views = Arc::new(Mutex::new(Vec::new()));
    let store = Arc::new(HoldingStore::default());
    let (flag_owner, views_owner) = (flag.clone(), views.clone());
    let mut builder = AgentBuilder::new(AgentConfig::default());
    defaults::mock_hosts(&mut builder);
    builder.timeline_store(dim_agent_runtime::TimelineStoreBinding::new(store.clone()));
    defaults::install_with_prompt(&mut builder, hosts.clone(), None);
    builder.require_feature(Feature::new("GuideProbeOwner").session(
        "GuideProbeOwner",
        move |names| {
            Ok(Box::new(GuideProbeOwner {
                flag: flag_owner.clone(),
                views: views_owner.clone(),
                key: names.key()?,
                scope: GuideScope::Session,
            }))
        },
    ));
    let agent = MinimalHost::start(&builder).await.unwrap();
    let session = agent
        .create_session(SessionConfig::default(), Default::default())
        .await
        .unwrap();
    assert_eq!(
        configure_prompt(
            &session,
            "main",
            dim_agent_capabilities::prompt::PromptConfigure {
                reload: vec![target.clone()],
                model: Some(configuration("one")),
                sources: Vec::new(),
            },
        )
        .await
        .unwrap(),
        ConfigureOutcome::Adopted
    );
    run(&session, "first").await;
    let first = last_system(&session, "main").await;
    assert_guide_shape(
        guide_of(&first),
        &[
            "<dim-branch-line",
            "<dim-state source=\"dim/environment/date\">",
        ],
    );
    assert!(!first.contains(PROBE_ENTRY));
    assert_eq!(
        configurations(&session, "main").await.len(),
        1,
        "the adoption composes the System once"
    );

    run(&session, "second").await;
    assert_eq!(last_system(&session, "main").await, first);
    assert_eq!(
        configurations(&session, "main").await.len(),
        1,
        "a Session whose writers stay put adopts nothing while it runs"
    );

    flag.store(true, Ordering::SeqCst);
    let view = views.lock().unwrap().last().cloned().expect("a probe");
    view.restart().await.unwrap();
    wait_for_configurations(&session, "main", 1).await;
    drain_adoptions(&session, "main").await;
    let published = configurations(&session, "main").await;
    assert_eq!(published.len(), 2, "one load is one guide adoption");
    let (before, after) = (&published[0], &published[1]);
    assert_eq!(
        after.settings, before.settings,
        "a guide adoption keeps the model and the tools"
    );
    assert_eq!(
        after.system_source, before.system_source,
        "the source text stays what the branch adopted"
    );
    let loaded = system_text(after.system.as_ref().expect("the adopted System"));
    assert!(loaded.contains(PROBE_ENTRY), "{loaded:?}");
    assert_eq!(
        loaded.replacen(&format!("{PROBE_ENTRY}\n\n"), "", 1),
        first,
        "the new System differs from the last one only by the registered entry"
    );
    run(&session, "third").await;
    assert_eq!(
        last_system(&session, "main").await,
        loaded,
        "the next request carries the System the load adopted"
    );

    let at = session.sequence("main").unwrap();
    let child = session
        .branch(
            "main".into(),
            at,
            BranchOptions {
                prompt: "on the line".into(),
                source: BranchSource::Host {
                    operation_id: "child".into(),
                },
                title: None,
            },
        )
        .await
        .expect("the second line starts");
    session.idle(&child).await.unwrap();
    assert!(
        last_system(&session, &child).await.contains(PROBE_ENTRY),
        "a line started after the load carries the entry"
    );

    flag.store(false, Ordering::SeqCst);
    let view = views.lock().unwrap().last().cloned().expect("a probe");
    view.restart().await.unwrap();
    wait_for_configurations(&session, "main", 2).await;
    drain_adoptions(&session, "main").await;
    let published = configurations(&session, "main").await;
    assert_eq!(published.len(), 3, "one unload is one guide adoption");
    assert_eq!(published[2].system_source, published[1].system_source);
    assert_eq!(
        system_text(published[2].system.as_ref().expect("the adopted System")),
        first,
        "the withdrawal ends where its writer unloads, byte for byte"
    );
    run(&session, "fourth").await;
    assert_eq!(last_system(&session, "main").await, first);

    let view = views.lock().unwrap().last().cloned().expect("a probe");
    view.restart().await.unwrap();
    drain_adoptions(&session, "main").await;
    run(&session, "fifth").await;
    assert_eq!(
        configurations(&session, "main").await.len(),
        3,
        "a load that registers no entry adds no configuration"
    );
    assert_eq!(last_system(&session, "main").await, first);
    agent.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_branch_scoped_entry_publishes_only_on_its_branch() {
    let dirs = Dirs::new();
    let store = Arc::new(HoldingStore::default());
    let flag = Arc::new(AtomicBool::new(false));
    let views = Arc::new(Mutex::new(Vec::new()));
    let (flag_owner, views_owner) = (flag.clone(), views.clone());
    let mut builder = AgentBuilder::new(AgentConfig::default());
    mock_model_hosts(&mut builder);
    builder.timeline_store(dim_agent_runtime::TimelineStoreBinding::new(store.clone()));
    workspace(&mut builder, &dirs);
    defaults::install_with_prompt(&mut builder, Arc::new(EmptyPromptHost), None);
    builder.require_feature(Feature::new("GuideProbeOwner").session(
        "GuideProbeOwner",
        move |names| {
            Ok(Box::new(GuideProbeOwner {
                flag: flag_owner.clone(),
                views: views_owner.clone(),
                key: names.key()?,
                scope: GuideScope::Branch("main".into()),
            }))
        },
    ));
    let agent = platform_host(&builder, &dirs).await;
    let session = agent
        .create_session(work_config(&dirs), Default::default())
        .await
        .unwrap();
    assert_eq!(
        configure_prompt(
            &session,
            "main",
            dim_agent_capabilities::prompt::PromptConfigure {
                model: Some(configuration("configured")),
                ..Default::default()
            },
        )
        .await
        .unwrap(),
        ConfigureOutcome::Adopted
    );
    run(&session, "on main").await;

    let at = session.sequence("main").unwrap();
    let child = session
        .branch(
            "main".into(),
            at,
            BranchOptions {
                prompt: "on the line".into(),
                source: BranchSource::Host {
                    operation_id: "child".into(),
                },
                title: None,
            },
        )
        .await
        .expect("the second line starts");
    session.idle(&child).await.unwrap();
    assert_eq!(
        configure_prompt(
            &session,
            &child,
            dim_agent_capabilities::prompt::PromptConfigure {
                model: Some(configuration("line")),
                ..Default::default()
            },
        )
        .await
        .unwrap(),
        ConfigureOutcome::Adopted
    );
    session
        .submit("the line's own turn".into(), InputMode::Queue, &child)
        .await
        .unwrap();
    session.idle(&child).await.unwrap();
    let main_before = last_system(&session, "main").await;
    let line_before = last_system(&session, &child).await;
    let (main_count, line_count) = (
        configurations(&session, "main").await.len(),
        configurations(&session, &child).await.len(),
    );

    store.take();
    flag.store(true, Ordering::SeqCst);
    let view = views.lock().unwrap().last().cloned().expect("a probe");
    view.restart().await.unwrap();
    wait_for_configurations(&session, "main", main_count).await;
    drain_adoptions(&session, "main").await;
    let reads = store.take();
    assert!(
        reads.iter().all(|(branch, _)| branch != &child),
        "the other line reads no context for the entry: {reads:?}"
    );
    assert_eq!(
        configurations(&session, "main").await.len(),
        main_count + 1,
        "the entry's own branch adopts the guide"
    );
    assert_eq!(
        configurations(&session, &child).await.len(),
        line_count,
        "the other line composes the same System and publishes nothing"
    );
    run(&session, "after the load").await;
    let main_after = last_system(&session, "main").await;
    assert!(main_after.contains(PROBE_ENTRY), "{main_after:?}");
    assert_eq!(
        main_after.replacen(&format!("{PROBE_ENTRY}\n\n"), "", 1),
        main_before,
        "main's System moves by the entry and nothing else"
    );
    session
        .submit("the line's next turn".into(), InputMode::Queue, &child)
        .await
        .unwrap();
    session.idle(&child).await.unwrap();
    assert_eq!(
        last_system(&session, &child).await,
        line_before,
        "the other line's prefix stays byte-identical"
    );
    agent.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_entry_registered_while_its_branch_opens_is_adopted() {
    let dirs = Dirs::new();
    let store = Arc::new(HoldingStore::default());
    let flag = Arc::new(AtomicBool::new(false));
    let views = Arc::new(Mutex::new(Vec::new()));
    let (flag_owner, views_owner) = (flag.clone(), views.clone());
    let mut builder = AgentBuilder::new(AgentConfig::default());
    mock_model_hosts(&mut builder);
    builder.timeline_store(dim_agent_runtime::TimelineStoreBinding::new(store.clone()));
    workspace(&mut builder, &dirs);
    defaults::install_with_prompt(
        &mut builder,
        Arc::new(EmptyPromptHost),
        Some(ConfigureUpdate {
            sources: Vec::new(),
            model: Some(configuration("initial")),
        }),
    );
    builder.require_feature(Feature::new("GuideProbeOwner").session(
        "GuideProbeOwner",
        move |names| {
            Ok(Box::new(GuideProbeOwner {
                flag: flag_owner.clone(),
                views: views_owner.clone(),
                key: names.key()?,
                scope: GuideScope::Session,
            }))
        },
    ));
    let agent = platform_host(&builder, &dirs).await;

    store.hold_next_configuration_on("main");
    let opener = agent.agent().clone();
    let creation = opener.create_session(
        SessionConfig {
            system_prompt: "configured rules".into(),
            ..work_config(&dirs)
        },
        Default::default(),
    );
    tokio::pin!(creation);
    let session = tokio::select! {
        _ = &mut creation => panic!("the Session opened before its publication was held"),
        () = async {
            store.entered.notified().await;
            flag.store(true, Ordering::SeqCst);
            let view = views.lock().unwrap().last().cloned().expect("a probe");
            view.restart().await.unwrap();
            store.release();
        } => creation.await.unwrap(),
    };
    drain_adoptions(&session, "main").await;
    let published = configurations(&session, "main").await;
    assert_eq!(
        published.len(),
        2,
        "the entry registered during the open is one guide adoption"
    );
    let (opened, adopted) = (&published[0], &published[1]);
    let opened_system = system_text(opened.system.as_ref().expect("the open adopted a System"));
    assert!(
        !opened_system.contains(PROBE_ENTRY),
        "the open composed before the entry registered: {opened_system:?}"
    );
    assert_eq!(
        adopted.settings, opened.settings,
        "a guide adoption keeps the model and the tools"
    );
    assert_eq!(
        adopted.system_source, opened.system_source,
        "the source text stays what the branch adopted"
    );
    let with_entry = system_text(adopted.system.as_ref().expect("the adopted System"));
    assert!(with_entry.contains(PROBE_ENTRY), "{with_entry:?}");
    assert_eq!(
        with_entry.replacen(&format!("{PROBE_ENTRY}\n\n"), "", 1),
        opened_system,
        "the new System differs from the open's only by the registered entry"
    );
    run(&session, "after the open").await;
    assert_eq!(
        last_system(&session, "main").await,
        with_entry,
        "the request carries the System the open's guide adoption published"
    );
    agent.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_fork_composes_its_own_entries_at_its_open() {
    let dirs = Dirs::new();
    let flag = Arc::new(AtomicBool::new(true));
    let text = Arc::new(Mutex::new(None));
    let views = Arc::new(Mutex::new(Vec::new()));
    let tables = Arc::new(Mutex::new(Vec::new()));
    let agent = branch_probe_agent(
        &dirs,
        None,
        flag.clone(),
        text.clone(),
        None,
        views.clone(),
        tables.clone(),
    )
    .await;
    let session = agent
        .create_session(work_config(&dirs), Default::default())
        .await
        .unwrap();
    assert_eq!(
        configure_prompt(
            &session,
            "main",
            dim_agent_capabilities::prompt::PromptConfigure {
                model: Some(configuration("configured")),
                ..Default::default()
            },
        )
        .await
        .unwrap(),
        ConfigureOutcome::Adopted
    );
    run(&session, "on main").await;
    let main_system = last_system(&session, "main").await;
    let main_entry = branch_probe_entry("main");
    assert!(main_system.contains(&main_entry), "{main_system:?}");
    let main_configurations = configurations(&session, "main").await.len();

    let at = session.sequence("main").unwrap();
    let child = session
        .branch(
            "main".into(),
            at,
            BranchOptions {
                prompt: "on the line".into(),
                source: BranchSource::Host {
                    operation_id: "child".into(),
                },
                title: None,
            },
        )
        .await
        .expect("the second line starts");
    session.idle(&child).await.unwrap();
    let child_entry = branch_probe_entry(&child);
    let adopted = configurations(&session, &child).await;
    assert_eq!(
        adopted.len(),
        main_configurations + 1,
        "one guide adoption at the child's open"
    );
    let child_system = system_text(
        adopted
            .last()
            .expect("the child's configuration")
            .system
            .as_ref()
            .expect("the child's System"),
    );
    assert!(child_system.contains(&child_entry), "{child_system:?}");
    assert!(!child_system.contains(&main_entry), "{child_system:?}");
    assert_eq!(
        adopted.last().expect("the child's configuration").settings,
        last_configured(&session, "main").await.settings,
        "the adoption keeps the configuration the child inherited"
    );

    assert_eq!(
        configurations(&session, "main").await.len(),
        main_configurations,
        "the child's adoption records nothing on its parent"
    );
    assert_eq!(last_system(&session, "main").await, main_system);

    session
        .submit("on the line".into(), InputMode::Queue, &child)
        .await
        .unwrap();
    session.idle(&child).await.unwrap();
    let line = last_system(&session, &child).await;
    assert!(line.contains(&child_entry), "{line:?}");
    assert_eq!(line.matches("<dim-probe").count(), 1, "{line:?}");
    assert!(!line.contains(&main_entry), "{line:?}");
    agent.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn a_fork_carries_its_own_entry_in_its_first_request() {
    let dirs = Dirs::new();
    let store = Arc::new(HoldingStore::default());
    let flag = Arc::new(AtomicBool::new(true));
    let text = Arc::new(Mutex::new(None));
    let views = Arc::new(Mutex::new(Vec::new()));
    let tables = Arc::new(Mutex::new(Vec::new()));
    let agent = branch_probe_agent(
        &dirs,
        Some(store.clone()),
        flag.clone(),
        text.clone(),
        None,
        views.clone(),
        tables.clone(),
    )
    .await;
    let session = agent
        .create_session(work_config(&dirs), Default::default())
        .await
        .unwrap();
    assert_eq!(
        configure_prompt(
            &session,
            "main",
            dim_agent_capabilities::prompt::PromptConfigure {
                model: Some(configuration("configured")),
                ..Default::default()
            },
        )
        .await
        .unwrap(),
        ConfigureOutcome::Adopted
    );
    run(&session, "on main").await;
    let main_system = last_system(&session, "main").await;
    let main_entry = branch_probe_entry("main");
    assert!(main_system.contains(&main_entry), "{main_system:?}");

    let at = session.sequence("main").unwrap();
    store.hold_read_of_the_next_branch(1);
    let released = tokio::spawn({
        let store = store.clone();
        async move {
            tokio::time::sleep(Duration::from_millis(200)).await;
            store.release_read();
        }
    });
    let child = session
        .branch(
            "main".into(),
            at,
            BranchOptions {
                prompt: "on the line".into(),
                source: BranchSource::Host {
                    operation_id: "child".into(),
                },
                title: None,
            },
        )
        .await
        .expect("the second line starts");
    session.idle(&child).await.unwrap();
    released.await.unwrap();
    let child_entry = branch_probe_entry(&child);
    let line = last_system(&session, &child).await;
    assert!(
        line.contains(&child_entry),
        "the first request after the open carries the child's entry: {line:?}"
    );
    assert!(!line.contains(&main_entry), "{line:?}");
    agent.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_restored_branch_converges_on_the_entries_its_writers_register() {
    let store = Arc::new(MemoryTimelineStore::default());
    let flag = Arc::new(AtomicBool::new(false));
    let views = Arc::new(Mutex::new(Vec::new()));
    let agent = restore_guide_agent(store.clone(), flag.clone(), views.clone()).await;
    let session = agent
        .create_session(SessionConfig::default(), Default::default())
        .await
        .unwrap();
    assert_eq!(
        configure_prompt(
            &session,
            "main",
            dim_agent_capabilities::prompt::PromptConfigure {
                model: Some(configuration("configured")),
                ..Default::default()
            },
        )
        .await
        .unwrap(),
        ConfigureOutcome::Adopted
    );
    run(&session, "first").await;
    assert!(!last_system(&session, "main").await.contains(PROBE_ENTRY));
    let id = session.id().to_owned();
    agent.close().await.unwrap();

    flag.store(true, Ordering::SeqCst);
    let agent = restore_guide_agent(store.clone(), flag.clone(), views.clone()).await;
    let session = agent
        .restore_session(id.clone(), Default::default())
        .await
        .unwrap();
    wait_for_configurations(&session, "main", 1).await;
    let adopted = last_configured(&session, "main").await;
    let system = system_text(adopted.system.as_ref().expect("the adopted System"));
    assert!(system.contains(PROBE_ENTRY), "{system:?}");
    run(&session, "second").await;
    assert!(last_system(&session, "main").await.contains(PROBE_ENTRY));
    agent.close().await.unwrap();

    flag.store(false, Ordering::SeqCst);
    let agent = restore_guide_agent(store.clone(), flag.clone(), views.clone()).await;
    let session = agent.restore_session(id, Default::default()).await.unwrap();
    wait_for_configurations(&session, "main", 2).await;
    let adopted = last_configured(&session, "main").await;
    let system = system_text(adopted.system.as_ref().expect("the adopted System"));
    assert!(!system.contains(PROBE_ENTRY), "{system:?}");
    run(&session, "third").await;
    assert!(!last_system(&session, "main").await.contains(PROBE_ENTRY));
    agent.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_restored_branch_carries_its_entries_in_its_first_request() {
    let store = Arc::new(MemoryTimelineStore::default());
    let flag = Arc::new(AtomicBool::new(false));
    let views = Arc::new(Mutex::new(Vec::new()));
    let agent = restore_guide_agent(store.clone(), flag.clone(), views.clone()).await;
    let session = agent
        .create_session(SessionConfig::default(), Default::default())
        .await
        .unwrap();
    assert_eq!(
        configure_prompt(
            &session,
            "main",
            dim_agent_capabilities::prompt::PromptConfigure {
                model: Some(configuration("configured")),
                ..Default::default()
            },
        )
        .await
        .unwrap(),
        ConfigureOutcome::Adopted
    );
    run(&session, "first").await;
    assert!(!last_system(&session, "main").await.contains(PROBE_ENTRY));
    let id = session.id().to_owned();
    agent.close().await.unwrap();

    flag.store(true, Ordering::SeqCst);
    let agent = restore_guide_agent(store.clone(), flag, views).await;
    let session = agent.restore_session(id, Default::default()).await.unwrap();
    session
        .submit("second".into(), InputMode::Queue, "main")
        .await
        .unwrap();
    session.idle("main").await.unwrap();
    let system = last_system(&session, "main").await;
    assert!(
        system.contains(PROBE_ENTRY),
        "the first request after the restore carries the entry: {system:?}"
    );
    agent.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_closing_branch_does_not_adopt_its_withdrawn_guide() {
    let dirs = Dirs::new();
    let store = Arc::new(HoldingStore::default());
    let flag = Arc::new(AtomicBool::new(true));
    let text = Arc::new(Mutex::new(None));
    let views = Arc::new(Mutex::new(Vec::new()));
    let tables = Arc::new(Mutex::new(Vec::new()));
    let agent = branch_probe_agent(
        &dirs,
        Some(store.clone()),
        flag.clone(),
        text.clone(),
        None,
        views.clone(),
        tables.clone(),
    )
    .await;
    let session = agent
        .create_session(work_config(&dirs), Default::default())
        .await
        .unwrap();
    assert_eq!(
        configure_prompt(
            &session,
            "main",
            dim_agent_capabilities::prompt::PromptConfigure {
                model: Some(configuration("configured")),
                ..Default::default()
            },
        )
        .await
        .unwrap(),
        ConfigureOutcome::Adopted
    );
    run(&session, "on main").await;
    let at = session.sequence("main").unwrap();
    let child = session
        .branch(
            "main".into(),
            at,
            BranchOptions {
                prompt: "on the line".into(),
                source: BranchSource::Host {
                    operation_id: "child".into(),
                },
                title: None,
            },
        )
        .await
        .expect("the second line starts");
    session.idle(&child).await.unwrap();
    assert_eq!(
        configure_prompt(
            &session,
            &child,
            dim_agent_capabilities::prompt::PromptConfigure {
                model: Some(configuration("line")),
                ..Default::default()
            },
        )
        .await
        .unwrap(),
        ConfigureOutcome::Adopted
    );
    let child_entry = branch_probe_entry(&child);
    assert!(
        system_text(
            last_configured(&session, &child)
                .await
                .system
                .as_ref()
                .expect("the child's System")
        )
        .contains(&child_entry)
    );

    session
        .end_branch(
            &child,
            BranchSource::Host {
                operation_id: "end".into(),
            },
        )
        .await
        .unwrap();

    let key = TimelineKey {
        session_id: session.id().into(),
        branch_id: child.clone(),
    };
    let head = store.head(&key).await.unwrap();
    let events = dim_agent_runtime::testing::store_events(store.as_ref(), &key, 1..=head)
        .await
        .unwrap();
    let stopped = events
        .iter()
        .rposition(|event| matches!(event.kind, EventKind::StopInterrupt(_)))
        .expect("the close records its stop");
    assert_eq!(
        events[stopped + 1..]
            .iter()
            .filter(|event| matches!(event.kind, EventKind::ContextConfigured(_)))
            .count(),
        0,
        "a closing branch records no guide adoption"
    );
    let adopted = events
        .iter()
        .rev()
        .find_map(|event| match &event.kind {
            EventKind::ContextConfigured(data) => Some(data),
            _ => None,
        })
        .expect("the child's adopted configuration");
    let system = system_text(adopted.system.as_ref().expect("the adopted System"));
    assert!(system.contains(&child_entry), "{system:?}");
    agent.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_entry_withdrawing_as_the_session_unloads_is_not_recorded() {
    let dirs = Dirs::new();
    let store = Arc::new(HoldingStore::default());
    let flag = Arc::new(AtomicBool::new(true));
    let text = Arc::new(Mutex::new(None));
    let views = Arc::new(Mutex::new(Vec::new()));
    let tables = Arc::new(Mutex::new(Vec::new()));
    let agent = branch_probe_agent(
        &dirs,
        Some(store.clone()),
        flag.clone(),
        text.clone(),
        None,
        views.clone(),
        tables.clone(),
    )
    .await;
    let session = agent
        .create_session(work_config(&dirs), Default::default())
        .await
        .unwrap();
    assert_eq!(
        configure_prompt(
            &session,
            "main",
            dim_agent_capabilities::prompt::PromptConfigure {
                model: Some(configuration("configured")),
                ..Default::default()
            },
        )
        .await
        .unwrap(),
        ConfigureOutcome::Adopted
    );
    run(&session, "on main").await;
    let entry = branch_probe_entry("main");
    assert!(
        system_text(
            configurations(&session, "main").await[0]
                .system
                .as_ref()
                .expect("main's System")
        )
        .contains(&entry)
    );
    let recorded = configurations(&session, "main").await.len();
    let id = session.id().to_owned();

    agent.close().await.unwrap();
    let reregistered = entry.replace("registered", "re-registered");
    *text.lock().unwrap() = Some(reregistered.clone());

    let key = TimelineKey {
        session_id: id.clone(),
        branch_id: "main".into(),
    };
    let head = store.head(&key).await.unwrap();
    let events = dim_agent_runtime::testing::store_events(store.as_ref(), &key, 1..=head)
        .await
        .unwrap();
    assert_eq!(
        events
            .iter()
            .filter(|event| matches!(event.kind, EventKind::ContextConfigured(_)))
            .count(),
        recorded,
        "the unload records no guide adoption"
    );

    let agent = branch_probe_agent(
        &dirs,
        Some(store.clone()),
        flag.clone(),
        text.clone(),
        None,
        views.clone(),
        tables.clone(),
    )
    .await;
    let restored = agent.restore_session(id, Default::default()).await.unwrap();
    wait_for_configurations(&restored, "main", recorded).await;
    let adopted = last_configured(&restored, "main").await;
    let system = system_text(adopted.system.as_ref().expect("the adopted System"));
    assert!(system.contains(&reregistered), "{system:?}");
    agent.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_reloaded_writer_readopts_its_returned_entry() {
    let dirs = Dirs::new();
    let store = Arc::new(HoldingStore::default());
    let flag = Arc::new(AtomicBool::new(true));
    let text = Arc::new(Mutex::new(None));
    let gate = Arc::new(LoadGate::default());
    let views = Arc::new(Mutex::new(Vec::new()));
    let tables = Arc::new(Mutex::new(Vec::new()));
    let agent = branch_probe_agent(
        &dirs,
        Some(store.clone()),
        flag.clone(),
        text.clone(),
        Some(gate.clone()),
        views.clone(),
        tables.clone(),
    )
    .await;
    let session = agent
        .create_session(work_config(&dirs), Default::default())
        .await
        .unwrap();
    assert_eq!(
        configure_prompt(
            &session,
            "main",
            dim_agent_capabilities::prompt::PromptConfigure {
                model: Some(configuration("configured")),
                ..Default::default()
            },
        )
        .await
        .unwrap(),
        ConfigureOutcome::Adopted
    );
    run(&session, "on main").await;
    let entry = branch_probe_entry("main");
    let recorded = configurations(&session, "main").await.len();
    assert!(
        system_text(
            last_configured(&session, "main")
                .await
                .system
                .as_ref()
                .expect("main's System")
        )
        .contains(&entry)
    );

    gate.arm();
    let reloading = branch_view(&views, "main").restart();
    tokio::pin!(reloading);
    tokio::select! {
        result = &mut reloading => panic!("the reload returned before its load was held: {result:?}"),
        () = gate.applying.notified() => {}
    }
    let withdrawn = wait_for_configurations(&session, "main", recorded).await;
    assert!(!system_text(withdrawn.last().unwrap().system.as_ref().unwrap()).contains(&entry));
    gate.open();
    reloading.await.unwrap();
    let returned = wait_for_configurations(&session, "main", recorded + 1).await;
    assert!(system_text(returned.last().unwrap().system.as_ref().unwrap()).contains(&entry));
    run(&session, "after the writer returns").await;
    assert!(last_system(&session, "main").await.contains(&entry));
    agent.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_composition_that_moved_and_returned_while_its_branch_opens_is_adopted() {
    let flag = Arc::new(AtomicBool::new(true));
    let views = Arc::new(Mutex::new(Vec::new()));
    let store = Arc::new(HoldingStore::default());
    let target = PromptSourceTarget {
        source: "rules".into(),
        scope: PromptScope::Branch {
            timeline: "main".into(),
        },
    };
    let hosts = Arc::new(GatedPrompts {
        entry: PromptEntry {
            source: "rules".into(),
            version: "1".into(),
            body: "rules one".into(),
            scope: PromptScope::Branch {
                timeline: "main".into(),
            },
            delivery: PromptDelivery::System,
            order: 0,
        },
        started: Notify::new(),
        release: Notify::new(),
    });
    let (flag_owner, views_owner) = (flag.clone(), views.clone());
    let mut builder = AgentBuilder::new(AgentConfig::default());
    defaults::mock_hosts(&mut builder);
    builder.timeline_store(dim_agent_runtime::TimelineStoreBinding::new(store.clone()));
    defaults::install_with_prompt(
        &mut builder,
        hosts.clone(),
        Some(ConfigureUpdate {
            sources: vec![target],
            model: Some(configuration("configured")),
        }),
    );
    builder.require_feature(Feature::new("GuideProbeOwner").session(
        "GuideProbeOwner",
        move |names| {
            Ok(Box::new(GuideProbeOwner {
                flag: flag_owner.clone(),
                views: views_owner.clone(),
                key: names.key()?,
                scope: GuideScope::Session,
            }))
        },
    ));
    let agent = MinimalHost::start(&builder).await.unwrap();

    store.hold_next_configuration_on("main");
    let opener = agent.agent().clone();
    let creation = opener.create_session(SessionConfig::default(), Default::default());
    tokio::pin!(creation);
    let session = tokio::select! {
        _ = &mut creation => panic!("the Session opened before its publication was held"),
        () = async {
            hosts.started.notified().await;
            flag.store(false, Ordering::SeqCst);
            let view = views.lock().unwrap().last().cloned().expect("a probe");
            view.restart().await.unwrap();
            hosts.release.notify_one();
            store.entered.notified().await;
            flag.store(true, Ordering::SeqCst);
            let view = views.lock().unwrap().last().cloned().expect("a probe");
            view.restart().await.unwrap();
            store.release();
        } => creation.await.unwrap(),
    };
    wait_for_configurations(&session, "main", 1).await;
    let published = configurations(&session, "main").await;
    let adopted = published.last().expect("the adoption after the open");
    let system = system_text(adopted.system.as_ref().expect("the adopted System"));
    assert!(system.contains(PROBE_ENTRY), "{system:?}");
    run(&session, "after the open").await;
    assert!(
        last_system(&session, "main").await.contains(PROBE_ENTRY),
        "the request carries the entry its writer registered again"
    );
    agent.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_entry_that_returns_during_the_open_adoption_is_adopted() {
    let flag = Arc::new(AtomicBool::new(true));
    let views = Arc::new(Mutex::new(Vec::new()));
    let store = Arc::new(HoldingStore::default());
    let target = PromptSourceTarget {
        source: "rules".into(),
        scope: PromptScope::Branch {
            timeline: "main".into(),
        },
    };
    let hosts = Arc::new(GatedPrompts {
        entry: PromptEntry {
            source: "rules".into(),
            version: "1".into(),
            body: "rules one".into(),
            scope: PromptScope::Branch {
                timeline: "main".into(),
            },
            delivery: PromptDelivery::System,
            order: 0,
        },
        started: Notify::new(),
        release: Notify::new(),
    });
    let (flag_owner, views_owner) = (flag.clone(), views.clone());
    let mut builder = AgentBuilder::new(AgentConfig::default());
    defaults::mock_hosts(&mut builder);
    builder.timeline_store(dim_agent_runtime::TimelineStoreBinding::new(store.clone()));
    defaults::install_with_prompt(
        &mut builder,
        hosts.clone(),
        Some(ConfigureUpdate {
            sources: vec![target],
            model: Some(configuration("configured")),
        }),
    );
    builder.require_feature(Feature::new("GuideProbeOwner").session(
        "GuideProbeOwner",
        move |names| {
            Ok(Box::new(GuideProbeOwner {
                flag: flag_owner.clone(),
                views: views_owner.clone(),
                key: names.key()?,
                scope: GuideScope::Session,
            }))
        },
    ));
    let agent = MinimalHost::start(&builder).await.unwrap();

    store.hold_next_configuration_on("main");
    let opener = agent.agent().clone();
    let creation = opener.create_session(SessionConfig::default(), Default::default());
    tokio::pin!(creation);
    let session = tokio::select! {
        _ = &mut creation => panic!("the Session opened before its publication was held"),
        () = async {
            hosts.started.notified().await;
            hosts.release.notify_one();
            store.entered.notified().await;
            flag.store(false, Ordering::SeqCst);
            let view = views.lock().unwrap().last().cloned().expect("a probe");
            view.restart().await.unwrap();
            store.hold_next_configuration_on("main");
            store.release();
            store.entered.notified().await;
            flag.store(true, Ordering::SeqCst);
            let view = views.lock().unwrap().last().cloned().expect("a probe");
            view.restart().await.unwrap();
            store.release();
        } => creation.await.unwrap(),
    };
    drain_adoptions(&session, "main").await;
    let published = wait_for_configurations(&session, "main", 2).await;
    let adopted = published.last().expect("the adoption after the open");
    let system = system_text(adopted.system.as_ref().expect("the adopted System"));
    assert!(system.contains(PROBE_ENTRY), "{system:?}");
    run(&session, "after the open").await;
    assert!(
        last_system(&session, "main").await.contains(PROBE_ENTRY),
        "the request carries the entry its writer registered again"
    );
    agent.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_frame_states_the_compaction_handle() {
    let mut builder = AgentBuilder::new(AgentConfig::default());
    defaults::mock_hosts(&mut builder);
    defaults::install_with_prompt(&mut builder, Arc::new(EmptyPromptHost), None);
    let agent = MinimalHost::start(&builder).await.unwrap();
    let session = agent
        .create_session(SessionConfig::default(), Default::default())
        .await
        .unwrap();
    run(&session, "hello").await;
    let system = last_system(&session, "main").await;
    let guide = guide_of(&system);
    assert_eq!(
        guide.split("\n\n").nth(2),
        Some(CHANNEL_RULE),
        "the frame's third paragraph is the channel rule: {guide:?}"
    );
    assert_eq!(
        guide.matches("[input <id>]").count(),
        1,
        "the handle is stated once: {guide:?}"
    );
    agent.close().await.unwrap();
}

struct GatedPrompts {
    entry: PromptEntry,
    started: Notify,
    release: Notify,
}
impl LoadPrompt for GatedPrompts {
    fn load(
        &self,
        _: PromptSourceTarget,
        _: CancellationToken,
    ) -> HostFuture<'_, Option<PromptEntry>> {
        Box::pin(async move {
            self.started.notify_one();
            self.release.notified().await;
            Ok(Some(self.entry.clone()))
        })
    }
}

struct Prompts(Mutex<BTreeMap<String, PromptEntry>>);
impl LoadPrompt for Prompts {
    fn load(
        &self,
        target: PromptSourceTarget,
        _: CancellationToken,
    ) -> HostFuture<'_, Option<PromptEntry>> {
        let entry = self.0.lock().unwrap().get(&target.source).cloned();
        Box::pin(async move { Ok(entry) })
    }
}

struct GuideProbeOwner {
    flag: Arc<AtomicBool>,
    views: Arc<Mutex<Vec<FiberView>>>,
    key: Key<GuideEntries>,
    scope: GuideScope,
}
impl Plugin for GuideProbeOwner {
    type Deps = ();
    async fn apply(&self, ctx: &Ctx, _: ()) -> rutis::Result {
        let view = mount_active(
            ctx,
            GuideProbe {
                flag: self.flag.clone(),
                key: self.key.clone(),
                scope: self.scope.clone(),
            },
        )
        .await?;
        self.views.lock().unwrap().push(view);
        Ok(())
    }
}

struct GuideProbe {
    flag: Arc<AtomicBool>,
    key: Key<GuideEntries>,
    scope: GuideScope,
}
impl DynPlugin for GuideProbe {
    fn name(&self) -> &str {
        "GuideProbe"
    }
    fn injects(&self) -> Vec<TypeKey> {
        vec![self.key.erase()]
    }
    fn apply<'a>(&'a self, ctx: &'a Ctx) -> BoxFuture<'a, rutis::Result<Effect>> {
        Box::pin(async move {
            let table = ctx.require_at(&self.key)?;
            if self.flag.load(Ordering::SeqCst) {
                table.register(
                    ctx,
                    self.scope.clone(),
                    GuideEntry {
                        markers: vec!["dim-probe".into()],
                        order: 65,
                        text: PROBE_ENTRY.into(),
                    },
                )?;
            }
            Ok(Effect::Done)
        })
    }
}

fn branch_probe_entry(branch: &str) -> String {
    format!(
        r#"<dim-probe branch="{branch}">: an entry a contributor registered for the branch that loaded it; the composition places it between the state and the rule entries."#
    )
}

fn branch_view(views: &Mutex<Vec<(String, FiberView)>>, branch: &str) -> FiberView {
    views
        .lock()
        .unwrap()
        .iter()
        .rev()
        .find(|(id, _)| id == branch)
        .map(|(_, view)| view.clone())
        .expect("a branch probe view")
}

#[derive(Default)]
struct LoadGate {
    armed: AtomicBool,
    applying: Notify,
    release: Notify,
}
impl LoadGate {
    fn arm(&self) {
        self.armed.store(true, Ordering::SeqCst);
    }
    fn open(&self) {
        self.release.notify_one();
    }
}

struct BranchGuideProbeOwner {
    flag: Arc<AtomicBool>,
    text: Arc<Mutex<Option<String>>>,
    gate: Option<Arc<LoadGate>>,
    views: Arc<Mutex<Vec<(String, FiberView)>>>,
    tables: Arc<Mutex<Vec<Arc<GuideEntries>>>>,
    key: Key<GuideEntries>,
    identity: Key<BranchLifecycle>,
}
impl BranchGuideProbeOwner {
    fn new(
        names: &Names<'_>,
        flag: Arc<AtomicBool>,
        text: Arc<Mutex<Option<String>>>,
        gate: Option<Arc<LoadGate>>,
        views: Arc<Mutex<Vec<(String, FiberView)>>>,
        tables: Arc<Mutex<Vec<Arc<GuideEntries>>>>,
    ) -> rutis::Result<Self> {
        Ok(Self {
            flag,
            text,
            gate,
            views,
            tables,
            key: names.key()?,
            identity: names.key()?,
        })
    }
}
impl DynPlugin for BranchGuideProbeOwner {
    fn name(&self) -> &str {
        "BranchGuideProbeOwner"
    }
    fn injects(&self) -> Vec<TypeKey> {
        vec![self.key.erase(), self.identity.erase()]
    }
    fn apply<'a>(&'a self, ctx: &'a Ctx) -> BoxFuture<'a, rutis::Result<Effect>> {
        Box::pin(async move {
            let identity = ctx.require_at(&self.identity)?;
            let table = ctx.require_at(&self.key)?;
            self.tables.lock().unwrap().push(table.clone());
            let branch = identity.identity().branch_id.clone();
            let view = mount_active(
                ctx,
                BranchGuideProbe {
                    flag: self.flag.clone(),
                    text: self.text.clone(),
                    gate: self.gate.clone(),
                    table,
                    branch: branch.clone(),
                },
            )
            .await?;
            self.views.lock().unwrap().push((branch, view));
            Ok(Effect::Done)
        })
    }
}

struct BranchGuideProbe {
    flag: Arc<AtomicBool>,
    text: Arc<Mutex<Option<String>>>,
    gate: Option<Arc<LoadGate>>,
    table: Arc<GuideEntries>,
    branch: String,
}
impl DynPlugin for BranchGuideProbe {
    fn name(&self) -> &str {
        "BranchGuideProbe"
    }
    fn injects(&self) -> Vec<TypeKey> {
        Vec::new()
    }
    fn apply<'a>(&'a self, ctx: &'a Ctx) -> BoxFuture<'a, rutis::Result<Effect>> {
        Box::pin(async move {
            if let Some(gate) = &self.gate
                && gate.armed.load(Ordering::SeqCst)
            {
                gate.applying.notify_one();
                gate.release.notified().await;
            }
            if self.flag.load(Ordering::SeqCst) {
                let text = self
                    .text
                    .lock()
                    .unwrap()
                    .clone()
                    .unwrap_or_else(|| branch_probe_entry(&self.branch));
                self.table.register(
                    ctx,
                    GuideScope::Branch(self.branch.clone()),
                    GuideEntry {
                        markers: vec!["dim-probe".into()],
                        order: 65,
                        text,
                    },
                )?;
            }
            Ok(Effect::Done)
        })
    }
}

async fn branch_probe_agent(
    dirs: &Dirs,
    store: Option<Arc<HoldingStore>>,
    flag: Arc<AtomicBool>,
    text: Arc<Mutex<Option<String>>>,
    gate: Option<Arc<LoadGate>>,
    views: Arc<Mutex<Vec<(String, FiberView)>>>,
    tables: Arc<Mutex<Vec<Arc<GuideEntries>>>>,
) -> MinimalHost {
    let mut builder = AgentBuilder::new(AgentConfig::default());
    mock_model_hosts(&mut builder);
    if let Some(store) = store {
        builder.timeline_store(dim_agent_runtime::TimelineStoreBinding::new(store));
    }
    workspace(&mut builder, dirs);
    defaults::install_with_prompt(&mut builder, Arc::new(EmptyPromptHost), None);
    builder.require_feature(Feature::new("BranchGuideProbeOwner").branch(
        "BranchGuideProbeOwner",
        move |names| {
            Ok(Box::new(BranchGuideProbeOwner::new(
                names,
                flag.clone(),
                text.clone(),
                gate.clone(),
                views.clone(),
                tables.clone(),
            )?))
        },
    ));
    platform_host(&builder, dirs).await
}

async fn restore_guide_agent(
    store: Arc<MemoryTimelineStore>,
    flag: Arc<AtomicBool>,
    views: Arc<Mutex<Vec<FiberView>>>,
) -> MinimalHost {
    let mut builder = AgentBuilder::new(AgentConfig::default());
    defaults::mock_hosts(&mut builder);
    builder.timeline_store(dim_agent_runtime::TimelineStoreBinding::new(store));
    defaults::install_with_prompt(&mut builder, Arc::new(EmptyPromptHost), None);
    builder.require_feature(Feature::new("GuideProbeOwner").session(
        "GuideProbeOwner",
        move |names| {
            Ok(Box::new(GuideProbeOwner {
                flag: flag.clone(),
                views: views.clone(),
                key: names.key()?,
                scope: GuideScope::Session,
            }))
        },
    ));
    MinimalHost::start(&builder).await.unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn each_branch_keeps_its_own_entries() {
    let dirs = Dirs::new();
    let mut builder = AgentBuilder::new(AgentConfig::default());
    mock_model_hosts(&mut builder);
    workspace(&mut builder, &dirs);
    defaults::install_with_prompt(&mut builder, Arc::new(EmptyPromptHost), None);
    let agent = platform_host(&builder, &dirs).await;
    let session = agent
        .create_session(work_config(&dirs), Default::default())
        .await
        .unwrap();
    run(&session, "on main").await;
    let main = last_system(&session, "main").await;
    assert_eq!(
        main.matches("<dim-notification").count(),
        1,
        "main carries its own exec entry once: {main:?}"
    );

    let at = session.sequence("main").unwrap();
    let child = session
        .branch(
            "main".into(),
            at,
            BranchOptions {
                prompt: "on the line".into(),
                source: BranchSource::Host {
                    operation_id: "child".into(),
                },
                title: None,
            },
        )
        .await
        .expect("the second line loads its own branch-scoped entries");
    session.idle(&child).await.unwrap();
    let line = last_system(&session, &child).await;
    assert_eq!(
        line.matches("<dim-notification").count(),
        1,
        "the line carries its own exec entry once, not both lines': {line:?}"
    );
    assert!(
        guide_of(&line).contains("<dim-branch-parent"),
        "the line was cut from main, so its guide explains the parent block: {line:?}"
    );
    assert!(
        guide_of(&main).contains("<dim-branch-parent"),
        "the parent entry registers for the Session, so main carries it too: {main:?}"
    );

    session
        .end_branch(
            &child,
            BranchSource::Host {
                operation_id: "end".into(),
            },
        )
        .await
        .unwrap();
    run(&session, "after the line ended").await;
    let after = last_system(&session, "main").await;
    assert_eq!(
        after, main,
        "ending another line leaves this line's guide unchanged"
    );
    agent.close().await.unwrap();
}

struct ProbeSource {
    version: String,
}
impl ToolProvider for ProbeSource {
    fn sets(&self) -> Vec<Arc<ToolSourceSet>> {
        vec![Arc::new(ToolSourceSet {
            key: "probe".into(),
            version: self.version.clone(),
            tools: vec![Arc::new(ToolContribution {
                definition: definition(
                    "probe",
                    "Probe a flow",
                    serde_json::json!({"type": "object"}),
                ),
                handler: Arc::new(ProbeCall),
            })],
        })]
    }
}

struct ProbeCall;
impl ToolHandler for ProbeCall {
    fn execute(
        &self,
        _: ToolCall,
        _: ToolExecutionContext,
        _: CancellationToken,
    ) -> HostFuture<'_, ToolResult> {
        Box::pin(async { Ok(ToolResult::text("probed")) })
    }
}

struct GuideToolProbe {
    flag: Arc<AtomicBool>,
    tools: Key<ToolRegistry>,
    guide: Key<GuideEntries>,
}
impl DynPlugin for GuideToolProbe {
    fn name(&self) -> &str {
        "GuideToolProbe"
    }
    fn injects(&self) -> Vec<TypeKey> {
        vec![self.tools.erase(), self.guide.erase()]
    }
    fn apply<'a>(&'a self, ctx: &'a Ctx) -> BoxFuture<'a, rutis::Result<Effect>> {
        Box::pin(async move {
            let tools = ctx.require_at(&self.tools)?;
            if !self.flag.load(Ordering::SeqCst) {
                return Ok(Effect::Done);
            }
            let guide = ctx.require_at(&self.guide)?;
            guide.register(
                ctx,
                GuideScope::Session,
                GuideEntry {
                    markers: vec!["dim-probe".into()],
                    order: 65,
                    text: PROBE_ENTRY.into(),
                },
            )?;
            ToolRegistry::register_source(
                &tools,
                ctx,
                "probe",
                Arc::new(ProbeSource {
                    version: uuid::Uuid::new_v4().to_string(),
                }),
            )?;
            Ok(Effect::Done)
        })
    }
}

struct GuideToolProbeOwner {
    flag: Arc<AtomicBool>,
    views: Arc<Mutex<Vec<FiberView>>>,
    tools: Key<ToolRegistry>,
    guide: Key<GuideEntries>,
}
impl Plugin for GuideToolProbeOwner {
    type Deps = ();
    async fn apply(&self, ctx: &Ctx, _: ()) -> rutis::Result {
        let view = mount_active(
            ctx,
            GuideToolProbe {
                flag: self.flag.clone(),
                tools: self.tools.clone(),
                guide: self.guide.clone(),
            },
        )
        .await?;
        self.views.lock().unwrap().push(view);
        Ok(())
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_tools_only_adoption_carries_the_entry_its_writer_registers() {
    let dirs = Dirs::new();
    let flag = Arc::new(AtomicBool::new(false));
    let views = Arc::new(Mutex::new(Vec::new()));
    let (flag_owner, views_owner) = (flag.clone(), views.clone());
    let mut builder = AgentBuilder::new(AgentConfig::default());
    mock_model_hosts(&mut builder);
    workspace(&mut builder, &dirs);
    defaults::install_with_prompt(&mut builder, Arc::new(EmptyPromptHost), None);
    builder.require_feature(Feature::new("GuideToolProbeOwner").session(
        "GuideToolProbeOwner",
        move |names| {
            Ok(Box::new(GuideToolProbeOwner {
                flag: flag_owner.clone(),
                views: views_owner.clone(),
                tools: names.key()?,
                guide: names.key()?,
            }))
        },
    ));
    let agent = platform_host(&builder, &dirs).await;
    let session = agent
        .create_session(work_config(&dirs), Default::default())
        .await
        .unwrap();
    assert_eq!(
        configure_prompt(
            &session,
            "main",
            dim_agent_capabilities::prompt::PromptConfigure {
                model: Some(configuration("configured")),
                ..Default::default()
            },
        )
        .await
        .unwrap(),
        ConfigureOutcome::Adopted
    );
    run(&session, "first").await;
    let first = last_system(&session, "main").await;
    run(&session, "second").await;
    let second = last_system(&session, "main").await;
    assert_eq!(
        first, second,
        "two requests between adoptions share a prefix"
    );
    assert!(!second.contains(PROBE_ENTRY), "{second:?}");

    flag.store(true, Ordering::SeqCst);
    let view = views.lock().unwrap().last().cloned().expect("a probe");
    view.restart().await.unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let adopted = last_configured(&session, "main").await;
            if adopted
                .settings
                .tool_sources
                .iter()
                .any(|source| source.key == "probe")
            {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the tools-only adoption");
    run(&session, "third").await;
    let call = last_call(&session, "main").await;
    let third = system_text(call.request.system.as_deref().unwrap());
    assert!(
        third.contains(PROBE_ENTRY),
        "the adoption carries the entry: {third:?}"
    );
    assert_eq!(
        third.replacen(&format!("{PROBE_ENTRY}\n\n"), "", 1),
        second,
        "the new System differs from the last only by the registered entry"
    );
    let published = last_configured(&session, "main").await;
    assert_eq!(
        call.request.system.as_deref(),
        published.system.as_ref(),
        "the request carries the adopted System with nothing added"
    );
    assert!(
        call.request
            .tools
            .as_ref()
            .is_some_and(|tools| tools.iter().any(|tool| tool.name == "probe")),
        "the request declares the tool the adoption carried"
    );

    let published = configurations(&session, "main").await;
    assert!(
        published.len() <= 3,
        "one load publishes at most one configuration per change"
    );
    assert!(
        published[1..]
            .windows(2)
            .all(|pair| pair[0].system == pair[1].system),
        "the two adoptions of one load compose one System"
    );
    agent.close().await.unwrap();
}
