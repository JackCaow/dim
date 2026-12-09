use super::*;
use crate::session_tree::ended_head;
use crate::session_tree::lines;
use crate::tree_protocol as wire;
use crate::{mcp_identity, mcp_identity::ToolIdentities};
use dim_agent_capabilities::approval::ApprovalToolMetas;
use dim_agent_capabilities::model_provider::{ModelProgress, ModelProvider};
use dim_agent_capabilities::prompt_state::PromptSnapshot;
use dim_agent_capabilities::session_broadcast::{
    SessionBroadcast, SessionBroadcastEvent, session_channel,
};
use dim_agent_runtime::BranchStatus;
use dim_agent_types::{
    APPROVAL_TOOL_FEATURE, AgentEvent, ApprovalToolMeta, EventKind, ROOT_BRANCH_ID,
};
use futures_util::{StreamExt, future::BoxFuture as Pending, stream::FuturesUnordered};
use rutis::Disposer;
use rutis::host::FiberStatusChanged;
use std::{collections::HashMap, sync::atomic::AtomicBool};
use tokio::sync::{mpsc, watch};
use tokio_util::task::TaskTracker;

pub(super) struct Attachment {
    pub generation: u64,
    pub _usage: crate::agents::SessionUse,
    pub cancel: CancellationToken,
    pub listener: Option<Disposer>,
    pub availability: Option<Disposer>,
    pub tasks: TaskTracker,
    pub delivery: Arc<Delivery>,
}
impl Attachment {
    pub(super) async fn retire(mut self) {
        self.cancel.cancel();
        for disposer in [self.listener.take(), self.availability.take()]
            .into_iter()
            .flatten()
        {
            if let Err(error) = disposer.dispose().await {
                tracing::warn!(%error, "subscription listener disposal failed");
            }
        }
        self.tasks.close();
        self.tasks.wait().await;
    }
}
impl Drop for Attachment {
    fn drop(&mut self) {
        self.cancel.cancel();
        for listener in [self.listener.take(), self.availability.take()]
            .into_iter()
            .flatten()
        {
            tokio::spawn(listener.dispose());
        }
    }
}

type ProgressChange = Pending<'static, (String, Option<watch::Receiver<ModelProgress>>)>;
fn progress_change(branch: String, mut receiver: watch::Receiver<ModelProgress>) -> ProgressChange {
    Box::pin(async move {
        if receiver.changed().await.is_err() {
            return (branch, None);
        }
        (branch, Some(receiver))
    })
}

struct FollowedProgress {
    provider: Arc<ModelProvider>,
    receiver: watch::Receiver<ModelProgress>,
    _stop: tokio_util::sync::DropGuard,
}

struct SentProgress {
    snapshot: ModelProgress,
    thinking_chars: u64,
}

#[derive(Default)]
struct Progress {
    changes: FuturesUnordered<ProgressChange>,
    cells: HashMap<String, Option<FollowedProgress>>,
    sent: HashMap<String, SentProgress>,
}
impl Progress {
    fn follow(
        &mut self,
        connection: &Connection,
        session: &Session,
        generation: u64,
        branch: String,
    ) -> bool {
        let current = session
            .line(&branch)
            .and_then(|owner| owner.service::<ModelProvider>())
            .ok();
        let followed = self.cells.entry(branch.clone()).or_default();
        let Some(provider) = current else {
            *followed = None;
            return true;
        };
        if followed
            .as_ref()
            .is_some_and(|old| Arc::ptr_eq(&old.provider, &provider))
        {
            return true;
        }
        let snapshot = provider.progress();
        let (tx, receiver) = watch::channel(snapshot.clone());
        let stop = CancellationToken::new();
        let observed = provider.clone();
        let observe_stop = stop.clone();
        tokio::spawn(async move {
            let listener = Arc::new(move |next: ModelProgress| {
                tx.send_if_modified(|current| {
                    if *current != next {
                        *current = next;
                        true
                    } else {
                        false
                    }
                });
                Box::pin(async { Ok(()) })
                    as rutis::host::BoxFuture<'static, Result<(), rutis::Error>>
            });
            observed
                .observe(listener, dim_agent_runtime::cancelled_on(&observe_stop))
                .await;
        });
        *followed = Some(FollowedProgress {
            provider,
            receiver: receiver.clone(),
            _stop: stop.drop_guard(),
        });
        self.changes.push(progress_change(branch.clone(), receiver));
        self.report(connection, session, generation, branch, &snapshot)
    }
    fn changed(
        &mut self,
        connection: &Connection,
        session: &Session,
        generation: u64,
        branch: String,
        receiver: Option<watch::Receiver<ModelProgress>>,
    ) -> bool {
        let Some(mut receiver) = receiver else {
            return true;
        };
        let followed = matches!(
            self.cells.get(&branch),
            Some(Some(followed)) if followed.receiver.same_channel(&receiver)
        );
        if !followed {
            return true;
        }
        let delivered = {
            let snapshot = receiver.borrow_and_update();
            self.report(connection, session, generation, branch.clone(), &snapshot)
        };
        if !delivered {
            return false;
        }
        self.changes.push(progress_change(branch, receiver));
        true
    }
    fn reacquire(&mut self, connection: &Connection, session: &Session, generation: u64) -> bool {
        let branches: Vec<_> = self.cells.keys().cloned().collect();
        branches
            .into_iter()
            .all(|branch| self.follow(connection, session, generation, branch))
    }
    fn report(
        &mut self,
        connection: &Connection,
        session: &Session,
        generation: u64,
        branch: String,
        progress: &ModelProgress,
    ) -> bool {
        let mut thinking_delta = None;
        match self.sent.get_mut(&branch) {
            Some(prev) if prev.snapshot == *progress => return true,
            Some(prev) => {
                let is_thinking_continuation = prev.snapshot.turn_id == progress.turn_id
                    && prev.snapshot.request_id == progress.request_id
                    && prev.snapshot.thinking_part_id == progress.thinking_part_id
                    && prev.snapshot.thinking_offset == progress.thinking_offset
                    && !prev.snapshot.thinking.is_empty()
                    && progress.thinking.len() >= prev.snapshot.thinking.len()
                    && progress.thinking.starts_with(&prev.snapshot.thinking);
                if is_thinking_continuation {
                    let ModelProgress {
                        turn_id: _,
                        request_id: _,
                        text_part_id,
                        thinking_part_id: _,
                        thinking_started_at,
                        text,
                        text_offset,
                        thinking,
                        thinking_offset: _,
                        tools,
                        retry,
                    } = progress;
                    let suffix = &thinking[prev.snapshot.thinking.len()..];
                    let base_len = prev.snapshot.thinking_offset + prev.thinking_chars;
                    prev.thinking_chars += suffix.chars().count() as u64;
                    prev.snapshot.thinking.push_str(suffix);
                    prev.snapshot.thinking_started_at = *thinking_started_at;
                    prev.snapshot.text_part_id.clone_from(text_part_id);
                    prev.snapshot.text.clone_from(text);
                    prev.snapshot.text_offset = *text_offset;
                    prev.snapshot.tools.clone_from(tools);
                    prev.snapshot.retry.clone_from(retry);
                    thinking_delta = Some((base_len, suffix.to_owned()));
                } else {
                    prev.thinking_chars = progress.thinking.chars().count() as u64;
                    prev.snapshot.clone_from(progress);
                }
            }
            None => {
                self.sent.insert(
                    branch.clone(),
                    SentProgress {
                        thinking_chars: progress.thinking.chars().count() as u64,
                        snapshot: progress.clone(),
                    },
                );
            }
        }
        let identities = (!progress.tools.is_empty()
            && connection.protocol_version() >= 3
            && connection.mcp_identity())
        .then(|| mcp_identity::live(session, &branch))
        .flatten();
        connection.notify(
            session.id(),
            generation,
            Notification::ModelProgress(wire::ModelProgressNotice::from_ref(
                session.id().to_owned(),
                branch,
                progress,
                identities.as_ref(),
                thinking_delta,
            )),
        )
    }
}

enum Signal {
    Branch(String),
    Closed,
}

pub(super) struct Delivery {
    ctx: Ctx,
    session_id: String,
    recipient: String,
    issued: Mutex<u64>,
    reached: watch::Sender<u64>,
    cancel: CancellationToken,
}
impl Delivery {
    pub async fn wait(&self) -> Result<(), RpcError> {
        let mut reached = self.reached.subscribe();
        let token = {
            let mut issued = self.issued.lock().expect("delivery fence");
            if *reached.borrow() == u64::MAX {
                return Ok(());
            }
            if self.cancel.is_cancelled() {
                return Err(subscription_changed());
            }
            *issued += 1;
            let _ = self.ctx.emit(SessionBroadcast::new(
                &self.session_id,
                SessionBroadcastEvent::Fence {
                    recipient: self.recipient.clone(),
                    token: *issued,
                },
            ));
            *issued
        };
        loop {
            if *reached.borrow_and_update() >= token {
                return Ok(());
            }
            tokio::select! {
                _ = self.cancel.cancelled() => {
                    return if *reached.borrow() >= token {
                        Ok(())
                    } else {
                        Err(subscription_changed())
                    };
                }
                _ = reached.changed() => {},
            }
        }
    }
}

fn subscription_changed() -> RpcError {
    RpcError::app(
        -32000,
        "subscription_changed",
        "Session subscription changed before delivery completed",
    )
}

enum ForwardState {
    Buffering(Vec<Arc<SessionBroadcast>>),
    Live,
}

struct Forward {
    connection: Weak<Connection>,
    session: Session,
    session_id: String,
    generation: u64,
    display: bool,
    mobile: bool,
    ended: AtomicBool,
    watched: Arc<Mutex<HashSet<String>>>,
    signals: mpsc::UnboundedSender<Signal>,
    delivery: Arc<Delivery>,
    state: tokio::sync::Mutex<ForwardState>,
}
impl Forward {
    async fn on_event(&self, event: Arc<SessionBroadcast>) -> Result<Option<()>, Error> {
        let mut state = self.state.lock().await;
        match &mut *state {
            ForwardState::Buffering(buffered) => buffered.push(event),
            ForwardState::Live => self.deliver(&event.record).await,
        }
        Ok(None)
    }

    async fn release(&self, pending: Vec<Notification>, pending_ids: &HashSet<String>) {
        let mut state = self.state.lock().await;
        if let Some(connection) = self.connection.upgrade() {
            for notice in pending {
                connection.notify(&self.session_id, self.generation, notice);
            }
        }
        if let ForwardState::Buffering(buffered) =
            std::mem::replace(&mut *state, ForwardState::Live)
        {
            for event in buffered {
                if let SessionBroadcastEvent::Event { event, .. } = &event.record
                    && let EventKind::ApprovalRequest(data) = &event.kind
                    && pending_ids.contains(&data.approval_id)
                {
                    continue;
                }
                self.deliver(&event.record).await;
            }
        }
    }

    async fn deliver(&self, record: &SessionBroadcastEvent) {
        match record {
            SessionBroadcastEvent::Closed => {
                self.ended.store(true, Ordering::Relaxed);
                self.acknowledge(u64::MAX);
                let _ = self.signals.send(Signal::Closed);
            }
            SessionBroadcastEvent::Notice(notice) => {
                if !self.ended.load(Ordering::Relaxed)
                    && let Some(connection) = self.connection.upgrade()
                    && connection.protocol_version() >= 3
                {
                    connection.notify(
                        &self.session_id,
                        self.generation,
                        Notification::Notice(wire::ForwardedNotice {
                            session_id: self.session_id.clone(),
                            notice: notice.clone(),
                        }),
                    );
                }
            }
            SessionBroadcastEvent::Fence { recipient, token } => {
                if recipient == &self.delivery.recipient {
                    self.acknowledge(*token);
                }
            }
            SessionBroadcastEvent::Event { branch_id, event } => {
                if let Some(connection) = self.connection.upgrade() {
                    let version = connection.protocol_version();
                    if version >= 2 && !self.watched.lock().expect("watched").contains(branch_id) {
                        let _ = self.signals.send(Signal::Branch(branch_id.clone()));
                    }
                    let notice = if self.mobile {
                        crate::mobile_projection::MobileEvent::project(event, |query| async {
                            let line = connection
                                .hub
                                .with_rpc(|rpc| rpc.index.line(&self.session_id, branch_id))?
                                .map_err(RpcError::from)?;
                            line.query(query).await.map_err(RpcError::from)
                        })
                        .await
                        .unwrap_or_else(|_| {
                            Some(crate::mobile_projection::MobileEvent::incomplete(event))
                        })
                        .map(|event| {
                            Notification::MobileEvent(crate::mobile_projection::MobileNotice {
                                session_id: self.session_id.clone(),
                                branch_id: branch_id.clone(),
                                event,
                            })
                        })
                    } else {
                        let identities = (version >= 3
                            && connection.mcp_identity()
                            && names_identity(&event.kind))
                        .then(|| mcp_identity::live(&self.session, branch_id))
                        .flatten();
                        let approval_tool = (version >= 3
                            && connection.offers(APPROVAL_TOOL_FEATURE))
                        .then(|| match &event.kind {
                            EventKind::ApprovalRequest(data) => self
                                .session
                                .line(branch_id)
                                .ok()
                                .and_then(|owner| owner.get::<ApprovalToolMetas>())
                                .and_then(|metas| {
                                    metas
                                        .get(&data.approval_id)
                                        .map(|identity| identity.for_reader(&connection.id))
                                }),
                            _ => None,
                        })
                        .flatten();
                        project(
                            version,
                            self.display,
                            &self.session_id,
                            branch_id,
                            event.clone(),
                            Projection {
                                identities,
                                mcp_identity: connection.mcp_identity(),
                                web_search: connection.web_search_input(),
                                approval_tool,
                            },
                        )
                    };
                    if let Some(notice) = notice {
                        connection.notify(&self.session_id, self.generation, notice);
                    }
                }
            }
        }
    }
}

impl Forward {
    fn acknowledge(&self, token: u64) {
        if let Some(connection) = self.connection.upgrade() {
            let attachments = connection.attachments.lock().expect("attachments");
            if !connection.closed.is_cancelled()
                && attachments
                    .get(&self.session_id)
                    .is_some_and(|a| a.generation == self.generation)
            {
                self.delivery.reached.send_if_modified(|reached| {
                    if token > *reached {
                        *reached = token;
                        true
                    } else {
                        false
                    }
                });
            }
        }
    }
}

struct Projection {
    identities: Option<Arc<ToolIdentities>>,
    mcp_identity: bool,
    web_search: bool,
    approval_tool: Option<ApprovalToolMeta>,
}
fn project(
    version: u32,
    display: bool,
    session_id: &str,
    branch_id: &str,
    event: Arc<AgentEvent>,
    projection: Projection,
) -> Option<Notification> {
    let Projection {
        identities,
        mcp_identity,
        web_search,
        approval_tool,
    } = projection;
    if display && let Some(item) = wire::CompactionItem::new(&event) {
        return Some(Notification::Display(wire::DisplayNotice {
            session_id: session_id.to_owned(),
            branch_id: branch_id.to_owned(),
            item,
        }));
    }
    match &event.kind {
        EventKind::ApprovalRequest(data) => Some(approval_request(
            version,
            session_id,
            branch_id.to_owned(),
            data.clone(),
            identities.as_ref(),
            approval_tool,
        )),
        EventKind::ApprovalCancelled(data) if version == 1 => {
            Some(Notification::ApprovalCancelled(ApprovalCancelled {
                session_id: session_id.to_owned(),
                request_id: data.approval_id.clone(),
                reason: data.reason.clone(),
            }))
        }
        EventKind::ApprovalCancelled(data) => Some(Notification::TreeApprovalCancelled(
            wire::ApprovalCancelled {
                session_id: session_id.to_owned(),
                branch_id: branch_id.to_owned(),
                request_id: data.approval_id.clone(),
                reason: data.reason.clone(),
            },
        )),
        EventKind::ApprovalRespond(data) if version >= 3 => {
            Some(Notification::TreeApprovalResolved(wire::ApprovalResolved {
                session_id: session_id.to_owned(),
                branch_id: branch_id.to_owned(),
                request_id: data.approval_id.clone(),
                decision: data.decision,
            }))
        }
        _ if version == 1 => (branch_id == ROOT_BRANCH_ID && event.parent_call_id.is_none())
            .then(|| dim_agent_types::v1::SharedEvent::new(event))
            .flatten()
            .map(|event| {
                Notification::Event(EventNotice {
                    session_id: session_id.to_owned(),
                    event,
                })
            }),
        _ => wire::ProductEvent::with_identities(
            event,
            version,
            identities,
            mcp_identity,
            web_search,
        )
        .map(|event| {
            Notification::TreeEvent(wire::EventNotice {
                session_id: session_id.to_owned(),
                branch_id: branch_id.to_owned(),
                event,
            })
        }),
    }
}

fn approval_request(
    version: u32,
    session_id: &str,
    branch_id: String,
    request: dim_agent_types::ApprovalRequestData,
    identities: Option<&Arc<ToolIdentities>>,
    approval_tool: Option<ApprovalToolMeta>,
) -> Notification {
    if version == 1 {
        Notification::ApprovalRequest(ApprovalRequest {
            session_id: session_id.to_owned(),
            request_id: request.approval_id,
            call: ApprovalCall {
                name: request.call.name,
                input: request.call.input,
            },
            reason: request.reason,
        })
    } else {
        let mcp = if version >= 3 {
            identities.and_then(|identities| identities.get(&request.call.name).cloned())
        } else {
            None
        };
        Notification::TreeApprovalRequest(wire::ApprovalRequest {
            session_id: session_id.to_owned(),
            branch_id,
            request_id: request.approval_id,
            source: request.source,
            call: dim_agent_types::ApprovalCallView {
                name: request.call.name,
                input: request.call.input,
                mcp,
            },
            reason: request.reason,
            tool: approval_tool,
        })
    }
}

fn names_identity(kind: &EventKind) -> bool {
    matches!(
        kind,
        EventKind::ApprovalRequest(_)
            | EventKind::ToolUseStart(_)
            | EventKind::ToolUse(_)
            | EventKind::ToolCall(_)
    )
}

fn state_notice(
    version: u32,
    session_id: &str,
    branch_id: &str,
    status: &BranchStatus,
) -> Notification {
    if version == 1 {
        Notification::State(StateNotice {
            session_id: session_id.to_owned(),
            running: status.running,
            stopping: status.stopping,
        })
    } else {
        Notification::BranchState(wire::StateNotice {
            session_id: session_id.to_owned(),
            state: wire::BranchState {
                branch_id: branch_id.to_owned(),
                running: status.running,
                stopping: status.stopping,
                turn_id: if version >= 3 {
                    status.turn_id.clone()
                } else {
                    None
                },
            },
        })
    }
}

type StateChange = Pending<
    'static,
    Option<(
        String,
        Option<(dim_agent_runtime::Line, watch::Receiver<()>)>,
    )>,
>;
fn state_change(
    id: String,
    line: dim_agent_runtime::Line,
    mut receiver: watch::Receiver<()>,
) -> StateChange {
    Box::pin(async move {
        match receiver.changed().await {
            Err(_) => Some((id, None)),
            Ok(()) => Some((id, Some((line, receiver)))),
        }
    })
}

impl Connection {
    #[tracing::instrument(parent = None, target = "dim_app_server::startup_timing", level = "trace", name = "session.attach", skip_all)]
    pub(super) async fn attach(
        self: &Arc<Self>,
        rpc: &Arc<RpcService>,
        id: RequestId,
        params: Attach,
        usage: crate::agents::SessionUse,
    ) -> Result<(), RpcError> {
        let (host, session) = rpc
            .index
            .session(&params.session_id)
            .ok_or_else(RpcError::closed)?;
        let version = self.protocol_version();
        if params.display && version < 3 {
            return Err(RpcError::invalid("display requires protocol v3"));
        }
        let session_id = session.id().to_owned();
        let _transition = self.transitions.lock().await;
        if session.is_closing() {
            return Err(RpcError::closed());
        }
        let mut record = rpc
            .index
            .session_record(&host, &session, version)
            .await
            .map_err(RpcError::from_session_read)?;
        if let Some(expected) = &params.expected_config {
            #[cfg(feature = "testing")]
            if let Some(hold) = self.hub.take_attach_check_hold() {
                hold.entered.notify_one();
                hold.release.notified().await;
            }
            crate::agents::check_configuration(
                &session,
                session.config(),
                &record.default_branch,
                expected,
                RpcError::from_session_read,
            )
            .await?;
        }
        let mut scoped_admission = None;
        if let Some(provider) = rpc.ctx.get::<crate::provider::ProviderService>() {
            let current = session
                .line(ROOT_BRANCH_ID)
                .map(|owner| owner.get::<PromptSnapshot>())
                .map_err(RpcError::from_session_read)?
                .and_then(|snapshot| snapshot.configuration);
            let model = current.map_or_else(
                || session.config().model.clone(),
                |model| dim_agent_types::ModelSelection {
                    provider_id: model.provider_id,
                    model_id: model.model_id,
                    capability_snapshot: model.capability_snapshot,
                    config: model.config,
                    metadata: model.metadata,
                },
            );
            provider.scoped_connection_owner(&self.id, model.metadata.as_ref(), false)?;
            if !self.is_attached(&session_id)
                && let Some(route) = provider.scoped_model(&self.id, &model)?
            {
                let admission = self.scoped_route_admission(rpc, &usage).await?;
                if rpc_line(rpc.index.as_ref(), session.id(), ROOT_BRANCH_ID)?.sequence()
                    != record.info.sequence
                {
                    return Err(RpcError::service(
                        "provider_route_conflict",
                        "Session advanced before temporary route adoption",
                    ));
                }
                let outcome = crate::agents::configure_prompt(
                    rpc.index.as_ref(),
                    session.id(),
                    ROOT_BRANCH_ID,
                    dim_agent_capabilities::prompt::PromptConfigure {
                        model: Some(route.model.clone()),
                        ..Default::default()
                    },
                )
                .await?;
                configuration_outcome(outcome)?;
                let retained = match rpc
                    .ctx
                    .get::<dim_agent_capabilities::provider_service::ProviderService>(
                ) {
                    Some(face) => face
                        .retain_startup(
                            dim_agent_capabilities::provider_service::RetainStartupRequest {
                                session_id: session.id().to_owned(),
                                generation: session.instance().ok().map(|id| id.to_string()),
                                model: route.model.clone(),
                            },
                        )
                        .await
                        .map_err(port_error),
                    None => Err(RpcError::reloading()),
                };
                if let Err(error) = retained {
                    let rollback = crate::agents::configure_prompt(
                        rpc.index.as_ref(),
                        session.id(),
                        ROOT_BRANCH_ID,
                        dim_agent_capabilities::prompt::PromptConfigure {
                            model: Some(model),
                            ..Default::default()
                        },
                    )
                    .await?;
                    configuration_outcome(rollback)?;
                    return Err(error);
                }
                record.info.sequence =
                    rpc_line(rpc.index.as_ref(), session.id(), ROOT_BRANCH_ID)?.sequence();
                if record.default_branch.branch_id == ROOT_BRANCH_ID {
                    record.default_branch.sequence = record.info.sequence;
                }
                scoped_admission = Some(admission);
            }
        }
        let SessionRecord {
            info: record_info,
            default_branch: record_default,
            turn_id,
        } = record;
        let generation = self.next_attachment.fetch_add(1, Ordering::Relaxed);
        let cancel = self.closed.child_token();
        let watched = Arc::new(Mutex::new(HashSet::new()));
        let (signals, receiver) = mpsc::unbounded_channel();
        let delivery = Arc::new(Delivery {
            ctx: host.ctx.clone(),
            session_id: session_id.clone(),
            recipient: uuid::Uuid::new_v4().to_string(),
            issued: Mutex::new(0),
            reached: watch::channel(0).0,
            cancel: cancel.clone(),
        });
        let forward = Arc::new(Forward {
            connection: Arc::downgrade(self),
            session: session.clone(),
            session_id: session_id.clone(),
            generation,
            display: params.display,
            mobile: params.mobile,
            ended: AtomicBool::new(false),
            watched: watched.clone(),
            signals,
            delivery: delivery.clone(),
            state: tokio::sync::Mutex::new(ForwardState::Buffering(Vec::new())),
        });
        #[cfg(feature = "testing")]
        if self.hub.take_attach_failure_before_registration() {
            return Err(RpcError::closed());
        }
        let listener_forward = forward.clone();
        let listener = host
            .ctx
            .listen::<SessionBroadcast>()
            .name(session_channel(&session_id))
            .on(move |event, _| {
                let forward = listener_forward.clone();
                async move { forward.on_event(event).await }
            })
            .map_err(|_| RpcError::closed())?;
        let (signal, active) = watch::channel(());
        let availability = if version >= 3 {
            let availability = Arc::new(super::mcp::Availability(signal));
            match host.ctx.on::<FiberStatusChanged>(move |event, call| {
                let availability = availability.clone();
                async move {
                    let ctx = call.ctx().clone();
                    availability.on_event(&ctx, &event, call).await
                }
            }) {
                Ok(availability) => Some((availability, active)),
                Err(_) => {
                    tokio::spawn(listener.dispose());
                    return Err(RpcError::closed());
                }
            }
        } else {
            None
        };
        let (availability, active) = availability.unzip();
        let pending = crate::approval::pending(rpc.index.as_ref(), &session_id).await;
        let mut pending_ids = HashSet::with_capacity(pending.len());
        let mut pending_notices = Vec::with_capacity(pending.len());
        for (branch_id, request) in pending {
            pending_ids.insert(request.approval_id.clone());
            let identities = (version >= 3 && self.mcp_identity())
                .then(|| mcp_identity::live(&session, &branch_id))
                .flatten();
            let approval_tool = (version >= 3 && self.offers(APPROVAL_TOOL_FEATURE))
                .then(|| {
                    session
                        .line(&branch_id)
                        .ok()
                        .and_then(|owner| owner.get::<ApprovalToolMetas>())
                        .and_then(|metas| {
                            metas
                                .get(&request.approval_id)
                                .map(|identity| identity.for_reader(&self.id))
                        })
                })
                .flatten();
            pending_notices.push(approval_request(
                version,
                &session_id,
                branch_id,
                request,
                identities.as_ref(),
                approval_tool,
            ));
        }
        let admitted = match self.hub.admit() {
            Ok(admitted) => admitted,
            Err(error) => {
                tokio::spawn(listener.dispose());
                if let Some(availability) = availability {
                    tokio::spawn(availability.dispose());
                }
                return Err(error);
            }
        };
        let ended = session.is_closing();
        let tasks = TaskTracker::new();
        let attached_clients =
            self.hub.attached_clients(&session_id) + usize::from(!self.is_attached(&session_id));
        let previous = {
            let mut attachments = self.attachments.lock().expect("attachments");
            let previous = attachments.insert(
                session_id.clone(),
                Attachment {
                    _usage: usage,
                    generation,
                    cancel: cancel.clone(),
                    listener: Some(listener),
                    availability,
                    tasks: tasks.clone(),
                    delivery,
                },
            );
            let adopted = session
                .line(ROOT_BRANCH_ID)
                .map(|owner| owner.get::<PromptSnapshot>())
                .ok()
                .flatten()
                .and_then(|snapshot| snapshot.configuration);
            let compaction_window = match adopted
                .as_ref()
                .map(|configuration| &configuration.metadata)
            {
                Some(metadata) => metadata.as_ref(),
                None => session.config().model.metadata.as_ref(),
            }
            .and_then(|metadata| metadata.startup.as_ref())
            .map(|startup| {
                (
                    startup.auto_compact_window,
                    startup.auto_compact_window_explicit,
                )
            });
            let (model, model_preferences, capability_snapshot, catalog_provider_id) = match adopted
            {
                Some(configuration) => (
                    dim_agent_types::ModelId {
                        provider_id: configuration.provider_id.clone(),
                        model_id: configuration.model_id.clone(),
                    },
                    crate::provider::adopted_selection_preferences(
                        configuration.config.as_ref(),
                        configuration.metadata.as_ref(),
                    ),
                    configuration.capability_snapshot,
                    crate::provider::scoped_routes::logical_provider(
                        configuration.metadata.as_ref(),
                    )
                    .map(str::to_owned),
                ),
                None => (
                    record_info.model.clone(),
                    crate::provider::adopted_selection_preferences(
                        session.config().model.config.as_ref(),
                        session.config().model.metadata.as_ref(),
                    ),
                    session.config().model.capability_snapshot.clone(),
                    crate::provider::scoped_routes::logical_provider(
                        session.config().model.metadata.as_ref(),
                    )
                    .map(str::to_owned),
                ),
            };
            let record = SessionInfo {
                attached_clients,
                model,
                ..record_info
            };
            let reply = AttachResult {
                session: record,
                default_branch: record_default,
                turn_id,
                model_preferences,
                capability_snapshot: capability_snapshot.map(Box::new),
                catalog_provider_id,
                auto_compact_window: compaction_window.and_then(|(window, _)| window),
                auto_compact_window_explicit: compaction_window
                    .is_some_and(|(_, explicit)| explicit),
            };
            if self
                .sender
                .send(Outbound::result(id, Ok(Reply::Attach(reply))), false)
                .is_err()
            {
                if let Some(removed) = attachments.remove(&session_id) {
                    tokio::spawn(removed.retire());
                }
                if let Some(previous) = previous {
                    tokio::spawn(previous.retire());
                }
                return Err(RpcError::wire(-32603, "Connection closed"));
            }
            previous
        };
        drop(admitted);
        drop(scoped_admission);
        forward.release(pending_notices, &pending_ids).await;
        if let Some(previous) = previous {
            previous.retire().await;
        }
        self.hub.notify_clients(&session_id);
        if version >= 3 && rpc.mcp.is_some() {
            let this = self.clone();
            let host = host.clone();
            let session = session.clone();
            let cancel = cancel.clone();
            tasks.spawn(async move {
                this.follow_mcp(host, session, generation, cancel).await;
            });
        }
        let this = self.clone();
        let followed = session_id.clone();
        tasks.spawn(async move {
            this.follow(
                session, generation, cancel, watched, receiver, active, ended,
            )
            .await;
            let mut attachments = this.attachments.lock().expect("attachments");
            if attachments
                .get(&followed)
                .is_some_and(|a| a.generation == generation)
            {
                attachments.remove(&followed);
                this.hub.ui.detach(&this.id, &followed);
                this.hub.notify_clients(&followed);
            }
        });
        Ok(())
    }

    pub(super) fn line_ended_aware(
        &self,
        session: &Session,
        branch: &str,
    ) -> Result<dim_agent_runtime::Line, RpcError> {
        match self.line(session, branch) {
            Ok(line) => Ok(line),
            Err(_) if ended_head(session, branch).unwrap_or(None).is_some() => Err(RpcError::from(
                dim_agent_runtime::AgentError::BranchEnded(branch.to_owned()),
            )),
            Err(error) => Err(error),
        }
    }

    pub(super) fn line(
        &self,
        session: &Session,
        branch: &str,
    ) -> Result<dim_agent_runtime::Line, RpcError> {
        self.hub
            .with_rpc(|rpc| rpc.index.line(session.id(), branch))?
            .map_err(RpcError::from)
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "one parameter per part of the follow loop's state"
    )]
    async fn follow(
        &self,
        session: Session,
        generation: u64,
        cancel: CancellationToken,
        watched: Arc<Mutex<HashSet<String>>>,
        mut signals: mpsc::UnboundedReceiver<Signal>,
        mut active: Option<watch::Receiver<()>>,
        mut ended: bool,
    ) {
        #[cfg(feature = "testing")]
        if let Some(hold) = self.hub.take_follow_hold() {
            hold.waiting.notify_one();
            tokio::select! {
                _ = cancel.cancelled() => {
                    hold.cancelled.notify_one();
                    hold.release.notified().await;
                }
                _ = hold.release.notified() => {}
            }
        }
        let version = self.protocol_version();
        let id = session.id().to_owned();
        let mut watches = FuturesUnordered::<StateChange>::new();
        let mut reported = HashMap::<String, BranchStatus>::new();
        let mut progress = active.is_some().then(Progress::default);
        let watch_branch = |branch: String,
                            watches: &mut FuturesUnordered<StateChange>,
                            reported: &mut HashMap<String, BranchStatus>,
                            progress: &mut Option<Progress>| {
            let Ok(line) = self.line(&session, &branch) else {
                if ended_head(&session, &branch).unwrap_or(None).is_some() {
                    let closed = BranchStatus {
                        closed: true,
                        ..Default::default()
                    };
                    if reported.get(&branch) != Some(&closed) {
                        if !self.notify(
                            &id,
                            generation,
                            state_notice(version, &id, &branch, &closed),
                        ) {
                            return false;
                        }
                        reported.insert(branch.clone(), closed);
                    }
                }
                return true;
            };
            let mut receiver = line.watch();
            watched.lock().expect("watched").insert(branch.clone());
            receiver.borrow_and_update();
            let sent = match line.context().state() {
                Ok(current) => {
                    let sent = self.notify(
                        &id,
                        generation,
                        state_notice(version, &id, &branch, &current),
                    );
                    reported.insert(branch.clone(), current);
                    sent
                }
                Err(dim_agent_runtime::AgentError::Reloading(_)) => true,
                Err(_) => return true,
            };
            watches.push(state_change(branch.clone(), line, receiver));
            match progress {
                Some(progress) if sent => progress.follow(self, &session, generation, branch),
                _ => sent,
            }
        };
        let branches: Vec<_> = if version == 1 {
            vec![ROOT_BRANCH_ID.to_owned()]
        } else {
            lines(&session)
                .unwrap_or_default()
                .into_iter()
                .map(|info| info.id)
                .collect()
        };
        for branch in branches {
            if !watch_branch(branch, &mut watches, &mut reported, &mut progress) {
                return;
            }
        }
        while !ended {
            tokio::select! {
                biased;
                _ = cancel.cancelled() => return,
                signal = signals.recv() => match signal {
                    Some(Signal::Branch(branch)) => {
                        let known = watched.lock().expect("watched").contains(&branch);
                        if !known
                            && !watch_branch(branch, &mut watches, &mut reported, &mut progress)
                        {
                            return;
                        }
                    }
                    Some(Signal::Closed) | None => ended = true,
                },
                changed = watches.next(), if !watches.is_empty() => {
                    let Some(Some((branch, receiver))) = changed else {
                        continue;
                    };
                    let Some((line, mut receiver)) = receiver else {
                        let gone = BranchStatus {
                            closed: true,
                            ..Default::default()
                        };
                        if reported.get(&branch) != Some(&gone) {
                            let notice = state_notice(version, &id, &branch, &gone);
                            if !self.notify(&id, generation, notice) {
                                return;
                            }
                            reported.insert(branch, gone);
                        }
                        continue;
                    };
                    receiver.borrow_and_update();
                    match line.context().state() {
                        Ok(next) => {
                            if reported.get(&branch) != Some(&next) {
                                let notice = state_notice(version, &id, &branch, &next);
                                if !self.notify(&id, generation, notice) {
                                    return;
                                }
                                reported.insert(branch.clone(), next.clone());
                            }
                            if !next.closed {
                                watches.push(state_change(branch, line, receiver));
                            }
                        }
                        Err(dim_agent_runtime::AgentError::Reloading(_)) => {
                            watches.push(state_change(branch, line, receiver));
                        }
                        Err(_) => {
                            let closed = BranchStatus {
                                closed: true,
                                ..Default::default()
                            };
                            if reported.get(&branch) != Some(&closed) {
                                let notice = state_notice(version, &id, &branch, &closed);
                                if !self.notify(&id, generation, notice) {
                                    return;
                                }
                                reported.insert(branch, closed);
                            }
                        }
                    }
                }
                changed = async {
                    match &mut progress {
                        Some(progress) if !progress.changes.is_empty() => {
                            progress.changes.next().await
                        }
                        _ => std::future::pending().await,
                    }
                } => {
                    let progress = progress.as_mut().expect("progress follows v3");
                    if let Some((branch, receiver)) = changed
                        && !progress.changed(self, &session, generation, branch, receiver)
                    {
                        return;
                    }
                }
                result = async {
                    match &mut active {
                        Some(active) => active.changed().await,
                        None => std::future::pending().await,
                    }
                } => {
                    if result.is_err() {
                        active = None;
                        continue;
                    }
                    let progress = progress.as_mut().expect("progress follows v3");
                    if !progress.reacquire(self, &session, generation) {
                        return;
                    }
                }
            }
        }
        let cleanup = tokio::select! {
            biased;
            _ = cancel.cancelled() => return,
            result = session.closed() => result,
        };
        let branches: Vec<_> = if version == 1 {
            vec![ROOT_BRANCH_ID.to_owned()]
        } else {
            lines(&session)
                .unwrap_or_default()
                .into_iter()
                .map(|info| info.id)
                .collect()
        };
        for branch in branches {
            let status = self
                .line(&session, &branch)
                .and_then(|line| line.context().state().map_err(RpcError::from))
                .unwrap_or(dim_agent_runtime::BranchStatus {
                    closed: true,
                    ..Default::default()
                });
            if !self.notify(
                &id,
                generation,
                state_notice(version, &id, &branch, &status),
            ) {
                return;
            }
        }
        self.notify(
            &id,
            generation,
            Notification::Closed(ClosedNotice {
                session_id: id.clone(),
                reason: cleanup
                    .err()
                    .map(|_| "Session cleanup failed".to_owned())
                    .or_else(|| session.failure().map(|_| "Session failed".to_owned())),
            }),
        );
    }

    pub(super) fn notify(&self, id: &str, generation: u64, notice: Notification) -> bool {
        let attachments = self.attachments.lock().expect("attachments");
        if !attachments
            .get(id)
            .is_some_and(|a| a.generation == generation)
        {
            return false;
        }
        self.sender.send(Outbound::notice(notice), false).is_ok()
    }
}
