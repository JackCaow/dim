use crate::{
    context_block,
    host::{
        CancelledFn, HostError, HostErrorKind, HostFuture, LoadPrompt, call_until_cancelled,
        cancelled_on,
    },
    host_platform::{
        ExecShellRuntime, HostInfo, HostPlatform, Os, OutputEncoding, ShellEdition, ShellStatus,
    },
    prompt::Prompt,
    prompt_state::PromptSnapshot,
    tool_registry::ToolRegistry,
};
use dim_agent_runtime::{
    AgentBuilder, BranchLifecycle, BranchPhase, ConfigureUpdate, Names, PromptSourceTarget,
    Registrations, ReplyLanguage, SESSION_GROUP, SessionConfig, SessionScope, StateCell,
};
use dim_agent_types::*;
use rutis::host::{BoxFuture, CtxHost, DynPlugin, Effect, ErrorKind, InstanceId, Key, TypeKey};
use rutis::{Ctx, Error};
use sha2::{Digest, Sha256};
use std::{
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};
use tokio_util::{sync::CancellationToken, task::TaskTracker};

pub const BASE: &str = "dim/base";
pub const PROJECT_INSTRUCTIONS: &str = "dim/instructions/project";
pub const USER_INSTRUCTIONS: &str = "dim/instructions/user";
pub const SESSION: &str = "dim/session";
pub const ENVIRONMENT: &str = "dim/environment/context";
pub const DATE: &str = "dim/environment/date";
pub const LANGUAGE: &str = "dim/language";
const CHECKED: [&str; 5] = [
    PROJECT_INSTRUCTIONS,
    USER_INSTRUCTIONS,
    ENVIRONMENT,
    DATE,
    LANGUAGE,
];

pub type Today = Arc<dyn Fn() -> String + Send + Sync>;

pub(crate) const DATE_CHECK: Duration = Duration::from_secs(60);

pub fn install(builder: &mut AgentBuilder) {
    install_with_clock(builder, Arc::new(local_today), DATE_CHECK);
}

pub fn install_with_clock(builder: &mut AgentBuilder, today: Today, every: Duration) {
    install_with_config(builder, today, every, PromptSourcesConfig::default());
}

const REGISTRY_READY_KEY: &str = "dim/prompt_sources/registry";

pub(crate) struct PromptRegistryReady;

pub(crate) fn registry_ready_key(session: InstanceId) -> Key<PromptRegistryReady> {
    Key::named(REGISTRY_READY_KEY).instance(session)
}

pub fn install_with_config(
    builder: &mut AgentBuilder,
    today: Today,
    every: Duration,
    config: PromptSourcesConfig,
) {
    crate::register_names(builder);
    builder.require_feature(
        dim_agent_runtime::Feature::new("PromptSources")
            .session("PromptSources", move |names| {
                Ok(Box::new(PromptSourcesPlugin::with_config(
                    names,
                    today.clone(),
                    config.clone(),
                )?))
            })
            .branch("PromptSourcesBranch", move |names| {
                Ok(Box::new(PromptSourcesBranchPlugin {
                    branch: names.key()?,
                    sources: names.key()?,
                    configure: names.key()?,
                    prompts: names.state_cell()?,
                    language: names.key()?,
                    every,
                }))
            }),
    );
}

pub fn install_empty(builder: &mut AgentBuilder) {
    crate::register_names(builder);
    builder.require_feature(
        dim_agent_runtime::Feature::new("PromptSources").session("PromptSources", |names| {
            Ok(Box::new(EmptyPromptSourcesPlugin::new(names)?))
        }),
    );
}

pub fn install_fixed(
    builder: &mut AgentBuilder,
    host: Arc<dyn LoadPrompt>,
    initial: Option<ConfigureUpdate>,
) {
    crate::register_names(builder);
    builder.require_feature(dim_agent_runtime::Feature::new("PromptSources").session(
        "PromptSources",
        move |names| {
            Ok(Box::new(FixedPromptSourcesPlugin {
                sources: names.key()?,
                host: host.clone(),
                initial: initial.clone(),
            }))
        },
    ));
}

const SOURCES: [&str; 7] = [
    BASE,
    SESSION,
    PROJECT_INSTRUCTIONS,
    USER_INSTRUCTIONS,
    ENVIRONMENT,
    DATE,
    LANGUAGE,
];

pub fn refresh() -> crate::prompt::PromptConfigure {
    crate::prompt::PromptConfigure {
        reload: targets(CHECKED),
        ..Default::default()
    }
}

pub fn language_update() -> crate::prompt::PromptConfigure {
    crate::prompt::PromptConfigure {
        reload: targets([LANGUAGE]),
        ..Default::default()
    }
}

pub fn language_body(language: ReplyLanguage) -> String {
    format!(
        "The operator set this session's reply language to {}.",
        language.name()
    )
}

pub fn language_entry(language: Option<ReplyLanguage>, scope: PromptScope) -> Option<PromptEntry> {
    let body = language.map(language_body)?;
    Some(PromptEntry {
        source: LANGUAGE.into(),
        version: sha256_version(&body),
        body,
        scope,
        delivery: PromptDelivery::State,
        order: 220,
    })
}

pub fn session_entry(body: String, scope: PromptScope) -> Option<PromptEntry> {
    (!body.trim().is_empty()).then(|| PromptEntry {
        source: SESSION.into(),
        version: sha256_version(&body),
        body,
        scope,
        delivery: PromptDelivery::System,
        order: 50,
    })
}

pub fn local_today() -> String {
    jiff::Zoned::now().strftime("%Y-%m-%d").to_string()
}

pub(crate) fn sha256_version(text: &str) -> String {
    let digest = Sha256::digest(text.as_bytes());
    let mut version = String::with_capacity(7 + digest.len() * 2);
    version.push_str("sha256:");
    for byte in digest {
        version.push_str(&format!("{byte:02x}"));
    }
    version
}

const IDENTITY: &str = "You are DimAgent. You and the user work together in their workspace toward whatever they're trying to get done.";
const DEFAULTS: &str = "Safety:
Never introduce code that exposes, logs, or commits secrets, tokens, or credentials.
Do not weaken existing authentication, authorization, or input validation unless the user explicitly asks.

Tone and communication:
Think and respond in the same language as the user unless asked otherwise.
Keep responses concise; add detail only when it materially helps; skip unnecessary preamble and wrap-up; use emojis only when asked.

Progress updates:
The user reads your reply text, while your thinking and most tool call details stay hidden; say what they need to know in the text.
Before the first substantive tool call of a task, say in one sentence what you are about to do.
Exception: when the request asks for only a final answer, a patch or structured output, or when a task needs no tool or one quick read, write no text before or between tool calls.
While you work, write one short sentence when you start a new phase, when a finding changes the plan, or when you hit a blocker.

Objectivity:
Prioritize technical accuracy over agreeing with the user. Disagree when warranted; correction beats false agreement.
Do not fabricate facts, capabilities, results, or whether tests passed. If unsure, say so and verify.

Engineering:
Follow the user's request and the repository's existing conventions, libraries, and patterns.
Make the smallest change that fully solves the problem; avoid unrelated refactors.
Fail fast on invalid input and surface clear errors.
Run relevant tests or checks after code changes, using repository-documented commands.

Git:
Stage only files you intentionally changed for the current task, using explicit paths.
Protect unrelated user changes when editing, resolving conflicts, staging, or committing.
Avoid `git add -A`, `git add .`, `git stash`, `git reset --hard`, `git checkout .`, `git clean -fd`, `git commit --no-verify`, and force push.
Do not commit unless the user asks you to.

Working method:
If the user only needs information or explanation, answer directly.

Ending a turn:
Finish any independent work that can be done now before ending the turn.
When the remaining work depends on asynchronous background tasks or agent notifications, end the turn or use the wait tool; do not poll or sleep.
Otherwise continue until the task is complete, explicit user input is required, or a real external blocker prevents further progress.

Other:
When referencing specific code, include `file_path:line_number`.
When mentioning a file, especially a local file, render it as a markdown link (e.g. `[name](path)`) so the client can display it. To link to a specific line, append `#L{line}` to the href (e.g. `[name](path/to/file#L42)`). `:{line}` is also supported as a fallback.
When linking to a local file outside the current workspace, preserve the complete absolute path or use an exact workspace-relative path including every required `..` segment (for example, `../Documents/file.md`); never shorten it to a workspace-relative-looking path such as `Documents/file.md`.";

const POSIX_GUIDANCE: &str = "Use POSIX shell syntax. Quote paths with single quotes and escape an embedded single quote as '\\''.";
const FILE_ENCODING_GUIDANCE: &str = "The read, edit, and write tools receive text as Unicode strings and do not pass it through the shell code page. Shell encoding concerns do not change the dedicated file tool selection rules. If read returns text_encoding_required, retry with an explicit read.encoding such as gbk or cp936; do not guess legacy encodings.";

fn shell_guidance(edition: ShellEdition) -> (&'static str, &'static str) {
    match edition {
        ShellEdition::Pwsh => (
            "pwsh",
            "Use PowerShell 7 syntax: $env:NAME; invoke a quoted executable path with & 'C:\\path with spaces\\app.exe'; && is supported.",
        ),
        ShellEdition::WindowsPowershell => (
            "windows-powershell",
            "Use Windows PowerShell 5.1 syntax: $env:NAME; invoke a quoted executable path with & 'C:\\path with spaces\\app.exe'; do not use &&.",
        ),
        ShellEdition::Cmd => (
            "cmd",
            "Use cmd.exe syntax: %NAME%; quote paths with double quotes; escape metacharacters with ^; %NAME% expands even inside quotes; delayed ! expansion is disabled; do not use PowerShell syntax.",
        ),
        ShellEdition::GitBash => (
            "git-bash",
            "Use Git Bash POSIX syntax. Quote paths with single quotes and escape an embedded single quote as '\\''. Shell commands use Git Bash paths such as /c/path; read, write, and edit keep native Windows paths.",
        ),
        ShellEdition::Bash => ("bash", POSIX_GUIDANCE),
        ShellEdition::Zsh => ("zsh", POSIX_GUIDANCE),
        ShellEdition::Sh => ("sh", POSIX_GUIDANCE),
        ShellEdition::Dash => ("dash", POSIX_GUIDANCE),
        ShellEdition::Ksh => ("ksh", POSIX_GUIDANCE),
    }
}

fn xml_tag(name: &str, value: &str) -> String {
    format!("<{name}>{}</{name}>", context_block::text(value))
}

fn environment(
    platform: &HostInfo,
    cwd: &str,
    policy: &PromptSourcesConfig,
    shell_mode: bool,
) -> String {
    let os = match platform.os {
        Os::Macos => "darwin",
        Os::Linux => "linux",
        Os::Windows => "win32",
    };
    let mut entries = vec![xml_tag("cwd", cwd), xml_tag("home", &platform.home)];
    match &platform.exec_shell {
        ShellStatus::Available(ExecShellRuntime {
            executable_path,
            edition,
            output_encoding,
            ..
        }) => {
            let shell = *edition;
            let (edition, built_in) = shell_guidance(shell);
            let guidance = match &policy.shell_guidance {
                Some(custom) => custom(shell),
                None => built_in.to_owned(),
            };
            entries.push(xml_tag("shell", executable_path));
            entries.push(xml_tag("shell_edition", edition));
            entries.push(xml_tag("shell_guidance", &guidance));
            entries.push(xml_tag(
                "shell_output_encoding",
                match output_encoding {
                    OutputEncoding::Utf8 => "utf8",
                    OutputEncoding::Unknown => "unknown",
                },
            ));
            if platform.os == Os::Windows && !shell_mode {
                let guidance = policy
                    .file_encoding_guidance
                    .as_deref()
                    .unwrap_or(FILE_ENCODING_GUIDANCE);
                entries.push(xml_tag("file_encoding_guidance", guidance));
            }
        }
        ShellStatus::Unavailable { reason, .. } => {
            entries.push(xml_tag("shell", &format!("unavailable: {reason}")));
        }
    }
    entries.push(xml_tag("platform", os));
    if let Some(timezone) = &platform.timezone {
        entries.push(xml_tag("timezone", timezone));
    }
    format!("\n{}\n", entries.join("\n"))
}

fn read_project_instructions(path: &Path) -> Result<String, HostError> {
    let bytes = std::fs::read(path).map_err(|error| {
        HostError::failed(format!(
            "{PROJECT_INSTRUCTIONS}: AGENTS.md not readable: {}",
            error.kind()
        ))
    })?;
    String::from_utf8(bytes).map_err(|_| {
        HostError::failed(format!("{PROJECT_INSTRUCTIONS}: AGENTS.md not valid UTF-8"))
    })
}

fn read_instructions(cwd: &Path, home: &Path, project: bool) -> Result<Option<String>, HostError> {
    let project_path = cwd
        .ancestors()
        .map(|dir| dir.join("AGENTS.md"))
        .find(|candidate| candidate.exists());
    if project {
        return project_path
            .map(|path| {
                let content = read_project_instructions(&path)?;
                Ok((!content.trim().is_empty()).then(|| {
                    format!(
                        "# Project instructions ({}; applies to this directory and below)\n{}",
                        context_block::text(&path.display().to_string()),
                        context_block::text(content.trim())
                    )
                }))
            })
            .transpose()
            .map(Option::flatten);
    }
    let user_path = home.join("AGENTS.md");
    if project_path.as_ref().is_some_and(
        |path| matches!((path.canonicalize(), user_path.canonicalize()), (Ok(a), Ok(b)) if a == b),
    ) {
        return Ok(None);
    }
    Ok(std::fs::read_to_string(user_path)
        .ok()
        .filter(|content| !content.trim().is_empty())
        .map(|content| {
            format!(
                "# User instructions (~/AGENTS.md)\n{}",
                context_block::text(content.trim())
            )
        }))
}

async fn load_instructions(
    cwd: &str,
    home: &Path,
    project: bool,
) -> Result<Option<String>, HostError> {
    let (cwd, home) = (PathBuf::from(cwd), home.to_owned());
    tokio::task::spawn_blocking(move || read_instructions(&cwd, &home, project))
        .await
        .map_err(|_| HostError::failed("AGENTS.md read task failed"))?
}

#[derive(Clone, Default)]
pub struct PromptSourcesConfig {
    pub base: Option<Arc<str>>,
    pub shell_guidance: Option<Arc<dyn Fn(ShellEdition) -> String + Send + Sync>>,
    pub file_encoding_guidance: Option<Arc<str>>,
}

struct LanguageState {
    language: Option<ReplyLanguage>,
    version: u64,
}

pub struct SessionLanguage {
    state: std::sync::Mutex<LanguageState>,
}
impl SessionLanguage {
    pub fn new(language: Option<ReplyLanguage>) -> Self {
        Self {
            state: std::sync::Mutex::new(LanguageState {
                language,
                version: 0,
            }),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SessionLanguageReply {
    pub language: Option<ReplyLanguage>,
    pub version: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SessionLanguageChange {
    pub previous: Option<ReplyLanguage>,
    pub version: u64,
}

#[rutis::service]
impl SessionLanguage {
    pub fn get(&self) -> SessionLanguageReply {
        let state = self.state.lock().expect("session language");
        SessionLanguageReply {
            language: state.language,
            version: state.version,
        }
    }

    pub fn set(&self, language: Option<ReplyLanguage>) -> SessionLanguageChange {
        let mut state = self.state.lock().expect("session language");
        let previous = std::mem::replace(&mut state.language, language);
        state.version += 1;
        SessionLanguageChange {
            previous,
            version: state.version,
        }
    }
}

pub(crate) fn targets<'a>(sources: impl IntoIterator<Item = &'a str>) -> Vec<PromptSourceTarget> {
    sources
        .into_iter()
        .map(|source| PromptSourceTarget {
            source: source.into(),
            scope: PromptScope::Branch {
                timeline: ROOT_BRANCH_ID.into(),
            },
        })
        .collect()
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize, thiserror::Error)]
#[serde(tag = "code", rename_all = "snake_case")]
pub enum PromptLoadError {
    #[error("unknown prompt source: {name}")]
    Unknown { name: String },
    #[error("{message}")]
    Cancelled { message: String },
    #[error("{message}")]
    Closed { message: String },
    #[error("{message}")]
    Failed {
        message: String,
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "causeCode")]
        cause_code: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "causeData")]
        cause_data: Option<serde_json::Value>,
    },
}

impl PromptLoadError {
    fn from_host(source: &str, error: HostError) -> Self {
        match error {
            HostError::Cancelled(message) => Self::Cancelled { message },
            HostError::Failed {
                kind: HostErrorKind::OwnerClosed,
                message,
                ..
            } => Self::Closed { message },
            HostError::Failed {
                kind: HostErrorKind::UnknownSource,
                ..
            } => Self::Unknown {
                name: source.to_owned(),
            },
            other => Self::Failed {
                message: other.to_string(),
                cause_code: None,
                cause_data: None,
            },
        }
    }
}

impl From<rutis::host::CallError> for PromptLoadError {
    fn from(error: rutis::host::CallError) -> Self {
        if let Some(remote) = error
            .raw()
            .and_then(|raw| raw.downcast_ref::<rutis_bridge::session::Error>())
        {
            return match remote {
                rutis_bridge::session::Error::Remote { message, .. }
                    if remote.code() == Some("cancelled") =>
                {
                    Self::Cancelled {
                        message: message.clone(),
                    }
                }
                rutis_bridge::session::Error::Remote { message, .. }
                    if remote.code() == Some("closed") =>
                {
                    Self::Closed {
                        message: message.clone(),
                    }
                }
                rutis_bridge::session::Error::Remote { message, .. } => Self::Failed {
                    message: message.clone(),
                    cause_code: remote.code().map(str::to_owned),
                    cause_data: remote.data(),
                },
                other => Self::Failed {
                    message: other.to_string(),
                    cause_code: other.code().map(str::to_owned),
                    cause_data: other.data(),
                },
            };
        }
        Self::Failed {
            message: error.to_string(),
            cause_code: None,
            cause_data: None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize, thiserror::Error)]
#[serde(tag = "code", rename_all = "snake_case")]
pub enum PromptRegistrationError {
    #[error("prompt source {name} is registered already")]
    Duplicate { name: String },
    #[error("{message}")]
    Closed { message: String },
    #[error("{message}")]
    Fixed { message: String },
}

type SourceLoadFn = Arc<
    dyn Fn(
            PromptSourceTarget,
            String,
        ) -> BoxFuture<'static, std::result::Result<Option<PromptEntry>, PromptLoadError>>
        + Send
        + Sync,
>;

struct ActiveLoad {
    cancel: CancellationToken,
    done: CancellationToken,
}

#[derive(Default)]
struct ActiveLoads {
    next: std::sync::atomic::AtomicU64,
    entries: std::sync::Mutex<std::collections::HashMap<String, ActiveLoad>>,
}

struct ActiveLoadGuard {
    active: Arc<ActiveLoads>,
    id: String,
    done: CancellationToken,
}

impl Drop for ActiveLoadGuard {
    fn drop(&mut self) {
        self.active
            .entries
            .lock()
            .expect("active prompt loads")
            .remove(&self.id);
        self.done.cancel();
    }
}

impl ActiveLoads {
    fn begin(self: &Arc<Self>, cancel: CancellationToken) -> (String, ActiveLoadGuard) {
        let sequence = self.next.fetch_add(1, std::sync::atomic::Ordering::Relaxed) + 1;
        let id = format!("prompt-load-{sequence}");
        let done = CancellationToken::new();
        self.entries.lock().expect("active prompt loads").insert(
            id.clone(),
            ActiveLoad {
                cancel,
                done: done.clone(),
            },
        );
        (
            id.clone(),
            ActiveLoadGuard {
                active: self.clone(),
                id,
                done,
            },
        )
    }

    fn get(&self, id: &str) -> Option<(CancellationToken, CancellationToken)> {
        self.entries
            .lock()
            .expect("active prompt loads")
            .get(id)
            .map(|entry| (entry.cancel.clone(), entry.done.clone()))
    }
}

#[derive(Clone)]
struct CallbackPrompt {
    load: SourceLoadFn,
    active: Arc<ActiveLoads>,
}

impl CallbackPrompt {
    fn load(
        &self,
        target: PromptSourceTarget,
        cancel: CancellationToken,
    ) -> BoxFuture<'static, std::result::Result<Option<PromptEntry>, PromptLoadError>> {
        let load = self.load.clone();
        let active = self.active.clone();
        Box::pin(async move {
            if cancel.is_cancelled() {
                return Err(PromptLoadError::Cancelled {
                    message: "prompt load cancelled".into(),
                });
            }
            let (load_id, _guard) = active.begin(cancel);
            load(target, load_id).await
        })
    }
}

pub(crate) fn source_callback(
    prompts: &Arc<PromptSources>,
    source: Arc<dyn LoadPrompt>,
) -> impl Fn(
    PromptSourceTarget,
    String,
) -> BoxFuture<'static, std::result::Result<Option<PromptEntry>, PromptLoadError>>
+ Send
+ Sync
+ 'static {
    let prompts = Arc::downgrade(prompts);
    move |target, load_id| {
        let prompts = prompts.clone();
        let source = source.clone();
        Box::pin(async move {
            let source_name = target.source.clone();
            let cancel = CancellationToken::new();
            let _done = cancel.clone().drop_guard();
            let watch_cancel = cancel.clone();
            let watch = async move {
                let cancelled = match prompts.upgrade() {
                    Some(prompts) => prompts.cancelled(load_id).await,
                    None => true,
                };
                if cancelled {
                    watch_cancel.cancel();
                }
            };
            let load = source.load(target, cancel);
            tokio::pin!(load);
            let result = tokio::select! {
                biased;
                () = watch => load.await,
                result = &mut load => result,
            };
            result.map_err(|error| PromptLoadError::from_host(&source_name, error))
        })
    }
}

enum SourceBacking {
    Registry {
        sources: Arc<Registrations<CallbackPrompt>>,
        config: Arc<SessionConfig>,
    },
    Fixed {
        host: Arc<dyn LoadPrompt>,
        initial: Option<Box<ConfigureUpdate>>,
    },
}

pub struct PromptSources {
    backing: SourceBacking,
    active: Arc<ActiveLoads>,
    closed: CancellationToken,
}

impl PromptSources {
    pub fn registry(config: Arc<SessionConfig>, closed: CancellationToken) -> Self {
        Self {
            backing: SourceBacking::Registry {
                sources: Arc::default(),
                config,
            },
            active: Arc::default(),
            closed,
        }
    }

    pub fn over(
        host: Arc<dyn LoadPrompt>,
        initial: Option<ConfigureUpdate>,
        closed: CancellationToken,
    ) -> Self {
        Self {
            backing: SourceBacking::Fixed {
                host,
                initial: initial.map(Box::new),
            },
            active: Arc::default(),
            closed,
        }
    }
}

#[rutis::service]
impl PromptSources {
    pub fn register(
        &self,
        ctx: &Ctx,
        name: String,
        load: impl Fn(
            PromptSourceTarget,
            String,
        )
            -> BoxFuture<'static, std::result::Result<Option<PromptEntry>, PromptLoadError>>
        + Send
        + Sync
        + 'static,
    ) -> std::result::Result<(), PromptRegistrationError> {
        if self.closed.is_cancelled() {
            return Err(PromptRegistrationError::Closed {
                message: "prompt sources are closed".into(),
            });
        }
        let SourceBacking::Registry { sources, .. } = &self.backing else {
            return Err(PromptRegistrationError::Fixed {
                message: "fixed prompt sources do not accept registrations".into(),
            });
        };
        sources
            .register(
                ctx,
                name.clone(),
                CallbackPrompt {
                    load: Arc::new(load),
                    active: self.active.clone(),
                },
            )
            .map(|_| ())
            .map_err(|error| match error.kind() {
                Some(ErrorKind::PluginFailed(_)) => PromptRegistrationError::Duplicate { name },
                _ => PromptRegistrationError::Closed {
                    message: error.to_string(),
                },
            })
    }

    pub async fn load(
        &self,
        target: PromptSourceTarget,
        cancelled: CancelledFn,
    ) -> std::result::Result<Option<PromptEntry>, PromptLoadError> {
        if self.closed.is_cancelled() {
            return Err(PromptLoadError::Closed {
                message: "prompt sources are closed".into(),
            });
        }
        let cancel = self.closed.child_token();
        let finish = cancel.clone().drop_guard();
        let result = match &self.backing {
            SourceBacking::Registry { sources, .. } => match sources.get(&target.source) {
                Some(registration) => {
                    let source = registration.value.clone();
                    call_until_cancelled(cancelled, cancel.clone(), source.load(target, cancel))
                        .await
                }
                None => Err(PromptLoadError::Unknown {
                    name: target.source,
                }),
            },
            SourceBacking::Fixed { host, .. } => {
                let host = host.clone();
                let source_name = target.source.clone();
                call_until_cancelled(cancelled, cancel.clone(), host.load(target, cancel))
                    .await
                    .map_err(|error| PromptLoadError::from_host(&source_name, error))
            }
        };
        finish.disarm();
        result
    }

    pub async fn cancelled(&self, load_id: String) -> bool {
        let Some((cancel, done)) = self.active.get(&load_id) else {
            return false;
        };
        tokio::select! {
            biased;
            _ = cancel.cancelled() => true,
            _ = done.cancelled() => false,
        }
    }

    pub fn initial(&self) -> Option<ConfigureUpdate> {
        match &self.backing {
            SourceBacking::Fixed { initial, .. } => initial.as_deref().cloned(),
            SourceBacking::Registry { sources, config } => {
                let names: Vec<String> = sources
                    .all()
                    .iter()
                    .map(|entry| entry.name.clone())
                    .collect();
                Some(ConfigureUpdate {
                    sources: targets(names.iter().map(String::as_str)),
                    model: Some(config.model.clone()),
                })
            }
        }
    }
}

struct FixedPromptSourcesPlugin {
    sources: Key<PromptSources>,
    host: Arc<dyn LoadPrompt>,
    initial: Option<ConfigureUpdate>,
}

impl DynPlugin for FixedPromptSourcesPlugin {
    fn name(&self) -> &str {
        "PromptSources"
    }
    fn injects(&self) -> Vec<TypeKey> {
        vec![]
    }
    fn apply<'a>(&'a self, ctx: &'a Ctx) -> BoxFuture<'a, rutis::Result<Effect>> {
        Box::pin(async move {
            ctx.provide_at(
                self.sources.clone(),
                Arc::new(PromptSources::over(
                    self.host.clone(),
                    self.initial.clone(),
                    ctx.cancellation_token(),
                )),
            )?;
            Ok(Effect::Done)
        })
    }
}

struct EmptyPromptSourcesPlugin {
    config: Key<SessionScope>,
    sources: Key<PromptSources>,
    registry: Key<PromptRegistryReady>,
}

impl EmptyPromptSourcesPlugin {
    fn new(names: &Names<'_>) -> Result<Self, Error> {
        let session = names.instance(SESSION_GROUP)?;
        Ok(Self {
            config: names.key()?,
            sources: names.key()?,
            registry: registry_ready_key(session),
        })
    }
}

impl DynPlugin for EmptyPromptSourcesPlugin {
    fn name(&self) -> &str {
        "PromptSources"
    }
    fn injects(&self) -> Vec<TypeKey> {
        vec![self.config.erase()]
    }
    fn apply<'a>(&'a self, ctx: &'a Ctx) -> BoxFuture<'a, rutis::Result<Effect>> {
        Box::pin(async move {
            let config = Arc::new(
                ctx.require_at(&self.config)?
                    .describe()
                    .map_err(|error| {
                        rutis::Error::msg(format!("Session description unavailable: {error}"))
                    })?
                    .config,
            );
            ctx.provide_at(
                self.sources.clone(),
                Arc::new(PromptSources::registry(config, ctx.cancellation_token())),
            )?;
            ctx.provide_at(self.registry.clone(), Arc::new(PromptRegistryReady))?;
            Ok(Effect::Done)
        })
    }
}

struct Sources {
    platform: Arc<HostPlatform>,
    config: Arc<SessionConfig>,
    tools: Arc<ToolRegistry>,
    today: Today,
    stopped: CancellationToken,
    policy: PromptSourcesConfig,
    language: Arc<SessionLanguage>,
}

impl LoadPrompt for Sources {
    fn load(
        &self,
        target: PromptSourceTarget,
        cancel: CancellationToken,
    ) -> HostFuture<'_, Option<PromptEntry>> {
        Box::pin(async move {
            if cancel.is_cancelled() {
                return Err(HostError::Cancelled("prompt source load cancelled".into()));
            }
            if self.stopped.is_cancelled() {
                return Err(HostError::failed("prompt sources reloading"));
            }
            let (body, delivery, order) = match target.source.as_str() {
                BASE => (
                    Some(match &self.policy.base {
                        Some(base) => base.to_string(),
                        None => format!("{IDENTITY}\n{DEFAULTS}"),
                    }),
                    PromptDelivery::System,
                    0,
                ),
                PROJECT_INSTRUCTIONS | USER_INSTRUCTIONS => {
                    let info = self
                        .platform
                        .info()
                        .await
                        .map_err(|error| HostError::failed(error.to_string()))?;
                    let body = load_instructions(
                        &self.config.cwd,
                        Path::new(&info.home),
                        target.source == PROJECT_INSTRUCTIONS,
                    )
                    .await?;
                    let order = if target.source == PROJECT_INSTRUCTIONS {
                        100
                    } else {
                        110
                    };
                    (body, PromptDelivery::Context, order)
                }
                ENVIRONMENT => {
                    let info = self
                        .platform
                        .info()
                        .await
                        .map_err(|error| HostError::failed(error.to_string()))?;
                    (
                        Some(environment(
                            &info,
                            &self.config.cwd,
                            &self.policy,
                            self.tools.effective_mode() == dim_agent_types::ToolMode::Shell,
                        )),
                        PromptDelivery::State,
                        200,
                    )
                }
                DATE => (
                    Some(context_block::text(&(self.today)())),
                    PromptDelivery::State,
                    210,
                ),
                LANGUAGE => (
                    self.language.get().language.map(language_body),
                    PromptDelivery::State,
                    220,
                ),
                SESSION => {
                    return Ok(session_entry(
                        self.config.system_prompt.clone(),
                        target.scope,
                    ));
                }
                other => {
                    return Err(HostError::classified(
                        HostErrorKind::UnknownSource,
                        format!("unknown prompt source: {other}"),
                    ));
                }
            };
            Ok(body.map(|body| PromptEntry {
                source: target.source,
                version: sha256_version(&body),
                body,
                scope: target.scope,
                delivery,
                order,
            }))
        })
    }
}

pub struct PromptSourcesPlugin {
    platform: Key<HostPlatform>,
    config: Key<SessionScope>,
    tools: Key<ToolRegistry>,
    sources: Key<PromptSources>,
    registry: Key<PromptRegistryReady>,
    language: Key<SessionLanguage>,
    settings: Option<Key<crate::prompt_settings::PromptSettings>>,
    pub today: Today,
    policy: PromptSourcesConfig,
}
impl PromptSourcesPlugin {
    pub fn new(names: &Names<'_>, today: Today) -> rutis::Result<Self> {
        Self::with_config(names, today, PromptSourcesConfig::default())
    }
    pub fn with_config(
        names: &Names<'_>,
        today: Today,
        policy: PromptSourcesConfig,
    ) -> rutis::Result<Self> {
        let session = names.instance(SESSION_GROUP)?;
        Ok(Self {
            platform: names.key()?,
            config: names.key()?,
            tools: names.key()?,
            sources: names.key()?,
            registry: registry_ready_key(session),
            language: names.key()?,
            settings: names
                .registered::<crate::prompt_settings::PromptSettings>()
                .then(|| names.key::<crate::prompt_settings::PromptSettings>())
                .transpose()?,
            today,
            policy,
        })
    }
}
impl DynPlugin for PromptSourcesPlugin {
    fn name(&self) -> &str {
        "PromptSources"
    }
    fn injects(&self) -> Vec<TypeKey> {
        vec![
            self.platform.erase(),
            self.config.erase(),
            self.tools.erase(),
        ]
    }
    fn apply<'a>(&'a self, ctx: &'a Ctx) -> BoxFuture<'a, rutis::Result<Effect>> {
        Box::pin(async move {
            let platform = ctx.require_at(&self.platform)?;
            let config = Arc::new(
                ctx.require_at(&self.config)?
                    .describe()
                    .map_err(|error| {
                        rutis::Error::msg(format!("Session description unavailable: {error}"))
                    })?
                    .config,
            );
            let tools = ctx.require_at(&self.tools)?;
            let language = Arc::new(SessionLanguage::new(config.language));
            let mut policy = self.policy.clone();
            if policy.base.is_none() {
                let settings = match &self.settings {
                    Some(key) => ctx.get_at(key),
                    None => None,
                };
                if let Some(settings) = settings {
                    match settings
                        .base(crate::host::cancelled_on(
                            &ctx.cancellation_token().child_token(),
                        ))
                        .await
                    {
                        Ok(reply) => {
                            if let Some(base) = reply.text {
                                policy.base = Some(Arc::from(base));
                            }
                        }
                        Err(error) => {
                            tracing::warn!(%error, "base prompt setting was not read")
                        }
                    }
                }
            }
            let sources: Arc<dyn LoadPrompt> = Arc::new(Sources {
                platform,
                config: config.clone(),
                tools,
                today: self.today.clone(),
                stopped: ctx.cancellation_token(),
                policy,
                language: language.clone(),
            });
            let prompt_sources =
                Arc::new(PromptSources::registry(config, ctx.cancellation_token()));
            for name in SOURCES {
                prompt_sources.register(
                    ctx,
                    name.to_owned(),
                    source_callback(&prompt_sources, sources.clone()),
                )?;
            }
            ctx.provide_at(self.sources.clone(), prompt_sources)?;
            ctx.provide_at(self.registry.clone(), Arc::new(PromptRegistryReady))?;
            ctx.provide_at(self.language.clone(), language)?;
            Ok(Effect::Done)
        })
    }
}

pub struct PromptSourcesBranchPlugin {
    branch: Key<BranchLifecycle>,
    sources: Key<PromptSources>,
    configure: Key<Prompt>,
    prompts: Key<StateCell<PromptSnapshot>>,
    language: Key<SessionLanguage>,
    every: Duration,
}
impl DynPlugin for PromptSourcesBranchPlugin {
    fn name(&self) -> &str {
        "PromptSourcesBranch"
    }
    fn injects(&self) -> Vec<TypeKey> {
        vec![
            self.branch.erase(),
            self.sources.erase(),
            self.configure.erase(),
            self.prompts.erase(),
            self.language.erase(),
        ]
    }
    fn apply<'a>(&'a self, ctx: &'a Ctx) -> BoxFuture<'a, rutis::Result<Effect>> {
        Box::pin(async move {
            let branch = ctx.require_at(&self.branch)?;
            let host = ctx.require_at(&self.sources)?;
            let configure = ctx.require_at(&self.configure)?;
            let prompts = ctx.require_at(&self.prompts)?;
            let language = ctx.require_at(&self.language)?;
            let (every, lifecycle) = (self.every, ctx.cancellation_token());
            let initial_opening = branch.phase() != BranchPhase::Active;
            let prompts = prompts.subscribe();
            let tasks = TaskTracker::new();
            tasks.spawn(async move {
                tokio::select! {
                    _ = lifecycle.cancelled() => return,
                    active = branch.activated() => if !active { return },
                }
                if initial_opening {
                    if !reconcile_language(&lifecycle, &branch, &configure, &prompts, &language)
                        .await
                    {
                        return;
                    }
                    tokio::select! {
                        _ = lifecycle.cancelled() => return,
                        _ = branch.closing() => return,
                        _ = tokio::time::sleep(every) => {}
                    }
                }
                loop {
                    let mut changed = Vec::new();
                    for target in targets(CHECKED)
                        .into_iter()
                        .filter(|target| target.source != LANGUAGE)
                    {
                        let current = tokio::select! {
                            _ = lifecycle.cancelled() => return,
                            loaded = host.load(target.clone(), cancelled_on(&lifecycle)) => loaded,
                        };
                        match current {
                            Ok(current)
                                if current.as_ref()
                                    != prompts
                                        .borrow()
                                        .entries
                                        .get(&(target.source.clone(), target.scope.clone())) =>
                            {
                                changed.push((target, current));
                            }
                            Ok(_) => {}
                            Err(error) => tracing::warn!(%error, source = target.source, "prompt source was not checked"),
                        }
                    }
                    if !changed.is_empty() {
                        let request = crate::prompt::PromptConfigure {
                            model: None,
                            sources: changed
                                .into_iter()
                                .map(|(target, entry)| crate::prompt::PromptSourceAdoption {
                                    target,
                                    entry,
                                    version: None,
                                })
                                .collect(),
                            reload: Vec::new(),
                        };
                        tokio::select! {
                            _ = lifecycle.cancelled() => return,
                            result = configure.configure(request) => {
                                if let Err(error) = result {
                                    tracing::warn!(%error, "changed prompt sources were not adopted");
                                }
                            }
                        }
                    }
                    if !reconcile_language(&lifecycle, &branch, &configure, &prompts, &language)
                        .await
                    {
                        return;
                    }
                    tokio::select! {
                        _ = lifecycle.cancelled() => return,
                        _ = branch.closing() => return,
                        _ = tokio::time::sleep(every) => {}
                    }
                }
            });
            ctx.effect(move || async move {
                tasks.close();
                tasks.wait().await;
                Ok(())
            })?;
            Ok(Effect::Done)
        })
    }
}

async fn reconcile_language(
    lifecycle: &CancellationToken,
    branch: &BranchLifecycle,
    configure: &Prompt,
    prompts: &tokio::sync::watch::Receiver<PromptSnapshot>,
    language: &SessionLanguage,
) -> bool {
    let language_target = targets([LANGUAGE]).pop().expect("language target");
    loop {
        let current = language.get();
        let adopted = configure.adopted_version(language_target.clone());
        if adopted == Some(current.version) {
            return true;
        }
        let desired = language_entry(current.language, language_target.scope.clone());
        let existing = prompts
            .borrow()
            .entries
            .get(&(
                language_target.source.clone(),
                language_target.scope.clone(),
            ))
            .cloned();
        if adopted.is_none() && current.version == 0 && desired == existing {
            return true;
        }
        let request = crate::prompt::PromptConfigure {
            model: None,
            sources: vec![crate::prompt::PromptSourceAdoption {
                target: language_target.clone(),
                entry: desired,
                version: Some(current.version),
            }],
            reload: Vec::new(),
        };
        let outcome = tokio::select! {
            _ = lifecycle.cancelled() => return false,
            _ = branch.closing() => return false,
            result = configure.configure(request) => result,
        };
        match outcome {
            Ok(_) if language.get().version != current.version => continue,
            Ok(_) => return true,
            Err(error) => {
                tracing::warn!(%error, source = LANGUAGE, "language prompt source was not adopted");
                return true;
            }
        }
    }
}
