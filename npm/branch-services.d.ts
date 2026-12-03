// Generated from the service declarations; do not edit.

/** What a method's `Err(e)` throws: named after `e`'s type, `code` its variant, `message` its `Display`, `data` its serde value. */
export interface RustError<Name extends string = string, Code extends string = string, Data = unknown> extends Error {
  readonly name: Name
  readonly code: Code
  readonly data: Data
}

export interface AgentLoop {
  /**
   * [`Self::compact`] for a caller that reaches this line by id.
   * @throws {AgentErrorThrown}
   */
  compactCommand(): Promise<number | bigint>
}

export type BranchSource =
  | { kind: "tool"; turn_id: string; request_id: string; call_id: string }
  | /** A host operation: a client's own entry, or a plugin's id. */ { kind: "host"; operation_id: string }
  | /** A line a client opened through `session.branch_create`, whose opener is the user. It is a conversation line, so the core tells it from a plugin's without reading the operation's id. */ { kind: "user"; operation_id: string }

export type ApprovalCallData = {
  name: string
  input: import('./plugin.js').BridgeJsonObject
}

export type ApprovalRequestData = {
  approval_id: string
  source: BranchSource
  call: ApprovalCallData
  reason: string
}

/** Live requests held by one owner and the earliest start among them, in Unix milliseconds. */
export type PendingRequestSummary = {
  count: number | bigint
  oldestAt?: number | bigint | null
}

export type ApprovalDecision = "allow" | "deny"

export interface Approval {
  /**
   * The committed requests no answer or cancellation ended, in request
   * order: what the `approval` face's `pending` reads.
   */
  pending(): Promise<ApprovalRequestData[]>
  /** Counts published, unanswered requests on this branch, with their oldest creation time. */
  pendingSummary(): Promise<PendingRequestSummary>
  /**
   * Answers request `request_id` with `decision`: what the `approval`
   * face's `decide` calls, and answered once the branch dispatched the
   * answer.
   * @throws {ApprovalRespondErrorThrown}
   */
  decide(requestId: string, decision: ApprovalDecision): Promise<void>
}

export type BaselineSource = "provider_baseline" | "full_estimate"

/**
 * What a preparation at the committed head would write into
 * `context/budget`, plus the compaction threshold. Token counts are
 * estimates that travel as JSON numbers and may carry a fraction, so
 * clients decode them as `f64`.
 */
export type ContextUsage = {
  through: number | bigint
  contextWindow: number
  outputTokens: number
  thresholdTokens: number
  estimatedInputTokens: number
  baselineSource: BaselineSource
}

export type ContextUsageErrorKind = "notConfigured" | "notReady" | "model" | "read"

/**
 * Why a usage read answered nothing, as data: the caller maps the kind to the
 * code its own protocol reports.
 */
export type ContextUsageError = {
  kind: ContextUsageErrorKind
  message: string
}

/** The face's service name comes from this type's name. */
export interface ContextPreparation {
  /**
   * The current head's budget, for a caller that reaches this line by
   * id: the owner's own read, ended when the caller drops the call.
   * @throws {ContextUsageErrorThrown}
   */
  usageNow(): Promise<ContextUsage>
}

/** The connections attached to one Session now. */
export type SessionPresenceRequest = {
  sessionId: string
}

/**
 * The channels the model may see. `tui` is a UI leaf; a leaf's underlying
 * connection is not counted again.
 */
export type ClientChannel = "tui" | "cli" | "web" | "acp" | "remote" | "desktop" | "unknown"

/** One attached connection. */
export type ClientPresence = {
  channel: ClientChannel
  /** The client's self-declared `hello.clientName`; never an identity. */
  label?: string | null
}

/** The `presences` reply; an unknown Session is empty. */
export type SessionPresencesReply = {
  presences: ClientPresence[]
}

/**
 * The `sessionClientsHost` face: the connections attached to each Session,
 * as data. The App Server binds its connection and UI registries; a Rust
 * reader calls [`Self::presences`] directly and a part of another language
 * calls the same operation by name.
 */
export interface SessionClientsHost {
  /** The connections attached to `request.session_id` now. */
  presences(request: SessionPresenceRequest): Promise<SessionPresencesReply>
}

/**
 * One worktree association to record: the Session, the Git common directory
 * and worktree root it belongs to, and the Session's verified subtree. The
 * paths are UTF-8 strings, as every path that crosses is ([service faces
 * §1](../../../docs/design/service-faces.md#1-规则)).
 */
export type WorktreeAssociation = {
  sessionId: string
  repository: string
  root: string
  subtree: string
}

/** What `worktreeAssociations.associate` fails with: `{code, message}`. */
export type WorktreeAssociationError = { code: "failed"; message: string }

/**
 * The `worktreeAssociations` face: the association store records a verified
 * directory and its Session subtree atomically. The owner binds its write; a
 * Rust reader calls [`Self::associate`] directly and a part of another
 * language calls the same operation by name.
 */
export interface WorktreeAssociations {
  /**
   * Records `request`'s directory and Session subtree as one association.
   * @throws {WorktreeAssociationErrorThrown}
   */
  associate(request: WorktreeAssociation): Promise<void>
}

/** The `variables` reply: the names only, never a credential value. */
export type CredentialVariablesReply = {
  variables: string[]
}

/**
 * The `credentialVariablesHost` face: the names of the environment variables
 * the owner reads credentials from. The owner binds its read; a Rust reader
 * calls [`Self::variables`] directly and a part of another language calls the
 * same operation by name.
 */
export interface CredentialVariablesHost {
  /** The names, in the owner's set order. */
  variables(): Promise<CredentialVariablesReply>
}

export type ToolExecutionContext = {
  turnId: string
  requestId: string
  branchId: string
}

export interface ToolHost {
  /**
   * Runs one call through the host's tools as `caller` names the branch's
   * execution. The driver is the implementation; this is the `toolHost`
   * face ([tool contributions §2.1](../../../docs/architecture/rust-agent/tool-contributions.md#21-宿主工具的-toolhost-数据面)).
   *
   * This is raw driver execution: it does not resolve write targets or run
   * Permission or Approval. The caller owns admission; model-driven calls
   * must use the branch ToolExecutor flow before reaching the driver.
   * `caller` identifies execution context and does not grant authority.
   * @throws {HostErrorThrown}
   */
  execute(call: { id: string; name: string; input: { [key: string]: unknown } }, caller: ToolExecutionContext, cancelled: () => void | Promise<void>): Promise<import('./plugin.js').ToolResult>
}

/** Byte limits for a configured command's two streams. */
export type OutputLimits = {
  stdout: number | bigint
  stderr: number | bigint
}

/**
 * The system services a host-owned helper may reach beyond its files. The
 * set is closed: every rule a variant adds is recorded in
 * `docs/architecture/rust-agent/plugins/HostPlatform.md` with the denial it
 * answers.
 */
export type SystemServices =
  | /** No system service: the helper reads the system baseline, its own executable and [`Confinement::read`], and writes [`Confinement::write`]; everything else is denied. */ "none"
  | /** On-device text recognition: Apple Vision, the Apple Neural Engine and the GPU, and the sandbox extension that hands the framework's cache to the neural-engine compiler service. */ "onDeviceRecognition"

/** A request to run one confined helper on this node. */
export type ConfinedRequest = {
  program: string
  args: string[]
  read: string[]
  write: string[]
  env?: Record<string, string>
  timeoutMs: number | bigint
  outputLimit: OutputLimits
  services: SystemServices
}

/**
 * A confined helper's bounded result. Success means it stayed within its
 * limits; an output limit is an error, not a truncated reply.
 */
export type ConfinedReply = {
  status?: number | null
  stdout: string
  stderr: string
  confined: boolean
}

/** The output stream that reached its limit. */
export type ConfinedStream = "stdout" | "stderr"

export type HostPlatformError =
  | { invalid: string }
  | { invalid_path: { path: string; reason: string } }
  | "timed_out"
  | { output_limit: { stream: ConfinedStream } }
  | "task_unknown"
  | "task_exists"
  | "task_running"
  | "task_ended"
  | { output_unavailable: string }
  | "cancelled"
  | "closed"
  | { io: string }
  | { isolation_config_invalid: string }
  | { isolation_unavailable: string }
  | { exec_shell_config_invalid: string }
  | { exec_shell_unavailable: string }
  | { exec_shell_cwd_unsupported: string }
  | { cwd_not_found: string }
  | { exec_shell_path_mapping_failed: string }
  | { failed: string }

/**
 * A request to compose the PATH a child process gets. `base` is UTF-8; a
 * result that cannot be represented answers `None`.
 */
export type ChildPathRequest = {
  directories: string[]
  base: string
}

/** A request to remove a persistent-shell output directory. */
export type RemoveOutputDirectoryRequest = {
  path: string
}

/**
 * A request to run one configured command with stdin. `env` is UTF-8; a
 * non-UTF-8 environment belongs to the in-process binding.
 */
export type SpawnWithStdinRequest = {
  /** A shell command. Empty when `program` names the command instead. */
  command?: string
  /** A program started without a shell; exclusive with `command`. */
  program?: string | null
  /** The program's arguments, used only with `program`. */
  args?: string[]
  cwd: string
  env: Record<string, string | null>
  /** Environment names whose values are removed before `env` applies. */
  removeEnvPrefixes?: string[]
  stdin?: string | null
  timeoutMs: number | bigint
  limits: OutputLimits
}

export type SpawnWithStdinStatus = "exited" | "signaled" | "cancelled" | "timed_out"

export type SpawnWithStdinReply = {
  status: SpawnWithStdinStatus
  exitCode?: number | null
  signal?: string | null
  durationMs: number | bigint
  stdout: string
  stderr: string
  stdoutTruncated: boolean
  stderrTruncated: boolean
}

export type ShellEdition = "bash" | "zsh" | "sh" | "dash" | "ksh" | "git-bash" | "pwsh" | "windows-powershell" | "cmd"

export type ShellSource =
  | /** The executable path configured in `exec-shell.json`. */ "explicit"
  | /** A supported login shell (macOS / Linux). */ "login"
  | /** The POSIX fallback chain after an unsupported or missing login shell. */ "fallback"
  | /** The Windows automatic order `pwsh -> Windows PowerShell -> cmd`. */ "automatic"

export type OutputEncoding = "utf8" | "unknown"

export type ExecShellRuntime = {
  executable: string
  edition: ShellEdition
  source: ShellSource
  outputEncoding: OutputEncoding
}

export type ShellStatus =
  | { state: "available" } & ExecShellRuntime
  | { state: "unavailable"; code: string; reason: string }

/**
 * Whether a new process can be sandboxed on this host, or why it cannot. The
 * Process isolation control shows this; preparation reads the same backend.
 */
export type SandboxBackend = { state: "available" } | { state: "unavailable"; reason: string }

export type Os = "darwin" | "linux" | "win32"

/** The process facts the `hostPlatform.info` operation answers. */
export type HostInfo = {
  os: Os
  arch: string
  home: string
  timezone?: string | null
  execRoot: string
  platformRoots: string[]
  backend: SandboxBackend
  execShell: ShellStatus
}

/** Whether a started command is confined by the Process isolation switch. */
export type SpawnConfine =
  | /** Follow the host's execution settings. */ "settings"
  | /** Run without the sandbox; for a command the user typed themselves. */ "none"

/** Whether a started command's stdin is connected to a pipe. */
export type SpawnStdin =
  | /** Standard input is closed. */ "null"
  | /** Standard input is a pipe the caller writes with `write`. */ "pipe"

/** Whether a started command's stdout is captured or consumed as a byte stream. */
export type StdoutSink =
  | /** Captured into the task's output and read with `read`/`output`/`tail`. */ "capture"
  | /** A byte stream consumed by `readOutput`; the task captures no stdout. */ "pipe"

/** Where a started command's stderr goes. */
export type StderrSink =
  | /** Merged into the task's captured output, as `exec` reports it. */ "merge"
  | /** The last `bytes` of stderr are kept in memory for `stderrTail`. */ { tail: { bytes: number | bigint } }

/** A request to start a command on this execution node. */
export type SpawnRequest = {
  taskId: string
  /** A shell command. Empty when `program` names the command instead. */
  command?: string
  /** A program started without a shell; exclusive with `command`. */
  program?: string | null
  /** The program's arguments, used only with `program`. */
  args?: string[]
  cwd: string
  workspace: string
  roots: string[]
  outputDir: string
  timeoutMs?: number | bigint | null
  confine?: SpawnConfine
  stdin?: SpawnStdin
  stdout?: StdoutSink
  stderr?: StderrSink
  /** Environment overrides; a `None` value removes the name. */
  env?: Record<string, string | null>
  /** Environment names whose values are removed before `env` applies. */
  removeEnvPrefixes?: string[]
}

export type SpawnReply = {
  taskId: string
  /** The capture path for `stdout: Capture`; absent for `stdout: Pipe`. */
  outputPath?: string | null
}

export type WaitRequest = {
  taskId: string
  timeoutMs?: number | bigint | null
}

/** How a wait reply ended, or that it is still running. */
export type WaitStatus = "running" | "exited" | "signaled" | "timed_out" | "cancelled" | "failed"

/** Why a task reached a failed or cancelled terminal record. */
export type TaskFailure =
  | { code: "output_write_failed"; message: string }
  | { code: "terminate_failed"; message: string }
  | { code: "job_unavailable"; message: string }
  | { code: "shell_exited" }
  | { code: "shell_reset" }
  | { code: "command_failed" }
  | { code: "unknown_exit" }
  | { code: "owner_unloaded" }

/** A wait reply; terminal when the task ended, `running` when the wait deadline elapsed. */
export type WaitReply = {
  status: WaitStatus
  text?: string | null
  exitCode?: number | null
  signal?: string | null
  durationMs: number | bigint
  /** The capture path; absent for a piped stdout. */
  outputPath?: string | null
  outputBytes: number | bigint
  outputTruncated: boolean
  preview: string
  previewTruncated: boolean
  failure?: TaskFailure | null
  failureNote?: string | null
}

export type TaskRequest = {
  taskId: string
}

/** A request to start a persistent PTY shell on this execution node. */
export type ShellRequest = {
  taskId: string
  cwd: string
  workspace: string
  roots: string[]
  outputDir: string
  cols: number
  rows: number
}

export type ShellCommandStart = {
  taskId: string
  startMarker: string
  endMarker: string
}

export type ShellJobStart = {
  taskId: string
  endMarker: string
  /** Absolute path of the job's log; it must be inside the shell output directory. */
  outputPath: string
}

export type ShellWrite = {
  taskId: string
  data: string
  command?: ShellCommandStart | null
  job?: ShellJobStart | null
}

export type ShellResize = {
  taskId: string
  cols: number
  rows: number
}

export type OutputRequest = {
  taskId: string
  cursor?: number | bigint | null
  limit?: number | bigint | null
}

/** A page of a task's captured output. */
export type OutputPageReply = {
  text: string
  bytes: number | bigint
  totalBytes: number | bigint
  nextCursor?: number | bigint | null
  truncated: boolean
  retainedFrom: number | bigint
  reset?: boolean | null
}

/** A request to consume a task's piped stdout. */
export type ReadOutputRequest = {
  taskId: string
  waitMs?: number | bigint | null
  limit?: number | bigint | null
}

export type ReadOutputReply = {
  /** The consumed bytes, base64. */
  data: string
  /** Stdout closed and this reply drained the last bytes. */
  eof: boolean
}

/** A request for a task's retained stderr tail. */
export type StderrTailRequest = {
  taskId: string
  limit?: number | bigint | null
}

export type StderrTailReply = {
  /** The retained tail bytes, base64. */
  data: string
  /** Bytes before the returned tail were dropped. */
  truncated: boolean
}

export type OutputPathReply = {
  outputPath: string
}

export type OutputTail = {
  text: string
  totalBytes: number | bigint
  truncated: boolean
}

/** Process facts and the source of the exec shell preference. */
export interface HostPlatform {
  /**
   * Runs one confined helper and returns its bounded result.
   * @throws {HostPlatformErrorThrown}
   */
  spawnConfined(request: ConfinedRequest, cancelled: () => void | Promise<void>): Promise<ConfinedReply>
  /**
   * Composes the PATH a child process gets, as data. The served base is
   * UTF-8; a non-UTF-8 daemon PATH uses [`Self::child_path_process`] in
   * process and is not expressible through this face.
   */
  childPath(request: ChildPathRequest): Promise<string | null>
  /**
   * Removes a persistent-shell output directory below `execRoot`.
   * @throws {HostPlatformErrorThrown}
   */
  removeOutputDirectory(request: RemoveOutputDirectoryRequest): Promise<void>
  /**
   * Runs one configured command with stdin and returns its bounded result.
   * @throws {HostPlatformErrorThrown}
   */
  spawnWithStdin(request: SpawnWithStdinRequest, cancelled: () => void | Promise<void>): Promise<SpawnWithStdinReply>
  /**
   * Reads the configured exec shell for this invocation without reloading
   * the plugin. Explicitly constructed platforms keep their supplied shell.
   */
  execShell(): Promise<ShellStatus>
  /** The sandbox backend a new process would use. */
  sandboxBackend(): Promise<SandboxBackend>
  /**
   * The directory the persistent shell owns: `<home>/.dim/exec`.
   * @throws {HostPlatformErrorThrown}
   */
  execRoot(): Promise<string>
  /**
   * The process facts a consumer needs, in one call. Resolves the exec
   * shell; in-process callers that need only captured facts read the fields.
   * @throws {HostPlatformErrorThrown}
   */
  info(): Promise<HostInfo>
  /**
   * Starts a command on this node and returns the task id and output path.
   * Requires the plugin-built owner.
   * @throws {HostPlatformErrorThrown}
   */
  spawn(request: SpawnRequest, cancelled: () => void | Promise<void>): Promise<SpawnReply>
  /**
   * Waits for a task's terminal record. `timeoutMs` stops the wait and
   * answers `running`; it never kills the task. `cancelled` ends only the
   * wait. Use `kill` to stop the task.
   * @throws {HostPlatformErrorThrown}
   */
  wait(request: WaitRequest, cancelled: () => void | Promise<void>): Promise<WaitReply>
  /**
   * Closes a started command's stdin pipe, if it has one, so a server that
   * reads until EOF can exit on its own.
   * @throws {HostPlatformErrorThrown}
   */
  closeStdin(request: TaskRequest): Promise<void>
  /**
   * Kills a task's process tree.
   * @throws {HostPlatformErrorThrown}
   */
  kill(request: TaskRequest): Promise<void>
  /**
   * Releases an ended task's record.
   * @throws {HostPlatformErrorThrown}
   */
  settle(request: TaskRequest): Promise<void>
  /**
   * Starts a persistent PTY shell on this node and returns the task id.
   * Requires the plugin-built owner.
   * @throws {HostPlatformErrorThrown}
   */
  shell(request: ShellRequest): Promise<SpawnReply>
  /**
   * Writes bytes to a shell task.
   * @throws {HostPlatformErrorThrown}
   */
  write(request: ShellWrite): Promise<void>
  /**
   * Resizes a shell task's PTY.
   * @throws {HostPlatformErrorThrown}
   */
  resize(request: ShellResize): Promise<void>
  /**
   * Reads a page of a task's captured output.
   * @throws {HostPlatformErrorThrown}
   */
  output(request: OutputRequest): Promise<OutputPageReply>
  /**
   * Consumes a task's piped stdout. Only a task started with
   * `stdout: "pipe"` has a readable stream.
   * @throws {HostPlatformErrorThrown}
   */
  readOutput(request: ReadOutputRequest, cancelled: () => void | Promise<void>): Promise<ReadOutputReply>
  /**
   * Answers the stderr tail a task kept with `stderr: { tail: { bytes } }`.
   * @throws {HostPlatformErrorThrown}
   */
  stderrTail(request: StderrTailRequest): Promise<StderrTailReply>
  /**
   * Writes the captured output to the task's log file and returns its path.
   * @throws {HostPlatformErrorThrown}
   */
  retainOutput(request: TaskRequest): Promise<OutputPathReply>
  /**
   * Reads the bounded live tail of a task.
   * @throws {HostPlatformErrorThrown}
   */
  tail(request: TaskRequest): Promise<OutputTail>
  /**
   * Resolves the persistent shell: bash, zsh, pwsh, or Windows PowerShell.
   * Other shells fall back per the platform rules.
   */
  persistentShell(): Promise<ShellStatus>
}

/** The request of an operation that takes none: the documented `{}`. */
export type Empty = {
}

export type ShellChoice = {
  executablePath: string
  name: string
}

export type ExecShellSettings = {
  revision: string
  executablePath?: string | null
  shells: ShellChoice[]
  configError?: string | null
}

export type ExecShellSettingsError =
  | { code: "invalid"; message: string }
  | { code: "conflict" }
  | { code: "unavailable" }
  | { code: "storage"; message: string }

/**
 * What `execShellSettingsHost.update` selects. An absent `executablePath`
 * restores automatic detection.
 */
export type UpdateExecShellSettings = {
  expectedRevision: string
  executablePath?: string | null
}

/**
 * The `execShellSettingsHost` face: `read` and `update` are its operations,
 * served under the name for any language and called directly by a Rust reader
 * through the binding that holds it. It owns the persisted shell preference
 * and no process.
 */
export interface ExecShellSettingsHost {
  /**
   * Reads the persisted preference and detected choices without changing
   * running shells.
   * @throws {ExecShellSettingsErrorThrown}
   */
  read(request: Empty, cancelled: () => void | Promise<void>): Promise<ExecShellSettings>
  /**
   * Atomically selects an available shell, or automatic detection when the
   * path is absent. New invocations read this preference; existing processes
   * keep their shell.
   * @throws {ExecShellSettingsErrorThrown}
   */
  update(request: UpdateExecShellSettings, cancelled: () => void | Promise<void>): Promise<ExecShellSettings>
}

export type ImageSourceType = "base64" | "url" | "file"

export type ImageSource = {
  fileId?: string | null
  type: ImageSourceType
  mediaType: string
  data?: string | null
  url?: string | null
}

export type ContentBlock = { type: "text"; text: string } | { type: "image"; source: ImageSource }

export type UserInput = {
  content: ContentBlock[]
}

/**
 * Runtime content a capability places in the model context. The renderer
 * puts `text` verbatim as one user message where the input is consumed.
 */
export type InputBlock = { type: "raw"; text: string; key?: string | null; retire?: boolean }

export type InputMode = "queue" | "steer" | "append"

export type IosPolicyName = "ios_nano_v1" | "ios_store_v1"

export type IosClientPolicy = {
  name: IosPolicyName
  issuer: string
  subject: string
}

export type IosExecutionPolicy = {
  owner: string
  clientPolicy: IosClientPolicy
}

/**
 * The handover one input is addressed to: only the continuation of that
 * handover consumes it, and InputQueue deletes it otherwise.
 */
export type InputHandover = {
  turn_id: string
  request_id: string
}

export type InputMessageData = {
  submission_id?: string | null
  user?: UserInput | null
  blocks?: InputBlock[]
  mode?: InputMode | null
  /** Verified by the sharing host before handing this input to the branch. */
  ios_execution_policy?: IosExecutionPolicy | null
  handover?: InputHandover | null
}

/**
 * A command to withdraw an input InputQueue still holds unapplied. It is
 * never a fact about the input by itself: only `input/deleted` is.
 */
export type InputWithdrawData = {
  input_id: string
  /** Text for clients to show with the deleted input; no decision reads it. */
  reason?: string | null
  /** Checked replacement content, adopted only if withdrawal is accepted. */
  steer?: InputMessageData | null
}

/** InputQueue's answer to one `input/withdraw`. */
export type Withdrawal =
  | /** The input was held: `input/deleted` at this sequence, never applied. */ { status: "deleted"; sequence: number | bigint }
  | /** Unknown, already applied or already deleted: nothing was written. */ { status: "notHeld" }

/**
 * One piece of work a submit check did not do, attributed to the check that
 * raised it (Hooks A.6.2). A caller shows it; the model never reads it.
 */
export type SubmitWarning = {
  /** The name the raising check was registered under. */
  check: string
  /** What it did not do, as one sentence. */
  message: string
}

/**
 * A committed withdrawal, and what a Steer candidate wrote beside it.
 *
 * The withdrawal's own fields stay at the top level, as [`Withdrawal`]
 * answers them, so a caller that reads `status` reads the same reply with or
 * without a candidate. Only a candidate that wrote a replacement adds
 * `replacement` and `warnings`; a plain withdrawal, and a candidate the
 * queue did not hold, write exactly what a plain withdrawal wrote before the
 * checks moved into the owner.
 */
export type WithdrawalOutcome = {
  replacement?: import('./plugin.js').BranchEvent | null
  /** What the submit checks raised for the replacement this call wrote. */
  warnings?: SubmitWarning[]
} & Withdrawal

/** What one `inputQueue.pending` call asks. */
export type PendingRequest = {
  inputId: string
  publishedCutoff?: number | bigint | null
}

/** Whether the queue still held the input at the cutoff. */
export type PendingReply = {
  pending: boolean
}

/**
 * Consumes `input/message` and decides by its mode when Loop may consume
 * it, writing `input/applied` with the mode then: steer and append inputs
 * at once; a queue input when no turn runs or is about to start,
 * otherwise after the turn ends, one per turn. A handover input is never
 * released: it waits for the turn it names and is deleted when that turn
 * ends, or on arrival when no such turn is open. Knows of turns only
 * through `turn/start`, `turn/end` and `stop/interrupt`; Loop decides how
 * to consume what is applied. Consumes `input/withdraw` in order and
 * writes `input/deleted` for an input it still holds unapplied.
 */
export interface InputQueue {
  /**
   * Withdraws a held input, optionally replacing it with a Steer candidate.
   * The candidate runs the Session's submit checks here, through
   * `submitChecksFace` by name: a part that reaches this operation directly
   * gets the same checks a submission does, so no caller can skip them.
   * @throws {AgentErrorThrown}
   */
  withdraw(command: InputWithdrawData): Promise<WithdrawalOutcome>
  /**
   * Whether `input_id` is still pending: held by this queue and neither
   * consumed nor deleted (session-access §2). An id this queue does not
   * hold is not pending. The answer is this queue's state at
   * `publishedCutoff`, or at the published head this call captures, after
   * dispatch has consumed through that head.
   * @throws {AgentErrorThrown}
   */
  pending(request: PendingRequest): Promise<PendingReply>
}

/** The operator-input entry that asks the submit checks (Hooks A.6.2). */
export type SubmitEntry =
  | /** Rpc `session.submit`. */ "submit"
  | /** Rpc `session.branch_create`, whose prompt becomes the branch's first input. */ "branch"
  | /** `session.input.withdraw` with `steer`. */ "steer"

/** The input an entry is about to write, as its checks see it (Hooks A.6.2). */
export type SubmitCheckRequest = {
  entry: SubmitEntry
  branchId: string
  /** The operator's own content; `session.branch_create` passes the prompt. */
  user?: UserInput | null
  mode: InputMode
}

/**
 * What the table decided for the input (Hooks A.6.2): every check that ran,
 * combined in name order. A block ends the table's work and carries neither
 * blocks nor warnings.
 */
export type SubmitDecision =
  | /** The input may be written. */ { kind: "proceed"; blocks: string[]; warnings: SubmitWarning[] }
  | /** The input must not be written; the message is the caller's error. */ { kind: "block"; message: string }

/**
 * The check-only face of [`SubmitChecks`], the name `submitChecksFace` a
 * branch resolves: it exposes `check` and no `register`, so reaching it by
 * name cannot add a check. The registry itself stays a Session part's own
 * table.
 */
export interface SubmitChecksFace {
  /**
   * Runs every registered check for `request` and answers its decision.
   *
   * The token the checks receive is cancelled when this future is dropped,
   * so a check ends with the call that asked for it. A caller that
   * disconnects cancels nothing (session-boundary A.1) and the check runs to
   * completion; an interruption of the entry's own call drops this call and
   * ends the check, and nothing is written (Hooks A.6.2).
   * @throws {AgentErrorThrown}
   */
  check(request: SubmitCheckRequest): Promise<SubmitDecision>
}

/**
 * One declared method as the reservation question reads it: the name, whether
 * it mutates and the notification names it may send. `interruption` and
 * `progress` belong to an actual registration, not to the question, so they do
 * not cross.
 */
export type ReservedMethod = {
  name: string
  mutating: boolean
  notifications?: string[]
}

/** A namespace and the declarations it would register. */
export type ReservedMethodsRequest = {
  namespace: string
  declarations?: ReservedMethod[]
}

/** What `reservedMethods` fails with: `{code, message}`. */
export type ReservedMethodsError = { code: "reserved"; message: string }

/**
 * The method names a host keeps from Session namespaces, such as its
 * protocol's built-ins and roots: a process value the Session's table
 * consults when a namespace is registered. A host that serves no protocol
 * names no such value, and its Session tables reserve nothing.
 */
export interface ReservedMethods {
  /**
   * Refuses a namespace and declarations the host keeps for itself.
   * @throws {ReservedMethodsErrorThrown}
   */
  check(request: ReservedMethodsRequest): Promise<void>
}

export type Decision =
  | { decision: "allow" }
  | { decision: "ask"; reason: string }
  | { decision: "deny"; reason: string }

export interface Permission {
  /**
   * Decides `call` now, as the `permission` face's `check` does: the
   * dispatched policy, the file facts and the command rules of the moment,
   * with no advisor (Hooks A.6.1 asks advisors for admission only).
   * @throws {HostErrorThrown}
   */
  check(call: ApprovalCallData, risk: string | null, cancelled: () => void | Promise<void>): Promise<Decision>
}

export type PromptScope =
  | { kind: "branch"; timeline: string }
  | { kind: "turn"; timeline: string; id: string }
  | { kind: "task"; timeline: string; id: string }

export type PromptSourceTarget = {
  source: string
  scope: PromptScope
}

export type ModelId = {
  providerId: string
  modelId: string
}

/** Declared limits of one model request on the selected provider. */
export type ModelInputLimits = {
  maxImages?: number | null
  maxRequestBytes?: number | null
}

/**
 * The adopted capabilities of a model: an exact value a Session carries and
 * ContextCompaction reads. Both limits are required and positive; absence is
 * a property of the catalog, which carries [`CatalogCapabilities`] and
 * converts through [`CatalogCapabilities::declared`].
 */
export type ModelCapabilities = {
  inputLimits?: ModelInputLimits | null
  modalities: string[]
  toolCalling: boolean
  streaming: boolean
  structuredOutput: boolean
  vision: boolean
  audio: boolean
  reasoning: boolean
  contextWindow: number | bigint
  maxOutputTokens: number | bigint
  providerState?: import('./plugin.js').BridgeJsonObject | null
}

export type ReasoningBudget = {
  min?: number | null
  max?: number | null
  default?: number | null
  unit?: string | null
}

export type ReasoningOff =
  | { kind: "thinking_type"; value: string }
  | { kind: "thinking_budget"; value: number | bigint }
  | { kind: "enable_thinking"; value: boolean }
  | { kind: "chat_template_kwargs"; keys: string[] }

export type ModelReasoning = {
  supported: boolean
  defaultEnabled?: boolean | null
  mode?: string | null
  effort?: string | null
  effortOptions?: string[] | null
  level?: string | null
  levelOptions?: string[] | null
  verbosity?: string | null
  verbosityOptions?: string[] | null
  interleaved?: boolean | null
  summaries?: boolean | null
  visibility?: string | null
  continuation?: string[] | null
  budget?: ReasoningBudget | null
  notes?: string[] | null
  off?: ReasoningOff | null
}

export type ModelServiceTier = {
  supported: boolean
  default?: string | null
  options?: string[]
}

export type ModelCapabilitySnapshot = {
  target: ModelId
  capabilities: ModelCapabilities
  reasoning?: ModelReasoning | null
  serviceTier?: ModelServiceTier | null
}

/** The active turn's adopted operator input in the projected model request. */
export type TurnInput = "background" | { operator: number | bigint }

export type ModelProtocol =
  | "openai-chat"
  | "openai-compatible"
  | "openai-responses"
  | "xai"
  | "xai-responses"
  | "anthropic"
  | "gemini"
  | "bedrock"

export type StartupAuth = "anonymous" | "apiKey" | "bearer"

/**
 * Non-secret connection declaration. Credentials are rebound in Provider
 * memory; this identity remains valid across Session unload and restore.
 */
export type StartupConnectionSource = {
  id: string
  apiFormat: ModelProtocol
  baseUrl: string
  auth: StartupAuth
  headerNames: string[]
}

/**
 * Adopted startup policy, copied with the model at a branch cut and into
 * newly created native members and summary requests. Contains no secrets.
 */
export type ModelStartup = {
  connection?: StartupConnectionSource | null
  autoCompactWindow?: number | bigint | null
  /**
   * The startup window was adopted from an explicit `--autocompact auto`:
   * it holds no value, yet it is a deliberate choice a persisted
   * compaction setting may not override (#2235 PR 1b). False for explicit
   * token and percentage values, which `auto_compact_window` already
   * carries, so their serialization stays unchanged.
   */
  autoCompactWindowExplicit?: boolean
}

export type RequestMetadata = {
  /** Operator message position for this turn, or background when it has no operator input. */
  turnInput?: TurnInput | null
  sessionId?: string | null
  runId?: string | null
  traceId?: string | null
  turnId?: string | null
  startup?: ModelStartup | null
  /** Shared-host ticket constraints for the inputs carried by this request. */
  iosExecutionPolicies?: IosExecutionPolicy[]
  /**
   * The Agent profile whose prompt the branch runs: the profile it last
   * adopted. An adoption from a profile records it; a model selection and a
   * preference update carry it into the new configuration, and only
   * another adoption replaces it.
   */
  agentId?: string | null
} & import('./plugin.js').BridgeJsonObject

/**
 * The model-owned part of configuration. Tool declarations and system content
 * are adopted by their own capabilities, not supplied by a provider.
 */
export type ModelSelection = {
  providerId: string
  modelId: string
  capabilitySnapshot?: ModelCapabilitySnapshot | null
  config?: import('./plugin.js').ModelConfig | null
  metadata?: RequestMetadata | null
}

export type ConfigureUpdate = {
  sources: PromptSourceTarget[]
  model?: ModelSelection | null
}

/**
 * What a branch adopts when it opens: the Session's prompt sources, and the
 * model a new Session adopts. Read when the branch opens, so it holds the
 * sources registered then.
 */
export interface InitialPromptConfiguration {
  get(): Promise<ConfigureUpdate | null>
}

export type PromptDelivery =
  | /** Part of the system prompt. */ "system"
  | /** A rule delivered as a `dim-rule` input. */ "context"
  | /** State delivered as a `dim-state` input. */ "state"

export type PromptEntry = {
  source: string
  version: string
  body: string
  scope: PromptScope
  delivery: PromptDelivery
  order: number
}

/** One source an adoption delivers, and the entry it delivers or retires. */
export type PromptSourceAdoption = {
  target: PromptSourceTarget
  entry?: PromptEntry | null
}

/**
 * One adoption a caller asks a line's Prompt for: the model it adopts and the
 * sources it delivers, by target.
 */
export type PromptAdoption = {
  model?: ModelSelection | null
  sources?: PromptSourceAdoption[]
}

export type ConfigureOutcome = "unchanged" | "adopted" | "superseded"

export interface Prompt {
  /**
   * Adopts `adoption` on this line: the same operation the `configure`
   * control performs, as data, for a caller that reaches the line by id.
   * @throws {AgentErrorThrown}
   */
  adoptSources(adoption: PromptAdoption): Promise<ConfigureOutcome>
}

/**
 * The operator's reply-language choices, by their stable wire codes. The
 * names are the ones the operator selects, named in English for the prompt
 * text ([PromptSources §3]).
 *
 * [PromptSources §3]: ../../../docs/design/plugins/PromptSources.md
 */
export type ReplyLanguage = "en" | "zh-CN" | "zh-Hant" | "ja" | "ko" | "id" | "de" | "fr" | "es" | "pt-BR" | "pt-PT"

/**
 * The `get` reply: the Session's reply language when the operator selected
 * one, `null` otherwise.
 */
export type SessionLanguageReply = {
  language?: ReplyLanguage | null
}

/**
 * The Session's reply language, when the operator selected one: the live
 * value the `dim/language` source reads and the App Server's
 * `session.language.*` methods change. It starts from `SessionConfig.language`
 * when the Session is created or restored.
 */
export interface SessionLanguage {
  /**
   * The reply language the operator selected, as data. The App Server's
   * `session.language.get` answers the same value; its update also writes
   * the Session record and has Prompt adopt the source, so changing the
   * value is not this face's operation.
   */
  get(): Promise<SessionLanguageReply>
}

/** Identifies the call an event belongs to. */
export type CallContext = {
  turnId: string
  requestId: string
  callId: string
}

/** One command a caller runs on a line, through that line's shell. */
export type ShellCommandRequest = {
  command: string
  context: CallContext
  timeoutMs: number | bigint
  runInBackground: boolean
}

/** Why a shell command did not run: the session it belonged to is gone. */
export type ShellCommandError = {
  reason: string
}

export interface ShellSession {
  /**
   * Runs one command for a caller that reaches this line by id: the same
   * queue and timeout as [`Self::run`], cancelled when the caller drops the
   * call rather than by a token.
   * @throws {ShellCommandErrorThrown}
   */
  runCommand(request: ShellCommandRequest): Promise<import('./plugin.js').ToolResult>
}

/** The `get` reply: the factory instructions text, when the assembly set one. */
export type SkillsConfigReply = {
  instructions?: string | null
}

/**
 * Skills' factory configuration: the text that replaces [`INSTRUCTIONS`]
 * ([model-prompts §9.2](../../../../docs/design/model-prompts.md#92-every-capability-that-writes-model-facing-text)).
 */
export interface SkillsConfig {
  /**
   * The instructions text the assembly configured, as data; `null` means
   * the built-in [`INSTRUCTIONS`].
   */
  get(): Promise<SkillsConfigReply>
}

export type TimelineInfo = {
  id: string
  parent?: string | null
  branch_point?: number | bigint | null
  create_anchor?: number | bigint | null
  source?: BranchSource | null
}

/** Whether a line takes input, is finishing a committed end, or has ended. */
export type BranchDirectoryState =
  | /** The line takes input, and its head is live. */ "open"
  | /** The line's own `branch/end` is committed and its ended row is not: input is refused, and its head is still live. */ "ending"
  | /** The line has ended: its head and its end event are fixed. */ "ended"

/** One line's directory record: its identity, its state, its head and its end. */
export type BranchDirectoryEntry = {
  info: TimelineInfo
  /** The published head while open or ending, the fixed head once ended. */
  head: number | bigint
  state: BranchDirectoryState
  /**
   * The sequence of the line's own `branch/end`: committed while ending,
   * recorded once ended.
   */
  endEvent?: number | bigint | null
}

/**
 * One Session's branch directory: its default line and every line it holds,
 * read under one tree lock so the advertised default is never an identity or
 * lifecycle state from before a competing move or end (design §14).
 */
export type BranchDirectory = {
  default: string
  lines: BranchDirectoryEntry[]
}

/** Which branches a query covers. */
export type TimelineQueryScope =
  | /** The queried branch alone. */ "branch"
  | /** The branch chain: each ancestor up to its cut, root first, then the queried branch. */ "chain"

export type QueryOperand =
  | { kind: "field"; path: string }
  | { kind: "outer"; path: string }
  | { kind: "root"; path: string }
  | { kind: "concat"; parts: QueryOperand[] }
  | { kind: "element"; path: string }
  | { kind: "value"; value: import('./plugin.js').BridgeJsonValue }

export type QueryComparison = "eq" | "ne" | "lt" | "le" | "gt" | "ge"

export type QueryFilter =
  | { op: "compare"; left: QueryOperand; comparison: QueryComparison; right: QueryOperand }
  | { op: "in"; value: QueryOperand; values: import('./plugin.js').BridgeJsonValue[] }
  | { op: "present"; value: QueryOperand }
  | { op: "prefix"; value: QueryOperand; prefix: string }
  | { op: "contains"; value: QueryOperand; text: string }
  | /** A superset of rows whose partition's concatenated property contains every term after Unicode lowercasing. Missing partition keys never join different events. Consumers must verify their own text; this condition cannot be negated. */ { op: "text_candidate"; field: string; partition_by: string[]; terms: string[] }
  | { op: "and"; conditions: QueryFilter[] }
  | { op: "or"; conditions: QueryFilter[] }
  | { op: "not"; condition: QueryFilter }
  | { op: "exists"; condition: QueryFilter }
  | { op: "any"; field: string; condition: QueryFilter }

export type QuerySelect =
  | { kind: "fields"; fields: string[] }
  | { kind: "events" }
  | { kind: "count" }
  | { kind: "characters"; field: string }
  | { kind: "exists" }

export type QueryPick = "first" | "last"

export type QueryOrderKey = { kind: "position" } | { kind: "field"; path: string } | { kind: "count" }

/** Direction of one result ordering key. */
export type TimelineQueryDirection =
  | /** Increasing key values; position order runs from root to branch. */ "ascending"
  | /** Decreasing key values. */ "descending"

export type QueryOrder = {
  key: QueryOrderKey
  direction: TimelineQueryDirection
}

export type QuerySpec = {
  filter?: QueryFilter | null
  select: QuerySelect
  group_by?: string[]
  pick?: QueryPick | null
  order_by?: QueryOrder[]
}

/** Missing properties and array projections retain their shape independently of JSON null. */
export type QueryValue =
  | { kind: "missing" }
  | { kind: "value"; value: import('./plugin.js').BridgeJsonValue }
  | { kind: "elements"; values: QueryValue[] }

/** Continuation data bound to the query and logical scope, without server-side state. */
export type QueryCursor = {
  binding: string
  keys: QueryValue[]
}

export type QueryPage = {
  limit: number | bigint
  after?: QueryCursor | null
}

/** A property read at a fixed branch boundary (ADR 022). */
export type TimelineQuery = {
  scope: TimelineQueryScope
  from?: { branch_id: string; sequence: number | bigint } | null
  through?: number | bigint | null
  include_publishing?: boolean
  query: QuerySpec
  page?: QueryPage | null
}

export type QueryRow = {
  group: QueryValue[]
  values: QueryValue[]
}

export type QueryEvent = {
  group: QueryValue[]
  position: { branch_id: string; sequence: number | bigint }
  event: import('./plugin.js').BranchEvent
}

export type QueryOutput =
  | { kind: "rows"; rows: QueryRow[] }
  | { kind: "events"; events: QueryEvent[] }
  | { kind: "count"; count: number | bigint }
  | { kind: "exists"; exists: boolean }

export type TimelineQueryReply = {
  through: number | bigint
  result: QueryOutput
  next?: QueryCursor | null
}

export type BranchOptions = {
  prompt: string
  source: BranchSource
}

/**
 * An open by the `branch` tool: the notice the new line gives its opener when
 * a turn ends quietly, and the Session's cap on open tool lines.
 */
export type ToolOpening = {
  /** Whether the opener gets the quiet-turn notice. */
  idleNotice: boolean
  /** The most tool lines the Session may hold open at this open. */
  maxOpenLines: number | bigint
}

/**
 * One open of a line: the parent it is cut from, the cut, the line's own
 * options, and, for an open the `branch` tool makes, the tool's policy.
 */
export type CreateLine = {
  parent: string
  at: number | bigint
  options: BranchOptions
  /**
   * Present when the `branch` tool opens the line: its eligibility and the
   * Session's cap are charged in the lock that reserves the line (design
   * §4, §6.1).
   */
  open?: ToolOpening | null
}

export type BranchEndData = {
  source: BranchSource
  ancestor?: string | null
  /**
   * The message the parent receives, present only on a tool end, because
   * only a tool end owes one and restore delivers a missing one from it
   * ([timeline branches §10](../../../docs/design/timeline-branches.md#10-ending-a-line)).
   */
  final?: string | null
}

/**
 * One line's directory record with the details of its creation and its end:
 * what its parent recorded when it opened the line, and the `branch/end` the
 * line committed.
 */
export type DirectoryDisplay = {
  entry: BranchDirectoryEntry
  /** The first line of the creation prompt its parent recorded. */
  purpose?: string | null
  end?: BranchEndData | null
}

export type SchemaType = "object" | "array" | "string" | "number" | "integer" | "boolean" | "null"

/**
 * A tool input schema.
 *
 * Deserialization accepts the JSON Schema forms an MCP server may send and
 * stores the canonical shape the v22 format defines: a `type` array of one
 * name becomes that name, two or more names become `anyOf` branches (under
 * `allOf` when the node already has an `anyOf`), and a boolean subschema
 * becomes `{}` or `{"not": {}}`. Keywords the struct does not type, such as
 * `anyOf` branches or `$defs`, stay verbatim in `extensions` and are never
 * walked. A rejected node's error names its path under `inputSchema`.
 */
export type JsonSchema = {
  type?: SchemaType | null
  properties?: Record<string, JsonSchema> | null
  items?: JsonSchema | null
  required?: string[] | null
  enum?: import('./plugin.js').BridgeJsonValue[] | null
  description?: string | null
} & import('./plugin.js').BridgeJsonObject

export type ToolSource = "static" | "builtin" | "extension" | "dynamic"

export type ToolMetadata = {
  version?: string | null
  author?: string | null
  docsUrl?: string | null
  sourcePluginId?: string | null
  mcpServerId?: string | null
  mcpOriginalToolName?: string | null
} & import('./plugin.js').BridgeJsonObject

export type ToolFilePathSelector = "path" | "affectedPaths"

export type ToolPreExecutePaths = {
  selector: ToolFilePathSelector
}

export type ToolFileChangeDeclaration = {
  preExecutePaths?: ToolPreExecutePaths | null
  postExecutePaths?: ToolFilePathSelector | null
}

export type ToolDefinition = {
  name: string
  description: string
  inputSchema: JsonSchema
  source: ToolSource
  risk?: string | null
  metadata?: ToolMetadata | null
  fileChanges?: ToolFileChangeDeclaration | null
}

export type ToolSourceVersion = {
  key: string
  version: string
}

export type ModelConfiguration = {
  providerId: string
  modelId: string
  capabilitySnapshot?: ModelCapabilitySnapshot | null
  tools?: ToolDefinition[] | null
  toolSources?: ToolSourceVersion[]
  config?: import('./plugin.js').ModelConfig | null
  metadata?: RequestMetadata | null
}

/** The configuration a line adopted, and the cutoff it was read at. */
export type AdoptedConfiguration = {
  configuration?: ModelConfiguration | null
  through: number | bigint
}

export interface TimelineTree {
  /**
   * The Session's branch directory: the line the conversation is on, and
   * every line the tree holds, open, ending and ended. Both come from one
   * acquisition, so a move or an end that commits while this read holds the
   * lock is either wholly in the answer or wholly out of it (design §14).
   */
  directory(): Promise<BranchDirectory>
  /**
   * One line's directory record. An ended line keeps its record at its
   * fixed head; a line still reserved for its build is not one of the
   * Session's lines yet, so it answers [`AgentError::UnknownBranch`] here and
   * only to its own part through [`TimelineTree::own_record`].
   * @throws {AgentErrorThrown}
   */
  line(id: string): Promise<BranchDirectoryEntry>
  /**
   * Ends the line `id` with `source`; only the target is checked. A tool
   * end's `final_message` rides on the line's `branch/end`, and the parent
   * receives it once the end is admitted (design §10).
   * @throws {AgentErrorThrown}
   */
  end(id: string, source: BranchSource, finalMessage?: string | null): Promise<void>
  /**
   * Moves the default branch to `id` and answers it. The target must be an
   * open conversation line that is not already the default branch, and
   * neither it nor any ancestor of it may be ending or ended. The move
   * writes `branch/default` on the root and one status note to each
   * participant that is not the root (design §4, §10, §14).
   * @throws {AgentErrorThrown}
   */
  setDefault(id: string, source: BranchSource): Promise<string>
  /**
   * One bounded read of a line's history: its own committed facts, or the
   * fields an own-line or chain query selects, at a cutoff that cannot move
   * under the caller. An open line reads what it published; an ended line
   * reads its fixed head, with the same shape and the same visibility. An
   * event read ends on an atomic batch boundary, so the next one can start
   * there.
   * @throws {AgentErrorThrown}
   */
  read(line: string, query: TimelineQuery): Promise<TimelineQueryReply>
  /**
   * Ends a raw-event page on an atomic batch boundary without reading its
   * payloads: the sequence a read of `after..` stops at.
   * @throws {AgentErrorThrown}
   */
  pageEnd(id: string, after: number | bigint, limit: number | bigint, through: number | bigint): Promise<number | bigint>
  /**
   * Checks that `sequence` ends an atomic batch of line `id`, forwarding to
   * its Timeline while open and reading the store once it ends, so a cut
   * there can start a read (ADR 020 D4).
   * @throws {AgentErrorThrown}
   */
  batchEnd(id: string, sequence: number | bigint): Promise<void>
  /**
   * Creates a child of `line.parent` cut at `line.at` and answers its id.
   * `cancelled` is the caller's cancellation as an explicit argument, the
   * form every cross-language contract uses for it (C4's `cancelled`): the
   * creation's admission is cancelled once the future it returns completes,
   * or fails because the caller is gone. Dropping the call cancels it too.
   * TimelineTree records the outcome. Cancellation is observed through that
   * future, so it ends only a creation still open when the future completes:
   * a child already built returns its id, however early the caller's
   * cancellation completed on its own side.
   * @throws {AgentErrorThrown}
   */
  create(line: CreateLine, cancelled: () => void | Promise<void>): Promise<string>
  /**
   * Reads one line's directory record with the creation purpose its parent
   * recorded and the end fact the line committed.
   * @throws {AgentErrorThrown}
   */
  display(id: string): Promise<DirectoryDisplay>
  /**
   * Whether `id`'s own `branch/end` is committed: the line is ending or
   * ended, so its facts answer at the cutoff that fact left even while its
   * scope is closing. An active line answers `false`; an unknown line is an
   * error.
   * @throws {AgentErrorThrown}
   */
  endCommitted(id: string): Promise<boolean>
  /**
   * The configuration `id` adopted at `through`, or at its head when
   * omitted, with that cutoff. An ended line reads at its fixed head and is
   * not reopened.
   * @throws {AgentErrorThrown}
   */
  adoptedConfiguration(id: string, through?: number | bigint | null): Promise<AdoptedConfiguration>
}

export type LineRole =
  | /** The root: the line with no parent. Its wire value stays `main`, the root's id on the wire and in storage. */ "main"
  | "tool"
  | "host"
  | /** A line a client opened through `session.branch_create`: the user is its opener, so it is a conversation line the user ends (design §4). */ "user"

/**
 * What one line's own part publishes about itself: the role and parent its
 * directory record gives it, whether its own end is committed, and where its
 * latest read of each line stopped (design §5, §6).
 */
export type BranchLineView = {
  role: LineRole
  parent?: string | null
  /** The line committed its own `branch/end`: it takes no further writes. */
  ending: boolean
  /** The `nextCursor` of the line's latest successful read of each line. */
  cursors: Record<string, number | bigint>
}

export interface BranchLine {
  /**
   * This line's view of itself, as one value. The cursors are rebuilt from
   * the line's own facts the first time they are asked for in a generation,
   * so a reloaded part continues each read where the line stopped.
   * @throws {AgentErrorThrown}
   */
  view(): Promise<BranchLineView>
}

/**
 * One installed runtime in the `list` reply. The two directories are UTF-8
 * paths, as every path that crosses is
 * ([service faces §1](../../../docs/design/service-faces.md#1-规则)).
 */
export type ToolchainView = {
  bin: string
  root: string
}

/**
 * The `list` reply of `toolchainSourceHost`: the installed runtimes, in the
 * fixed order node, python, then uv. An entry whose directory is not a UTF-8
 * path cannot cross: it is left out, so the others still reach a child.
 */
export type ToolchainSourceReply = {
  toolchains: ToolchainView[]
}

/** What `toolchainSourceHost` fails with: `{code, message}`. */
export type ToolchainSourceError = { code: "failed"; message: string }

/**
 * The `toolchainSourceHost` face: `list` is the one operation, served under
 * the name for any language and called directly by a Rust reader through the
 * binding that holds it.
 */
export interface ToolchainSourceHost {
  /**
   * The installed runtimes, in order.
   * @throws {ToolchainSourceErrorThrown}
   */
  list(request: Empty): Promise<ToolchainSourceReply>
}

/**
 * What one `wait` call asks: the task it waits for, and the longest it may
 * wait.
 */
export type WaitRequest2 = {
  taskId?: string | null
  timeoutMs: number | bigint
}

export type WaitResult =
  | { reason: "notification"; taskIds: string[]; waitedMs: number | bigint }
  | { reason: "user_steer"; waitedMs: number | bigint }
  | /** The model already read this task's wake notice in this turn, so the call returned at once instead of waiting for a second notice. */ { reason: "already_notified"; taskIds: string[]; waitedMs: number | bigint }
  | { reason: "timeout"; waitedMs: number | bigint }
  | { reason: "interrupted"; waitedMs: number | bigint }

export interface Wait {
  /**
   * Waits for the next matching arrival, the timeout or the caller's
   * cancellation, as the `wait` tool's call does.
   *
   * The caller cancels the call with `cancelled`; the wait then ends as
   * [`WaitResult::Interrupted`] and that answer stands. A caller that
   * drops the native Rust future releases the single-wait slot. A bridge
   * caller must signal `cancelled` before abandoning its reply. An ended
   * service generation refuses new calls and ends active calls with
   * [`WaitCallError::Reloading`].
   * [`Self::wait`] for a caller that reaches this line by id: the same wait,
   * cancelled when the caller drops the call rather than by a callback.
   * @throws {WaitCallErrorThrown}
   */
  waitFor(request: WaitRequest2): Promise<WaitResult>
  /** @throws {WaitCallErrorThrown} */
  wait(taskId: string | null, timeoutMs: number | bigint, cancelled: () => void | Promise<void>): Promise<WaitResult>
}

export type TaskError =
  | /** Required task facts could not be read. */ { read: [] }
  | /** No matching task or live output on this branch. */ "unknown"
  | /** This instance was unloaded. */ "closed"
  | /** The stop is pending: the owner has not confirmed the task's release, so the task is still running; a later stop reads its result. */ "running"

/**
 * One page of a task's registered output file, as
 * `session.exec.output.page` answers it.
 */
export type OutputPage = {
  /** The page's text, sanitized like the tail preview. */
  text: string
  /**
   * The file bytes this page consumed; a client's next cursor is always
   * `cursor + bytes`. `text` can be shorter because sanitization drops
   * control characters.
   */
  bytes: number | bigint
  /** The total bytes in the source capture or file. */
  totalBytes: number | bigint
  /**
   * Present when the read found at least `limit` bytes, so the client may
   * continue immediately; always `cursor + bytes`. Absent on a shorter or
   * empty page, which does not mean the file ended: the client advances by
   * `bytes` and asks again.
   */
  nextCursor?: number | bigint | null
  /** Whether the output file reached `OUTPUT_FILE_BYTE_LIMIT`. */
  truncated: boolean
}

/** Why one paged read of a task's output answered nothing. */
export type OutputPageError =
  | /** Required task facts could not be read. */ { read: [] }
  | /** No matching task on this branch. */ "unknown"
  | /** The registered output file is gone or unreadable: it was cleaned, or the task's Session was deleted. */ "unavailable"
  | /** This instance was unloaded. */ "closed"
  | /** The page budget was zero. */ "invalidLimit"

export type ExecStatus = "completed" | "failed" | "cancelled"

export type ExecEndedData = {
  task_id: string
  status: ExecStatus
  result: import('./plugin.js').ToolResult
}

/** Why waiting for a task's end answered nothing. */
export type WaitError =
  | /** Required task facts could not be read. */ { read: [] }
  | /** No matching task on this branch. */ "unknown"
  | /** This instance was unloaded, or the task's record was released. */ "closed"
  | /** The wait's own timeout elapsed first. */ "timeout"

export interface BackgroundExec {
  /**
   * Reads the live capture without reconstructing a resource from history:
   * what `backgroundExec.output` answers.
   * @throws {TaskErrorThrown}
   */
  output(taskId: string): Promise<string>
  /**
   * Reads one page of the task's registered output file, by byte offset:
   * what `backgroundExec.outputPage` answers. `limit` rejects 0 and clamps
   * to [`OUTPUT_PAGE_BYTES_MAX`]; a dropped call drops the read.
   * @throws {OutputPageErrorThrown}
   */
  outputPage(taskId: string, cursor: number | bigint, limit: number | bigint): Promise<OutputPage>
  /**
   * Waits until the task ends, or `timeout_ms` elapses: what
   * `backgroundExec.wait` answers. An ended task answers its record at
   * once; a dropped call releases the wait.
   * @throws {WaitErrorThrown}
   */
  wait(taskId: string, timeoutMs: number | bigint): Promise<ExecEndedData>
  /**
   * Stops a task and answers the owner's terminal: a native command or a
   * background job ends `cancelled` and does not wake, while a shell command
   * is interrupted and ends with the interrupted line's own status, so it
   * wakes. Returns once its `exec/ended` is dispatched; a task that already
   * ended keeps its result and its wake. When the owner has not confirmed the
   * release, answers `running`: the task keeps its record and hold, and its
   * terminal follows.
   * @throws {TaskErrorThrown}
   */
  stop(taskId: string): Promise<ExecEndedData>
}

export interface Questions {
  /** Counts answerable `ask_user` calls across the Session, with the oldest registration time. */
  pendingSummary(): Promise<PendingRequestSummary>
  /** Counts published waiters by branch, omitting branches without a pending call. */
  pendingByBranch(): Promise<Record<string, PendingRequestSummary>>
}

/**
 * Lifecycle of one branch: provided by its scope, advanced only by the
 * branch's [`crate::TimelineContext`]. Capabilities that spawn background
 * work in `apply` wait for [`Self::activated`] before doing it.
 */
export interface BranchLifecycle {
  /** The committed `branch/end` sequence, `None` before it. */
  endedCommitted(): Promise<number | bigint | null>
  /** Whether `branch/end` committed. */
  isEnded(): Promise<boolean>
  /**
   * Waits until the branch leaves `Loading`: true when it became Active,
   * false when it closes without ever starting.
   */
  activated(): Promise<boolean>
  /**
   * Waits until the branch starts closing; background work ends then,
   * without waiting for its capability to unload.
   */
  closing(): Promise<void>
}

/**
 * Why the tree refused an operation on a line, named the way the protocol
 * names it: the codes `session.branch_set_default` answers as its `appError`
 * and the codes the branch tool answers as its own result
 * ([timeline branches §11](../../../docs/design/timeline-branches.md#11-the-branch-tool),
 * [§14](../../../docs/design/timeline-branches.md#14-clients)).
 */
export type BranchRefusal =
  | /** The target is already the Session's default branch. */ "already_default"
  | /** The target cannot be the default branch: a plugin line, or a line a client opened before `FORMAT` 53. */ "not_selectable"
  | /** The target or an ancestor of it is ending or ended, so an end already on its way to it wins. */ "protected"
  | /** The target cannot end: the current default branch, or an ancestor of the default branch. The root's own refusal is the operation's input error, which its callers already answer. */ "cannot_end"
  | /** The caller may not open a line: only the root, and the current default branch, open one. */ "not_opener"
  | /** The Session holds its limit of open tool lines, counting the admitted reservations. */ "limit_reached"

/** A failure reported to a Session. Framework failures carry their diagnostic text. */
export type SessionFault =
  | { invalidInput: string }
  | /** A submit check refused the input. */ { inputBlocked: string }
  | { closed: string }
  | { unknownBranch: string }
  | { branchEnded: string }
  | { branchRefused: { refusal: BranchRefusal; message: string } }
  | { storage: string }
  | { publicationUnknown: string }
  | { build: string }
  | { cancelled: string }
  | { reloading: string }
  | { ambiguousSubmission: string }
  | { partialSubmission: string }
  | { fault: { component: string; message: string } }
  | { framework: string }
  | { multiple: SessionFault[] }

export type FaultQuery = {
}

/**
 * Lifecycle of one Session, provided by its scope. Session capabilities that
 * spawn background work in `apply`, such as replacing Session-owned instances
 * or contacting external services, wait for [`Self::activated`] and end that
 * work when [`Self::closing`] returns. A Session whose assembly fails never
 * activates, and readiness of its assembly never depends on that work.
 *
 * Its Agent publishes it (`Active`) and the runtime records `Closed` after
 * close or failed assembly. Closing follows the Session's close admission:
 * the phase is `Closing` from the moment its closing token is cancelled, by
 * `Session::close`, by `Agent::close` or during assembly, so no observer sees
 * a closing Session as active.
 *
 * Owners of accepted detached work take a [`SessionHold`] with
 * [`Self::take_hold`], which keeps an idle release from ending that work;
 * parts in other languages use [`Self::hold`].
 */
export interface SessionLifecycle {
  /**
   * Whether this Session is leaving by idle instance release rather than by
   * a business close. A part reads it instead of a flag on the identity.
   */
  unloading(): Promise<boolean>
  reportFault(error: SessionFault): Promise<void>
  failure(request: FaultQuery): Promise<SessionFault | null>
  /**
   * Waits until the Session is published or starts closing: true only when
   * it was published and is not closing.
   */
  activated(): Promise<boolean>
  /**
   * Waits until the Session starts closing; background work ends then,
   * without waiting for its capability to unload.
   */
  closing(): Promise<void>
  /**
   * An activity hold for parts in other languages, as [`Self::take_hold`]
   * takes one: the id of a hold the calling row owns. It lasts until
   * [`Self::release`] releases it or the calling row unloads, which
   * releases every hold the row still has. No hold (`None`, `null` in
   * TypeScript) once the Session is closing or its idle release is
   * decided.
   */
  hold(): Promise<number | bigint | null>
  /**
   * Observes the current failure and subsequent reports until release or caller unload.
   * @throws {ErrorThrown}
   */
  observeFault(listener: (arg0: SessionFault | null) => void | Promise<void>): Promise<number | bigint>
  /**
   * Releases a hold or fault observation. The caller's unload also releases it.
   * @throws {AgentErrorThrown}
   */
  release(id: number | bigint): Promise<boolean>
}

/** Delivers one branch's committed events on that branch's private channel. */
export interface Dispatcher {
  /**
   * Registers an ordered consumer that rebuilds: the subscribe and rebuild
   * steps of the capability reload protocol as one registration (plugin
   * contract §5.2). It subscribes like [`Self::subscribe`] and holds the
   * facts that match the keys, calls `rebuild` once, which reads the facts
   * the part folds through this branch's `timeline` and returns the cutoff
   * that read took, then delivers the held facts and every later matching
   * fact above that cutoff, in sequence order and none twice. Live facts
   * wait until `rebuild` returns, so work it leaves to do, such as terminals
   * for open operations, is done before them. A `rebuild` failure is
   * returned and lets no live fact through; live failures and the lifetime
   * are [`Self::subscribe`]'s.
   * @throws {AgentErrorThrown}
   */
  consume(name: string, keys: string[], rebuild: () => number | bigint | Promise<number | bigint>, handler: (arg0: import('./plugin.js').BranchEvent) => void | Promise<void>): Promise<void>
  /**
   * [`Self::subscribe`] in data form, for parts in other languages: the
   * calling row's `ctx`, owned keys, and a handler taking the committed
   * event by value whose failure is the subscriber's handler failure.
   * @throws {AgentErrorThrown}
   */
  listen(name: string, keys: string[], handler: (arg0: import('./plugin.js').BranchEvent) => void | Promise<void>): Promise<void>
  /**
   * Last sequence assigned on this branch, published or not: the end a
   * rebuild's read reaches, and the position live delivery continues from.
   */
  committed(): Promise<number | bigint>
  notify(): Promise<void>
  sequence(): Promise<number | bigint>
  changed(): Promise<void>
}

export interface Timeline {
  branchId(): Promise<string>
  ancestors(): Promise<[string, number | bigint][]>
  /**
   * Appends one event; it is published once its batch commits. Parts in
   * other languages write through it like native capabilities (ADR 001).
   * @throws {AgentErrorThrown}
   */
  append(original: { type: string; name: string; data: unknown; tags?: string[]; context_render?: boolean; context_state?: boolean }): Promise<import('./plugin.js').BranchEvent>
  /**
   * Published sequence: what is durable and visible to the Dispatcher
   * and to readers outside the branch.
   */
  sequence(): Promise<number | bigint>
  /**
   * Last sequence assigned on this bus, published or not. An event is a
   * fact once it has its sequence; the reads below cover it.
   */
  committed(): Promise<number | bigint>
  /** Pending events participate in idle/close accounting before publication. */
  hasPending(): Promise<boolean>
  /**
   * Computes properties over one fixed branch or ancestry scope.
   * The optional start must name a position inside that scope.
   * @throws {AgentErrorThrown}
   */
  query(query: TimelineQuery): Promise<TimelineQueryReply>
}

/** The scope a part is registered for. */
export type PartScope = "session" | "branch"

/**
 * The parts plugins register for Sessions and branches. One registry serves
 * every Agent built from an [`AgentBuilder`](crate::AgentBuilder); the host
 * hands it to its process plugins ([`AgentBuilder::parts`](crate::AgentBuilder::parts)).
 * Plugins of other languages reach it by the process name `partRegistry`.
 */
export interface PartRegistry {
  /**
   * Registers a plugin definition for `scope`: every open instance of the
   * scope mounts one copy of it, and so does every later one, each in the
   * runtime that defined it with its `inject` resolved in that instance.
   * `name` is the part's name, as for a generator.
   *
   * The definition belongs to the row that handed it over. When that row
   * unloads, rutis ends every copy first; the registration then goes.
   */
  registerDefinition(scope: PartScope, name: string, definition: import('@arcships/rutis').Plugin | ((ctx: any, config: any) => unknown) | { apply(ctx: any, config: any): unknown }): Promise<void>
}

export type AgentConfig = {
  name: string
  systemPrompt: string
  model: ModelId
}

/**
 * One Session as its own scope describes it: its identity, whether it was
 * restored, the configuration it was created with, and the Agent that owns it.
 */
export type SessionDescription = {
  sessionId: string
  /** True when this Session was loaded from storage rather than newly created. */
  restored: boolean
  config: import('./plugin.js').SessionConfig
  agent: AgentConfig
}

/** Why a routed call did not reach a reply. */
export type RouteError =
  | /** The Session is not there, has no owner, or is closed and cannot load again. Only a process caller receives it; Agents loads and holds a Session that is merely not loaded (ADR 027 D5), so this is final. */ { noSession: string }
  | /** The Session instance is closing, and so is a call to one of its lines. A Session-scoped caller ends its work, and a process caller reads the same answer as `session_closing` and ends the work it was doing. */ { sessionClosing: string }
  | /** Agents is reloading and cannot take calls yet. A process caller retries later. */ { sessionReloading: string }
  | /** The Session exists but cannot be loaded now: its restore failed, or the Agent that owns it is unavailable. The caller reports the reason and does not retry. */ { sessionUnavailable: { session: string; reason: string } }
  | /** The Session is live but the line is closing, closed, or not one of its lines. Final for that line: no hold and no retry. */ { noLine: { session: string; line: string } }
  | /** The Session holds the line, and the line ended: its operations answer `branch_ended`, which is what its callers handle. */ { lineEnded: { session: string; line: string } }
  | /** The Session or line was selected, but no provider of `service` is installed there, for example when its profile leaves the service out. The holder answers it, not an owner; final, no retry. */ { noService: { service: string } }
  | /** The name is not a data face a route resolves there: the assembly marks it internal, it is a mechanism registration point, or it is a scope lifecycle service. A permanent answer: the request is wrong. */ { notDataFace: { service: string } }
  | /** The service is a data face a route resolves, but this operation of it is not: its call needs a cancellation or a cleanup the routed call cannot carry, so only a direct call keeps its lifetime behaviour. */ { methodNotRoutable: { service: string; method: string } }
  | /** The name is a data face, but not of the scope the route reaches. */ { wrongScope: { service: string; group: string } }
  | /** The owner's own failure, with the name, the code it reported and the message it wrote; routing does not restate them. `reloading` is that code's "try again later", so a caller retries exactly what the owner says it may retry. */ { owner: { name: string; code?: string | null; message: string; data?: import('./plugin.js').BridgeJsonValue | null; reloading: boolean } }



/**
 * One Session's own lines and data faces, provided to the Session's parts and
 * their runtimes as the Session name `sessionScope`.
 *
 * It holds its Session and no other: a part of a Session reaches its own
 * Session's lines only. `describe` joins it with base-3.
 */
export interface SessionScope {
  /** This Session's id. */
  sessionId(): Promise<string>
  /**
   * This Session as its own scope describes it: identity, whether it was
   * restored, the configuration it was created with, and the Agent that owns
   * it. The values are the ones the Session was assembled from, so a part
   * reads them without a second lookup.
   * @throws {RouteErrorThrown}
   */
  describe(): Promise<SessionDescription>
  /**
   * Calls one of this Session's own data faces.
   * @throws {RouteErrorThrown}
   */
  call(call: SessionCall): Promise<import('./plugin.js').BridgeJsonValue | null>
  /**
   * Calls one of this Session's lines' data faces.
   * @throws {RouteErrorThrown}
   */
  lineCall(call: LineCall): Promise<import('./plugin.js').BridgeJsonValue | null>
}

export type SessionInstanceDefinition = {
  group: string
  definitionId: string
  instanceData: import('./plugin.js').BridgeJsonValue
}

export type SessionInstance = {
  instanceId: number | bigint
}

/** The loader anchored in this Session's subtree. */
export interface SessionLoader {
  /** @throws {SessionInstanceErrorThrown} */
  create(definition: SessionInstanceDefinition): Promise<SessionInstance>
  /** @throws {SessionInstanceErrorThrown} */
  remove(instance: SessionInstance): Promise<void>
}

/**
 * One input write as the append under the commit lock decided it: a line
 * holds a submission id once, so only the call that wrote it answers
 * `written`.
 */
export type InputWrite = {
  event: import('./plugin.js').BranchEvent
  written: boolean
}

/**
 * Facade view of one branch, read on query: Loop's execution phase plus
 * branch lifecycle.
 */
export type BranchStatus = {
  running: boolean
  stopping: boolean
  closed: boolean
  failure?: string | null
}

/**
 * The data face of one line ([ADR 027](../../../docs/adr/027-cross-scope-access-by-id.md)
 * D1): what a caller that names `(Session, line)` reaches, with every
 * operation answering data. The runtime owner behind it ([`BranchRuntime`])
 * stays with the branch tree, which opens, publishes and closes the line.
 *
 * `TimelineFactory::build` provides it in the branch scope, and the catalog
 * shares the name across languages, so the same operations serve a Session
 * part (`sessionScope.lineCall`) and a process caller (`sessions.call`).
 */
export interface TimelineContext {
  /** This line's identity as data, for parts in other languages. */
  identity(): Promise<import('./plugin.js').SessionRef>
  /** The Session this line belongs to. */
  sessionId(): Promise<string>
  /** This line's id, which is its branch id. */
  branchId(): Promise<string>
  /**
   * Commits validated input ([`Timeline::input_checked`]), and says whether
   * this call wrote it. Whether it starts a turn is Loop's decision when
   * the input is dispatched.
   * @throws {AgentErrorThrown}
   */
  input(data: InputMessageData): Promise<InputWrite>
  /**
   * [`Self::input`] only while the line's last assigned sequence is still
   * `head`: a fact behind `head` writes nothing and answers `null`, even
   * for a submission id already committed.
   * @throws {AgentErrorThrown}
   */
  inputIfHead(data: InputMessageData, head: number | bigint): Promise<import('./plugin.js').BranchEvent | null>
  /**
   * Commits a batch of input as one atomic commit; see
   * [`BranchRuntime::inputs`] for the contract.
   * @throws {AgentErrorThrown}
   */
  inputs(inputs: InputMessageData[]): Promise<import('./plugin.js').BranchEvent[]>
  /**
   * The published input with submission id `id`; `null` when the line
   * holds none.
   * @throws {AgentErrorThrown}
   */
  lookup(id: string): Promise<import('./plugin.js').BranchEvent | null>
  /**
   * Commits a turn interrupt and answers its sequence without waiting for
   * dispatch or settlement.
   * @throws {AgentErrorThrown}
   */
  interrupt(reason: string): Promise<number | bigint>
  /**
   * Stops the line and answers its confirmed dispatched sequence.
   * @throws {AgentErrorThrown}
   */
  stop(reason: string): Promise<number | bigint>
  /**
   * Waits until dispatch has consumed the line's tail with no unclosed
   * turn, and answers that dispatched sequence.
   * @throws {AgentErrorThrown}
   */
  idle(): Promise<number | bigint>
  /**
   * The line's status as it stands: execution from Loop, failure from
   * dispatch or the owner, closure from the branch lifecycle.
   * @throws {AgentErrorThrown}
   */
  state(): Promise<BranchStatus>
  /**
   * Waits until dispatch has consumed through `through`; a capability that
   * reloads is a restart, so this waits for its successor.
   * @throws {AgentErrorThrown}
   */
  waitDispatched(through: number | bigint): Promise<void>
  /**
   * Waits until the Timeline published `sequence`; a Timeline that closed
   * answers its failure, or `Closed`.
   * @throws {AgentErrorThrown}
   */
  waitPublished(sequence: number | bigint): Promise<void>
}

/** A branch of a Session. */
export type SessionRef = {
  sessionId: string
  branchId: string
}

/**
 * The dispatched policy; `version` is the local sequence of the last
 * `permission/changed` of this branch, 0 when there is none.
 */
export type PermissionState = {
  version: number | bigint
  policy: import('./plugin.js').PermissionPolicy
}

/** A Session service failure; generated exports throw this serde value. */
export type SessionsError =
  | { code: "rejected"; message: string }
  | /** A routed call could not select its target. These are the same codes a Session's own scope answers: `no_session`, `session_closing`, `session_reloading` (retryable), `session_unavailable`, `no_line`, `no_service`, `not_data_face`, `method_not_routable` and `wrong_scope`. */ { code: "no_session"; message: string }
  | { code: "session_closing"; message: string }
  | { code: "session_reloading"; message: string }
  | /** The Session exists but cannot load; `reason` says why. */ { code: "session_unavailable"; message: string; reason: string }
  | /** The line is not the Session's, or it is gone; `line` names it. */ { code: "no_line"; message: string; line: string }
  | /** The target was selected but does not provide `service`. */ { code: "no_service"; message: string; service: string }
  | { code: "not_data_face"; message: string; service: string }
  | { code: "method_not_routable"; message: string; service: string; method: string }
  | { code: "wrong_scope"; message: string; service: string; group: string }
  | /** The target owner's own failure, with the name and message it wrote and whether the owner says it may be retried. */ { code: "routed"; name: string; owner_code?: string | null; message: string; data?: import('./plugin.js').BridgeJsonValue | null; retryable: boolean }
  | { code: "agent_unknown"; message: string }
  | { code: "session_closed"; message: string }
  | { code: "branch_missing"; message: string }
  | { code: "branch_ended"; message: string }
  | { code: "reloading"; message: string }
  | { code: "future_sequence"; message: string }
  | { code: "ambiguous"; message: string }
  | { code: "publication_unknown"; message: string }
  | { code: "failed"; message: string }

export type Empty2 = {
}

/** Read-only policy access through the stable Agents directory. */
export interface SessionPermissions {
  /**
   * Reads the branch's dispatched policy while holding its Session lease.
   * @throws {SessionsErrorThrown}
   */
  permission(request: SessionRef): Promise<PermissionState>
  /**
   * Reads the current host bound without creating or choosing a Session.
   * @throws {SessionsErrorThrown}
   */
  permissionDefaults(request: Empty2): Promise<import('./plugin.js').PermissionPolicy>
}

/**
 * The `get` reply: each description text the assembly configured, or `null`
 * for the built-in one.
 */
export type CollaborationConfigReply = {
  leaderDescription?: string | null
  memberDescription?: string | null
}

/**
 * Collaboration's factory configuration: the two `agent` descriptions, each
 * a whole text in place of its built-in one (Collaboration §3).
 */
export interface CollaborationConfig {
  /** The two `agent` descriptions the assembly configured, as data. */
  get(): Promise<CollaborationConfigReply>
}

/** One member relation as `collaborationDirectory.relations` answers it. */
export type CollaborationRelation = {
  memberSessionId: string
  leaderSessionId: string
  memberAgentId: string
}

/** The `relations` reply: every member relation this process holds. */
export type CollaborationRelationsReply = {
  relations: CollaborationRelation[]
}

/** Process-lifetime records, independent of reloadable AgentIndex logic. */
export interface CollaborationDirectory {
  /** Every member relation this process holds, by member Session id. */
  relations(): Promise<CollaborationRelationsReply>
}

/**
 * Admission for process-owned work, including work accepted before a Session
 * exists. A hold starts before acceptance and ends after the last owned effect.
 * It also observes the host's initial publication.
 */
export interface ProcessActivity {
  /**
   * Resolves once the host has opened after every required process row
   * became Active. Resolves false when startup fails or shutdown begins
   * before that observation. A row reload does not reset it.
   * Calls after shutdown begins return false, even after an earlier true.
   */
  activated(): Promise<boolean>
  /**
   * Admits work unless admission is paused. Release the returned id after
   * settlement. A lost owner leaves admission busy until process shutdown;
   * an unload or crash is not evidence that its accepted work settled.
   */
  hold(): Promise<number | bigint | null>
  /** Releases a settled operation's hold. Already released holds return false. */
  release(id: number | bigint): Promise<boolean>
}

export type McpSourceState =
  | { state: "disabled" }
  | { state: "connecting" }
  | { state: "ready"; version: string }
  | { state: "failed"; message: string }
  | /** The transport is gone but the last tools stay published and callable. The reason is kept until a connection succeeds. */ { state: "disconnected"; message: string }
  | /** The server needs the user to sign in; clears by itself once the server's credential changes. */ { state: "authRequired"; expired: boolean }

export type McpSessionState = {
  servers: Record<string, McpSourceState>
  catalogError?: string | null
  closed: boolean
}

/**
 * The mount read's reply (MCP Apps §4.1). `text` and `blob` are exclusive;
 * `app` is the document's own `_meta.ui`, which the host applies.
 */
export type McpWidgetResult = {
  server: string
  name: string
  description?: string | null
  inputSchema: JsonSchema
  uri: string
  mimeType: string
  text?: string | null
  blob?: string | null
  app?: import('./plugin.js').BridgeJsonObject | null
}

export type ToolContent = string | ContentBlock[]

/**
 * A view's tool result (MCP Apps §4.2), `_meta` included. It is the reply to
 * the client that asked; the Timeline's `ToolResult` is never built from it.
 */
export type McpAppCallResult = {
  content: ToolContent
  structuredContent?: import('./plugin.js').BridgeJsonObject | null
  isError?: boolean | null
  meta?: import('./plugin.js').BridgeJsonObject | null
}

/** Management view, without credentials, transport handles or registry access. */
export interface McpSession {
  /**
   * This Session's entries and their states: what the `mcpSession`
   * face's `state` reads.
   */
  state(): Promise<McpSessionState>
  /**
   * Requests rediscovery, including external file edits and failed connections.
   * Completion is reflected in state and B's ToolSourcesView, not this return.
   * @throws {McpErrorThrown}
   */
  refresh(): Promise<void>
  /**
   * The widget a published tool declares (MCP Apps D4): its entry, the
   * server's own tool name, the document that entry's connection serves,
   * and the tool definition a host applies to the view. What the
   * `mcpSession` face's `widget` answers; a dropped call cancels the
   * document read.
   * @throws {McpAppErrorThrown}
   */
  widget(published: string): Promise<McpWidgetResult>
  /**
   * One tool call on one entry of this Session, on that entry's own
   * connection (MCP Apps D5). It is the user's action on an enabled entry,
   * not an agent decision: no branch admits it and it writes no fact. What
   * the `mcpSession` face's `call` answers; a dropped call cancels the
   * server request.
   * @throws {McpAppErrorThrown}
   */
  call(server: string, tool: string, arguments: import('./plugin.js').BridgeJsonObject): Promise<McpAppCallResult>
}

export type WorkflowRoot = { project: string } | { package: string }

export type WorkflowReadRequest = {
  root: WorkflowRoot
  path: string
}

export type WorkflowFilesError =
  | { code: "invalid_path"; message: string }
  | { code: "closed"; message: string }
  | { code: "cancelled"; message: string }
  | { code: "locked"; message: string }
  | { code: "unsupported"; message: string }
  | { code: "unsynced"; message: string }
  | { code: "io"; message: string }
  | { code: "not_found"; message: string }
  | { code: "invalid_data"; message: string }

export type WorkflowDirectoryRequest = {
  root: WorkflowRoot
}

/** What a directory entry is, without following links. */
export type EntryKind =
  | "file"
  | "directory"
  | /** A symbolic link, reparse point or special file. Storage operations never follow it. */ "other"

export type WorkflowFileEntry = {
  name: string
  kind: EntryKind
}

export type WorkflowReplaceRequest = {
  root: WorkflowRoot
  path: string
  bytes: Uint8Array
}

/** Generated access to authorized project definitions and the calling row's packages. */
export interface WorkflowFiles {
  /**
   * Reads raw bytes from one .yaml basename; no S10 envelope or text conversion.
   * @throws {WorkflowFilesErrorThrown}
   */
  read(request: WorkflowReadRequest): Promise<Uint8Array>
  /**
   * Lists the fixed definition directory; non-UTF-8 names fail without aliases.
   * @throws {WorkflowFilesErrorThrown}
   */
  list(request: WorkflowDirectoryRequest): Promise<WorkflowFileEntry[]>
  /**
   * Atomically replaces a project definition. Package selectors return invalid_path.
   * @throws {WorkflowFilesErrorThrown}
   */
  replace(request: WorkflowReplaceRequest): Promise<void>
  /**
   * Ensures only the project's .dimcode and .dimcode/workflows directories.
   * @throws {WorkflowFilesErrorThrown}
   */
  createDirectory(request: WorkflowDirectoryRequest): Promise<void>
}

/**
 * The `read` reply: the addresses as UTF-8 text, as every path that crosses
 * is ([service faces §1](../../../docs/design/service-faces.md#1-规则)).
 */
export type BoundAddresses = {
  unixPath?: string | null
  pipeName?: string | null
  websocketAddress?: string | null
}

/** What `listenAddresses.read` fails with: `{code, message}`. */
export type ListenAddressesError = { code: "invalid_path"; message: string }

/** Addresses actually bound by the transport plugin. */
export interface ListenAddresses {
  /**
   * The addresses this process bound, if any.
   * @throws {ListenAddressesErrorThrown}
   */
  read(): Promise<BoundAddresses>
}

export type PublishFile = {
  /** Absolute host path inside an already authorized FileStorage root. */
  path: string
  mediaType: string
}

export type ResourceRef = {
  sessionId: string
  id: string
}

export type ResourceError = {
  code: string
  message: string
}

export interface UiResources {
  /**
   * Publishes a finalized regular file at a canonical absolute host path
   * inside an already authorized FileStorage root; relative paths are invalid.
   * The calling part owns the reference until withdrawal or unload.
   * @throws {ResourceErrorThrown}
   */
  publishFile(request: PublishFile): Promise<ResourceRef>
  /**
   * Withdraws only a reference this calling part published; waits for reads to end.
   * @throws {ResourceErrorThrown}
   */
  withdraw(reference: ResourceRef): Promise<void>
}

/** What a method returning `Err(AgentError)` throws. */
export type AgentErrorThrown = RustError<"AgentError", "InvalidInput" | "Closed" | "UnknownBranch" | "InputBlocked" | "BranchEnded" | "BranchRefused" | "Storage" | "StorageBusy" | "PublicationUnknown" | "Build" | "Cancelled" | "Reloading" | "AmbiguousSubmission" | "PartialSubmission" | "Fault" | "Framework" | "Multiple", undefined>

/** What a method returning `Err(ApprovalRespondError)` throws. */
export type ApprovalRespondErrorThrown = RustError<"ApprovalRespondError", "Unknown" | "Cancelled" | "Closed", undefined>

/** What a method returning `Err(ContextUsageError)` throws. */
export type ContextUsageErrorThrown = RustError<"ContextUsageError", string, ContextUsageError>

/** What a method returning `Err(Error)` throws. */
export type ErrorThrown = RustError<"Error", string, undefined>

/** What a method returning `Err(ExecShellSettingsError)` throws. */
export type ExecShellSettingsErrorThrown = RustError<"ExecShellSettingsError", "invalid" | "conflict" | "unavailable" | "storage", ExecShellSettingsError>

/** What a method returning `Err(HostError)` throws. */
export type HostErrorThrown = RustError<"HostError", "Failed" | "Cancelled", undefined>

/** What a method returning `Err(HostPlatformError)` throws. */
export type HostPlatformErrorThrown = RustError<"HostPlatformError", "invalid" | "invalid_path" | "timed_out" | "output_limit" | "task_unknown" | "task_exists" | "task_running" | "task_ended" | "output_unavailable" | "cancelled" | "closed" | "io" | "isolation_config_invalid" | "isolation_unavailable" | "exec_shell_config_invalid" | "exec_shell_unavailable" | "exec_shell_cwd_unsupported" | "cwd_not_found" | "exec_shell_path_mapping_failed" | "failed", HostPlatformError>

/** What a method returning `Err(ListenAddressesError)` throws. */
export type ListenAddressesErrorThrown = RustError<"ListenAddressesError", "invalid_path", ListenAddressesError>

/** What a method returning `Err(McpAppError)` throws. */
export type McpAppErrorThrown = RustError<"McpAppError", "Absent" | "Unsupported" | "NotCallable" | "UnknownServer" | "Unavailable" | "Refused" | "Unknown", undefined>

/** What a method returning `Err(McpError)` throws. */
export type McpErrorThrown = RustError<"McpError", "Settings" | "InvalidId" | "UnknownServer" | "InvalidEntry" | "MoveConflict" | "MovePartial" | "CredentialsAreUserScoped" | "StaleSecretRecord" | "ImportConflict" | "ImportPartial" | "Disabled" | "Unavailable" | "Server" | "Auth" | "Closed" | "Cancelled" | "Worker", undefined>

/** What a method returning `Err(OutputPageError)` throws. */
export type OutputPageErrorThrown = RustError<"OutputPageError", "read" | "unknown" | "unavailable" | "closed" | "invalidLimit", OutputPageError>

/** What a method returning `Err(ReservedMethodsError)` throws. */
export type ReservedMethodsErrorThrown = RustError<"ReservedMethodsError", "reserved", ReservedMethodsError>

/** What a method returning `Err(ResourceError)` throws. */
export type ResourceErrorThrown = RustError<"ResourceError", string, ResourceError>

/** What a method returning `Err(RouteError)` throws. */
export type RouteErrorThrown = RustError<"RouteError", "noSession" | "sessionClosing" | "sessionReloading" | "sessionUnavailable" | "noLine" | "lineEnded" | "noService" | "notDataFace" | "methodNotRoutable" | "wrongScope" | "owner", RouteError>

/** What a method returning `Err(SessionInstanceError)` throws. */
export type SessionInstanceErrorThrown = RustError<"SessionInstanceError", "Create" | "NotReady" | "Cleanup", undefined>

/** What a method returning `Err(SessionsError)` throws. */
export type SessionsErrorThrown = RustError<"SessionsError", "rejected" | "no_session" | "session_closing" | "session_reloading" | "session_unavailable" | "no_line" | "no_service" | "not_data_face" | "method_not_routable" | "wrong_scope" | "routed" | "agent_unknown" | "session_closed" | "branch_missing" | "branch_ended" | "reloading" | "future_sequence" | "ambiguous" | "publication_unknown" | "failed", SessionsError>

/** What a method returning `Err(ShellCommandError)` throws. */
export type ShellCommandErrorThrown = RustError<"ShellCommandError", string, ShellCommandError>

/** What a method returning `Err(TaskError)` throws. */
export type TaskErrorThrown = RustError<"TaskError", "read" | "unknown" | "closed" | "running", TaskError>

/** What a method returning `Err(ToolchainSourceError)` throws. */
export type ToolchainSourceErrorThrown = RustError<"ToolchainSourceError", "failed", ToolchainSourceError>

/** What a method returning `Err(WaitCallError)` throws. */
export type WaitCallErrorThrown = RustError<"WaitCallError", "AlreadyWaiting" | "Reloading", undefined>

/** What a method returning `Err(WaitError)` throws. */
export type WaitErrorThrown = RustError<"WaitError", "read" | "unknown" | "closed" | "timeout", WaitError>

/** What a method returning `Err(WorkflowFilesError)` throws. */
export type WorkflowFilesErrorThrown = RustError<"WorkflowFilesError", "invalid_path" | "closed" | "cancelled" | "locked" | "unsupported" | "unsynced" | "io" | "not_found" | "invalid_data", WorkflowFilesError>

/** What a method returning `Err(WorktreeAssociationError)` throws. */
export type WorktreeAssociationErrorThrown = RustError<"WorktreeAssociationError", "failed", WorktreeAssociationError>

/** The exported services by name: `ctx.use<Services['name']>('name')`. */
export interface Services {
  agentLoop: AgentLoop
  approval: Approval
  contextPreparation: ContextPreparation
  sessionClientsHost: SessionClientsHost
  worktreeAssociations: WorktreeAssociations
  credentialVariablesHost: CredentialVariablesHost
  toolHost: ToolHost
  hostPlatform: HostPlatform
  execShellSettingsHost: ExecShellSettingsHost
  inputQueue: InputQueue
  submitChecksFace: SubmitChecksFace
  reservedMethods: ReservedMethods
  permission: Permission
  initialPromptConfiguration: InitialPromptConfiguration
  prompt: Prompt
  sessionLanguage: SessionLanguage
  shellSession: ShellSession
  skillsConfig: SkillsConfig
  timelineTree: TimelineTree
  branchLine: BranchLine
  toolchainSourceHost: ToolchainSourceHost
  wait: Wait
  backgroundExec: BackgroundExec
  questions: Questions
  branchLifecycle: BranchLifecycle
  sessionLifecycle: SessionLifecycle
  dispatcher: Dispatcher
  timeline: Timeline
  partRegistry: PartRegistry
  sessionScope: SessionScope
  sessionLoader: SessionLoader
  timelineContext: TimelineContext
  sessionPermissions: SessionPermissions
  collaborationConfig: CollaborationConfig
  collaborationDirectory: CollaborationDirectory
  processActivity: ProcessActivity
  mcpSession: McpSession
  workflowFiles: WorkflowFiles
  listenAddresses: ListenAddresses
  uiResources: UiResources
}

/** The data faces a line reaches. */
export type LineFaces = {
  agentLoop: AgentLoop
  approval: Approval
  backgroundExec: BackgroundExec
  branchLine: BranchLine
  contextPreparation: ContextPreparation
  dispatcher: Omit<Dispatcher, 'consume' | 'listen'>
  inputQueue: InputQueue
  permission: Omit<Permission, 'check'>
  prompt: Prompt
  shellSession: ShellSession
  timeline: Timeline
  timelineContext: TimelineContext
  wait: Omit<Wait, 'wait'>
}

/** The data faces a Session reaches. */
export type SessionFaces = {
  collaborationConfig: CollaborationConfig
  initialPromptConfiguration: InitialPromptConfiguration
  mcpSession: McpSession
  questions: Questions
  sessionLanguage: SessionLanguage
  sessionLoader: SessionLoader
  skillsConfig: SkillsConfig
  submitChecksFace: SubmitChecksFace
  timelineTree: Omit<TimelineTree, 'create'>
  toolHost: Omit<ToolHost, 'execute'>
  uiResources: Omit<UiResources, 'publishFile' | 'withdraw'>
}

/** One call a route resolves: `service` and `method` name a data face and one of its methods, and `args` are that method's parameters. */
type Call<Faces, Address> = {
  [S in keyof Faces]: {
    [M in keyof Faces[S]]: Address & {
      service: S
      method: M
      args: Faces[S][M] extends (...args: infer A) => unknown ? A : never
    }
  }[keyof Faces[S]]
}[keyof Faces]

/** A call to one of the caller's own Session's lines. */
export type LineCall = Call<LineFaces, { lineId: string; sessionId?: never }>

/** A call to one of the caller's own Session's data faces. */
export type SessionCall = Call<SessionFaces, { lineId?: never; sessionId?: never }>

/** A call through Agents: a Session's face, or one of its lines' faces. A Session
 * face takes no `lineId`. */
export type SessionsCall =
  | Call<LineFaces, { sessionId: string; lineId: string }>
  | Call<SessionFaces, { sessionId: string; lineId?: never }>

/** The reply of one call: the target method's own return type. */
export type ReplyOf<C> = C extends { service: infer S; method: infer M }
  ? S extends keyof (LineFaces & SessionFaces)
    ? M extends keyof (LineFaces & SessionFaces)[S]
      ? Awaited<
          (LineFaces & SessionFaces)[S][M] extends (...args: never[]) => infer R ? R : never
        >
      : never
    : never
  : never

/** What a routed call answers: a method that replies nothing reaches the caller as `null`, while a direct call to it returns `undefined`. */
export type RoutedReply<C> = ReplyOf<C> extends void ? null : ReplyOf<C>

/** A Session's own faces, typed per operation: `service` and `method` choose the reply. */
export interface SessionScope {
  call<C extends SessionCall>(call: C): Promise<RoutedReply<C>>
  lineCall<C extends LineCall>(call: C): Promise<RoutedReply<C>>
}
