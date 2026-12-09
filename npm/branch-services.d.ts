// Generated from the service declarations; do not edit.

/** What a method's `Err(e)` throws: named after `e`'s type, `code` its variant, `message` its `Display`, `data` its serde value. */
export interface RustError<Name extends string = string, Code extends string = string, Data = unknown> extends Error {
  readonly name: Name
  readonly code: Code
  readonly data: Data
}

export type LoopOperationError =
  | { code: "closed"; message: string }
  | { code: "reloading"; message: string }
  | { code: "commit"; message: string }

export type LoopPhase = "idle" | "running" | "stopping"

export type LoopSnapshot = {
  phase: LoopPhase
  turnId?: string | null
}

export interface AgentLoop {
  /** @throws {LoopOperationErrorThrown} */
  compact(): Promise<number | bigint>
  /** @throws {LoopOperationErrorThrown} */
  stopTurn(turnId: string, reason: string): Promise<number | bigint | null>
  state(): Promise<LoopSnapshot>
  observe(listener: (arg0: LoopSnapshot) => void | Promise<void>, cancelled: () => void | Promise<void>): Promise<void>
}

export type BranchSource =
  | { kind: "tool"; turn_id: string; request_id: string; call_id: string }
  | { kind: "host"; operation_id: string }
  | { kind: "user"; operation_id: string }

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

export type PendingRequestSummary = {
  count: number | bigint
  oldestAt?: number | bigint | null
}

export type ApprovalDecision = "allow" | "deny"

export type DecideRequest = {
  approvalId: string
  decision: ApprovalDecision
}

export type DecideError = "unknown" | "cancelled" | "closed"

export type AdmitRequest = {
  call: ApprovalCallData
  source: BranchSource
  risk?: string | null
}

export type AdmitError = { denied: { reason: string } } | { cancelled: { reason: string } } | "closed"

export interface Approval {
  pending(): Promise<ApprovalRequestData[]>
  pendingSummary(): Promise<PendingRequestSummary>
  /** @throws {DecideErrorThrown} */
  decide(request: DecideRequest): Promise<void>
  /** @throws {AdmitErrorThrown} */
  admit(request: AdmitRequest, cancelled: () => void | Promise<void>): Promise<void>
}

export type BaselineSource = "provider_baseline" | "full_estimate"

export type ContextUsage = {
  through: number | bigint
  contextWindow: number
  outputTokens: number
  thresholdTokens: number
  estimatedInputTokens: number
  baselineSource: BaselineSource
}

export type ContextUsageError =
  | { code: "not_configured"; message: string }
  | { code: "not_ready"; message: string }
  | { code: "model"; message: string }
  | { code: "read"; message: string }
  | { code: "closed"; message: string }
  | { code: "reloading"; message: string }

export interface ContextPreparation {
  /** @throws {ContextUsageErrorThrown} */
  usage(): Promise<ContextUsage>
}

export type SessionPresenceRequest = {
  sessionId: string
}

export type ClientChannel = "tui" | "cli" | "web" | "acp" | "remote" | "desktop" | "unknown"

export type ClientPresence = {
  channel: ClientChannel
  label?: string | null
}

export type SessionPresencesReply = {
  presences: ClientPresence[]
}

export interface Connection {
  presences(request: SessionPresenceRequest): Promise<SessionPresencesReply>
}

export type Switches = {
  sandbox: boolean
  network: boolean
}

export type ExecutionSettingsError = { code: "failed"; message: string } | { code: "cancelled"; message: string }

export interface ExecutionSettings {
  /** @throws {ExecutionSettingsErrorThrown} */
  read(cancelled: () => void | Promise<void>): Promise<Switches>
}

export type WorktreeAssociation = {
  sessionId: string
  repository: string
  root: string
  subtree: string
}

export type WorktreeAssociationError = { code: "failed"; message: string }

export interface WorktreeAssociations {
  /** @throws {WorktreeAssociationErrorThrown} */
  associate(request: WorktreeAssociation): Promise<void>
}

export type ReadRequest = {
  path: string
  offset?: number | bigint | null
  length?: number | bigint | null
}

export type Bytes = string

export type ReadReply = {
  data?: Bytes | null
  size: number | bigint
  eof: boolean
}

export type FileError =
  | { code: "invalid"; message: string }
  | { code: "missing_parent"; message: string }
  | { code: "too_large"; message: string }
  | { code: "rejected"; reason: string; message: string }
  | { code: "io"; message: string }
  | { code: "unsynced"; message: string }
  | { code: "cancelled"; message: string }
  | { code: "closed"; message: string }

export type RootRef = {
  root: number | bigint
}

export type RootPathReply = {
  path: string
}

export type PathRequest = {
  path: string
}

export type StatKind = "file" | "directory" | "other" | "missing"

export type Stat = {
  kind: StatKind
  size: number | bigint
}

export type Permissions = "preserve" | "private" | "privateReadOnly"

export type WriteRequest = {
  path: string
  permissions?: Permissions
}

export type Written = {
  size: number | bigint
}

export type ImportRequest = {
  path: string
  source: string
  maxBytes: number | bigint
  permissions?: Permissions
}

export type UpdateRequest = {
  path: string
}

export type Updated = {
  applied: boolean
}

export type EntryKind = "file" | "directory" | "other"

export type Entry = {
  name: import('./plugin.js').FsEntryName
  kind: EntryKind
}

export type Listing = {
  entries: Entry[]
}

export type RemoveTarget = { path: string } | { parent: string; name: import('./plugin.js').FsEntryName }

export interface FileStorage {
  /** @throws {FileErrorThrown} */
  read(request: ReadRequest): Promise<ReadReply>
  /** @throws {FileErrorThrown} */
  rootPath(request: RootRef): Promise<RootPathReply>
  /** @throws {FileErrorThrown} */
  stat(request: PathRequest): Promise<Stat>
  /** @throws {FileErrorThrown} */
  write(request: WriteRequest, source: () => Bytes | null | Promise<Bytes | null>): Promise<Written>
  /** @throws {FileErrorThrown} */
  import(request: ImportRequest): Promise<Written>
  /** @throws {FileErrorThrown} */
  update(request: UpdateRequest, change: (arg0: Bytes | null) => Bytes | null | Promise<Bytes | null>): Promise<Updated>
  /** @throws {FileErrorThrown} */
  createDirectory(request: PathRequest): Promise<void>
  /** @throws {FileErrorThrown} */
  list(request: PathRequest): Promise<Listing>
  /** @throws {FileErrorThrown} */
  remove(request: RemoveTarget): Promise<void>
}

export type CredentialVariablesReply = {
  variables: string[]
}

export interface CredentialVariablesHost {
  variables(): Promise<CredentialVariablesReply>
}

export type ToolExecutionContext = {
  turnId: string
  requestId: string
  branchId: string
}

export type SchemaType = "object" | "array" | "string" | "number" | "integer" | "boolean" | "null"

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

export type ToolConcurrency = "concurrent" | "exclusive"

export interface ToolHost {
  /** @throws {HostErrorThrown} */
  execute(call: { id: string; name: string; input: { [key: string]: unknown } }, caller: ToolExecutionContext, cancelled: () => void | Promise<void>): Promise<import('./plugin.js').ToolResult>
  declarations(): Promise<ToolDefinition[]>
  /** @throws {HostErrorThrown} */
  resolveWrite(call: { id: string; name: string; input: { [key: string]: unknown } }, cancelled: () => void | Promise<void>): Promise<{ id: string; name: string; input: { [key: string]: unknown } }>
  ordering(call: { id: string; name: string; input: { [key: string]: unknown } }): Promise<ToolConcurrency>
}

export type OutputLimits = {
  stdout: number | bigint
  stderr: number | bigint
}

export type SystemServices = "none" | "onDeviceRecognition"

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

export type ConfinedReply = {
  status?: number | null
  stdout: string
  stderr: string
  confined: boolean
}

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

export type ChildPathRequest = {
  directories: string[]
  base: string
}

export type RemoveOutputDirectoryRequest = {
  path: string
}

export type SpawnWithStdinRequest = {
  command?: string
  program?: string | null
  args?: string[]
  cwd: string
  env: Record<string, string | null>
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

export type ShellSource = "explicit" | "login" | "fallback" | "automatic"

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

export type SandboxBackend = { state: "available" } | { state: "unavailable"; reason: string }

export type Os = "darwin" | "linux" | "win32"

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

export type SpawnConfine = "settings" | "none"

export type SpawnStdin = "null" | "pipe"

export type StdoutSink = "capture" | "pipe"

export type StderrSink = "merge" | { tail: { bytes: number | bigint } }

export type SpawnRequest = {
  taskId: string
  command?: string
  program?: string | null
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
  env?: Record<string, string | null>
  removeEnvPrefixes?: string[]
}

export type SpawnReply = {
  taskId: string
  outputPath?: string | null
}

export type WaitRequest = {
  taskId: string
  timeoutMs?: number | bigint | null
}

export type WaitStatus = "running" | "exited" | "signaled" | "timed_out" | "cancelled" | "failed"

export type TaskFailure =
  | { code: "output_write_failed"; message: string }
  | { code: "terminate_failed"; message: string }
  | { code: "job_unavailable"; message: string }
  | { code: "shell_exited" }
  | { code: "shell_reset" }
  | { code: "command_failed" }
  | { code: "unknown_exit" }
  | { code: "owner_unloaded" }

export type WaitReply = {
  status: WaitStatus
  text?: string | null
  exitCode?: number | null
  signal?: string | null
  durationMs: number | bigint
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

export type OutputPageReply = {
  text: string
  bytes: number | bigint
  totalBytes: number | bigint
  nextCursor?: number | bigint | null
  truncated: boolean
  retainedFrom: number | bigint
  reset?: boolean | null
}

export type ReadOutputRequest = {
  taskId: string
  waitMs?: number | bigint | null
  limit?: number | bigint | null
}

export type ReadOutputReply = {
  data: string
  eof: boolean
}

export type StderrTailRequest = {
  taskId: string
  limit?: number | bigint | null
}

export type StderrTailReply = {
  data: string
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

export interface HostPlatform {
  /** @throws {HostPlatformErrorThrown} */
  spawnConfined(request: ConfinedRequest, cancelled: () => void | Promise<void>): Promise<ConfinedReply>
  childPath(request: ChildPathRequest): Promise<string | null>
  /** @throws {HostPlatformErrorThrown} */
  removeOutputDirectory(request: RemoveOutputDirectoryRequest): Promise<void>
  /** @throws {HostPlatformErrorThrown} */
  spawnWithStdin(request: SpawnWithStdinRequest, cancelled: () => void | Promise<void>): Promise<SpawnWithStdinReply>
  execShell(): Promise<ShellStatus>
  sandboxBackend(): Promise<SandboxBackend>
  /** @throws {HostPlatformErrorThrown} */
  execRoot(): Promise<string>
  /** @throws {HostPlatformErrorThrown} */
  info(): Promise<HostInfo>
  /** @throws {HostPlatformErrorThrown} */
  spawn(request: SpawnRequest, cancelled: () => void | Promise<void>): Promise<SpawnReply>
  /** @throws {HostPlatformErrorThrown} */
  wait(request: WaitRequest, cancelled: () => void | Promise<void>): Promise<WaitReply>
  /** @throws {HostPlatformErrorThrown} */
  closeStdin(request: TaskRequest): Promise<void>
  /** @throws {HostPlatformErrorThrown} */
  kill(request: TaskRequest): Promise<void>
  /** @throws {HostPlatformErrorThrown} */
  settle(request: TaskRequest): Promise<void>
  /** @throws {HostPlatformErrorThrown} */
  shell(request: ShellRequest): Promise<SpawnReply>
  /** @throws {HostPlatformErrorThrown} */
  write(request: ShellWrite): Promise<void>
  /** @throws {HostPlatformErrorThrown} */
  resize(request: ShellResize): Promise<void>
  /** @throws {HostPlatformErrorThrown} */
  output(request: OutputRequest): Promise<OutputPageReply>
  /** @throws {HostPlatformErrorThrown} */
  readOutput(request: ReadOutputRequest, cancelled: () => void | Promise<void>): Promise<ReadOutputReply>
  /** @throws {HostPlatformErrorThrown} */
  stderrTail(request: StderrTailRequest): Promise<StderrTailReply>
  /** @throws {HostPlatformErrorThrown} */
  retainOutput(request: TaskRequest): Promise<OutputPathReply>
  /** @throws {HostPlatformErrorThrown} */
  tail(request: TaskRequest): Promise<OutputTail>
  persistentShell(): Promise<ShellStatus>
}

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

export type UpdateExecShellSettings = {
  expectedRevision: string
  executablePath?: string | null
}

export interface ExecShellSettingsHost {
  /** @throws {ExecShellSettingsErrorThrown} */
  read(request: Empty, cancelled: () => void | Promise<void>): Promise<ExecShellSettings>
  /** @throws {ExecShellSettingsErrorThrown} */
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

export type ContentBlock =
  | { type: "text"; text: string }
  | { type: "attachment"; text: string; fileId: string; name: string; mediaType?: string | null; bytes: number | bigint }
  | { type: "image"; source: ImageSource }

export type UserInput = {
  content: ContentBlock[]
}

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
  web_search?: boolean
  handover?: InputHandover | null
}

export type InputWithdrawData = {
  input_id: string
  reason?: string | null
  steer?: InputMessageData | null
}

export type Withdrawal = { status: "deleted"; sequence: number | bigint } | { status: "notHeld" }

export type SubmitWarning = {
  check: string
  message: string
}

export type WithdrawalOutcome = {
  replacement?: import('./plugin.js').BranchEvent | null
  warnings?: SubmitWarning[]
} & Withdrawal

export type InputUpdateRequest = {
  inputId: string
  user: UserInput
}

export type InputUpdate =
  | { status: "updated"; inputId: string; sequence: number | bigint }
  | { status: "notHeld" }

export type InputUpdateOutcome = {
  warnings?: SubmitWarning[]
} & InputUpdate

export type PendingRequest = {
  inputId: string
  publishedCutoff?: number | bigint | null
}

export type PendingReply = {
  pending: boolean
}

export interface InputQueue {
  /** @throws {AgentErrorThrown} */
  withdraw(command: InputWithdrawData): Promise<WithdrawalOutcome>
  /** @throws {AgentErrorThrown} */
  update(request: InputUpdateRequest): Promise<InputUpdateOutcome>
  /** @throws {AgentErrorThrown} */
  pending(request: PendingRequest): Promise<PendingReply>
}

export type SubmitEntry = "submit" | "branch" | "steer"

export type SubmitCheckRequest = {
  entry: SubmitEntry
  branchId: string
  user?: UserInput | null
  mode: InputMode
}

export type SubmitCheckReply =
  | { kind: "proceed"; blocks: string[]; warnings: string[] }
  | { kind: "block"; message: string }

export type SubmitCheckRegistrationError =
  | { code: "duplicate"; name: string }
  | { code: "invalid"; message: string }
  | { code: "closed"; message: string }

export type SubmitCheckAnswer = {
  user?: UserInput | null
  warnings: SubmitWarning[]
}

export type SubmitCheckError =
  | { code: "blocked"; message: string }
  | { code: "interrupted"; message: string }
  | { code: "closed"; message: string }

export interface SubmitChecks {
  /** @throws {SubmitCheckRegistrationErrorThrown} */
  register(name: string, check: (arg0: SubmitCheckRequest, arg1: () => Promise<void>) => SubmitCheckReply | Promise<SubmitCheckReply>): Promise<void>
  /** @throws {SubmitCheckErrorThrown} */
  check(request: SubmitCheckRequest, cancelled: () => void | Promise<void>): Promise<SubmitCheckAnswer>
}

export type ReservedMethod = {
  name: string
  mutating: boolean
  notifications?: string[]
}

export type ReservedMethodsRequest = {
  namespace: string
  declarations?: ReservedMethod[]
}

export type ReservedMethodsError = { code: "reserved"; message: string }

export interface ReservedMethods {
  /** @throws {ReservedMethodsErrorThrown} */
  check(request: ReservedMethodsRequest): Promise<void>
}

export type Interruption = "report" | "drain"

export type MethodDecl = {
  name: string
  mutating: boolean
  interruption: Interruption
  progress: boolean
  notifications?: string[]
}

export type MethodCallOrigin = {
  connectionId: string
}

export type ForeignMethodCall = {
  callId: string
  method: string
  params: import('./plugin.js').BridgeJsonValue
  origin?: MethodCallOrigin | null
}

export type DirectReply = "value"

export type ForeignMethodReply =
  | { kind: DirectReply; value?: import('./plugin.js').BridgeJsonValue }
  | { code: string; message: string }

export type MethodRegistrationError =
  | { code: "invalid"; message: string }
  | { code: "reserved"; message: string }
  | { code: "duplicate"; namespace: string; message: string }
  | { code: "closed"; message: string }

export type MethodListed = {
  name: string
  mutating: boolean
}

export interface SessionMethods {
  /** @throws {MethodRegistrationErrorThrown} */
  register(namespace: string, declarations: MethodDecl[], call: (arg0: ForeignMethodCall) => ForeignMethodReply | Promise<ForeignMethodReply>): Promise<void>
  cancelled(callId: string): Promise<boolean>
  progress(callId: string, data: import('./plugin.js').BridgeJsonValue): Promise<void>
  holds(name: string): Promise<boolean>
  listed(): Promise<MethodListed[]>
}

export type ToolProgress = {
  callId: string
  name: string
  arguments: string
}

export type ModelFailureKind =
  | "network"
  | "rate_limited"
  | "server_error"
  | "malformed_response"
  | "auth_rejected"
  | "quota_exhausted"
  | "not_found"
  | "context_too_long"
  | "content_filtered"
  | "invalid_request"
  | "output_limit"
  | "unknown"

export type RetryProgress = {
  attempt: number
  maxAttempts: number
  retryAtMs: number | bigint
  kind: ModelFailureKind
  reason?: string | null
}

export type ModelProgress = {
  turnId?: string | null
  requestId?: string | null
  textPartId?: string | null
  thinkingPartId?: string | null
  thinkingStartedAt?: number | bigint | null
  text: string
  textOffset: number | bigint
  thinking: string
  thinkingOffset: number | bigint
  tools: ToolProgress[]
  retry?: RetryProgress | null
}

export interface ModelProvider {
  progress(): Promise<ModelProgress>
  observe(listener: (arg0: ModelProgress) => void | Promise<void>, cancelled: () => void | Promise<void>): Promise<void>
}

export type CommandMatch = "exact" | "prefix"

export type CommandRuleDecision = "allow" | "deny"

export type CommandRule = {
  command: string
  match: CommandMatch
  decision: CommandRuleDecision
}

export type PermissionRulesReply = {
  rules: CommandRule[]
}

export type PermissionRulesError = { code: "failed"; message: string } | { code: "cancelled"; message: string }

export interface PermissionRules {
  /** @throws {PermissionRulesErrorThrown} */
  rules(cancelled: () => void | Promise<void>): Promise<PermissionRulesReply>
}

export type DecisionRequest = {
  call: ApprovalCallData
  risk?: string | null
}

export type Decision =
  | { decision: "allow" }
  | { decision: "ask"; reason: string }
  | { decision: "deny"; reason: string }

export type DecisionError = { cancelled: { reason: string } } | "closed"

export type AdmitDecisionRequest = {
  call: ApprovalCallData
  risk?: string | null
  source: BranchSource
}

export type DecisionReply = {
  decision: Decision
  advisorApproval: boolean
}

export type AdviceRequest = {
  source: BranchSource
  call: ApprovalCallData
  risk?: string | null
  decision: Decision
}

export type AdviceReply =
  | { advice: "none" }
  | { advice: "allow" }
  | { advice: "ask"; reason: string }
  | { advice: "deny"; reason: string }

export type PermissionUpdateError = { conflict: { current: number | bigint } } | "closed" | { failed: string }

export interface Permission {
  /** @throws {DecisionErrorThrown} */
  decide(request: DecisionRequest, cancelled: () => void | Promise<void>): Promise<Decision>
  /** @throws {DecisionErrorThrown} */
  admitDecision(request: AdmitDecisionRequest, cancelled: () => void | Promise<void>): Promise<DecisionReply>
  /** @throws {ErrorThrown} */
  advise(name: string, advise: (arg0: AdviceRequest) => AdviceReply | Promise<AdviceReply>): Promise<void>
  /** @throws {PermissionUpdateErrorThrown} */
  update(expected: number | bigint, policy: import('./plugin.js').PermissionPolicy): Promise<number | bigint>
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

export type ModelInputLimits = {
  maxImages?: number | null
  maxRequestBytes?: number | null
}

export type ModelCapabilities = {
  inputLimits?: ModelInputLimits | null
  modalities: string[]
  toolCalling: boolean
  streaming: boolean
  structuredOutput: boolean
  vision: boolean
  audio: boolean
  reasoning: boolean
  providerWebSearch?: boolean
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

export type StartupConnectionSource = {
  id: string
  apiFormat: ModelProtocol
  baseUrl: string
  auth: StartupAuth
  headerNames: string[]
}

export type ModelStartup = {
  connection?: StartupConnectionSource | null
  autoCompactWindow?: number | bigint | null
  autoCompactWindowExplicit?: boolean
}

export type RequestMetadata = {
  turnInput?: TurnInput | null
  webSearch?: boolean
  sessionId?: string | null
  runId?: string | null
  traceId?: string | null
  turnId?: string | null
  startup?: ModelStartup | null
  iosExecutionPolicies?: IosExecutionPolicy[]
  agentId?: string | null
} & import('./plugin.js').BridgeJsonObject

export type ModelSelection = {
  providerId: string
  modelId: string
  capabilitySnapshot?: ModelCapabilitySnapshot | null
  config?: import('./plugin.js').ModelConfig | null
  metadata?: RequestMetadata | null
}

export type PromptDelivery = "system" | "context" | "state"

export type PromptEntry = {
  source: string
  version: string
  body: string
  scope: PromptScope
  delivery: PromptDelivery
  order: number
}

export type PromptSourceAdoption = {
  target: PromptSourceTarget
  entry?: PromptEntry | null
  version?: number | bigint | null
}

export type PromptConfigure = {
  model?: ModelSelection | null
  sources?: PromptSourceAdoption[]
  reload?: PromptSourceTarget[]
}

export type ConfigureOutcome = "unchanged" | "adopted" | "superseded"

export type PromptConfigureError =
  | { code: "invalid_input"; message: string }
  | { code: "source_failed"; message: string }
  | { code: "closed"; message: string }
  | { code: "reloading"; message: string }
  | { code: "cancelled"; message: string }
  | { code: "commit"; message: string }

export interface Prompt {
  adoptedVersion(target: PromptSourceTarget): Promise<number | bigint | null>
  /** @throws {PromptConfigureErrorThrown} */
  configure(request: PromptConfigure): Promise<ConfigureOutcome>
}

export type GuideScope = "session" | { branch: string }

export type GuideEntry = {
  markers: string[]
  order: number
  text: string
}

export type GuideEntryError =
  | { code: "invalid_entry"; message: string }
  | { code: "duplicate_marker"; message: string }
  | { code: "too_large"; message: string }
  | { code: "closed"; message: string }

export type CacheControl = { type: "ephemeral" }

export type SystemPromptPart = { type: "text"; text: string; cache_control?: CacheControl | null }

export type SystemPrompt = string | SystemPromptPart[]

export type GuideComposeRequest = {
  branch: string
  base?: SystemPrompt | null
}

export type GuideObserveError =
  | { code: "callback"; message: string; causeCode?: string | null; causeData?: import('./plugin.js').BridgeJsonValue | null }

export interface GuideEntries {
  /** @throws {GuideEntryErrorThrown} */
  register(scope: GuideScope, entry: GuideEntry): Promise<void>
  compose(request: GuideComposeRequest): Promise<SystemPrompt>
  /** @throws {GuideObserveErrorThrown} */
  observe(request: GuideComposeRequest, callback: (arg0: SystemPrompt) => void | Promise<void>): Promise<void>
}

export type PromptText = {
  text?: string | null
}

export type PromptSettingsError = { code: "failed"; message: string } | { code: "cancelled"; message: string }

export interface PromptSettings {
  /** @throws {PromptSettingsErrorThrown} */
  base(cancelled: () => void | Promise<void>): Promise<PromptText>
  /** @throws {PromptSettingsErrorThrown} */
  summary(cancelled: () => void | Promise<void>): Promise<PromptText>
  /** @throws {PromptSettingsErrorThrown} */
  skills(cancelled: () => void | Promise<void>): Promise<PromptText>
}

export type ReplyLanguage = "en" | "zh-CN" | "zh-Hant" | "ja" | "ko" | "id" | "de" | "fr" | "es" | "pt-BR" | "pt-PT"

export type SessionLanguageReply = {
  language?: ReplyLanguage | null
  version: number | bigint
}

export type SessionLanguageChange = {
  previous?: ReplyLanguage | null
  version: number | bigint
}

export interface SessionLanguage {
  get(): Promise<SessionLanguageReply>
  set(language?: ReplyLanguage | null): Promise<SessionLanguageChange>
}

export type PromptRegistrationError =
  | { code: "duplicate"; name: string }
  | { code: "closed"; message: string }
  | { code: "fixed"; message: string }

export type PromptLoadError =
  | { code: "unknown"; name: string }
  | { code: "cancelled"; message: string }
  | { code: "closed"; message: string }
  | { code: "failed"; message: string; causeCode?: string | null; causeData?: import('./plugin.js').BridgeJsonValue | null }

export type ConfigureUpdate = {
  sources: PromptSourceTarget[]
  model?: ModelSelection | null
}

export interface PromptSources {
  /** @throws {PromptRegistrationErrorThrown} */
  register(name: string, load: (arg0: PromptSourceTarget, arg1: string) => PromptEntry | null | Promise<PromptEntry | null>): Promise<void>
  /** @throws {PromptLoadErrorThrown} */
  load(target: PromptSourceTarget, cancelled: () => void | Promise<void>): Promise<PromptEntry | null>
  cancelled(loadId: string): Promise<boolean>
  initial(): Promise<ConfigureUpdate | null>
}

export type PromptSuggestionConfig = {
  enabled: boolean
  maxChars: number
}

export type PromptSuggestionSettingsError = { code: "failed"; message: string } | { code: "cancelled"; message: string }

export interface PromptSuggestionSettings {
  /** @throws {PromptSuggestionSettingsErrorThrown} */
  read(cancelled: () => void | Promise<void>): Promise<PromptSuggestionConfig>
}

export type ResolveRequest = {
  explicit?: ModelId | null
  cwd?: string | null
  reasoningEffort?: string | null
}

export type ModelPortError =
  | { code: "invalid_request"; message: string }
  | { code: "model_unavailable"; message: string }
  | { code: "cancelled"; message: string }
  | { code: "owner_closed"; message: string }
  | { code: "failed"; message: string }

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

export type ClearAction = "clear"

export type ClearPreference = {
  action: ClearAction
}

export type PreferenceUpdate = string | ClearPreference

export type ModelPreferenceUpdate = {
  reasoningEffort?: PreferenceUpdate | null
  serviceTier?: PreferenceUpdate | null
}

export type PreferencesRequest = {
  current: ModelConfiguration
  update: ModelPreferenceUpdate
}

export type SelectableRequest = {
}

export type ModalityModelSnapshot = {
  target: ModelId
  operations: string[]
  protocol: ModelProtocol
}

export type SelectableReply = {
  models: ModelCapabilitySnapshot[]
  default?: ModelId | null
  modality?: ModalityModelSnapshot[]
}

export type Role = "user" | "assistant" | "tool_result"

export type ContentMetadata =
  | { protocol: "bedrock"; signature?: string | null }
  | { protocol: "bedrock-redacted"; data: string }
  | { protocol: "anthropic"; signature: string }
  | { protocol: "anthropic-redacted"; data: string }
  | { protocol: "gemini"; thoughtSignature: string }
  | { protocol: "xai-responses"; itemId: string; encryptedContent?: string | null }
  | { protocol: "openai-responses"; itemId: string; encryptedContent?: string | null; summaryIndex?: number | null; phase?: string | null }

export type ToolContentBlock = { type: "text"; text: string } | { type: "image"; source: ImageSource }

export type ToolContent = string | ToolContentBlock[]

export type MessagePart =
  | { type: "text"; providerMetadata?: ContentMetadata | null; text: string; startTime?: string | null; endTime?: string | null }
  | { type: "image"; source: ImageSource }
  | { type: "tool_use"; providerMetadata?: ContentMetadata | null; id: string; name: string; input: import('./plugin.js').BridgeJsonObject; startTime?: string | null }
  | { type: "tool_result"; tool_use_id: string; content: ToolContent; structuredContent?: import('./plugin.js').BridgeJsonObject | null; is_error?: boolean | null }
  | { type: "thinking"; providerMetadata?: ContentMetadata | null; thinking: string; startTime?: string | null; endTime?: string | null }

export type MessageContent = string | MessagePart[]

export type ProviderResponseOutput = {
  modelId: string
  endpoint: string
  items: import('./plugin.js').BridgeJsonObject[]
}

export type Message = {
  role: Role
  content: MessageContent
  response_output?: ProviderResponseOutput | null
}

export type ModelRequest = {
  providerId: string
  modelId: string
  capabilitySnapshot?: ModelCapabilitySnapshot | null
  messages: Message[]
  tools?: ToolDefinition[] | null
  system?: SystemPrompt | null
  config?: import('./plugin.js').ModelConfig | null
  metadata?: RequestMetadata | null
}

export type InvokeMode = "once" | "dialogue"

export type InvokeRequest = {
  request: ModelRequest
  mode: InvokeMode
}

export type ModelStopReason = "end_turn" | "tool_use" | "stop_sequence" | "max_tokens"

export type InvokeReply = {
  text: string
  stopReason: ModelStopReason
  usage?: import('./plugin.js').ProviderUsage | null
}

export type StartupTarget = {
  provider?: string | null
  modelId?: string | null
}

export type ModelPreferences = {
  reasoningEffort?: string | null
  serviceTier?: string | null
}

export type StartupConnectionInput = {
  apiFormat: ModelProtocol
  baseUrl: string
  apiKey?: string | null
  authToken?: string | null
  headers?: Record<string, string>
}

export type AutoWindow = "auto"

export type AutoCompactWindow = AutoWindow | string | number | bigint

export type StartupInput = {
  connection?: StartupConnectionInput | null
  contextWindow?: number | bigint | null
  maxOutputTokens?: number | bigint | null
  autoCompactWindow?: AutoCompactWindow | null
}

export type AdoptStartupRequest = {
  target: StartupTarget
  cwd: string
  preferences?: ModelPreferences
  input?: StartupInput
  current?: ModelConfiguration | null
  selectionScope?: string | null
}

export type AdoptStartupAdopted = {
  sessionId: string
  generation?: string | null
}

export type AutoCompactWindowElevation = {
  requested: AutoCompactWindow
  effectiveTokens: number | bigint
}

export type AdoptStartupReply = {
  model: ModelSelection
  autoCompactWindowElevation?: AutoCompactWindowElevation | null
  adopted: AdoptStartupAdopted
}

export type RetainStartupRequest = {
  sessionId: string
  generation?: string | null
  model: ModelSelection
}

export type MediaRouteRequest = {
  target: ModelId
  operation: string
}

export type RealtimeDeclaration = {
  protocol: string
  path: string
}

export type MediaRouteReply = {
  protocol: ModelProtocol
  model: string
  realtime?: RealtimeDeclaration | null
  credentialOwner: string
}

export type CredentialRequest = {
  target: ModelId
  operation: string
}

export type CredentialReply = {
  generation: string
  protocol?: ModelProtocol | null
  baseUrl?: string | null
  headers?: Record<string, string>
  bearer?: string | null
  apiKey?: string | null
}

export interface ProviderService {
  /** @throws {ModelPortErrorThrown} */
  resolve(request: ResolveRequest): Promise<ModelSelection>
  /** @throws {ModelPortErrorThrown} */
  preferences(request: PreferencesRequest): Promise<ModelSelection>
  /** @throws {ModelPortErrorThrown} */
  selectable(request: SelectableRequest): Promise<SelectableReply>
  /** @throws {ModelPortErrorThrown} */
  invoke(request: InvokeRequest, cancelled: () => void | Promise<void>): Promise<InvokeReply>
  /** @throws {ModelPortErrorThrown} */
  adoptStartup(request: AdoptStartupRequest, adopt: (arg0: ModelSelection) => AdoptStartupAdopted | Promise<AdoptStartupAdopted>): Promise<AdoptStartupReply>
  /** @throws {ModelPortErrorThrown} */
  retainStartup(request: RetainStartupRequest): Promise<void>
  /** @throws {ModelPortErrorThrown} */
  mediaRoute(request: MediaRouteRequest): Promise<MediaRouteReply>
  /** @throws {ModelPortErrorThrown} */
  credential(request: CredentialRequest): Promise<CredentialReply>
}

export type CallContext = {
  turnId: string
  requestId: string
  callId: string
}

export type ShellCommandRequest = {
  command: string
  context: CallContext
  timeoutMs: number | bigint
  runInBackground: boolean
}

export type ShellCommandError = {
  reason: string
}

export interface ShellSession {
  /** @throws {ShellCommandErrorThrown} */
  runCommand(request: ShellCommandRequest): Promise<import('./plugin.js').ToolResult>
}

export type SkillRoot = {
  plugin: string
  root: string
}

export type SkillsFaceError =
  | { code: "closed" }
  | { code: "skills_unavailable"; message: string }
  | { code: "skills_write_failed"; message: string }
  | { code: "skills_conflict"; message: string }
  | { code: "skills_sync_failed"; message: string }

export type PluginRoot = {
  plugin: string
}

export interface SkillsCatalog {
  /** @throws {SkillsFaceErrorThrown} */
  register(request: SkillRoot): Promise<import('./plugin.js').SkillIssue[]>
  /** @throws {SkillsFaceErrorThrown} */
  withdraw(request: PluginRoot): Promise<void>
  /** @throws {SkillsFaceErrorThrown} */
  plugins(): Promise<string[]>
  /** @throws {SkillsFaceErrorThrown} */
  issues(request: PluginRoot): Promise<import('./plugin.js').SkillIssue[]>
  instructions(): Promise<string | null>
}

export type SkillSummary = {
  id: string
  name: string
  description: string
  userInvocable: boolean
}

export interface SkillsBranch {
  /** @throws {SkillsFaceErrorThrown} */
  list(): Promise<SkillSummary[]>
}

export type TimelineInfo = {
  id: string
  parent?: string | null
  branch_point?: number | bigint | null
  create_anchor?: number | bigint | null
  source?: BranchSource | null
  title?: string
}

export type BranchDirectoryState = "open" | "ending" | "ended"

export type BranchDirectoryEntry = {
  info: TimelineInfo
  head: number | bigint
  state: BranchDirectoryState
  endEvent?: number | bigint | null
}

export type BranchDirectory = {
  default: string
  lines: BranchDirectoryEntry[]
}

export type TimelineQueryScope = "branch" | "chain"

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
  | { op: "text_candidate"; field: string; partition_by: string[]; terms: string[] }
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

export type TimelineQueryDirection = "ascending" | "descending"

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

export type QueryValue =
  | { kind: "missing" }
  | { kind: "value"; value: import('./plugin.js').BridgeJsonValue }
  | { kind: "elements"; values: QueryValue[] }

export type QueryCursor = {
  binding: string
  keys: QueryValue[]
}

export type QueryPage = {
  limit: number | bigint
  after?: QueryCursor | null
}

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
  title?: string
}

export type ToolOpening = {
  idleNotice: boolean
  maxOpenLines: number | bigint
}

export type CreateLine = {
  parent: string
  at: number | bigint
  options: BranchOptions
  open?: ToolOpening | null
}

export type BranchEndData = {
  source: BranchSource
  ancestor?: string | null
  final?: string | null
}

export type DirectoryDisplay = {
  entry: BranchDirectoryEntry
  purpose?: string | null
  end?: BranchEndData | null
}

export type AdoptedConfiguration = {
  configuration?: ModelConfiguration | null
  through: number | bigint
}

export interface TimelineTree {
  directory(): Promise<BranchDirectory>
  /** @throws {AgentErrorThrown} */
  line(id: string): Promise<BranchDirectoryEntry>
  /** @throws {AgentErrorThrown} */
  dispatchedHead(id: string): Promise<number | bigint>
  /** @throws {AgentErrorThrown} */
  end(id: string, source: BranchSource, finalMessage?: string | null): Promise<void>
  /** @throws {AgentErrorThrown} */
  setDefault(id: string, source: BranchSource): Promise<string>
  /** @throws {AgentErrorThrown} */
  read(line: string, query: TimelineQuery): Promise<TimelineQueryReply>
  /** @throws {AgentErrorThrown} */
  pageEnd(id: string, after: number | bigint, limit: number | bigint, through: number | bigint): Promise<number | bigint>
  /** @throws {AgentErrorThrown} */
  batchEnd(id: string, sequence: number | bigint): Promise<void>
  /** @throws {AgentErrorThrown} */
  create(line: CreateLine, cancelled: () => void | Promise<void>): Promise<string>
  /** @throws {AgentErrorThrown} */
  display(id: string): Promise<DirectoryDisplay>
  /** @throws {AgentErrorThrown} */
  endCommitted(id: string): Promise<boolean>
  /** @throws {AgentErrorThrown} */
  adoptedConfiguration(id: string, through?: number | bigint | null): Promise<AdoptedConfiguration>
}

export type LineRole = "main" | "tool" | "host" | "user"

export type BranchLineView = {
  role: LineRole
  parent?: string | null
  ending: boolean
  cursors: Record<string, number | bigint>
}

export interface BranchLine {
  /** @throws {AgentErrorThrown} */
  view(): Promise<BranchLineView>
}

export type ToolSourceRejection = {
  version: string
  reason: string
}

export type ToolSourceStatus = {
  adopted?: string | null
  rejected?: ToolSourceRejection | null
}

export type ToolSourcesState = Record<string, ToolSourceStatus>

export type ToolSourcesObserveError =
  | { code: "callback"; message: string; causeCode?: string | null; causeData?: import('./plugin.js').BridgeJsonValue | null }

export interface ToolSourcesView {
  get(): Promise<ToolSourcesState>
  /** @throws {ToolSourcesObserveErrorThrown} */
  observe(notify: (arg0: ToolSourcesState) => void | Promise<void>): Promise<void>
}

export type ForeignToolCall = {
  sessionId: string
  branchId: string
  turnId: string
  callId: string
  arguments: import('./plugin.js').BridgeJsonObject
  config: import('./plugin.js').SessionConfig
}

export type ToolRegistrationOptions = {
  concurrency?: ToolConcurrency | null
}

export type ToolError =
  | { code: "invalid"; message: string }
  | { code: "duplicate"; message: string }
  | { code: "unavailable"; message: string }
  | { code: "reloading"; message: string }
  | { code: "cancelled"; message: string }
  | { code: "execution_failed"; message: string; causeCode?: string | null; causeData?: import('./plugin.js').BridgeJsonValue | null }
  | { code: "closed"; message: string }

export type Declarations = {
  tools: ToolDefinition[]
  sources: ToolSourceVersion[]
}

export type ToolMode = "normal" | "codemode" | "shell"

export type Adoption = {
  adoption: string
}

export type Released = {
  released: boolean
}

export type RunCall = {
  adoption: string
  call: { id: string; name: string; input: { [key: string]: unknown } }
  caller: ToolExecutionContext
}

export type ResolveWrite = {
  adoption: string
  call: { id: string; name: string; input: { [key: string]: unknown } }
}

export type ClaimCalls = {
  adoption: string
  calls: { id: string; name: string; input: { [key: string]: unknown } }[]
  context: ToolExecutionContext
}

export type Claimed = {
  claimed: string[]
}

export type ReleaseClaims = {
  branchId: string
  requestId: string
  callIds: string[]
}

export interface ToolRegistry {
  /** @throws {ToolErrorThrown} */
  register(declaration: ToolDefinition, execute: (arg0: ForeignToolCall, arg1: Promise<void>) => import('./plugin.js').ToolResult | Promise<import('./plugin.js').ToolResult>, options?: ToolRegistrationOptions | null): Promise<void>
  declarations(): Promise<Declarations>
  sources(): Promise<ToolSourcesState>
  visibleDeclarations(): Promise<ToolDefinition[]>
  delegatedDeclarations(): Promise<ToolDefinition[]>
  mode(): Promise<ToolMode>
  effectiveMode(): Promise<ToolMode>
  /** @throws {ToolErrorThrown} */
  setMode(mode: ToolMode): Promise<void>
  /** @throws {ToolErrorThrown} */
  adopt(tools: ToolDefinition[], sources: ToolSourceVersion[]): Promise<Adoption>
  release(adoption: string): Promise<Released>
  /** @throws {ToolErrorThrown} */
  run(request: RunCall, cancelled: () => void | Promise<void>): Promise<import('./plugin.js').ToolResult>
  /** @throws {ToolErrorThrown} */
  resolveWrite(request: ResolveWrite, cancelled: () => void | Promise<void>): Promise<{ id: string; name: string; input: { [key: string]: unknown } }>
  /** @throws {ToolErrorThrown} */
  ordering(adoption: string, call: { id: string; name: string; input: { [key: string]: unknown } }): Promise<ToolConcurrency>
  /** @throws {ToolErrorThrown} */
  claim(request: ClaimCalls): Promise<Claimed>
  releaseClaims(request: ReleaseClaims): Promise<void>
}

export type ToolchainView = {
  bin: string
  root: string
}

export type ToolchainSourceReply = {
  toolchains: ToolchainView[]
}

export type ToolchainSourceError = { code: "failed"; message: string }

export interface ToolchainSourceHost {
  /** @throws {ToolchainSourceErrorThrown} */
  list(request: Empty): Promise<ToolchainSourceReply>
}

export type WaitCallRequest = {
  taskId?: string | null
  timeoutMs: number | bigint
}

export type WaitResult =
  | { reason: "notification"; taskIds: string[]; waitedMs: number | bigint }
  | { reason: "user_steer"; waitedMs: number | bigint }
  | { reason: "already_notified"; taskIds: string[]; waitedMs: number | bigint }
  | { reason: "timeout"; waitedMs: number | bigint }
  | { reason: "interrupted"; waitedMs: number | bigint }

export interface Wait {
  /** @throws {WaitCallErrorThrown} */
  wait(request: WaitCallRequest): Promise<WaitResult>
}

export type AdoptRequest = {
  turnId: string
  requestId: string
  callId: string
  taskId: string
  hostTaskId: string
  description: string
  title?: string | null
  outputPath: string
}

export type AdoptError = "closing" | { timeline: { reason: string } }

export type TaskError = { read: [] } | "unknown" | "closed" | "running"

export type OutputPage = {
  text: string
  bytes: number | bigint
  totalBytes: number | bigint
  nextCursor?: number | bigint | null
  truncated: boolean
}

export type OutputPageError = { read: [] } | "unknown" | "unavailable" | "closed" | "invalidLimit"

export type ExecStatus = "completed" | "failed" | "cancelled"

export type ExecEndedData = {
  task_id: string
  status: ExecStatus
  result: import('./plugin.js').ToolResult
}

export type WaitError = { read: [] } | "unknown" | "closed" | "timeout"

export interface BackgroundExec {
  /** @throws {AdoptErrorThrown} */
  adopt(request: AdoptRequest): Promise<string>
  /** @throws {TaskErrorThrown} */
  output(taskId: string): Promise<string>
  /** @throws {OutputPageErrorThrown} */
  outputPage(taskId: string, cursor: number | bigint, limit: number | bigint): Promise<OutputPage>
  /** @throws {WaitErrorThrown} */
  wait(taskId: string, timeoutMs: number | bigint): Promise<ExecEndedData>
  /** @throws {TaskErrorThrown} */
  stop(taskId: string): Promise<ExecEndedData>
}

export type PutSessionFile = {
  sessionId: string
  name: string
  content: string
}

export type StoredSessionFile = {
  fileId: string
  path: string
  bytes: number | bigint
}

export type SessionFileFailure =
  | { code: "not_found"; message: string }
  | { code: "invalid"; message: string }
  | { code: "too_large"; message: string }
  | { code: "node_unavailable"; message: string }
  | { code: "cancelled"; message: string }
  | { code: "storage"; message: string }

export type ImportSessionFile = {
  sessionId: string
  name: string
  source: string
}

export type SessionFileRef = {
  sessionId: string
  fileId: string
}

export type ReadSessionFile = {
  sessionId: string
  fileId: string
  offset: number | bigint
}

export type SessionFilePage = {
  data: string
  eof: boolean
}

export type SessionFilePath = {
  sessionId: string
  path: string
}

export type SessionFileRegistered = {
}

export type SessionFileOwns = {
  owned: boolean
}

export type SessionFileSession = {
  sessionId: string
}

export type SessionFilePaths = {
  paths: string[]
}

export interface SessionFiles {
  /** @throws {SessionFileFailureThrown} */
  put(request: PutSessionFile): Promise<StoredSessionFile>
  /** @throws {SessionFileFailureThrown} */
  import(request: ImportSessionFile): Promise<StoredSessionFile>
  /** @throws {SessionFileFailureThrown} */
  size(request: SessionFileRef): Promise<number | bigint>
  /** @throws {SessionFileFailureThrown} */
  read(request: ReadSessionFile): Promise<SessionFilePage>
  /** @throws {SessionFileFailureThrown} */
  register(request: SessionFilePath): Promise<SessionFileRegistered>
  /** @throws {SessionFileFailureThrown} */
  owns(request: SessionFilePath): Promise<SessionFileOwns>
  /** @throws {SessionFileFailureThrown} */
  ownedPaths(request: SessionFileSession): Promise<SessionFilePaths>
}

export interface Questions {
  pendingSummary(): Promise<PendingRequestSummary>
  pendingByBranch(): Promise<Record<string, PendingRequestSummary>>
}

export type BranchPhase = "loading" | "active" | "closing" | "closed"

export interface BranchLifecycle {
  endedCommitted(): Promise<number | bigint | null>
  isEnded(): Promise<boolean>
  identity(): Promise<import('./plugin.js').SessionRef>
  phase(): Promise<BranchPhase>
  activated(): Promise<boolean>
  closing(): Promise<void>
}

export type BranchRefusal =
  | "already_default"
  | "not_selectable"
  | "protected"
  | "cannot_end"
  | "not_opener"
  | "limit_reached"

export type SessionFault =
  | { invalidInput: string }
  | { inputBlocked: string }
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

export interface SessionLifecycle {
  unloading(): Promise<boolean>
  reportFault(error: SessionFault): Promise<void>
  failure(request: FaultQuery): Promise<SessionFault | null>
  activated(): Promise<boolean>
  closing(): Promise<void>
  /** @throws {ErrorThrown} */
  observeFault(listener: (arg0: SessionFault | null) => void | Promise<void>): Promise<number | bigint>
  /** @throws {AgentErrorThrown} */
  release(id: number | bigint): Promise<boolean>
}

export type DispatchSnapshot = {
  sequence: number | bigint
  failure?: SessionFault | null
}

export interface Dispatcher {
  /** @throws {AgentErrorThrown} */
  consume(name: string, keys: string[], rebuild: () => number | bigint | Promise<number | bigint>, handler: (arg0: import('./plugin.js').BranchEvent) => void | Promise<void>): Promise<void>
  /** @throws {AgentErrorThrown} */
  listen(name: string, keys: string[], handler: (arg0: import('./plugin.js').BranchEvent) => void | Promise<void>): Promise<void>
  committed(): Promise<number | bigint>
  sequence(): Promise<number | bigint>
  fail(fault: SessionFault): Promise<void>
  notify(): Promise<void>
  dispatch(): Promise<DispatchSnapshot>
  /** @throws {SessionFaultThrown} */
  reached(sequence: number | bigint): Promise<void>
}

export type PublicationState = {
  published: number | bigint
  closed: boolean
}

export interface Timeline {
  branchId(): Promise<string>
  ancestors(): Promise<[string, number | bigint][]>
  /** @throws {AgentErrorThrown} */
  append(original: { type: string; name: string; data: unknown; tags?: string[]; context_render?: boolean; context_state?: boolean }): Promise<import('./plugin.js').BranchEvent>
  /** @throws {AgentErrorThrown} */
  appendWithCreateAt(original: { type: string; name: string; data: unknown; tags?: string[]; context_render?: boolean; context_state?: boolean }, createAt: number | bigint): Promise<import('./plugin.js').BranchEvent>
  /** @throws {AgentErrorThrown} */
  appendBatchIfInputsUnchangedSince(originals: { type: string; name: string; data: unknown; tags?: string[]; context_render?: boolean; context_state?: boolean }[], inputCutoff: number | bigint): Promise<import('./plugin.js').BranchEvent[] | null>
  sequence(): Promise<number | bigint>
  committed(): Promise<number | bigint>
  hasPending(): Promise<boolean>
  failure(): Promise<SessionFault | null>
  /** @throws {AgentErrorThrown} */
  bound(through: number | bigint): Promise<number | bigint>
  /** @throws {AgentErrorThrown} */
  query(query: TimelineQuery): Promise<TimelineQueryReply>
  /** @throws {AgentErrorThrown} */
  batchEnd(sequence: number | bigint): Promise<void>
  /** @throws {AgentErrorThrown} */
  batchEndAt(sequence: number | bigint): Promise<number | bigint>
  /** @throws {AgentErrorThrown} */
  segments(through: number | bigint): Promise<[string, number | bigint][]>
  /** @throws {AgentErrorThrown} */
  saveSnapshot(snapshot: import('./plugin.js').TimelineRecoverySnapshot): Promise<void>
  publicationState(): Promise<PublicationState>
  /** @throws {SessionFaultThrown} */
  published(sequence: number | bigint): Promise<void>
}

export type PartScope = "session" | "branch"

export interface PartRegistry {
  registerDefinition(scope: PartScope, name: string, definition: import('@arcships/rutis').Plugin | ((ctx: any, config: any) => unknown) | { apply(ctx: any, config: any): unknown }): Promise<void>
}

export type SessionPhase = "loading" | "active" | "closing" | "closed"

export type AgentConfig = {
  name: string
  systemPrompt: string
  model: ModelId
}

export type SessionDescription = {
  sessionId: string
  restored: boolean
  config: import('./plugin.js').SessionConfig
  agent: AgentConfig
}

export type RouteError =
  | { noSession: string }
  | { sessionClosing: string }
  | { sessionReloading: string }
  | { sessionUnavailable: { session: string; reason: string } }
  | { noLine: { session: string; line: string } }
  | { lineEnded: { session: string; line: string } }
  | { noService: { service: string } }
  | { notDataFace: { service: string } }
  | { methodNotRoutable: { service: string; method: string } }
  | { wrongScope: { service: string; group: string } }
  | { owner: { name: string; code?: string | null; message: string; data?: import('./plugin.js').BridgeJsonValue | null; reloading: boolean } }



export interface SessionScope {
  sessionId(): Promise<string>
  phase(): Promise<SessionPhase>
  reportFault(fault: SessionFault): Promise<void>
  failure(): Promise<SessionFault | null>
  /** @throws {AgentErrorThrown} */
  keep(work: () => import('./plugin.js').BridgeJsonValue | Promise<import('./plugin.js').BridgeJsonValue>): Promise<import('./plugin.js').BridgeJsonValue>
  /** @throws {RouteErrorThrown} */
  describe(): Promise<SessionDescription>
  /** @throws {RouteErrorThrown} */
  call(call: SessionCall): Promise<import('./plugin.js').BridgeJsonValue | null>
  /** @throws {RouteErrorThrown} */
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

export interface SessionLoader {
  /** @throws {SessionInstanceErrorThrown} */
  create(definition: SessionInstanceDefinition): Promise<SessionInstance>
  /** @throws {SessionInstanceErrorThrown} */
  remove(instance: SessionInstance): Promise<void>
}

export type InputWrite = {
  event: import('./plugin.js').BranchEvent
  written: boolean
}

export type BranchStatus = {
  running: boolean
  stopping: boolean
  closed: boolean
  failure?: string | null
  turnId?: string | null
}

export interface TimelineContext {
  identity(): Promise<import('./plugin.js').SessionRef>
  sessionId(): Promise<string>
  branchId(): Promise<string>
  /** @throws {AgentErrorThrown} */
  input(data: InputMessageData): Promise<InputWrite>
  /** @throws {AgentErrorThrown} */
  inputIfHead(data: InputMessageData, head: number | bigint): Promise<import('./plugin.js').BranchEvent | null>
  /** @throws {AgentErrorThrown} */
  inputs(inputs: InputMessageData[]): Promise<import('./plugin.js').BranchEvent[]>
  /** @throws {AgentErrorThrown} */
  lookup(id: string): Promise<import('./plugin.js').BranchEvent | null>
  /** @throws {AgentErrorThrown} */
  interrupt(reason: string): Promise<number | bigint>
  /** @throws {AgentErrorThrown} */
  stop(reason: string): Promise<number | bigint>
  /** @throws {AgentErrorThrown} */
  idle(): Promise<number | bigint>
  /** @throws {AgentErrorThrown} */
  state(): Promise<BranchStatus>
  /** @throws {AgentErrorThrown} */
  waitDispatched(through: number | bigint): Promise<void>
  /** @throws {AgentErrorThrown} */
  waitPublished(sequence: number | bigint): Promise<void>
}

export type TraceStep = {
  handler: string
  result?: { type: string; name: string; data: unknown; tags?: string[]; context_render?: boolean; context_state?: boolean } | null
}

export type TimelineTrace = {
  event_id: string
  original: { type: string; name: string; data: unknown; tags?: string[]; context_render?: boolean; context_state?: boolean }
  steps: TraceStep[]
}

export type StoredEvent = {
  event: import('./plugin.js').BranchEvent
  trace?: TimelineTrace | null
  batchEnd: number | bigint
}

export type TimelineAppend = {
  sessionId: string
  branchId: string
  batchId: string
  events: StoredEvent[]
}

export type StoreFault = { invalid: string } | { closed: string } | { cancelled: string } | { storage: string }

export type TimelineSessionRequest = {
  sessionId: string
}

export type CommitNotice = {
  subscriptionId: string
  batchId: string
  branchId: string
  through: number | bigint
  failure?: StoreFault | null
}

export type CommitSubscription = {
  subscriptionId: string
}

export type CloseCommits = {
  subscriptionId: string
}

export type TimelineCreateRequest = {
  sessionId: string
  config: import('./plugin.js').SessionConfig
}

export type SaveSnapshot = {
  sessionId: string
  branchId: string
  snapshot: import('./plugin.js').TimelineRecoverySnapshot
}

export type BranchRecord = {
  id: string
  parent?: string | null
  branch_point?: number | bigint | null
  create_anchor?: number | bigint | null
  title?: string | null
}

export type StoredBranch = {
  info: BranchRecord
  sequence: number | bigint
}

export type TimelineKey = {
  sessionId: string
  branchId: string
}

export type TimelineReadSegment = {
  branchId: string
  from: number | bigint
  through: number | bigint
  storedThrough: number | bigint
  tail: import('./plugin.js').BranchEvent[]
}

export type TimelineReadScope = {
  key: TimelineKey
  through: number | bigint
  segments: TimelineReadSegment[]
}

export type Query = {
  scope: TimelineReadScope
  query: QuerySpec
  page?: QueryPage | null
}

export type QueryResult = {
  result: QueryOutput
  next?: QueryCursor | null
}

export type TimelinePositionRequest = {
  sessionId: string
  branchId: string
  sequence: number | bigint
}

export type Snapshot = {
  sessionId: string
  branchId: string
  through: number | bigint
  interpreter: string
}

export interface TimelineStoreFace {
  /** @throws {StoreFaultThrown} */
  append(request: TimelineAppend): Promise<void>
  /** @throws {StoreFaultThrown} */
  commits(request: TimelineSessionRequest, listener: (arg0: CommitNotice) => void | Promise<void>): Promise<CommitSubscription>
  /** @throws {StoreFaultThrown} */
  closeCommits(request: CloseCommits): Promise<void>
  /** @throws {StoreFaultThrown} */
  createSession(request: TimelineCreateRequest): Promise<void>
  /** @throws {StoreFaultThrown} */
  releaseSession(request: TimelineSessionRequest): Promise<void>
  /** @throws {StoreFaultThrown} */
  rollbackSession(request: TimelineSessionRequest): Promise<void>
  /** @throws {StoreFaultThrown} */
  saveSnapshot(request: SaveSnapshot): Promise<void>
  /** @throws {StoreFaultThrown} */
  sessionConfig(request: TimelineSessionRequest): Promise<import('./plugin.js').SessionConfig | null>
  /** @throws {StoreFaultThrown} */
  branches(request: TimelineSessionRequest): Promise<StoredBranch[]>
  /** @throws {StoreFaultThrown} */
  head(request: TimelineKey): Promise<number | bigint>
  /** @throws {StoreFaultThrown} */
  query(request: Query): Promise<QueryResult>
  /** @throws {StoreFaultThrown} */
  trace(request: TimelinePositionRequest): Promise<TimelineTrace | null>
  /** @throws {StoreFaultThrown} */
  batchEnd(request: TimelinePositionRequest): Promise<void>
  /** @throws {StoreFaultThrown} */
  batchEndAt(request: TimelinePositionRequest): Promise<number | bigint>
  /** @throws {StoreFaultThrown} */
  latestSnapshot(request: Snapshot): Promise<import('./plugin.js').TimelineRecoverySnapshot | null>
}

export type AvailabilityReply = {
  available: boolean
}

export type AccountError =
  | { code: "unavailable"; message: string }
  | { code: "search_failed"; message: string }
  | { code: "invalid_request"; message: string }
  | { code: "cancelled"; message: string }
  | { code: "reloading"; message: string }
  | { code: "failed"; message: string }

export type AccountView = {
  issuer: string
  subject: string
  uid?: string | null
  email?: string | null
  name?: string | null
  grantedScopes: string[]
}

export type AccountSnapshot = {
  credentialEpoch: string
  generation: number | bigint
  account?: AccountView | null
}

export type ModelStatus = "active" | "beta" | "deprecated" | "unavailable"

export type CatalogCapabilities = {
  inputLimits?: ModelInputLimits | null
  modalities: string[]
  toolCalling: boolean
  streaming: boolean
  structuredOutput: boolean
  vision: boolean
  audio: boolean
  reasoning: boolean
  providerWebSearch?: boolean
  contextWindow?: number | bigint | null
  maxOutputTokens?: number | bigint | null
  providerState?: import('./plugin.js').BridgeJsonObject | null
}

export type ModelPricing = {
  inputTokenPrice?: number | null
  outputTokenPrice?: number | null
  currency?: string | null
}

export type RateLimit = {
  requestsPerMinute?: number | bigint | null
  tokensPerMinute?: number | bigint | null
}

export type CandidateId = {
  providerId: string
  modelId: string
}

export type FilledLimit = {
  field: string
  value: number | bigint
  providerId: string
  modelId: string
  rule: string
}

export type ModelIdentification = {
  rule: string
  narrowedByDisplayName: boolean
  candidates?: CandidateId[]
  filled?: FilledLimit[]
}

export type ModelMetadata = {
  description?: string | null
  releaseDate?: string | null
  pricing?: ModelPricing | null
  rateLimit?: RateLimit | null
  reasoning?: ModelReasoning | null
  serviceTier?: ModelServiceTier | null
  metadataSource?: string | null
  matchedProviderId?: string | null
  matchedModelId?: string | null
  matchStrategy?: string | null
  matchScore?: number | null
  metadataMatchReason?: string | null
  identification?: ModelIdentification | null
  capabilityOverrideFields?: string[]
  raw?: import('./plugin.js').BridgeJsonObject
}

export type ModelEntry = {
  modelId: string
  displayName: string
  status: ModelStatus
  capabilities: CatalogCapabilities
  modelGuidePrompt?: string | null
  metadata?: ModelMetadata | null
  normalizedOverride?: boolean
}

export type ManagedModel = {
  entry: ModelEntry
  protocol: ModelProtocol
  unavailableReason?: string | null
  zdr: boolean
}

export type CatalogReply = {
  account: AccountSnapshot
  models: ManagedModel[]
}

export type CredentialRequest2 = {
  providerId: string
  modelId: string
}

export type CredentialReply2 = {
  generation: string
  protocol: ModelProtocol
  baseUrl: string
  headers: Record<string, string>
  bearer: string
  account: AccountSnapshot
}

export type RejectedRequest = {
  generation: string
}

export type WebSearchRequest = {
  query: string
  count: number
}

export type WebSearchHit = {
  title: string
  url: string
  snippet: string
  publishedAt?: string | null
}

export type WebSearchResponse = {
  results: WebSearchHit[]
}

export type TitleRequest = {
  providerId: string
  text: string
}

export type TitleUnavailableReason =
  | "unsupported_provider"
  | "account_unavailable"
  | "disabled"
  | "not_entitled"
  | "quota_exhausted"
  | "service_reloading"

export type TitleReply =
  | { kind: "generated"; title: string }
  | { kind: "unavailable"; reason: TitleUnavailableReason }
  | { kind: "failed" }
  | { kind: "cancelled" }

export interface DimAccount {
  /** @throws {AccountErrorThrown} */
  availability(): Promise<AvailabilityReply>
  /** @throws {AccountErrorThrown} */
  subscribe(cancelled: () => void | Promise<void>): Promise<AvailabilityReply>
  /** @throws {AccountErrorThrown} */
  catalog(cancelled: () => void | Promise<void>): Promise<CatalogReply>
  /** @throws {AccountErrorThrown} */
  credential(request: CredentialRequest2, cancelled: () => void | Promise<void>): Promise<CredentialReply2>
  /** @throws {AccountErrorThrown} */
  rejected(request: RejectedRequest, cancelled: () => void | Promise<void>): Promise<void>
  /** @throws {AccountErrorThrown} */
  search(request: WebSearchRequest, cancelled: () => void | Promise<void>): Promise<WebSearchResponse>
  /** @throws {AccountErrorThrown} */
  title(request: TitleRequest, cancelled: () => void | Promise<void>): Promise<TitleReply>
}

export type SessionRef = {
  sessionId: string
  branchId: string
}

export type PermissionState = {
  version: number | bigint
  policy: import('./plugin.js').PermissionPolicy
}

export type SessionsError =
  | { code: "rejected"; message: string }
  | { code: "no_session"; message: string }
  | { code: "session_closing"; message: string }
  | { code: "session_reloading"; message: string }
  | { code: "session_unavailable"; message: string; reason: string }
  | { code: "no_line"; message: string; line: string }
  | { code: "no_service"; message: string; service: string }
  | { code: "not_data_face"; message: string; service: string }
  | { code: "method_not_routable"; message: string; service: string; method: string }
  | { code: "wrong_scope"; message: string; service: string; group: string }
  | { code: "routed"; name: string; owner_code?: string | null; message: string; data?: import('./plugin.js').BridgeJsonValue | null; retryable: boolean }
  | { code: "agent_unknown"; message: string }
  | { code: "session_closed"; message: string }
  | { code: "branch_missing"; message: string }
  | { code: "branch_ended"; message: string }
  | { code: "reloading"; message: string }
  | { code: "future_sequence"; message: string }
  | { code: "ambiguous"; message: string }
  | { code: "publication_unknown"; message: string }
  | { code: "failed"; message: string }

export interface SessionPermissions {
  /** @throws {SessionsErrorThrown} */
  permission(request: SessionRef): Promise<PermissionState>
}

export type LaunchOrigin = "automation"

export type CreateWorktree = {
  base?: string | null
  branch?: string | null
}

export type LaunchRequest = {
  launchId?: string | null
  agent?: string | null
  cwd: string
  model?: ModelId | null
  reasoningEffort?: string | null
  policy?: import('./plugin.js').PermissionPolicy | null
  starter?: SessionRef | null
  origin?: LaunchOrigin | null
  title?: string | null
  tools?: string[] | null
  skills?: string[] | null
  worktree?: CreateWorktree | null
}

export type SessionsFailure = {
  retryable: boolean
} & SessionsError

export type SessionsReply<T> = {
  ok: boolean
  value?: T | null
  error?: SessionsFailure | null
}

export type CreatedWorktreeReply = {
  taskId: string
  root: string
  cwd: string
  repository: string
  sourceCwd?: string | null
  base: string
  branch: string
}

export type LaunchReply = {
  sessionId: string
  policy: import('./plugin.js').PermissionPolicy
  worktree?: CreatedWorktreeReply | null
}

export type LaunchModelRequest = {
  cwd: string
  agent?: string | null
  model?: ModelId | null
  reasoningEffort?: string | null
}

export type SessionRequest = {
  sessionId: string
}

export type ExistsReply = {
  exists: boolean
}

export type Empty2 = {
}

export type DefaultBranchReply = {
  defaultBranchId: string
}

export type HistoryRequest = {
  sessionId: string
  branchId: string
  after?: number | bigint | null
  through?: number | bigint | null
  atLeast?: number | bigint | null
  limit?: number | bigint | null
}

export type HistoryPage = {
  through: number | bigint
  events: import('./plugin.js').BranchEvent[]
}

export type CallRequest = {
  sessionId: string
  lineId?: string | null
  service: string
  method: string
  args?: import('./plugin.js').BridgeJsonValue[]
}

export interface Sessions {
  launch(request: LaunchRequest): Promise<SessionsReply<LaunchReply>>
  validateLaunchModel(request: LaunchModelRequest): Promise<SessionsReply<null>>
  exists(request: SessionRequest): Promise<SessionsReply<ExistsReply>>
  delete(request: SessionRequest): Promise<SessionsReply<Empty2>>
  permissionDefaults(request: Empty2): Promise<SessionsReply<import('./plugin.js').PermissionPolicy>>
  defaultBranchId(request: SessionRequest): Promise<SessionsReply<DefaultBranchReply>>
  history(request: HistoryRequest): Promise<SessionsReply<HistoryPage>>
  call(request: CallRequest): Promise<SessionsReply<import('./plugin.js').BridgeJsonValue>>
}

export type AgentDescriptionsReply = {
  leader?: string | null
  member?: string | null
}

export type DestinationRequest = {
  memberSessionId: string
}

export type ApprovalDestination = {
  branchId: string
  delegationId: string
  agentId: string
  interactive: boolean
  approvalTools: boolean
}

export interface CollaborationSession {
  agentDescriptions(): Promise<AgentDescriptionsReply>
  approvalDestination(request: DestinationRequest): Promise<ApprovalDestination | null>
}

export type NotifyRequest = {
  connectionId: string
  callId: string
  method: string
  params?: import('./plugin.js').BridgeJsonObject
}

export type CallChannelError =
  | { code: "undeclared"; message: string }
  | { code: "gone"; message: string }
  | { code: "too_large"; message: string }

export type ClosedRequest = {
  connectionId: string
}

/** Process service `callChannel` for connection-bound notifications and close waiting. */
export interface CallChannel {
  /**
   * Sends one notification to the calling row's connection after `request.callId`'s reply.
   * @throws {CallChannelErrorThrown}
   */
  notify(request: NotifyRequest): Promise<void>
  /**
   * Resolves when the connection closes or its admitting RPC load unloads,
   * or immediately if it is already closed.
   */
  closed(request: ClosedRequest): Promise<void>
}

export type ProcessActivityError =
  | { code: "paused"; message: string }
  | { code: "cancelled"; message: string }
  | { code: "work_failed"; message: string; causeCode?: string | null; causeData?: import('./plugin.js').BridgeJsonValue | null }

export type ShutdownRequest = {
  force?: boolean
}

export type ShutdownReply = {
  success: boolean
}

export type ShutdownError = { code: "conflict"; message: string }

export type ProcessFault = {
  code: string
  message: string
}

export interface ProcessActivity {
  activated(): Promise<boolean>
  closing(): Promise<void>
  /**
   * Holds process admission while `work` runs and releases it on return,
   * failure, panic, caller drop, or row unload. A paused or closing process
   * rejects with `paused` without invoking `work`.
   * @throws {ProcessActivityErrorThrown}
   */
  keep(work: () => import('./plugin.js').BridgeJsonValue | Promise<import('./plugin.js').BridgeJsonValue>): Promise<import('./plugin.js').BridgeJsonValue>
  holds(): Promise<number | bigint>
  /** @throws {ShutdownErrorThrown} */
  shutdown(request: ShutdownRequest): Promise<ShutdownReply>
  fault(fault: ProcessFault): Promise<void>
}

export type RegisterHooksPlugin = {
  plugin: string
  dir: string
  document: import('./plugin.js').BridgeJsonValue
}

export type HooksFaceError =
  | { code: "unknown_source"; message: string }
  | { code: "invalid"; message: string }
  | { code: "invalid_scope"; message: string }
  | { code: "invalid_document"; message: string; reason?: string | null }
  | { code: "user_only"; message: string }
  | { code: "conflict"; message: string }
  | { code: "unsynced"; message: string }
  | { code: "closed"; message: string }
  | { code: "cancelled"; message: string }
  | { code: "storage"; message: string }

export type HooksPluginRequest = {
  plugin: string
}

export type HookRefusal = {
  detail: string
  reason?: string | null
}

export type HookSourcesRequest = {
  cwd: string
}

export type HookSourcesSnapshot = {
  sources: import('./plugin.js').HookSourceSnapshot[]
}

export interface HooksService {
  /** @throws {HooksFaceErrorThrown} */
  register(request: RegisterHooksPlugin): Promise<void>
  /** @throws {HooksFaceErrorThrown} */
  withdraw(request: HooksPluginRequest): Promise<void>
  /** @throws {HooksFaceErrorThrown} */
  plugins(): Promise<string[]>
  refusal(request: HooksPluginRequest): Promise<HookRefusal | null>
  /** @throws {HooksFaceErrorThrown} */
  sources(request: HookSourcesRequest): Promise<HookSourcesSnapshot>
}

export type RegisterMcpPlugin = {
  plugin: string
  dir: string
  document: import('./plugin.js').BridgeJsonValue
}

export type McpFaceError =
  | { code: "mcp_invalid_config"; message: string; reason?: string | null }
  | { code: "mcp_settings_conflict"; message: string }
  | { code: "mcp_settings_read"; message: string }
  | { code: "service_reloading" }
  | { code: "operation_interrupted"; message: string }
  | { code: "mcp_unavailable"; message: string }

export type McpPluginRequest = {
  plugin: string
}

export interface McpService {
  /** @throws {McpFaceErrorThrown} */
  register(request: RegisterMcpPlugin): Promise<void>
  /** @throws {McpFaceErrorThrown} */
  withdraw(request: McpPluginRequest): Promise<void>
  /** @throws {McpFaceErrorThrown} */
  plugins(): Promise<string[]>
  refusal(request: McpPluginRequest): Promise<[string, string | null] | null>
}

export type McpSourceState =
  | { state: "disabled" }
  | { state: "connecting" }
  | { state: "ready"; version: string }
  | { state: "failed"; message: string }
  | { state: "disconnected"; message: string }
  | { state: "authRequired"; expired: boolean }

export type McpSessionState = {
  servers: Record<string, McpSourceState>
  catalogError?: string | null
  closed: boolean
}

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

export type McpAppCallResult = {
  content: ToolContent
  structuredContent?: import('./plugin.js').BridgeJsonObject | null
  isError?: boolean | null
  meta?: import('./plugin.js').BridgeJsonObject | null
}

export interface McpSession {
  state(): Promise<McpSessionState>
  /** @throws {McpErrorThrown} */
  refresh(): Promise<void>
  /** @throws {McpAppErrorThrown} */
  widget(published: string): Promise<McpWidgetResult>
  /** @throws {McpAppErrorThrown} */
  call(server: string, tool: string, arguments: import('./plugin.js').BridgeJsonObject): Promise<McpAppCallResult>
}

export interface ManagementMethods {
  /** @throws {MethodRegistrationErrorThrown} */
  register(namespace: string, declarations: MethodDecl[], call: (arg0: ForeignMethodCall) => ForeignMethodReply | Promise<ForeignMethodReply>): Promise<void>
  cancelled(callId: string): Promise<boolean>
  progress(callId: string, data: import('./plugin.js').BridgeJsonValue): Promise<void>
  holds(name: string): Promise<boolean>
  listed(): Promise<MethodListed[]>
}

export type WithLock = {
  name: string
}

export type WithLockChange = {
  text?: string | null
  value: import('./plugin.js').BridgeJsonValue
}

export type PluginFileError =
  | { code: "closed" }
  | { code: "cancelled" }
  | { code: "invalid_path" }
  | { code: "invalid_data" }
  | { code: "rejected"; message: { reason: string; message: string } }
  | { code: "unsynced"; message: string }
  | { code: "io"; message: string }

export type Read = {
  name: string
  offset: number | bigint
  length: number | bigint
}

export type ReadReply2 = {
  data?: Bytes | null
  size: number | bigint
  eof: boolean
}

export type NameRequest = {
  name: string
}

export type WriteRequestBytes = {
  name: string
  bytes: Bytes
}

export type ListRequest = {
  prefix: string
}

export type PluginFileEntry = {
  name: string
  kind: EntryKind
}

export interface PluginFiles {
  /** @throws {PluginFileErrorThrown} */
  withLock(request: WithLock, change: (arg0: string | null) => WithLockChange | null | Promise<WithLockChange | null>): Promise<import('./plugin.js').BridgeJsonValue>
  /** @throws {PluginFileErrorThrown} */
  read(request: Read): Promise<ReadReply2>
  /** @throws {PluginFileErrorThrown} */
  readBytes(request: NameRequest): Promise<Bytes | null>
  /** @throws {PluginFileErrorThrown} */
  replaceBytes(request: WriteRequestBytes): Promise<void>
  /** @throws {PluginFileErrorThrown} */
  write(request: NameRequest, source: () => Bytes | null | Promise<Bytes | null>): Promise<void>
  /** @throws {PluginFileErrorThrown} */
  createDirectory(request: NameRequest): Promise<string>
  /** @throws {PluginFileErrorThrown} */
  list(request: ListRequest): Promise<PluginFileEntry[]>
  /** @throws {PluginFileErrorThrown} */
  remove(request: NameRequest): Promise<void>
}

export type SourceDeclaration = {
  source: string
  userFile: string
  projectFile?: string | null
  schema: import('./plugin.js').BridgeJsonValue
  userOnly?: string[]
}

export type SourceId = {
  instance: string
  source: string
}

export type SettingsFaceError =
  | { code: "invalid" }
  | { code: "unknown_source" }
  | { code: "invalid_scope"; message: string }
  | { code: "invalid_document"; message: string }
  | { code: "user_only"; pointer: string }
  | { code: "conflict" }
  | { code: "rejected"; reason: string; message: string }
  | { code: "unsynced"; message: string }
  | { code: "storage"; message: string }
  | { code: "closed" }
  | { code: "cancelled" }

export type SettingsScope = "user" | { project: number | bigint }

export type ReadSettings = {
  source: SourceId
  scope: SettingsScope
}

export type Change = {
  source: SourceId
  scope: SettingsScope
}

export type ReadUser = {
  source: string
  scope: SettingsScope
}

export type SettingsSnapshot<D> = {
  revision: string
  document: D
}

export type ReplaceUser = {
  source: string
  scope: SettingsScope
  expectedRevision: string
  document: import('./plugin.js').BridgeJsonValue
}

export type AgentDocument = {
  document: import('./plugin.js').BridgeJsonValue
  writeOnly: string[]
}

export type AgentSet = {
  source: string
  scope: SettingsScope
  pointer: string
  value: import('./plugin.js').BridgeJsonValue
}

export type DeclaredSources = {
  instance?: string | null
}

export type DeclaredSource = {
  id: SourceId
  schema: import('./plugin.js').BridgeJsonValue
  project: boolean
  userOnly: string[]
  writeOnlyHint: boolean
}

export type AuthorizeProject = {
  cwd: string
}

export type ProjectAuthorized = {
  root: number | bigint
  cwd: string
}

export interface Settings {
  /** @throws {SettingsFaceErrorThrown} */
  register(declaration: SourceDeclaration): Promise<SourceId>
  /** @throws {SettingsFaceErrorThrown} */
  read(request: ReadSettings, cancelled: () => void | Promise<void>): Promise<import('./plugin.js').BridgeJsonValue>
  /** @throws {SettingsFaceErrorThrown} */
  change(request: Change, change: (arg0: import('./plugin.js').BridgeJsonValue) => import('./plugin.js').BridgeJsonValue | Promise<import('./plugin.js').BridgeJsonValue>, cancelled: () => void | Promise<void>): Promise<import('./plugin.js').BridgeJsonValue>
  /** @throws {SettingsFaceErrorThrown} */
  readUser(request: ReadUser, cancelled: () => void | Promise<void>): Promise<SettingsSnapshot<import('./plugin.js').BridgeJsonValue>>
  /** @throws {SettingsFaceErrorThrown} */
  replaceUser(request: ReplaceUser, cancelled: () => void | Promise<void>): Promise<SettingsSnapshot<import('./plugin.js').BridgeJsonValue>>
  /** @throws {SettingsFaceErrorThrown} */
  agentRead(request: ReadUser, cancelled: () => void | Promise<void>): Promise<AgentDocument>
  /** @throws {SettingsFaceErrorThrown} */
  agentSet(request: AgentSet, cancelled: () => void | Promise<void>): Promise<AgentDocument>
  declaredSources(request: DeclaredSources): Promise<DeclaredSource[]>
  /** @throws {SettingsFaceErrorThrown} */
  authorizeProject(request: AuthorizeProject, cancelled: () => void | Promise<void>): Promise<number | bigint>
  authorizedProjects(): Promise<ProjectAuthorized[]>
}

export type CatalogResult = {
  sessions: import('./plugin.js').StoreSessionSummary[]
  nextCursor?: string | null
}

export type TitleSource = "auto" | "manual"

export type Title = {
  text: string
  source: TitleSource
}

export type SessionMetadata = {
  revision: number | bigint
  title?: Title | null
}

export type MetadataError = "conflict" | "not_found" | { storage: string }

export type GrantKind = "file" | "dir"

export type GrantMode = "read" | "write"

export type SessionGrant = {
  path: string
  kind: GrantKind
  mode: GrantMode
}

export type SessionOrigin = "client" | "acp" | "internal" | "unknown" | "automation"

export type WorktreeDirectory = {
  repository: string
  root: string
}

export type PreparedWorktree = {
  directory: WorktreeDirectory
  subtree: string
  source: string
}

export type WorktreeDirectoryRecord = {
  directory: WorktreeDirectory
  lastUsedAtMs?: number | bigint | null
}

export type WorktreeUsage = {
  sessionId: string
  subtree: string
}

export type WorktreeOrigin = {
  sessionId: string
  repository: string
  root: string
  source: string
}

export interface SessionStore {
  /** @throws {AgentErrorThrown} */
  catalog(request: import('./plugin.js').StoreCatalogRequest, agent: string | null, version: number, hosts: string[], closed: string[], cancelled: () => void | Promise<void>): Promise<CatalogResult>
  /** @throws {AgentErrorThrown} */
  sessionConfig(sessionId: string): Promise<import('./plugin.js').SessionConfig | null>
  /** @throws {AgentErrorThrown} */
  query(scope: TimelineReadScope, query: QuerySpec, page?: QueryPage | null): Promise<QueryResult>
  /** @throws {MetadataErrorThrown} */
  metadata(sessionId: string): Promise<SessionMetadata>
  /** @throws {MetadataErrorThrown} */
  setTitle(sessionId: string, expectedRevision: number | bigint, title?: Title | null): Promise<number | bigint>
  /** @throws {AgentErrorThrown} */
  addGrant(sessionId: string, path: string, kind: GrantKind, mode: GrantMode): Promise<void>
  /** @throws {AgentErrorThrown} */
  removeGrant(sessionId: string, path: string): Promise<void>
  /** @throws {AgentErrorThrown} */
  setSessionLanguage(sessionId: string, language?: ReplyLanguage | null): Promise<void>
  /** @throws {AgentErrorThrown} */
  grants(sessionId: string): Promise<SessionGrant[]>
  /** @throws {AgentErrorThrown} */
  creationRecord(sessionId: string): Promise<[SessionOrigin, string | null]>
  /** @throws {AgentErrorThrown} */
  owner(id: string): Promise<string | null>
  /** @throws {AgentErrorThrown} */
  hasRecords(id: string): Promise<boolean>
  /** @throws {AgentErrorThrown} */
  deleteSession(id: string): Promise<boolean>
  /** @throws {AgentErrorThrown} */
  forkSession(source: string, fork: string, at: number | bigint, config: string): Promise<void>
  /** @throws {AgentErrorThrown} */
  sessionConfigText(sessionId: string): Promise<string | null>
  /** @throws {AgentErrorThrown} */
  createOwnedSession(sessionId: string, config: import('./plugin.js').SessionConfig, agentId: string, protocolVersion: number, leader: string | null, origin: SessionOrigin, worktree?: PreparedWorktree | null): Promise<void>
  /** @throws {AgentErrorThrown} */
  associateWorktree(sessionId: string, directory: WorktreeDirectory, subtree: string): Promise<void>
  /** @throws {AgentErrorThrown} */
  worktreeDirectories(): Promise<WorktreeDirectoryRecord[]>
  /** @throws {AgentErrorThrown} */
  sessionsUnderWorkspace(root: string): Promise<string[]>
  /** @throws {AgentErrorThrown} */
  removeWorktreeDirectory(directory: WorktreeDirectory): Promise<boolean>
  /** @throws {AgentErrorThrown} */
  removeWorktree(directory: WorktreeDirectory, remove: (arg0: string) => void | Promise<void>): Promise<boolean>
  /** @throws {AgentErrorThrown} */
  removeUnregisteredDirectory(path: string, remove: (arg0: string) => void | Promise<void>): Promise<boolean>
  /** @throws {AgentErrorThrown} */
  worktreeUsages(directory: WorktreeDirectory): Promise<WorktreeUsage[]>
  /** @throws {AgentErrorThrown} */
  worktreeOrigins(sessions: string[], cancelled: () => void | Promise<void>): Promise<WorktreeOrigin[]>
}

export type BoundAddresses = {
  unixPath?: string | null
  pipeName?: string | null
  websocketAddress?: string | null
}

export type ListenAddressesError = { code: "invalid_path"; message: string }

export interface ListenAddresses {
  /** @throws {ListenAddressesErrorThrown} */
  read(): Promise<BoundAddresses>
}

export type PluginRequest = {
  plugin: string
}

export type PanelTitle = {
  default: string
  translations?: Record<string, string>
}

export type MethodScope = "session" | "branch"

export type Method = {
  name: string
  scope: MethodScope
}

export type Panel = {
  id: string
  title: PanelTitle
  icon?: string | null
  entry: string
  placement: string
  requires: string[]
  methods: Method[]
}

export type Extension = {
  pluginName: string
  generation: string
  panels: Panel[]
}

export type Unavailable = {
  pluginName: string
  message: string
}

export type Directory = {
  revision: number | bigint
  extensions: Extension[]
  errors: Unavailable[]
}

export type Package =
  | { kind: "supported"; root: string; panels: Panel[] }
  | { kind: "unsupported"; version: number | bigint }
  | { kind: "rejected"; message: string }

export type RegisterRequest = {
  plugin: string
  name: string
  package?: Package | null
}

export type UiExtensionsError =
  | { code: "invalid_params"; message: string }
  | { code: "closed"; message: string }
  | { code: "unsupported_version"; version: number | bigint; message: string }
  | { code: "rejected"; message: string }
  | { code: "resource_gone"; message: string }
  | { code: "resource_unavailable"; message: string }

export type ExtensionResourceRequest = {
  generation: string
  path: string
}

export type ResourceStat = {
  total: number | bigint
  mediaType: string
  attachment: boolean
}

export type ExtensionPageRequest = {
  generation: string
  path: string
  offset?: number | bigint | null
  limit?: number | bigint | null
}

export type ResourcePage = {
  offset: number | bigint
  bytes: number | bigint
  total: number | bigint
  mediaType: string
  data: string
}

export interface UiExtensions {
  plugins(): Promise<string[]>
  refusal(request: PluginRequest): Promise<string | null>
  directory(): Promise<Directory>
  /** @throws {UiExtensionsErrorThrown} */
  register(request: RegisterRequest): Promise<void>
  withdraw(request: PluginRequest): Promise<void>
  /** @throws {UiExtensionsErrorThrown} */
  stat(request: ExtensionResourceRequest): Promise<ResourceStat>
  /** @throws {UiExtensionsErrorThrown} */
  read(request: ExtensionPageRequest): Promise<ResourcePage>
}

export type PublishFile = {
  path: string
  mediaType: string
}

export type ResourceRef = {
  sessionId: string
  id: string
}

export type ResourceError =
  | { code: "invalid_params"; message: string }
  | { code: "resource_gone"; message: string }
  | { code: "resource_unavailable"; message: string }
  | { code: "resource_closed"; message: string }

export type ResourceRequest = {
  id: string
}

export type ResourcePageRequest = {
  id: string
  offset?: number | bigint | null
  limit?: number | bigint | null
}

export interface UiResources {
  /** @throws {ResourceErrorThrown} */
  publishFile(request: PublishFile): Promise<ResourceRef>
  /** @throws {ResourceErrorThrown} */
  withdraw(reference: ResourceRef): Promise<void>
  /** @throws {ResourceErrorThrown} */
  stat(request: ResourceRequest): Promise<ResourceStat>
  /** @throws {ResourceErrorThrown} */
  read(request: ResourcePageRequest): Promise<ResourcePage>
}

export type RunProgram = {
  outerCallId: string
  code: string
  context: ToolExecutionContext
}

export type CodeModeError =
  | { code: "invalid_input"; message: string }
  | { code: "closed"; message: string }
  | { code: "cancelled"; message: string }
  | { code: "runtime"; message: string }

export interface CodeModeLine {
  /** @throws {CodeModeErrorThrown} */
  run(request: RunProgram): Promise<import('./plugin.js').ToolResult>
}

export type CodeModeSlotsError =
  | { code: "closed"; message: string }
  | { code: "cancelled"; message: string }
  | { code: "work_failed"; message: string; causeCode?: string | null; causeData?: import('./plugin.js').BridgeJsonValue | null }

export interface CodeModeSlots {
  /** @throws {CodeModeSlotsErrorThrown} */
  run(work: () => import('./plugin.js').BridgeJsonValue | Promise<import('./plugin.js').BridgeJsonValue>, cancelled: () => void | Promise<void>): Promise<import('./plugin.js').BridgeJsonValue>
}

/** What a method returning `Err(AccountError)` throws. */
export type AccountErrorThrown = RustError<"AccountError", "unavailable" | "search_failed" | "invalid_request" | "cancelled" | "reloading" | "failed", AccountError>

/** What a method returning `Err(AdmitError)` throws. */
export type AdmitErrorThrown = RustError<"AdmitError", "denied" | "cancelled" | "closed", AdmitError>

/** What a method returning `Err(AdoptError)` throws. */
export type AdoptErrorThrown = RustError<"AdoptError", "closing" | "timeline", AdoptError>

/** What a method returning `Err(AgentError)` throws. */
export type AgentErrorThrown = RustError<"AgentError", "InvalidInput" | "InUse" | "Closed" | "UnknownBranch" | "InputBlocked" | "BranchEnded" | "BranchRefused" | "Storage" | "StorageBusy" | "PublicationUnknown" | "Build" | "Cancelled" | "Reloading" | "AmbiguousSubmission" | "PartialSubmission" | "Fault" | "Framework" | "Multiple", undefined>

/** What a method returning `Err(CallChannelError)` throws. */
export type CallChannelErrorThrown = RustError<"CallChannelError", "undeclared" | "gone" | "too_large", CallChannelError>

/** What a method returning `Err(CodeModeError)` throws. */
export type CodeModeErrorThrown = RustError<"CodeModeError", "invalid_input" | "closed" | "cancelled" | "runtime", CodeModeError>

/** What a method returning `Err(CodeModeSlotsError)` throws. */
export type CodeModeSlotsErrorThrown = RustError<"CodeModeSlotsError", "closed" | "cancelled" | "work_failed", CodeModeSlotsError>

/** What a method returning `Err(ContextUsageError)` throws. */
export type ContextUsageErrorThrown = RustError<"ContextUsageError", "not_configured" | "not_ready" | "model" | "read" | "closed" | "reloading", ContextUsageError>

/** What a method returning `Err(DecideError)` throws. */
export type DecideErrorThrown = RustError<"DecideError", "unknown" | "cancelled" | "closed", DecideError>

/** What a method returning `Err(DecisionError)` throws. */
export type DecisionErrorThrown = RustError<"DecisionError", "cancelled" | "closed", DecisionError>

/** What a method returning `Err(Error)` throws. */
export type ErrorThrown = RustError<"Error", string, undefined>

/** What a method returning `Err(ExecShellSettingsError)` throws. */
export type ExecShellSettingsErrorThrown = RustError<"ExecShellSettingsError", "invalid" | "conflict" | "unavailable" | "storage", ExecShellSettingsError>

/** What a method returning `Err(ExecutionSettingsError)` throws. */
export type ExecutionSettingsErrorThrown = RustError<"ExecutionSettingsError", "failed" | "cancelled", ExecutionSettingsError>

/** What a method returning `Err(FileError)` throws. */
export type FileErrorThrown = RustError<"FileError", "invalid" | "missing_parent" | "too_large" | "rejected" | "io" | "unsynced" | "cancelled" | "closed", FileError>

/** What a method returning `Err(GuideEntryError)` throws. */
export type GuideEntryErrorThrown = RustError<"GuideEntryError", "invalid_entry" | "duplicate_marker" | "too_large" | "closed", GuideEntryError>

/** What a method returning `Err(GuideObserveError)` throws. */
export type GuideObserveErrorThrown = RustError<"GuideObserveError", "callback", GuideObserveError>

/** What a method returning `Err(HooksFaceError)` throws. */
export type HooksFaceErrorThrown = RustError<"HooksFaceError", "unknown_source" | "invalid" | "invalid_scope" | "invalid_document" | "user_only" | "conflict" | "unsynced" | "closed" | "cancelled" | "storage", HooksFaceError>

/** What a method returning `Err(HostError)` throws. */
export type HostErrorThrown = RustError<"HostError", "Failed" | "Cancelled", undefined>

/** What a method returning `Err(HostPlatformError)` throws. */
export type HostPlatformErrorThrown = RustError<"HostPlatformError", "invalid" | "invalid_path" | "timed_out" | "output_limit" | "task_unknown" | "task_exists" | "task_running" | "task_ended" | "output_unavailable" | "cancelled" | "closed" | "io" | "isolation_config_invalid" | "isolation_unavailable" | "exec_shell_config_invalid" | "exec_shell_unavailable" | "exec_shell_cwd_unsupported" | "cwd_not_found" | "exec_shell_path_mapping_failed" | "failed", HostPlatformError>

/** What a method returning `Err(ListenAddressesError)` throws. */
export type ListenAddressesErrorThrown = RustError<"ListenAddressesError", "invalid_path", ListenAddressesError>

/** What a method returning `Err(LoopOperationError)` throws. */
export type LoopOperationErrorThrown = RustError<"LoopOperationError", "closed" | "reloading" | "commit", LoopOperationError>

/** What a method returning `Err(McpAppError)` throws. */
export type McpAppErrorThrown = RustError<"McpAppError", "Absent" | "Unsupported" | "NotCallable" | "UnknownServer" | "Unavailable" | "Refused" | "Unknown", undefined>

/** What a method returning `Err(McpError)` throws. */
export type McpErrorThrown = RustError<"McpError", "Settings" | "InvalidId" | "UnknownServer" | "InvalidEntry" | "MoveConflict" | "MovePartial" | "CredentialsAreUserScoped" | "StaleSecretRecord" | "ImportConflict" | "ImportPartial" | "Disabled" | "Unavailable" | "Server" | "Auth" | "Closed" | "Cancelled" | "Worker", undefined>

/** What a method returning `Err(McpFaceError)` throws. */
export type McpFaceErrorThrown = RustError<"McpFaceError", "mcp_invalid_config" | "mcp_settings_conflict" | "mcp_settings_read" | "service_reloading" | "operation_interrupted" | "mcp_unavailable", McpFaceError>

/** What a method returning `Err(MetadataError)` throws. */
export type MetadataErrorThrown = RustError<"MetadataError", "conflict" | "not_found" | "storage", MetadataError>

/** What a method returning `Err(MethodRegistrationError)` throws. */
export type MethodRegistrationErrorThrown = RustError<"MethodRegistrationError", "invalid" | "reserved" | "duplicate" | "closed", MethodRegistrationError>

/** What a method returning `Err(ModelPortError)` throws. */
export type ModelPortErrorThrown = RustError<"ModelPortError", "invalid_request" | "model_unavailable" | "cancelled" | "owner_closed" | "failed", ModelPortError>

/** What a method returning `Err(OutputPageError)` throws. */
export type OutputPageErrorThrown = RustError<"OutputPageError", "read" | "unknown" | "unavailable" | "closed" | "invalidLimit", OutputPageError>

/** What a method returning `Err(PermissionRulesError)` throws. */
export type PermissionRulesErrorThrown = RustError<"PermissionRulesError", "failed" | "cancelled", PermissionRulesError>

/** What a method returning `Err(PermissionUpdateError)` throws. */
export type PermissionUpdateErrorThrown = RustError<"PermissionUpdateError", "conflict" | "closed" | "failed", PermissionUpdateError>

/** What a method returning `Err(PluginFileError)` throws. */
export type PluginFileErrorThrown = RustError<"PluginFileError", "closed" | "cancelled" | "invalid_path" | "invalid_data" | "rejected" | "unsynced" | "io", PluginFileError>

/** What a method returning `Err(ProcessActivityError)` throws. */
export type ProcessActivityErrorThrown = RustError<"ProcessActivityError", "paused" | "cancelled" | "work_failed", ProcessActivityError>

/** What a method returning `Err(PromptConfigureError)` throws. */
export type PromptConfigureErrorThrown = RustError<"PromptConfigureError", "invalid_input" | "source_failed" | "closed" | "reloading" | "cancelled" | "commit", PromptConfigureError>

/** What a method returning `Err(PromptLoadError)` throws. */
export type PromptLoadErrorThrown = RustError<"PromptLoadError", "unknown" | "cancelled" | "closed" | "failed", PromptLoadError>

/** What a method returning `Err(PromptRegistrationError)` throws. */
export type PromptRegistrationErrorThrown = RustError<"PromptRegistrationError", "duplicate" | "closed" | "fixed", PromptRegistrationError>

/** What a method returning `Err(PromptSettingsError)` throws. */
export type PromptSettingsErrorThrown = RustError<"PromptSettingsError", "failed" | "cancelled", PromptSettingsError>

/** What a method returning `Err(PromptSuggestionSettingsError)` throws. */
export type PromptSuggestionSettingsErrorThrown = RustError<"PromptSuggestionSettingsError", "failed" | "cancelled", PromptSuggestionSettingsError>

/** What a method returning `Err(ReservedMethodsError)` throws. */
export type ReservedMethodsErrorThrown = RustError<"ReservedMethodsError", "reserved", ReservedMethodsError>

/** What a method returning `Err(ResourceError)` throws. */
export type ResourceErrorThrown = RustError<"ResourceError", "invalid_params" | "resource_gone" | "resource_unavailable" | "resource_closed", ResourceError>

/** What a method returning `Err(RouteError)` throws. */
export type RouteErrorThrown = RustError<"RouteError", "noSession" | "sessionClosing" | "sessionReloading" | "sessionUnavailable" | "noLine" | "lineEnded" | "noService" | "notDataFace" | "methodNotRoutable" | "wrongScope" | "owner", RouteError>

/** What a method returning `Err(SessionFault)` throws. */
export type SessionFaultThrown = RustError<"SessionFault", "invalidInput" | "inputBlocked" | "closed" | "unknownBranch" | "branchEnded" | "branchRefused" | "storage" | "publicationUnknown" | "build" | "cancelled" | "reloading" | "ambiguousSubmission" | "partialSubmission" | "fault" | "framework" | "multiple", SessionFault>

/** What a method returning `Err(SessionFileFailure)` throws. */
export type SessionFileFailureThrown = RustError<"SessionFileFailure", "not_found" | "invalid" | "too_large" | "node_unavailable" | "cancelled" | "storage", SessionFileFailure>

/** What a method returning `Err(SessionInstanceError)` throws. */
export type SessionInstanceErrorThrown = RustError<"SessionInstanceError", "Create" | "NotReady" | "Cleanup", undefined>

/** What a method returning `Err(SessionsError)` throws. */
export type SessionsErrorThrown = RustError<"SessionsError", "rejected" | "no_session" | "session_closing" | "session_reloading" | "session_unavailable" | "no_line" | "no_service" | "not_data_face" | "method_not_routable" | "wrong_scope" | "routed" | "agent_unknown" | "session_closed" | "branch_missing" | "branch_ended" | "reloading" | "future_sequence" | "ambiguous" | "publication_unknown" | "failed", SessionsError>

/** What a method returning `Err(SettingsFaceError)` throws. */
export type SettingsFaceErrorThrown = RustError<"SettingsFaceError", "invalid" | "unknown_source" | "invalid_scope" | "invalid_document" | "user_only" | "conflict" | "rejected" | "unsynced" | "storage" | "closed" | "cancelled", SettingsFaceError>

/** What a method returning `Err(ShellCommandError)` throws. */
export type ShellCommandErrorThrown = RustError<"ShellCommandError", string, ShellCommandError>

/** What a method returning `Err(ShutdownError)` throws. */
export type ShutdownErrorThrown = RustError<"ShutdownError", "conflict", ShutdownError>

/** What a method returning `Err(SkillsFaceError)` throws. */
export type SkillsFaceErrorThrown = RustError<"SkillsFaceError", "closed" | "skills_unavailable" | "skills_write_failed" | "skills_conflict" | "skills_sync_failed", SkillsFaceError>

/** What a method returning `Err(StoreFault)` throws. */
export type StoreFaultThrown = RustError<"StoreFault", "invalid" | "closed" | "cancelled" | "storage", StoreFault>

/** What a method returning `Err(SubmitCheckError)` throws. */
export type SubmitCheckErrorThrown = RustError<"SubmitCheckError", "blocked" | "interrupted" | "closed", SubmitCheckError>

/** What a method returning `Err(SubmitCheckRegistrationError)` throws. */
export type SubmitCheckRegistrationErrorThrown = RustError<"SubmitCheckRegistrationError", "duplicate" | "invalid" | "closed", SubmitCheckRegistrationError>

/** What a method returning `Err(TaskError)` throws. */
export type TaskErrorThrown = RustError<"TaskError", "read" | "unknown" | "closed" | "running", TaskError>

/** What a method returning `Err(ToolError)` throws. */
export type ToolErrorThrown = RustError<"ToolError", "invalid" | "duplicate" | "unavailable" | "reloading" | "cancelled" | "execution_failed" | "closed", ToolError>

/** What a method returning `Err(ToolSourcesObserveError)` throws. */
export type ToolSourcesObserveErrorThrown = RustError<"ToolSourcesObserveError", "callback", ToolSourcesObserveError>

/** What a method returning `Err(ToolchainSourceError)` throws. */
export type ToolchainSourceErrorThrown = RustError<"ToolchainSourceError", "failed", ToolchainSourceError>

/** What a method returning `Err(UiExtensionsError)` throws. */
export type UiExtensionsErrorThrown = RustError<"UiExtensionsError", "invalid_params" | "closed" | "unsupported_version" | "rejected" | "resource_gone" | "resource_unavailable", UiExtensionsError>

/** What a method returning `Err(WaitCallError)` throws. */
export type WaitCallErrorThrown = RustError<"WaitCallError", "AlreadyWaiting" | "Reloading", undefined>

/** What a method returning `Err(WaitError)` throws. */
export type WaitErrorThrown = RustError<"WaitError", "read" | "unknown" | "closed" | "timeout", WaitError>

/** What a method returning `Err(WorktreeAssociationError)` throws. */
export type WorktreeAssociationErrorThrown = RustError<"WorktreeAssociationError", "failed", WorktreeAssociationError>

/** The exported services by name: `ctx.use<Services['name']>('name')`. */
export interface Services {
  agentLoop: AgentLoop
  approval: Approval
  contextPreparation: ContextPreparation
  connection: Connection
  executionSettings: ExecutionSettings
  worktreeAssociations: WorktreeAssociations
  fsHost: FileStorage
  credentialVariablesHost: CredentialVariablesHost
  toolHost: ToolHost
  hostPlatform: HostPlatform
  execShellSettingsHost: ExecShellSettingsHost
  inputQueue: InputQueue
  submitChecks: SubmitChecks
  reservedMethods: ReservedMethods
  sessionMethods: SessionMethods
  modelProvider: ModelProvider
  permissionRules: PermissionRules
  permission: Permission
  prompt: Prompt
  guideEntries: GuideEntries
  promptSettings: PromptSettings
  sessionLanguage: SessionLanguage
  promptSources: PromptSources
  promptSuggestionSettings: PromptSuggestionSettings
  providerService: ProviderService
  shellSession: ShellSession
  skillsCatalog: SkillsCatalog
  skillsBranch: SkillsBranch
  timelineTree: TimelineTree
  branchLine: BranchLine
  toolSourcesView: ToolSourcesView
  toolRegistry: ToolRegistry
  toolchainSourceHost: ToolchainSourceHost
  wait: Wait
  backgroundExec: BackgroundExec
  sessionFiles: SessionFiles
  questions: Questions
  branchLifecycle: BranchLifecycle
  sessionLifecycle: SessionLifecycle
  dispatcher: Dispatcher
  timeline: Timeline
  partRegistry: PartRegistry
  sessionScope: SessionScope
  sessionLoader: SessionLoader
  timelineContext: TimelineContext
  timelineStore: TimelineStoreFace
  dimAccount: DimAccount
  sessionPermissions: SessionPermissions
  sessions: Sessions
  collaborationSession: CollaborationSession
  callChannel: CallChannel
  processActivity: ProcessActivity
  hooksService: HooksService
  mcpService: McpService
  mcpSession: McpSession
  managementMethods: ManagementMethods
  pluginFiles: PluginFiles
  settings: Settings
  store: SessionStore
  listenAddresses: ListenAddresses
  uiExtensions: UiExtensions
  uiResources: UiResources
  codeModeLine: CodeModeLine
  codeModeSlots: CodeModeSlots
}

/** The data faces a line reaches. */
export type LineFaces = {
  agentLoop: Omit<AgentLoop, 'observe'>
  approval: Omit<Approval, 'admit'>
  backgroundExec: BackgroundExec
  branchLine: BranchLine
  codeModeLine: CodeModeLine
  contextPreparation: ContextPreparation
  dispatcher: Omit<Dispatcher, 'consume' | 'listen'>
  inputQueue: InputQueue
  modelProvider: Omit<ModelProvider, 'observe'>
  permission: Omit<Permission, 'admitDecision' | 'advise' | 'decide'>
  prompt: Prompt
  shellSession: ShellSession
  skillsBranch: SkillsBranch
  timeline: Timeline
  timelineContext: TimelineContext
  wait: Wait
}

/** The data faces a Session reaches. */
export type SessionFaces = {
  collaborationSession: CollaborationSession
  guideEntries: Omit<GuideEntries, 'observe' | 'register'>
  mcpSession: McpSession
  permissionRules: Omit<PermissionRules, 'rules'>
  promptSources: Omit<PromptSources, 'load' | 'register'>
  questions: Questions
  sessionLanguage: SessionLanguage
  sessionLoader: SessionLoader
  timelineStore: Omit<TimelineStoreFace, 'commits'>
  timelineTree: Omit<TimelineTree, 'create'>
  toolHost: Omit<ToolHost, 'execute' | 'resolveWrite'>
  toolRegistry: Omit<ToolRegistry, 'adopt' | 'claim' | 'register' | 'resolveWrite' | 'run'>
  toolSourcesView: Omit<ToolSourcesView, 'observe'>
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
  keep<T extends import('./plugin.js').BridgeJsonValue>(work: () => T | Promise<T>): Promise<T>
  keep(work: () => void | Promise<void>): Promise<null>
}

export interface ProcessActivity {
  keep<T extends import('./plugin.js').BridgeJsonValue>(work: () => T | Promise<T>): Promise<T>
  keep(work: () => void | Promise<void>): Promise<null>
}

export interface CodeModeSlots {
  run<T extends import('./plugin.js').BridgeJsonValue>(work: () => T | Promise<T>, cancelled: () => void | Promise<void>): Promise<T>
  run(work: () => void | Promise<void>, cancelled: () => void | Promise<void>): Promise<null>
}

export interface ManagementMethods {
  register<T extends import('./plugin.js').MethodReply<unknown>>(namespace: string, declarations: MethodDecl[], call: (call: ForeignMethodCall) => Promise<T & import('./plugin.js').CheckedData<T>> | (T & import('./plugin.js').CheckedData<T>)): Promise<void>
  progress<T>(callId: string, data: T & import('./plugin.js').CheckedData<T>): Promise<void>
}

export interface SessionMethods {
  register<T extends import('./plugin.js').SessionMethodReply<unknown>>(namespace: string, declarations: MethodDecl[], call: (call: import('./plugin.js').SessionMethodCall) => Promise<T & import('./plugin.js').CheckedData<T>> | (T & import('./plugin.js').CheckedData<T>)): Promise<void>
  progress<T>(callId: string, data: T & import('./plugin.js').CheckedData<T>): Promise<void>
}
