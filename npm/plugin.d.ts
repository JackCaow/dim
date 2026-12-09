import type { AgentEvent, JsonValue, JsonObject } from "./client-protocol.js";
export type { AgentEvent, JsonValue, JsonObject } from "./client-protocol.js";
/** Named services implemented by Dim's App Server. No runtime code is exported. */
export type FileKind = 'file' | 'directory' | 'other';
/** One entry of `PluginFiles.list`: a path relative to the authorized root,
 * ready for another operation, and what it is without following links. */
export interface FileEntry { name: string; kind: FileKind }

/** Process data face `pluginFiles`; errors reject with PluginFileError {code,message}. */
export interface PluginFiles {
  /** Runs `work` on the file's current inner text (`null` when absent) under its
   * key. `text` writes the next inner text; a missing `text` leaves the file as
   * it is. Answers the callback's `value`. */
  withLock(request: { name: string }, work: (text: string | null) =>
    { text?: string | null; value: BridgeJsonValue } | null |
    Promise<{ text?: string | null; value: BridgeJsonValue } | null>): Promise<BridgeJsonValue>;
  /** One page of at most 64 KiB from `offset`, with the file's size and whether
   * the page reaches its end. An absent file answers `data: null`. */
  read(request: { name: string; offset: number | bigint; length: number | bigint }):
    Promise<{ data?: string | null; size: number | bigint; eof: boolean }>;
  /** The whole file as base64, or null when absent; refuses over 8 MiB. */
  readBytes(request: { name: string }): Promise<string | null>;
  /** Replaces the file with base64 bytes, at most 8 MiB, atomically. */
  replaceBytes(request: { name: string; bytes: string }): Promise<void>;
  /** Pulls base64 chunks from `source` until it answers null. */
  write(request: { name: string }, source: () => string | null | Promise<string | null>): Promise<void>;
  /** Creates `name` and its missing parents and answers the absolute path. */
  createDirectory(request: { name: string }): Promise<string>;
  /** One level under `prefix`, sorted by name and named relative to the root. */
  list(request: { prefix: string }): Promise<FileEntry[]>;
  remove(request: { name: string }): Promise<void>;
}

/** JSON data carried by the native bridge. Integers outside JavaScript's safe range
 * arrive as bigint; sending back bigint requires a signed or unsigned 64-bit value.
 * Numbers must be finite. This is not the external client's JSON encoding. */
export type BridgeJsonValue = null | boolean | number | bigint | string | BridgeJsonValue[] | BridgeJsonObject;
export type BridgeJsonObject = { [key: string]: BridgeJsonValue };

export type TitleSource = 'auto' | 'manual';
export interface Title { text: string; source: TitleSource }



/** One managed worktree in `managedWorktrees.list`. */
export interface ManagedWorktreeView {
  taskId: string;
  repository?: string;
  sourceCwd?: string;
  root: string;
  branch?: string;
  head?: string;
  dirty: number;
  untracked: number;
  lastUsedAtMs?: number | null;
  sessions: string[];
  missing: boolean;
  gitMissing: boolean;
  unknown: boolean;
  unregistered: boolean;
}

/** Process owner for the managed worktree root and its Git operations.
 * `create` builds the worktree and calls `start` with it before releasing the
 * path. `start` creates the Session and answers `{result, discard?}`; `discard`
 * is the callback's own cleanup, awaited before a dropped caller's rollback.
 * A rejected `start` must delete its Session itself. The owner never deletes a
 * Session, so a disconnected callback leaves its Session and the worktree. */
export interface ManagedWorktrees {
  create(
    request: { source: string; base?: string | null; branch?: string | null },
    start: (worktree: WorktreeReply) => Promise<{
      result: unknown;
      discard?: () => Promise<void>;
    }>,
  ): Promise<{ worktree: WorktreeReply; result: unknown }>;
  list(request: {}): Promise<{ worktrees: ManagedWorktreeView[] }>;
  pruneSelection(request: { olderThanMs?: number | null; keep?: number | null; force: boolean }): Promise<{
    candidates: ManagedWorktreeView[];
    kept: { worktree: ManagedWorktreeView; reason: string }[];
  }>;
  remove(request: { taskId: string; force: boolean }): Promise<{ removed: boolean }>;
}
export interface ModelId { providerId: string; modelId: string }
export interface ProviderUsage {
  promptTokens: number; completionTokens: number; totalTokens: number;
  cacheReadTokens?: number; cacheWriteTokens?: number;
  /** The part of `completionTokens` spent thinking, already inside it and
   * in `totalTokens`. It is the count the protocol adapter gives: absent
   * when the adapter gives none, and zero when Gemini or a Responses adapter
   * reads a missing field as zero, as it does for the cached count. */
  reasoningTokens?: number;
  cost?: number; currency?: string;
}
export interface ProviderInvokeRequest {
  request: {
    providerId: string;
    modelId: string;
    system?: string | JsonObject | null;
    messages: JsonObject[];
    config?: JsonObject | null;
    [key: string]: unknown;
  };
  mode: 'once' | 'dialogue';
}
export interface ProviderInvokeReply {
  text: string;
  stopReason: 'end_turn' | 'tool_use' | 'stop_sequence' | 'max_tokens';
  usage?: ProviderUsage | null;
}
/** The model owner's process service; credentials and request lifetime stay with it. */
export interface ProviderService {
  /** The model a request resolves to, with the model's declared defaults. */
  resolve(request: { explicit?: ModelId | null; cwd?: string | null; reasoningEffort?: string | null }): Promise<JsonObject>;
  /** Applies a per-field preference patch to an adopted configuration. */
  preferences(request: { current: JsonObject; update: JsonObject }): Promise<JsonObject>;
  /** One snapshot of the candidates, the default target and the modality candidates. */
  selectable(request: Record<string, never>): Promise<JsonObject>;
  /** Resolving or rejecting `cancelled` cancels and joins the original call. */
  invoke(request: ProviderInvokeRequest, cancelled: () => void | Promise<void>): Promise<ProviderInvokeReply>;
  /** Prepares a startup model, invokes `adopt` outside the owner's lock and retains any startup connection in one operation. */
  adoptStartup(
    request: JsonObject,
    adopt: (model: JsonObject) => { sessionId: string; generation?: string | null } | Promise<{ sessionId: string; generation?: string | null }>,
  ): Promise<{ model: JsonObject; autoCompactWindowElevation?: JsonObject | null; adopted: { sessionId: string; generation?: string | null } }>;
  /** Keeps a startup connection for a Session generation that inherited `model`. */
  retainStartup(request: { sessionId: string; generation?: string | null; model: JsonObject }): Promise<void>;
  mediaRoute(request: JsonObject): Promise<JsonObject>;
  credential(request: JsonObject): Promise<JsonObject>;
}

export type ModalityTargetReply =
  { status: 'resolved'; target: ModelId } |
  { status: 'unavailable'; reasons: { dimension: string; detail: string }[] };
export interface ModalityTargetError extends Error {
  code: 'invalid_params' | 'modality_unknown_operation' | 'modality_failed' |
    'operation_interrupted' | 'service_reloading' | 'bad-argument' | 'bad-value';
}
/** Process service `modalityTargets`; current operation selection, without credentials or execution. */
export interface ModalityTargets {
  resolve(
    request: { category: string; operation: string; model?: ModelId | null },
    cancelled: () => void | Promise<void>,
  ): Promise<ModalityTargetReply>;
}

/** Why an operation is unavailable, by dimension: `build`, `configuration` or `adapter`. */
export interface ModalityReason { dimension: string; detail: string }
/** The persisted choice, or `null` when none was saved. */
export interface ModalityOption {
  providerId: string; modelId: string; available: boolean; reason?: ModalityReason | null;
}
export interface ModalityOperation {
  operation: string; key?: string | null; available: boolean; reasons: ModalityReason[];
  default: ModalityOption | null;
  effective: { providerId: string; modelId: string; source: 'default' | 'automatic' } | null;
  options: ModalityOption[];
}
export interface ModalityCategory {
  category: string; available: boolean; reasons: ModalityReason[]; operations: ModalityOperation[];
}
/** The one shape `capabilities` and `modality.capabilities` answer. */
export interface ModalitySnapshot { revision: string; categories: ModalityCategory[] }
export type ModalityTaskState = 'queued' | 'running' | 'succeeded' | 'failed' | 'cancelled' | 'interrupted';
/**
 * A task record (format 1 or 2): Modality's own, with every write's `revision`.
 * A Session submission writes format 2 and names that Session; a management
 * submission writes format 1 and omits `session_id`.
 */
export interface ModalityTaskRecord {
  version: number; task_id: string; client_task_id?: string | null; session_id?: string | null; revision: number;
  category: string; operation: string;
  executor: { kind: 'provider'; provider: ModelId; adapter: string } |
    { kind: 'host'; node?: string | null; target: { providerId: string; modelId: string }; confined?: boolean | null };
  params: JsonObject; state: ModalityTaskState; remote_handle?: string | null;
  progress?: { fraction?: number; message?: string } | null;
  result?: { files: { name: string; media_type: string; bytes: number; sha256: string }[]; data?: JsonValue } | null;
  error?: { code: string; message: string } | null; remote_cancel?: string | null;
  created_at: string; updated_at: string; finished_at?: string | null;
}
/** A result file's real path under the Modality root; the file is not copied. */
export interface ModalityTaskFileSource { path: string; image: boolean }
export interface ModalityTasksError extends Error {
  code: 'invalid_input' | 'invalid_params' | 'not_found' | 'unavailable' |
    'modality_unavailable' | 'modality_unknown_operation' | 'modality_invalid_selection' |
    'modality_conflict' | 'model_unavailable' | 'default_unavailable' | 'no_default_model' |
    'provider_error' | 'realtime_limit' | 'storage_error' | 'operation_interrupted' |
    'service_reloading' | 'modality_failed';
}
/** Process service `modalityTasks`: the task operations, owned by Modality, and the
 * availability snapshot. A submission takes each input as inline `data_base64` or an
 * absolute `node_path`, recommends `node_path` for large files, and never copies a
 * result; `wait` reaches a terminal record or its timeout. A task belongs to the
 * Session that submitted it; `list` may omit its request, and a method that can wait
 * takes the caller's cancellation function. */
export interface ModalityTasks {
  capabilities(cancelled: () => Promise<void>): Promise<ModalitySnapshot>;
  submit(request: {
    category: string; operation: string; params?: JsonObject;
    files?: { name: string; media_type: string; data_base64?: string | null; node_path?: string | null }[];
    model?: ModelId | null; node?: string | null; client_task_id?: string | null;
  }, cancelled: () => Promise<void>): Promise<{ task: ModalityTaskRecord }>;
  status(request: { task_id: string }): Promise<{ task: ModalityTaskRecord }>;
  list(request?: { state?: string | null; category?: string | null; limit?: number | null; after?: string | null }):
    Promise<{ tasks: ModalityTaskRecord[]; next?: string | null }>;
  wait(request: { task_id: string; timeout_ms?: number | null }, cancelled: () => Promise<void>):
    Promise<{ task: ModalityTaskRecord }>;
  cancel(request: { task_id: string }, cancelled: () => Promise<void>): Promise<{ task: ModalityTaskRecord }>;
  export(request: { task_id: string; name: string }): Promise<ModalityTaskFileSource>;
  result(request: { task_id: string; name: string; offset?: number; length: number }, cancelled: () => Promise<void>):
    Promise<{ data_base64: string; eof: boolean }>;
}

export type PermissionPreset = 'read-only' | 'workspace-write' | 'full-access';

/** Model configuration's existing serde form; numeric fields are finite numbers. */
export interface ModelConfig {
  temperature?: number; maxTokens?: number; topP?: number; topK?: number;
  stopSequences?: string[];
  reasoning?: {
    enabled?: true; effort?: string; budgetTokens?: number;
    summary?: 'auto' | 'concise' | 'detailed'; includeThoughts?: boolean; interleavedThinking?: boolean;
  };
  providerOptions?: {
    openai?: {
      reasoningEffort?: string; serviceTier?: string; summary?: 'auto' | 'concise' | 'detailed';
      interleavedThinking?: boolean;
    };
    'openai-compatible'?: {
      reasoningEffort?: string; serviceTier?: string; interleavedThinking?: boolean;
      thinking?: { type?: 'enabled' | 'disabled' }; enable_thinking?: boolean;
    };
    anthropic?: {
      effort?: string; thinking?: { type?: 'adaptive' | 'enabled' | 'disabled'; budgetTokens?: number };
      sendReasoning?: boolean; interleavedThinking?: boolean;
    };
    gemini?: { thinkingConfig?: { thinkingBudget?: number; includeThoughts?: boolean } };
    deepseek?: EffortProviderOptions; moonshotai?: EffortProviderOptions; xai?: EffortProviderOptions;
    zenmux?: EffortProviderOptions; aihubmix?: EffortProviderOptions;
  };
}
export interface EffortProviderOptions { reasoningEffort?: string; interleavedThinking?: boolean }

export interface PermissionPolicy {
  preset: PermissionPreset;
  allowedTools: string[];
  disallowedTools: string[];
}

export interface ImageSource {
  type: 'base64' | 'url';
  mediaType: string;
  data?: string;
  url?: string;
}
export type ContentBlock = { type: 'text'; text: string } | { type: 'image'; source: ImageSource };
export interface SessionRef { sessionId: string; branchId: string }
/** A managed worktree to create with the Session (worktree management §3).
 * Advertised as `sessions.launch.worktree`; absent: an ordinary Session. */
export interface WorktreeRequest {
  base?: string;
  branch?: string;
}
/** The created worktree (worktree management §3): the task id, the management
 * root, the directory the Session starts in and the canonical source workspace
 * it was created from. */
export interface WorktreeReply {
  taskId: string;
  root: string;
  cwd: string;
  repository: string;
  /** The canonical source workspace the creation started from; absent only in a
   * reply from a daemon that predates the field. */
  sourceCwd?: string;
  base: string;
  branch: string;
}
export interface LaunchModelRequest {
  cwd: string;
  agent?: string | null;
  model?: ModelId | null;
  /** Requested effort for the selected model. Omission uses the catalog default. */
  reasoningEffort?: string;
}
export interface LaunchRequest extends LaunchModelRequest {
  /** Stable retry key; absent: create every time. */
  launchId?: string | null;
  policy?: Partial<PermissionPolicy> | null;
  starter?: SessionRef | null;
  /** The class of work the launch runs; absent: the caller's own, `internal`. */
  origin?: 'automation' | null;
  /** The label a picker shows before the first input; SessionTitle writes it. */
  title?: string | null;
  /** Create the Session in a new managed worktree instead of `cwd`; requires
   * `sessions.launch.worktree`. */
  worktree?: WorktreeRequest;
}
export interface LaunchReply {
  sessionId: string;
  policy: PermissionPolicy;
  /** The created worktree; omitted when the request did not ask for one. */
  worktree?: WorktreeReply;
}
export interface HistoryRequest extends SessionRef {
  after?: number | null;
  through?: number | null;
  atLeast?: number | null;
  limit?: number | null;
}

/** Native C5 bridge events retain number | bigint sequences. */
export type BranchEvent = Omit<AgentEvent, 'sequence' | 'data'> & {
  sequence: number | bigint;
  data: Record<string, unknown>;
};
/** The services Dim's Rust types serve to other languages, by name:
 * `ctx.use<Services['name']>('name')`. */
export type {
  AgentErrorThrown, AgentLoop, LoopPhase, LoopSnapshot, LoopOperationError, LoopOperationErrorThrown,
  AgentDescriptionsReply, ApprovalDestination, CollaborationSession, DestinationRequest,
  ModelProvider, ModelProgress, ModelFailureKind, RetryProgress, ToolProgress,
  BranchLifecycle, Dispatcher, PartRegistry, PartScope,
  ProcessActivity, ProcessActivityError, ProcessActivityErrorThrown, ProcessFault,
  ShutdownRequest, ShutdownReply, ShutdownError, ShutdownErrorThrown,
  ReservedMethods, ReservedMethodsRequest, ReservedMethod, ReservedMethodsError, ReservedMethodsErrorThrown,
  ManagementMethods, SessionMethods, Interruption, MethodDecl, MethodCallOrigin,
  ForeignMethodCall, DirectReply, ForeignMethodReply, MethodListed,
  MethodRegistrationError, MethodRegistrationErrorThrown,
  CallChannel, NotifyRequest, ClosedRequest, CallChannelError, CallChannelErrorThrown,
  Connection, SessionPresenceRequest, SessionPresencesReply, ClientPresence, ClientChannel,
  ListenAddresses, BoundAddresses, ListenAddressesError, ListenAddressesErrorThrown,
  Services, SessionDescription, SessionFault, SessionLifecycle,
  TimelineTree, PermissionState, SessionPermissions, SessionsErrorThrown,
  HostPlatform, HostInfo, ShellStatus, SandboxBackend, ExecShellRuntime, Os, ShellEdition,
  ShellSource, OutputEncoding, OutputPage, OutputTail, OutputPathReply,
  SpawnRequest, SpawnReply, WaitRequest, WaitReply, TaskRequest, OutputRequest, HostPlatformError,
  ShellRequest, ShellWrite, ShellCommandStart, ShellJobStart, ShellResize, OutputLimits,
  SpawnWithStdinRequest, SpawnWithStdinReply, ConfinedRequest, ConfinedReply, ChildPathRequest,
  RemoveOutputDirectoryRequest,
  UiExtensions, PluginRequest, RegisterRequest, ExtensionResourceRequest, ExtensionPageRequest,
  Package, Panel, PanelTitle, Method, MethodScope, Extension, Unavailable, Directory,
  UiExtensionsError, UiExtensionsErrorThrown,
  UiResources, PublishFile, ResourceRef, ResourceRequest, ResourceStat, ResourcePageRequest,
  ResourcePage, ResourceError, ResourceErrorThrown,
  Settings, SourceDeclaration, SourceId, SettingsScope, SettingsSnapshot, ReadSettings, Change,
  ReadUser, ReplaceUser, AgentDocument, AgentSet, DeclaredSources, DeclaredSource,
  AuthorizeProject, ProjectAuthorized, SettingsFaceError, SettingsFaceErrorThrown,
  ExecutionSettings, Switches, ExecutionSettingsError, ExecutionSettingsErrorThrown,
  PromptSettings, PromptText, PromptSettingsError, PromptSettingsErrorThrown,
  PromptSuggestionConfig, PromptSuggestionSettings,
  PromptSuggestionSettingsError, PromptSuggestionSettingsErrorThrown,
  PermissionRules, PermissionRulesReply, PermissionRulesError, PermissionRulesErrorThrown,
  CommandRule, CommandMatch, CommandRuleDecision,
  SkillsCatalog, SkillRoot, PluginRoot, SkillsBranch, SkillSummary,
  SkillsFaceError, SkillsFaceErrorThrown,
  HooksService, RegisterHooksPlugin, HooksPluginRequest, HookRefusal, HookSourcesRequest,
  HookSourcesSnapshot, HooksFaceError, HooksFaceErrorThrown,
  McpService, RegisterMcpPlugin, McpPluginRequest, McpFaceError, McpFaceErrorThrown,
  McpErrorThrown,
  CodeModeLine, RunProgram, CodeModeError, CodeModeErrorThrown,
  CodeModeSlots, CodeModeSlotsError, CodeModeSlotsErrorThrown,
  SubmitCheckAnswer, SubmitCheckReply, SubmitCheckError, SubmitCheckErrorThrown,
  SubmitCheckRegistrationError, SubmitCheckRegistrationErrorThrown,
  GuideComposeRequest, GuideEntryErrorThrown, GuideObserveError, GuideObserveErrorThrown,
  SystemPrompt,
  ToolSourcesObserveError, ToolSourcesObserveErrorThrown,
  Declarations, Adoption, Released, Claimed, RunCall, ResolveWrite, ClaimCalls, ReleaseClaims,
  ToolConcurrency, ToolMode, ToolError, ToolErrorThrown,
} from './branch-services.js';
export type {
  Prompt, PromptConfigure, PromptSourceAdoption, ConfigureOutcome, ConfigureUpdate,
  PromptConfigureError, PromptConfigureErrorThrown,
  ContextPreparation, ContextUsage, BaselineSource,
  ContextUsageError, ContextUsageErrorThrown,
} from './branch-services.js';
/** Registered `PromptSources` loaders receive `(target, loadId)` and observe caller cancellation or owner close via `promptSources.cancelled(loadId)` while settling their returned result. */
export type {
  PromptEntry, PromptDelivery, PromptScope, PromptSourceTarget,
  PromptSources, PromptLoadError, PromptLoadErrorThrown,
  PromptRegistrationError, PromptRegistrationErrorThrown,
} from './branch-services.js';
/** `SessionLanguage.set` updates the in-memory session cell and returns `{ previous, version }`; callers persisting or adopting a language change must also write the session record and trigger `dim/language` prompt adoption with that version. */
export type {
  SessionLanguage, SessionLanguageReply, SessionLanguageChange, ReplyLanguage,
} from './branch-services.js';
export interface HistoryPage { through: number; events: AgentEvent[] }
export type SessionsErrorCode = import('./branch-services.js').SessionsErrorThrown['code'];
/** The failure a `sessions` call reports: the generated union, so each code carries
 * the details the server sends (`reason`, `line`, `service`, `name`, `data`), plus
 * the envelope's own `retryable`, which every code answers. */
export type SessionsError = import('./branch-services.js').SessionsError & { retryable: boolean };
export type SessionsResult<T> = { ok: true; value: T } | { ok: false; error: SessionsError };

/** Process service `sessions`; these methods are not terminal RPC methods. */
export interface Sessions {
  launch(request: LaunchRequest): Promise<SessionsResult<LaunchReply>>;
  /** Validates the selection against the live model catalog without creating a Session. */
  validateLaunchModel(request: LaunchModelRequest): Promise<SessionsResult<null>>;
  /** Whether the id still exists: absent means deleted, and a closed,
   * restorable Session exists. Reads only; never acquires or restores a
   * Session. */
  exists(request: { sessionId: string }): Promise<SessionsResult<{ exists: boolean }>>;
  permissionDefaults(request: Record<string, never>): Promise<SessionsResult<PermissionPolicy>>;
  /** The line the Session's conversation is on; reads the tree's current
   * default and no history page. */
  defaultBranchId(request: { sessionId: string }): Promise<SessionsResult<{ defaultBranchId: string }>>;
  history(request: HistoryRequest): Promise<SessionsResult<HistoryPage>>;
  delete(request: { sessionId: string }): Promise<SessionsResult<Record<string, never>>>;
  /** Calls a data face of a live Session, or of one of its lines, by id
   * (#2127). Agents loads and holds the Session for the call. A target that
   * cannot be selected answers `no_session`, `session_closing`,
   * `session_reloading` (retry later), `session_unavailable` (report the
   * reason), `no_line` or `no_service` (the target does not provide the
   * service); the target owner's own failure is `routed` with its name and
   * message. */
  call<C extends import('./branch-services.js').SessionsCall>(
    request: C,
  ): Promise<SessionsResult<import('./branch-services.js').ReplyOf<C>>>;
}

export interface EventHubType {
  type: string;
  description: string;
  mode: 'queue' | 'steer' | 'append';
}
export interface EventHubDeclaration {
  source: string;
  guide: string;
  types: EventHubType[];
}
export interface EventHubSource {
  source: string;
  guide: string;
  types: EventHubType[];
}
export interface EventHubSourcesReply {
  sources: EventHubSource[];
}
export type EventHubOrigin = 'tool' | 'client';
export interface EventHubSubscribeTarget {
  sessionId: string;
  branchId?: string;
}
export interface EventHubSubscribeRequest {
  origin: EventHubOrigin;
  types: string[];
  match?: Record<string, string>;
  target: EventHubSubscribeTarget;
  mode?: 'queue' | 'steer' | 'append';
}
export interface EventHubSubscribeReply {
  subscriptionId: string;
}
export interface EventHubUnsubscribeRequest {
  sessionId: string;
  subscriptionId: string;
}
export interface EventHubListRequest {
  sessionId?: string;
}
export interface EventHubLastFailure {
  code: string;
  at: string;
}
export interface EventHubSubscription {
  id: string;
  types: string[];
  match?: Record<string, string>;
  target: { sessionId: string; branchId: string };
  mode?: 'queue' | 'steer' | 'append';
  origin: EventHubOrigin;
  createdAt: string;
  lastFailure?: EventHubLastFailure;
}
export interface EventHubSubscriptionsReply {
  subscriptions: EventHubSubscription[];
}
export interface EventHubTarget {
  sessionId: string;
  branchId?: string;
  mode?: 'queue' | 'steer' | 'append';
}
export interface EventHubPublishRequest {
  source: string;
  type: string;
  id?: string;
  title?: string;
  body: string;
  attributes?: Record<string, string>;
  to?: EventHubTarget[];
}
export type EventHubGoneCode = 'branch_missing' | 'branch_ended';
export type EventHubFailedCode =
  | 'session_closed' | 'branch_missing' | 'branch_ended' | 'reloading'
  | 'rejected' | 'ambiguous' | 'publication_unknown' | 'transport' | 'failed';
export type EventHubDelivery =
  | { status: 'delivered'; sessionId: string; branchId: string; subscriptionIds: string[];
      inputId: string; sequence: number | bigint; truncated?: boolean; repeated?: boolean }
  | { status: 'gone'; sessionId: string; branchId: string; subscriptionIds: string[];
      code: EventHubGoneCode }
  | { status: 'failed'; sessionId: string;
      branchId?: string; subscriptionIds: string[];
      code: EventHubFailedCode; message: string };
export interface EventHubPublishReply { eventId: string; deliveries: EventHubDelivery[] }
export type EventHubErrorCode =
  | 'duplicate_source' | 'invalid_declaration' | 'invalid_event' | 'invalid_params'
  | 'limit_reached' | 'subscription_unknown' | 'service_reloading' | 'cancelled' | 'no_caller_row'
  | 'unknown_source' | 'unknown_type' | 'too_large' | 'storage' | 'transport' | 'failed'
  | 'session_closed' | 'branch_missing' | 'branch_ended' | 'reloading' | 'rejected'
  | 'ambiguous' | 'publication_unknown';
export interface EventHubError {
  code: EventHubErrorCode;
  message: string;
}
export type EventHubErrorThrown = import('./branch-services.js').RustError<
  'EventHubError',
  EventHubErrorCode,
  EventHubError
>;
export interface EventHub {
  declare(declaration: EventHubDeclaration): Promise<void>;
  publish(request: EventHubPublishRequest): Promise<EventHubPublishReply>;
  sources(): Promise<EventHubSourcesReply>;
  subscribe(request: EventHubSubscribeRequest): Promise<EventHubSubscribeReply>;
  unsubscribe(request: EventHubUnsubscribeRequest): Promise<void>;
  list(request: EventHubListRequest): Promise<EventHubSubscriptionsReply>;
}

export interface ScheduleJobCaller {
  sessionId: string;
  branchId: string;
}
export type ScheduleJobSchedule =
  | { cron: string; tz?: string | null }
  | { every_minutes: number }
  | { at: string };
export type ScheduleJobTargetInput =
  | { kind: 'session'; session_id: string; branch_id?: string | null; input_mode?: 'queue' | 'steer' | 'append' }
  | { kind: 'launch'; cwd: string; agent_id?: string | null; model?: ModelId; reasoning_effort?: string; policy?: PermissionPreset | null; max_run_minutes?: number };
export type ScheduleJobListRequest = Record<string, never>;
export interface ScheduleJobRequest {
  jobId: string;
}
export interface ScheduleJobSetEnabledRequest {
  jobId: string;
  enabled: boolean;
}
export interface ScheduleJobHistoryRequest {
  jobId: string;
  limit?: number | null;
}
export interface ScheduleJobWriteRequest {
  caller?: ScheduleJobCaller | null;
  jobId?: string | null;
  revision?: number | bigint | null;
  name?: string | null;
  schedule?: ScheduleJobSchedule | null;
  prompt?: string | null;
  inputMode?: 'queue' | 'steer' | 'append' | null;
  target?: ScheduleJobTargetInput | null;
  enabled?: boolean | null;
}
export type SchedulerErrorCode =
  | 'schedule_invalid' | 'schedule_not_found' | 'schedule_conflict' | 'invalid_data'
  | 'invalid_params' | 'loop_invalid' | 'loop_limit' | 'loop_not_found'
  | 'session_closed' | 'service_reloading' | 'service_unavailable'
  | 'io' | 'unsynced' | 'storage' | 'cancelled';
export interface SchedulerError {
  code: SchedulerErrorCode;
  message: string;
}
export type SchedulerErrorThrown = import('./branch-services.js').RustError<
  'SchedulerError',
  SchedulerErrorCode,
  SchedulerError
>;
export type ScheduleJobOrigin =
  | 'user'
  | { tool: { session_id: string; branch_id: string } };
export type ScheduleJobTarget =
  | { kind: 'session'; session_id: string; branch_id: string; input_mode: 'queue' | 'steer' | 'append' }
  | { kind: 'launch'; cwd: string; agent_id?: string; model?: ModelId; reasoning_effort?: string; policy?: PermissionPreset; max_run_minutes: number };
export interface ScheduleJobDisabledReason {
  code: string;
  at: string;
}
export interface ScheduleJobView {
  id: string;
  name: string;
  schedule: ScheduleJobSchedule;
  prompt: string;
  target: ScheduleJobTarget | null;
  disabled_reason: ScheduleJobDisabledReason | null;
  enabled: boolean;
  enabled_at: string | null;
  revision: number | bigint;
  created_by: ScheduleJobOrigin;
  schedule_text: string;
}
export type ScheduleDeliveryState =
  | 'delivering' | 'delivered' | 'failed' | 'lost' | 'missed' | 'skipped'
  | 'launching' | 'submitted' | 'running' | 'completed' | 'cancelled' | 'timed_out';
export type ScheduleSessionOrigin = 'launch' | 'reuse';
export interface ScheduleReportTo {
  session_id: string;
  branch_id: string;
}
export interface ScheduleDelivery {
  run_id: string;
  job_id: string;
  window: string;
  state: ScheduleDeliveryState;
  deadline_at?: string;
  session_id?: string;
  branch_id?: string;
  session_origin?: ScheduleSessionOrigin;
  policy?: PermissionPolicy;
  input_event_id?: string;
  submission_id: string;
  report_to?: ScheduleReportTo;
  created_at: string;
  ended_at?: string;
  detail: string;
  attempts?: number;
  released?: boolean;
  job_revision?: number | bigint;
}
export interface ScheduleJobListItem extends ScheduleJobView {
  next_window: string | null;
  schedule_error?: string;
  last_run: ScheduleDelivery | null;
}
export interface ScheduleJobListReply {
  jobs: ScheduleJobListItem[];
  launch_model_overrides: boolean;
}
export interface ScheduleJobReply {
  job: ScheduleJobView;
}
export interface ScheduleJobDeleteReply {
  job_id: string;
}
export interface ScheduleJobHistoryReply {
  runs: ScheduleDelivery[];
}
export interface ScheduleJobs {
  list(request: ScheduleJobListRequest, cancelled: () => void | Promise<void>): Promise<ScheduleJobListReply>;
  get(request: ScheduleJobRequest, cancelled: () => void | Promise<void>): Promise<ScheduleJobReply>;
  create(request: ScheduleJobWriteRequest): Promise<ScheduleJobReply>;
  update(request: ScheduleJobWriteRequest): Promise<ScheduleJobReply>;
  delete(request: ScheduleJobRequest): Promise<ScheduleJobDeleteReply>;
  setEnabled(request: ScheduleJobSetEnabledRequest): Promise<ScheduleJobReply>;
  runNow(request: ScheduleJobRequest): Promise<ScheduleDelivery>;
  history(request: ScheduleJobHistoryRequest, cancelled: () => void | Promise<void>): Promise<ScheduleJobHistoryReply>;
}

/** The host's creation-time snapshot (`sessionConfig.get()`, `ToolCall.config`);
 * provider-owned nested objects remain JSON. */
export interface SessionConfig {
  readonly permissionPolicy: PermissionPolicy;
  readonly cwd: string;
  readonly model: Readonly<ModelId & {
    capabilitySnapshot?: JsonObject;
    config?: JsonObject;
    metadata?: JsonObject;
  }>;
  readonly systemPrompt: string;
  /** The Session's mount list; absent: every tool the process provides is declared. */
  readonly tools?: readonly string[];
  readonly collaborationRole: 'leader' | 'member';
  /** Native serde omits true; absence means interactive. */
  readonly interactive?: false;
  readonly excludedTools?: readonly string[];
  readonly language?: import('./branch-services.js').ReplyLanguage;
  readonly initialTitle?: string;
}

/**
 * A record on `session/{sessionId}`, the Session's channel on the bus: a row
 * listens with ``ctx.on(`session/${sessionId}`, listener)``. `event` carries one
 * dispatched branch event (envelope and data unchanged); the other kinds
 * belong to their owners and a row that only observes events skips them.
 */
export type SessionBroadcast =
  | { kind: 'event'; branchId: string; event: AgentEvent }
  | { kind: 'notice'; notice: { source: string; kind: string; data: JsonValue } }
  | { kind: 'fence'; recipient: string; token: number }
  | { kind: 'closed' };
export type JsonSchema = JsonObject & {
  type?: 'object' | 'array' | 'string' | 'number' | 'integer' | 'boolean' | 'null';
  properties?: Record<string, JsonSchema>;
  items?: JsonSchema;
  required?: string[];
  enum?: JsonValue[];
  description?: string;
};
export type ToolMetadata = JsonObject & {
  version?: string;
  author?: string;
  docsUrl?: string;
  sourcePluginId?: string;
  mcpServerId?: never;
  mcpOriginalToolName?: never;
};
export interface ToolDefinition {
  name: string;
  description: string;
  inputSchema: JsonSchema;
  source: 'static' | 'builtin' | 'extension' | 'dynamic';
  /** Nonempty; Permission recognises read_filesystem, write_filesystem, execute_process,
   * network and session. Other strings are unclassified. */
  risk: string;
  metadata?: ToolMetadata;
  fileChanges?: {
    preExecutePaths?: { selector: 'path' | 'affectedPaths' };
    postExecutePaths?: 'path' | 'affectedPaths';
  };
}
export interface ToolCall extends SessionRef {
  turnId: string;
  callId: string;
  arguments: JsonObject;
  config: SessionConfig;
}
export type ToolContent = string | ContentBlock[];
export interface BlobRef {
  blobId: string;
  sessionId: string;
  kind: 'text' | 'binary' | 'file' | 'stream' | 'remote';
  path: string;
  ref?: string;
  mimeType?: string;
  sizeBytes?: number;
}
export interface BackgroundTaskInfo {
  taskId: string;
  wakePolicy: 'auto' | 'manual';
  outputPath?: string;
  description?: string;
}
export type ContentMetadata =
  { protocol: 'bedrock'; signature?: string } |
  { protocol: 'bedrock-redacted' | 'anthropic-redacted'; data: string } |
  { protocol: 'anthropic'; signature: string } |
  { protocol: 'gemini'; thoughtSignature: string } |
  { protocol: 'xai-responses'; itemId: string; encryptedContent?: string } |
  { protocol: 'openai-responses'; itemId: string; encryptedContent?: string; summaryIndex?: number; phase?: string };
export type MessagePart =
  { type: 'text'; text: string; providerMetadata?: ContentMetadata; startTime?: string; endTime?: string } |
  { type: 'image'; source: ImageSource } |
  { type: 'tool_use'; id: string; name: string; input: JsonObject; providerMetadata?: ContentMetadata; startTime?: string } |
  { type: 'tool_result'; tool_use_id: string; content: ToolContent; structuredContent?: JsonObject; is_error?: boolean } |
  { type: 'thinking'; thinking: string; providerMetadata?: ContentMetadata; startTime?: string; endTime?: string };
export interface Message {
  role: 'user' | 'assistant' | 'tool_result';
  content: string | MessagePart[];
}
/** What a tool's call did, declared on the result it returns (session boundary
 * A.6). The vocabulary is closed: a kind or a field outside it is refused when
 * the bridge decodes the result. */
export type ToolEffect =
  { kind: 'fileWritten'; path: string } |
  { kind: 'commandRun'; command: string; exitCode?: number; signal?: string };
export interface ToolResult {
  content: ToolContent;
  structuredContent?: JsonObject;
  isError?: boolean;
  blobRefs?: BlobRef[];
  backgroundTask?: BackgroundTaskInfo;
  contextMessages?: Message[];
  effects?: ToolEffect[];
}
/** How a registered tool runs a call; `cancelled` settles when the call is cancelled. */
export type ToolExecute = (call: ToolCall, cancelled: Promise<void>) => ToolResult | Promise<ToolResult>;
/** What a registration says besides its declaration and its function. It is an
 * execution property of the bound handler, not part of the persisted
 * `ToolDefinition`. */
export interface ToolRegistrationOptions {
  /** `'concurrent'` lets this tool's calls share a step with the calls around
   * them. Absent or `'exclusive'` runs the tool's calls alone, in the order the
   * model wrote them. */
  concurrency?: import('./branch-services.js').ToolConcurrency | null;
}
/** Session service `toolRegistry`: a Session row registers each of its tools,
 * which stays registered until the row unloads. The declaration must name its risk. */
export interface ToolRegistry {
  register(declaration: ToolDefinition, execute: ToolExecute, options?: ToolRegistrationOptions | null): Promise<void>;
  declarations(): Promise<import('./branch-services.js').Declarations>;
  sources(): Promise<ToolSourcesState>;
  visibleDeclarations(): Promise<import('./branch-services.js').ToolDefinition[]>;
  delegatedDeclarations(): Promise<import('./branch-services.js').ToolDefinition[]>;
  mode(): Promise<import('./branch-services.js').ToolMode>;
  effectiveMode(): Promise<import('./branch-services.js').ToolMode>;
  setMode(mode: import('./branch-services.js').ToolMode): Promise<void>;
  adopt(tools: import('./branch-services.js').ToolDefinition[], sources: import('./branch-services.js').ToolSourceVersion[]): Promise<import('./branch-services.js').Adoption>;
  release(adoption: string): Promise<import('./branch-services.js').Released>;
  run(request: import('./branch-services.js').RunCall, cancelled: () => void | Promise<void>): Promise<ToolResult>;
  resolveWrite(request: import('./branch-services.js').ResolveWrite, cancelled: () => void | Promise<void>): Promise<{ id: string; name: string; input: { [key: string]: unknown } }>;
  ordering(adoption: string, call: { id: string; name: string; input: { [key: string]: unknown } }): Promise<import('./branch-services.js').ToolConcurrency>;
  claim(request: import('./branch-services.js').ClaimCalls): Promise<import('./branch-services.js').Claimed>;
  releaseClaims(request: import('./branch-services.js').ReleaseClaims): Promise<void>;
}

/** One entry of the input guide: the markers it explains, its position among
 * the entries (ties break by the first marker's name) and its text, verbatim. */
export interface GuideEntry {
  markers: string[];
  order: number;
  text: string;
}
/** Where an entry applies: every branch of the Session, or one branch by id. */
export type GuideScope = 'session' | { branch: string };
/** What a refused registration throws. */
export interface GuideEntryError extends Error {
  code: 'invalid_entry' | 'duplicate_marker' | 'too_large' | 'closed';
}
/** Session service `guideEntries`: a Session row registers the entry for a
 * marker it writes, composes the System prompt, or observes changes. */
export interface GuideEntries {
  register(scope: GuideScope, entry: GuideEntry): Promise<void>;
  compose(request: import('./branch-services.js').GuideComposeRequest): Promise<import('./branch-services.js').SystemPrompt>;
  observe(request: import('./branch-services.js').GuideComposeRequest, callback: (system: import('./branch-services.js').SystemPrompt) => void | Promise<void>): Promise<void>;
}

export type MethodCall = import('./branch-services.js').ForeignMethodCall;
export interface SessionMethodCall extends Omit<MethodCall, 'params'> {
  params: BridgeJsonObject & { sessionId: string; branchId?: string };
}
/** A method's failure as data; Rpc maps `code` to the wire error. A method may
 * instead rethrow a service error it received. */
export interface MethodError { code: string; message: string }
export type MethodReply<T = BridgeJsonValue> = { kind: 'value'; value?: T } | MethodError;
/** Checks data fields without requiring interfaces to declare an index signature. */
export type CheckedData<T> = T extends BridgeJsonValue | undefined ? T
  : T extends ((...args: never[]) => unknown) | (abstract new (...args: never[]) => unknown) ? never
  : T extends object ? keyof T extends never ? never : { [K in keyof T]: CheckedData<T[K]> } : never;
export type MethodDeclaration = import('./branch-services.js').MethodDecl;
export type SessionMethodDeclaration = MethodDeclaration;
export type SessionMethodReply<T = BridgeJsonValue> = MethodReply<T>;
/** How a registered management namespace serves one call; observe cancellation via `managementMethods.cancelled(call.callId)` and stream progress via `managementMethods.progress(call.callId, data)`. */
export type MethodHandler<T = BridgeJsonValue> = (call: MethodCall) => Promise<MethodReply<T>>;
/** How a registered Session namespace serves one call; observe cancellation via `sessionMethods.cancelled(call.callId)` and stream progress via `sessionMethods.progress(call.callId, data)`. */
export type SessionMethodHandler<T = BridgeJsonValue> = (call: SessionMethodCall) => Promise<SessionMethodReply<T>>;
export type SubmitCheckRequest = {
  entry: 'submit' | 'branch' | 'steer'; branchId: string;
  user?: import('./branch-services.js').UserInput | null; mode: import('./branch-services.js').InputMode;
};
export type SubmitCheckResult<W> = { kind: 'proceed'; blocks: string[]; warnings: W[] }
  | { kind: 'block'; message: string };
export interface SubmitChecks {
  register(name: string, check: (request: SubmitCheckRequest, cancelled: () => Promise<void>) => SubmitCheckResult<string> | Promise<SubmitCheckResult<string>>): Promise<void>;
  check(request: SubmitCheckRequest, cancelled: () => void | Promise<void>): Promise<import('./branch-services.js').SubmitCheckAnswer>;
}

export type CallChannelErrorCode = import('./branch-services.js').CallChannelError['code'];

/** Process data face `sessionFiles`; errors reject with SessionFileFailure {code,message}. */
export interface SessionFiles {
  put(request: { sessionId: string; name: string; content: string }): Promise<StoredSessionFile>;
  import(request: { sessionId: string; name: string; source: string }): Promise<StoredSessionFile>;
  read(request: { sessionId: string; fileId: string; offset: number }): Promise<{ data: string; eof: boolean }>;
  size(request: { sessionId: string; fileId: string }): Promise<number | bigint>;
  register(request: { sessionId: string; path: string }): Promise<{}>;
  owns(request: { sessionId: string; path: string }): Promise<{ owned: boolean }>;
  ownedPaths(request: { sessionId: string }): Promise<{ paths: string[] }>;
}
export interface StoredSessionFile { fileId: string; path: string; bytes: number }

export type AccountTitleReply =
  { kind: 'generated'; title: string } |
  { kind: 'unavailable'; reason: 'unsupported_provider' | 'account_unavailable' | 'disabled' | 'not_entitled' | 'quota_exhausted' | 'service_reloading' } |
  { kind: 'failed' } |
  { kind: 'cancelled' };
/** A route's credential value and generation; rejection names `generation`. */
export interface AccountCredential {
  generation: string;
  protocol: string; baseUrl: string; headers: Record<string, string>; bearer: string;
  account: JsonObject;
}
/** The Dim account owner's process data face; credentials remain with the owner. */
export interface DimAccount {
  availability(): Promise<{ available: boolean }>;
  /** Resolves on the owner's next availability change. */
  subscribe(cancelled: () => void | Promise<void>): Promise<{ available: boolean }>;
  catalog(cancelled: () => void | Promise<void>): Promise<{ account: JsonObject; models: JsonObject[] }>;
  credential(request: { providerId: string; modelId: string }, cancelled: () => void | Promise<void>): Promise<AccountCredential>;
  /** A stale generation is a no-op, so it never signs out its successor. */
  rejected(request: { generation: string }, cancelled: () => void | Promise<void>): Promise<void>;
  /** Rejects with unavailable, search_failed, cancelled or reloading; abandoning the call cancels the request. */
  search(request: { query: string; count: number }, cancelled: () => void | Promise<void>): Promise<{
    results: { title: string; url: string; snippet: string; publishedAt?: string }[]
  }>;
  title(request: { providerId: string; text: string }, cancelled: () => void | Promise<void>): Promise<AccountTitleReply>;
}

export interface WorktreeDirectory { repository: string; root: string }
/** One Session's recorded managed-worktree creation: the Session, the directory's Git common directory and root, and the canonical source workspace the worktree was created from. */
export type WorktreeOrigin = { sessionId: string; repository: string; root: string; source: string }
export type TimelineReadScope = import('./branch-services.js').TimelineReadScope;
export type StoredAgentProfile = {
  name: string; description: string; systemPrompt: string; tools?: string[]; model?: ModelId;
};
export type StoredProviderSelection = { provider_id: string; model_id: string; version: number };
export interface SqliteStorage {
  storageReport(request: Record<string, never>): Promise<{ databaseBytes: number; walBytes: number; reclaimableBytes: number }>;
}

/** Process repository operations for trusted plugins, generated from SessionStore's
 * methods: Rust callers and other languages call the same operations. Ids are not
 * scoped to the caller. Create/fork admit only lowercase ASCII ids — one to
 * sixty-four characters of `[a-z0-9_-]`, never a Windows reserved device name;
 * delete applies only the single normal path component check. */
export type Store = import('./branch-services.js').SessionStore;

/** `store.catalog`'s request (`protocol::Catalog`). Declared by hand because the
 * generator cannot read its decoding: the optional fields may be omitted but not
 * `null`, and `cwd` is one workspace path or a non-empty list of them. */
export type StoreCatalogRequest = {
  limit?: number;
  cursor?: string;
  query?: string;
  cwd?: string | string[];
  /** The Sessions this read selects, as a set of ids (#2246). */
  sessionIds?: string[];
  withPreview?: boolean;
  withInternal?: boolean;
  withAcpSessions?: boolean;
  withAcpHistory?: boolean;
  withAutomationSessions?: boolean;
  includeClosed?: boolean;
};
/** A stored Session row's fields (`protocol::SessionInfo`). The title fields are
 * one flattened group, all present or all absent. */
export type StoreSessionInfo = {
  sessionId: string;
  cwd: string;
  model: import('./branch-services.js').ModelId;
  createdAt: number | bigint;
  running: boolean;
  sequence: number | bigint;
  attachedClients: number | bigint;
  agentId?: string;
  origin?: import('./branch-services.js').SessionOrigin;
  parentSessionId?: string;
} & Partial<{
  title: string | null;
  titleSource: 'auto' | 'manual' | null;
  titleRevision: number | bigint;
}>;
/** One `store.catalog` row (`protocol::SessionSummary`): the Session's fields,
 * the attention counts as a flattened group that is all present or all absent,
 * and the row's own fields. */
export type StoreSessionSummary = StoreSessionInfo
  & Partial<{
    pendingApprovalCount: number | bigint;
    pendingQuestionCount: number | bigint;
    lastAttentionAt: number | bigint;
  }>
  & {
    preview?: string;
    updatedAt: number | bigint;
    /** Whether this daemon closed the Session; only a read that asked for closed Sessions lists it. */
    closed: boolean;
    /** The canonical source workspace of the managed worktree the Session was created in. */
    sourceCwd?: string;
    branches?: {
      defaultBranchId: string;
      branchCount: number | bigint;
      openBranchCount: number | bigint;
      hasBranches: boolean;
    };
  };

/** Session Timeline storage binding; resource-faces §5. Generated from TimelineStoreFace's
 * methods; native append stays beside its state owner. */
export type StoredTimelineEvent = import('./branch-services.js').StoredEvent;
export type TimelineTrace = import('./branch-services.js').TimelineTrace;
export type StoredTimelineBranch = import('./branch-services.js').StoredBranch;
export interface TimelineRecoverySnapshot {
  sequence: number | bigint;
  event_id: string;
  interpreter: string;
  state: string;
}
export type TimelineStoreCompletion = import('./branch-services.js').CommitNotice;
export type TimelineAppend = import('./branch-services.js').TimelineAppend;
export type TimelineStore = import('./branch-services.js').TimelineStoreFace;

export type FsEntryName = string | { Unix: number[] } | { Windows: number[] };

export type SkillIssue =
  | { kind: 'invalidManifest'; path: string; reason: string }
  | { kind: 'unreadable'; path: string; reason: string }
  | { kind: 'rootUnreadable'; root: string; reason: string }
  | { kind: 'scanLimitReached'; root: string };

export type HookSourceSnapshot = {
  id: string;
  path: FsEntryName | null;
  enabled: boolean;
  state: 'ok' | 'missing' | { invalid: string };
  document: BridgeJsonValue | null;
};

/** The ToolRegistry owner's read-only source status view. */
export interface ToolSourceRejection { version: string; reason: string }
export interface ToolSourceStatus { adopted?: string | null; rejected?: ToolSourceRejection | null }
export type ToolSourcesState = Record<string, ToolSourceStatus>
export interface ToolSourcesView {
  get(): Promise<ToolSourcesState>
  observe(onState: (state: ToolSourcesState) => void | Promise<void>): Promise<void>
}
