import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { cpSync, mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { test } from 'node:test';

const root = path.resolve(import.meta.dirname, '..');
test('packed plugin service types compile the fixtures and enforce the public call shapes', (t) => {
  const directory = mkdtempSync(path.join(os.tmpdir(), 'dim plugin sdk '));
  t.after(() => rmSync(directory, { recursive: true, force: true }));
  const npmCli = path.join(path.dirname(process.execPath), process.platform === 'win32'
    ? 'node_modules/npm/bin/npm-cli.js' : '../lib/node_modules/npm/bin/npm-cli.js');
  const packed = spawnSync(process.execPath, [npmCli, 'pack', path.join(root, 'npm'),
    '--pack-destination', directory, '--offline', '--ignore-scripts', '--json'], { encoding: 'utf8' });
  assert.equal(packed.status, 0, packed.stderr);
  const archive = path.join(directory, JSON.parse(packed.stdout)[0].filename);
  const packageRoot = path.join(directory, 'node_modules/dimcode');
  mkdirSync(packageRoot, { recursive: true });
  const extracted = spawnSync('tar', ['-xzf', archive, '--strip-components=1', '-C', packageRoot], { encoding: 'utf8' });
  assert.equal(extracted.status, 0, extracted.stderr);
  cpSync(path.join(root, 'runtime/node_modules/@arcships/rutis'),
    path.join(directory, 'node_modules/@arcships/rutis'), { recursive: true });
  const sdkContract = path.join(directory, 'sdk-contract.mts');
  writeFileSync(sdkContract, readFileSync(path.join(root, 'runtime/fixtures/sdk-contract.ts'), 'utf8')
    .replaceAll("'../../npm/plugin.js'", "'dimcode/plugin'"));
  const extensionEvents = path.join(directory, 'extension-events.mts');
  writeFileSync(extensionEvents, readFileSync(path.join(root, 'runtime/fixtures/extension-events.ts'), 'utf8')
    .replaceAll("'../../npm/plugin.js'", "'dimcode/plugin'")
    .replace("'./part-row.ts'", "'./part-row.mjs'"));
  const branchFixture = path.join(directory, 'branch-part.mts');
  writeFileSync(branchFixture, readFileSync(path.join(root, 'runtime/fixtures/branch-part.ts'), 'utf8')
    .replace("'../../npm/plugin.js'", "'dimcode/plugin'").replace("'./part-row.ts'", "'./part-row.mjs'"));
  const partRow = path.join(directory, 'part-row.mts');
  writeFileSync(partRow, readFileSync(path.join(root, 'runtime/fixtures/part-row.ts'), 'utf8')
    .replace("'../../npm/plugin.js'", "'dimcode/plugin'"));
  const permissionsFixture = path.join(directory, 'session-permissions.mts');
  writeFileSync(permissionsFixture, readFileSync(path.join(root, 'runtime/fixtures/session-permissions.ts'), 'utf8')
    .replace("'../../npm/plugin.js'", "'dimcode/plugin'"));
  const eventHubFixture = path.join(directory, 'event-hub-producer.mts');
  writeFileSync(eventHubFixture, readFileSync(path.join(root, 'runtime/fixtures/event-hub-producer.ts'), 'utf8')
    .replace("'../../npm/plugin.js'", "'dimcode/plugin'"));
  const scheduleJobsFixture = path.join(directory, 'schedule-jobs.mts');
  writeFileSync(scheduleJobsFixture, readFileSync(path.join(root, 'runtime/fixtures/schedule-jobs.ts'), 'utf8')
    .replace("'../../npm/plugin.js'", "'dimcode/plugin'"));
  const dimAccountFixture = path.join(directory, 'dim-account.mts');
  writeFileSync(dimAccountFixture, readFileSync(path.join(root, 'runtime/fixtures/dim-account.ts'), 'utf8')
    .replace("'../../npm/plugin.js'", "'dimcode/plugin'"));
  const promptFixtures = ['prompt-consumer', 'prompt-source'].map(name => {
    const file = path.join(directory, `${name}.mts`);
    writeFileSync(file, readFileSync(path.join(root, `runtime/fixtures/${name}.ts`), 'utf8')
      .replaceAll("'../../npm/plugin.js'", "'dimcode/plugin'")
      .replaceAll("'../../npm/branch-services.js'", "'dimcode/branch-services.js'")
      .replace("'./part-row.ts'", "'./part-row.mjs'"));
    return file;
  });
  const waitToolHostFixture = path.join(directory, 'wait-tool-host.mts');
  writeFileSync(waitToolHostFixture, readFileSync(path.join(root, 'runtime/fixtures/wait-tool-host.ts'), 'utf8')
    .replaceAll("'../../npm/plugin.js'", "'dimcode/plugin'")
    .replace("'./part-row.ts'", "'./part-row.mjs'"));
  const collaborationDestinationFixture = path.join(directory, 'collaboration-destination.mts');
  writeFileSync(collaborationDestinationFixture, readFileSync(path.join(root, 'runtime/fixtures/collaboration-destination.ts'), 'utf8')
    .replaceAll("'../../npm/plugin.js'", "'dimcode/plugin'")
    .replace("'./part-row.ts'", "'./part-row.mjs'"));
  const routed = path.join(directory, 'branch-calls.mts');
  writeFileSync(routed, readFileSync(path.join(root, 'runtime/fixtures/branch-calls.ts'), 'utf8')
    .replaceAll("'../../npm/branch-services.js'", "'dimcode/branch-services.js'")
    .replaceAll("'../../npm/plugin.js'", "'dimcode/plugin'"));
  const uiResourcesFixture = path.join(directory, 'ui-resources.mts');
  writeFileSync(uiResourcesFixture, readFileSync(path.join(root, 'runtime/fixtures/ui-resources.ts'), 'utf8')
    .replaceAll("'../../npm/plugin.js'", "'dimcode/plugin'")
    .replaceAll("'../../npm/branch-services.js'", "'dimcode/branch-services.js'")
    .replace("'./part-row.ts'", "'./part-row.mjs'"));
  const uiExtensionsFixture = path.join(directory, 'ui-extensions.mts');
  writeFileSync(uiExtensionsFixture, readFileSync(path.join(root, 'runtime/fixtures/ui-extensions.ts'), 'utf8')
    .replaceAll("'../../npm/plugin.js'", "'dimcode/plugin'"));
  const calls = path.join(directory, 'calls.mts');
  writeFileSync(calls, `
import type { Settings, SourceId, ProjectAuthorized, SettingsFaceErrorThrown, ExecutionSettings, Switches, PromptSettings, PromptText, PromptSuggestionSettings, PromptSuggestionConfig, PermissionRules, PermissionRulesReply, Sessions, SessionPermissions, PermissionState, PermissionPolicy, SessionsErrorThrown, Store, ManagedWorktrees, WorktreeReply, ProviderService, ProviderInvokeReply, PluginFiles, ToolRegistry, ToolExecute, ToolResult, ToolSourcesView, ToolSourcesState, ToolSourcesObserveErrorThrown, ToolErrorThrown, ToolMode, Declarations, GuideEntries, GuideEntryErrorThrown, GuideObserveErrorThrown, SubmitChecks, SubmitCheckAnswer, SubmitCheckErrorThrown, SubmitCheckRegistrationErrorThrown, SessionMethods, SessionMethodHandler, ManagementMethods, MethodHandler, MethodDeclaration, MethodListed, MethodRegistrationErrorThrown, ProcessActivity, ProcessActivityErrorThrown, ShutdownReply, ShutdownErrorThrown, ReservedMethods, ReservedMethodsErrorThrown, SessionConfig, SessionBroadcast, BranchEvent, Services, AgentErrorThrown, MethodReply, CallChannel, CallChannelError, CallChannelErrorThrown, Connection, SessionPresencesReply, ListenAddresses, BoundAddresses, ListenAddressesErrorThrown, EventHub, EventHubDeclaration, EventHubDelivery, EventHubError, EventHubErrorThrown, EventHubFailedCode, EventHubGoneCode, EventHubPublishReply, EventHubSourcesReply, EventHubSubscribeReply, EventHubSubscriptionsReply, ScheduleDelivery, ScheduleJobDeleteReply, ScheduleJobHistoryReply, ScheduleJobListReply, ScheduleJobReply, ScheduleJobs, SchedulerError, SchedulerErrorThrown, CollaborationSession, ApprovalDestination, AgentDescriptionsReply } from 'dimcode/plugin';
import type { ModalityTasks, ModalityTargets, DimAccount } from 'dimcode/plugin';
import type { ToolMetadata } from 'dimcode/plugin';
import type { BridgeJsonValue, JsonValue, PromptEntry, PromptSources, PromptLoadErrorThrown, PromptRegistrationErrorThrown, SessionLanguage, SessionLanguageReply, SessionLanguageChange, Prompt, PromptConfigure, PromptConfigureErrorThrown, ConfigureOutcome, ConfigureUpdate, ContextPreparation, ContextUsage, ContextUsageErrorThrown, CodeModeLine, RunProgram, CodeModeErrorThrown, CodeModeSlots, CodeModeSlotsErrorThrown } from 'dimcode/plugin';
import type { AccountErrorThrown, SessionScope } from 'dimcode/branch-services.js';
declare const sources: PromptSources;
declare const language: SessionLanguage;
declare const promptService: Prompt;
declare const contextPrep: ContextPreparation;
declare const sessionScope: SessionScope;
declare const entry: PromptEntry;
const initialReply: MethodReply<ConfigureUpdate | null> = { kind: 'value', value: await sources.initial() };
const languageGet: Promise<SessionLanguageReply> = language.get();
const languageState: SessionLanguageReply = await languageGet;
const languageVersion: number | bigint = languageState.version;
const languageSet: Promise<SessionLanguageChange> = language.set('en');
const languageChange: SessionLanguageChange = await languageSet;
const languagePrevVersion: number | bigint = languageChange.version;
const languageTarget = { source: 'dim/language', scope: { kind: 'branch' as const, timeline: 'main' } };
const adoptedLanguageVersion: Promise<number | bigint | null> = promptService.adoptedVersion(languageTarget);
const configureReload: Promise<ConfigureOutcome> = promptService.configure({ reload: [languageTarget] });
const configureAdopt: Promise<ConfigureOutcome> = promptService.configure({ sources: [{ target: languageTarget, entry, version: 1 }] });
const configureWithdraw: Promise<ConfigureOutcome> = promptService.configure({ sources: [{ target: languageTarget, entry: null, version: 2 }] });
const configureReq: PromptConfigure = { model: { providerId: 'p', modelId: 'm' }, sources: [{ target: languageTarget, entry: null }], reload: [] };
const routedConfigure: Promise<ConfigureOutcome> = sessionScope.lineCall({ lineId: 'main', service: 'prompt', method: 'configure', args: [configureReq] });
const usageRead: Promise<ContextUsage> = contextPrep.usage();
const routedUsage: Promise<ContextUsage> = sessionScope.lineCall({ lineId: 'main', service: 'contextPreparation', method: 'usage', args: [] });
declare const configureErr: PromptConfigureErrorThrown;
declare const usageErr: ContextUsageErrorThrown;
declare const codeModeLine: CodeModeLine;
declare const codeModeErr: CodeModeErrorThrown;
const codeModeReq: RunProgram = { outerCallId: 'c1', code: 'return 1;', context: { turnId: 't1', requestId: 'r1', branchId: 'main' } };
const codeModeDirect: Promise<import('dimcode/plugin').ToolResult> = codeModeLine.run(codeModeReq);
const codeModeRouted: Promise<import('dimcode/plugin').ToolResult> = sessionScope.lineCall({ lineId: 'main', service: 'codeModeLine', method: 'run', args: [codeModeReq] });
const codeModeErrCode: 'invalid_input' | 'closed' | 'cancelled' | 'runtime' = codeModeErr.code;
declare const codeModeSlots: CodeModeSlots;
declare const codeModeSlotsErr: CodeModeSlotsErrorThrown;
const slotCancel = () => new Promise<void>(() => {});
const slotValue: { ok: number } = await codeModeSlots.run(async () => ({ ok: 1 }), slotCancel);
const slotVoid: null = await codeModeSlots.run(async () => {}, slotCancel);
const slotSync: number = await codeModeSlots.run(() => 42, slotCancel);
const slotSyncVoid: null = await codeModeSlots.run(() => {}, slotCancel);
const slotErrCode: 'closed' | 'cancelled' | 'work_failed' = codeModeSlotsErr.code;
const slotServiceFromMap: CodeModeSlots = (undefined as unknown as Services).codeModeSlots;
// @ts-expect-error codeModeSlots.run requires a cancellation callback.
void codeModeSlots.run(async () => 1);
// @ts-expect-error codeModeSlots.run work returns BridgeJsonValue or void, not a Date.
void codeModeSlots.run(async () => new Date(), slotCancel);
// @ts-expect-error codeModeSlots.run sync work returns BridgeJsonValue or void, not a Date.
void codeModeSlots.run(() => new Date(), slotCancel);
void [codeModeDirect, codeModeRouted, codeModeErrCode, slotValue, slotVoid, slotSync, slotSyncVoid, slotErrCode, slotServiceFromMap];
const configureErrCode: 'invalid_input' | 'source_failed' | 'closed' | 'reloading' | 'cancelled' | 'commit' = configureErr.code;
const usageErrCode: 'not_configured' | 'not_ready' | 'model' | 'read' | 'closed' | 'reloading' = usageErr.code;
// @ts-expect-error prompt.adoptSources was replaced by prompt.configure.
void promptService.adoptSources;
// @ts-expect-error contextPreparation.usageNow was renamed to contextPreparation.usage.
void contextPrep.usageNow;
const routedInitial: Promise<ConfigureUpdate | null> = sessionScope.call({ service: 'promptSources', method: 'initial', args: [] });
const routedCancelled: Promise<boolean> = sessionScope.call({ service: 'promptSources', method: 'cancelled', args: ['prompt-load-1'] });
const routedLanguage: Promise<SessionLanguageReply> = sessionScope.call({ service: 'sessionLanguage', method: 'get', args: [] });
const loadCancelled: Promise<boolean> = sources.cancelled('prompt-load-1');
const regShort: Promise<void> = sources.register('short', async () => null);
const regWithCancel: Promise<void> = sources.register('with-cancel', async (_target, loadId) => {
  const stopped: boolean = await sources.cancelled(loadId);
  return stopped ? null : entry;
});
// @ts-expect-error promptSources.load requires a cancellation callback and is not routable.
void sessionScope.call({ service: 'promptSources', method: 'load', args: [] });
// @ts-expect-error promptSources.register requires a calling row and is not routable.
void sessionScope.call({ service: 'promptSources', method: 'register', args: [] });
// @ts-expect-error promptSources.load requires its cancellation callback.
void sources.load({ source: 'fixture', scope: { kind: 'branch', timeline: 'main' } });
declare const loadErr: PromptLoadErrorThrown;
declare const regErr: PromptRegistrationErrorThrown;
const loadErrCode: 'unknown' | 'cancelled' | 'closed' | 'failed' = loadErr.code;
const regErrCode: 'duplicate' | 'closed' | 'fixed' = regErr.code;
void [languageGet, languageSet, languageVersion, languagePrevVersion, adoptedLanguageVersion, configureReload, configureAdopt, configureWithdraw, routedConfigure, usageRead, routedUsage, configureErrCode, usageErrCode, routedInitial, routedCancelled, routedLanguage, loadCancelled, regShort, regWithCancel, loadErrCode, regErrCode];
const entryReply: MethodReply<PromptEntry> = { kind: 'value', value: entry };
const bridgeInteger: BridgeJsonValue = { nested: [18446744073709551615n] };
const configured: ConfigureUpdate = { sources: [], model: { providerId: 'p', modelId: 'm', metadata: { nested: [18446744073709551615n] }, config: { providerOptions: { xai: { reasoningEffort: 'high' } } } } };
const configuredReply: MethodReply<ConfigureUpdate> = { kind: 'value', value: configured };
// @ts-expect-error method replies carry data, not callbacks.
const invalidReply: MethodReply = { kind: 'value', value: { callback: () => null } };
// @ts-expect-error external client JSON does not carry bigint.
const clientInteger: JsonValue = 18446744073709551615n;
// @ts-expect-error generated JSON metadata cannot contain functions.
const invalidConfig: ConfigureUpdate = { sources: [], model: { providerId: 'p', modelId: 'm', metadata: { callback: () => null } } };
void [initialReply, entryReply, bridgeInteger, configuredReply, invalidReply, clientInteger, invalidConfig];
declare const settings: Settings;
declare const sessions: Sessions;
declare const permissions: SessionPermissions;
declare const store: Store;
declare const managed: ManagedWorktrees;
declare const provider: ProviderService;
declare const files: PluginFiles;
declare const tools: ToolRegistry;
declare const execute: ToolExecute;
declare const methods: SessionMethods;
declare const management: ManagementMethods;
declare const handler: MethodHandler;
declare const sessionHandler: SessionMethodHandler;
declare const hub: EventHub;
declare const typedSessionHandler: SessionMethodHandler<ConfigureUpdate>;
declare const typedHandler: MethodHandler<ConfigureUpdate>;
void methods.register('fixture', [], typedSessionHandler);
void management.register('fixture', [], typedHandler);
void methods.register('fixture', [], async () => initialReply);
void management.register('fixture', [], async () => configuredReply);
void methods.register('fixture', [], async call => {
  const sent: Promise<void> = methods.progress(call.callId, configured);
  await sent;
  const isCancelled: boolean = await methods.cancelled(call.callId);
  void isCancelled;
  await methods.progress(call.callId, entry);
  await methods.progress(call.callId, {});
  // @ts-expect-error progress carries data, not callbacks.
  void methods.progress(call.callId, { callback: () => null });
  // @ts-expect-error Date is not bridge JSON data.
  void methods.progress(call.callId, new Date());
  return { kind: 'value', value: configured };
});
const hasManagementMethod: boolean = await management.holds('example.status');
const managementListed: MethodListed[] = await management.listed();
const hasSessionMethod: boolean = await methods.holds('fixture.read');
const sessionListed: MethodListed[] = await methods.listed();
declare const methodRegErr: MethodRegistrationErrorThrown;
const methodRegCode: 'invalid' | 'reserved' | 'duplicate' | 'closed' = methodRegErr.code;
declare const processActivity: ProcessActivity;
const processActive: boolean = await processActivity.activated();
const processClosing: Promise<void> = processActivity.closing();
const processKeptValue: { kept: number } = await processActivity.keep(async () => ({ kept: 1 }));
const processKeptVoid: null = await processActivity.keep(async () => {});
const processKeptSync: number = await processActivity.keep(() => 42);
const processKeptSyncVoid: null = await processActivity.keep(() => {});
const processHolds: number | bigint = await processActivity.holds();
const shutdownReply: ShutdownReply = await processActivity.shutdown({ force: false });
await processActivity.fault({ code: 'fatal', message: 'boom' });
declare const activityErr: ProcessActivityErrorThrown;
const activityErrCode: 'paused' | 'cancelled' | 'work_failed' = activityErr.code;
declare const shutdownErr: ShutdownErrorThrown;
const shutdownErrCode: 'conflict' = shutdownErr.code;
declare const reserved: ReservedMethods;
await reserved.check({ namespace: 'session.custom', declarations: [{ name: 'session.custom.read', mutating: false }] });
declare const reservedErr: ReservedMethodsErrorThrown;
const reservedErrCode: 'reserved' = reservedErr.code;
// @ts-expect-error processActivity.hold was replaced by processActivity.keep(work).
void processActivity.hold();
// @ts-expect-error processActivity.release was replaced by processActivity.keep(work).
void processActivity.release(1);
// @ts-expect-error keep work returns BridgeJsonValue or void, not a Date.
void processActivity.keep(async () => new Date());
// @ts-expect-error keep sync work returns BridgeJsonValue or void, not a Date.
void processActivity.keep(() => new Date());
void [hasManagementMethod, managementListed, hasSessionMethod, sessionListed, methodRegCode, processActive, processClosing, processKeptValue, processKeptVoid, processKeptSync, processKeptSyncVoid, processHolds, shutdownReply, activityErrCode, shutdownErrCode, reservedErrCode];
// @ts-expect-error nested callbacks cannot be returned through a contributed method.
void methods.register('fixture', [], async () => ({ kind: 'value', value: { callback: () => null } }));
// @ts-expect-error Date is not bridge JSON data.
void management.register('fixture', [], async () => ({ kind: 'value', value: new Date() }));
class Empty {}
// @ts-expect-error constructors are functions, not reply data.
void methods.register('fixture', [], async () => ({ kind: 'value', value: Empty }));
declare const opaque: object;
// @ts-expect-error broad object does not establish that its fields are data.
void management.register('fixture', [], async () => ({ kind: 'value', value: opaque }));
declare const arbitrary: unknown;
// @ts-expect-error unknown input must be validated before replying.
void methods.register('fixture', [], async () => ({ kind: 'value', value: { nested: arbitrary } }));
// @ts-expect-error invalid reply discriminators are not accepted.
void management.register('fixture', [], async () => ({ kind: 'other', value: configured }));

const declarations: MethodDeclaration[] = [{ name: 'example.status', mutating: false, interruption: 'report', progress: false }];
void management.register('example', declarations, handler);
void handler({ callId: 'call', method: 'example.status', params: [1, true] });
// @ts-expect-error a declaration states its interruption and progress.
void management.register('example', [{ name: 'example.status', mutating: false }], handler);
const at = { sessionId: 'session', branchId: 'main' };
const permission: PermissionState = await permissions.permission(at);
const permissionVersion: number | bigint = permission.version;
const livePolicy: PermissionPolicy = permission.policy;
const defaults = await sessions.permissionDefaults({});
const preset: 'read-only' | 'workspace-write' | 'full-access' = defaults.ok ? defaults.value.preset : 'read-only';
const allowed: string[] = livePolicy.allowedTools;
const disallowed: string[] = defaults.ok ? defaults.value.disallowedTools : [];
declare const collaboration: CollaborationSession;
const descriptions: AgentDescriptionsReply = await collaboration.agentDescriptions();
const destination: ApprovalDestination | null = await collaboration.approvalDestination({ memberSessionId: 'member' });
const routedDescriptions = await sessions.call({ sessionId: at.sessionId, service: 'collaborationSession', method: 'agentDescriptions', args: [] });
const routedDestination = await sessions.call({ sessionId: at.sessionId, service: 'collaborationSession', method: 'approvalDestination', args: [{ memberSessionId: 'member' }] });
void [descriptions, destination, routedDescriptions, routedDestination];
declare const permissionError: SessionsErrorThrown;
const permissionCode: 'rejected' | 'routed' | 'no_session' | 'session_closing' | 'session_reloading' | 'session_unavailable' | 'no_line' | 'no_service' | 'not_data_face' | 'method_not_routable' | 'wrong_scope' | 'agent_unknown' | 'session_closed' | 'branch_missing' | 'branch_ended' | 'reloading' | 'future_sequence' | 'ambiguous' | 'publication_unknown' | 'failed' = permissionError.code;
void permissionVersion; void preset; void allowed; void disallowed; void permissionCode;
// @ts-expect-error permission reads require a branch identity.
void permissions.permission({ sessionId: 'session' });
// @ts-expect-error generated permission reads return a value without a sessions envelope.
const permissionEnvelope: { ok: boolean } = await permissions.permission(at);
// @ts-expect-error generated permission versions preserve number | bigint.
const lossyPermissionVersion: number = permission.version;
declare const executionSettings: ExecutionSettings;
declare const promptSettings: PromptSettings;
declare const promptSuggestionSettings: PromptSuggestionSettings;
declare const permissionRules: PermissionRules;
const neverCancel = () => new Promise<void>(() => {});
const switches: Switches = await executionSettings.read(neverCancel);
const promptBase: PromptText = await promptSettings.base(neverCancel);
const promptSummary: PromptText = await promptSettings.summary(neverCancel);
const promptSkills: PromptText = await promptSettings.skills(neverCancel);
const suggestionConfig: PromptSuggestionConfig = await promptSuggestionSettings.read(neverCancel);
const commandRules: PermissionRulesReply = await permissionRules.rules(neverCancel);
void [switches, promptBase, promptSummary, promptSkills, suggestionConfig, commandRules];
const registeredId: SourceId = await settings.register({ source: 'web', userFile: 'web.json', schema: { type: 'object' } });
const settingsDoc: BridgeJsonValue = await settings.read({ source: registeredId, scope: 'user' }, neverCancel);
const changedDoc: BridgeJsonValue = await settings.change({ source: registeredId, scope: { project: 1 } }, async doc => doc, neverCancel);
const userRead = await settings.readUser({ source: 'web', scope: 'user' }, neverCancel);
const userReplaced = await settings.replaceUser({ source: 'web', scope: { project: 1 }, expectedRevision: userRead.revision, document: { maxResults: 10 } }, neverCancel);
const agentDoc = await settings.agentRead({ source: 'web', scope: 'user' }, neverCancel);
const agentSetDoc = await settings.agentSet({ source: 'web', scope: 'user', pointer: '/maxResults', value: 10 }, neverCancel);
const declaredSources = await settings.declaredSources({});
const projectRoot: number | bigint = await settings.authorizeProject({ cwd: '/workspace' }, neverCancel);
const projects: ProjectAuthorized[] = await settings.authorizedProjects();
declare const settingsError: SettingsFaceErrorThrown;
const settingsErrorCode: 'invalid' | 'unknown_source' | 'invalid_scope' | 'invalid_document' | 'user_only' | 'conflict' | 'rejected' | 'unsynced' | 'storage' | 'closed' | 'cancelled' = settingsError.code;
void [settingsDoc, changedDoc, userReplaced, agentDoc, agentSetDoc, declaredSources, projectRoot, projects, settingsErrorCode];
// @ts-expect-error the project scope contains the process-local root number.
void settings.read({ source: registeredId, scope: { project: '/workspace' } }, neverCancel);
// @ts-expect-error owner read requires a SourceId, not a bare source name.
void settings.read({ source: 'web', scope: 'user' }, neverCancel);
// @ts-expect-error CAS requires the revision the client read.
void settings.replaceUser({ source: 'web', scope: 'user', document: {} }, neverCancel);
// @ts-expect-error Settings read takes a cancellation callback.
void settings.read({ source: registeredId, scope: 'user' });
void sessions.launch({ cwd: '/workspace', policy: { preset: 'read-only' } });
const selection: import('dimcode/plugin').LaunchModelRequest = {
  cwd: '/workspace', model: { providerId: 'fixture', modelId: 'pinned' }, reasoningEffort: 'high',
};
const validated: Promise<import('dimcode/plugin').SessionsResult<null>> = sessions.validateLaunchModel(selection);
void validated;
void sessions.launch(selection);
void sessions.validateLaunchModel({ cwd: '/workspace' });
// @ts-expect-error native launch accepts an omitted effort or a string.
void sessions.launch({ cwd: '/workspace', reasoningEffort: null });
// @ts-expect-error native validation also rejects an explicit null effort.
void sessions.validateLaunchModel({ cwd: '/workspace', reasoningEffort: null });
void sessions.call({ sessionId: at.sessionId, lineId: at.branchId, service: 'timelineContext', method: 'input',
  args: [{ submission_id: 'notebook:unique', mode: 'queue', blocks: [{ type: 'raw', text: 'notebook' }] }] });
void sessions.call({ sessionId: at.sessionId, lineId: at.branchId, service: 'timelineContext', method: 'lookup',
  args: ['notebook:unique'] });
void sessions.history({ ...at, atLeast: 1, limit: 10 });
void sessions.call({ sessionId: at.sessionId, lineId: at.branchId, service: 'inputQueue', method: 'withdraw',
  args: [{ input_id: 'input' }] });
void sessions.call({ sessionId: at.sessionId, lineId: at.branchId, service: 'timelineContext', method: 'stop',
  args: ['Stopped by automation'] });
void sessions.call({ sessionId: at.sessionId, lineId: at.branchId, service: 'timelineContext', method: 'idle', args: [] });
void sessions.delete({ sessionId: at.sessionId });
const exists: Promise<{ ok: true; value: { exists: boolean } } | { ok: false; error: { code: string } }> = sessions.exists({ sessionId: at.sessionId });
void exists;
// @ts-expect-error exists reads one Session id and no other field.
void sessions.exists({ sessionId: at.sessionId, branchId: at.branchId });
const declaration: EventHubDeclaration = { source: 'example', guide: 'Events.', types: [{ type: 'example.ping', description: 'A ping', mode: 'queue' }] };
const declared: Promise<void> = hub.declare(declaration);
void declared;
const pingReply: Promise<EventHubPublishReply> = hub.publish({ source: 'example', type: 'example.ping', id: 'ping-1', body: 'hello', to: [{ sessionId: at.sessionId, branchId: 'main', mode: 'steer' }] });
const hubSources: Promise<EventHubSourcesReply> = hub.sources();
const hubSubscribed: Promise<EventHubSubscribeReply> = hub.subscribe({ origin: 'client', types: ['example.*'], match: { channel: 'ops' }, target: { sessionId: at.sessionId, branchId: 'main' }, mode: 'queue' });
const hubListed: Promise<EventHubSubscriptionsReply> = hub.list({ sessionId: at.sessionId });
const hubListedAll: Promise<EventHubSubscriptionsReply> = hub.list({});
const hubUnsubscribed: Promise<void> = hub.unsubscribe({ sessionId: at.sessionId, subscriptionId: 'sub_1' });
void [pingReply, hubSources, hubSubscribed, hubListed, hubListedAll, hubUnsubscribed];
// @ts-expect-error eventHub.sources() crosses the bridge asynchronously.
const syncHubSources: EventHubSourcesReply = hub.sources();
// @ts-expect-error eventHub.list() crosses the bridge asynchronously.
const syncHubList: EventHubSubscriptionsReply = hub.list({});
// @ts-expect-error eventHub.subscribe requires an origin.
void hub.subscribe({ types: ['example.*'], target: { sessionId: at.sessionId } });
// @ts-expect-error eventHub.unsubscribe requires sessionId alongside subscriptionId.
void hub.unsubscribe({ subscriptionId: 'sub_1' });
void [syncHubSources, syncHubList];
const delivery: EventHubDelivery = { status: 'failed', sessionId: at.sessionId, branchId: 'main', subscriptionIds: [], code: 'transport', message: 'unknown' };
const unresolvedDelivery: EventHubDelivery = { status: 'failed', sessionId: at.sessionId, subscriptionIds: [], code: 'branch_missing', message: 'unresolved' };
declare const gone: Extract<EventHubDelivery, { status: 'gone' }>;
declare const failedDelivery: Extract<EventHubDelivery, { status: 'failed' }>;
declare const deliveredDelivery: Extract<EventHubDelivery, { status: 'delivered' }>;
const goneCode: EventHubGoneCode = gone.code;
const failedDeliveryCode: EventHubFailedCode = failedDelivery.code;
const deliveredSequence: number | bigint = deliveredDelivery.sequence;
void [delivery, unresolvedDelivery, goneCode, failedDeliveryCode, deliveredSequence];
// @ts-expect-error delivered sequence values retain number | bigint across the bridge.
const lossyDeliveredSequence: number = deliveredDelivery.sequence;
// @ts-expect-error a gone receipt carries no inputId.
void gone.inputId;
// @ts-expect-error the mode is one of the three input modes.
void hub.publish({ source: 'example', type: 'example.ping', id: 'ping-2', body: 'hello', to: [{ sessionId: at.sessionId, mode: 'replace' }] });
// @ts-expect-error a publish carries a body; only id is optional.
void hub.publish({ source: 'example', type: 'example.ping', id: 'ping-3' });
declare const hubError: EventHubErrorThrown;
const hubCode: 'duplicate_source' | 'invalid_declaration' | 'invalid_event' | 'invalid_params' | 'limit_reached' | 'subscription_unknown' | 'service_reloading' | 'cancelled' | 'no_caller_row' | 'unknown_source' | 'unknown_type' | 'too_large' | 'storage' | 'transport' | 'failed' | 'session_closed' | 'branch_missing' | 'branch_ended' | 'reloading' | 'rejected' | 'ambiguous' | 'publication_unknown' = hubError.code;
const hubErrorData: EventHubError = hubError.data;
void [hubCode, hubErrorData];
declare const scheduleJobs: ScheduleJobs;
const jobList: ScheduleJobListReply = await scheduleJobs.list({}, neverCancel);
const jobFetched: ScheduleJobReply = await scheduleJobs.get({ jobId: 'job-1' }, neverCancel);
const jobCreated: ScheduleJobReply = await scheduleJobs.create({ caller: { sessionId: at.sessionId, branchId: at.branchId }, name: 'nightly', schedule: { at: '2030-01-01T00:00:00Z' }, prompt: 'run' });
const jobUpdated: ScheduleJobReply = await scheduleJobs.update({ jobId: 'job-1', name: 'renamed' });
const jobDeleted: ScheduleJobDeleteReply = await scheduleJobs.delete({ jobId: 'job-1' });
const jobToggled: ScheduleJobReply = await scheduleJobs.setEnabled({ jobId: 'job-1', enabled: false });
const jobRun: ScheduleDelivery = await scheduleJobs.runNow({ jobId: 'job-1' });
const jobHistory: ScheduleJobHistoryReply = await scheduleJobs.history({ jobId: 'job-1', limit: 10 }, neverCancel);
const jobRevision: number | bigint = jobFetched.job.revision;
const jobListFlag: boolean = jobList.launch_model_overrides;
const jobRunId: string = jobRun.run_id;
const deletedJobId: string = jobDeleted.job_id;
void [jobCreated, jobUpdated, jobToggled, jobHistory, jobRevision, jobListFlag, jobRunId, deletedJobId];
// @ts-expect-error job revision retains number | bigint across the bridge.
const lossyJobRevision: number = jobFetched.job.revision;
// @ts-expect-error delete reply carries job_id, not job.
void jobDeleted.job;
// @ts-expect-error scheduleJobs.list requires a cancellation callback.
void scheduleJobs.list({});
// @ts-expect-error scheduleJobs.get requires a cancellation callback.
void scheduleJobs.get({ jobId: 'job-1' });
// @ts-expect-error scheduleJobs.history requires a cancellation callback.
void scheduleJobs.history({ jobId: 'job-1' });
// @ts-expect-error ScheduleJobCaller no longer carries cwd.
void scheduleJobs.create({ caller: { sessionId: at.sessionId, branchId: at.branchId, cwd: '/workspace' }, name: 'bad', schedule: { at: '2030-01-01T00:00:00Z' }, prompt: 'run' });
// @ts-expect-error scheduleJobs.call was retired in favor of typed methods.
void scheduleJobs.call({ action: 'list' });
declare const schedulerError: SchedulerErrorThrown;
const schedulerCode: 'schedule_invalid' | 'schedule_not_found' | 'schedule_conflict' | 'invalid_data' | 'invalid_params' | 'loop_invalid' | 'loop_limit' | 'loop_not_found' | 'session_closed' | 'service_reloading' | 'service_unavailable' | 'io' | 'unsynced' | 'storage' | 'cancelled' = schedulerError.code;
const schedulerErrorData: SchedulerError = schedulerError.data;
void [schedulerCode, schedulerErrorData];
const stored: Promise<{ revision: number | bigint; title?: { text: string; source: 'auto' | 'manual' } | null }> = store.metadata(at.sessionId);
void stored;
const created: Promise<{ worktree: WorktreeReply; result: unknown }> =
  managed.create({ source: '/tmp/source' }, async worktree => ({ result: { worktree } }));
void created;
void managed.list({});
void managed.remove({ taskId: 'abc123', force: false });
void store.associateWorktree(at.sessionId, { repository: '/repo/.git', root: '/worktrees/abc123/repo' }, '/worktrees/abc123/repo');
const titled: Promise<number | bigint> = store.setTitle(at.sessionId, 0, { text: 'Notebook', source: 'manual' });
void titled;
void store.setTitle(at.sessionId, 1, null);
const listed = await store.catalog({ cwd: '/work' }, null, 3, [], [], () => new Promise<void>(() => {}));
const rows: [string, string][] = listed.sessions.map(row => [row.sessionId, row.cwd]);
void rows;
void store.catalog({ cwd: ['/work', '/other'], limit: 10 }, 'agent', 3, [], [], () => new Promise<void>(() => {}));
// @ts-expect-error catalog's optional fields are omitted, not null.
void store.catalog({ limit: null }, null, 3, [], [], () => new Promise<void>(() => {}));
declare const modality: ModalityTasks;
void modality.list();
void modality.list({ state: 'running', limit: 5 });
void modality.status({ task_id: 'mt_1' });
const capabilitySnapshot: Promise<unknown> = modality.capabilities(() => Promise.resolve());
void capabilitySnapshot;
// @ts-expect-error a call that can wait takes the caller's cancellation function.
void modality.wait({ task_id: 'mt_1' });
declare const modalityTargets: ModalityTargets;
void modalityTargets.resolve({ category: 'image', operation: 'understand' }, neverCancel);
// @ts-expect-error modalityTargets.resolve requires a cancellation callback.
void modalityTargets.resolve({ category: 'image', operation: 'understand' });
declare const dimAccount: DimAccount;
declare const accountError: AccountErrorThrown;
const accountErrorCode: 'unavailable' | 'search_failed' | 'invalid_request' | 'cancelled' | 'reloading' | 'failed' = accountError.code;
void [
  accountErrorCode,
  dimAccount.availability(),
  dimAccount.subscribe(neverCancel),
  dimAccount.catalog(neverCancel),
  dimAccount.credential({ providerId: 'dimcode-api-oauth', modelId: 'm' }, neverCancel),
  dimAccount.rejected({ generation: 'epoch:1:1' }, neverCancel),
  dimAccount.search({ query: 'dim', count: 3 }, neverCancel),
  dimAccount.title({ providerId: 'dimcode-api-oauth', text: 'hello' }, neverCancel),
];
// @ts-expect-error DimAccount.search requires a cancellation callback.
void dimAccount.search({ query: 'dim', count: 3 });
// @ts-expect-error DimAccount.credential requires a cancellation callback.
void dimAccount.credential({ providerId: 'dimcode-api-oauth', modelId: 'm' });
// @ts-expect-error DimAccount.rejected requires a cancellation callback and takes generation only.
void dimAccount.rejected({ generation: 'epoch:1:1' });
// @ts-expect-error DimAccount.rejected no longer carries a ticket field.
void dimAccount.rejected({ generation: 'epoch:1:1', ticket: 'old' }, neverCancel);
const titleReply: Promise<ProviderInvokeReply> = provider.invoke({
  request: { providerId: 'provider', modelId: 'title', messages: [{ role: 'user', content: 'hello' }] },
  mode: 'once',
}, () => Promise.resolve());
void titleReply;
void titleReply.then(({ usage }) => {
  const extra: [number | undefined, number | undefined, number | undefined, string | undefined] = [
    usage?.cacheReadTokens, usage?.cacheWriteTokens, usage?.cost, usage?.currency,
  ];
  void extra;
});
void provider.invoke({ request: { providerId: 'provider', modelId: 'title', messages: [] }, mode: 'dialogue' }, () => Promise.resolve());
const adoptedStartup = provider.adoptStartup(
  { target: { modelId: 'startup' }, cwd: '/workspace' },
  async () => ({ sessionId: at.sessionId }),
);
void adoptedStartup;
void provider.retainStartup({ sessionId: at.sessionId, model: { providerId: 'p', modelId: 'm' } });
// @ts-expect-error prepareStartup was replaced by adoptStartup.
void provider.prepareStartup({ target: {}, cwd: '/workspace' });
// @ts-expect-error releaseStartup was removed with admissionId.
void provider.releaseStartup({ admissionId: 'a' });
// @ts-expect-error the mode is once or dialogue.
void provider.invoke({ request: { providerId: 'provider', modelId: 'title', messages: [] }, mode: 'retry' }, neverCancel);
// @ts-expect-error the caller selects the model explicitly.
void provider.invoke({ request: { messages: [] }, mode: 'once' }, neverCancel);
// @ts-expect-error the binding accepts one call object, not positional arguments.
void provider.invoke({ providerId: 'provider', modelId: 'title' }, { });
// @ts-expect-error a title's source is auto or manual.
void store.setTitle(at.sessionId, 1, { text: 'x', source: 'user' });
const page: { data?: string | null; size: number | bigint; eof: boolean } =
  await files.read({ name: 'notebook/state.json', offset: 0, length: 64 });
const transaction: Promise<unknown> = files.withLock(
  { name: 'notebook/state.json' },
  async text => ({ text: 'next', value: { previous: text } }),
);
const streamed: Promise<void> = files.write({ name: 'notebook/blob.bin' }, async () => null);
const replaced: Promise<void> = files.replaceBytes({ name: 'notebook/blob.bin', bytes: 'AA==' });
const whole: string | null = await files.readBytes({ name: 'notebook/blob.bin' });
void [page, transaction, streamed, replaced, whole];
// @ts-expect-error withLock names its file in a request object.
void files.withLock('notebook/state.json', async text => ({ text, value: text }));
// @ts-expect-error withLock's work answers {text, value}.
void files.withLock({ name: 'notebook/state.json' }, async text => text);
// @ts-expect-error read takes one request object with offset and length.
void files.read({ name: 'notebook/state.json' });
// @ts-expect-error replaceBytes takes base64 text, not a binary array.
void files.replaceBytes({ name: 'notebook/blob.bin', bytes: new Uint8Array() });
// @ts-expect-error a line call names the line it reaches.
void sessions.call({ sessionId: at.sessionId, service: 'timelineContext', method: 'idle', args: [] });
// @ts-expect-error policy field spelling follows PermissionPolicy.
void sessions.launch({ cwd: '/workspace', policy: { allowed_tools: [] } });
// @ts-expect-error withLock takes the file request before its work.
void files.withLock({ name: 'state' }, file => file.replace({ version: 1, text: 'state' }));
void execute({
  ...at, turnId: 'turn', callId: 'call', arguments: { text: 'hello' },
  config: { permissionPolicy: { preset: 'read-only', allowedTools: [], disallowedTools: [] },
    cwd: '/workspace', model: { providerId: 'test', modelId: 'model' },
    systemPrompt: '', tools: ['example_echo'], collaborationRole: 'leader' },
}, Promise.resolve());
void methods.register('session.example', [{ name: 'session.example.echo', mutating: false, interruption: 'drain', progress: true }], sessionHandler);
void sessionHandler({ callId: 'call', method: 'session.example.echo', params: { sessionId: 'session' } });
// @ts-expect-error a Session method call names its Session.
void sessionHandler({ callId: 'call', method: 'session.example.echo', params: {} });
void handler({ callId: 'call', method: 'example.status', params: [1, true],
  origin: { connectionId: 'connection' } });
const notificationOrigin: MethodDeclaration = { name: 'example.status', mutating: false,
  interruption: 'report', progress: false, notifications: ['example.changed'] };
void notificationOrigin;
declare const channel: CallChannel;
const serviceChannel: Services['callChannel'] = channel;
const notification: void = await serviceChannel.notify({
  connectionId: 'connection', callId: 'call', method: 'example.changed', params: { step: 'done' } });
const closedConnection: void = await serviceChannel.closed({ connectionId: 'connection' });
void notification; void closedConnection;
// @ts-expect-error a notification names its call and the declared method.
void channel.notify({ connectionId: 'connection', method: 'example.changed' });
const channelCode: 'undeclared' | 'gone' | 'too_large' = (undefined as unknown as CallChannelError).code;
const channelThrownCode: 'undeclared' | 'gone' | 'too_large' = (undefined as unknown as CallChannelErrorThrown).code;
void channelCode; void channelThrownCode;
declare const connectionFace: Connection;
const serviceConnection: Services['connection'] = connectionFace;
const presences: SessionPresencesReply = await serviceConnection.presences({ sessionId: 'session' });
void presences;
declare const listenAddresses: ListenAddresses;
const serviceAddresses: Services['listenAddresses'] = listenAddresses;
const boundAddresses: BoundAddresses = await serviceAddresses.read();
const addressErrorCode: 'invalid_path' = (undefined as unknown as ListenAddressesErrorThrown).code;
void boundAddresses; void addressErrorCode;
const result: ToolResult = { content: [{ type: 'text', text: 'handle: owned-id' }],
  structuredContent: { handle: 'owned-id' }, backgroundTask: { taskId: 'task', wakePolicy: 'manual' },
  blobRefs: [{ blobId: 'blob', sessionId: 'session', kind: 'text', path: '/files/result' }],
  contextMessages: [{ role: 'tool_result', content: [{ type: 'tool_result', tool_use_id: 'call', content: 'done', is_error: false }] }] };
void result;
// @ts-expect-error the foreign call uses neutral identities and arguments, not the native shape.
void execute({ id: 'call', name: 'example_echo', input: {} }, Promise.resolve());
// @ts-expect-error result content is text or typed blocks, not an arbitrary object.
const invalidResult: ToolResult = { content: { handle: 'owned-id' } };
void tools.register({ name: 'example_echo', description: '', source: 'extension', inputSchema: { type: 'object' }, risk: 'session' }, execute);
// @ts-expect-error registered tools declare a Permission risk.
void tools.register({ name: 'example_echo', description: '', source: 'extension', inputSchema: { type: 'object' } }, execute);
// @ts-expect-error MCP identity is host-supplied; a plugin declaration cannot assert a server id.
const forgedServerMetadata: ToolMetadata = { mcpServerId: 'docs' };
// @ts-expect-error MCP identity is host-supplied; a plugin declaration cannot assert an original tool name.
const forgedOriginalMetadata: ToolMetadata = { mcpOriginalToolName: 'lookup/item' };
void [forgedServerMetadata, forgedOriginalMetadata];
// @ts-expect-error C4 does not implement a handoff reply.
const handoff: Awaited<ReturnType<SessionMethodHandler>> = { kind: 'handedOff' };
const record: SessionBroadcast = { kind: 'event', branchId: at.branchId, event: {
  id: 'event', sequence: 1, create_at: 1, type: 'input', name: 'applied', data: {} } };
void record;
const failure: MethodReply = { code: 'invalid_params', message: 'Invalid' };
void failure;
// @ts-expect-error Rpc chooses the wire code; a method returns its application code.
const wireFailure: MethodReply = { code: -32602, appError: 'invalid_params', message: 'Invalid' };
// @ts-expect-error an event record names its branch.
const unscopedRecord: SessionBroadcast = { kind: 'event', event: record.event };
declare const branch: Services;
const session = await branch.sessionScope.describe();
const sessionId: string = session.sessionId;
const restored: boolean = session.restored;
const config: SessionConfig = session.config;
const published: boolean = await branch.sessionLifecycle.activated();
const keptValue: { kept: number } = await branch.sessionScope.keep(async () => ({ kept: 1 }));
const keptVoid: null = await branch.sessionScope.keep(async () => {});
const keptSync: number = await branch.sessionScope.keep(() => 42);
const keptSyncVoid: null = await branch.sessionScope.keep(() => {});
const faultWatch: number | bigint = await branch.sessionLifecycle.observeFault(() => {});
const faultReleased: boolean = await branch.sessionLifecycle.release(faultWatch);
const storeHead: number | bigint = await branch.timelineStore.head({ sessionId: sessionId, branchId: 'main' });
const storeSnap: import('dimcode/plugin').TimelineRecoverySnapshot | null = await branch.timelineStore.latestSnapshot({
  sessionId: sessionId, branchId: 'main', through: storeHead, interpreter: 'sdk',
});
const routedStoreHead: number | bigint = await branch.sessionScope.call({
  service: 'timelineStore', method: 'head', args: [{ sessionId: sessionId, branchId: 'main' }],
});
void sessionId; void restored; void config; void published;
void keptValue; void keptVoid; void keptSync; void keptSyncVoid;
void faultReleased; void storeSnap; void routedStoreHead;
// @ts-expect-error sessionLifecycle.hold was replaced by sessionScope.keep(work).
void branch.sessionLifecycle.hold();
// @ts-expect-error sessionScope.hold does not exist; use keep(work).
void branch.sessionScope.hold();
// @ts-expect-error keep work returns BridgeJsonValue or void, not a Date.
void branch.sessionScope.keep(async () => new Date());
// @ts-expect-error keep sync work returns BridgeJsonValue or void, not a Date.
void branch.sessionScope.keep(() => new Date());
// @ts-expect-error timelineStore.commits carries a listener and is not routable.
void branch.sessionScope.call({ service: 'timelineStore', method: 'commits', args: [{ sessionId: sessionId }, () => {}] });
const cancelled = () => new Promise<void>(() => {});
void branch.dispatcher.listen('counter', ['input/message'], async event => {
  const sequence: number | bigint = event.sequence;
  const data: Record<string, unknown> = event.data;
  void sequence; void data;
});
void branch.dispatcher.consume('counter', ['input/message'],
  async () => 1n,
  async event => { void (event.sequence as number | bigint) });
const cutoff: number | bigint = await branch.dispatcher.committed();
const dispatchState: { sequence: number | bigint; failure?: unknown } = await branch.dispatcher.dispatch();
const reached: Promise<void> = branch.dispatcher.reached(cutoff);
const failedDispatch: Promise<void> = branch.dispatcher.fail({ closed: 'branch closed' });
void [dispatchState, reached, failedDispatch];
// @ts-expect-error dispatcher.changed was replaced by dispatch() and reached().
void branch.dispatcher.changed();
const own: Awaited<ReturnType<Services['timeline']['query']>> = await branch.timeline.query({
  scope: 'branch', include_publishing: true, through: cutoff,
  query: { select: { kind: 'fields', fields: ['id', 'kind'] } },
  page: { limit: 1n },
});
const referencedEntry = await branch.timeline.query({
  scope: 'branch', through: cutoff,
  query: {
    filter: { op: 'compare', left: { kind: 'field', path: 'id' },
      comparison: 'eq', right: { kind: 'value', value: 'prompt-event' } },
    select: { kind: 'fields', fields: ['id', 'data.changes[2].entry'] },
  },
  page: { limit: 1 },
});
void referencedEntry;
void branch.timelineContext.input({ blocks: [{ type: 'raw', text: 'source marker' }], mode: 'queue' });
void branch.timelineTree.create({ parent: 'main', at: cutoff, options: { prompt: 'child', source: { kind: 'host', operation_id: 'create-id' } }, open: null }, cancelled);
void branch.timelineTree.create({ parent: 'main', at: cutoff, options: { prompt: 'child', title: 'ci watch', source: { kind: 'host', operation_id: 'create-id' } }, open: null }, cancelled);
// @ts-expect-error a title is a string; the daemon refuses an explicit null.
void branch.timelineTree.create({ parent: 'main', at: cutoff, options: { prompt: 'child', title: null, source: { kind: 'host', operation_id: 'create-id' } }, open: null }, cancelled);
const directoryRecord = await branch.timelineTree.line('main');
const parentCut: number | bigint | null | undefined = directoryRecord.info.branch_point;
const lineTitle: string | undefined = directoryRecord.info.title;
void lineTitle;
const active: boolean = await branch.branchLifecycle.activated();
const closing: Promise<void> = branch.branchLifecycle.closing();
const identity: { sessionId: string; branchId: string } = await branch.timelineContext.identity();
const waited = await branch.wait.wait({ timeoutMs: 1000 });
const waitReason: 'notification' | 'user_steer' | 'already_notified' | 'timeout' | 'interrupted' = waited.reason;
const routedWait = await branch.sessionScope.lineCall({
  lineId: 'main', service: 'wait', method: 'wait', args: [{ taskId: 'task-1', timeoutMs: 1000 }],
});
const hostDecls = await branch.toolHost.declarations();
const hostOrder: 'concurrent' | 'exclusive' = await branch.toolHost.ordering({ id: 'c1', name: 'read', input: {} });
const resolvedWrite = await branch.toolHost.resolveWrite({ id: 'c1', name: 'write', input: {} }, cancelled);
const routedHostDecls = await branch.sessionScope.call({ service: 'toolHost', method: 'declarations', args: [] });
const routedHostOrder: 'concurrent' | 'exclusive' = await branch.sessionScope.call({
  service: 'toolHost', method: 'ordering', args: [{ id: 'c1', name: 'read', input: {} }],
});
void [waitReason, routedWait, hostDecls, hostOrder, resolvedWrite, routedHostDecls, routedHostOrder];
// @ts-expect-error wait.waitFor was retired in favor of wait.wait({ taskId?, timeoutMs }).
void branch.wait.waitFor({ timeoutMs: 1000 });
// @ts-expect-error wait.wait takes a single request object, not positional arguments with a cancellation callback.
void branch.wait.wait(null, 1000, cancelled);
// @ts-expect-error toolHost.resolveWrite carries a cancellation callback and is not routable.
void branch.sessionScope.call({ service: 'toolHost', method: 'resolveWrite', args: [{ id: 'c1', name: 'write', input: {} }] });
// @ts-expect-error toolHost.execute carries a cancellation callback and is not routable.
void branch.sessionScope.call({ service: 'toolHost', method: 'execute', args: [{ id: 'c1', name: 'read', input: {} }, { turnId: 't', requestId: 'r', branchId: 'main' }] });
const loopState: import('dimcode/plugin').LoopSnapshot = await branch.agentLoop.state();
const loopPhase: 'idle' | 'running' | 'stopping' = loopState.phase;
const compactSeq: number | bigint = await branch.agentLoop.compact();
const stoppedSeq: number | bigint | null = await branch.agentLoop.stopTurn('turn-1', 'stop');
const loopObserved: Promise<void> = branch.agentLoop.observe(snapshot => { void snapshot.turnId; }, cancelled);
const routedLoopState: import('dimcode/plugin').LoopSnapshot = await branch.sessionScope.lineCall({
  lineId: 'main', service: 'agentLoop', method: 'state', args: [],
});
const routedCompact: number | bigint = await branch.sessionScope.lineCall({
  lineId: 'main', service: 'agentLoop', method: 'compact', args: [],
});
const routedStopTurn: number | bigint | null = await branch.sessionScope.lineCall({
  lineId: 'main', service: 'agentLoop', method: 'stopTurn', args: ['turn-1', 'stop'],
});
void sessions.call({ sessionId: at.sessionId, lineId: at.branchId, service: 'agentLoop', method: 'stopTurn', args: ['turn-1', 'stop'] });
declare const loopErr: import('dimcode/plugin').LoopOperationErrorThrown;
const loopErrCode: 'closed' | 'reloading' | 'commit' = loopErr.code;
const modelProgress: import('dimcode/plugin').ModelProgress = await branch.modelProvider.progress();
const progressObserved: Promise<void> = branch.modelProvider.observe(progress => { void progress.textOffset; }, cancelled);
const routedProgress: import('dimcode/plugin').ModelProgress = await branch.sessionScope.lineCall({
  lineId: 'main', service: 'modelProvider', method: 'progress', args: [],
});
void [loopPhase, compactSeq, stoppedSeq, loopObserved, routedLoopState, routedCompact, routedStopTurn, loopErrCode, modelProgress, progressObserved, routedProgress];
// @ts-expect-error compactCommand was renamed to compact.
void branch.agentLoop.compactCommand();
// @ts-expect-error agentLoop.observe requires a cancellation callback.
void branch.agentLoop.observe(() => {});
// @ts-expect-error modelProvider.observe requires a cancellation callback.
void branch.modelProvider.observe(() => {});
// @ts-expect-error agentLoop.observe carries callbacks and is not routable.
void branch.sessionScope.lineCall({ lineId: 'main', service: 'agentLoop', method: 'observe', args: [() => {}, cancelled] });
// @ts-expect-error modelProvider.observe carries callbacks and is not routable.
void branch.sessionScope.lineCall({ lineId: 'main', service: 'modelProvider', method: 'observe', args: [() => {}, cancelled] });
// @ts-expect-error agentLoop.observe is not routable through sessions.call.
void sessions.call({ sessionId: at.sessionId, lineId: at.branchId, service: 'agentLoop', method: 'observe', args: [() => {}, cancelled] });
// @ts-expect-error modelProvider.observe is not routable through sessions.call.
void sessions.call({ sessionId: at.sessionId, lineId: at.branchId, service: 'modelProvider', method: 'observe', args: [() => {}, cancelled] });
declare const failed: AgentErrorThrown;
const code: string = failed.code;
void own; void parentCut; void active; void closing; void identity; void code;
// @ts-expect-error caller Ctx is supplied by the host, not by TypeScript.
void branch.dispatcher.listen({}, 'counter', ['input/message'], () => {});
// @ts-expect-error a handler returns void or a Promise of void.
void branch.dispatcher.listen('counter', ['input/message'], () => 'ack');
// @ts-expect-error native input uses blocks, not the sessions service's rawBlocks.
void branch.timelineContext.input({ rawBlocks: [{ text: 'source marker' }] });
// @ts-expect-error native source field spelling comes from Rust serde.
void branch.timelineTree.create({ parent: 'main', at: 0, options: { prompt: 'child', source: { kind: 'host', operationId: 'id' } }, open: null }, cancelled);
// @ts-expect-error sequence values must retain their number | bigint type.
const lossyCut: number = cutoff;
declare const submitChecks: SubmitChecks;
const checked: SubmitCheckAnswer = await submitChecks.check({ entry: 'branch', branchId: 'main', mode: 'queue' }, cancelled);
await submitChecks.register('sdk', async (_req, checkCancelled) => {
  const wait: Promise<void> = checkCancelled();
  void wait;
  return { kind: 'proceed', blocks: [], warnings: [] };
});
declare const checkErr: SubmitCheckErrorThrown;
declare const checkRegErr: SubmitCheckRegistrationErrorThrown;
const checkErrCode: 'blocked' | 'interrupted' | 'closed' = checkErr.code;
const checkRegErrCode: 'duplicate' | 'invalid' | 'closed' = checkRegErr.code;
// @ts-expect-error submitChecks is a registration point and is not routable.
void branch.sessionScope.call({ service: 'submitChecks', method: 'check', args: [{ entry: 'branch', branchId: 'main', mode: 'queue' }] });
declare const guide: GuideEntries;
await guide.register('session', { markers: ['dim-sdk'], order: 50, text: '<dim-sdk>: example.' });
const composedGuide = await guide.compose({ branch: 'main' });
const observedGuide: Promise<void> = guide.observe({ branch: 'main' }, async () => {});
const routedGuide = await branch.sessionScope.call({ service: 'guideEntries', method: 'compose', args: [{ branch: 'main' }] });
declare const guideErr: GuideEntryErrorThrown;
declare const guideObsErr: GuideObserveErrorThrown;
const guideErrCode: 'invalid_entry' | 'duplicate_marker' | 'too_large' | 'closed' = guideErr.code;
const guideObsErrCode: 'callback' = guideObsErr.code;
// @ts-expect-error guideEntries.register is lifecycle-bound and not routable.
void branch.sessionScope.call({ service: 'guideEntries', method: 'register', args: ['session', { markers: ['dim-sdk'], order: 50, text: 'x' }] });
// @ts-expect-error guideEntries.observe carries a callback and is not routable.
void branch.sessionScope.call({ service: 'guideEntries', method: 'observe', args: [{ branch: 'main' }, () => {}] });
declare const sourcesView: ToolSourcesView;
const sourcesSnapshot: ToolSourcesState = await sourcesView.get();
const observedSources: Promise<void> = sourcesView.observe(async state => { void state; });
const routedSourcesView: ToolSourcesState = await branch.sessionScope.call({ service: 'toolSourcesView', method: 'get', args: [] });
declare const sourcesObsErr: ToolSourcesObserveErrorThrown;
const sourcesObsErrCode: 'callback' = sourcesObsErr.code;
// @ts-expect-error toolSourcesView.observe carries a callback and is not routable.
void branch.sessionScope.call({ service: 'toolSourcesView', method: 'observe', args: [() => {}] });
const toolDecls: Declarations = await tools.declarations();
const toolSources: ToolSourcesState = await tools.sources();
const toolMode: ToolMode = await tools.mode();
const effectiveToolMode: ToolMode = await tools.effectiveMode();
await tools.setMode('normal');
const routedDecls: Declarations = await branch.sessionScope.call({ service: 'toolRegistry', method: 'declarations', args: [] });
const routedMode: ToolMode = await branch.sessionScope.call({ service: 'toolRegistry', method: 'effectiveMode', args: [] });
declare const toolErr: ToolErrorThrown;
const toolErrCode: 'invalid' | 'duplicate' | 'unavailable' | 'reloading' | 'cancelled' | 'execution_failed' | 'closed' = toolErr.code;
// @ts-expect-error toolRegistry.register is lifecycle-bound and not routable.
void branch.sessionScope.call({ service: 'toolRegistry', method: 'register', args: [{ name: 'x', description: '', inputSchema: { type: 'object' }, source: 'extension', risk: 'session' }, execute] });
// @ts-expect-error toolRegistry.adopt is lifecycle-bound and not routable.
void branch.sessionScope.call({ service: 'toolRegistry', method: 'adopt', args: [[], []] });
// @ts-expect-error toolRegistry.run carries cancellation and is not routable.
void branch.sessionScope.call({ service: 'toolRegistry', method: 'run', args: [{ adoption: 'a', call: { id: 'c', name: 'x', input: {} }, caller: { turnId: 't', requestId: 'r', branchId: 'main' } }] });
void [checked, checkErrCode, checkRegErrCode, composedGuide, observedGuide, routedGuide, guideErrCode, guideObsErrCode, sourcesSnapshot, observedSources, routedSourcesView, sourcesObsErrCode, toolDecls, toolSources, toolMode, effectiveToolMode, routedDecls, routedMode, toolErrCode];
`);
  const uiFixture = path.join(directory, 'ui.mts');
  writeFileSync(uiFixture, `
import type { PanelError, PanelModule, PanelServices, TimelinePage } from 'dimcode/ui';
const isClosedBinding = (error: PanelError): boolean => error.name === 'PanelError' && error.code === 'binding_closed';
void isClosedBinding;
import type {
  UiResources, PublishFile, ResourceRef, ResourceStat, ResourcePage, ResourceErrorThrown,
  UiExtensions, RegisterRequest, Directory, UiExtensionsErrorThrown,
} from 'dimcode/plugin';
import type { SessionScope } from 'dimcode/branch-services.js';
declare const resources: UiResources;
declare const extensions: UiExtensions;
declare const scope: SessionScope;
const input: PublishFile = { path: '/workspace/report.txt', mediaType: 'text/plain' };
const reference: ResourceRef = await resources.publishFile(input);
const stat: ResourceStat = await resources.stat({ id: reference.id });
const page: ResourcePage = await resources.read({ id: reference.id, offset: 0, limit: 64 });
const routedStat: ResourceStat = await scope.call({ service: 'uiResources', method: 'stat', args: [{ id: reference.id }] });
const routedPage: ResourcePage = await scope.call({ service: 'uiResources', method: 'read', args: [{ id: reference.id, offset: 0, limit: 64 }] });
await resources.withdraw(reference);
// @ts-expect-error publishFile is bound to the caller lifecycle and not routable.
void scope.call({ service: 'uiResources', method: 'publishFile', args: [input] });
// @ts-expect-error withdraw is bound to the caller lifecycle and not routable.
void scope.call({ service: 'uiResources', method: 'withdraw', args: [reference] });
declare const resourceErr: ResourceErrorThrown;
const resourceCode: 'invalid_params' | 'resource_gone' | 'resource_unavailable' | 'resource_closed' = resourceErr.code;
const registerReq: RegisterRequest = {
  plugin: 'preview',
  name: 'Preview',
  package: {
    kind: 'supported',
    root: '/workspace/preview/ui',
    panels: [{
      id: 'viewer',
      title: { default: 'Preview' },
      entry: 'panel.js',
      placement: 'session-panel',
      requires: ['resources'],
      methods: [],
    }],
  },
};
await extensions.register(registerReq);
const pluginsReply: string[] = await extensions.plugins();
const directory: Directory = await extensions.directory();
const refusal: string | null = await extensions.refusal({ plugin: 'preview' });
const extStat: ResourceStat = await extensions.stat({ generation: 'gen', path: 'panel.js' });
const extPage: ResourcePage = await extensions.read({ generation: 'gen', path: 'panel.js', offset: 0, limit: 64 });
await extensions.withdraw({ plugin: 'preview' });
declare const extErr: UiExtensionsErrorThrown;
const extCode: 'invalid_params' | 'closed' | 'unsupported_version' | 'rejected' | 'resource_gone' | 'resource_unavailable' = extErr.code;
void [stat, page, routedStat, routedPage, resourceCode, pluginsReply, directory, refusal, extStat, extPage, extCode];
const panel: PanelModule<Required<PanelServices>> = {
  mount(root, context) {
    const link = document.createElement('a');
    link.href = context.services.resources.url(reference);
    root.append(link);
    void context.services.session.history?.read({ limit: 10 }).then((page: TimelinePage) => page.events[0]?.data);
    // @ts-expect-error panels cannot access a transport or arbitrary RPC.
    context.call('session.close', {});
    // @ts-expect-error panels cannot publish server files.
    context.services.resources.publishFile(input);
    return () => link.remove();
  },
};
void panel;
`);
  const compiler = path.join(root, 'runtime/node_modules/typescript/bin/tsc');
  const declarations = spawnSync(process.execPath, [compiler,
    '--strict', '--noEmit', '--target', 'ES2022', '--module', 'NodeNext', '--moduleResolution', 'NodeNext',
    path.join(packageRoot, 'plugin.d.ts')], { encoding: 'utf8' });
  assert.equal(declarations.status, 0, declarations.stdout + declarations.stderr);
  const checked = spawnSync(process.execPath, [compiler,
    '--strict', '--noEmit', '--target', 'ES2022', '--module', 'NodeNext', '--moduleResolution', 'NodeNext',
    sdkContract, extensionEvents, ...promptFixtures, waitToolHostFixture, collaborationDestinationFixture, routed, uiResourcesFixture, uiExtensionsFixture, calls, branchFixture, partRow, permissionsFixture, eventHubFixture, scheduleJobsFixture, dimAccountFixture, uiFixture], { encoding: 'utf8' });
  assert.equal(checked.status, 0, checked.stdout + checked.stderr);
});

test('packed web-search switches reject null while omission and booleans compile', (t) => {
  const directory = mkdtempSync(path.join(os.tmpdir(), 'dim web search sdk '));
  t.after(() => rmSync(directory, { recursive: true, force: true }));
  const npmCli = path.join(path.dirname(process.execPath), process.platform === 'win32'
    ? 'node_modules/npm/bin/npm-cli.js' : '../lib/node_modules/npm/bin/npm-cli.js');
  const packed = spawnSync(process.execPath, [npmCli, 'pack', path.join(root, 'npm'),
    '--pack-destination', directory, '--offline', '--ignore-scripts', '--json'], { encoding: 'utf8' });
  assert.equal(packed.status, 0, packed.stderr);
  const archive = path.join(directory, JSON.parse(packed.stdout)[0].filename);
  const packageRoot = path.join(directory, 'node_modules/dimcode');
  mkdirSync(packageRoot, { recursive: true });
  const extracted = spawnSync('tar', ['-xzf', archive, '--strip-components=1', '-C', packageRoot], { encoding: 'utf8' });
  assert.equal(extracted.status, 0, extracted.stderr);
  cpSync(path.join(root, 'runtime/node_modules/@arcships/rutis'),
    path.join(directory, 'node_modules/@arcships/rutis'), { recursive: true });
  const fixture = path.join(directory, 'web-search.mts');
  writeFileSync(fixture, `
import type { InputMessageData, RequestMetadata } from 'dimcode/branch-services.js';
const inputOmitted: InputMessageData = {};
const inputTrue: InputMessageData = { web_search: true };
const inputFalse: InputMessageData = { web_search: false };
// @ts-expect-error Rust rejects an explicit null.
const inputNull: InputMessageData = { web_search: null };
const metadataOmitted: RequestMetadata = {};
const metadataTrue: RequestMetadata = { webSearch: true };
const metadataFalse: RequestMetadata = { webSearch: false };
// @ts-expect-error Rust rejects an explicit null.
const metadataNull: RequestMetadata = { webSearch: null };
void [inputOmitted, inputTrue, inputFalse, inputNull, metadataOmitted, metadataTrue, metadataFalse, metadataNull];
`);
  const compiler = path.join(root, 'runtime/node_modules/typescript/bin/tsc');
  const checked = spawnSync(process.execPath, [compiler,
    '--strict', '--noEmit', '--target', 'ES2022', '--module', 'NodeNext', '--moduleResolution', 'NodeNext',
    fixture], { encoding: 'utf8' });
  assert.equal(checked.status, 0, checked.stdout + checked.stderr);
});
