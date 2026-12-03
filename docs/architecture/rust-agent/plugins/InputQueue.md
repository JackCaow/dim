# InputQueue

The InputQueue plugin registers InputMethods in every Session and InputQueue in every branch.

## InputMethods

Owner: [input_queue.rs](../../../../crates/dim-agent-capabilities/src/input_queue.rs).
Registers the namespace `session.input` with the Session's `sessionMethods`:
`session.input.pending` ([contract](../../../design/input-state-read.md), including
the opt-in [block-presence read](../../../design/input-state-read.md#block-presence-extension)) and
`session.input.withdraw` for every branch of its Session, served through that
branch's InputQueue. It also provides the Session table `submitChecks`, and the check-only face `submitChecksFace` a branch resolves for the same checks
([`SubmitChecks`](../../../../crates/dim-agent-capabilities/src/input_queue.rs)):
Session parts call `submitChecks.register(name, check)` from their own `apply`.
Native and cross-language callers use `submitChecks.check({entry, branchId, user?, mode}, cancelled)`
to run the same registered checks. The
registration is withdrawn when that part unloads. A `session.input.withdraw`
with `steer` validates the operator's content and calls each check registered
now, in name order, before admitting its command;
any block fails the call with `input_blocked` and writes nothing, else each
context that is one runtime marker element becomes a text block after the
steer's own content, and one that is not is dropped with a diagnostic. This is
Hooks A.6.2's generic capability; InputQueue gives the checks no meaning, and
with none registered the validated candidate has no submit-check additions.
The reply carries the named submit-check warnings only with the receipt for
a committed replacement ([Hooks A.6.2](../../../design/plugins/Hooks.md#a62-submit-check-at-the-operator-input-entries)).
The checked candidate is passed inside the withdrawal command, not submitted
as an independent input. Passing checks does not reserve the held input;
InputQueue decides conditional acceptance in sequence order
([Session access A.4](../../../design/contracts/session-access.md#a4-withdrawal)).

### Dependencies

| Service | Purpose |
| --- | --- |
| `S:TimelineTree` | The Session's lines, read through the tree that owns them. |
| `S:SessionScope` | Reach the target line's queue by id. |
| `S:SessionMethods` | Register `session.input` from `apply`, until this part unloads. |

### Events and lifetime

Writes no events itself; InputQueue commits `input/withdraw` and its result.
The registration follows the shared Session method admission: an unload
interrupts a call, and a caller's disconnect cancels nothing. The submit
checks are consulted inside that call; only its own interruption cancels
them. While the part reloads, the withdrawn namespace answers
`service_reloading`.

### Tests

`input_queue.rs`'s unit tests pin the table's own rules
(`checks_run_in_name_order_and_the_first_block_answers`,
`proceeding_checks_add_their_blocks_in_name_order`,
`a_check_that_fails_counts_as_proceed`, `an_interrupted_call_runs_no_check`,
`an_interrupted_call_stops_a_running_check`,
`a_second_check_under_a_name_fails_until_its_part_unloads`,
`an_unloaded_part_withdraws_its_checks`);
[session_methods.rs](../../../../crates/dim-app-server/tests/transport_flow/session_methods.rs)
covers `session.input.withdraw` through Rpc;
[hooks_flow.rs](../../../../crates/dim-agent-capabilities/tests/hooks_flow.rs)
covers a check blocking a steer (`a_blocked_steer_writes_nothing_and_the_old_input_still_applies`);
[submit_checks.rs](../../../../crates/dim-app-server/tests/transport_flow/submit_checks.rs)
covers the table and the Rpc entries.

## InputQueue

Owner: [input_queue.rs](../../../../crates/dim-agent-capabilities/src/input_queue.rs).
Decides when queued, append and steer inputs become applicable and publishes the
observable input queue.

### Dependencies

| Service | Purpose |
| --- | --- |
| `B:Dispatcher` | Hand off restored queue state to live input/turn/interrupt transitions. |
| `B:Timeline` | Commit withdrawal commands and atomic application or withdrawal results. |
| `B:BranchLifecycle` | Start authorization after branch publication and cancel it on close. |
| `S:SessionScope` | Run the Session's submit checks by name (`submitChecksFace.check`) before a Steer candidate is adopted. |
| `P:ProviderConnectionResolver` (optional) | Resolve the model and credential for a protected input. [ModelProvider](ModelProvider.md) owns execution. |

### Data face

`inputQueue` is provided by this branch owner; Rust and wire calls use the same
operations ([service faces §3.4](../../../design/service-faces.md#34-对象句柄拆成操作加-id)).

```text
inputQueue.withdraw(command: {input_id, reason?, steer?})
  -> {status: "deleted", sequence} | {status: "notHeld"}
  -> error {code, message}

inputQueue.pending(request: {inputId, publishedCutoff?})
  -> {pending: boolean}
  -> error {code, message}
```

`inputQueue.pending` is the process data-face pending read. The owner captures the
published head, or uses `publishedCutoff`, waits for dispatch through it, then
reads the queue; an id the branch does not hold answers `false`. An empty
`inputId` is `InvalidInput`. The wait ends normally when dispatch reaches the
cutoff; a part unload or branch close before that ends it with the same
lifecycle errors as the line's own operations.

Writing input is the line's own operation (`timelineContext.input`); a queue
only decides when a held input is released. A plain withdrawal only withdraws,
and answers the base reply: `status` and its own fields at the top level. A
`notHeld` decision never creates a replacement. Plain withdrawal waits for its
result's publication; an unconfirmed accepted outcome is `PublicationUnknown`.
Malformed commands are `InvalidInput`; branch-input failures retain `AgentError` codes.

The optional `steer` candidate makes the call checked. The owner runs the
Session's submit checks through `submitChecksFace` by name, then withdraws and
writes the replacement in one commit, answering `input_blocked` when a check
refuses and writing neither. Only an accepted candidate that wrote a
replacement adds `replacement` and `warnings` beside `status`; a reply that
wrote none, `notHeld` included, carries neither. The face belongs to the generation of
`InputMethods` that provides the table, so a reload of the entry serves the
checks the Session registered since, never an unloaded generation's. A caller
that disconnects cancels nothing
([session-boundary A.1](../../../design/contracts/session-boundary.md#a1-method-contributions)),
so the check it started runs to completion and the entry writes or refuses the
input. An interruption of the entry's own call ends the check:
`session.input.withdraw` drops the withdrawal it asked for, the check's future
goes with it, and nothing is written (Hooks A.6.2). `session.input.withdraw`
also validates the candidate's content and confirms publication before
returning its receipt (A.4).

### Events and lifetime

Consumes `input/message`, `input/consumed`, `input/withdraw`, `input/applied`,
`input/deleted`, `turn/start`, `turn/end` and `stop/interrupt`, including result
facts needed by recovery. Its withdrawal service writes `input/withdraw`;
its decisions produce `input/applied`, `input/deleted` and, only for an accepted
queued-input Steer, the replacement `input/message`. It does not run a model itself.
It writes no queue recovery or node events and holds no historical event list.
An idle append is pending until a driving input; an interrupt is not permission
to start a new turn from previously unapplied input.

When a protected queue entry becomes eligible for release, a tracked task asks
the credential owner to authorize the latest published model configuration.
It passes the configuration and ticket identity without the input body. An
authorized `input/applied` carries that configuration reference and the ticket
policy. An authorization failure writes `input/deleted` with the recorded
reason before advancing the queue. A withdrawal, interrupt, or intervening turn
cancels an outstanding check. Recovery reruns authorization for an entry with
no committed application. [Mobile execution requirements](../../../design/research/mobile-appserver-protocol.md#受限-ios-写入前件)

For an accepted queued-input Steer, the replacement `input/message` precedes
the original input's `input/deleted` in one atomic result batch. A `notHeld`
decision writes neither result nor replacement, even though its command remains
committed, and returns no Steer receipt. The branch service returns its committed
decision. InputMethods confirms an accepted Steer's result publication through
the branch facade before returning its RPC receipt, reporting `publication_unknown`
if publication cannot be confirmed. A retry after a lost reply cannot replace
the deleted input again. A candidate in `input/withdraw.steer` is not itself an
adopted input and never enters model context. The owner contract is
[Session access A.4](../../../design/contracts/session-access.md#a4-withdrawal),
and its durable form is the
[v43 format decision](../../../design/appserver/native-storage-format.md#v43-conditional-queued-input-steer).

Recovery fixes a published cutoff, selects ordinary and handover current members,
then reads first applied/withdraw controls for each page of at most 128 identities.
Two last turn boundaries and an interrupt only when needed determine turn/starting.
It never reads input bodies to recover entries; old missing input modes use
one identity-driven user-presence query for all missing modes in a page, returning only IDs. Applied mode defaults agree with Loop.
Only an owed accepted withdrawal decision loads its optional full checked `steer`
candidate, through the selected command's identity. Recovery never reruns external
submission checks or falls back to full history. A committed replacement/deletion
batch removes the original from current membership and is not recreated.
The first withdrawal owns an owed candidate; later commands cannot replace it.
Owed results retain withdrawal sequence order across current members.
Current entries, queued count, turn, starting and release bits stay in memory.
Necessary applied/deleted output, including an accepted Steer's atomic result,
waits for its commit before publishing the observable queue; pure turn/starting
changes publish after their committed source is handled. Empty or unchanged
transitions do not publish a new count. Closing clears only this generation's
reply waiters, without refreshing the published snapshot.
Public pending semantics still exclude handovers. Old derived recovery records
are ignored; original facts and native member indexes remain authoritative.

### Tests

[host_flows.rs](../../../../crates/dim-agent-capabilities/tests/host_flows.rs):
`steer_and_append_enter_the_current_turn_at_tool_result_while_queue_waits`,
`a_handover_input_is_held_without_being_applied_or_counted`,
`a_handover_input_is_deleted_at_its_turn_end_and_never_reaches_the_model`,
`a_handover_input_for_no_open_turn_is_deleted_on_arrival`,
`a_consumed_handover_input_is_not_deleted_at_turn_end`,
`a_held_handover_input_does_not_steal_the_next_queued_input`,
`a_handover_input_written_while_idle_starts_no_turn`,
`a_withdrawn_handover_input_is_deleted_once`;
[context_flow.rs](../../../../crates/dim-agent-capabilities/tests/context_flow.rs):
`restoring_pending_inputs_runs_each_queued_input_in_its_own_turn`,
`a_restored_queue_writes_one_owed_deletion_for_a_handover_input`.
