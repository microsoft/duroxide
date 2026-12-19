# Durable Handles Formal Model Source Map

Maps each implemented `DurableHandles.tla` and `HandleReplay.tla` action to the corresponding Rust code in `duroxide` on branch `waldemort/issue-79-p3a` (stacked on `waldemort/issue-79-p2`).
Rollover carry, owner-end cleanup, and mixed-fleet actions ship in `p3b`; owned activities and `wait_on_any` ship in `p3c`.

## `HandleReplay.tla` (Part `p2` — Rule `H30` and Version Switch)

| TLA+ Action / Operator | File and lines | Symbol / Guard |
|---|---|---|
| `PollRule` selection (`"Legacy"` vs `"GroupBoundary"`) | `src/runtime/replay_engine.rs:26-40`, `src/runtime/replay_engine.rs:747-768` | `REPLAY_POLL_GROUP_SINCE` (`0.4.0`), `DURABLE_HANDLES_SINCE` (`0.4.0`), `ReplayPollPolicy`, and `ReplayEngine::execute_orchestration_scoped` version-pin resolution from `working_history[0].duroxide_version` (`>= 0.4.0` -> `GroupBoundary` + `handles_enabled`, `< 0.4.0` or invalid -> `Legacy` + `Unsupported`) |
| `Iter` (poll-before-event loop, early-return check, and `skip` branch) | `src/runtime/replay_engine.rs:832-872`, `src/runtime/replay_engine.rs:959-1035` | `ReplayEngine::execute_orchestration_scoped` replay loop, `reconcile_early_return` (enforcing unmatched persisted handle commands fail with nondeterminism), and empty-`emitted_actions` skip for carry-forward `CustomStatusUpdated` / `KeyValue*` events |
| `MatchNext` (`PollRule = "Legacy"` vs `"GroupBoundary"`) | `src/runtime/replay_engine.rs:1037-1433` | `ReplayEngine::apply_history_event`: every recorded command (including `SubOrchestrationScheduled { handle: Some(_) }`, `HandleCancelRequested`, and `HandleReleased`) pops from `emitted_actions` and sets `matched_command = true`. Under `Legacy`, `QueueSubscribed` sets `*must_poll = true` unconditionally. Under `GroupBoundary`, `*must_poll = true` is set iff `matched_command && emitted_actions.is_empty()` |
| `ComplNext` (completions and breadcrumbs) | `src/runtime/replay_engine.rs:1275-1425` | `ReplayEngine::apply_history_event`: completion events including `HandleSettled` deliver their result to the code view and set `*must_poll = true`; `OrchestrationStarted`, cancellation breadcrumbs, and terminal events leave `*must_poll` unchanged |
| `Quies` (live group conversion and quiescence loop) | `src/runtime/replay_engine.rs:891-900`, `src/runtime/replay_engine.rs:1439-1474`, `src/runtime/replay_engine.rs:1527-1620` | `ReplayEngine::convert_emitted_actions` (counts every converted command including handle commands) and `ReplayEngine::run_quiescence_loop` (polls again while a poll adds commands, up to `MAX_QUIESCENCE_ITERATIONS = 100`) |
| `EndTurn` (post-loop poll and breadcrumb reconciliation) | `src/runtime/replay_engine.rs:873-910`, `src/runtime/replay_engine.rs:1476-1525`, `src/runtime/replay_engine.rs:1622-1925` | `ReplayEngine::execute_orchestration_scoped` post-loop poll, `finalize_turn`, and `collect_cancelled_from_context` (filtering ordinary `SubOrchestrationScheduled { handle: None }` only) |

## `HandleReplay.tla` (Part `p3a` — Handle Detach, Wait, Claim, Seed, and Command Replay)

| TLA+ Action / Operator | File and lines | Symbol / Guard |
|---|---|---|
| `Detach`, `Promote`, `Refused` | `src/lib.rs:651-732` | `DurableFuture::detach_handle`: 7-row eligibility check (`Unsupported`, `KindNotSupported`, `ExplicitInstanceId`, `Mapped`, `AlreadyStarted`, `LimitReached`), removes pending start + disarms drop on pending refusal, leaves drop armed on late refusal, rewrites pending `emitted_actions` entry in place and inserts `Running` in code view on success |
| `HistorySeed`, `LoadedSeed` | `src/runtime/handles.rs:336-348`, `src/runtime/replay_engine.rs:766-768` | `HandleTable::first_seed_in_history` extracts the id seed from the first marked `SubOrchestrationScheduled` event in `working_history` and preloads `ctx.set_handle_seed` before poll 1 |
| `FoldEv`, `FoldFrom` | `src/runtime/handles.rs:326-410` | `HandleTable::fold_history` and `HandleTable::apply_event`: monotonic forward-only fold (`Running < CancelRequested < Settled < Released`) |
| `WaitRes`, `WaitStep`, `Claim` | `src/lib.rs:892-914` | `DurableHandleWait::poll`: reads code view (`Unsupported`, `Unknown`, `Pending`, or `Ready(DurableHandleClaim)`); dropping wait or claim writes no history and cancels nothing |
| `Matches` | `src/runtime/replay_engine.rs:2423-2454` | `command_matches_event_kind`: matches `OwnedSubOrchestration` (`name`, `input`, `instance`, `handle`), `CancelHandle` (`handle`, ignoring `reason`), and `ReleaseHandle` (`handle`, `reason`) |

## `DurableHandles.tla` (Part `p3a` — Single-Execution Handle Protocol)

| TLA+ Action / Operator | File and lines | Symbol / Guard |
|---|---|---|
| `DrawOrReuse` | `src/runtime/handles.rs:171-180`, `src/lib.rs:701-703` | `draw_handle_seed` draws a uniform random seed in `[2^62, 2^63 - 1]` on the first successful detach when no seed exists in history |
| `LinkFields` | `src/runtime/handles.rs:238-246`, `src/runtime/execution.rs:229-249` | `encode_child_wire_ids` packs `(seed, 2^52 + execution*2^20 + position)` into `(parent_execution_id, parent_id)` on `WorkItem::StartOrchestration` |
| `Decode` | `src/runtime/handles.rs:251-269` | `decode_child_wire_ids` validates `parent_id in [2^52, 2^53)`, `seed in [2^62, 2^63 - 1]`, `execution >= 1`, `position >= 1` |
| `Route`, `DispAt`, `SettleRec` | `src/runtime/handles.rs:369-430`, `src/runtime/replay_engine.rs:163-310` | `ReplayEngine::prep_completions` intercepts child replies with `parent_id >= 2^52` before execution/duplicate/kind checks, checks `HandleTable::settle_disposition`, writes `HandleSettled` once (never aborting on child system failure), drops duplicates and unmatched replies, and drops ordinary replies targeting marked schedules |
| `OpOk`, `ApplyOp` | `src/lib.rs:944-1023`, `src/lib.rs:3267-3316` | `DurableHandleClaim::{take, take_typed}`, `OrchestrationContext::{cancel_handle, release_handle}` enforce state-based transitions on the code view and emit `CancelHandle` / `ReleaseHandle` commands |
| `DetachHandle`, `RefusePending` | `src/lib.rs:651-732` | `DurableFuture::detach_handle` marks pending schedules before drain, suppresses pending starts on refusal, and preserves ordinary drop cancellation on late refusal |
| `OpStart`, `OpCancel` | `src/runtime/execution.rs:229-335`, `src/runtime/execution.rs:434-465` | Dispatches owned `StartOrchestration` before `CancelInstance` on `Continue` and `ContinueAsNew` (`H3`); suppresses starts and same-turn cancels on terminal endings (`H4`, `H16`); excludes marked schedules from ordinary `get_outstanding_schedule_ids` |
