# Durable Handles Formal Model Source Map

Maps each implemented `DurableHandles.tla` and `HandleReplay.tla` action to the corresponding Rust code in `duroxide` on branch `waldemort/issue-79-p3a` (stacked on `waldemort/issue-79-p2`).
Rollover carry, owner-end cleanup, and mixed-fleet actions ship in `p3b`; owned activities and `wait_on_any` ship in `p3c`.

## `HandleReplay.tla` (Part `p2` — Rule `H30` and Version Switch)

| TLA+ Action / Operator | File and lines | Symbol / Guard |
|---|---|---|
| `PollRule` selection (`"Legacy"` vs `"GroupBoundary"`) | `src/runtime/replay_engine.rs:26-40`, `src/runtime/replay_engine.rs:721-743` | `REPLAY_POLL_GROUP_SINCE` (`0.4.0`), `DURABLE_HANDLES_SINCE` (`0.4.0`), `ReplayPollPolicy`, and `ReplayEngine::execute_orchestration_scoped` version-pin resolution from `working_history[0].duroxide_version` (`>= 0.4.0` -> `GroupBoundary` + `handles_enabled`, `< 0.4.0` or invalid -> `Legacy` + `Unsupported`) |
| `Iter`, `EarlyReconcile` (poll-before-event loop, early-return handle check, and `skip` branch) | `src/runtime/replay_engine.rs:807-848`, `src/runtime/replay_engine.rs:933-1009` | `ReplayEngine::execute_orchestration_scoped` replay loop, `reconcile_early_return` (gated on `handles_enabled` and presence of a persisted handle command; ordinary and pre-`0.4.0` executions skip it cleanly), and empty-`emitted_actions` skip for carry-forward `CustomStatusUpdated` / `KeyValue*` events |
| `MatchNext` (`PollRule = "Legacy"` vs `"GroupBoundary"`) | `src/runtime/replay_engine.rs:1011-1407` | `ReplayEngine::apply_history_event`: every recorded command (including `SubOrchestrationScheduled { handle: Some(_) }`, `HandleCancelRequested`, and `HandleReleased`) pops from `emitted_actions` and sets `matched_command = true`. Under `Legacy`, `QueueSubscribed` sets `*must_poll = true` unconditionally. Under `GroupBoundary`, `*must_poll = true` is set iff `matched_command && emitted_actions.is_empty()` |
| `ComplNext` (completions and breadcrumbs) | `src/runtime/replay_engine.rs:1249-1399` | `ReplayEngine::apply_history_event`: completion events including `HandleSettled` deliver their result to the code view and set `*must_poll = true`; `OrchestrationStarted`, cancellation breadcrumbs, and terminal events leave `*must_poll` unchanged |
| `Quies` (live group conversion and quiescence loop) | `src/runtime/replay_engine.rs:867-875`, `src/runtime/replay_engine.rs:1413-1448`, `src/runtime/replay_engine.rs:1501-1595` | `ReplayEngine::convert_emitted_actions` (counts every converted command including handle commands) and `ReplayEngine::run_quiescence_loop` (polls again while a poll adds commands, up to `MAX_QUIESCENCE_ITERATIONS = 100`) |
| `EndTurn` (post-loop poll and breadcrumb reconciliation) | `src/runtime/replay_engine.rs:849-885`, `src/runtime/replay_engine.rs:1450-1499`, `src/runtime/replay_engine.rs:1597-1900` | `ReplayEngine::execute_orchestration_scoped` post-loop poll, `finalize_turn`, and `collect_cancelled_from_context` (filtering ordinary `SubOrchestrationScheduled { handle: None }` only) |

## `HandleReplay.tla` (Part `p3a` — Handle Detach, Wait, Claim, Seed, and Command Replay)

| TLA+ Action / Operator | File and lines | Symbol / Guard |
|---|---|---|
| `Detach`, `Promote`, `Refused` | `src/lib.rs:651-734` | `DurableFuture::detach_handle`: 7-row eligibility check (`Unsupported`, `KindNotSupported`, `ExplicitInstanceId`, `Mapped`, `AlreadyStarted`, `LimitReached`), removes pending start + disarms drop on pending refusal, leaves drop armed on late refusal, rewrites pending `emitted_actions` entry in place and inserts `Running` in code view on success |
| `HistorySeed`, `LoadedSeed` | `src/runtime/handles.rs:328-340`, `src/runtime/replay_engine.rs:741-743` | `HandleTable::first_seed_in_history` extracts the id seed from the first marked `SubOrchestrationScheduled` event in `working_history` and preloads `ctx.set_handle_seed` before poll 1 |
| `FoldEv`, `FoldFrom` | `src/runtime/handles.rs:318-402` | `HandleTable::fold_history` and `HandleTable::apply_event`: monotonic forward-only fold (`Running < CancelRequested < Settled < Released`) |
| `WaitRes`, `WaitStep`, `Claim` | `src/lib.rs:894-916` | `DurableHandleWait::poll`: reads code view (`Unsupported`, `Unknown`, `Pending`, or `Ready(DurableHandleClaim)`); dropping wait or claim writes no history and cancels nothing |
| `Matches` | `src/runtime/replay_engine.rs:2404-2435` | `command_matches_event_kind`: matches `OwnedSubOrchestration` (`name`, `input`, `instance`, `handle`), `CancelHandle` (`handle`, ignoring `reason`), and `ReleaseHandle` (`handle`, `reason`) |

## `DurableHandles.tla` (Part `p3a` — Single-Execution Handle Protocol)

| TLA+ Action / Operator | File and lines | Symbol / Guard |
|---|---|---|
| `DrawOrReuse` | `src/runtime/handles.rs:166-175`, `src/lib.rs:701-703` | `draw_handle_seed` draws a uniform 62-bit random seed in `[2^62, 2^63 - 1]` (from the low 64 bits of `Uuid::new_v4().as_u128()` with variant bits masked) on the first successful detach when no seed exists in history |
| `LinkFields` | `src/runtime/handles.rs:230-238`, `src/lib.rs:705-706`, `src/runtime/execution.rs:229-245` | `encode_child_wire_ids` packs `(seed, 2^52 + execution*2^20 + position)` into `(parent_execution_id, parent_id)` on `WorkItem::StartOrchestration` |
| `Decode` | `src/runtime/handles.rs:243-261` | `decode_child_wire_ids` validates `parent_id in [2^52, 2^53)`, `seed in [2^62, 2^63 - 1]`, `execution >= 1`, `position >= 1` |
| `Route`, `DispAt`, `SettleRec` | `src/runtime/handles.rs:361-422`, `src/runtime/replay_engine.rs:164-285` | `ReplayEngine::prep_completions` intercepts child replies with `parent_id >= 2^52` before execution/duplicate/kind checks, checks `HandleTable::settle_disposition`, writes `HandleSettled` once (never aborting on child system failure), drops duplicates and unmatched replies, and drops ordinary replies targeting marked schedules |
| `OpOk`, `ApplyOp` | `src/lib.rs:946-1025`, `src/lib.rs:3270-3319` | `DurableHandleClaim::{take, take_typed}`, `OrchestrationContext::{cancel_handle, release_handle}` enforce state-based transitions on the code view and emit `CancelHandle` / `ReleaseHandle` commands |
| `DetachHandle`, `RefusePending` | `src/lib.rs:651-734` | `DurableFuture::detach_handle` marks pending schedules before drain, suppresses pending starts on refusal, and preserves ordinary drop cancellation on late refusal |
| `OpStart`, `OpCancel`, `EndCancel` | `src/runtime/execution.rs:229-342`, `src/runtime/execution.rs:437-512` | Dispatches owned `StartOrchestration` before `CancelInstance` on `Continue` and `ContinueAsNew` (`OpStart`, `OpCancel`, `H3`); on terminal endings (`Completed`, `Failed`, `Cancelled`), suppresses starts and same-turn cancels (`H4`, `H16`) and skips settled handles (`EndCancel`; full owner-end cleanup of all running handles ships in `p3b`); excludes marked schedules from ordinary `get_outstanding_schedule_ids` |
