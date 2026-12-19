# Owned Activity Handles and `wait_on_any` Source Map

Maps each `ActivityDetach.tla` and `WaitAnyReplay.tla` action to the corresponding Rust code in `duroxide` on branch `waldemort/issue-79-p3c` (stacked on `waldemort/issue-79-p3b`).
Every mapped guard carries a matching `// TLA+: docs/formal/activity-handles/<Module>.tla <Action>` annotation in source.

## `ActivityDetach.tla` (Tasks 13–15 — Rules `H38`–`H42`)

| TLA+ Action / Operator | File and lines | Symbol / Guard |
|---|---|---|
| `StartIncapable` | `src/runtime/dispatchers/orchestration.rs:1536-1556, 1895-1915` | Records `owned_activities_unsupported: Some(true)` on `OrchestrationStarted` when a `0.4.0+` execution starts on an incapable provider (`H42`) |
| `DetachIncapableFallback`, `ReplayAfterUpgrade` | `src/runtime/replay_engine.rs:844-856` | `ReplayEngine::execute_orchestration_scoped` reads `owned_activities_unsupported` strictly from `OrchestrationStarted`, never the live provider (`H42`) |
| `ProviderDowngrade` | `src/runtime/dispatchers/orchestration.rs:584-598, 1564-1615` | Dispatcher refuses and abandons fetched items or turns requiring owned-activity support when live provider reports `supports_owned_activities() == false` (`H42`) |
| `Schedule` | `src/lib.rs:4400-4435` | `OrchestrationContext::schedule_activity_internal` emits pending `Action::CallActivity` |
| `DetachHandle`, `LateDetach` | `src/lib.rs:653-795` | `DurableFuture::detach_handle` (`ScheduleKind::Activity` eligibility, `owned_activities_enabled`, pending rewrite to `EmittedCommand::OwnedActivity`, late refusal keeping drop rule) |
| `DrainOrdinary` | `src/lib.rs:2408-2411` | `CtxInner::drain_emitted_commands` drains pending starts after each poll |
| `EndBeforeCommit` | `src/runtime/execution.rs:371-385, 423-437, 731-745` | Terminal arms (`Completed`, `Failed`, `Cancelled`) do not emit starts for same-turn detaches (`H4`) |
| `CommitStart` | `src/runtime/execution.rs:349-360, 625-670`, `src/providers/sqlite.rs:1611-1672` | `TurnResult::Continue` and `ContinueAsNew` emit `WorkItem::ActivityExecute { owned: Some(...) }` and apply same-turn cancels inside one SQLite write transaction |
| `Fetch` | `src/runtime/dispatchers/worker.rs:555-565` | `build_activity_context` reads `orchestration_name` and `orchestration_version` directly from `ctx.owned` without consulting origin history (`H39`) |
| `LoseLease` | `src/runtime/dispatchers/worker.rs:1060-1120, 1210-1285` | `spawn_activity_manager` + `abandon_cancelled_activity` (fenced `abandon_work_item`, never `ack_work_item(..., None)`) |
| `Finish`, `StaleAck` | `src/providers/sqlite.rs:2096-2145` | `SqliteProvider::ack_work_item` (`DELETE FROM worker_queue WHERE lock_token = ? AND locked_until > ?` + atomic `INSERT INTO orchestrator_queue`) |
| `CancelHandle` | `src/runtime/handles.rs:234-262`, `src/runtime/execution.rs:30-66`, `src/providers/sqlite.rs:1611-1672` | `build_owned_activity_cancel`, `dispatch_explicit_handle_cancels`, and SQLite conditional delete-and-enqueue matching `(instance_id, execution_id, activity_id)` and `owned.handle` (`H40`) |
| `Roll` | `src/runtime/handles.rs:691-710`, `src/runtime/state_helpers.rs:328-341`, `src/runtime/execution.rs:845-851` | `HandleTable::to_carried_handles` carries `schedule_id`; `compute_inflight_activities` and `get_outstanding_schedule_ids` exclude `ActivityScheduled { handle: Some(_) }` |
| `Prune` | `src/providers/sqlite.rs:3345-3430` | `SqliteProvider::prune_executions` / `prune_executions_bulk` delete old `history` and `executions` rows while preserving `worker_queue` and `orchestrator_queue` |
| `Deliver`, `ReceiveOther`, `Discard` | `src/runtime/replay_engine.rs:206-278`, `src/runtime/handles.rs:747-783` | `ReplayEngine::prep_completions` + `HandleTable::settle_activity_disposition` (routes marked replies first; checks owner, kind, execution, and `schedule_id`; drops duplicates and unmatched replies without falling back to ordinary handling) |
| `DropWait` | `src/lib.rs:919-1045` | `DurableHandleWait` and `DurableHandleAnyWait` implement no `Drop` side effects |
| `Take` | `src/lib.rs:1060-1135` | `DurableHandleClaim::take` and `take_typed` release the record with `HandleReleaseReason::Read` |
| `GiveUp` | `src/runtime/handles.rs:886-1018`, `src/runtime/dispatchers/orchestration.rs:334-355, 1346-1365, 1900-1925`, `src/providers/sqlite.rs:1611-1672` | `plan_owner_end`, `emit_owner_end_cancels`, and silent delete (`cancel_reply: None`) across `release_handle` and all 7 owner-end paths |

## `WaitAnyReplay.tla` (Task 16 — Rules `H43`–`H46`)

| TLA+ Action / Operator | File and lines | Symbol / Guard |
|---|---|---|
| `Begin` | `src/lib.rs:3439-3447` | `OrchestrationContext::wait_on_any` snapshots `&[DurableHandle]` into `Vec<DurableHandle>` in input order |
| `Pick`, `Observe`, `Legal` | `src/lib.rs:1027-1049`, `src/runtime/handles.rs:716-741` | `DurableHandleAnyWait::poll` + `HandleTable::select_any` (empty -> `Empty`, full-list validation before winner -> `Unknown`, lowest settled zero-based index -> `Ready(index)`, code-view read only, zero mutations) |
| `Take`, `Release` | `src/lib.rs:1060-1135, 3475-3505` | `DurableHandleClaim::take` / `take_typed` and `OrchestrationContext::release_handle` |
| `WriteStep`, `BindGroup`, `ReadStep` | `src/runtime/replay_engine.rs:780-1300, 1595-1715` | `ReplayEngine::execute_orchestration_scoped` group-boundary polling (`H30`) delivering each `HandleSettled` event one at a time without batch lookahead |
