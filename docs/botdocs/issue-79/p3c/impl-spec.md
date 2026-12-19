# Issue 79 Part 3c: Implementation Specification

**Status:** Implementation plan (`p3c`, stacked on `waldemort/issue-79-p3b` at `9846df80`, PR #95)  
**Issue:** `microsoft/duroxide#79` · **Branch:** `waldemort/issue-79-p3c` · **Owner:** `@affandar`

---

## 1. Scope and Execution Order

This part implements tasks 13 through 16 of `05-plan.md` section 5 in strict TDD order.
Each task starts with failing tests from `test-spec.md` before changing product code.

| Step | Task | Rules | Primary files |
|---:|---|---|---|
| 1 | Formal models import (`ActivityDetach.tla`, `WaitAnyReplay.tla`, 27 cases) | Gate F4 | `docs/formal/activity-handles/*` |
| 2 | Task 13: Wire types, additive `Provider` capability, and `detach_handle` for activities | `H38`, `H39`, `H42` | `src/lib.rs`, `src/providers/mod.rs`, `src/providers/instrumented.rs`, `src/runtime/handles.rs`, `src/runtime/execution.rs` |
| 3 | Task 14: Worker metadata, marked replies, and SQLite atomic cancel-vs-completion transaction | `H40`, `H41` | `src/runtime/dispatchers/worker.rs`, `src/providers/sqlite.rs` |
| 4 | Task 15: Owned activity reply routing, cleanup exclusions, rollover carry, owner-end cancels, telemetry | `H39`, `H22`–`H27`, `H35`–`H37` | `src/runtime/replay_engine.rs`, `src/runtime/state_helpers.rs`, `src/runtime/execution.rs`, `src/runtime/dispatchers/orchestration.rs`, `src/runtime/mod.rs` |
| 5 | Task 16: `ctx.wait_on_any(&handles)` and `DurableHandleAnyWait` | `H43`–`H46` | `src/lib.rs`, `src/runtime/handles.rs` |
| 6 | Provider validations, migration guide, and `TLA+:` annotations | `H38`–`H46`, Gate F4 | `src/provider_validation/handles.rs`, `tests/sqlite_provider_validations.rs`, `docs/migration-guide.md`, `docs/formal/activity-handles/SOURCE-MAP.md` |

---

## 2. Task 13: Mark a Pending Activity (`H38`, `H39`, `H42`)

### 2.1 Wire and public types

| File | Symbol | Change |
|---|---|---|
| `src/lib.rs` | `HandleKind` | Add `Activity` variant (`as_str()` returns `"activity"`). |
| `src/lib.rs` | `CarriedHandle` | Add `#[serde(skip_serializing_if = "Option::is_none")] #[serde(default)] pub schedule_id: Option<u64>`. |
| `src/lib.rs` | `EventKind::ActivityScheduled` | Add `#[serde(skip_serializing_if = "Option::is_none")] #[serde(default)] handle: Option<String>`. |
| `src/lib.rs` | `EventKind::OrchestrationStarted` | Add `#[serde(skip_serializing_if = "Option::is_none")] #[serde(default)] owned_activities_unsupported: Option<bool>` (written only as `Some(true)` on incapable `0.4.0+` providers). |
| `src/lib.rs` | `EmittedCommand` | Add `OwnedActivity { action: Action, handle: String }`. |
| `src/providers/mod.rs` | `OwnedActivityMetadata` | New struct with `handle`, `orchestration_name`, and `orchestration_version`. |
| `src/providers/mod.rs` | `OwnedActivityCancel` | New struct with `instance`, `execution_id`, `activity_id`, `handle`, and `cancel_reply: Option<WorkItem>`. |
| `src/providers/mod.rs` | `WorkItem::ActivityExecute` | Add `owned: Option<OwnedActivityMetadata>` (omitted when `None`). |
| `src/providers/mod.rs` | `WorkItem::ActivityCompleted`, `WorkItem::ActivityFailed` | Add `handle: Option<String>` (omitted when `None`). |
| `src/providers/mod.rs` | `Provider` trait | Add `fn supports_owned_activities(&self) -> bool { false }` and default `async fn ack_orchestration_item_with_owned_cancels(...)`. |
| `src/providers/instrumented.rs` | `InstrumentedProvider` | Forward `supports_owned_activities` and `ack_orchestration_item_with_owned_cancels` to `self.inner`. |
| `src/runtime/test_hooks/provider.rs` | `TestProvider` | Forward `supports_owned_activities` and `ack_orchestration_item_with_owned_cancels` through lifecycle hooks. |

### 2.2 Detach eligibility and pending start capture

1. In `src/lib.rs`, change `schedule_activity_typed` and `schedule_activity_on_session_typed` to call `.map_internal(..., false)` instead of `.map(...)` so built-in typed codecs remain detachable while user `.map(...)` returns `NotDetachable::Mapped`.
2. Add `owned_activities_enabled: bool` on `OrchestrationContextInner` (set by `ReplayEngine` from `handles_enabled && self.owned_activities_supported`).
3. In `src/runtime/handles.rs`, add internal `HandleKind::Activity` (`"act"` tag) and `ActivityKind` implementing `HandleKindSpec`.
4. In `DurableFuture::detach_handle` (`src/lib.rs`):
   - Check `!inner.handles_enabled` first -> `Err(Unsupported)`.
   - For `ScheduleKind::Activity { .. }`, check `!inner.owned_activities_enabled` -> `Err(Unsupported)` before marking or starting (`H42`).
   - Validate via `SubOrchestrationKind` or `ActivityKind`; refuse any other kind with `KindNotSupported`.
   - Refuse late detach with `AlreadyStarted` without clearing `self.completed` (ordinary drop rule applies).
   - Refuse `execution_id == 0`, `execution_id > MAX_HANDLE_EXECUTION`, or `next_detach_position > MAX_HANDLE_POSITION` with `LimitReached`.
   - Share `handle_seed` and `next_detach_position` across both kinds.
   - Rewrite the pending `Action::CallActivity` in place into `EmittedCommand::OwnedActivity { action, handle }`, preserving `name`, `input`, `session_id`, and any `.with_tag(...)` set before detach.
   - Insert `Running` into `inner.handle_records` with `HandleKind::Activity` and `schedule_id: None`.
5. Update existing struct literals across `src/` and `tests/` with `<new_field>: None` per `input.relax`, and update the one `p3a` activity-gap assertion in `tests/handle_tests.rs`.

---

## 3. Task 14: Deliver and Cancel (`H40`, `H41`)

### 3.1 Worker dispatcher (`src/runtime/dispatchers/worker.rs`)

| Function | Change |
|---|---|
| `ActivityWorkContext` | Add `owned: Option<OwnedActivityMetadata>`. |
| `process_work_item` | Extract `owned` from `WorkItem::ActivityExecute` into `ActivityWorkContext`. |
| `build_activity_context` | When `ctx.owned` is `Some(meta)`, take `(meta.orchestration_name, meta.orchestration_version)` directly without calling `get_instance_info` or `read_with_execution`. |
| `handle_activity_success` | Set `handle: ctx.owned.as_ref().map(\|o\| o.handle.clone())` on `WorkItem::ActivityCompleted`. |
| `handle_activity_error` | Set `handle: ctx.owned.as_ref().map(\|o\| o.handle.clone())` on `WorkItem::ActivityFailed`. |
| `handle_poison_message` | Set `handle: ctx.owned.as_ref().map(\|o\| o.handle.clone())` on poison `WorkItem::ActivityFailed`. |
| `abandon_cancelled_activity` | Keep existing fenced `abandon_work_item` (never calls `ack_work_item(..., None)`), so transient renewal failures never delete live work. |

### 3.2 SQLite atomic transaction (`src/providers/sqlite.rs`)

1. Override `supports_owned_activities(&self) -> bool { true }`.
2. Factor `ack_orchestration_item` into `ack_orchestration_item_impl(..., owned_activity_cancels: Vec<OwnedActivityCancel>)` and implement `ack_orchestration_item_with_owned_cancels`.
3. Inside the single `begin_write_transaction` block, **after** inserting `worker_items` and **before** validating `instance_locks` and committing:
   - For each `cancel` in `owned_activity_cancels`:
     - Select `(id, work_item)` from `worker_queue` where `instance_id = ? AND execution_id = ? AND activity_id = ?`.
     - Parse `WorkItem` and verify `WorkItem::ActivityExecute { owned: Some(meta), .. }` with `meta.handle == cancel.handle`.
     - If matched, delete that row by `id` (`DELETE FROM worker_queue WHERE id = ?`).
     - If `rows_affected() > 0` and `cancel.cancel_reply` is `Some(reply)`, validate `reply` is `ActivityFailed { handle: Some(h), .. }` with `h == &cancel.handle`, serialize it, and insert into `orchestrator_queue` at `now_ms`.
     - If 0 rows matched, enqueue nothing.
4. Keep `ack_work_item` fenced by `DELETE FROM worker_queue WHERE lock_token = ? AND locked_until > ?` so stale leases and cancelled workers fail permanently without enqueuing replies.
5. Keep all SQLite tables, columns, and `prune_executions` / `prune_executions_bulk` unchanged.

---

## 4. Task 15: Route, Exclude, Carry, and Clean Up (`H39`, `H42`)

### 4.1 Handle table and cancel planning (`src/runtime/handles.rs`)

| Function / Struct | Change |
|---|---|
| `HandleRecord` | Add `pub(crate) schedule_id: Option<u64>`. |
| `HandleTable::first_seed_in_history` | Also scan `EventKind::ActivityScheduled { handle: Some(h), .. }`. |
| `HandleTable::apply_event` | On `EventKind::ActivityScheduled { handle: Some(h), .. }`, insert `Running` with `HandleKind::Activity` and `Some(event.event_id)`. |
| `HandleTable::seed_carried_handles` / `to_carried_handles` | Preserve and emit `schedule_id: rec.schedule_id`. |
| `HandleTable::set_schedule_id` | Bind `schedule_id` onto the code-view record when `ActivityScheduled` gets its `event_id`. |
| `HandleTable::settle_activity_disposition` | Validate `parse_handle_id`, owner match, `HandleKind::Activity`, `parsed.execution == msg_exec`, and `rec.schedule_id == Some(msg_id)` before classifying `Settle`, `Duplicate`, `UnmatchedReleased`, or `UnmatchedMissing`. |
| `OwnerEndCancel` / `plan_owner_end` | Carry `(handle, kind, schedule_id)` so owner-end cleanup builds `CancelInstance` for children and silent `OwnedActivityCancel` (`cancel_reply: None`) for activities. |
| `HandleTurnTelemetry` | Track unmatched replies separately by `PublicHandleKind`. |

### 4.2 Replay engine (`src/runtime/replay_engine.rs`)

1. In `src/runtime/replay_engine.rs`, read `owned_activities_unsupported` from `working_history[0]` (`OrchestrationStarted`) instead of querying the live provider (`handles_enabled && owned_activities_unsupported != Some(true)`).
2. Add `owned_activity_handles: HashMap<u64, String>` and `PendingHandleCancel { handle, reason, retain_reply }`.
3. In `prep_completions`, match `WorkItem::ActivityCompleted { handle: Some(h), .. }` and `WorkItem::ActivityFailed { handle: Some(h), .. }` **before** execution-id, duplicate, and ordinary schedule checks. Never fall through to ordinary handling on mismatch.
4. In `prep_completions` ordinary branch, drop unmarked `ActivityCompleted` / `ActivityFailed` targeting an owned `ActivityScheduled { handle: Some(_), .. }` with a warning.
5. In `reconcile_early_return`, include `EventKind::ActivityScheduled { handle: Some(_), .. }` in `has_handle_command` and in the strict mismatch check (`H29`).
6. Match `EventKind::ActivityScheduled { handle: Some(h), .. }` against `EmittedCommand::OwnedActivity` (comparing `name`, `input`, `session_id`, `tag`, and `handle`) without inserting into `open_schedules`; call `ctx.set_handle_schedule_id(h, event.event_id())`.
7. Require `handle: None` in `action_matches_event_kind` for ordinary `ActivityScheduled`, and preserve pre-`0.4.0` formatting in `format_event_kind_for_mismatch` when `handle: None`.
8. In `convert_emitted_actions`, handle `EmittedCommand::OwnedActivity`, bind `schedule_id`, emit `EventKind::ActivityScheduled { handle: Some(h), .. }`, record `owned_activity_handles`, and push `Action::CallActivity`.

### 4.3 Exclusions, execution commit, and dispatcher (`state_helpers.rs`, `execution.rs`, `orchestration.rs`, `mod.rs`)

| File | Change |
|---|---|
| `src/runtime/state_helpers.rs` | `compute_inflight_activities` matches `EventKind::ActivityScheduled { handle: None, .. }` only. |
| `src/runtime/execution.rs` | `get_outstanding_schedule_ids` matches `EventKind::ActivityScheduled { handle: None, .. }` only. |
| `src/runtime/execution.rs` | `TurnResult::Continue` and non-cap-exceeded `TurnResult::ContinueAsNew` emit `WorkItem::ActivityExecute { owned: Some(...) }` for newly detached activities. |
| `src/runtime/execution.rs` | Build `owned_activity_cancels: Vec<OwnedActivityCancel>` from `turn.handle_cancels()` (suppressing `cancel_reply` if the same turn also released the handle) and from `plan_owner_end` on `Completed`, `Failed`, cap-exceeded `ContinueAsNew`, and `Cancelled`. |
| `src/runtime/dispatchers/orchestration.rs` | Record `owned_activities_unsupported: Some(true)` on `OrchestrationStarted` when starting a `0.4.0+` execution on an incapable provider (including `continue_as_new` successors and poisoned first turns). Refuse and abandon fetched items or turns requiring owned-activity support when the live provider reports `supports_owned_activities() == false`. |
| `src/runtime/dispatchers/orchestration.rs` | Wire `owned_activity_cancels` through `process_orchestration_item`, `fail_orchestration_for_limit`, fallback commit, `fail_orchestration_as_poison`, and `ack_orchestration_with_changes`. |
| `src/runtime/mod.rs` | In `record_post_ack_handle_telemetry`, count `ActivityScheduled { handle: Some(_), .. }` under `"activity"` and report per-kind unmatched replies. |

---

## 5. Task 16: Select a Claim (`H43`–`H46`)

| File | Symbol | Change |
|---|---|---|
| `src/lib.rs` | `DurableHandleError` | Add `Empty` variant (`Display`: `"wait_on_any requires at least one handle"`). |
| `src/lib.rs` | `DurableHandleAnyWait` | New `pub struct` (`Send`, `Debug`) holding `ctx: OrchestrationContext` and `handles: Vec<DurableHandle>`. |
| `src/lib.rs` | `OrchestrationContext::wait_on_any` | Snapshot `handles.to_vec()` in input order and return `DurableHandleAnyWait`. |
| `src/runtime/handles.rs` | `HandleAnyPoll`, `HandleTable::select_any` | Implement exact poll order: empty -> `Empty`; validate all entries before returning -> `Unknown` on any missing/released entry; return lowest settled index -> `Ready(index)`; else `Pending`. |
| `src/lib.rs` | `impl Future for DurableHandleAnyWait` | Check `!inner.handles_enabled` (`Unsupported`), then delegate to `inner.handle_records.select_any(&self.handles)` on the code view. |

---

## 6. Formal Models, Validations, and Documentation

1. Copy all files from `formal/rev312/` into `docs/formal/activity-handles/`. Add `README.md` and `SOURCE-MAP.md`.
2. Add `// TLA+: docs/formal/activity-handles/<Module>.tla <Action>` comments on every covered guard and function in `src/lib.rs`, `src/runtime/handles.rs`, `src/runtime/replay_engine.rs`, `src/runtime/execution.rs`, `src/runtime/dispatchers/worker.rs`, and `src/providers/sqlite.rs`.
3. Add owned-activity provider validation tests to `src/provider_validation/handles.rs` and register them in `tests/sqlite_provider_validations.rs`.
4. Add the `0.4.0` owned-activity source break and rollout facts (`03-runtime-design.md` §10.1) to `docs/migration-guide.md`.
