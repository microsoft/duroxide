# Issue 79 Part 3b: Implementation Specification

**Status:** Implementation plan (`p3b`, stacked on `waldemort/issue-79-p3a` at `75db3075`)  
**Issue:** `microsoft/duroxide#79` · **Branch:** `waldemort/issue-79-p3b`

This plan implements tasks 8 through 12 of `05-plan.md` section 5 in strict TDD order.
Each step begins with its failing tests, implements the minimal clean change, and confirms the targeted tests pass.

---

## Step 1: Wire Types, Carry Limits, and Struct-Literal Completion (Task 8a)

| File | Symbol / Change |
|---|---|
| `src/lib.rs` | Define and export `CarriedHandle`, `HandleKind` (`#[non_exhaustive]`, `SubOrchestration`), and `CarriedState` (`Running`, `CancelRequested`, `Settled(HandleOutcome)`). Add `#[serde(skip_serializing_if = "Option::is_none")] #[serde(default)] carried_handles: Option<Vec<CarriedHandle>>` to `EventKind::OrchestrationStarted`. |
| `src/providers/mod.rs` | Add `#[serde(skip_serializing_if = "Option::is_none")] #[serde(default)] carried_handles: Option<Vec<CarriedHandle>>` to `WorkItem::ContinueAsNew`. |
| `src/runtime/limits.rs` | Add `MAX_CARRIED_HANDLES` (`256`), `MAX_CARRIED_HANDLES_BYTES` (`1_048_576`), `DEFAULT_HANDLE_CARRY_WARN_RECORDS` (`128`), and `DEFAULT_HANDLE_CARRY_WARN_BYTES` (`524_288`). |
| `src/runtime/handles.rs` | Keep internal `HandleKind` intact (aliasing `crate::HandleKind as PublicHandleKind`) so existing `p3a` unit tests stay byte-identical. Update `HandleTable::apply_event` to fold `OrchestrationStarted.carried_handles` monotonically. Update `HandleTable::first_seed_in_history` to read the seed from `carried_handles` first, then marked schedules. Add `HandleTable::from_carried()`, `HandleTable::to_carried_handles()` (sorted oldest-first by `(execution, position, id)`), `pre_turn_handle_table()`, `pre_turn_handle_table_from_mgr()`, `settled_handles_in_delta()`, `oldest_handles()`, `format_oldest_handles()`, and `build_carry_telemetry()`. |
| Existing literals (`src/`, `tests/`) | Add `carried_handles: None` to every existing literal of `EventKind::OrchestrationStarted` and `WorkItem::ContinueAsNew` under the standing `existing-test-edit` approval. |

---

## Step 2: Rollover Carry, Pre-Poll Seeding, and Carry Caps (Task 8b)

| File | Symbol / Change |
|---|---|
| `src/runtime/dispatchers/orchestration.rs` | In `resolve_and_execute_orchestration_handler`, copy non-empty `carried_handles` from `WorkItem::ContinueAsNew` onto `EventKind::OrchestrationStarted`. |
| `src/runtime/replay_engine.rs` | In `execute_orchestration_scoped`, pre-seed `ctx`'s code-view `HandleTable` from `working_history[0]`'s `carried_handles` before poll 1 (alongside `set_handle_seed` and `accumulated_custom_status`). |
| `src/lib.rs` | Add `OrchestrationContext::seed_carried_handles(&self, carried: &[CarriedHandle])` to populate the code view before poll 1. |
| `src/runtime/execution.rs` | In `TurnResult::ContinueAsNew`, fold `history_mgr.full_history_iter()` into `carried` and measure its UTF-8 JSON bytes. If `carried.len() > MAX_CARRIED_HANDLES` or `bytes > MAX_CARRIED_HANDLES_BYTES`, convert the turn to `OrchestrationFailed` before publishing any rollover or new child starts. Run owner-end cleanup, notify the parent if any, and attach cap-failure telemetry. Otherwise attach `(!carried.is_empty()).then_some(carried)` to `WorkItem::ContinueAsNew` and return carry telemetry. |
| `tests/handle_tests.rs` | Update `detach_then_rollover_in_one_turn_starts_child_once` under the extended `existing-test-edit` approval so `E2` waits on the carried handle and takes `"from-rollover"`. |

---

## Step 3: Owner End on Every Path and Poisoned First-Turn Version Pin (Task 9)

| File | Symbol / Change |
|---|---|
| `src/runtime/handles.rs` | Add `OwnerEndPlan` and `plan_owner_end(pre_turn, final_table, settled_in_delta)` returning deterministic cancels and kind-grouped counts. A handle is cancelled iff its pre-turn state is `Running` and it has no `HandleSettled` in `settled_in_delta`. Add `// TLA+: docs/formal/durable-handles/DurableHandles.tla EndCancel, CarryOf, AckPoison` annotations. |
| `src/runtime/execution.rs` | Compute pre-turn `HandleTable` lazily via `pre_turn_handle_table_from_mgr` on terminal arms only (zero per-turn history clone). On `Completed`, `Failed`, `Cancelled`, and carry-cap failure, enqueue one `CancelInstance` per handle from `plan_owner_end`. Reuse any explicit reason from `turn.handle_cancels()`, else use `"parent completed"`, `"parent failed"`, or `"parent canceled"`. Never enqueue starts or cancels for handles detached in the same terminal turn. |
| `src/runtime/dispatchers/orchestration.rs` | In `fail_orchestration_for_limit`, run `plan_owner_end` over `persisted_history` (or `OrchestrationStarted.carried_handles` on first turn of `E2`) and `history_mgr.delta()`, enqueueing `CancelInstance` for each running unsettled handle. In fallback commit, run `plan_owner_end` over `failure_history_mgr.full_history_iter()` (which preserves `OrchestrationStarted` on first turn of `E2`) with empty `settled_in_delta`. In `fail_orchestration_as_poison`: (a) for corrupted history (`history_error.is_some()`), do not log or send cancels; (b) for poisoned first turn of `E2` with `ContinueAsNew`, copy `carried_handles` to `OrchestrationStarted` and sweep cancels from it; (c) for poisoned first turn of `E2` without `ContinueAsNew`, leave `E2`'s `OrchestrationStarted.carried_handles` as `None` and sweep cancels from `E1`'s `item.history`; (d) for normal poisoned execution, sweep cancels from `item.history`; (e) whenever `fail_orchestration_as_poison` appends `OrchestrationStarted`, set `metadata.pinned_duroxide_version = semver::Version::parse(&started_event.duroxide_version).ok()`. |

---

## Step 4: Reserved Handle ID Form and Mixed-Fleet Interoperability (Task 10)

| File | Symbol / Change |
|---|---|
| `src/runtime/handles.rs` | Add `is_reserved_handle_instance_id(instance: &str) -> bool`: split on the last `"::sub::"` and return true iff the suffix parses as a valid handle suffix (`h{16 lowercase hex in [2^62, 2^63-1]}_{1..=2^32-1}_{1..=2^20-1}`). |
| `src/lib.rs` | In `schedule_sub_orchestration_versioned_with_id_internal`, when `inner.handles_enabled` is true and `is_reserved_handle_instance_id(explicit_id)` is true, return an immediately ready `Err(...)` `DurableFuture` with `explicit_instance_id = true` and emit no action (`H33`). Keep legacy behavior when `handles_enabled` is false. |
| `tests/fixtures/mixed-fleet-handles/` | Create a standalone fixture workspace with three crates: `old-030` (GitHub tag `v0.3.0`, `6be9da82`), `old-p1` (`b0764f7a`), and `candidate` (`path = "../../../.."`). Add `run.sh` and `README.md` for the three `H32` SQLite tests. |

---

## Step 5: Metrics, Carry Warnings, and Owner-End Logs (Task 11)

| File | Symbol / Change |
|---|---|
| `src/runtime/mod.rs` | Add `handle_carry_warn_records` (default `128`) and `handle_carry_warn_bytes` (default `524_288`) to `RuntimeOptions` and `Default`. |
| `src/runtime/observability.rs` | Add `record_handle_*` methods on `MetricsProvider` emitting the 4 histograms and 8 counters specified in `03-runtime-design.md` §15 with exact label names (`orchestration_name`, `kind`, `outcome`, `reason`). Leave `MetricsSnapshot` unchanged. |
| `src/runtime/execution.rs`, `src/runtime/dispatchers/orchestration.rs` | Return a compact `HandleTurnTelemetry` struct from `run_single_execution_scoped` -> `resolve_and_execute_orchestration_handler` -> `orchestration.rs`. After `ack_orchestration_with_changes` returns `Ok(())` (on normal, limit-failure, fallback, and poison commits), emit: (a) `detached`, `settled`, and `released` counters from `history_delta`; (b) `unmatched_replies` counter; (c) 4 carry histograms and optional `warn!` + `carry_warnings_total` on confirmed rollover with `>= 1` carried records; (d) `error!` + `carry_cap_failures_total` on confirmed carry-cap failure; (e) `info!` + `untaken_dropped_total` + `owner_end_cancels_total` on confirmed owner end when either count is above zero. |

---

## Step 6: Provider Validation Tests, Formal Model Mapping, and Migration Guide (Task 12 & Gate F4)

| File | Symbol / Change |
|---|---|
| `src/provider_validation/handles.rs` | Add 5 provider validation tests covering `H3`, `H15`, `H18`, `H22`, and `H26`: `test_new_events_and_fields_round_trip`, `test_handle_result_survives_rollover`, `test_handle_release_cancels_and_drops_late_reply`, `test_handle_owner_end_cancels_carried_children`, and `test_handle_unmatched_reply_dropped_without_failing_owner`. |
| `src/provider_validation/mod.rs`, `src/provider_validations.rs` | Expose `pub mod handles;` under `#[cfg(feature = "provider-test")]` and document the 5 validation functions. |
| `tests/sqlite_provider_validations.rs` | Register all 5 SQLite provider validation tests. |
| `docs/formal/durable-handles/SOURCE-MAP.md` | Map `CarryOf`, `EndCancel`, `AckPoison`, `HistorySeed` (carried), and `Route` lifetime rules to exact `p3b` files and lines. Check code against `DurableHandles.tla` and `HandleReplay.tla` and run `bash check.sh Protocol Replay Control Review`. |
| `docs/migration-guide.md` | Extend the `0.4.0` section with `carried_handles` on `OrchestrationStarted` and `ContinueAsNew` plus `CarriedHandle`, `HandleKind`, and `CarriedState`. Add the rollout order of `05-plan.md` section 10: fix release first for Rust, new binding first for Node/Python, and the startup capability log check. |

---

## File Ownership Reference

| File | Role |
|---|---|
| `src/lib.rs` | Public carry types, `OrchestrationStarted.carried_handles`, pre-poll code-view seeding, `H33` reserved id check |
| `src/providers/mod.rs` | `WorkItem::ContinueAsNew.carried_handles` |
| `src/runtime/limits.rs` | Carry cap and warning default constants |
| `src/runtime/handles.rs` | Carry fold, oldest-first ordering, `plan_owner_end`, reserved handle id check |
| `src/runtime/replay_engine.rs` | Pre-poll carried handle and seed loading |
| `src/runtime/execution.rs` | Rollover carry, cap failure conversion, terminal owner-end cancels, turn telemetry |
| `src/runtime/dispatchers/orchestration.rs` | `OrchestrationStarted` carry copy, limit/fallback/poison owner-end cancels, poison version pin, post-ack handle metrics and logs |
| `src/runtime/mod.rs` | `RuntimeOptions` warning-limit fields |
| `src/runtime/observability.rs` | 12 handle metrics and `MetricsProvider::record_handle_*` |
| `src/provider_validation/handles.rs` | Provider-agnostic handle validation tests |
| `tests/sqlite_provider_validations.rs` | SQLite registration for handle provider validations |
| `tests/fixtures/mixed-fleet-handles/` | Mixed-fleet `H32` SQLite fixture and `run.sh` |
| `docs/migration-guide.md` | `0.4.0` rollout and source-break guide |
| `docs/formal/durable-handles/SOURCE-MAP.md` | TLA+ action-to-code map |
