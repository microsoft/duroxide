# Issue 79 Part 1: Implementation Specification

**Status:** Implementation plan (`p1`, base `origin/main` `5d9d53bb`)
**Issue:** `microsoft/duroxide#79` · **Branch:** `waldemort/issue-79-p1`

This document lists the exact files, symbols, and ordered steps for part `p1`.
Each step keeps changes minimal, additive, and verified by failing tests first.

---

## File Ownership

| File | Change |
|---|---|
| `src/runtime/mod.rs` | Add `RuntimeOptions::missing_instance_cancel_max_attempts` (default `10`, documented `max_attempts` clamp) and `Runtime::record_missing_instance_cancel_dropped`. |
| `src/runtime/observability.rs` | Add `missing_instance_cancels_dropped_atomic`, `record_missing_instance_cancel_dropped`, and `missing_instance_cancels_dropped`. |
| `src/runtime/state_helpers.rs` | Add `HistoryManager::pop_trailing_terminal` to pop trailing terminal events before appending cleanup breadcrumbs and `OrchestrationFailed`. |
| `src/runtime/execution.rs` | Widen `OutstandingSchedules` and `Runtime::get_outstanding_schedule_ids` visibility to `pub(in crate::runtime)`. |
| `src/providers/sqlite.rs` | Hand non-`QueueMessage` missing-instance batches to dispatcher; skip phantom `executions` row on empty ack; add `TLA+:` annotations. |
| `src/runtime/dispatchers/orchestration.rs` | Implement Fix 1 missing-instance rule with `TLA+:` annotations, Fix 2 limit-failure reply and single terminal event, and Fix 3 fallback reply and cancels. |
| `src/provider_validation/queue_semantics.rs` | Add `test_message_for_missing_instance_blocks_no_other_instance`. |
| `src/provider_validations.rs` | Re-export `test_message_for_missing_instance_blocks_no_other_instance` on its own `pub use` line without reflowing existing exports. |
| `sqlite-stress/Cargo.toml` | Add `"sqlite"` feature to `duroxide` dependency so `./run-stress-tests.sh` compiles on `0.3.0`. |
| `src/client/mod.rs` | Update `Client::raise_event` and `Client::cancel_instance` doc comments to match Fix 1 missing-instance behavior. |
| `docs/provider-implementation-guide.md`, `docs/provider-testing-guide.md`, `docs/metrics-specification.md`, `docs/observability-guide.md` | Document the missing-instance provider rule, new validation test, and `duroxide_missing_instance_cancels_dropped_total` metric. |
| `tests/sqlite_provider_validations.rs` | Register `test_sqlite_message_for_missing_instance_blocks_no_other_instance`. |
| `tests/missing_instance_messages_tests.rs` | New test file covering Fix 1 ported scratch tests, controls, and new cases. |
| `tests/limit_and_fallback_reply_tests.rs` | New test file covering Fix 2 and Fix 3 ported scratch test, control, and new cases. |
| `docs/formal/durable-handles/` | Copy design pack `formal/full-detach/` unchanged plus `README.md`. |
| `docs/formal/missing-instance-fetch/` | New finite TLA+ model `MissingInstanceFetch.tla`, configs, witnesses, broken variants, `check.sh`, `README.md`, and `SOURCE-MAP.md`. |

---

## Ordered Implementation Steps

| Step | Focus | Key outputs |
|---:|---|---|
| 1 | Formal models | `docs/formal/durable-handles/` and `docs/formal/missing-instance-fetch/` with TLC results |
| 2 | RED tests | New regression tests and provider validation test failing before fixes |
| 3 | Fix 1 | SQLite fetch + dispatcher cancel retry/drop + warning/counter + `TLA+:` tags |
| 4 | Fix 2 | Single terminal event + parent `SubOrchFailed` + running child cancels |
| 5 | Fix 3 | Fallback commit first-turn start + parent reply + running child cancels |
| 6 | Gates | Targeted suites, full part gates, and final `SOURCE-MAP.md` |

### Step 1: Author and run formal models

1. Copy `formal/full-detach/` from the design pack into `docs/formal/durable-handles/`.
2. Write `docs/formal/durable-handles/README.md` summarizing the 96 cases from `results/*.results.tsv` without rerunning them.
3. Write `docs/formal/missing-instance-fetch/MissingInstanceFetch.tla`, configs, witnesses, broken variants, `check.sh`, `README.md`, and `SOURCE-MAP.md`.
4. Run exhaustive TLC on `pse-devws7` and record exact state counts and verdicts in `docs/formal/missing-instance-fetch/README.md`.

### Step 2: Add failing tests first (RED)

1. Add `test_message_for_missing_instance_blocks_no_other_instance` in `src/provider_validation/queue_semantics.rs`, re-export it, and register it in `tests/sqlite_provider_validations.rs`.
2. Add `tests/missing_instance_messages_tests.rs` with all Fix 1 controls and regression tests.
3. Add `tests/limit_and_fallback_reply_tests.rs` with all Fix 2 and Fix 3 controls and regression tests.
4. Run the new tests before changing product code; confirm every control passes and every new regression test fails for its stated cause.

### Step 3: Implement Fix 1 (missing-instance messages)

1. Add `missing_instance_cancel_max_attempts: u32` (default `10`) to `RuntimeOptions` in `src/runtime/mod.rs`.
2. Add `duroxide_missing_instance_cancels_dropped_total` and its `MetricsProvider` atomic counter and getter in `src/runtime/observability.rs`.
3. Add `Runtime::record_missing_instance_cancel_dropped` in `src/runtime/mod.rs`.
4. Update `SqliteProvider::fetch_orchestration_item` in `src/providers/sqlite.rs` to return `("Unknown", "unknown", 1, Vec::new())` when no instance, history, or start exists and `!all_queue_messages`.
5. Guard `INSERT OR IGNORE INTO executions` in `SqliteProvider::ack_orchestration_item` so empty drop-acks for missing instances write no phantom `executions` row.
6. Add `missing_instance_cancel_delay(attempt_count: u32) -> Duration` (`1s * 2^(attempt-1)` capped at `60s`) in `src/runtime/dispatchers/orchestration.rs`.
7. In `Runtime::process_orchestration_item`, handle `item.history_error.is_none() && item.history.is_empty() && !has_start` before the poison check:
   - Compute `budget = self.options.missing_instance_cancel_max_attempts.min(self.options.max_attempts)`.
   - If `has_cancel` and `attempt_count < budget`: abandon with `Some(backoff)` and `ignore_attempt = false`.
   - If `has_cancel` and `attempt_count >= budget`: log `warn!`, ack empty, and on `Ok(())` increment `record_missing_instance_cancel_dropped`.
   - Otherwise: log `warn!` and ack empty at once.
8. Add `// TLA+: docs/formal/missing-instance-fetch/MissingInstanceFetch.tla <Action>` comments on each covered code block.

### Step 4: Implement Fix 2 (size-limit reply and single terminal event)

1. Add `HistoryManager::pop_trailing_terminal` in `src/runtime/state_helpers.rs` to pop any trailing terminal event in `delta` before appending cancel breadcrumbs and `OrchestrationFailed`.
2. Widen `Runtime::get_outstanding_schedule_ids` visibility to `pub(in crate::runtime)` in `src/runtime/execution.rs`.
3. Convert `validate_limits` and `fail_orchestration_for_limit` to `async` methods on `Runtime` in `src/runtime/dispatchers/orchestration.rs`.
4. Inside `fail_orchestration_for_limit`:
   - Call `history_mgr.pop_trailing_terminal()`.
   - Clear `worker_items` and `orchestrator_items`.
   - When `!is_continue_as_new`, find children scheduled in `persisted_history` that have no completion/failure in `persisted_history` or `history_mgr.delta()`.
   - Append `SubOrchestrationCancelRequested { reason: "parent_failed" }` if absent from the delta and enqueue `CancelInstance { reason: "parent failed" }` for each such child.
   - Call `history_mgr.append_failed(instance, execution_id, error.clone())`.
   - Resolve `parent_link` from `history_mgr.extract_context()` and enqueue `SubOrchFailed` to the parent.
   - Update `metadata.status` and `metadata.output`.
5. Refresh `history_delta_snapshot` in `process_orchestration_item` when `validate_limits` triggers.

### Step 5: Implement Fix 3 (fallback commit reply and child cancels)

1. In `process_orchestration_item`'s `Err(e)` ack-failure branch in `src/runtime/dispatchers/orchestration.rs`:
   - Build `failure_history_mgr` from `&[]` when `workitem_reader.is_continue_as_new`, else `&item.history`.
   - If `failure_history_mgr.is_empty()`, clone the `#1 OrchestrationStarted` event from `history_mgr.delta()` if present.
   - When `!workitem_reader.is_continue_as_new`, find running children from `item.history` via `Self::get_outstanding_schedule_ids`, append `SubOrchestrationCancelRequested { reason: "parent_failed" }` breadcrumbs, and enqueue `WorkItem::CancelInstance { reason: "parent failed" }` for each.
   - Append `OrchestrationFailed` with `execution_id_for_ack`.
   - Extract `parent_link` from `failure_history_mgr.extract_context()`, resolve `parent_execution_id`, and enqueue `WorkItem::SubOrchFailed`.
   - Compute `failure_metadata` with `execution_id_for_ack` and commit via `ack_orchestration_with_changes`.

### Step 6: Verify gates and finalize `SOURCE-MAP.md`

1. Run all new targeted tests and confirm all pass (GREEN).
2. Run all required part gates (`fmt`, `clippy`, `./run-tests.sh`, `cargo test --doc --all-features`, `./run-stress-tests.sh 10`, and TLC).
3. Update `docs/formal/missing-instance-fetch/SOURCE-MAP.md` with exact file and line numbers matching the final commit.
