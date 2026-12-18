# Issue 79 Part 1: Test Specification

**Status:** Test plan (`p1`, base `origin/main` `5d9d53bb`)
**Issue:** `microsoft/duroxide#79` · **Branch:** `waldemort/issue-79-p1`

This document lists the new regression tests, their passing controls, the provider validation test, the TLC checks, and the required gates.
Every new regression test must fail before its fix for the stated reason, then pass after its fix.

---

## Environment Setup on `pse-devws7`

Run every command from `/workspace/tasks/duroxide-issue-79-p1` after clearing ambient database and Azure variables:

```bash
source /workspace/env.sh
export CARGO_HOME=/workspace/toolchains/dx/cargo
export RUSTUP_HOME=/workspace/toolchains/dx/rustup
export PATH="/workspace/toolchains/dx/cargo/bin:$PATH"
unset PGHOST PGPORT PGUSER PGPASSWORD PGDATABASE PGSSLMODE \
      AZURE_CLIENT_ID AZURE_TENANT_ID AZURE_FEDERATED_TOKEN_FILE
```

---

## 1. New Regression Tests and Controls

### Fix 1 — `tests/missing_instance_messages_tests.rs`

| Test name | Kind | Expected RED failure before fix | Expected GREEN result |
|---|---|---|---|
| `ghost_control` | Control | Passes | Both baseline orchestrations complete `"hi"`. |
| `ghost_cancel_does_not_block_later_start` | Ported RED | `"dx79-real-a1"` times out as `NotFound` (`orchestrator_queue: 2`). | `"dx79-real-a1"` completes `"hi"`. |
| `ghost_event_does_not_block_later_start` | Ported RED | `"dx79-real-a2"` times out as `NotFound` (`orchestrator_queue: 2`). | `"dx79-real-a2"` completes `"hi"`. |
| `ghost_cancel_does_not_block_running_instance` | Ported RED | `"dx79-real-a3"` stays `Running` and times out (`orchestrator_queue: 2`). | `"dx79-real-a3"` completes `"hi"`. |
| `dropped_child_control` | Control | Passes | Parent completes `"done"` and `"dx79-real-b1c"` completes `"hi"`. |
| `dropped_child_at_completion_does_not_block_queue` | Ported RED | `"dx79-real-b1"` times out as `NotFound` (`orchestrator_queue: 2`). | `"dx79-real-b1"` completes `"hi"`. |
| `cancel_fetched_before_child_start_waits_and_cancels` | New RED | `"other"` is blocked while child start is hidden behind abandon delay. | `"other"` completes at once; child cancels once its start becomes visible. |
| `cancel_for_instance_that_never_starts_is_dropped_after_budget` | New RED | Ghost cancel blocks queue and never drops or increments counter. | Other instance completes; cancel drops at budget with warning and counter `1`. |
| `reply_to_deleted_parent_is_dropped_with_warning` | New RED | Orphan `SubOrchCompleted` after real `delete_instance` blocks queue on SQLite. | Real parent is created and deleted; late reply drops at once with warning; later instance completes; queue depth `0`. |
| `missing_instance_cancel_budget_clamped_to_max_attempts` | New RED | Setting `missing_instance_cancel_max_attempts = 10` with `max_attempts = 2` keeps retrying past `max_attempts`. | Effective budget clamps to `max_attempts = 2`; cancel drops at attempt 2 with counter `1`. |

### Fix 2 and Fix 3 — `tests/limit_and_fallback_reply_tests.rs`

| Test name | Kind | Expected RED failure before fix | Expected GREEN result |
|---|---|---|---|
| `child_limit_failure_control` | Control | Passes | Parent completes `"replied:true"`. |
| `child_limit_failure_sends_reply_to_parent` | Ported RED | Parent returns `"no-reply"` because child sends no `SubOrchFailed`. | Parent returns `"replied:false"`. |
| `limit_failure_leaves_one_terminal_event` | New RED | Child history holds both `OrchestrationCompleted` and `OrchestrationFailed`. | History holds exactly one terminal event (`OrchestrationFailed`) with contiguous ids. |
| `limit_failure_cancels_running_child` | New RED | Running child from turn 1 stays `Running` without cancel loop; parent history misses cancel breadcrumb. | Parent fails with `SubOrchestrationCancelRequested` (`"parent_failed"`) before `OrchestrationFailed`; child ends `Cancelled` (`"parent failed"`). |
| `limit_failure_does_not_cancel_child_resolved_in_same_turn` | New RED | Child completed in the same failing turn still receives a spurious `CancelInstance`. | Only the still-running sibling receives `CancelInstance` and a cancel breadcrumb. |
| `fallback_commit_sends_parent_reply_and_cancels` | New RED | Grandparent times out with no reply and running child stays `Running`. | Grandparent receives `Infrastructure` failure; parent writes `"parent_failed"` breadcrumb; running child ends `Cancelled` (`"parent failed"`). |
| `fallback_commit_first_turn_preserves_start_and_replies_to_parent` | New RED | First-turn fallback writes `[Failed]` without `#1 Started` and drops parent `SubOrchFailed`. | Child history is `[Started, Failed]` and parent receives `Infrastructure` failure. |
| `fallback_commit_continue_as_new_first_turn_preserves_start_and_replies_to_parent` | New RED | CAN successor fallback appends to execution 1 history without `#1 Started` in execution 2. | Execution 1 stays `ContinuedAsNew`; execution 2 is `[Started, Failed]`; parent receives `Infrastructure` failure. |

### Provider Validation — `src/provider_validation/queue_semantics.rs`

| Test name | Registration | Expected RED failure before fix | Expected GREEN result |
|---|---|---|---|
| `test_message_for_missing_instance_blocks_no_other_instance` | `tests/sqlite_provider_validations.rs` (`test_sqlite_message_for_missing_instance_blocks_no_other_instance`) | `fetch_orchestration_item` returns `None` on ghost `CancelInstance` and blocks ready instance. | Provider returns missing-instance batch so dispatcher can delay or drop it, unblocking ready instance. |

---

## 2. Targeted Test Commands

```bash
cargo nextest run --all-features --test missing_instance_messages_tests
cargo nextest run --all-features --test limit_and_fallback_reply_tests
cargo nextest run --all-features --test sqlite_provider_validations -E 'test(missing_instance|orphan_queue)'
```

Existing test files covering touched areas:

```bash
cargo nextest run --all-features --test custom_status_tests --test tag_serde_tests --test kv_store_tests --test observability_tests --test poison_disposition_tests --test queue_event_tests --test cancellation_tests
```

---

## 3. Formal Model Verification Command

```bash
cd docs/formal/missing-instance-fetch
JAVA=/workspace/toolchains/jdk/bin/java TLA_JAR=/workspace/toolchains/tla-tools/tla2tools.jar bash check.sh
```

TLC runs without `-deadlock` (using an explicit `Terminal` self-loop) and checks `Live_NoQueueBlock` and `Live_EarlyCancelDelivers` under weak fairness. Every positive case must complete exhaustively with 0 errors.
Every reachability witness must emit a trace, and every broken variant must violate its expected invariant.

---

## 4. Required Part Gates (Final Head)

Run all six gates on the final commit before sealing the review diff:

```bash
cargo fmt --all --check
cargo clippy --all-targets --all-features -- -D warnings
./run-tests.sh
cargo test --doc --all-features
./run-stress-tests.sh 10
(cd docs/formal/missing-instance-fetch && JAVA=/workspace/toolchains/jdk/bin/java TLA_JAR=/workspace/toolchains/tla-tools/tla2tools.jar bash check.sh)
```
