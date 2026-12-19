# Issue 79 Part 3c: Test Specification

**Status:** Test plan (`p3c`, stacked on `waldemort/issue-79-p3b` at `9846df80`, PR #95)  
**Issue:** `microsoft/duroxide#79` · **Branch:** `waldemort/issue-79-p3c` · **Owner:** `@affandar`

---

## 1. TDD Plan and New Tests

Every new test below is authored before its product change and confirmed to fail (compile error or assertion failure) before implementing that task.
New integration tests live in `tests/handle_activity_tests.rs` and `tests/handle_wait_any_tests.rs`, with serde tests in `tests/handle_serde_tests.rs`, replay tests in `tests/replay_engine/handles.rs`, and provider validation tests in `src/provider_validation/handles.rs`.

### 1.1 Owned activities (`H38` to `H42`, Tasks 13–15)

| Rule | Test name | File | What it proves |
|---|---|---|---|
| `H38` | `detach_pending_session_and_typed_activities` | `tests/handle_activity_tests.rs` | Plain, typed, session, and typed-session `schedule_activity` detach cleanly; `.with_tag()` before detach preserves tag; `.map()` returns `NotDetachable::Mapped` and starts nothing; late detach after pending await returns `AlreadyStarted` with ordinary drop cancellation. |
| `H39` | `prune_origin_then_redeliver_and_cancel` | `tests/handle_activity_tests.rs` | Rollover skips owned activity cleanup and carries `schedule_id`; `prune_executions` and `prune_executions_bulk` delete `E1`; redelivery rebuilds `ActivityContext` (`orchestration_name`, `orchestration_version`, `execution_id`, `activity_id`, `session_id`, `tag`) without `E1` history; cancel by original key and already-queued reply both work after prune. |
| `H40` | `cancel_and_ack_choose_one_reply` | `tests/handle_activity_tests.rs` | Worker completion winning before cancel preserves queued success; cancel winning before worker ack delivers `Failed(AppErrorKind::Cancelled)` and rejects worker ack; same-turn detach+cancel produces one cancelled reply without worker fetch; same-turn cancel+release suppresses cancel reply; owner-end cancels running owned activities on completion, failure, cap violation, limit failure, fallback commit, and poison; rollback between delete and enqueue leaves no partial state. |
| `H41` | `expired_lease_does_not_lose_or_duplicate_result` | `tests/handle_activity_tests.rs` | Stale worker ack after lease expiry is rejected; second worker redelivers with original key and handle and succeeds once; transient lock-renewal failure abandons for redelivery without deleting live work; activity poison sends a marked `ActivityFailed(Poison)` reply that settles the handle as data. |
| `H42` | `unsupported_activity_provider_rejects_before_start` | `tests/handle_activity_tests.rs` | Pre-`0.4.0` execution returns `Unsupported` even on a capable provider; `0.4.0` execution on an incapable provider returns `Unsupported` before any start while child handles still work; pre-`0.4.0` replay does not infer capability from an upgraded provider; rollback to an incapable provider with marked activity history or carry refuses to run the execution. |
| Kind isolation | `activity_and_child_replies_never_cross` | `tests/replay_engine/handles.rs` | Marked activity reply never settles a child record. Unmarked reply to an owned schedule is dropped. Stale or mismatched replies count under `"activity"`. |
| `H34` | `activity_handle_fields_round_trip_and_omit_when_none` | `tests/handle_serde_tests.rs` | `ActivityScheduled`, `ActivityExecute`, `ActivityCompleted`, `ActivityFailed`, and `CarriedHandle` serialize byte-identically when new fields are `None`, decode pre-`0.4.0` JSON, and round-trip when `Some`. |

### 1.2 List wait (`H43` to `H46`, Task 16)

| Rule | Test name | File | What it proves |
|---|---|---|---|
| `H43` | `any_snapshots_mixed_ids` | `tests/handle_wait_any_tests.rs` | `wait_on_any` accepts mixed child and activity handles; mutating or clearing the caller's `Vec<DurableHandle>` after calling `wait_on_any` does not change the wait; `DurableHandleAnyWait` is `Send`. |
| `H44` | `any_revalidates_before_selection` | `tests/handle_wait_any_tests.rs` | Empty slice returns `Err(Empty)`; absent, foreign, released, or already-taken member returns `Err(Unknown)` even when placed after an already-settled member; sibling release invalidates a pending wait on next poll; pre-`0.4.0` execution returns `Err(Unsupported)`. |
| `H45` | `any_replays_first_ready_poll` | `tests/handle_wait_any_tests.rs` & `tests/replay_engine/handles.rs` | Lowest zero-based index wins on ties; reversed input orders flip winner; duplicates return first index; completed, failed, and cancelled outcomes all qualify; two replies arriving in one batch pick the first-poll winner identically on replay without batch lookahead. |
| `H46` | `any_loses_race_then_takes_once` | `tests/handle_wait_any_tests.rs` | `wait_on_any` losing a `select2` against a timer or queue writes no wait event and cancels nothing; dropping a claim keeps the record settled; taking once after rollover releases only the taken handle while the remaining handle stays live and is taken next. |

### 1.3 Provider validation tests (`src/provider_validation/handles.rs`)

| Test name | Registered in | What it proves |
|---|---|---|
| `test_owned_activity_round_trip_and_prune` | `tests/sqlite_provider_validations.rs` | `ActivityScheduled.handle`, `ActivityExecute.owned`, marked replies, and `CarriedHandle.schedule_id` persist cleanly across rollover and `prune_executions`. |
| `test_owned_activity_cancel_vs_completion_race` | `tests/sqlite_provider_validations.rs` | Atomic SQLite `ack_orchestration_item_with_owned_cancels` vs `ack_work_item` in both win orders, plus silent delete (`cancel_reply: None`) and lock-token rollback. |

---

## 2. Targeted Test Commands During Development

All commands run on `pse-devws7` inside `/workspace/tasks/duroxide-issue-79-p3c` with ambient `PG*` and `AZURE_*` variables unset and Rust 1.97.1 (`CARGO_HOME=/workspace/toolchains/dx/cargo`).

```bash
# Unit tests in handles module
cargo nextest run --all-features --lib handles

# New and existing handle, replay, and provider validation suites
cargo nextest run --all-features \
  --test handle_activity_tests \
  --test handle_wait_any_tests \
  --test handle_tests \
  --test handle_rollover_tests \
  --test handle_serde_tests \
  --test replay_engine_tests \
  --test sqlite_provider_validations -E 'test(/handle/)'

# No-default-features check
cargo nextest run --no-default-features --test handle_serde_tests --test replay_engine_tests

# TLA+ directed cases (Gate F4)
(cd docs/formal/activity-handles && TLA2TOOLS_JAR=/workspace/toolchains/tla-tools/tla2tools.jar bash check.sh Activity Any)
(cd docs/formal/durable-handles && TLA2TOOLS_JAR=/workspace/toolchains/tla-tools/tla2tools.jar bash check.sh Protocol Replay Control Review)
```

---

## 3. Existing Test Files Covering Touched Code

| Existing test file | Coverage area |
|---|---|
| `tests/handle_tests.rs` | Single-execution handle lifecycle, detach validation, claim/take, cancel/release |
| `tests/handle_rollover_tests.rs` | Rollover carry, caps, owner-end cleanup, observability, mixed-fleet version pins |
| `tests/handle_serde_tests.rs` | Wire serialization and backwards compatibility (`H34`) |
| `tests/replay_engine_tests.rs` | Replay engine event matching, group-boundary polling (`H30`), handles replay |
| `tests/sqlite_provider_validations.rs` | Full SQLite provider contract validation |
| `tests/cancellation_tests.rs`, `tests/cancellation_corner_cases.rs` | Ordinary activity lock stealing and select-loser cancellation |
| `tests/worker_reliability_test.rs`, `tests/activity_admission_tests.rs` | Activity worker lock renewal, lease expiry, and poison handling |
| `tests/fixtures/mixed-fleet-handles/run.sh` | Real older worker binaries against `0.4.0` candidate |

---

## 4. Full Gate Suite (Before Publish)

| # | Gate command |
|---:|---|
| 1 | `cargo fmt --all --check` |
| 2 | `cargo clippy --all-targets --all-features -- -D warnings` |
| 3 | `./run-tests.sh` |
| 4 | `cargo test --doc --all-features` |
| 5 | `./run-stress-tests.sh 10` |
| 6 | CI step `Verify SQLite driver upgrade and replay boundary` of `.github/workflows/CI.yml` |
| 7 | `bash tests/fixtures/mixed-fleet-handles/run.sh` |
| 8 | `(cd docs/formal/activity-handles && TLA2TOOLS_JAR=/workspace/toolchains/tla-tools/tla2tools.jar bash check.sh Activity Any)` |
| 9 | `(cd docs/formal/durable-handles && TLA2TOOLS_JAR=/workspace/toolchains/tla-tools/tla2tools.jar bash check.sh Protocol Replay Control Review)` |
