# Issue 79 Part 1: Implementation Report

**Status:** Approved and ready to publish (`p1`, base `origin/main` `5d9d53bb`)
**Issue:** `microsoft/duroxide#79` (Part 1 of durable handles) · **Branch:** `waldemort/issue-79-p1`

This report summarizes the three prerequisite runtime fixes for durable handles, their verification gates, review history, compatibility checks, proposed changelog entry, and follow-ups.

---

## What Changed and Why

| Area | Change | Reason |
|---|---|---|
| Fix 1 (missing-instance fetch) | `SqliteProvider::fetch_orchestration_item` hands non-`QueueMessage` missing-instance batches to the dispatcher with `("Unknown", "unknown", 1, [])`. Empty drop-acks skip inserting phantom `executions` rows. | Matches PostgreSQL and removes head-of-line queue blocking on SQLite. |
| Fix 1 (dispatcher rule) | For missing-instance batches with no history error and no start, `CancelInstance` backs off `min(1s * 2^(attempt - 1), 60s)` up to `missing_instance_cancel_max_attempts.min(max_attempts)` (default `10`). At budget, it drops with `WARN` and increments `duroxide_missing_instance_cancels_dropped_total`. Other messages drop at once with `WARN`. | Preserves early cancels that beat a delayed child start while preventing poison overflow and dropping orphan events or replies to deleted parents. |
| Fix 2 (size-limit failure) | `fail_orchestration_for_limit` pops trailing terminal events via `HistoryManager::pop_trailing_terminal` and clears turn messages. It cancels earlier-committed children still unresolved in history or delta (`"parent_failed"` / `"parent failed"`). It then appends one `OrchestrationFailed` and enqueues `SubOrchFailed` to the parent. | Stops parent hangs on child size-limit violations, avoids double terminal events, and cancels still-running children without cancelling children resolved in the same turn. |
| Fix 3 (fallback commit) | After a permanent `ack_orchestration_item` failure, the fallback starts from empty history on a continue-as-new successor and preserves `#1 OrchestrationStarted` on first turns. It cancels earlier-committed running children (`"parent_failed"` / `"parent failed"`). It appends `OrchestrationFailed` under `execution_id_for_ack` and sends `SubOrchFailed` to the parent. | Prevents orphaned parents and leaked running children after storage ack failures, including on first turns and continue-as-new successors. |
| Formal models | Copied the 96-case design model packet into `docs/formal/durable-handles/` with a summary README and authored `docs/formal/missing-instance-fetch/MissingInstanceFetch.tla` (10 TLC cases, no `-deadlock`, weak-fairness liveness). | Discharges Fix 1 queue-progress and early-cancel assumptions and satisfies Gate 1 / F4. |
| Stress build and docs | Added `"sqlite"` feature to `sqlite-stress/Cargo.toml`; updated `Client::raise_event`, `Client::cancel_instance`, provider guides, and metrics docs. | Restores `./run-stress-tests.sh` after `0.3.0` removed default `sqlite` and aligns public docs with Fix 1. |

---

## Deviations from the Initial Specs

| Item | Change from initial spec | Reason |
|---|---|---|
| Cancel retry budget clamping | Effective budget clamps to `missing_instance_cancel_max_attempts.min(max_attempts)`. | Waiting attempts count toward the batch `attempt_count` checked for poison once the child starts. |
| Fix 2 cancel breadcrumbs and same-turn results | `fail_orchestration_for_limit` writes `SubOrchestrationCancelRequested { reason: "parent_failed" }` and skips children resolved in the failing turn's delta. | Aligns Fix 2 with Fix 3 and design section 8 condition 2. |
| `HistoryManager` helper surface | Removed unused `replace_terminal_with_failed`, keeping only `pop_trailing_terminal`. | Avoids adding dead public API on re-exported `duroxide::runtime::HistoryManager`. |
| `sqlite-stress/Cargo.toml` | Added `"sqlite"` to the `duroxide` path dependency features. | Required for `./run-stress-tests.sh 10` to compile on `0.3.0`. |

---

## What This Adds

| Kind | Addition |
|---|---|
| `RuntimeOptions` field | `missing_instance_cancel_max_attempts: u32` (default `10`, clamped to `max_attempts`) |
| `MetricsProvider` methods | `record_missing_instance_cancel_dropped(&self)` and `missing_instance_cancels_dropped(&self) -> u64` |
| Metric counter | `duroxide_missing_instance_cancels_dropped_total` |
| `HistoryManager` helper | `pop_trailing_terminal(&mut self)` |
| Stored event value | `SubOrchestrationCancelRequested { reason: "parent_failed" }` on Fix 2 and Fix 3 |
| Child cancel reason value | `CancelInstance { reason: "parent failed" }` on Fix 2 and Fix 3 |
| SQLite provider return value | `SqliteProvider::fetch_orchestration_item` returns `OrchestrationItem` with `orchestration_name: "Unknown"` and `version: "unknown"` for missing-instance batches (previously `Ok(None)`) |
| Provider validation test | `duroxide::provider_validations::test_message_for_missing_instance_blocks_no_other_instance` |
| Stress crate build fix | `"sqlite"` feature on `duroxide` dependency in `sqlite-stress/Cargo.toml` |

---

## Gates

All six part-1 gates ran on the final merged head (`origin/main` `5d9d53bb` is already merged).

| Gate | Command | Result | Evidence |
|---|---|---|---|
| 1. Format | `cargo fmt --all --check` | PASS | 0 formatting diffs |
| 2. Lint | `cargo clippy --all-targets --all-features -- -D warnings` | PASS | 0 warnings, 0 errors |
| 3. Full local suite | `./run-tests.sh` | PASS | Pass 1 (`--all-features`): 1,420 passed, 0 failed, 1 skipped; Pass 2 (no feature flags): 1,417 passed, 0 failed, 1 skipped |
| 4. Doc tests | `cargo test --doc --all-features` | PASS | 46 passed, 0 failed, 74 ignored |
| 5. Stress suite | `./run-stress-tests.sh 10` | PASS | All 4 SQLite stress scenarios completed cleanly |
| 6. Formal model (TLC) | `(cd docs/formal/missing-instance-fetch && JAVA=/workspace/toolchains/jdk/bin/java TLA_JAR=/workspace/toolchains/tla-tools/tla2tools.jar bash check.sh)` | PASS | 10/10 cases matched without `-deadlock` (3 positive exhaustive passes incl. `AllowChildStart=FALSE`, 3 broken variants rejected, 4 witnesses reached) |

---

## Targeted Tests Run

| Command | Result | Counts |
|---|---|---|
| `cargo nextest run --all-features --test limit_and_fallback_reply_tests` | PASS | 8 passed, 0 failed |
| `cargo nextest run --all-features --test missing_instance_messages_tests` | PASS | 10 passed, 0 failed |
| `cargo nextest run --all-features --test sqlite_provider_validations -E 'test(/missing_instance\|orphan_queue/)'` | PASS | 3 passed, 0 failed |
| `node /ws/shared/skills/blackfinger-writing/scripts/check-spec-style.mjs docs/botdocs/issue-79/p1/*.md` | PASS | 0 findings across all 4 docs |

---

## Review Rounds

| Round | Reviewed head | Verdict | Findings and disposition |
|---|---|---|---|
| Resumed pre-run R1 | `858702ef` | `changes_required` | All 9 findings fixed in `383f3fe7`: rewrote `MissingInstanceFetch.tla` (dropped vacuous `queueBlocked`, unreal attempt guard, and `-deadlock`; added weak-fairness liveness and `AllowChildStart=FALSE` case); added `limit_failure_cancels_running_child` and `limit_failure_does_not_cancel_child_resolved_in_same_turn` with Fix 2 cancel breadcrumbs; added Fix 3 first-turn and continue-as-new successor fallback tests; clamped and documented `missing_instance_cancel_max_attempts`; restored untouched lines in `src/provider_validations.rs`; updated `reply_to_deleted_parent_is_dropped_with_warning` to call `Client::delete_instance`; hardened provider validation `else` branches; documented `sqlite-stress/Cargo.toml`. |
| Run R1 | `383f3fe7` | `changes_required` | All 6 findings fixed in `61da4ba3`: listed all new stored and user-visible values in `design-spec.md` "What this adds"; removed unused `HistoryManager::replace_terminal_with_failed`; updated `Client::raise_event` and `Client::cancel_instance` doc comments and `design-spec.md` section `(f)`; updated provider guides, `src/provider_validations.rs` doc list, and metrics docs; aligned TLA+ annotations and `SOURCE-MAP.md` to defined actions; reworded `Live_NoQueueBlock` as "no permanent block". |
| Run R2 | `61da4ba3` | `approved` | Approved with 1 minor note to report all six part gates on the final publish head (done above). |

---

## Compatibility

- **Existing tests:** Zero existing test lines were edited or deleted.
  Checked with `git diff --stat 5d9d53bb38c51bf2174a4ae8387016c55399703d...HEAD` and `git diff 5d9d53bb38c51bf2174a4ae8387016c55399703d...HEAD -- tests/ src/provider_validations.rs`.
  `tests/sqlite_provider_validations.rs` gains only 6 added lines (`+6/-0`); `src/provider_validations.rs` gains only 3 added lines (`+3/-0`); `tests/common/` is untouched.
- **Public surfaces:** Purely additive (`RuntimeOptions::missing_instance_cancel_max_attempts` defaults to `10`; `MetricsSnapshot` layout is unchanged).
- **Storage and versions:** Zero SQL migrations, zero wire-format changes, zero orchestration version changes, and zero `CHANGELOG.md` edits.
- **Rules relaxed:** None.

---

## Changelog Entry

```markdown
### Fixed
- **Missing-instance queue handling (SQLite & runtime):** SQLite now hands non-`QueueMessage` batches for instances without persisted history to the orchestration dispatcher instead of rolling back in place and blocking later instances. The dispatcher retries missing-instance `CancelInstance` messages with exponential backoff (1 s doubled, capped at 60 s) up to `RuntimeOptions::missing_instance_cancel_max_attempts` (default 10, clamped to `max_attempts`) before dropping with a warning and incrementing `duroxide_missing_instance_cancels_dropped_total`, and drops other missing-instance messages immediately with a warning without creating phantom `executions` rows.
- **Size-limit failure cleanup:** `fail_orchestration_for_limit` now leaves a single `OrchestrationFailed` terminal event with contiguous event IDs, cancels still-running sub-orchestrations from earlier committed turns (recording `SubOrchestrationCancelRequested`), and sends `SubOrchFailed` to the parent orchestration.
- **Fallback commit cleanup:** After a permanent `ack_orchestration_item` failure, the fallback failure commit now preserves `#1 OrchestrationStarted` on first turns (including continue-as-new successors), cancels earlier-committed running sub-orchestrations, and sends `SubOrchFailed` to the parent orchestration.
- **SQLite stress crate build:** Enabled the `sqlite` feature on the `duroxide` path dependency in `sqlite-stress/Cargo.toml` so `./run-stress-tests.sh` compiles after `0.3.0` removed `sqlite` from default features.
```

---

## Follow-Ups

- Register `test_message_for_missing_instance_blocks_no_other_instance` in `duroxide-pg` in a follow-up PR.
- Build durable-handles parts `p2` (replay poll rule `H30`), `p3a`, `p3b`, and `p3c` stacked on this branch.
