# Implementation Report: Preserve Live Activities on Lock Renewal Failure (Issue #56)

**Status:** Ready to Publish · **Repo:** `microsoft/duroxide` · **Base `origin/main`:** `93f522348dfe996d48293c735cae832c6968fabe` · **Issue:** [#56](https://github.com/microsoft/duroxide/issues/56)

## Summary

This change fixes permanent activity loss after a transient lock-renewal failure and removes false warnings and infrastructure error metrics on normal activity cancellation.
`spawn_activity_manager` now retries retryable `renew_work_item_lock` errors with bounded backoff (`200 ms` doubling to `1 s`) within the active lease.
`run_activity_with_cancellation` replaces `ack_work_item(token, None)` with one fenced `abandon_work_item(token, Some(100 ms), false)` call via `abandon_cancelled_activity`.

## What Changed and Why

| File | Summary of change |
|---|---|
| `src/runtime/dispatchers/worker.rs` | Captured `lease_acquired_at` on fetch; retried retryable renewal errors within `lease_deadline` anchored at `attempt_started_at`; replaced `ack_work_item(token, None)` with fenced `abandon_cancelled_activity`; updated cancellation grace log message; added `TLA+:` annotations. |
| `src/providers/mod.rs` | Updated `renew_work_item_lock` doc comment to describe bounded retry on retryable errors before cancellation. |
| `docs/provider-implementation-guide.md` | Replaced the removed `ack_work_item(token, None)` cancellation paragraph with renewal retry, fenced abandon, and the permanent-error provider contract for missing or reassigned tokens. |
| `docs/formal/activity-lock-renewal/*` | Added directed TLA+ model `ActivityLockRenewal.tla`, 9 `.cfg` cases, `README.md`, and `CORRESPONDENCE.md`. |
| `docs/botdocs/issue-56/*` | Added `design-spec.md`, `impl-spec.md`, `test-spec.md`, and `implementation-report.md`. |
| `tests/common/fault_injection.rs` | Added purely additive `FailingProvider` fields and methods for counted retryable/permanent renewal failures, renewal call counts, and retryable abandon failures. |
| `tests/worker_reliability_test.rs` | Appended 6 new regression tests and updated 2 approved existing tests under `existing-test-edit`. |
| `tests/user_cleanup_tests.rs` | Updated 1 approved existing cancellation cleanup test under `existing-test-edit`. |

## Deviations From Specs

- Added `docs/provider-implementation-guide.md` update during Round 1 review to replace the stale `ack_work_item(token, None)` paragraph and state the permanent-error provider contract.
- Changed the cancellation grace info log from `"Orchestration terminated, waiting for activity grace period"` to `"Activity cancellation signaled, waiting for grace period"` during Round 1 review so renewal-triggered cancellations are not mislabeled as orchestration termination.
- Kept `fail_next_renew_work_item_lock: AtomicBool` verbatim in `tests/common/fault_injection.rs` rather than delegating to the new retryable counter so zero existing helper lines changed.

## Test Results

| Phase | Command | Result |
|---|---|---|
| RED (before fix) | `cargo nextest run --all-features --no-fail-fast --test worker_reliability_test -E "test(/worker_retries_retryable_renewal\|worker_cancels_and_abandons_when_retryable\|worker_redelivers_well_behaved\|worker_recovers_after_retryable_renewal\|worker_records_infra_error_and_redelivers\|worker_drops_ok_returned_during_cancellation/)"` | 0 passed, 6 failed (all 6 failed for expected pre-fix reasons) |
| Targeted integration suites | `cargo nextest run --all-features --test worker_reliability_test --test user_cleanup_tests --test cancellation_tests --test observability_tests --test runtime_task_tree_tests` | 100 passed, 0 failed, 0 skipped |
| Worker unit tests | `cargo nextest run --all-features --lib -E "test(/worker/)"` | 13 passed, 0 failed |
| Full suite Pass 1 | `./run-tests.sh` (`cargo nextest run --all-features`) | 1,399 passed, 0 failed, 1 skipped (336.1 s) |
| Full suite Pass 2 | `./run-tests.sh` (`cargo nextest run`, no default features) | 1,396 passed, 0 failed, 1 skipped (336.2 s) |
| Doc tests | `cargo test --doc --all-features` | 46 passed, 0 failed, 74 ignored |
| Format and lint | `cargo fmt --all --check && cargo clippy --all-targets --all-features -- -D warnings` | Passed (0 diffs, 0 warnings) |
| Formal verification (TLC) | `ActivityLockRenewal.tla` across 9 configs (`fix`, `bug`, 3 faults, 4 witnesses) | `fix`: 32,884,522 states generated, 3,635,996 distinct, 0 errors; `bug`, 3 faults, and 4 witnesses produced expected counterexamples |

## Review Rounds

### Round 1 — `changes_required`

| Severity | Finding | Resolution |
|---|---|---|
| Blocker | `tests/common/fault_injection.rs` modified 4 existing `fail_next_renew_work_item_lock` lines instead of staying purely additive. | Fixed: restored all 4 original lines verbatim; verified 0 deleted lines vs `origin/main`. |
| Blocker | `design-spec.md` called helper changes additive and omitted 4 removed lines of test 2 in the relaxed-rules table. | Fixed: made helper purely additive and listed every edited and removed line across all 3 tests. |
| Important | `docs/provider-implementation-guide.md` still documented `ack_work_item(token, None)` on cancellation. | Fixed: updated cancellation and lock-renewal error-handling documentation and permanent-error provider contract. |
| Important | Full local suite (`./run-tests.sh` + doctests) had not yet run on the head. | Fixed: ran `./run-tests.sh` (1,399 + 1,396 passed) and `cargo test --doc --all-features` (46 passed) on the Round 2 head. |
| Minor (8 items) | Fetch-reply anchor gap, `abandon_cancelled_activity` wording, `NoStaleOwnerSteal` mismatch, `user_cleanup_tests.rs` comment, ghost-counter `NoInfraErrorOnCleanCancel`, internal spec notes, redundant `.filter`, and cancellation grace log text. | All 8 fixed and verified (re-ran exhaustive TLC, targeted tests, full suite, and style linter). |

### Round 2 — `approved`

- Verdict: `approved` (0 blockers, 0 important findings).
- Minor note 1: refine test-3 row wording in `design-spec.md` (`committed_ack == previous_commits` was unchanged; 1-line comment replaced by 2-line comment) — updated in `design-spec.md` before publish.
- Minor note 2: mention the cancellation grace log text change in the PR body — included in PR body and Changelog entry below.

## Compatibility

No public API, trait signature, `ProviderError` field, option, metric type, event schema, or SQLite schema changed.
No existing test was deleted.
Only the three existing tests explicitly approved under `existing-test-edit` were edited.

### Verification Commands Used

```bash
git diff --stat origin/main...HEAD
git diff origin/main...HEAD -- tests/
```

### Rules Relaxed for This Change

| Rule | Why needed | Exact files and assertions changed | Approval |
|---|---|---|---|
| `existing-test-edit` | Removing `ack_work_item(token, None)` on cancellation and retrying retryable renewal errors invalidates three tests that asserted the old `ack(None)` call or single-retryable-renewal cancellation. | 1. `tests/worker_reliability_test.rs` (`worker_does_not_retry_cancelled_activity_ack`): changed `#[tokio::test]` to `#[tokio::test(flavor = "current_thread")]` and added tracing capture; replaced `remaining_retryable_ack_failures() == 0` with `== 1`; replaced `calls.len() == 2` and `[Ack(None), Abandon]` with `calls.len() == 1` (`Abandon`), `activity_infra_errors == 0`, and 0 worker warnings.<br>2. `tests/worker_reliability_test.rs` (`worker_redelivers_after_transient_renewal_and_cancellation_ack_failures`): replaced `fail_next_renew_work_item_lock()` with `fail_next_renew_work_item_lock_permanent(1)`; removed `test.provider.fail_next_ack_work_item_retryable(1);`, `assert_eq!(test.provider.remaining_retryable_ack_failures(), 0);`, and `assert_eq!(token, abandoned);`; replaced `[Ack(None), Abandon, Ack(Some)]` and its panic message with `[Abandon, Ack(Some)]` on a new token.<br>3. `tests/user_cleanup_tests.rs` (`user_cleanup_cancellation_preserves_original_worker_and_single_ack`): replaced `until` on `ProviderReturn(AcknowledgeActivity)` with next `ProviderEnter(FetchActivity)` after run starts; replaced `entered_ack == previous_enters + 1` with `== previous_enters`, added `returned_ack == previous_returns`, kept unchanged `committed_ack == previous_commits`, and replaced the 1-line stale ack-failure comment with a 2-line abandon comment. | `@affandar` approved `existing-test-edit` on 2026-12-15 for `microsoft/duroxide#56`. |

### Exact Edited Lines in Existing Tests

1. `tests/worker_reliability_test.rs` (`worker_does_not_retry_cancelled_activity_ack`):
   - `#[tokio::test]` -> `#[tokio::test(flavor = "current_thread")]` plus `install_tracing_capture()`.
   - `assert_eq!(test.provider.remaining_retryable_ack_failures(), 0);` -> `assert_eq!(test.provider.remaining_retryable_ack_failures(), 1);` plus `assert_eq!(test.rt.metrics_snapshot().unwrap().activity_infra_errors, 0);`.
   - Replaced `assert_eq!(calls.len(), 2);`, `WorkItemCall::Ack { token, completion: None }` match, and `assert_eq!(calls[1], WorkItemCall::Abandon { token: token.clone() });` with `calls.len() == 1`, `matches!(&calls[0], WorkItemCall::Abandon { .. })`, and 0 worker warnings check.
2. `tests/worker_reliability_test.rs` (`worker_redelivers_after_transient_renewal_and_cancellation_ack_failures`):
   - Replaced `test.provider.fail_next_renew_work_item_lock();` and `test.provider.fail_next_ack_work_item_retryable(1);` with `test.provider.fail_next_renew_work_item_lock_permanent(1);`.
   - Removed `assert_eq!(test.provider.remaining_retryable_ack_failures(), 0);`, `WorkItemCall::Ack { token, completion: None }`, and `assert_eq!(token, abandoned);`.
   - Replaced `assert_ne!(token, redelivered);` with `assert_ne!(abandoned, redelivered);` and updated the panic message.
3. `tests/user_cleanup_tests.rs` (`user_cleanup_cancellation_preserves_original_worker_and_single_ack`):
   - Added `entered_fetch` and `fetches_while_running` captured after `starts.recv()`.
   - Replaced `until(|| f.hooks.hits(returned_ack) == previous_returns + 1).await;` with `until(|| f.hooks.hits(entered_fetch) > fetches_while_running).await;`.
   - Replaced `assert_eq!(f.hooks.hits(entered_ack), previous_enters + 1);` with `assert_eq!(f.hooks.hits(entered_ack), previous_enters);` and `assert_eq!(f.hooks.hits(returned_ack), previous_returns);`.
   - Replaced `// Cancellation steals the SQLite lease; the single ack attempt fails.` with the 2-line abandon comment.
4. `tests/common/fault_injection.rs`: 0 existing lines modified or deleted (64 added lines only).

## Gates

| Gate | Status | Evidence |
|---|---|---|
| F1 — Full local suite | Pass | `./run-tests.sh` (`1,399` passed with `--all-features`, `1,396` passed without default features, `0` failed) and `cargo test --doc --all-features` (`46` passed, `0` failed) on merged head (`origin/main` = `93f52234`). |
| F2 — Existing tests | Pass | Only the 3 tests approved by `@affandar` under `existing-test-edit` were edited; `tests/common/fault_injection.rs` has 0 deleted/edited lines. |
| F3 — No workaround | Pass | Root-cause fix in `spawn_activity_manager` and `run_activity_with_cancellation`; verified by independent reviewer. |
| F4 — Component TLA+ model | Pass | `docs/formal/activity-lock-renewal/ActivityLockRenewal.tla` verified exhaustively by TLC (`32,884,522` generated, `3,635,996` distinct, `0` errors on `fix`; `bug`, 3 faults, and 4 witnesses produced expected counterexamples); `TLA+:` annotations match `CORRESPONDENCE.md`. |
| F5 — Independent review | Pass | Cross-family review approved in Round 2 (0 blockers, 0 important findings). |
| F6 — What this adds | Pass | Listed in `design-spec.md` ("What This Adds") and PR body: zero new public fields, values, flags, exports, events, or stored columns. |
| F7 — No personal email | Pass | Automated grep across full diff and commit headers returned 0 personal emails; owner attributed as `@affandar`. |

## Changelog entry

- **Fixed (worker):** Retry retryable `renew_work_item_lock` errors with bounded exponential backoff (`200 ms` to `1 s`) within the active lease instead of immediately cancelling running activities (#56).
- **Fixed (worker):** Replace `ack_work_item(token, None)` on cancellation with one fenced `abandon_work_item(token, Some(100 ms), false)` call (#56). Falsely cancelled live items now redeliver, and normal lock-stolen cancellations emit 0 worker warnings and 0 `activity_infra_errors`.
- **Changed (logging):** Updated the activity cancellation grace log line from `"Orchestration terminated, waiting for activity grace period"` to `"Activity cancellation signaled, waiting for grace period"`.

## Follow-ups

- `microsoft/duroxide-pg#30` (out-of-repo): classify PostgreSQL `57014` (`statement_timeout`) and `40001` (`serialization_failure`) as retryable in `duroxide-pg`. That allows in-place renewal retries instead of redelivery.
- Future API enhancement: consider a non-breaking helper or error kind for lock loss if external providers need to separate lock loss from other permanent errors.
