# Implementation Spec: Activity Lock Renewal Retry and Fenced Cancellation Abandon (Issue #56)

**Status:** Proposed · **Repo:** `microsoft/duroxide` · **Base `origin/main`:** `93f522348dfe996d48293c735cae832c6968fabe`

## Summary

This plan updates `src/runtime/dispatchers/worker.rs` and adds a directed TLA+ model under `docs/formal/activity-lock-renewal/`.
It also updates the three relaxed tests and adds six new regression tests.
No public types, traits, options, or storage schemas change.

## File Ownership

| File | Change |
|---|---|
| `src/runtime/dispatchers/worker.rs` | Retry retryable renewal errors within `lease_deadline`; replace `ack_work_item(token, None)` with fenced `abandon_cancelled_activity`; add `TLA+:` annotations. |
| `src/providers/mod.rs` | Update `renew_work_item_lock` doc comment to describe retryable error retries before cancellation. |
| `docs/provider-implementation-guide.md` | Replace the removed `ack_work_item(token, None)` cancellation paragraph with fenced abandon, renewal retry, and permanent-error provider contract rules. |
| `docs/formal/activity-lock-renewal/ActivityLockRenewal.tla` | Directed finite TLA+ model of renewal, retry, cancellation, fenced abandon, ack, expiry, and crashes. |
| `docs/formal/activity-lock-renewal/*.cfg` | Exhaustive safety config (`fix`), bug reproduction config (`old`), fault-injection configs, and non-vacuity witness configs. |
| `docs/formal/activity-lock-renewal/README.md` | Packet usage, commands, assumptions, and "Not modelled" list. |
| `docs/formal/activity-lock-renewal/CORRESPONDENCE.md` | Line-by-line mapping between TLA+ actions and Rust code in `worker.rs` and `sqlite.rs`. |
| `tests/common/fault_injection.rs` | Add additive `FailingProvider` methods for counted retryable/permanent renewal failures, renewal call counts, and retryable abandon failures. |
| `tests/worker_reliability_test.rs` | Update the two approved existing tests and append six new regression tests. |
| `tests/user_cleanup_tests.rs` | Update the one approved existing cancellation cleanup test to synchronize on `FetchActivity` and assert 0 acks. |

## Ordered Implementation Steps

### Step 1 — Author and Verify the Directed TLA+ Model

1. Create `docs/formal/activity-lock-renewal/ActivityLockRenewal.tla` with two workers (`w1`, `w2`), bounded clock ticks, one activity row, `orchCancelled`, `orchCompleted`, `orchCompletionQueued`, and `Mode` (`"fix"`, `"old_ack_none"`, `"unfenced_abandon"`, `"ack_ok_on_cancel"`, `"infra_err_on_perm_abandon"`).
2. Model each provider call as an atomic step with hostile outcomes: commit-ok, commit-reply-lost (retryable error after DB commit), fail-retryable, and fail-permanent.
   Include a misclassified permanent error on a live lock.
3. Model worker crash, lock expiry, redelivery to `w2`, and orchestrator lock-stealing cancellation.
4. Write invariants over state predicates: `TypeOK`, `NoLostActivity`, `LiveLeaseOwnership`, `NoBogusCancelCompletion`, `NoInfraErrorOnCleanCancel`.
5. Run exhaustive TLC using OpenJDK 21 and `tla2tools.jar` v1.7.4 across:
   - `ActivityLockRenewal.cfg` (`Mode = "fix"`): must pass with 0 errors and `distinct states > 0`.
   - `ActivityLockRenewal_bug.cfg` (`Mode = "old_ack_none"`): must fail `NoLostActivity` with the issue #56 trace.
   - Fault configs (`unfenced_abandon`, `ack_ok_on_cancel`, `infra_err_on_perm_abandon`): each must break its matching invariant.
   - Witness configs: each must produce a counterexample proving retry recovery, false-cancel redelivery, stale-abandon fencing, and clean-cancel zero-infra-error are reachable.
6. Write `README.md` and `CORRESPONDENCE.md`, and pin the `.tla`, `.cfg`, and TLC stdout receipts as artifacts.

### Step 2 — Add Additive Test Helpers and RED Tests

1. In `tests/common/fault_injection.rs`, extend `FailingProvider` with purely additive fields and methods without altering any existing line or method contract:
   - `fail_next_renew_work_item_lock_retryable(&self, count: u32)`
   - `fail_next_renew_work_item_lock_permanent(&self, count: u32)`
   - `renew_work_item_lock_calls(&self) -> u32`
   - `fail_next_abandon_work_item_retryable(&self, count: u32)`
   - Keep `fail_next_renew_work_item_lock` and its `AtomicBool` field verbatim.
2. Append the six new regression tests from `test-spec.md` to `tests/worker_reliability_test.rs`.
3. Run the six new tests against unmodified `src/runtime/dispatchers/worker.rs` and confirm every one fails for the expected pre-fix reason.

### Step 3 — Update `src/runtime/dispatchers/worker.rs`

1. Define three private constants near `calculate_renewal_interval`:
   ```rust
   const INITIAL_RENEWAL_RETRY_BACKOFF: Duration = Duration::from_millis(200);
   const MAX_RENEWAL_RETRY_BACKOFF: Duration = Duration::from_secs(1);
   const CANCELLED_ACTIVITY_ABANDON_DELAY: Duration = Duration::from_millis(100);
   ```
2. Add `lease_acquired_at: tokio::time::Instant` to private struct `ActivityWorkContext`, captured right after `fetch_work_item` returns `Some(...)` in `process_next_work_item`.
3. Pass `ctx.lease_acquired_at` to `spawn_activity_manager`.
4. Replace `tokio::time::interval` in `spawn_activity_manager` with `tokio::time::sleep_until(next_renewal_at)`:
   - Initialize `lease_deadline = lease_acquired_at + lock_timeout`, `next_renewal_at = lease_acquired_at + renewal_interval`, and `retry_delay = INITIAL_RENEWAL_RETRY_BACKOFF`.
   - Record `attempt_started_at = tokio::time::Instant::now()` right before `store.renew_work_item_lock(&token, lock_timeout).await`.
   - On `Ok(())`: update `lease_deadline = attempt_started_at + lock_timeout`, `next_renewal_at = attempt_started_at + renewal_interval`, and reset `retry_delay = INITIAL_RENEWAL_RETRY_BACKOFF`.
   - On `Err(e) if e.is_retryable()`: compute `remaining = lease_deadline.checked_duration_since(now)`. If `remaining` is `Some(rem)` and `retry_delay < rem`, log a warning, set `next_renewal_at = now + retry_delay`, double `retry_delay` capped at `MAX_RENEWAL_RETRY_BACKOFF`, and continue. Otherwise log `info`, call `cancellation_token.cancel()`, and break.
   - On permanent `Err(e)`: log `info`, call `cancellation_token.cancel()`, and break.
5. Add private helper `abandon_cancelled_activity(rt: &Arc<Runtime>, ctx: &ActivityWorkContext)`:
   - Call `rt.history_store.abandon_work_item(&ctx.lock_token, Some(CANCELLED_ACTIVITY_ABANDON_DELAY), false).await`.
   - On `Ok(())`: log `info` that the lock was still held and abandoned for redelivery.
   - On `Err(e) if !e.is_retryable()`: log `debug` that the row was already removed or reassigned (0 warnings, 0 `activity_infra_errors`).
   - On retryable `Err(e)`: log `warn` and call `rt.record_activity_infra_error()`.
6. In `run_activity_with_cancellation`'s `_ = cancellation_token.cancelled() =>` branch, call `abandon_cancelled_activity(rt, ctx).await` and return `(Ok(()), ActivityOutcome::Cancelled)` instead of calling `ack_work_item(&ctx.lock_token, None)`.
7. Add `// TLA+: docs/formal/activity-lock-renewal/ActivityLockRenewal.tla <Action>` comments on the covered branches in `worker.rs`, and update the `renew_work_item_lock` doc comment in `src/providers/mod.rs`.

### Step 4 — Apply the Three Approved Existing Test Edits

Apply only the three test updates authorized in `design-spec.md` ("Rules Relaxed for This Change"):
1. `tests/worker_reliability_test.rs`: `worker_does_not_retry_cancelled_activity_ack`
2. `tests/worker_reliability_test.rs`: `worker_redelivers_after_transient_renewal_and_cancellation_ack_failures`
3. `tests/user_cleanup_tests.rs`: `user_cleanup_cancellation_preserves_original_worker_and_single_ack`

### Step 5 — Verify, Format, and Lint

1. Run all targeted tests in `test-spec.md` until green.
2. Run `cargo fmt --all --check` and `cargo clippy --all-targets --all-features -- -D warnings`.
3. Re-check `TLA+:` annotations against `CORRESPONDENCE.md` and confirm TLC receipts match the final code.
4. Run the full local test suite (`./run-tests.sh` and `cargo test --doc --all-features`).
