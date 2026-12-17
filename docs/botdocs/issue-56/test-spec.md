# Test Spec: Activity Lock Renewal Retry and Fenced Cancellation Abandon (Issue #56)

**Status:** Proposed · **Repo:** `microsoft/duroxide` · **Base `origin/main`:** `93f522348dfe996d48293c735cae832c6968fabe`

## Summary

This plan defines six new RED-to-GREEN regression tests and three approved existing-test updates.
It also lists the targeted test suites covering touched worker paths and the full local gate command.
Every test runs on the checked-out `pse-devws10` builder pod with ambient `PG*` and `AZURE_*` variables unset.

## Environment Setup Command

Run every Cargo command in `/workspace/tasks/duroxide-issue-56` on `pse-devws10` with this prefix:

```bash
unset PGHOST PGPORT PGUSER PGPASSWORD PGDATABASE PGSSLMODE \
      AZURE_CLIENT_ID AZURE_TENANT_ID AZURE_FEDERATED_TOKEN_FILE
export RUSTUP_HOME=/workspace/toolchains/rust-duroxide/rustup
export CARGO_HOME=/workspace/toolchains/rust-duroxide/cargo
export PATH="$CARGO_HOME/bin:$PATH"
```

## New Regression Tests (Must Fail Before Fix)

All six tests live in `tests/worker_reliability_test.rs`.

| # | Test name | Scenario and assertions | Expected pre-fix RED failure |
|---|---|---|---|
| 1 | `worker_retries_retryable_renewal_failure_and_completes_without_cancellation` | 60 s lock, 59 s buffer (1 s renewal). Activity exits on `ctx.cancelled()`, else sleeps 3 s and returns `Ok("done")`. Inject 2 retryable renewal failures. Assert `Completed("done")`, 1 run, `cancelled == false`, `renew_calls >= 3`, single `Ack(Some("done"))`, 0 abandons, 0 `activity_infra_errors`. | First renewal error cancels activity; `ack(None)` deletes live row; `wait_for_orchestration` times out with `Running` and 0 queued items. |
| 2 | `worker_cancels_and_abandons_when_retryable_renewal_exhausts_lease` | 2 s lock, 500 ms buffer (1 s renewal). Inject 3 retryable renewal failures so retries at 1.0 s, 1.2 s, 1.6 s exhaust the 2 s lease while lock is still valid. Run 1 exits on `ctx.cancelled()`; run 2 returns `Ok("recovered")`. Assert `Completed("recovered")`, 2 runs, `renew_calls >= 3`, `[Abandon(t1), Ack(t2, Some("recovered"))]` with `t1 != t2`, 0 `Ack(None)`, 0 `activity_infra_errors`. | First renewal error cancels at 1.0 s and `ack(None)` deletes live row; orchestration times out in `Running`. |
| 3 | `worker_redelivers_well_behaved_activity_after_permanent_renewal_error_on_valid_lock` | 60 s lock, 59 s buffer. Inject 1 permanent renewal failure while lock stays valid (models `duroxide-pg#30`). Run 1 exits on `ctx.cancelled()`; run 2 returns `Ok("redelivered")`. Assert `Completed("redelivered")`, 2 runs, `[Abandon(t1), Ack(t2, Some("redelivered"))]`, 0 `Ack(None)`, 0 `activity_infra_errors`. | `ack(None)` deletes live row; orchestration times out in `Running`. |
| 4 | `worker_recovers_after_retryable_renewal_and_retryable_completion_ack` | 60 s lock, 59 s buffer. Activity sleeps 1.5 s then returns `Ok("done")`. Inject 1 retryable renewal failure and 2 retryable completion-ack failures. Assert `Completed("done")`, 1 run, 3 identical `Ack(t1, Some("done"))` calls, 0 abandons, 0 `activity_infra_errors`. | Transient renewal failure cancels activity; `ack(None)` either fails and triggers 2 runs or deletes the live row. |
| 5 | `worker_records_infra_error_and_redelivers_when_cancelled_abandon_fails_retryably` | 2 s lock, 500 ms buffer (`current_thread` for tracing capture). Inject 1 permanent renewal failure and 1 retryable abandon failure. Run 1 exits on `ctx.cancelled()`; run 2 returns `Ok("after-expiry")`. Assert `Completed("after-expiry")`, 2 runs, `activity_infra_errors == 1`, warning `"Failed to abandon cancelled activity work item; waiting for lock expiry"`, `[Abandon(t1), Ack(t2, Some("after-expiry"))]`, 0 `Ack(None)`. | `ack(None)` deletes the live row before abandon runs; orchestration times out in `Running`. |
| 6 | `worker_drops_ok_returned_during_cancellation_grace_and_abandons_live_lock` | 60 s lock, 59 s buffer. Run 1 awaits `ctx.cancelled()` and returns `Ok("cancelled-stub")` inside grace period; run 2 returns `Ok("real-result")`. Inject 1 permanent renewal failure. Assert `Completed("real-result")`, 2 runs, `[Abandon(t1), Ack(t2, Some("real-result"))]`, 0 `Ack(None)`. | `ack(None)` deletes live row; orchestration times out in `Running`. |

## Approved Existing Test Updates (`existing-test-edit`)

| File | Test name | Updated verification |
|---|---|---|
| `tests/worker_reliability_test.rs` | `worker_does_not_retry_cancelled_activity_ack` | Keeps real `cancel_instance` and 1 run; uses `current_thread` + tracing capture; asserts `remaining_retryable_ack_failures() == 1`, 0 acks, 1 `Abandon`, 0 `duroxide::runtime` warnings, and 0 `activity_infra_errors`. |
| `tests/worker_reliability_test.rs` | `worker_redelivers_after_transient_renewal_and_cancellation_ack_failures` | Keeps pending run 1 and redelivered `"done"`; injects 1 permanent renewal failure instead of retryable renewal + ack failure; asserts `[Abandon(t1), Ack(t2, Some("done"))]` with `t1 != t2`. |
| `tests/user_cleanup_tests.rs` | `user_cleanup_cancellation_preserves_original_worker_and_single_ack` | Waits for next `ProviderEnter(FetchActivity)` after `drops` reaches `occurrence + 1`; asserts 0 `AcknowledgeActivity` enters, returns, and commits; keeps all cleanup, incident, worker-slot, and history assertions. |

## Targeted Test Commands (During Build and Fix)

```bash
# 1. RED phase: confirm all 6 new tests fail before the fix
cargo nextest run --all-features --test worker_reliability_test -E 'test(/worker_retries_retryable_renewal|worker_cancels_and_abandons_when_retryable|worker_redelivers_well_behaved|worker_recovers_after_retryable_renewal|worker_records_infra_error_and_redelivers|worker_drops_ok_returned_during_cancellation/)'

# 2. GREEN phase: targeted suites covering worker reliability, cleanup, cancellation, and observability
cargo nextest run --all-features \
  --test worker_reliability_test \
  --test user_cleanup_tests \
  --test cancellation_tests \
  --test observability_tests \
  --test runtime_task_tree_tests

# 3. Formatting and lint gates
cargo fmt --all --check
cargo clippy --all-targets --all-features -- -D warnings
```

## Formal Verification Command (Gate 1)

```bash
for cfg in ActivityLockRenewal ActivityLockRenewal_bug \
           ActivityLockRenewal_fault_unfenced \
           ActivityLockRenewal_fault_ack_ok \
           ActivityLockRenewal_fault_infra_err \
           ActivityLockRenewal_witness_retry \
           ActivityLockRenewal_witness_redeliver \
           ActivityLockRenewal_witness_fenced \
           ActivityLockRenewal_witness_clean_cancel; do
  /workspace/toolchains/jdk-21/bin/java -XX:+UseParallelGC \
    -cp /workspace/toolchains/tla/tla2tools.jar tlc2.TLC \
    -workers auto -deadlock -config "docs/formal/activity-lock-renewal/${cfg}.cfg" \
    docs/formal/activity-lock-renewal/ActivityLockRenewal.tla
done
```

## Full Local Suite Command (Gate F1 at Publish)

```bash
./run-tests.sh
cargo test --doc --all-features
```
