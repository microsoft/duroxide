# Design Spec: Preserve Live Activities on Lock Renewal Failure (Issue #56)

**Status:** Proposed · **Repo:** `microsoft/duroxide` · **Base `origin/main`:** `93f522348dfe996d48293c735cae832c6968fabe` · **Issue:** [#56](https://github.com/microsoft/duroxide/issues/56)

## Summary

One transient failure while renewing an activity lock cancels the running activity and deletes its queue row without queuing a result.
The orchestration that scheduled the activity then waits forever in the `Running` state.
This fix retries retryable lock-renewal errors within the active lease and replaces deletion on cancellation with a fenced abandon.

## Background

The worker dispatcher polls the provider for locked activity items, renews each lock in the background, and runs the user handler.
When an orchestration ends or cancels a branch, the provider deletes the activity row so the next lock renewal fails and signals cancellation.

| Name | Role in repro and fix |
|---|---|
| `worker_queue` | Storage table holding one locked row per in-flight activity, keyed by `lock_token` and `locked_until`. |
| `spawn_activity_manager` | Background task that calls `renew_work_item_lock` periodically and cancels `cancellation_token` when the lock is gone. |
| `run_activity_with_cancellation` | Dispatcher loop that races the activity handler against `cancellation_token` and cleans up after cancellation. |
| `ack_work_item(token, None)` | Deletes a valid `worker_queue` row and queues no completion event for the orchestration. |
| `abandon_work_item(token, delay, false)` | Clears `lock_token` and `locked_until` on a matching row so a worker fetches it again; returns a permanent error if the row is gone or reassigned. |

## Repro

An orchestration `renewal-repro` awaits one activity `Work` that exits immediately when `ctx.cancelled()` fires and otherwise returns `Ok("done")` after 3 s.
The runtime uses `worker_lock_timeout = 60 s`, `worker_lock_renewal_buffer = 59 s` (first renewal at 1 s), and `activity_cancellation_grace_period = 500 ms`.

| Step | What happens | State after step |
|---|---|---|
| 0 | Worker fetches `Work` with `lock_token = T1`. | `worker_queue` has 1 row (`T1`, expires at `t = 60 s`). `orchestrator_queue` has 0 rows. |
| 1 | At `t = 1 s`, `renew_work_item_lock(T1, 60 s)` fails with a retryable pool timeout. | `worker_queue` row `T1` is still valid until `t = 60 s`. |
| 2 | `spawn_activity_manager` cancels `cancellation_token` and exits its loop. | Activity `Work` observes `ctx.cancelled()` and returns `Err("stopped")` in under 10 ms. |
| 3 | `run_activity_with_cancellation` finishes the grace wait and calls `ack_work_item(T1, None)`. | Lock `T1` is still valid, so the provider deletes the row and queues nothing. |
| 4 | Caller waits 10 s for `renewal-repro` to finish. | **Wrong result:** `wait_for_orchestration` times out; status stays `Running`, `worker_queue = 0`, `orchestrator_queue = 0`. |

**What the caller observes:** The orchestration stays `Running` forever with `ActivityScheduled` as its last history event and zero queued work items.
In a PilotSwarm deployment, a connection-pool burst caused this exact failure on two live activities.

## Why It Happens

Two defects in the worker dispatcher combine to delete live work:

1. **Every renewal error triggers cancellation.** The renewal loop treats every `Err(e)` from `renew_work_item_lock` as lock loss without checking `e.is_retryable()`.
   A single pool timeout or busy-database error cancels a healthy activity even with 5 s to 59 s left on its lease.
2. **Cancellation deletes still-valid rows.** The cancellation branch calls `ack_work_item(token, None)` after the grace wait.
   Because a well-behaved activity exits quickly when cancelled, the lock is still valid, so the provider deletes the row and enqueues no completion.

A secondary defect affects every normal cancellation.
When the orchestrator genuinely stole the lock, `ack_work_item(token, None)` always fails with a permanent error.
That failure logs two warnings, calls `abandon_work_item` as a fallback, and increments `activity_infra_errors`.

See **Source References** below for the exact `worker.rs` and `sqlite.rs` line anchors.

## The Fix

Retry retryable `renew_work_item_lock` errors with bounded backoff (`200 ms` doubling to `1 s`) while `now + retry_delay < lease_deadline`.
In the cancellation branch, drop `ack_work_item(token, None)` and call `abandon_work_item(token, Some(100 ms), false)` once, treating a permanent error as an expected stolen or expired lock.

### Same Repro With the Fix (Path 1: Retryable Renewal Recovers)

| Step | What happens | State after step |
|---|---|---|
| 0 | Worker fetches `Work` with `lock_token = T1`. | `lease_deadline = t0 + 60 s`; `next_renewal_at = t0 + 1 s`. |
| 1 | At `t = 1.0 s`, `renew_work_item_lock(T1, 60 s)` fails with a retryable pool timeout. | `remaining = 59.0 s > 200 ms`. |
| 2 | **Differs:** `spawn_activity_manager` logs a warning, keeps `cancellation_token` active, and schedules a retry at `t = 1.2 s`. | Activity `Work` keeps running without seeing cancellation. |
| 3 | **Differs:** At `t = 1.2 s`, retry succeeds; `lease_deadline` advances to `t0 + 61.2 s` and `retry_delay` resets to `200 ms`. | `worker_queue` row `T1` stays locked and renewed. |
| 4 | At `t = 3.0 s`, `Work` returns `Ok("done")` and `ack_work_item(T1, Some(ActivityCompleted))` commits. | **Right result:** `renewal-repro` completes with `"done"` in 1 run and 0 infra errors. |

### Second Path (Permanent Renewal Error or Lease Exhausted on a Live Lock)

Suppose the provider returns a permanent renewal error (or retryable errors outlast `lease_deadline`) while row `T1` is still valid.

| Step | What happens | State after step |
|---|---|---|
| 1 | `spawn_activity_manager` cancels `cancellation_token` and stops renewing. | Activity `Work` observes `ctx.cancelled()` and exits within the grace period. |
| 2 | **Differs:** `run_activity_with_cancellation` calls `abandon_work_item(T1, Some(100 ms), false)`. | Row `T1` is released (`lock_token = NULL`, visible after 100 ms) instead of deleted. |
| 3 | After 100 ms, a worker fetches `Work` with new `lock_token = T2`, runs it, and commits `ActivityCompleted`. | **Right result:** `renewal-repro` completes with `"done"` in 2 runs and 0 infra errors. |

### Genuine Cancellation Path (Lock Already Stolen)

When the orchestrator cancelled the activity, `worker_queue` no longer holds `T1`.
`abandon_work_item(T1, Some(100 ms), false)` returns a permanent error (`rows_affected = 0`), logs at `debug`, emits 0 warnings, and records 0 `activity_infra_errors`.

<svg viewBox="0 0 860 320" xmlns="http://www.w3.org/2000/svg" role="img" aria-label="Activity lock renewal and fenced cancellation flow">
  <rect width="860" height="320" fill="#0d1117" rx="8"/>
  <text x="24" y="30" fill="#e6edf3" font-family="ui-sans-serif,system-ui,sans-serif" font-size="15" font-weight="600">Activity Lock Renewal and Fenced Cancellation Flow</text>
  <rect x="24" y="54" width="180" height="58" fill="#161b22" stroke="#79c0ff" stroke-width="1.5" rx="6"/>
  <text x="114" y="79" fill="#e6edf3" font-family="ui-sans-serif,system-ui,sans-serif" font-size="12" text-anchor="middle" font-weight="600">renew_work_item_lock</text>
  <text x="114" y="98" fill="#8b949e" font-family="ui-sans-serif,system-ui,sans-serif" font-size="11" text-anchor="middle">attempt_started_at = now</text>

  <rect x="256" y="54" width="180" height="58" fill="#161b22" stroke="#56d364" stroke-width="1.5" rx="6"/>
  <text x="346" y="78" fill="#56d364" font-family="ui-sans-serif,system-ui,sans-serif" font-size="12" text-anchor="middle" font-weight="600">Ok(())</text>
  <text x="346" y="96" fill="#e6edf3" font-family="ui-sans-serif,system-ui,sans-serif" font-size="11" text-anchor="middle">advance deadline, reset backoff</text>

  <rect x="256" y="138" width="210" height="62" fill="#161b22" stroke="#ffa657" stroke-width="1.5" rx="6"/>
  <text x="361" y="162" fill="#ffa657" font-family="ui-sans-serif,system-ui,sans-serif" font-size="12" text-anchor="middle" font-weight="600">Err(e) retryable &amp;&amp; fits lease</text>
  <text x="361" y="181" fill="#e6edf3" font-family="ui-sans-serif,system-ui,sans-serif" font-size="11" text-anchor="middle">sleep 200ms..1s, retry loop</text>

  <rect x="256" y="226" width="210" height="66" fill="#161b22" stroke="#f85149" stroke-width="1.5" rx="6"/>
  <text x="361" y="250" fill="#f85149" font-family="ui-sans-serif,system-ui,sans-serif" font-size="12" text-anchor="middle" font-weight="600">Permanent Err OR lease out</text>
  <text x="361" y="269" fill="#e6edf3" font-family="ui-sans-serif,system-ui,sans-serif" font-size="11" text-anchor="middle">cancel token, wait grace / abort</text>

  <rect x="524" y="138" width="312" height="154" fill="#161b22" stroke="#30363d" stroke-width="1.5" rx="6"/>
  <text x="680" y="162" fill="#79c0ff" font-family="ui-sans-serif,system-ui,sans-serif" font-size="12" text-anchor="middle" font-weight="600">abandon_work_item(token, 100ms, false)</text>
  <text x="542" y="190" fill="#56d364" font-family="ui-sans-serif,system-ui,sans-serif" font-size="11">Ok(()) -&gt; live row unlocked, redelivers (info)</text>
  <text x="542" y="218" fill="#e6edf3" font-family="ui-sans-serif,system-ui,sans-serif" font-size="11">Permanent Err -&gt; stolen/expired no-op (debug)</text>
  <text x="542" y="246" fill="#ffa657" font-family="ui-sans-serif,system-ui,sans-serif" font-size="11">Retryable Err -&gt; warn + infra metric, wait expiry</text>
  <text x="542" y="274" fill="#8b949e" font-family="ui-sans-serif,system-ui,sans-serif" font-size="11">0 ack_work_item(None) calls; fenced by token</text>

  <line x1="204" y1="83" x2="256" y2="83" stroke="#56d364" stroke-width="1.5"/>
  <line x1="114" y1="112" x2="114" y2="259" stroke="#30363d" stroke-width="1.5"/>
  <line x1="114" y1="169" x2="256" y2="169" stroke="#ffa657" stroke-width="1.5"/>
  <line x1="114" y1="259" x2="256" y2="259" stroke="#f85149" stroke-width="1.5"/>
  <line x1="466" y1="259" x2="524" y2="259" stroke="#79c0ff" stroke-width="1.5"/>
</svg>

## What the Fix Does Not Cover

| Remaining case | Example and outcome |
|---|---|
| Out-of-repo provider error classification (`microsoft/duroxide-pg#30`) | `duroxide-pg` classifies PostgreSQL `57014` (`statement_timeout`) and `40001` (`serialization_failure`) as permanent. Those errors still trigger cancellation, but fenced abandon now redelivers the item instead of losing it. |
| Dedicated lock-lost error kind on `ProviderError` | Adding a field to `ProviderError` breaks external providers because all three fields are `pub`. Separate major/minor API work can add a helper if needed. |
| Orchestrator turn lock renewal | `spawn_orchestration_lock_renewal_task` does not call `ack(None)` and is out of scope for issue #56. |
| Non-idempotent side effects on redelivery | If renewal fails past `lease_deadline` or a provider returns a permanent error on a live lock, redelivery runs the activity again under Duroxide's at-least-once contract. |

## Rejected Alternatives

| Alternative | Reason rejected |
|---|---|
| Add a `lock_lost` field to `ProviderError` | Breaking change to a public struct with all `pub` fields (`operation`, `message`, `retryable`). Breaks external provider crates. |
| Ack `Ok(output)` returned during the cancellation grace period | Unsafe. A handler that awaits `ctx.cancelled()` may return an early cancellation stub `Ok(...)`. Acking it on a false cancellation would commit a fake result to history. |
| Retry `renew_work_item_lock` without a lease-deadline bound | Unsafe. If storage stays unreachable past `locked_until`, another worker steals the activity while the first worker keeps running uncancelled. |
| Skip `abandon_work_item` on cancellation and wait for lease expiry | Delays recovery of a falsely cancelled item by up to the full `worker_lock_timeout` (30 s to 60 s). |

## Compatibility and Risks

- **API and storage compatibility:** Zero breaking changes. `Provider`, `ProviderError`, `RuntimeOptions`, metrics types, event schemas, and SQLite tables stay unchanged.
- **Poison safety:** Cancelled abandons pass `ignore_attempt = false`, so repeated permanent renewal faults still hit `max_attempts` instead of looping forever.
- **Fencing safety:** `abandon_work_item` filters by `WHERE lock_token = ?`. A stale worker can never release a row claimed by another worker.
- **Formal verification:** A directed TLA+ model under `docs/formal/activity-lock-renewal/` checks `NoLostActivity`, `LiveLeaseOwnership`, `NoBogusCancelCompletion`, and `NoInfraErrorOnCleanCancel` across hostile failures, reply-lost commits, expiry races, and crashes.

### What This Adds

- **Public fields, values, flags, exports, events, and stored columns:** None.
- **Internal runtime code:** Three private constants (`INITIAL_RENEWAL_RETRY_BACKOFF`, `MAX_RENEWAL_RETRY_BACKOFF`, `CANCELLED_ACTIVITY_ABANDON_DELAY`), `lease_acquired_at` on private `ActivityWorkContext`, and private helper `abandon_cancelled_activity` in `src/runtime/dispatchers/worker.rs`.
- **Documentation:** Updated cancellation and lock-renewal error contract in `src/providers/mod.rs` and `docs/provider-implementation-guide.md`.
- **Formal model:** `docs/formal/activity-lock-renewal/` (`ActivityLockRenewal.tla`, `.cfg` cases, `README.md`, `CORRESPONDENCE.md`).
- **Test helpers:** Purely additive fault-injection fields and methods on `FailingProvider` in `tests/common/fault_injection.rs` (zero existing lines modified or removed).

## Rules Relaxed for This Change

| Rule | Why needed | Exact files and assertions changed | Approval |
|---|---|---|---|
| `existing-test-edit` | Removing `ack_work_item(token, None)` on cancellation and retrying retryable renewal errors invalidates three tests that asserted the old `ack(None)` call or single-retryable-renewal cancellation. | 1. `tests/worker_reliability_test.rs` (`worker_does_not_retry_cancelled_activity_ack`): changed `#[tokio::test]` to `#[tokio::test(flavor = "current_thread")]` and added tracing capture; replaced `remaining_retryable_ack_failures() == 0` with `== 1`; replaced `calls.len() == 2` and `[Ack(None), Abandon]` with `calls.len() == 1` (`Abandon`), `activity_infra_errors == 0`, and 0 worker warnings.<br>2. `tests/worker_reliability_test.rs` (`worker_redelivers_after_transient_renewal_and_cancellation_ack_failures`): replaced `fail_next_renew_work_item_lock()` with `fail_next_renew_work_item_lock_permanent(1)`; removed `test.provider.fail_next_ack_work_item_retryable(1);`, `assert_eq!(test.provider.remaining_retryable_ack_failures(), 0);`, and `assert_eq!(token, abandoned);`; replaced `[Ack(None), Abandon, Ack(Some)]` and its panic message with `[Abandon, Ack(Some)]` on a new token.<br>3. `tests/user_cleanup_tests.rs` (`user_cleanup_cancellation_preserves_original_worker_and_single_ack`): replaced `until` on `ProviderReturn(AcknowledgeActivity)` with next `ProviderEnter(FetchActivity)` after run starts; replaced `entered_ack == previous_enters + 1` with `== previous_enters`, added `returned_ack == previous_returns`, kept unchanged `committed_ack == previous_commits`, and replaced the 1-line stale ack-failure comment with a 2-line abandon comment. | `@affandar` approved `existing-test-edit` on 2026-12-15 for `microsoft/duroxide#56`. |

## Source References

| Claim | Repo | File and lines | Commit SHA |
|---|---|---|---|
| Renewal loop cancels on every `Err(e)` | `microsoft/duroxide` | `src/runtime/dispatchers/worker.rs:1114-1174` | `93f522348dfe996d48293c735cae832c6968fabe` |
| Cancellation branch calls `ack_work_item(token, None)` | `microsoft/duroxide` | `src/runtime/dispatchers/worker.rs:658-705` | `93f522348dfe996d48293c735cae832c6968fabe` |
| Failed cancellation ack triggers fallback abandon and infra metric | `microsoft/duroxide` | `src/runtime/dispatchers/worker.rs:1025-1075` | `93f522348dfe996d48293c735cae832c6968fabe` |
| `ProviderError` has three `pub` fields | `microsoft/duroxide` | `src/providers/error.rs:41-48` | `93f522348dfe996d48293c735cae832c6968fabe` |
| SQLite `ack_work_item(token, None)` deletes valid row without enqueue | `microsoft/duroxide` | `src/providers/sqlite.rs:1985-2069` | `93f522348dfe996d48293c735cae832c6968fabe` |
| SQLite `abandon_work_item` fences on `WHERE lock_token = ?` | `microsoft/duroxide` | `src/providers/sqlite.rs:2125-2165` | `93f522348dfe996d48293c735cae832c6968fabe` |
| Relaxed existing tests in `worker_reliability_test.rs` | `microsoft/duroxide` | `tests/worker_reliability_test.rs:654-751` | `93f522348dfe996d48293c735cae832c6968fabe` |
| Relaxed existing test in `user_cleanup_tests.rs` | `microsoft/duroxide` | `tests/user_cleanup_tests.rs:223-279` | `93f522348dfe996d48293c735cae832c6968fabe` |
