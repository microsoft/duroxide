# Activity Lock Renewal and Cancellation Formal Model

This packet verifies the worker activity lock renewal and cancellation cleanup protocol changed for `microsoft/duroxide#56`.

## What It Verifies

- `ActivityLockRenewal.tla` models two concurrent workers (`w1`, `w2`), one `worker_queue` row, bounded monotonic time, lock leases, retryable and permanent provider failures, commit-with-reply-lost responses, orchestrator lock-stealing cancellation, worker crashes, and poison handling.
- In `Mode = "old_ack_none"` (`ActivityLockRenewal_bug.cfg`), TLC reproduces issue #56 by violating `NoLostActivity`.
- In `Mode = "fix"` (`ActivityLockRenewal.cfg`), TLC exhaustively verifies all five safety invariants with zero errors.

## Configurations

| Config | Mode | Expected result | What it proves |
|---|---|---|---|
| `ActivityLockRenewal.cfg` | `fix` | PASS (0 errors) | All 5 invariants (`TypeOK`, `NoLostActivity`, `LiveLeaseOwnership`, `NoBogusCancelCompletion`, `NoInfraErrorOnCleanCancel`) hold exhaustively. |
| `ActivityLockRenewal_bug.cfg` | `old_ack_none` | FAIL `NoLostActivity` | Pre-fix `ack_work_item(token, None)` deletes a live row after a renewal failure. |
| `ActivityLockRenewal_fault_unfenced.cfg` | `unfenced_abandon` | FAIL `LiveLeaseOwnership` | Unfenced abandon breaks another worker's active lease. |
| `ActivityLockRenewal_fault_ack_ok.cfg` | `ack_ok_on_cancel` | FAIL `NoBogusCancelCompletion` | Acking an `Ok` returned during cancellation grace commits a bogus stub result. |
| `ActivityLockRenewal_fault_infra_err.cfg` | `infra_err_on_perm_abandon` | FAIL `NoInfraErrorOnCleanCancel` | Recording an infra error on a permanent lock-stolen abandon breaks clean cancellation observability. |
| `ActivityLockRenewal_witness_retry.cfg` | `fix` | FAIL `Canary_RetryableRenewalRecovers` | Retryable renewal failure recovers in 1 run without redelivery. |
| `ActivityLockRenewal_witness_redeliver.cfg` | `fix` | FAIL `Canary_FalseCancelRedelivers` | False cancellation on a live lock abandons and redelivers to completion. |
| `ActivityLockRenewal_witness_fenced.cfg` | `fix` | FAIL `Canary_StaleAbandonFenced` | Stale worker abandon is rejected while the new owner completes the activity. |
| `ActivityLockRenewal_witness_clean_cancel.cfg` | `fix` | FAIL `Canary_CleanCancelZeroInfraError` | Genuine orchestrator cancellation completes with 0 infra errors. |

## Running TLC

Requires OpenJDK 21 and `tla2tools.jar` (v1.7.4):

```bash
java -XX:+UseParallelGC -cp tla2tools.jar tlc2.TLC \
  -workers auto -deadlock -cleanup \
  -config docs/formal/activity-lock-renewal/ActivityLockRenewal.cfg \
  docs/formal/activity-lock-renewal/ActivityLockRenewal.tla
```

## Not Modelled

- Multi-activity concurrency on the same worker or session affinity leases.
- Fetch-reply latency between the provider setting `locked_until` inside `fetch_work_item` and the worker capturing `lease_acquired_at` after `fetch_work_item` returns (subsequent renewals anchor conservatively on `attempt_started_at` before calling `renew_work_item_lock`; if a first retry lands late after expiry, SQLite rejects it as permanent and the worker falls through to fenced abandon and redelivery under at-least-once semantics).
- Sub-millisecond wall-clock skew between worker host and database server.
- Activity admission deferral (`ActivityInvocation::Deferred`).
- Orchestrator turn lock renewal (`src/runtime/dispatchers/orchestration.rs`).
