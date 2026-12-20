# Issue 79 Part 1: Prerequisite Runtime Fixes

**Status:** Design specification (`p1`, stacked on `origin/main` at `5d9d53bb`)
**Issue:** `microsoft/duroxide#79` (Part 1 of durable handles) · **Branch:** `waldemort/issue-79-p1`

---

## (a) Summary

Three runtime bugs block durable handles and hurt ordinary orchestrations today.
First, a message for an unknown instance blocks the SQLite queue, while dropping a cancel immediately loses cancels that beat a child start.
Second, a size-limit failure drops the parent reply and leaves two terminal events in history.
Third, the fallback commit after a failed save omits the parent reply and child cancels.
This change fixes all three paths with no schema migration and one additive runtime option.

---

## (b) Background

The orchestration dispatcher pulls work batches for one instance at a time from a storage provider.
Each turn runs orchestration code, checks runtime size limits, and saves new history and outbound messages in one commit.

| Name | Meaning |
|---|---|
| `orchestrator_queue` | Storage queue holding starts, completions, events, and cancels per instance. |
| `attempt_count` | One-based count of how many times a message was fetched. |
| `missing_instance_cancel_max_attempts` | Additive `RuntimeOptions` retry budget for a missing-instance cancel (default `10`). |
| `fail_orchestration_for_limit` | Helper that fails a turn when a custom status, tag, or KV limit is exceeded. |
| `fallback commit` | Second save attempt that records an infrastructure failure after the turn save fails. |

---

## (c) Repro

### Bug 1: Missing-instance message blocks the SQLite queue

Caller cancels `"ghost-a1"` before starting `"real-a1"`.
The caller observes `"real-a1"` timing out as `NotFound` while two rows sit in `orchestrator_queue`.

| Step | What happens | Queue and caller state |
|---:|---|---|
| 1 | Caller enqueues `CancelInstance` for `"ghost-a1"`. | Queue holds `[ghost-a1: Cancel]`. |
| 2 | SQLite fetches `"ghost-a1"` and finds no history or start. | SQLite rolls back and returns `None`. |
| 3 | Caller starts `"real-a1"` (`Echo`, `"hi"`). | Queue holds `[ghost-a1: Cancel, real-a1: Start]`. |
| 4 | Every next poll picks `"ghost-a1"` first by lowest row id. | SQLite rolls back again. `"real-a1"` never runs (wrong). |

### Bug 2: Size-limit failure drops the parent reply and doubles terminal events

Parent `"p1"` awaits sub-orchestration `"p1::sub::2"`, which writes a 300 KiB custom status and returns `"done"`.
The caller observes `"p1"` timing out with no reply and `"p1::sub::2"` holding two terminal events.

| Step | What happens | Child history and parent state |
|---:|---|---|
| 1 | Child writes 300 KiB custom status and returns `Ok("done")`. | Delta holds `#1 Started`, `#2 CustomStatusUpdated`, `#3 Completed`. |
| 2 | Size check sees 307,200 bytes exceeds 262,144 bytes. | Calls `fail_orchestration_for_limit`. |
| 3 | Helper appends `#4 Failed` and clears `orchestrator_items`. | History holds `#3 Completed` and `#4 Failed` (wrong). |
| 4 | Child commits with no `SubOrchFailed` message. | Parent `"p1"` waits forever (wrong). |

### Bug 3: Fallback commit drops the parent reply and child cancels

Parent `"gp"` awaits `"mid"`, which already started running child `"mid::sub::2"`.
On turn 2 of `"mid"`, the provider rejects `ack_orchestration_item` permanently, while allowing the fallback commit.
The caller observes `"gp"` waiting forever and `"mid::sub::2"` still running.

| Step | What happens | Parent and child state |
|---:|---|---|
| 1 | `"mid"` turn 1 commits and starts `"mid::sub::2"`. | `"mid::sub::2"` is `Running`. `"gp"` awaits `"mid"`. |
| 2 | `"mid"` turn 2 fails primary `ack_orchestration_item`. | Dispatcher enters the fallback commit path. |
| 3 | Fallback writes `OrchestrationFailed` with only collision items. | No `SubOrchFailed` to `"gp"`, no `CancelInstance` to `"mid::sub::2"`. |
| 4 | Fallback commit succeeds and releases lock. | `"gp"` hangs and `"mid::sub::2"` stays `Running` (wrong). |

---

## (d) Why It Happens

1. **Bug 1:** When an instance has no history and no start, SQLite drops `QueueMessage`-only batches.
   For any other batch (`CancelInstance`, `ExternalRaised`, replies), SQLite rolls back the transaction and returns `None`.
   The unclaimed row stays at the lowest queue id and starves every later instance.
   Meanwhile, PostgreSQL returns the batch to the dispatcher, which acks it empty and immediately drops early cancels.
2. **Bug 2:** `fail_orchestration_for_limit` unconditionally appends `OrchestrationFailed` after whatever terminal event user code already emitted.
   It then clears `orchestrator_items` without rebuilding `SubOrchFailed` for the parent or cancels for already-running children.
3. **Bug 3:** The fallback error handler creates a `HistoryManager` from persisted history and passes only `collision_notifications` to the fallback ack.
   It omits `SubOrchFailed` for the parent, omits `CancelInstance` for running children, and omits `#1 OrchestrationStarted` on a first turn.

Exact file and line citations appear in the Source References table below.

---

## (e) The Fix

### Fix 1: Unified missing-instance dispatcher rule

SQLite hands non-`QueueMessage` batches without history or start to the dispatcher, matching PostgreSQL.
When a batch has no history error, empty history, and no start, the dispatcher applies one rule:

- Compute `budget = missing_instance_cancel_max_attempts.min(max_attempts)` so waiting attempts cannot exceed the poison limit.
- If the batch contains `CancelInstance` and `attempt_count < budget`, abandon it with delay `min(1s * 2^(attempt_count - 1), 60s)`.
- At `attempt_count >= budget` (default `10`, about 4 minutes total delay), log a warning, ack empty, and increment `duroxide_missing_instance_cancels_dropped_total`.
- If the batch contains no `CancelInstance`, log a warning and ack empty at once.
- On SQLite, an empty ack for a missing instance does not insert a phantom row into `executions`.

Same repro for Bug 1 (ghost cancel, default budget `10` or test budget `3`):

| Step | What happens | Queue and caller state |
|---:|---|---|
| 1 | Caller enqueues `CancelInstance` for `"ghost-a1"`. | Queue holds `[ghost-a1: Cancel]`. |
| 2 | **SQLite locks and hands `"ghost-a1"` (`attempt 1`) to dispatcher.** | Dispatcher abandons `"ghost-a1"` with 1 s delay. |
| 3 | Caller starts `"real-a1"` (`Echo`, `"hi"`). | `"ghost-a1"` is delayed; `"real-a1"` is ready. |
| 4 | Poll picks `"real-a1"`, runs it, and commits. | `"real-a1"` completes with `"hi"` (right). |
| 5 | After budget attempts, dispatcher drops `"ghost-a1"` with warning and counter. | Queue depth reaches `0` (right). |

Second path for Fix 1 (early cancel before delayed child start):

| Step | What happens | Child and other-instance state |
|---:|---|---|
| 1 | `"child"` start is hidden behind a 1.5 s abandon delay. | `StartOrchestration` has `visible_at = T + 1.5s`. |
| 2 | `CancelInstance` arrives for `"child"` at `T = 0`. | Dispatcher abandons cancel with 1 s delay (`attempt 1`). |
| 3 | `"other"` starts at `T = 0.05s`. | `"other"` runs and completes at once (right). |
| 4 | At `T = 1.0s`, cancel retries (`attempt 2`) and backs off 2 s. | `StartOrchestration` becomes visible at `T = 1.5s`; `"child"` starts. |
| 5 | At `T = 3.0s`, cancel becomes visible and runs against `"child"` history. | `"child"` ends as `Failed (Cancelled)` (right). |

### Fix 2: Size-limit failure reply and single terminal event

`fail_orchestration_for_limit` removes any trailing terminal event in the delta, clears turn messages, and cancels earlier-committed children that still have no result in history or delta.
It writes `SubOrchestrationCancelRequested` breadcrumbs for those children when absent from the delta, appends one `OrchestrationFailed` with contiguous event ids, and sends `SubOrchFailed` to the parent.

Same repro for Bug 2:

| Step | What happens | Child history and parent state |
|---:|---|---|
| 1 | Child writes 300 KiB custom status and returns `Ok("done")`. | Delta holds `#1 Started`, `#2 CustomStatusUpdated`, `#3 Completed`. |
| 2 | Size check sees 307,200 bytes exceeds 262,144 bytes. | Calls `fail_orchestration_for_limit`. |
| 3 | **Helper replaces `#3 Completed` with `#3 Failed`.** | History holds one terminal event `#3 Failed` (right). |
| 4 | **Helper clears turn items and pushes `SubOrchFailed` to `"p1"`.** | `"p1"` receives child failure and completes `"replied:false"` (right). |

### Fix 3: Fallback commit reply, child cancels, and valid first turn

When primary `ack_orchestration_item` fails, the fallback commit builds its delta from committed history (or empty history for a continue-as-new successor).
On a first turn, it preserves `#1 OrchestrationStarted` before `#2 OrchestrationFailed`.
It appends `SubOrchestrationCancelRequested` and enqueues `CancelInstance` for every child running in committed history, plus `SubOrchFailed` for the parent.

Same repro for Bug 3:

| Step | What happens | Parent and child state |
|---:|---|---|
| 1 | `"mid"` turn 1 commits and starts `"mid::sub::2"`. | `"mid::sub::2"` is `Running`. `"gp"` awaits `"mid"`. |
| 2 | `"mid"` turn 2 fails primary `ack_orchestration_item`. | Dispatcher enters fallback commit. |
| 3 | **Fallback scans `"mid"` committed history for running children and parent link.** | Enqueues `CancelInstance("mid::sub::2")` and `SubOrchFailed("gp")`. |
| 4 | Fallback commit succeeds and releases lock. | `"gp"` receives `Infrastructure` failure; `"mid::sub::2"` is cancelled (right). |

---

## (f) What the Fix Does Not Cover

- **Hidden child start.** If a start stays hidden past 10 attempts (about 4 minutes), the cancel drops. The child then runs when it starts.
- **Early external event before visible start.** On SQLite, an event raised before the target start is visible is now dropped with a warning. This can happen while a start waits in unregistered-handler backoff during a rolling deploy.
- **Orphan `QueueMessage` batches:** SQLite and PostgreSQL keep dropping `QueueMessage`-only batches for missing instances inside the provider, preserving `test_orphan_queue_messages_dropped`.
- **Parent force-delete while child start is queued:** Delete behavior stays unchanged; a surviving child's late reply to the deleted parent is dropped with a warning by Fix 1.
- **Handle types, replay poll rule (`H30`), and other repositories:** Deferred to parts `p2`, `p3a`–`p3c`, and later provider/binding PRs.

---

## (g) Rejected Alternatives

| Alternative | Why rejected |
|---|---|
| Drop `CancelInstance` inside SQLite `fetch_orchestration_item` | Loses cancels that arrive before a delayed child start, duplicating the PostgreSQL bug. |
| Add a new provider method or SQL column for missing-instance retries | Violates the no-migration rule; `abandon_orchestration_item` already supports delay and `attempt_count`. |
| Reuse `RuntimeOptions::unregistered_backoff` for cancel delays | Coupling unrelated options would let unregistered-handler tuning alter the 1 s–60 s cancel schedule. |
| Add a field to `MetricsSnapshot` | Breaks existing public struct-literal compatibility tests. Use a dedicated `MetricsProvider` counter accessor instead. |

---

## (h) Compatibility, Risks, and What This Adds

### What this adds

| Kind | Addition |
|---|---|
| `RuntimeOptions` field | `missing_instance_cancel_max_attempts: u32` (default `10`, clamped to `max_attempts`) |
| `MetricsProvider` methods | `record_missing_instance_cancel_dropped(&self)` and `missing_instance_cancels_dropped(&self) -> u64` |
| Metric counter | `duroxide_missing_instance_cancels_dropped_total` |
| `HistoryManager` helper | `pop_trailing_terminal(&mut self)` |
| Stored event value | `SubOrchestrationCancelRequested { reason: "parent_failed" }` on Fix 2 size-limit failure and Fix 3 fallback commit (matches snake_case `"dropped_future"`) |
| Child cancel reason value | `CancelInstance { reason: "parent failed" }` on Fix 2 and Fix 3, ending child as `Cancelled { reason: "parent failed" }` (matches `"parent canceled"`) |
| SQLite provider return value | `SqliteProvider::fetch_orchestration_item` returns `OrchestrationItem` with `orchestration_name: "Unknown"` and `version: "unknown"` for missing-instance batches (previously `Ok(None)`) |
| Provider validation test | `duroxide::provider_validations::test_message_for_missing_instance_blocks_no_other_instance` |
| Stress crate build fix | Add `"sqlite"` feature in `sqlite-stress/Cargo.toml` so `./run-stress-tests.sh` compiles after `0.3.0` removed default `sqlite` |

- **Compatibility:** Zero schema migrations, zero wire-format changes, zero orchestration version changes, and zero existing test edits.
- **Poison interaction:** Attempts accrued while a missing-instance cancel waits count toward the child batch's `attempt_count`.
  Clamping the cancel budget to `max_attempts` prevents a waiting cancel from immediately poisoning the child upon arrival.
  If a delayed child may also hit transient turn errors on arrival, raise `max_attempts` above `missing_instance_cancel_max_attempts`.
- **Mixed batch risk:** A missing-instance batch holding both `CancelInstance` and another message waits with the cancel until start or budget expiry.
  Delayed rows do not block other instances and drop together if the instance never starts.

---

## (i) Rules Relaxed for This Change

None.

---

## Source References

| Claim | Pinned location (`duroxide` `origin/main` `5d9d53bb`) |
|---|---|
| SQLite rolls back non-`QueueMessage` missing-instance batches | `src/providers/sqlite.rs:1076-1120` |
| SQLite `ack_orchestration_item` inserts `executions` row unconditionally | `src/providers/sqlite.rs:1235-1245` |
| SQLite `abandon_orchestration_item` delays locked rows and keeps `attempt_count` | `src/providers/sqlite.rs:2217-2269` |
| Dispatcher empty-batch handling and poison check | `src/runtime/dispatchers/orchestration.rs:556-594, 680-684, 756-759` |
| `validate_limits` and `fail_orchestration_for_limit` | `src/runtime/dispatchers/orchestration.rs:39-248, 761-780` |
| Fallback commit after failed `ack_orchestration_item` | `src/runtime/dispatchers/orchestration.rs:1010-1062` |
| `Runtime::get_outstanding_schedule_ids` | `src/runtime/execution.rs:563-670` |
| `HistoryManager::extract_context` and `append_failed` | `src/runtime/state_helpers.rs:177-186, 266-298` |
| `RuntimeOptions` defaults | `src/runtime/mod.rs:355-380` |
| `MetricsProvider` atomic counter pattern | `src/runtime/observability.rs:149-216, 461-517` |
| Existing orphan `QueueMessage` validation test | `src/provider_validation/queue_semantics.rs:601-700` |
