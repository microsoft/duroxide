# Issue 79 Part 3a: Durable Handles Inside One Execution

**Status:** Design specification (`p3a`, stacked on `waldemort/issue-79-p2` at `61997d17`, PR #93)
**Issue:** `microsoft/duroxide#79` (Part 3a of durable handles) · **Branch:** `waldemort/issue-79-p3a`

---

## (a) Summary

Today, dropping a sub-orchestration future that loses a race cancels the child orchestration.
An orchestration cannot stop waiting on a long child, report progress, and later take that child's result inside the same execution.
This change adds durable handles for sub-orchestrations inside one execution.
Callers can detach a pending child, wait without owning its life cycle, take its result once, cancel or release it, and replay deterministically.

---

## (b) Background

An orchestration schedules child orchestrations through its context and awaits futures that represent those schedules.
The replay engine matches emitted commands against persisted history, routes child replies to the parent, and dispatches starts and cancellations when a turn commits.

| Name | Meaning |
|---|---|
| `DurableHandle` | Plain JSON value (`{"id":"..."}`) naming one owned sub-orchestration. |
| `DurableHandleWait` | Temporary wait future returned by `ctx.wait_on(&h)`. Dropping it cancels nothing. |
| `DurableHandleClaim` | Value yielded by a settled wait. `take` or `take_typed` reads the outcome and releases the handle. |
| Record | Per-handle state folded from history: `Running`, `CancelRequested`, `Settled`, or `Released`. |
| Id seed | Random 63-bit integer in `[2^62, 2^63 - 1]` embedded in the handle id and echoed on child replies. |

---

## (c) Today (Scenario)

Orchestration `"ExportSupervisor"` (instance `"wf-run-42"`, execution `1`) starts child `"Export"` for job `"42"`, which takes eight minutes.
After five minutes, the supervisor wants to update its custom status to `"Export is still running"` and then wait for the same child to finish at eight minutes.
Today, the caller passes the child future by value into `select2` against a five-minute timer.
When the timer wins at five minutes, dropping the losing child future requests cancellation of `"Export"`.
The caller loses the running export instead of taking its result at eight minutes.

| Step | What happens | State after step |
|---:|---|---|
| 1 | At `0 min`, `"wf-run-42"` calls `schedule_sub_orchestration("Export", "42")` and races it against a `5 min` timer. | History has `SubOrchestrationScheduled` (`#2`) and `TimerCreated` (`#3`). Child `"wf-run-42::sub::2"` starts. |
| 2 | At `5 min`, `TimerFired` (`#4`) arrives. `select2` picks the timer arm and drops the losing child future. | Dropping the future marks its token cancelled. |
| 3 | The supervisor sets custom status `"Export is still running"`. | Commit records `SubOrchestrationCancelRequested` (`reason: "dropped_future"`) and enqueues `CancelInstance` for `"wf-run-42::sub::2"`. |
| 4 | The supervisor wants to wait for `"Export"` at `8 min`. | The future was moved and dropped, and the child was cancelled (wrong). |

---

## (d) Why It Happens

In Duroxide today, `DurableFuture` combines two separate concerns: waiting for a result and owning the child's life cycle.
Its `Drop` implementation marks the schedule token cancelled whenever an unfinished future is dropped.
At turn finalization, the replay engine converts every dropped sub-orchestration token into a `SubOrchestrationCancelRequested` event and a `CancelInstance` work item.

In addition, ordinary child replies match by `(parent_execution_id, parent_id)` where `parent_id` is the parent's local `event_id`.
Ordinary child system failures also abort the parent turn instead of returning as values to user code.
No history event exists to separate settlement from consumption, and no context call exists to cancel or release an owned operation explicitly.

---

## (e) The Feature on the Same Scenario

The caller detaches a `DurableHandle` from a pending child future before returning control to the runtime.
Detaching disables the future's drop cancellation, assigns a seeded handle id, and creates a `Running` record in history.
`wait_on` creates temporary waits whose drop changes nothing, and `claim.take()` consumes the settled outcome once.

| Step | What happens | State after step |
|---:|---|---|
| 1 | At `0 min`, `"wf-run-42"` calls `schedule_sub_orchestration("Export", "42").detach_handle()?`. | **Differs:** pending start is marked with handle id `"wf-run-42::sub::h<seed>_1_1"`. Drop rule is disabled. Child starts with `parent_execution_id = seed` and `parent_id = 2^52 + 2^20 + 1`. |
| 2 | At `5 min`, `TimerFired` arrives. `select2(ctx.wait_on(&h), timer)` picks the timer arm and drops `DurableHandleWait`. | **Differs:** dropping `DurableHandleWait` writes no event and sends no cancel. Record stays `Running`. |
| 3 | The supervisor sets custom status `"Export is still running"` and calls `ctx.wait_on(&h).await?`. | Child `"Export"` keeps running uninterrupted. |
| 4 | At `8 min`, child replies `SubOrchCompleted("s3://out/42.csv")` echoing `(seed, 2^52 + 2^20 + 1)`. | Routing decodes the handle id, writes `HandleSettled`, and wakes `wait_on(&h)` with a `DurableHandleClaim`. |
| 5 | The supervisor calls `claim.take()?`. | History records `HandleReleased(reason: "read")`. Supervisor receives `"s3://out/42.csv"` and completes (right). |

### Second path: explicit cancel and release

When the supervisor chooses to stop `"Export"` after a deadline, it calls `ctx.cancel_handle(&h, "time limit")?` instead of dropping a future.

| Step | What happens | State after step |
|---:|---|---|
| 1 | At `5 min`, the timer wins. User code calls `ctx.cancel_handle(&h, "time limit")?`. | Record moves to `CancelRequested`. History records `HandleCancelRequested`. Commit sends `CancelInstance`. |
| 2 | The child terminates as cancelled and echoes `(seed, 2^52 + 2^20 + 1)` in `SubOrchFailed`. | Routing writes `HandleSettled(Failed(Cancelled))`. |
| 3 | User code awaits `ctx.wait_on(&h)` and calls `claim.take()`. | `take()` returns `Err(DurableHandleError::Failed(details))` and writes `HandleReleased(reason: "read")`. |

If user code calls `ctx.release_handle(&h)?` while `Running`, the commit sends `CancelInstance` only when the start was sent.
It records `HandleReleased(reason: "explicit")`, fails any pending waits with `Unknown`, and drops any late reply.

### Record state machine and wire contract

<svg viewBox="0 0 860 220" role="img" aria-label="Handle record states inside one execution" xmlns="http://www.w3.org/2000/svg">
  <rect width="860" height="220" rx="10" fill="#0d1117"/>
  <rect x="25" y="60" width="140" height="58" rx="8" fill="#161b22" stroke="#79c0ff" stroke-width="1.5"/>
  <text x="95" y="86" text-anchor="middle" fill="#79c0ff" font-family="sans-serif" font-size="13" font-weight="700">Running</text>
  <text x="95" y="104" text-anchor="middle" fill="#9aa4af" font-family="sans-serif" font-size="11">wait pending</text>
  <rect x="235" y="60" width="160" height="58" rx="8" fill="#161b22" stroke="#ffa657" stroke-width="1.5"/>
  <text x="315" y="86" text-anchor="middle" fill="#ffa657" font-family="sans-serif" font-size="13" font-weight="700">CancelRequested</text>
  <text x="315" y="104" text-anchor="middle" fill="#9aa4af" font-family="sans-serif" font-size="11">wait pending</text>
  <rect x="465" y="60" width="140" height="58" rx="8" fill="#161b22" stroke="#56d364" stroke-width="1.5"/>
  <text x="535" y="86" text-anchor="middle" fill="#56d364" font-family="sans-serif" font-size="13" font-weight="700">Settled</text>
  <text x="535" y="104" text-anchor="middle" fill="#9aa4af" font-family="sans-serif" font-size="11">wait yields claim</text>
  <rect x="675" y="60" width="155" height="58" rx="8" fill="#161b22" stroke="#30363d" stroke-width="1.5"/>
  <text x="752" y="86" text-anchor="middle" fill="#e6edf3" font-family="sans-serif" font-size="13" font-weight="700">Released</text>
  <text x="752" y="104" text-anchor="middle" fill="#9aa4af" font-family="sans-serif" font-size="11">wait returns Unknown</text>
  <path d="M165 89 H227" stroke="#ffa657" stroke-width="1.5"/>
  <polygon points="235,89 225,84 225,94" fill="#ffa657"/>
  <text x="200" y="80" text-anchor="middle" fill="#e6edf3" font-family="ui-monospace,monospace" font-size="10">cancel</text>
  <path d="M395 89 H457" stroke="#56d364" stroke-width="1.5"/>
  <polygon points="465,89 455,84 455,94" fill="#56d364"/>
  <text x="430" y="80" text-anchor="middle" fill="#e6edf3" font-family="ui-monospace,monospace" font-size="10">reply</text>
  <path d="M605 89 H667" stroke="#e6edf3" stroke-width="1.5"/>
  <polygon points="675,89 665,84 665,94" fill="#e6edf3"/>
  <text x="640" y="80" text-anchor="middle" fill="#e6edf3" font-family="ui-monospace,monospace" font-size="10">take</text>
  <path d="M120 60 C 120 18, 535 18, 535 52" fill="none" stroke="#56d364" stroke-width="1.5"/>
  <polygon points="535,60 530,50 540,50" fill="#56d364"/>
  <text x="328" y="30" text-anchor="middle" fill="#e6edf3" font-family="ui-monospace,monospace" font-size="10">child reply (HandleSettled)</text>
  <path d="M95 118 V168 H752 V128" fill="none" stroke="#9aa4af" stroke-width="1.5"/>
  <path d="M315 118 V168" stroke="#9aa4af" stroke-width="1.5"/>
  <path d="M535 118 V168" stroke="#9aa4af" stroke-width="1.5"/>
  <polygon points="752,118 747,128 757,128" fill="#9aa4af"/>
  <text x="424" y="188" text-anchor="middle" fill="#e6edf3" font-family="ui-monospace,monospace" font-size="10">release_handle (from any live state; cancels child only if Running)</text>
</svg>

Two views keep reply routing and deterministic replay isolated:

| View | Built from | Used by |
|---|---|---|
| Routing view | Full execution history plus replies admitted so far in the current batch | Reply routing (`prep_completions`), single-settle dedup, and unmatched-reply classification |
| Code view | Applied history events as replay advances, plus immediate mutations from user handle calls | `wait_on`, `claim.take`, `claim.take_typed`, `cancel_handle`, and `release_handle` |

---

## (f) What This Part Does Not Cover

Part `p3a` delivers tasks 1 to 7 of the build plan only.
No temporary fallback or release is added for later parts.

| Out of scope | Planned part | Example |
|---|---|---|
| Rollover carry and carry caps (`H18` to `H21`) | `p3b` | Carrying live records in `ContinueAsNew` and `OrchestrationStarted` across executions. |
| Owner-end cleanup (`H22` to `H24`) | `p3b` | Cancelling running owned children when the parent ends. |
| Reserved explicit child id check (`H33`), mixed-fleet tests (`H32`), and carry metrics (`H35` to `H37`) | `p3b` | Refusing explicit child ids of handle form; emitting rollover histograms. |
| Owned activities, conditional SQLite cancel, and `wait_on_any` (`H38` to `H46`) | `p3c` | Detaching `schedule_activity` futures (refused as `KindNotSupported` in `p3a`) and waiting on a handle slice. |
| PostgreSQL providers and Node.js or Python bindings | Steps 4 and 5 | `duroxide-pg`, `duroxide-node`, and `duroxide-python` APIs. |

---

## (g) Rejected Alternatives

These follow the settled built-in options of the Issue 79 specification.

| Decision | Chosen option | Rejected alternative | Reason |
|---|---|---|---|
| `RD-1` | `detach_handle()` on the pending scheduled future | Separate `spawn_*` context methods | Avoids multiplying schedule methods across plain, typed, and versioned variants. |
| `RD-2` | Explicit `claim.take()` releases the record | Auto-release on wait completion | Dropping a `join` holding a resolved wait would lose the child's result (`H13`). |
| `RD-3` | Waits write no history event | Record every wait in history | Keeps repeated wait loops free of unbounded history growth (`H5`). |
| `RD-5` | Random id seed in handle id | Sequential handle id without seed | Separates owner lifetimes after delete and recreate without changing delete (`H2`). |
| `RD-7` | Child replies echo `(seed, 2^52 + exec*2^20 + pos)` in existing fields | New sender field on `SubOrchCompleted`/`SubOrchFailed` | Older child workers already echo both fields without wire changes (`H25`). |
| `OD-1` | Dedicated `HandleSettled` event naming the handle | Reuse `SubOrchestrationCompleted`/`Failed` with reserved ids | Keeps the engine kind-agnostic and avoids reserved-range special cases (`H25`). |

---

## (h) Compatibility and Risks

- **Ordinary operations (`H34`):** Orchestrations that never call `detach_handle` run today's code paths and write byte-identical JSON events and work items with no new fields.
- **Version gate (`H31`):** Executions whose `OrchestrationStarted.duroxide_version` is below `0.4.0` return `Err(DurableHandleError::Unsupported)` from all handle calls and write no handle events.
- **Source break in `0.4.0`:** Adding `handle: Option<String>` to `EventKind::SubOrchestrationScheduled` and three new `EventKind` variants breaks code that builds that variant directly or matches `EventKind` exhaustively. Serialized JSON omits `handle` when `None`, and pre-`0.4.0` JSON decodes cleanly. This break is documented in `docs/migration-guide.md`.
- **Unchanged enums:** `pub enum Action`, `pub enum ScheduleKind`, and `pub enum WorkItem` keep their existing variants and fields.
- **Known gaps until `p3b`:** Records are not carried across `continue_as_new`, and owner termination does not cancel running owned children yet. No release is cut before `p3c`.

---

## (i) Rules Relaxed for This Change

| Relaxed rule | Why needed | Exact edits made | Approval |
|---|---|---|---|
| `existing-test-edit` | Adding `handle: Option<String>` to `EventKind::SubOrchestrationScheduled` causes a compile error at existing struct-literal constructors of that variant. | Added `handle: None` only (zero assertion or behavior changes) at 6 sites across 5 files, plus `mod handles;` in `tests/replay_engine/mod.rs`. Files: `src/provider_validation/race_replay.rs` (1), `src/runtime/execution.rs` tests (1), `tests/poison_disposition_tests.rs` (1), `tests/replay_engine/helpers.rs` (1), and `tests/scenarios/suborch_id_collision.rs` (2). | Standing approval by `@affandar`, 2026-12-18 18:36 PST ("standing approval given") for parts `p3a`, `p3b`, and `p3c` of `#79`. |
| `documented-limit` | `EventKind::SubOrchestrationScheduled` gains `handle: Option<String>` and `EventKind` gains `HandleSettled`, `HandleCancelRequested`, and `HandleReleased` (`0.4.0` minor break). | Listed each changed and new variant under **What This Adds** and added a `0.4.0` note to `docs/migration-guide.md`. Serialized JSON stays byte-identical when `handle` is `None`. No other surface changed. | Standing approval by `@affandar`, 2026-12-18 18:36 PST ("standing approval given") for parts `p3a`, `p3b`, and `p3c` of `#79`. |

Exact diff across existing test and validation files (additions only; zero lines removed or altered):

```diff
--- a/src/provider_validation/race_replay.rs
+++ b/src/provider_validation/race_replay.rs
@@ -496,6 +496,7 @@ pub async fn test_continue_as_new_duplicate_start
                             name: "Transition".into(),
                             instance: "can-child".into(),
                             input: "duplicate".into(),
+                            handle: None,
                         },
--- a/src/runtime/execution.rs
+++ b/src/runtime/execution.rs
@@ -1066,6 +1066,7 @@ mod tests
             EventKind::SubOrchestrationScheduled {
                 name: "child".to_string(),
                 instance: child.to_string(),
                 input: "{}".to_string(),
+                handle: None,
             },
--- a/tests/poison_disposition_tests.rs
+++ b/tests/poison_disposition_tests.rs
@@ -362,6 +362,7 @@ async fn check_propagated_poison
                 name: "Task".to_string(),
                 instance: "poison-child".to_string(),
                 input: "{}".to_string(),
+                handle: None,
             },
--- a/tests/replay_engine/helpers.rs
+++ b/tests/replay_engine/helpers.rs
@@ -156,6 +156,7 @@ pub fn sub_orch_scheduled
             name: name.to_string(),
             instance: instance.to_string(),
             input: input.to_string(),
+            handle: None,
         },
--- a/tests/replay_engine/mod.rs
+++ b/tests/replay_engine/mod.rs
@@ -17,6 +17,7 @@ mod event_allocation;
 mod failure_handling;
 mod fresh_execution;
+mod handles;
 mod history_corruption;
--- a/tests/scenarios/suborch_id_collision.rs
+++ b/tests/scenarios/suborch_id_collision.rs
@@ -187,6 +187,7 @@ async fn in_flight_instance_keeps_pre_upgrade_child_id_on_replay
                     name: "Child".to_string(),
                     instance: recorded_child_suffix.to_string(),
                     input: "x".to_string(),
+                    handle: None,
                 },
@@ -784,6 +785,7 @@ async fn legacy_provider_bypass_terminal_collision_routes_via_fallback_on_fresh_
                     name: "Child".to_string(),
                     instance: child_id.to_string(),
                     input: "x".to_string(),
+                    handle: None,
                 },
```

---

## What This Adds

| Surface | Item | Notes |
|---|---|---|
| Public types (`src/lib.rs`) | `DurableHandle`, `DurableHandleWait`, `DurableHandleClaim`, `DurableHandleError`, `NotDetachable`, `HandleOutcome`, `HandleReleaseReason` | `DurableHandleError` and `NotDetachable` are `#[non_exhaustive]`. |
| Public methods (`src/lib.rs`) | `DurableFuture::detach_handle`, `DurableHandle::id`, `DurableHandleClaim::{handle, take, take_typed}`, `OrchestrationContext::{wait_on, cancel_handle, release_handle}` | Purely additive on `DurableFuture` and `OrchestrationContext`. |
| Public method (`src/runtime/replay_engine.rs`) | `ReplayEngine::unmatched_handle_replies(&self) -> u64` | Returns unmatched handle replies dropped during `prep_completions` (`H26`). Post-ack Prometheus metrics ship in `p3b`. |
| Changed `EventKind` variant | `EventKind::SubOrchestrationScheduled { ..., handle: Option<String> }` | Uses `#[serde(default, skip_serializing_if = "Option::is_none")]`. |
| New `EventKind` variants | `HandleSettled { handle, outcome }`, `HandleCancelRequested { handle, reason }`, `HandleReleased { handle, reason }` | Stored in SQLite `history` table with matching `event_type` strings. |
| Internal module | `src/runtime/handles.rs` (`HandleKind`, `HandleKindSpec`, `HandleTable`, wire encoding, record fold) | Internal `pub(crate)` module with no public runtime exports. |
| Formal model & map | `HandleReplay.tla` (`EarlyReconcile` + 5 early-return cases), `// TLA+:` annotations, and extended `docs/formal/durable-handles/SOURCE-MAP.md` | Covers `DurableHandles.tla` and `HandleReplay.tla` actions in `p3a`. |
| Documentation | `docs/migration-guide.md` (`0.4.0` durable-handles `EventKind` note) | Explains source break and wire compatibility. |

---

## Source References

| Claim | Pinned location (`waldemort/issue-79-p2` at `61997d17`) |
|---|---|
| `DurableFuture`, `ScheduleKind`, `map`, `with_tag`, and `Drop` | `src/lib.rs:475-700` |
| `EventKind::SubOrchestrationScheduled` and `EventKind` serde tags | `src/lib.rs:1138-1325` |
| `schedule_sub_orchestration*` methods and `_typed_codec::Json` | `src/lib.rs:820-850, 3959-4155` |
| `ReplayEngine::prep_completions`, version pin (`0.4.0`), `apply_history_event`, `run_quiescence_loop`, `convert_emitted_actions` | `src/runtime/replay_engine.rs:22-35, 138-450, 591-1255, 1839-2060` |
| `Runtime::run_single_execution_scoped` and `get_outstanding_schedule_ids` | `src/runtime/execution.rs:150-470, 563-745` |
| SQLite `history` `event_type` mapping | `src/providers/sqlite.rs:670-710` |
| Existing `SubOrchestrationScheduled` literal sites in tests | `src/provider_validation/race_replay.rs:495`, `src/runtime/execution.rs:1065`, `tests/poison_disposition_tests.rs:361`, `tests/replay_engine/helpers.rs:155`, `tests/scenarios/suborch_id_collision.rs:186,783` |
| Formal models and source map | `docs/formal/durable-handles/DurableHandles.tla`, `docs/formal/durable-handles/HandleReplay.tla`, `docs/formal/durable-handles/SOURCE-MAP.md` |
