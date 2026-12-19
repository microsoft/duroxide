# Issue 79 Part 3a: Implementation Specification

**Status:** Implementation specification (`p3a`, stacked on `waldemort/issue-79-p2` at `61997d17`)
**Issue:** `microsoft/duroxide#79` · **Branch:** `waldemort/issue-79-p3a`

---

## 1. Overview

This plan breaks Part `p3a` into seven ordered steps matching tasks 1 to 7 of `05-plan.md` section 5.
Each step starts with its failing test and keeps ordinary operations on their existing code paths (`H34`).
`pub enum Action`, `pub enum ScheduleKind`, and `pub enum WorkItem` remain unchanged.

---

## 2. File Ownership

| File | Role in `p3a` |
|---|---|
| `src/runtime/handles.rs` (new) | Handle kind interface (`HandleKind`, `HandleKindSpec`, `SubOrchestrationKind`), handle id formatting and parsing, wire encoding and decoding, seed generation, and record fold (`HandleTable`). |
| `src/runtime/mod.rs` | Declare `pub(crate) mod handles;`. |
| `src/lib.rs` | Public handle types (`DurableHandle`, `DurableHandleWait`, `DurableHandleClaim`, `DurableHandleError`, `NotDetachable`, `HandleOutcome`, `HandleReleaseReason`); `EventKind` additions; private `EmittedCommand`; `DurableFuture` flags; `detach_handle`, `wait_on`, `cancel_handle`, `release_handle`; internal `map_internal`. |
| `src/providers/sqlite.rs` | Map `HandleSettled`, `HandleCancelRequested`, and `HandleReleased` to `event_type` strings in `append_history`. |
| `src/runtime/replay_engine.rs` | `DURABLE_HANDLES_SINCE` (`0.4.0`) version gate; seed recovery from history; handle reply routing; code-view updates and command matching; early-return check; `EmittedCommand` conversion and quiescence counting; `// TLA+:` annotations. |
| `src/runtime/execution.rs` | Wire-encoded `StartOrchestration` for owned children in `Continue` and `ContinueAsNew` (`H3`); suppress starts and same-turn cancels on terminal endings (`H4`, `H16`); dispatch `CancelInstance`; exclude marked starts from `get_outstanding_schedule_ids`. |
| `docs/migration-guide.md` | Document `0.4.0` `EventKind` source break and wire compatibility. |
| `docs/formal/durable-handles/SOURCE-MAP.md` | Extend mapping table with `DurableHandles.tla` and `HandleReplay.tla` actions covered in `p3a`. |
| Existing test files (relaxed `existing-test-edit`) | Add `handle: None` to 6 existing `EventKind::SubOrchestrationScheduled` literals across 5 files. |
| New test files | `tests/handle_serde_tests.rs`, `tests/handle_tests.rs`, `tests/replay_engine/handles.rs` (wired in `tests/replay_engine/mod.rs`). |

---

## 3. Ordered Implementation Steps

| Step | Tasks and files | Key rules |
|---:|---|---|
| 1 | Add public handle types, `EventKind` field and variants, SQLite `event_type` arms, 6 `handle: None` literal completions, and `src/runtime/handles.rs` kind interface. | `H34`, kind interface |
| 2 | Add `DURABLE_HANDLES_SINCE` (`0.4.0`) version gate, seed draw and history seed recovery, handle id formatting and parsing, and wire encoding. | `H2`, `H31` |
| 3 | Add `DurableFuture` flags (`explicit_instance_id`, `user_mapped`), `map_internal`, `EmittedCommand`, `detach_handle`, code-view `wait_on`, and `execution.rs` owned start dispatch. | `H1`, `H3` to `H6`, `H8` |
| 4 | Route child replies with `parent_id >= 2^52` before execution and kind checks, fold routing view, emit `HandleSettled` without aborting on system failure, and count unmatched replies. | `H7`, `H11`, `H25` to `H27` |
| 5 | Implement `DurableHandleClaim::{handle, take, take_typed}` reading and mutating the code view. Preserve settled state on `Decode` errors. | `H9` to `H13` |
| 6 | Implement `cancel_handle` and `release_handle`, track converted command counts for `run_quiescence_loop`, and dispatch `CancelInstance` only when starts were sent. | `H4`, `H8`, `H14` to `H17` |
| 7 | Match handle commands in `apply_history_event`, enforce early-return handle-command checks, add `// TLA+:` annotations, and update `SOURCE-MAP.md` and `docs/migration-guide.md`. | `H28`, `H29`, Gate F4 |

### Step 1 details: types and wire shapes

1. Add `HandleOutcome`, `HandleReleaseReason`, `DurableHandle`, `DurableHandleError`, `NotDetachable`, `DurableHandleWait`, and `DurableHandleClaim` to `src/lib.rs`.
2. Add optional `handle: Option<String>` with `#[serde(default, skip_serializing_if = "Option::is_none")]` to `EventKind::SubOrchestrationScheduled`.
3. Add `HandleSettled`, `HandleCancelRequested`, and `HandleReleased` to `EventKind` and `src/providers/sqlite.rs`.
4. Add `handle: None` to the 6 existing `SubOrchestrationScheduled` literals.
5. Create `src/runtime/handles.rs` with `HandleKind`, `HandleKindSpec`, `SubOrchestrationKind`, `HandleRecordState`, `HandleRecord`, and `HandleTable`.

### Step 2 details: version gate and identity

1. Define `DURABLE_HANDLES_SINCE = semver::Version::new(0, 4, 0)` in `src/runtime/replay_engine.rs`.
2. Compute `handles_enabled` from `working_history[0].duroxide_version` and pass it to `ctx.set_handles_enabled`.
3. Draw 62 uniform random bits in `[2^62, 2^63 - 1]` from the low 64 bits of `Uuid::new_v4().as_u128()` with variant bits masked.
4. Format handle ids as `{owner}::{tag}::h{seed:016x}_{execution}_{position}` and compute wire ids at detach time.
5. Recover the first handle seed from `working_history` before poll 1 so replays reuse the committed seed.

### Step 3 details: `detach_handle`, views, and `wait_on`

1. Track `explicit_instance_id` and `user_mapped` privately on `DurableFuture<T>`.
2. Use private `map_internal` inside `schedule_sub_orchestration_typed` and `schedule_sub_orchestration_with_id_typed` so built-in codecs stay detachable.
3. Keep `pub enum Action` untouched by using `pub(crate) enum EmittedCommand` in `CtxInner` and `ReplayEngine`.
4. Enforce the 7-row check order in `detach_handle`: `Unsupported`, `KindNotSupported`, `ExplicitInstanceId`, `Mapped`, `AlreadyStarted`, `LimitReached`, then success.
5. On error while pending, remove the pending action and disarm `Drop`. On error after drain, leave `Drop` armed.
6. On success, rewrite the pending action in place, insert `Running` in the code view, and disarm `Drop`.
7. Implement `wait_on` polling the code view with no `Drop` side effect.
8. Emit wire-encoded `StartOrchestration` for owned starts in `Continue` and `ContinueAsNew`, skip them on terminal turns, and skip marked schedules in `get_outstanding_schedule_ids`.

### Step 4 details: reply routing and single settle

1. Fold `baseline_history` and `history_delta` into a `HandleTable` routing view at the start of `prep_completions`.
2. Intercept `SubOrchCompleted` and `SubOrchFailed` with `parent_id >= 2^52` before execution-id, duplicate, and schedule-kind checks.
3. Decode `(seed, execution, position)` and look up the reconstructed handle id for `HandleKind::SubOrchestration`.
4. For `Running` or `CancelRequested`, emit `HandleSettled` without setting `abort_error` and mark the routing view `Settled`.
5. Drop duplicates for `Settled` at `debug`. Drop unmatched replies (at `debug` if released in this execution, else `warn`) and increment `ReplayEngine::unmatched_handle_replies`. Post-ack Prometheus counters ship in `p3b`.
6. Drop ordinary replies (`parent_id < 2^52`) that target a marked `SubOrchestrationScheduled` event at `warn`.
7. Apply `HandleSettled` to the code view in `apply_history_event` and set `*must_poll = true`.

### Step 5 details: claim and take

1. `claim.take()` consumes a `Settled` record in the code view, emits `EmittedCommand::ReleaseHandle(Read)`, and returns `Ok(result)` or `Err(Failed(details))`.
2. `claim.take_typed::<T>()` decodes via `_typed_codec::Json::decode`. On decode failure, it leaves the record `Settled`, emits nothing, and returns `Err(Decode(msg))`.
3. Any call on a non-live or already-released record emits nothing and returns `Err(Unknown)`.

### Step 6 details: cancel and release

1. `cancel_handle` transitions `Running` to `CancelRequested` and emits `EmittedCommand::CancelHandle`. On `CancelRequested` or `Settled`, it returns `Ok(())` with no event. On missing or `Released`, it returns `Err(Unknown)`.
2. `release_handle` transitions any live state to `Released` and emits `EmittedCommand::ReleaseHandle(Explicit)` with `send_cancel = true` only when the prior code-view state was `Running`.
3. Count all converted commands in `ReplayEngine::convert_emitted_actions` so `run_quiescence_loop` re-polls after handle commands (`H8`).
4. In `execution.rs`, emit `CancelInstance` after starts on `Continue` and `ContinueAsNew` using stored wire ids. On terminal endings, suppress cancels for handles detached in that turn or already settled (`EndCancel`).

### Step 7 details: replay checks, formal map, and migration note

1. Match `SubOrchestrationScheduled { handle: Some(_), .. }`, `HandleCancelRequested`, and `HandleReleased` in `apply_history_event` and set `matched_command = true`.
2. Skip `open_schedules` insertion for marked `SubOrchestrationScheduled` events.
3. Ignore `reason` text when matching `HandleCancelRequested`; compare `handle` and `reason` when matching `HandleReleased`.
4. When `handles_enabled` is true and user code returns `Poll::Ready` before `replay_boundary` with a persisted handle command remaining, run `reconcile_early_return`. Ordinary and pre-`0.4.0` executions skip this check (`H34`).
5. Update `HandleReplay.tla` (`EarlyReconcile` and 5 early-return cases), add `// TLA+:` comments on covered guards, and update `SOURCE-MAP.md` and `docs/migration-guide.md`.
