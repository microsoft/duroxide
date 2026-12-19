# Issue 79 Part 3c: Owned Activities and `wait_on_any`

**Status:** Design specification (`p3c`, stacked on `waldemort/issue-79-p3b` at `9846df80`, PR #95)  
**Issue:** `microsoft/duroxide#79` · **Branch:** `waldemort/issue-79-p3c` · **Owner:** `@affandar`

---

## (a) Summary

Part `p3b` gave sub-orchestrations durable handles across rollovers, but activities still cancel on rollover and callers cannot wait on a list of handles.
Part `p3c` lets orchestrations detach pending activities, keep them running across rollovers and history pruning, and wait on mixed lists with `wait_on_any`.
It adds an atomic cancel-versus-completion transaction in SQLite, additive provider capability gating, and 27 bounded formal checks.

---

## (b) Background

A Duroxide orchestration schedules activities onto a worker queue and sub-orchestrations onto the orchestrator queue.
Each execution has its own event history, and `continue_as_new` starts the next execution with a fresh history.

| Term | Meaning |
|---|---|
| Owned activity | An activity detached via `detach_handle()` with handle id `{owner}::act::h{seed}_{execution}_{position}`. |
| Work row | One row in `worker_queue` keyed by `(instance, execution_id, activity_id)` holding `WorkItem::ActivityExecute`. |
| Carried record (`CarriedHandle`) | An unreleased handle record moved across `continue_as_new`, carrying `schedule_id` for owned activities. |
| List wait (`wait_on_any`) | A temporary future over an ordered handle snapshot that yields the lowest ready index and claim. |
| Provider capability | An additive `Provider` trait check reporting whether the store implements atomic owned-activity cancellation. |

---

## (c) Repro (Today on `waldemort/issue-79-p3b`)

### Scenario 1: Report activity and export child across rollover

An orchestration wants to run a `Report` activity and an `Export` child together, take whichever finishes first, continue as new, and take the second later.

| Step | What happens today on `p3b` | Durable state after step |
|---:|---|---|
| 1 | `E1` calls `schedule_activity("Report", "42").detach_handle()`. | Refused with `NotDetachable(KindNotSupported)`. No activity starts (wrong). |
| 2 | Suppose `E1` schedules `Report` as an ordinary activity and detaches `Export`. | `E1` cannot call `wait_on_any` because no list wait exists (wrong). |
| 3 | `Export` finishes first. `E1` takes `Export` and calls `continue_as_new` while `Report` still runs. | `compute_inflight_activities` deletes `Report`'s work row and cancels it at rollover (wrong). |
| 4 | `E2` starts after `E1` is pruned. | `Report` was cancelled instead of carried. `E2` cannot collect its result without scheduling `Report` again (wrong). |

The caller cannot keep an activity alive across rollover or wait on a mixed handle list.

### Scenario 2: Cancel-versus-completion race on an activity

Suppose `E1` detaches `Report` (event 7). The worker finishes `Report` at the same instant the owner calls `cancel_handle`.

| Step | What happens without an atomic delete-and-enqueue transaction | Outcome observed by caller |
|---:|---|---|
| 1 | Worker commits `ActivityCompleted("ok")` and deletes row `(owner, 1, 7)` from `worker_queue`. | `orchestrator_queue` holds `"ok"`. |
| 2 | Owner's `cancel_handle` runs before reading the queue and blindly enqueues `ActivityFailed(Cancelled)`. | Queue holds both `"ok"` and `Cancelled`. A blind enqueue can overwrite or manufacture a fake cancel (wrong). |

---

## (d) Why It Happens

First, `detach_handle()` accepts only `SubOrchestrationKind` and refuses `ScheduleKind::Activity` as `KindNotSupported`.
Typed activity helpers also call `.map(...)` instead of `.map_internal(..., false)`, marking built-in codecs as user transforms.
Second, `WorkItem::ActivityExecute` has no `owned` metadata, so workers must read origin history to build `ActivityContext` and cannot tag replies with a handle id.
Third, `compute_inflight_activities` and `get_outstanding_schedule_ids` sweep every `ActivityScheduled` event on rollover and termination, cancelling owned work.
Fourth, `ack_orchestration_item` deletes `worker_queue` rows without verifying a handle id or conditionally enqueuing a cancellation reply.
Fifth, `OrchestrationContext` has `wait_on` for one handle but no `wait_on_any` for an ordered slice.

Evidence locations appear in the Source References table at the bottom.

---

## (e) The Fix on the Same Scenarios

### Rule for owned activities and `wait_on_any`

Detaching a pending activity marks `ActivityScheduled` with the handle id and embeds `OwnedActivityMetadata` in `WorkItem::ActivityExecute`.
Rollover skips marked activities in ordinary cancellation scans and carries each live record with its original `schedule_id`.
`wait_on_any(&handles)` snapshots the ordered ids, validates every member at each poll, and returns the lowest settled index and claim without writing history.

| Step | What happens with `p3c` | Durable state after step |
|---:|---|---|
| 1 | **Differs:** `E1` detaches `Report` (`h_act`, event 2) and `Export` (`h_sub`, event 3). | `E1` records marked schedules; worker queue gets `ActivityExecute { owned: Some(...) }`; orchestrator queue gets `StartOrchestration`. |
| 2 | **Differs:** `E1` awaits `ctx.wait_on_any(&[h_act, h_sub])`. `Export` settles first. | `wait_on_any` returns `Ok((1, claim))`. `claim.take()` returns `Export`'s result and writes `HandleReleased { reason: read }`. |
| 3 | **Differs:** `E1` calls `continue_as_new(h_act)`. | Ordinary sweeps skip `h_act`. `ContinueAsNew` carries `CarriedHandle { id: h_act, kind: Activity, schedule_id: Some(2), state: Running }`. Neither operation restarts. |
| 4 | **Differs:** Store prunes `E1`. A worker redelivers `Report` using `owned` metadata and replies with `handle: Some(h_act)`. | `E2` matches `h_act` first, writes `HandleSettled`, returns `claim`, and `claim.take()` returns `Report`'s result (right). |

Delivery remains at least once (`H41`).
A worker crash or lease expiry redelivers the same work row with the original key and handle, never a second schedule.

### Second path: Cancel-versus-completion race

Completion (`ack_work_item`) and explicit cancellation (`ack_orchestration_item_with_owned_cancels`) compete inside SQLite write transactions for the one row `(instance, orig_exec, orig_schedule_id)` matching `owned.handle`.
Only the transaction that deletes the row enqueues a marked reply; the loser enqueues nothing.

| Order for `Report` (event 2) | Winning transaction | What the caller takes |
|---|---|---|
| Worker commits `"ok"` first; owner cancels before reading `"ok"`. | `ack_work_item` deletes the row and enqueues `ActivityCompleted { handle: Some(h_act), result: "ok" }`. Cancel finds 0 rows and enqueues nothing. | `Ok("ok")` (queued success is never replaced). |
| Owner cancel deletes first; worker tries to commit `"ok"`. | `ack_orchestration_item_with_owned_cancels` deletes the row and enqueues `ActivityFailed { handle: Some(h_act), details: Cancelled }`. Worker `ack_work_item` finds 0 rows and fails. | `Err(DurableHandleError::Failed(details))` with `AppErrorKind::Cancelled`. |

---

## (f) What This Part Does Not Cover

| Out of scope | Planned part | Example |
|---|---|---|
| PostgreSQL provider procedures and PG validations | Step 4 (`duroxide-pg`, `duroxide-pg-opt`) | `duroxide-pg` builds unchanged and defaults `supports_owned_activities()` to `false` until Step 4 ships its migration. |
| Node.js and Python binding APIs | Step 5 (`duroxide-node`, `duroxide-python`) | Exposing `detachHandle` on activities and `waitOnAny` in JS and Python generators. |
| Exactly-once external side effects | Application idempotency (`H41`) | A worker that loses its lease after an external call may run twice; callers use idempotency keys. |
| Mixed-fleet older activity workers | Operator rollout (`03-runtime-design.md` §10.1) | An execution version filter does not restrict activity workers; operators must upgrade all eligible workers before the first activity detach. |
| Release tagging or `CHANGELOG.md` edits | Release PR after `p3c` merges | Changelog text goes in `implementation-report.md`. |

---

## (g) Rejected Alternatives

| Alternative | Why rejected |
|---|---|
| Change `Provider::ack_orchestration_item` signature or add fields to `ScheduledActivityIdentifier` | Breaks external `Provider` implementations (`duroxide-pg`) before Step 4. Additive default methods (`supports_owned_activities` and `ack_orchestration_item_with_owned_cancels`) let other providers compile unchanged. |
| Pack activity handle coordinates into `ActivityExecute.execution_id` and `id` like children | Workers expose `execution_id` and `activity_id` on public `ActivityContext` and must never see a 62-bit seed there. Keeping the original key plus `owned` metadata preserves public context and exact cancellation keys. |
| Add a SQLite schema column for handle ids on `worker_queue` | Forbidden by scope (no table or column changes). Reading and matching `WorkItem::ActivityExecute.owned.handle` inside the write transaction keeps the schema untouched. |
| Return early in `wait_on_any` on the first ready member | Violates `H44`: an invalid member after a ready member must fail the entire wait with `Unknown` without consuming any claim. |

---

## (h) Compatibility and Risks

| Area | Rule and behavior |
|---|---|
| Ordinary operations (`H34`) | Capable providers (`SqliteProvider` or upgraded PG) omit all new fields when `None`, keeping JSON byte-identical. |
| `H34` exception (`H42`) | Incapable `0.4.0+` providers write `owned_activities_unsupported: Some(true)` on `OrchestrationStarted` so replay ignores mid-execution provider upgrades. Older workers ignore it. |
| Additive provider contract (`H42`) | `Provider::supports_owned_activities()` defaults to `false`. `ack_orchestration_item_with_owned_cancels` delegates to `ack_orchestration_item` when empty. `SqliteProvider` overrides both. |
| Lost capability refusal (`H42`) | If a capable execution's live provider later loses support, the dispatcher refuses and abandons any turn starting, replying to, or cancelling owned activities. |
| Source break in `0.4.0` | Struct literals for changed `EventKind`, `WorkItem`, and `CarriedHandle` variants gain optional fields. `HandleKind` and `DurableHandleError` remain `#[non_exhaustive]`. |
| SQLite schema | Zero table or column changes. |
| Mixed-fleet rollout | Version pins do not gate activity workers. Upgrade storage and all eligible workers before the first activity detach; drain owned work before rollback. |

---

## (i) Rules Relaxed for This Change

| Relaxed rule | Why needed | Exact edits made | Approval |
|---|---|---|---|
| `existing-test-edit` (struct literals) | Adding optional `handle`, `owned`, `schedule_id`, and `owned_activities_unsupported` fields to `EventKind::ActivityScheduled`, `EventKind::OrchestrationStarted`, `WorkItem::ActivityExecute`, `WorkItem::ActivityCompleted`, `WorkItem::ActivityFailed`, and `CarriedHandle` causes compile errors at existing struct literals. | Added `<field>: None` only (zero assertion or behavior changes) across 55 existing files (315 sites total, including `#[cfg(test)]` blocks in 6 `src/` files; complete file table below). Appended 2 new validation registrations in `tests/sqlite_provider_validations.rs`. | Standing approval by `@affandar`, 2026-12-18 18:36 PST ("standing approval given") for parts `p3a`, `p3b`, and `p3c` of `#79`; `owned_activities_unsupported` approved by lead session `cd4f6fa0`, 2026-12-18 23:30 PST. |
| `existing-test-edit` (`p3a` activity gap test) | `tests/handle_tests.rs` `detach_refuses_explicit_id_and_unsupported_kind_and_starts_nothing` explicitly tested `p3a`'s declared activity gap (`schedule_activity(...).detach_handle() == Err(KindNotSupported)`). | Updated that one call to `schedule_activity("SideEffect", "in").map(\|r\| r.map(\|s\| s.len())).detach_handle() == Err(NotDetachable(Mapped))`, keeping all existing assertions (`activity_runs == 0`, zero history events). | Extended approval by `@affandar`, 2026-12-18 20:51 PST ("Allow it and extend the approval"). |
| `documented-limit` | `0.4.0` minor source break for literal builders of the changed variants, additive `HandleKind::Activity` and `DurableHandleError::Empty`, plus the incapable-provider `H34` exception. | Documented every changed and new variant and the `H34` incapable-provider exception under What This Adds below and in the `0.4.0` section of `docs/migration-guide.md`. JSON stays byte-identical on capable providers. | Standing approval by `@affandar`, 2026-12-18 18:36 PST; `owned_activities_unsupported` and `H34` exception approved by lead session `cd4f6fa0`, 2026-12-18 23:30 PST. |

Struct-literal `<field>: None` completion counts across existing files (315 sites across 55 files):

| File | Sites | File | Sites |
|---|---:|---|---:|
| `src/provider_validation/atomicity.rs` | 14 | `tests/can_abandon_failure.rs` | 5 |
| `src/provider_validation/bulk_deletion.rs` | 1 | `tests/cancellation_corner_cases.rs` | 1 |
| `src/provider_validation/cancellation.rs` | 31 | `tests/capability_filtering_tests.rs` | 1 |
| `src/provider_validation/capability_filtering.rs` | 1 | `tests/common/mod.rs` | 2 |
| `src/provider_validation/deletion.rs` | 13 | `tests/continue_as_new_tests.rs` | 2 |
| `src/provider_validation/error_handling.rs` | 3 | `tests/handle_rollover_tests.rs` | 3 |
| `src/provider_validation/handles.rs` | 5 | `tests/handle_serde_tests.rs` | 5 |
| `src/provider_validation/instance_creation.rs` | 5 | `tests/handle_tests.rs` | 1 |
| `src/provider_validation/instance_locking.rs` | 8 | `tests/invocation_cleanup_tests.rs` | 1 |
| `src/provider_validation/kv_store.rs` | 2 | `tests/nondeterminism_tests.rs` | 5 |
| `src/provider_validation/lock_expiration.rs` | 13 | `tests/parent_execution_id_serde_tests.rs` | 1 |
| `src/provider_validation/management.rs` | 8 | `tests/poison_disposition_tests.rs` | 3 |
| `src/provider_validation/mod.rs` | 1 | `tests/poison_message_tests.rs` | 2 |
| `src/provider_validation/multi_execution.rs` | 10 | `tests/provider_atomic_tests.rs` | 7 |
| `src/provider_validation/poison_message.rs` | 15 | `tests/races_tests.rs` | 1 |
| `src/provider_validation/prune.rs` | 2 | `tests/reliability_tests.rs` | 1 |
| `src/provider_validation/queue_semantics.rs` | 15 | `tests/replay_engine/action_to_event.rs` | 4 |
| `src/provider_validation/race_replay.rs` | 16 | `tests/replay_engine/completion_messages.rs` | 1 |
| `src/provider_validation/sessions.rs` | 4 | `tests/replay_engine/handles.rs` | 1 |
| `src/provider_validation/tag_filtering.rs` | 4 | `tests/replay_engine/helpers.rs` | 6 |
| `src/providers/sqlite.rs` (`#[cfg(test)]`) | 16 | `tests/replay_engine/history_corruption.rs` | 2 |
| `src/runtime/execution.rs` (`#[cfg(test)]`) | 1 | `tests/replay_poll_rule_tests.rs` | 3 |
| `src/runtime/handles.rs` (`#[cfg(test)]`) | 1 | `tests/runtime_version_warnings.rs` | 1 |
| `src/runtime/invocation_scope.rs` (`#[cfg(test)]`) | 1 | `tests/scenarios/replay_versioning.rs` | 1 |
| `src/runtime/replay_engine.rs` (`#[cfg(test)]`) | 1 | `tests/scenarios/suborch_id_collision.rs` | 3 |
| `src/runtime/state_helpers.rs` (`#[cfg(test)]`) | 18 | `tests/scenarios/version_replay_bug.rs` | 15 |
| `tests/activity_admission_tests.rs` | 1 | `tests/sqlite_tests.rs` | 23 |
| | | `tests/tag_serde_tests.rs` | 4 |
| **Total** | | **55 files** | **315** |

---

## What This Adds (Gate F6)

| Category | Symbol / Field | Notes |
|---|---|---|
| Public API (`src/lib.rs`) | `OrchestrationContext::wait_on_any(&self, handles: &[DurableHandle]) -> DurableHandleAnyWait` | Ordered snapshot list wait (`H43`–`H46`). |
| Public API (`src/lib.rs`) | `pub struct DurableHandleAnyWait` (`Future<Output = Result<(usize, DurableHandleClaim), DurableHandleError>>`, `Send`) | Exported at crate root. |
| Public enum variants (`src/lib.rs`) | `DurableHandleError::Empty`, `HandleKind::Activity` | Both enums are `#[non_exhaustive]`. |
| Changed `EventKind` fields (`src/lib.rs`) | `EventKind::ActivityScheduled.handle: Option<String>`, `EventKind::OrchestrationStarted.owned_activities_unsupported: Option<bool>` | Omitted from JSON when `None`; `owned_activities_unsupported` is `Some(true)` only on incapable `0.4.0+` providers (`H34` exception). |
| Changed struct field (`src/lib.rs`) | `CarriedHandle { .., schedule_id: Option<u64> }` | Omitted from JSON when `None`. |
| New provider types (`src/providers/mod.rs` & crate root `src/lib.rs`) | `OwnedActivityMetadata`, `OwnedActivityCancel` | Exported from `duroxide::providers` and re-exported at crate root `duroxide`. |
| Changed `WorkItem` fields (`src/providers/mod.rs`) | `WorkItem::ActivityExecute.owned: Option<OwnedActivityMetadata>`, `WorkItem::ActivityCompleted.handle: Option<String>`, `WorkItem::ActivityFailed.handle: Option<String>` | All omitted from JSON when `None`. |
| Additive `Provider` methods (`src/providers/mod.rs`) | `Provider::supports_owned_activities(&self) -> bool` (default `false`), `Provider::ack_orchestration_item_with_owned_cancels(...)` | Default forwards to `ack_orchestration_item` when empty; `SqliteProvider`, `InstrumentedProvider`, and `TestProvider` override. |
| Public replay getter (`src/runtime/replay_engine.rs`) | `ReplayEngine::unmatched_activity_replies(&self) -> u64` | Counts dropped unmatched owned-activity replies (`H26`). |
| Provider validation exports (`src/provider_validation/handles.rs`) | `test_owned_activity_round_trip_and_prune`, `test_owned_activity_cancel_vs_completion_race` | Re-exported under `duroxide::provider_validations::handles` and registered in `tests/sqlite_provider_validations.rs`. |
| Formal models (`docs/formal/activity-handles/`) | `ActivityDetach.tla`, `WaitAnyReplay.tla`, 30 `.cfg` cases (27 baseline + `ActivityCapPin`, `ActivityCapWitness`, `ActivityLiveCap`), `ActivityCases.tsv`, `AnyCases.tsv`, `check.sh`, `cases.py`, `README.md`, `SOURCE-MAP.md` | All 30 directed TLC cases verified. |
| Documentation (`docs/migration-guide.md`) | `0.4.0` owned-activity source break, `H34` incapable-provider exception, and rollout facts (`03-runtime-design.md` §10.1) | Added to existing `0.4.0` section. |
| Stored columns / SQL migrations | None | Tables and columns stay unchanged. |

---

## Source References

| Claim | Pinned file and lines (`duroxide` `9846df80`) |
|---|---|
| `DurableFuture::detach_handle`, `with_tag`, `map_internal` | `src/lib.rs:549-830` |
| `HandleKind`, `CarriedHandle`, `DurableHandleWait`, `DurableHandleError` | `src/lib.rs:862-1125` |
| `EventKind::ActivityScheduled` and `schedule_activity*` | `src/lib.rs:1606-1630`, `src/lib.rs:4263-4390` |
| `HandleKindSpec`, `HandleTable`, `plan_owner_end` | `src/runtime/handles.rs:35-680` |
| `WorkItem::Activity*`, `ScheduledActivityIdentifier`, `Provider` trait | `src/providers/mod.rs:198-210`, `src/providers/mod.rs:457-495`, `src/providers/mod.rs:1507-1520` |
| `SqliteProvider::ack_orchestration_item`, `ack_work_item`, `prune_executions` | `src/providers/sqlite.rs:1158-1635`, `src/providers/sqlite.rs:1985-2065`, `src/providers/sqlite.rs:3285-3360` |
| Worker metadata lookup, reply creation, renewal, poison | `src/runtime/dispatchers/worker.rs:350-715`, `src/runtime/dispatchers/worker.rs:890-990`, `src/runtime/dispatchers/worker.rs:1055-1260` |
| Replay engine reply routing, schedule matching, command conversion | `src/runtime/replay_engine.rs:155-435`, `src/runtime/replay_engine.rs:730-755`, `src/runtime/replay_engine.rs:1115-1240`, `src/runtime/replay_engine.rs:1530-1635`, `src/runtime/replay_engine.rs:2235-2480` |
| Execution turn commit, rollover, `get_outstanding_schedule_ids` | `src/runtime/execution.rs:150-675`, `src/runtime/execution.rs:770-895` |
| Ordinary inflight scan, limit failure, fallback commit, poison | `src/runtime/state_helpers.rs:315-380`, `src/runtime/dispatchers/orchestration.rs:251-370`, `src/runtime/dispatchers/orchestration.rs:1170-1375`, `src/runtime/dispatchers/orchestration.rs:1830-1920` |
| `p3a` declared activity gap test | `tests/handle_tests.rs:420-425` |
