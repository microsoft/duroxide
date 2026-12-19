# Issue 79 Part 3c: Implementation Report

**Status:** Published (`p3c`, stacked on `waldemort/issue-79-p3b` at `9846df80`, PR #95)  
**Issue:** `microsoft/duroxide#79` · **Branch:** `waldemort/issue-79-p3c` · **Owner:** `@affandar`

---

## 1. What Changed and Why

Part `p3c` completes the core durable-handles build (`tasks 13` to `16` of `05-plan.md`, rules `H38` to `H46`).
Orchestrations can now detach pending activities across rollovers and history pruning, cancel or complete them atomically in SQLite, and wait on mixed lists with `ctx.wait_on_any(&handles)`.
External providers remain source-compatible until Step 4 implements their conditional cancellation procedures.

| Area | Change |
|---|---|
| Public API & wire types (`src/lib.rs`, `src/providers/mod.rs`) | Added `OrchestrationContext::wait_on_any`, `DurableHandleAnyWait`, `DurableHandleError::Empty`, `HandleKind::Activity`, `OwnedActivityMetadata`, and `OwnedActivityCancel`. Added optional `ActivityScheduled.handle`, `OrchestrationStarted.owned_activities_unsupported`, `CarriedHandle.schedule_id`, `ActivityExecute.owned`, `ActivityCompleted.handle`, and `ActivityFailed.handle` (all omitted when `None`). Switched typed activity helpers to `.map_internal(..., false)`. |
| Additive `Provider` contract (`src/providers/mod.rs`, `instrumented.rs`, `test_hooks/provider.rs`) | Added `Provider::supports_owned_activities(&self) -> bool` (default `false`) and `Provider::ack_orchestration_item_with_owned_cancels(...)` (default forwards when empty, returns permanent error otherwise). `SqliteProvider`, `InstrumentedProvider`, and `TestProvider` override both. |
| SQLite atomic transaction (`src/providers/sqlite.rs`) | Inside `ack_orchestration_item_with_owned_cancels`, matches `(instance_id, execution_id, activity_id)` and `ActivityExecute.owned.handle` in the write transaction. Deletes the row and enqueues the marked cancel reply only when a row was deleted. Kept all SQLite tables, columns, and pruning unchanged. |
| Worker dispatcher (`src/runtime/dispatchers/worker.rs`) | Reads `orchestration_name` and `orchestration_version` directly from `ActivityExecute.owned` without consulting origin history. Echoes `handle` on completion, error, and poison replies, and keeps fenced `abandon_work_item` on renewal failure. |
| Handle engine & replay (`src/runtime/handles.rs`, `replay_engine.rs`, `state_helpers.rs`, `execution.rs`, `orchestration.rs`, `mod.rs`) | Added `ActivityKind`, `HandleTable::select_any`, `settle_activity_disposition`, `build_owned_activity_cancel`, `emit_owner_end_cancels`, and `ReplayEngine::unmatched_activity_replies`. Routes marked activity replies first and drops unmarked replies targeting owned schedules. Reconciles marked activities strictly in `reconcile_early_return` and skips them in ordinary cleanup scans. Carries `schedule_id`, pins `owned_activities_unsupported: Some(true)` on incapable `0.4.0+` providers, refuses lost-capability turns with `ignore_attempt = true`, and cancels running owned activities on all 7 owner-end paths. |
| Formal models, validations & docs (`docs/formal/activity-handles/`, `src/provider_validation/handles.rs`, `docs/migration-guide.md`) | Imported `ActivityDetach.tla`, `WaitAnyReplay.tla`, and 27 baseline cases; added 3 capability-pinning cases (`ActivityCapPin`, `ActivityCapWitness`, `ActivityLiveCap`, 30/30 passing) plus `README.md`, `SOURCE-MAP.md`, and `// TLA+:` code annotations. Added 2 owned-activity provider validation tests registered on SQLite and updated `docs/migration-guide.md` (`0.4.0` section). |

---

## 2. Deviations from the Initial Specs

| Item | Initial draft | Shipped implementation | Reason |
|---|---|---|---|
| Per-execution capability pin (`H42`) | Initial `p3c` draft omitted a start-event pin and checked the live provider each turn | Added `EventKind::OrchestrationStarted.owned_activities_unsupported: Option<bool>`, written only as `Some(true)` on incapable `0.4.0+` providers; replay reads `working_history[0]` only | Approved by lead session `cd4f6fa0` (2026-12-18 23:30 PST, Option A) to satisfy `03-runtime-design.md` §10.1 and prevent mid-execution upgrade nondeterminism while keeping capable providers byte-identical (`H34`). |
| Lost-capability turn refusal (`H42`) | Initial draft returned `TurnResult::Failed` inside `ReplayEngine` and later abandoned with `ignore_attempt = false` | Dispatcher refuses both fetch-loop and post-run lost-capability paths via `abandon_orchestration_item(..., Some(1s), true)` (`ignore_attempt = true`) | Prevents temporary capability loss from consuming the poison budget and permanently failing live instances. |
| Formal model case count | Initial `rev312` pack had 27 directed cases | Extended `ActivityDetach.tla` to 30 directed cases (`ActivityCapPin`, `ActivityCapWitness`, `ActivityLiveCap`) | Verifies per-execution capability pinning and detects live-provider replay divergence via `CapPinStable`. |
| `OwnerEndPlan.cancels` representation | Round 1 changed `cancels` to a struct vector, rewriting one unit-test assertion | Kept `cancels: Vec<(String, PublicHandleKind)>` plus `cancel_schedule_ids: HashMap<String, u64>` | Preserves the existing `src/runtime/handles.rs` unit-test assertion byte-identically under F2. |

---

## 3. Test Commands and Results

All suites ran on `pse-devws7` in `/workspace/tasks/duroxide-issue-79-p3c` on head `723a541c` with ambient `PG*` and `AZURE_*` variables unset.

| Command | Result | Counts and notes |
|---|---|---|
| `cargo fmt --all --check` | Passed | 0 formatting diffs. |
| `cargo clippy --all-targets --all-features -- -D warnings` | Passed | 0 warnings or errors across all targets and features. |
| `cargo nextest run --all-features --lib handles` | Passed | 6 passed, 0 failed (118 skipped). |
| `cargo nextest run --all-features --test handle_activity_tests --test handle_wait_any_tests --test handle_tests --test handle_rollover_tests --test handle_serde_tests --test replay_engine_tests` | Passed | 285 passed, 0 failed (7 `handle_activity_tests`, 4 `handle_wait_any_tests`, 24 `handle_tests`, 21 `handle_rollover_tests`, 4 `handle_serde_tests`, 225 `replay_engine_tests`). |
| `cargo nextest run --all-features --test sqlite_provider_validations -E 'test(/handle\|owned_activity/)'` | Passed | 8 passed, 0 failed (includes 2 new owned-activity validation tests with silent delete and rollback row-survival checks). |
| `cargo nextest run --no-default-features --test handle_serde_tests --test replay_engine_tests` | Passed | 229 passed, 0 failed. |
| `./run-tests.sh` | Passed | Pass 1 (`--all-features`): 1,528 passed, 0 failed, 1 skipped. Pass 2 (no features): 1,525 passed, 0 failed, 1 skipped. An earlier Pass 2 run hit the known parallel-scheduling flake in existing `cancellation_tests::user_cancel_instance_and_dropped_future_both_enqueue_cancelinstance_for_child` (isolated re-run passed in 0.14s); the clean full `./run-tests.sh` run passed both passes with 0 failures. |
| `cargo test --doc --all-features` | Passed | 46 passed, 0 failed, 74 ignored. |
| `./run-stress-tests.sh 10` | Passed | 5 stress runs, 100.00% success (`182`, `342`, `175`, `311`, `15` completed), 0 failures. |
| CI `Verify SQLite driver upgrade and replay boundary` | Passed | Legacy and candidate build passed, 2/2 candidate nextest passed, and `seed` -> `resume` -> `reject-new` -> `finish` exited `0`. |
| `bash tests/fixtures/mixed-fleet-handles/run.sh` | Passed | 3/3 `H32` mixed-fleet tests passed (`old-030` at `v0.3.0`, `old-p1` at `b0764f7a`, `candidate` `0.4.0`). |
| `(cd docs/formal/activity-handles && TLA2TOOLS_JAR=/workspace/toolchains/tla-tools/tla2tools.jar bash check.sh Activity Any)` | Passed | 30/30 directed TLC cases matched (`Activity` 22/22, `Any` 8/8). |
| `(cd docs/formal/durable-handles && TLA2TOOLS_JAR=/workspace/toolchains/tla-tools/tla2tools.jar bash check.sh Protocol Replay Control Review && python3 verify.py)` | Passed | 101/101 directed TLC cases matched and verified. |
| `node /ws/shared/skills/blackfinger-writing/scripts/check-spec-style.mjs docs/botdocs/issue-79/p3c/*.md` | Passed | 0 findings across all 4 docs. |

---

## 4. Review Rounds

| Round | Head SHA | Verdict | Findings and resolution |
|---:|---|---|---|
| 1 | `704f8778` | `changes_required` | 5 blockers, 4 minors. All 9 fixed in `238d1b9f`: added `ActivityScheduled { handle: Some(_) }` to `reconcile_early_return` plus early-return/changed-schedule replay tests; implemented lead-approved Option A (`OrchestrationStarted.owned_activities_unsupported: Option<bool>`, replay reads history pin, dispatcher abandons lost-capability turns, 3 new `ActivityDetach.tla` cases); reverted `OwnerEndPlan.cancels` unit-test change and listed all 315 `<field>: None` sites across 55 files; added all-7 owner-end, lost-commit-response, deterministic queued-completion race, bulk-prune, silent-delete, and rollback tests; removed `pub with_owned_activities_supported` and listed all public exports; added warn + `debug_assert` for missing activity `schedule_id`; restored ordinary `schedule_kind` arms. |
| 2 | `238d1b9f` | `changes_required` | 1 blocker, 4 minors. All 5 fixed in `723a541c`: switched both lost-capability refusals to `ignore_attempt = true` and tested both sites past `max_attempts = 2`; qualified non-detaching bullet in `docs/migration-guide.md`; updated `design-spec.md` summary to 30 formal checks; asserted exact `worker_queue` row survival after rollback in `test_owned_activity_cancel_vs_completion_race`; strengthened `CapPinStable` in `ActivityDetach.tla` to compare `replayedKind = recordedKind`. |
| 3 | `723a541c` | `approved` | 0 blockers, 1 non-blocking minor note (follow-up metric or rate-limited log for indefinitely refused lost-capability executions). Product and test code kept frozen at `723a541c`. |

---

## 5. Compatibility

Apart from the approved relaxations below, no existing test assertion, expected value, fixture, snapshot, or existing runtime behavior changed.
`CHANGELOG.md` and SQL migrations are untouched.

### Rules relaxed for this change

| Relaxed rule | Why needed | Exact edits made | Approval |
|---|---|---|---|
| `existing-test-edit` (struct literals) | Adding optional `handle`, `owned`, `schedule_id`, and `owned_activities_unsupported` fields to `EventKind::ActivityScheduled`, `EventKind::OrchestrationStarted`, `WorkItem::ActivityExecute`, `WorkItem::ActivityCompleted`, `WorkItem::ActivityFailed`, and `CarriedHandle` causes compile errors at existing struct literals. | Added `<field>: None` only (zero assertion or behavior changes) across 55 existing files (315 sites total, including `#[cfg(test)]` blocks in 6 `src/` files; per-file table in `design-spec.md`). Appended 2 new validation registrations in `tests/sqlite_provider_validations.rs`. | Standing approval by `@affandar`, 2026-12-18 18:36 PST ("standing approval given") for parts `p3a`, `p3b`, and `p3c` of `#79`; `owned_activities_unsupported` approved by lead session `cd4f6fa0`, 2026-12-18 23:30 PST. |
| `existing-test-edit` (`p3a` activity gap test) | `tests/handle_tests.rs` `detach_refuses_explicit_id_and_unsupported_kind_and_starts_nothing` explicitly tested `p3a`'s declared activity gap (`schedule_activity(...).detach_handle() == Err(KindNotSupported)`). | Updated that one call to `schedule_activity("SideEffect", "in").map(\|r\| r.map(\|s\| s.len())).detach_handle() == Err(NotDetachable(Mapped))`, keeping all existing assertions (`activity_runs == 0`, zero history events). | Extended approval by `@affandar`, 2026-12-18 20:51 PST ("Allow it and extend the approval"). |
| `documented-limit` | `0.4.0` minor source break for literal builders of the changed variants, additive `HandleKind::Activity` and `DurableHandleError::Empty`, plus the incapable-provider `H34` exception. | Documented every changed and new variant and the `H34` incapable-provider exception under What This Adds in `design-spec.md` and in the `0.4.0` section of `docs/migration-guide.md`. JSON stays byte-identical on capable providers. | Standing approval by `@affandar`, 2026-12-18 18:36 PST; `owned_activities_unsupported` and `H34` exception approved by lead session `cd4f6fa0`, 2026-12-18 23:30 PST. |

Verification commands run against merge base `9846df80357ecb0e7838b7d271966dc57da165f7`:

```bash
git diff --stat 9846df80357ecb0e7838b7d271966dc57da165f7...HEAD
git diff 9846df80357ecb0e7838b7d271966dc57da165f7...HEAD -- tests/ src/provider_validation/
```

---

## 6. Gates

| Gate | Status | Evidence |
|---|---|---|
| 1. `cargo fmt --all --check` | Pass | Exit code `0`, 0 formatting diffs. |
| 2. `cargo clippy --all-targets --all-features -- -D warnings` | Pass | Exit code `0`, 0 warnings. |
| 3. `./run-tests.sh` (F1) | Pass | Pass 1 (`--all-features`): 1,528 passed, 0 failed, 1 skipped. Pass 2 (no features): 1,525 passed, 0 failed, 1 skipped. |
| 4. `cargo test --doc --all-features` | Pass | 46 passed, 0 failed, 74 ignored. |
| 5. `./run-stress-tests.sh 10` | Pass | 5 stress runs, 100.00% success (`182`, `342`, `175`, `311`, `15` completed), 0 failures. |
| 6. CI `Verify SQLite driver upgrade and replay boundary` | Pass | 2/2 candidate nextest + `seed`/`resume`/`reject-new`/`finish` exited `0`. |
| 7. Mixed-fleet fixture (`bash tests/fixtures/mixed-fleet-handles/run.sh`) | Pass | 3/3 `H32` mixed-fleet tests passed (`old-030` at `v0.3.0`, `old-p1` at `b0764f7a`, `candidate` `0.4.0`). |
| 8. TLC `activity-handles` (`Activity Any`, F4) | Pass | 30/30 directed cases matched (`Activity` 22/22 incl. `ActivityCapPin`, `ActivityCapWitness`, `ActivityLiveCap`; `Any` 8/8). |
| 9. TLC `durable-handles` (`Protocol Replay Control Review`, F4) | Pass | 101/101 directed cases matched and verified by `verify.py`. |
| F2 (existing tests) | Pass | Only approved `<field>: None` completions (315 sites across 55 files), approved `p3a` gap update in `tests/handle_tests.rs`, and 2 new validation registrations in `tests/sqlite_provider_validations.rs`. |
| F3 (no workaround) | Pass | Clean implementation using standing and lead-approved relaxations only. |
| F5 (independent review) | Pass | Approved in Round 3 (`723a541c`) with 0 blockers after fixing all Round 1 and Round 2 findings. |
| F6 (what this adds) | Pass | Complete inventory in `design-spec.md`, `docs/migration-guide.md`, and PR body. |
| F7 (no personal email) | Pass | Zero personal or internal email addresses in commits, files, or PR body (`@affandar` used). |

---

## 7. Before Merge

- **Owned-activity rollout rule (`03-runtime-design.md` §10.1):** Execution version pins do not restrict which worker fetches `WorkItem::ActivityExecute`. Before calling `detach_handle()` on any activity, verify provider conditional-cancellation support first. Upgrade or drain every eligible activity and orchestration worker, including packaged Node.js and Python native binaries. Drain owned work, carried records, and marked replies before rolling back.
- Merge the stacked core PRs in order (`p3a` PR #94 -> `p3b` PR #95 -> `p3c`) before tagging `0.4.0`.
- Step 4 (`duroxide-pg` / `duroxide-pg-opt`) implements the PostgreSQL conditional-cancellation stored-procedure migration and registers `duroxide::provider_validations::handles` tests on PostgreSQL 16 and HorizonDB.

---

## 8. Changelog Entry

```markdown
### Added
- **Owned activity durable handles (Part 3c of #79, rules H38–H42):** `DurableFuture::detach_handle()` now supports plain, typed, session, and typed-session `schedule_activity*` calls (preserving `.with_tag(...)` set before detach while rejecting user `.map(...)` transforms). Owned activities carry `OwnedActivityMetadata` in `WorkItem::ActivityExecute`, echo `handle` on `ActivityCompleted`/`ActivityFailed` (including poison), survive `continue_as_new` via `CarriedHandle.schedule_id` without reissuing work, and remain redeliverable and cancellable after origin-execution pruning.
- **Atomic SQLite cancel-versus-completion and additive provider capability:** Added `Provider::supports_owned_activities()` (default `false`), `Provider::ack_orchestration_item_with_owned_cancels(...)`, and `OwnedActivityCancel` so external providers compile unchanged. `SqliteProvider` implements conditional row deletion + reply enqueue inside its existing write transaction without schema changes. Per-execution capability is pinned via `EventKind::OrchestrationStarted.owned_activities_unsupported` on incapable `0.4.0+` providers, and lost-capability turns are refused and abandoned with `ignore_attempt = true`.
- **Handle list wait (`ctx.wait_on_any`, rules H43–H46):** Added `OrchestrationContext::wait_on_any(&[DurableHandle]) -> DurableHandleAnyWait` and `DurableHandleError::Empty`, snapshotting mixed child and activity handle lists in caller order, validating every member before selection, picking the lowest zero-based ready index on ties, and writing no wait event.
- **Formal models and provider validations:** Added `docs/formal/activity-handles/` (`ActivityDetach.tla` and `WaitAnyReplay.tla`, 30/30 directed TLC cases) and two owned-activity validation tests under `duroxide::provider_validations::handles` registered on SQLite.
```

---

## 9. Follow-Ups

- Step 4 (`duroxide-pg` and `duroxide-pg-opt`): implement `supports_owned_activities() == true` and `ack_orchestration_item_with_owned_cancels` with a stored-procedure migration, and register all `duroxide::provider_validations::handles` tests on PostgreSQL 16 and HorizonDB.
- Step 5 (`duroxide-node` and `duroxide-python`): expose `detachHandle`/`detach_handle` on activities and `waitOnAny`/`wait_on_any` in both bindings.
- Optional observability enhancement (Round 3 minor note): add a dedicated metric counter or rate-limited warning for indefinitely refused lost-capability executions.
