# Issue 79 Part 3b: Implementation Report

**Status:** Published (`p3b`, stacked on `waldemort/issue-79-p3a` at `75db3075`, PR #94)  
**Issue:** `microsoft/duroxide#79` · **Branch:** `waldemort/issue-79-p3b` · **Owner:** `@affandar`

---

## 1. What Changed and Why

Part `p3b` implements tasks 8 through 12 of `05-plan.md` section 5 and removes both gaps left open in `p3a`.
Durable handles now survive `continue_as_new` with hard count and byte caps, and every owner-ending path cancels all running owned children.
It also blocks forged handle-shaped explicit child ids and proves mixed-fleet interoperability on SQLite.
It exports all 12 handle metrics and warnings and adds provider validation tests.

| Area | Change |
|---|---|
| Wire & public types (`src/lib.rs`, `src/providers/mod.rs`) | Added public `CarriedHandle`, `HandleKind` (`#[non_exhaustive]`, `SubOrchestration`, `HandleKind::as_str()`), and `CarriedState`. Added optional `carried_handles: Option<Vec<CarriedHandle>>` to `EventKind::OrchestrationStarted` and `WorkItem::ContinueAsNew` (omitted from JSON when `None`). |
| Carry limits & options (`src/runtime/limits.rs`, `src/runtime/mod.rs`) | Added `MAX_CARRIED_HANDLES` (`256`), `MAX_CARRIED_HANDLES_BYTES` (`1 MiB`), `DEFAULT_HANDLE_CARRY_WARN_RECORDS` (`128`), `DEFAULT_HANDLE_CARRY_WARN_BYTES` (`512 KiB`), and `RuntimeOptions::{handle_carry_warn_records, handle_carry_warn_bytes}`. |
| Handle engine (`src/runtime/handles.rs`, `src/runtime/replay_engine.rs`) | Kept internal `HandleKind` intact (`PublicHandleKind` alias) so existing `p3a` unit tests stay byte-identical. Added `HandleTable::to_carried_handles()`, `HandleTable::from_carried()`, `pre_turn_handle_table_from_mgr()`, `plan_owner_end()`, `oldest_handles()`, `is_reserved_handle_instance_id()`, seed recovery from `carried_handles`, and pre-poll code-view seeding in `execute_orchestration_scoped`. |
| Rollover & owner end (`src/runtime/execution.rs`, `src/runtime/dispatchers/orchestration.rs`) | Folded carried handles from full history (including rollover-batch replies) and enforced both hard caps before publishing any rollover or newly detached start. Cancelled pre-turn `Running` unsettled owned children across `Completed`, `Failed`, `Cancelled`, cap failure, `fail_orchestration_for_limit`, fallback commit, and `fail_orchestration_as_poison`. Poison handling covers `E2` with or without `ContinueAsNew` and sets `pinned_duroxide_version` on poisoned first turns. |
| Reserved ids & mixed fleets (`src/lib.rs`, `tests/fixtures/mixed-fleet-handles/`) | Refused explicit child ids matching the handle suffix form in `>= 0.4.0` executions (`H33`). Added standalone `mixed-fleet-handles` SQLite fixture (`old-030` at tag `v0.3.0`, `old-p1` at `b0764f7a`, `candidate`) and `run.sh` proving all three `H32` tests. |
| Observability (`src/runtime/observability.rs`, `src/runtime/mod.rs`) | Added 4 carry histograms and 8 handle counters (`duroxide_handle_detached_total` counts only non-terminal commits that send starts). Added carry warning and cap-failure logs naming up to 5 oldest handles, plus owner-end `info` logs emitted after confirmed ack. |
| Provider validations & docs (`src/provider_validation/handles.rs`, `tests/sqlite_provider_validations.rs`, `docs/`) | Added 5 provider validation tests (`H3`, `H15`, `H18`, `H22`, `H26`) registered on SQLite. Updated `docs/migration-guide.md` (`0.4.0` source break and rollout order) and `docs/formal/durable-handles/SOURCE-MAP.md`. |

---

## 2. Deviations from the Initial Specs

| Item | Initial draft | Shipped implementation | Reason |
|---|---|---|---|
| Mixed-fleet `old-030` source | Specified crates.io `duroxide = "=0.3.0"` | Uses GitHub tag `v0.3.0` (`6be9da82`) | Crates.io currently publishes up to `0.2.1`; moves to crates.io once `0.3.0` or `0.3.x` is published. |
| `WorkItemCall` lint attribute | Not anticipated in initial draft | Added `#[allow(clippy::large_enum_variant)]` on `WorkItemCall` in `tests/common/fault_injection.rs` (line 702) | `WorkItem` grew from 200 to 224 bytes (`WorkItemCall::Ack` = 248 bytes vs `Abandon` 24 bytes); approved by lead session `cd4f6fa0` under standing compile-completion approval. |
| Lazy pre-turn fold | Initial Round 1 cloned persisted history per turn | Uses zero-clone `pre_turn_handle_table_from_mgr` on terminal arms only | Avoids per-turn `O(history)` allocation for ordinary orchestrations. |

---

## 3. Test Commands and Results

All suites ran on `pse-devws7` in `/workspace/tasks/duroxide-issue-79-p3b` with ambient `PG*` and `AZURE_*` variables unset.

| Command | Result | Counts and notes |
|---|---|---|
| `cargo fmt --all --check` | Passed | 0 formatting diffs. |
| `cargo clippy --all-targets --all-features -- -D warnings` | Passed | 0 warnings or errors across all targets and features. |
| `cargo nextest run --all-features --lib handles` | Passed | 6 passed, 0 failed (118 skipped). |
| `cargo nextest run --all-features --test handle_rollover_tests --test handle_tests --test handle_serde_tests --test replay_engine_tests --test limit_and_fallback_reply_tests --test poison_disposition_tests --test instance_id_validation_tests` | Passed | 308 passed, 0 failed (21 `handle_rollover_tests`, 24 `handle_tests`, 3 `handle_serde_tests`, 221 `replay_engine_tests`, plus limit/fallback/poison/id suites). |
| `cargo nextest run --no-default-features --test handle_serde_tests --test replay_engine_tests` | Passed | 224 passed, 0 failed. |
| `cargo nextest run --all-features --test sqlite_provider_validations -E 'test(/handle/)'` | Passed | 6 passed, 0 failed (all 5 new handles provider validation tests passed). |
| `./run-tests.sh` | Passed | Pass 1 (`--all-features`): 1,510 passed, 0 failed, 1 skipped. Pass 2 (no features): 1,507 passed, 0 failed, 1 skipped. Note: an initial Pass 2 run hit a parallel scheduling flake in existing `cancellation_tests::user_cancel_instance_and_dropped_future_both_enqueue_cancelinstance_for_child`; isolated re-run passed in 0.14s, and a full clean re-run of `./run-tests.sh` passed both passes with 0 failures. |
| `cargo test --doc --all-features` | Passed | 46 passed, 0 failed, 74 ignored. |
| `./run-stress-tests.sh 10` | Passed | 5 runs, 100.00% success (`183`, `345`, `178`, `316`, `15` completed), 0 failures. |
| CI step `Verify SQLite driver upgrade and replay boundary` | Passed | Legacy and candidate fmt/build passed, 2/2 candidate nextest passed, and `seed` -> `resume` -> `reject-new` -> `finish` exited `0`. |
| `bash tests/fixtures/mixed-fleet-handles/run.sh` | Passed | 3/3 `H32` mixed-fleet tests passed (`old-030` at `v0.3.0`, `old-p1` at `b0764f7a`, `candidate` `0.4.0`). |
| `(cd docs/formal/durable-handles && TLA2TOOLS_JAR=/workspace/toolchains/tla-tools/tla2tools.jar bash check.sh Protocol Replay Control Review && python3 verify.py)` | Passed | 101/101 cases matched (`Protocol` 34, `Replay` 53, `Control` 9, `Review` 5). |
| `node /ws/shared/skills/blackfinger-writing/scripts/check-spec-style.mjs docs/botdocs/issue-79/p3b/*.md` | Passed | 0 findings across all 4 docs. |

---

## 4. Review Rounds

| Round | Head SHA | Verdict | Findings and resolution |
|---:|---|---|---|
| 1 | `4e346e68` | `changes_required` | 4 blockers, 1 important, 6 minor. All 11 fixed in commit `7b2def55`: restored internal `HandleKind` (`PublicHandleKind` alias) so existing `p3a` unit tests stay byte-identical; expanded full old/new diff of `detach_then_rollover_in_one_turn_starts_child_once` in `design-spec.md`; made `reply_in_rollover_batch_is_carried_settled` stop runtime and enqueue both messages in one batch; implemented ordinary running E1 poison in `poisoned_owner_cancels_running_owned_children`; aligned `impl-spec.md`/`test-spec.md` and added live counter assertions (cap failure, unmatched reply, owner end, byte/record warnings); switched to lazy `pre_turn_handle_table_from_mgr` and dropped extra delta clone; preserved poison `ExecutionMetadata.orchestration_name`; listed `HandleKind::as_str()` and `## Before Merge`; added missing `// TLA+:` comments and updated `SOURCE-MAP.md` lines; gated `duroxide_handle_detached_total` to commits sending starts. |
| 2 | `7b2def55` | `approved` | 0 blockers, 0 important, 1 minor comment-wording note on `tests/handle_rollover_tests.rs` (`H19` single-batch setup guarantees single turn; kept reviewed product/test code frozen at `7b2def55`). |

---

## 5. Compatibility

Apart from the approved relaxations below, no existing test assertion, expected value, fixture, snapshot, or existing runtime behavior changed.
`CHANGELOG.md` and SQL migrations are untouched.

### Rules relaxed for this change

| Relaxed rule | Why needed | Exact edits made | Approval |
|---|---|---|---|
| `existing-test-edit` (struct literals) | Adding `carried_handles: Option<Vec<CarriedHandle>>` to `EventKind::OrchestrationStarted` and `WorkItem::ContinueAsNew` causes compile errors at existing struct literals. | Added `carried_handles: None` only (zero behavior changes) across 40 existing files (146 sites total; full file table in `design-spec.md`). Registered 5 new validation tests in `tests/sqlite_provider_validations.rs`. | Standing approval by `@affandar`, 2026-12-18 18:36 PST ("standing approval given") for parts `p3a`, `p3b`, and `p3c` of `#79`. |
| `existing-test-edit` (`WorkItemCall` lint) | Adding `carried_handles` grows `WorkItem` from 200 to 224 bytes (`WorkItemCall::Ack` becomes 248 bytes vs `Abandon` 24 bytes, above clippy's 200-byte threshold). Boxing the new field does not help: `Option<Box<_>>` still makes 208 bytes, above 200. | Added `#[allow(clippy::large_enum_variant)]` with a one-line comment on `pub enum WorkItemCall` in `tests/common/fault_injection.rs` (line 702). Zero other changes to that helper. | Lead session `cd4f6fa0` under the owner's standing compile-completion approval, 2026-12-18 21:27 PST. |
| `existing-test-edit` (`p3a` gap test) | `tests/handle_tests.rs` `detach_then_rollover_in_one_turn_starts_child_once` returned immediately in `E2` because `p3a` lacked carry and owner-end cancellation; with `p3b`, returning before the child finishes cancels the child. | Updated `Parent` in `E2` to deserialize `DurableHandle`, wait on it, and take the result. Kept both original assertions (`child_status == "from-rollover"` and `child_starts == 1`) and verified `E2` receives `"from-rollover"`. | Extended approval by `@affandar`, 2026-12-18 20:51 PST ("Allow it and extend the approval"). |
| `documented-limit` | `EventKind::OrchestrationStarted` and `WorkItem::ContinueAsNew` gain `carried_handles: Option<Vec<CarriedHandle>>` (`0.4.0` minor break for literal builders). | Listed both changed variants and new types under What This Adds and under `0.4.0` in `docs/migration-guide.md`. JSON stays byte-identical when `None`. | Standing approval by `@affandar`, 2026-12-18 18:36 PST ("standing approval given") for parts `p3a`, `p3b`, and `p3c` of `#79`. |

Verification commands run against merge base `75db30756d74d9f3188d211d9a2bdafb55bae140`:

```bash
git diff --stat 75db30756d74d9f3188d211d9a2bdafb55bae140...HEAD
git diff 75db30756d74d9f3188d211d9a2bdafb55bae140...HEAD -- tests/ src/provider_validation/
```

---

## 6. Gates

| Gate | Status | Evidence |
|---|---|---|
| 1. `cargo fmt --all --check` | Pass | Exit code `0`, 0 formatting diffs. |
| 2. `cargo clippy --all-targets --all-features -- -D warnings` | Pass | Exit code `0`, 0 warnings. |
| 3. `./run-tests.sh` (F1) | Pass | Pass 1 (`--all-features`): 1,510 passed, 0 failed, 1 skipped. Pass 2 (no features): 1,507 passed, 0 failed, 1 skipped. |
| 4. `cargo test --doc --all-features` | Pass | 46 passed, 0 failed, 74 ignored. |
| 5. `./run-stress-tests.sh 10` | Pass | 5 stress runs, 100.00% success (`183`, `345`, `178`, `316`, `15` completed), 0 failures. |
| 6. CI `Verify SQLite driver upgrade and replay boundary` | Pass | 2/2 candidate nextest + `seed`/`resume`/`reject-new`/`finish` exited `0`. |
| 7. Mixed-fleet fixture (`bash tests/fixtures/mixed-fleet-handles/run.sh`) | Pass | 3/3 `H32` mixed-fleet tests passed (`old-030` at `v0.3.0`, `old-p1` at `b0764f7a`, `candidate` `0.4.0`). |
| 8. TLC `Protocol Replay Control Review` (F4) | Pass | 101/101 cases matched (`Protocol` 34, `Replay` 53, `Control` 9, `Review` 5), verified by `verify.py`. |
| F2 (existing tests) | Pass | Only approved `carried_handles: None` completions (40 files, 146 sites), approved `WorkItemCall` lint allow, approved `p3a` gap test update, and 5 new validation registrations. |
| F3 (no workaround) | Pass | Clean implementation using standing relaxations only. |
| F5 (independent review) | Pass | Approved in Round 2 (`7b2def55`) with 0 blockers after fixing all 11 Round 1 findings. |
| F6 (what this adds) | Pass | Complete inventory in `design-spec.md` and PR body. |
| F7 (no personal email) | Pass | Zero personal or internal email addresses in commits, files, or PR body (`@affandar` used). |

---

## 7. Before Merge

- Move `tests/fixtures/mixed-fleet-handles/old-030` (GitHub tag `v0.3.0`, `6be9da82`) and `old-p1` (`b0764f7a`) to the published crates.io `0.3.0` / `0.3.x` fix release once shipped.
- The PostgreSQL half of the mixed-fleet gate belongs to step 4 (`duroxide-pg`).

---

## 8. Changelog Entry

```markdown
### Added
- **Durable handles rollover carry and caps (Part 3b of #79):** Unreleased handle records (`Running`, `CancelRequested`, `Settled`) are now carried automatically across `continue_as_new()` via optional `carried_handles` on `WorkItem::ContinueAsNew` and `EventKind::OrchestrationStarted` (`CarriedHandle`, `HandleKind`, `CarriedState`). Rollovers exceeding 256 records or 1 MiB encoded JSON fail the owner before publishing the rollover and trigger owner-end cancellation.
- **Owner-end cleanup on every terminal path:** Completing, failing, cancelling, hitting size/carry limits, falling back after ack failure, or poisoning an owner now cancels every running owned child (including carried children) and drops untaken settled results. Poisoned first turns that write `OrchestrationStarted` now set `pinned_duroxide_version`.
- **Reserved handle id guard and mixed-fleet verification:** `>= 0.4.0` executions reject explicit sub-orchestration instance IDs matching the reserved handle suffix form (`H33`). Added `tests/fixtures/mixed-fleet-handles/` verifying all three `H32` mixed-fleet scenarios on SQLite.
- **Handle observability and provider validations:** Added 12 post-ack Prometheus handle metrics (4 carry histograms and 8 counters), `RuntimeOptions::{handle_carry_warn_records, handle_carry_warn_bytes}` warning thresholds (default 128 records / 512 KiB), structured carry warning/error and owner-end `info` logs, and `duroxide::provider_validations::handles` (5 provider validation tests registered on SQLite).
```

---

## 9. Follow-Ups

- Part `p3c`: owned activities (`ActivityExecute.owned`, activity reply `handle`, SQLite atomic cancel/completion transaction) and `ctx.wait_on_any(&handles)`.
- Step 4 (`duroxide-pg` / `duroxide-pg-opt`): register `duroxide::provider_validations::handles` tests and run the PostgreSQL half of the mixed-fleet gate.
- Step 5 (`duroxide-node`, `duroxide-python`): expose durable-handle APIs in the Node.js and Python bindings.
