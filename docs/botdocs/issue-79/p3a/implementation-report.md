# Issue 79 Part 3a: Implementation Report

**Status:** Published (`p3a`, stacked on `waldemort/issue-79-p2` at `61997d17`, PR #93)
**Issue:** `microsoft/duroxide#79` · **Branch:** `waldemort/issue-79-p3a` · **Owner:** `@affandar`

---

## 1. What Changed and Why

Part `p3a` implements single-execution durable handles for sub-orchestrations (tasks 1 to 7 of `05-plan.md` section 5).
Callers can detach a pending child orchestration, wait without owning its life cycle, and take its outcome once.
They can also cancel or release it explicitly and replay handle commands deterministically.

| Area | Change |
|---|---|
| Public API (`src/lib.rs`) | Added `DurableHandle`, `DurableHandleWait`, `DurableHandleClaim`, `DurableHandleError`, `NotDetachable`, `HandleOutcome`, `HandleReleaseReason`, `DurableFuture::detach_handle`, and `OrchestrationContext::{wait_on, cancel_handle, release_handle}`. |
| History events (`src/lib.rs`, `src/providers/sqlite.rs`) | Added optional `handle: Option<String>` to `EventKind::SubOrchestrationScheduled` and added `HandleSettled`, `HandleCancelRequested`, and `HandleReleased` with SQLite `event_type` mappings. |
| Handle engine (`src/runtime/handles.rs`) | Added `HandleKind`, `HandleKindSpec`, `SubOrchestrationKind`, 62-bit uniform seed draw, handle id formatting and parsing, wire encoding and decoding, and monotonic `HandleTable` fold. |
| Replay engine (`src/runtime/replay_engine.rs`) | Added `DURABLE_HANDLES_SINCE` (`0.4.0`) version gate, history seed preload, and high-range child reply routing (`parent_id >= 2^52`). Added single-settle dedup, `H11` failure-as-data handling, `ReplayEngine::unmatched_handle_replies()`, handle command matching, and `handles_enabled`-gated `reconcile_early_return`. |
| Turn commit (`src/runtime/execution.rs`) | Dispatched wire-encoded `StartOrchestration` before `CancelInstance` on `Continue` and `ContinueAsNew`, suppressed starts and same-turn or settled cancels on terminal turns, and excluded marked schedules from `get_outstanding_schedule_ids`. |
| Formal model & docs | Extended `HandleReplay.tla` with `EarlyReconcile` and 5 directed early-return cases, added `// TLA+:` comments, updated `SOURCE-MAP.md` and `README.md`, and documented the `0.4.0` `EventKind` source break in `docs/migration-guide.md`. |

---

## 2. Deviations from the Initial Specs

| Item | Original draft | Final shipped design | Reason |
|---|---|---|---|
| Prometheus unmatched-reply counter | Incremented `duroxide_handle_unmatched_replies_total` inside `prep_completions` | Kept only `ReplayEngine::unmatched_handle_replies()` in `p3a` | Post-ack Prometheus counters belong to `p3b` task 11 and must run after ack confirmation. |
| Early-return reconciliation | Ran on every early return before `replay_boundary` | Gated on `handles_enabled` (`>= 0.4.0`) and presence of a persisted handle command | Preserves exact `H34` and `G10` behavior for ordinary and pre-`0.4.0` executions. |
| Seed draw | Used bytes `0..8` of `Uuid::new_v4()` | Uses low 64 bits of `Uuid::new_v4().as_u128()` with variant bits masked | Avoids the fixed UUID v4 version nibble (`0x4`), yielding 62 uniform random bits. |
| Wire id dispatch | Re-parsed `handle_id` in `execution.rs` | Computes wire ids via `HandleKindSpec::encode_start_wire` at detach time | Removes runtime `expect()` re-parsing on the dispatch path. |

---

## 3. Test Commands and Results

All suites ran on `pse-devws7` in `/workspace/tasks/duroxide-issue-79-p3a` with ambient `PG*` and `AZURE_*` variables unset.

| Command | Result | Counts and notes |
|---|---|---|
| `cargo fmt --all --check` | Passed | 0 formatting diffs. |
| `cargo clippy --all-targets --all-features -- -D warnings` | Passed | 0 warnings or errors across all targets and features. |
| `cargo nextest run --all-features --lib handles` | Passed | 4 passed, 0 failed (wire round trip, 62-bit seed uniformity, out-of-range rejection, kind isolation). |
| `cargo nextest run --all-features --test handle_serde_tests --test handle_tests --test replay_engine_tests` | Passed | 247 passed, 0 failed (2 serde/message tests, 24 integration tests, 221 replay engine tests). |
| `cargo nextest run --no-default-features --test handle_serde_tests --test replay_engine_tests` | Passed | 223 passed, 0 failed. |
| `./run-tests.sh` | Passed | Pass 1 (`--all-features`): 1,481 passed, 0 failed, 1 skipped. Pass 2 (no features): 1,478 passed, 0 failed, 1 skipped. |
| `cargo test --doc --all-features` | Passed | 46 passed, 0 failed, 74 ignored. |
| `./run-stress-tests.sh 10` | Passed | 5 runs, 100.0% success (`182/182`, `343/343`, `174/174`, `318/318`, `15/15`), 0 failures. |
| CI step `Verify SQLite driver upgrade and replay boundary` | Passed | Legacy/candidate fmt + build, 2/2 candidate nextest, and `seed` (`0.2.1`) -> `resume` (`0.4.0`) -> `reject-new` (`0.2.1`) -> `finish` (`0.4.0`) succeeded. |
| `(cd docs/formal/durable-handles && TLA2TOOLS_JAR=/workspace/toolchains/tla-tools/tla2tools.jar bash check.sh Protocol Replay Control Review && python3 verify.py)` | Passed | 101/101 matched (`Protocol` 34/34, `Replay` 53/53, `Control` 9/9, `Review` 5/5). |
| `node /ws/shared/skills/blackfinger-writing/scripts/check-spec-style.mjs docs/botdocs/issue-79/p3a/*.md` | Passed | 0 findings across all 4 docs. |

---

## 4. Review Rounds

| Round | Head SHA | Verdict | Findings and resolution |
|---:|---|---|---|
| 1 | `809958b3` | `changes_required` | 3 blockers, 2 important, 6 minor. All 11 fixed in commit `5e8cd103`: gated `reconcile_early_return` on `handles_enabled` + handle command presence; added `EarlyReconcile` and 5 cases to `HandleReplay.tla`; listed `ReplayEngine::unmatched_handle_replies()` under What This Adds; switched seed draw to 62 uniform random bits; deferred pre-commit Prometheus counter to `p3b`; aligned terminal cancels with `EndCancel`; stored wire ids at detach; updated specs, diff evidence, and `H34` message assertions. |
| 2 | `5e8cd103` | `approved` | 0 blockers, 0 important, 1 minor doc note (`docs/formal/durable-handles/README.md` bullet counts 40/33/23 and 57 stale vs 42/35/24 and 62). Fixed in the docs-only publish commit. |

---

## 5. Compatibility

Apart from the owner's standing relaxations below, no existing test assertion, expected value, fixture, snapshot, or existing runtime behavior changed.
`CHANGELOG.md`, SQL migrations, `pub enum Action`, `pub enum ScheduleKind`, and `pub enum WorkItem` are untouched.

### Rules relaxed for this change

| Relaxed rule | Why needed | Exact edits made | Approval |
|---|---|---|---|
| `existing-test-edit` | Adding `handle: Option<String>` to `EventKind::SubOrchestrationScheduled` causes a compile error at existing struct-literal constructors of that variant. | Added `handle: None` only (zero assertion or behavior changes) at 6 sites across 5 files, plus `mod handles;` in `tests/replay_engine/mod.rs`. | Standing approval by `@affandar`, 2026-12-18 18:36 PST ("standing approval given") for parts `p3a`, `p3b`, and `p3c` of `#79`. |
| `documented-limit` | `EventKind::SubOrchestrationScheduled` gains `handle: Option<String>` and `EventKind` gains `HandleSettled`, `HandleCancelRequested`, and `HandleReleased` (`0.4.0` minor break). | Listed each changed and new variant under What This Adds and added a `0.4.0` note to `docs/migration-guide.md`. JSON stays byte-identical when `handle` is `None`. | Standing approval by `@affandar`, 2026-12-18 18:36 PST ("standing approval given") for parts `p3a`, `p3b`, and `p3c` of `#79`. |

Verification commands run against merge base `61997d17`:

```bash
git diff --stat 61997d17...HEAD
git diff 61997d17...HEAD -- src/provider_validation/race_replay.rs tests/poison_disposition_tests.rs tests/replay_engine/helpers.rs tests/replay_engine/mod.rs tests/scenarios/suborch_id_collision.rs
```

## Edited Test File References

Every edited line in existing test and validation files (7 single-line additions, 0 deletions):

| File and line | Added line |
|---|---|
| `src/provider_validation/race_replay.rs:499` | `+                            handle: None,` |
| `src/runtime/execution.rs:1069` (`#[cfg(test)]`) | `+                handle: None,` |
| `tests/poison_disposition_tests.rs:365` | `+                handle: None,` |
| `tests/replay_engine/helpers.rs:159` | `+            handle: None,` |
| `tests/replay_engine/mod.rs:20` | `+mod handles;` |
| `tests/scenarios/suborch_id_collision.rs:190` | `+                    handle: None,` |
| `tests/scenarios/suborch_id_collision.rs:788` | `+                    handle: None,` |

---

## 6. Gates

| Gate | Status | Evidence |
|---|---|---|
| `cargo fmt --all --check` | Pass | Exit code `0`, 0 formatting diffs. |
| `cargo clippy --all-targets --all-features -- -D warnings` | Pass | Exit code `0`, 0 warnings. |
| `./run-tests.sh` (F1) | Pass | Pass 1 (`--all-features`): 1,481 passed, 0 failed. Pass 2 (no features): 1,478 passed, 0 failed. |
| `cargo test --doc --all-features` | Pass | 46 passed, 0 failed, 74 ignored. |
| `./run-stress-tests.sh 10` | Pass | 5 stress runs, 100.0% success (`182`, `343`, `174`, `318`, `15` completed), 0 failures. |
| CI `Verify SQLite driver upgrade and replay boundary` | Pass | 2/2 candidate tests + `seed`/`resume`/`reject-new`/`finish` phases exited `0`. |
| TLC `Protocol Replay Control Review` (F4) | Pass | `101/101` cases matched (`Protocol` 34, `Replay` 53, `Control` 9, `Review` 5), verified by `verify.py`. |
| F2 (existing tests) | Pass | Only approved `handle: None` completions (6 sites) and `mod handles;`; 0 deletions or behavior edits. |
| F3 (no workaround) | Pass | No workaround; uses standing owner relaxations cleanly. |
| F5 (independent review) | Pass | Approved in Round 2 (`5e8cd103`) after fixing all 11 Round 1 findings. |
| F6 (what this adds) | Pass | Complete inventory in `design-spec.md` and PR body. |
| F7 (no personal email) | Pass | Zero personal email addresses in commits, files, or PR body (`@affandar` used). |

---

## 7. Changelog Entry

- **Durable handles for sub-orchestrations (single execution, `0.4.0`):** Added `DurableHandle`, `DurableHandleWait`, `DurableHandleClaim`, `DurableHandleError`, `NotDetachable`, `HandleOutcome`, `HandleReleaseReason`, `DurableFuture::detach_handle`, `OrchestrationContext::{wait_on, cancel_handle, release_handle}`, optional `EventKind::SubOrchestrationScheduled.handle`, and `HandleSettled` / `HandleCancelRequested` / `HandleReleased` events. Gated to executions starting on `0.4.0` or later while keeping ordinary operations byte-identical on the wire.

---

## 8. Follow-Ups

| Follow-up | Target part | Scope |
|---|---|---|
| Rollover carry, caps, owner-end cleanup, reserved explicit ids, mixed-fleet tests, and post-ack metrics/warnings | `p3b` | Rules `H18` to `H24`, `H26` (Prometheus counter), `H32`, `H33`, `H35` to `H37`. |
| Owned activities, conditional SQLite cancellation transaction, and `wait_on_any` | `p3c` | Rules `H38` to `H46`. |
| PostgreSQL provider conditional cancel and Node.js / Python bindings | Steps 4 and 5 | `duroxide-pg`, `duroxide-node`, and `duroxide-python`. |
