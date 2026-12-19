# Issue 79 Part 2: Implementation Report

**Status:** Published (`p2`, stacked on `waldemort/issue-79-p1` at `b0764f7a`, PR #92)
**Issue:** `microsoft/duroxide#79` · **Branch:** `waldemort/issue-79-p2` · **Base:** `waldemort/issue-79-p1` (`b0764f7a3d36232b20fb199acb88a0a43f88180b`, ancestor `origin/main` at `5d9d53bb38c51bf2174a4ae8387016c55399703d`)

Part `p2` implements replay poll rule `H30` (`ReplayPollPolicy::GroupBoundary`) gated to executions starting on `0.4.0+`, keeping legacy poll points for pre-`0.4.0` executions.
All seven owner gates, packaged-crate compilation, formal TLC verification, and two independent review rounds passed with zero open blockers.

---

## What Changed and Why

| File | Summary of change |
|---|---|
| `src/runtime/replay_engine.rs` | Added `REPLAY_POLL_GROUP_SINCE` (`0.4.0`), `ReplayPollPolicy`, and version selection from the start event (keeping the old warning prefix). Added group-boundary `must_poll`, `TLA+:` annotations, and a threshold unit test. |
| `Cargo.toml` | Bumped crate version `0.3.0` -> `0.4.0` so the full suite runs under rule `H30`; added `"tests/replay_poll_rule_tests.rs"` to `package.exclude` (matching `tests/queue_race_upgrade.rs`). |
| `RELEASE_POLICY.md` | Reserved `0.4.0` for the execution-pinned `H30` cutover and durable-handles series while `0.3.x` carries part `p1` fixes. |
| `docs/durable-futures-internals.md` | Updated the replay loop pseudocode and Key Invariant 3 to describe rule `H30` group-boundary polling (`0.4.0+`) alongside legacy pre-`0.4.0` polling. |
| `docs/formal/durable-handles/SOURCE-MAP.md` | Mapped `HandleReplay.tla` poll-rule actions (`PollRule`, `Iter`, `MatchNext`, `ComplNext`, `Quies`, `EndTurn`) to exact `src/runtime/replay_engine.rs` lines. |
| `docs/formal/durable-handles/README.md` | Recorded verified `p2` TLC counts (`Replay` 48/48, `Control` 9/9) and kept both the full 4-suite command and the `p2` subset command. |
| `tests/replay_poll_rule_tests.rs` | Added 10 regression, control, guard, all-command-arm, and real `0.2.1` recording replay tests with 2-second timers and queue-before-timer history assertions. |
| `tests/fixtures/replay-poll-rule-recorder/` | Added standalone `duroxide = "=0.2.1"` recorder crate to reproduce and SHA-256-verify `tests/fixtures/replay_poll_rule_0_2_1.json`. |
| `tests/fixtures/replay_poll_rule_0_2_1.json` | Checked in real `duroxide 0.2.1` recordings for `SilentFlag` and `Case1Orch` with recorder manifest and source SHA-256 digests. |
| `tests/fixtures/sqlx-upgrade/candidate/Cargo.toml` | Owner-relaxed pin update (line 11: `"0.3.0"` -> `"0.4.0"`). |
| `tests/fixtures/sqlx-upgrade/README.md` | Owner-relaxed table update (line 10 candidate row: `0.3.0` -> `0.4.0`; line 3 kept unchanged). |

---

## Deviations from Initial Specs

| Area | Deviation | Reason |
|---|---|---|
| Existing fixture pin | Updated `tests/fixtures/sqlx-upgrade/candidate/Cargo.toml` line 11 and `README.md` line 10 from `0.3.0` to `0.4.0`. | Authorized by owner relaxation (`existing-test-edit`, 2026-12-18 16:32 PST) because Cargo path-dependency resolution rejected `0.4.0` against `^0.3.0`. |
| Crate packaging | Added `"tests/replay_poll_rule_tests.rs"` to `Cargo.toml` `package.exclude`. | Mirrors PR #67 for `tests/queue_race_upgrade.rs` so `cargo test` on the extracted `.crate` archive does not fail on excluded `tests/fixtures/**`. |
| Real `0.2.1` fixture | Replaced synthetic version-switch histories with real `duroxide 0.2.1` recordings and a reproducible recorder crate. | Addressed review findings on real old-engine provenance and SHA-256 verification. |
| Recorded-command coverage | Added `replay_inmemory_wake_every_recorded_command_arm` covering all 7 remaining non-`cfg` recorded-command arms. | Addressed round-1 review finding so dropping `matched_command = true` on any arm fails immediately. |

---

## Gates

All seven owner gates plus the packaged-crate verification ran on final code head `1e63e8c74909e380af3cfb29b7060113f121fc49` (this commit adds only docs under `docs/botdocs/issue-79/p2/`).

| Gate | Command | Result | Evidence |
|---|---|---|---|
| Format | `cargo fmt --all --check` and recorder `-- --check` | PASS | Exit `0`, zero diffs (root and `tests/fixtures/replay-poll-rule-recorder`). |
| Lint | `cargo clippy --all-targets --all-features -- -D warnings` | PASS | Exit `0`, zero warnings. |
| Full local suite | `./run-tests.sh` | PASS | Pass 1 (`--all-features`): 1,431/1,431 passed (1 slow), 1 skipped. Pass 2 (no features): 1,428/1,428 passed (1 slow), 1 skipped. Zero failures. |
| Doc tests | `cargo test --doc --all-features` | PASS | 46 passed, 0 failed, 74 ignored. |
| Stress tests | `./run-stress-tests.sh 10` | PASS | 100% success, 0 failures across all runs. Parallel: 182/182, 342/342, 179/179, 312/312 (Peak RSS 14 MB). Large payload: 15/15 (Peak RSS 134 MB). |
| CI SQLite upgrade fixture | `.github/workflows/CI.yml` step `Verify SQLite driver upgrade and replay boundary` | PASS | `legacy` (`0.2.1`, SQLite `3.46.0`) and `candidate` (`0.4.0`, SQLite `3.54.1`) formatted and built; candidate nextest 2/2 passed; all 4 phases (`seed`, `resume`, `reject-new`, `finish`) passed with activity calls `1 / 0 / 0 / 0` and drained shutdown. |
| Formal model (TLC) | `(cd docs/formal/durable-handles && TLA2TOOLS_JAR=/workspace/toolchains/tla-tools/tla2tools.jar bash check.sh Replay Control)` | PASS | 57/57 cases matched expected outcomes (`Replay`: 48/48; `Control`: 9/9). |
| Packaged crate compile | `cargo package --no-verify`, extract `duroxide-0.4.0.crate`, `cargo test --all-features --no-run` | PASS | Exit `0`; `cargo package --list` excludes fixture-backed tests and all shipped test binaries compiled cleanly. |
| Spec style linter | `node /ws/shared/skills/blackfinger-writing/scripts/check-spec-style.mjs docs/botdocs/issue-79/p2/*.md` | PASS | 0 findings across all four documents. |

---

## Test Commands and Counts

| Command | Scope | Pass / Fail / Skip |
|---|---|---|
| `cargo nextest run --all-features --test replay_poll_rule_tests` | New `H30` regressions, controls, guard, 7-arm wake suite, and `0.2.1` fixture replay | 10 passed, 0 failed, 0 skipped |
| `cargo nextest run --test replay_poll_rule_tests` | Same target without default features | 10 passed, 0 failed, 0 skipped |
| `cargo nextest run --all-features --test replay_engine_tests --test queue_race_upgrade --test cancellation_corner_cases --test runtime_version_warnings` | Existing replay-engine, version-switch, cancellation, and warning suites | 255 passed, 0 failed, 0 skipped |
| `./run-tests.sh` (pass 1 `--all-features`) | Entire repository test suite with all features | 1,431 passed, 0 failed, 1 skipped |
| `./run-tests.sh` (pass 2 no features) | Entire repository test suite with no default features | 1,428 passed, 0 failed, 1 skipped |
| `cargo test --doc --all-features` | All rustdoc examples | 46 passed, 0 failed, 74 ignored |
| `./run-stress-tests.sh 10` | Release-mode parallel and large-payload SQLite stress harnesses | 5/5 runs 100% (1,030/1,030 completed, 0 failed) |
| CI `Verify SQLite driver upgrade and replay boundary` | `0.2.1` -> `0.4.0` SQLx upgrade and replay boundary | 2/2 candidate tests + 4/4 phases passed |

---

## Review Rounds

| Round | Reviewed head | Verdict | Findings and resolution |
|---|---|---|---|
| Prior attempt R1 | `2d615da7` | `changes_required` (9 findings: 2 blockers, 1 important, 6 minor) | Fixed all 9 in `1c3ca49`: ran all 7 gates; updated `sqlx-upgrade` pin under owner relaxation; restored 2-second timers with queue-before-timer history asserts; aligned `design-spec.md` repro (`#9` breadcrumb and 2 s timer); listed guard/control tests in `test-spec.md`; recorded real `0.2.1` histories; restored full `check.sh` command in formal README; kept old warning-text prefix; updated `docs/durable-futures-internals.md`. |
| Run R1 | `1c3ca497` | `changes_required` (4 findings: 1 blocker, 3 minor) | Fixed all 4 in `1e63e8c`: excluded `tests/replay_poll_rule_tests.rs` in `Cargo.toml` and verified `cargo package` test compile; checked in standalone `duroxide = "=0.2.1"` recorder with SHA-256 verification; matched exact owner approval wording in `design-spec.md`; added `replay_inmemory_wake_every_recorded_command_arm` covering all 7 remaining recorded-command arms. |
| Run R2 | `1e63e8c7` | `approved` (1 minor doc note) | Approved with zero blockers. Closed the single minor note by adding extract and `cargo test --all-features --no-run` lines to the packaged-crate snippet in `test-spec.md`. |

---

## Compatibility

No public API, trait, event variant, serialized wire field, CLI flag, runtime option, or database schema changed.
No existing unit or integration test outside the owner-relaxed `sqlx-upgrade` candidate pin was edited or deleted.

### Rules Relaxed for This Change

| Rule | Why needed | Exact files and lines touched | Owner approval |
|---|---|---|---|
| `existing-test-edit` | Bumping root `Cargo.toml` to `0.4.0` for `REPLAY_POLL_GROUP_SINCE` breaks Cargo path-dependency resolution (`^0.3.0` rejects `0.4.0`) in the CI `sqlx-upgrade` fixture step. | `tests/fixtures/sqlx-upgrade/candidate/Cargo.toml` line 11 (`"0.3.0"` -> `"0.4.0"`); `tests/fixtures/sqlx-upgrade/README.md` line 10 candidate table row (`0.3.0` -> `0.4.0`; line 3 kept unchanged). | Affan Dar, 2026-12-18 16:32 PST (`"Allow it"`), for part `p2` only. |

Verification commands run against merge base `b0764f7a3d36232b20fb199acb88a0a43f88180b`:

```bash
git diff --stat b0764f7a..HEAD
git diff b0764f7a..HEAD -- tests/fixtures/sqlx-upgrade/
```

Exact edited lines in existing test files (only 2 lines total):

1. `tests/fixtures/sqlx-upgrade/candidate/Cargo.toml` line 11:
   - Old: `duroxide = { version = "0.3.0", path = "../../../..", features = ["sqlite"] }`
   - New: `duroxide = { version = "0.4.0", path = "../../../..", features = ["sqlite"] }`
2. `tests/fixtures/sqlx-upgrade/README.md` line 10:
   - Old: `| \`candidate\` | \`0.3.0\` | \`=0.9.1\` | This core checkout |`
   - New: `| \`candidate\` | \`0.4.0\` | \`=0.9.1\` | This core checkout |`

---

## Changelog entry

### Fixed / Changed
- **Replay engine (rule `H30`, `0.4.0+`):** Replay now polls user code at command-group boundaries once all commands from the prior poll match in history. This aligns replay with first-run quiescence poll points and prevents mid-group queue polling divergences (`Nondeterminism` mismatches and silent in-memory flag reordering). Executions started before `0.4.0` retain legacy poll points via `REPLAY_POLL_GROUP_SINCE` (`0.4.0`).

---

## Follow-ups

1. **Before merge:** Merge part `p1` (PR #92, `waldemort/issue-79-p1`) and tag the `0.3.x` fix release before merging part `p2` into `main` (`05-plan.md` section 10).
2. **Stacked parts:** Parts `p3a` (handles inside one execution), `p3b` (rollover carry and owner end), and `p3c` (activity handles and `wait_on_any`) build on `waldemort/issue-79-p2`.
3. **Downstream providers and bindings:** `duroxide-pg`, `duroxide-node`, and `duroxide-python` adopt `0.4.0` in subsequent stacked parts.
