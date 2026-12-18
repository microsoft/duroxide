# Issue 79 Part 2: Implementation Specification

**Status:** Implementation plan (`p2`, base `waldemort/issue-79-p1` at `b0764f7a`, PR #92)
**Issue:** `microsoft/duroxide#79` · **Branch:** `waldemort/issue-79-p2`

This document lists the exact files, symbols, and ordered steps for part `p2`.
Changes stay minimal, additive, and verified with failing tests before product code edits.

---

## File Ownership

| File | Change |
|---|---|
| `Cargo.toml` | Bump crate version from `0.3.0` to `0.4.0` so the existing suite runs under rule `H30`. |
| `RELEASE_POLICY.md` | Reserve version `0.4.0` for the execution-pinned replay poll-group cutover (`H30`) and durable-handles series, following the `0.1.31` paragraph. |
| `src/runtime/replay_engine.rs` | Add `REPLAY_POLL_GROUP_SINCE` (`0.4.0`), `ReplayPollPolicy` (`Legacy` / `GroupBoundary`), version resolution from `working_history[0].duroxide_version`, group-boundary `must_poll` handling in `apply_history_event`, unit test on build version threshold, and `TLA+:` annotations. |
| `docs/formal/durable-handles/SOURCE-MAP.md` | New file mapping `HandleReplay.tla` poll-rule actions (`Iter`, `MatchNext`, `ComplNext`, `Quies`, `EndTurn`) to `src/runtime/replay_engine.rs` symbols and line ranges at HEAD. |
| `docs/formal/durable-handles/README.md` | Update scope note for part `p2` and record the fresh `Replay` (48) and `Control` (9) TLC verification counts. |
| `tests/replay_poll_rule_tests.rs` | New test file implementing the required regression tests, controls, non-schedule command group test, and legacy-version replay test. |
| `docs/botdocs/issue-79/p2/*` | Design, implementation, test, and (at publish) implementation report documents. |

---

## Ordered Implementation Steps

| Step | Focus | Key outputs |
|---:|---|---|
| 1 | Specification docs | Commit `design-spec.md`, `impl-spec.md`, and `test-spec.md` under `docs/botdocs/issue-79/p2/`. |
| 2 | RED tests | Add `tests/replay_poll_rule_tests.rs` and confirm every regression test fails for the documented reason before product changes. |
| 3 | Version switch & `H30` | Update `Cargo.toml`, `RELEASE_POLICY.md`, and `src/runtime/replay_engine.rs` with `REPLAY_POLL_GROUP_SINCE`, `ReplayPollPolicy`, and `TLA+:` comments. |
| 4 | Targeted GREEN tests | Run `tests/replay_poll_rule_tests.rs` and replay-engine/upgrade suites until all pass. |
| 5 | Formal model check | Author `docs/formal/durable-handles/SOURCE-MAP.md`, update `README.md`, and run `bash check.sh Replay Control` with pinned TLC. |
| 6 | Full verification | Run `cargo fmt --all --check`, `cargo clippy --all-targets --all-features -- -D warnings`, `./run-tests.sh`, `cargo test --doc --all-features`, and `./run-stress-tests.sh 10`. |

---

## Detailed Code Changes

### `src/runtime/replay_engine.rs`

1. **Threshold constant and policy enum:**
   - Add `pub(crate) const REPLAY_POLL_GROUP_SINCE: semver::Version = semver::Version::new(0, 4, 0);` next to `RACE_CANCELLATION_FIX_SINCE`.
   - Add a private `#[derive(Debug, Clone, Copy, PartialEq, Eq)] enum ReplayPollPolicy { Legacy, GroupBoundary }`.

2. **Execution-pinned policy selection in `execute_orchestration`:**
   - Parse `working_history[0].duroxide_version` once.
   - On `Err(error)`, emit one `warn!` containing `"Invalid pinned version"` (preserving existing log assertions) and select `Legacy` for both `race_cancellation_policy` and `replay_poll_policy`.
   - Select `ReplayPollPolicy::GroupBoundary` when `version >= REPLAY_POLL_GROUP_SINCE`, otherwise `ReplayPollPolicy::Legacy`.

3. **Group-boundary polling in `apply_history_event`:**
   - Pass `replay_poll_policy: ReplayPollPolicy` into `apply_history_event`.
   - Track `let mut matched_command = false;` across all recorded-command arms:
     - `CustomStatusUpdated`, `KeyValueSet`, `KeyValuesCleared`: set `matched_command = true` only inside `if let Some((_, action)) = emitted_actions.pop_front()`.
     - `KeyValueCleared`: set `matched_command = true` when either the leading-run `remove(index)` or the fallback `pop_front()` consumes an action.
     - `ActivityScheduled`, `TimerCreated`, `ExternalSubscribed`, `QueueSubscribed`, `ExternalSubscribed2` (`cfg`), `SubOrchestrationScheduled`, `OrchestrationChained`: set `matched_command = true`.
   - In `QueueSubscribed`: set `*must_poll = true;` only when `replay_poll_policy == ReplayPollPolicy::Legacy`.
   - After the `match &event.kind` block:
     ```rust
     if matched_command
         && replay_poll_policy == ReplayPollPolicy::GroupBoundary
         && emitted_actions.is_empty()
     {
         *must_poll = true;
     }
     ```
   - Leave completion events, `OrchestrationStarted`, cancellation breadcrumbs, terminal events, and `MAX_QUIESCENCE_ITERATIONS = 100` unchanged.

4. **`TLA+:` annotations:**
   - Annotate the replay loop (`Iter`), `apply_history_event` command-matching and policy switch (`MatchNext`), completion delivery (`ComplNext`), and post-loop `convert_emitted_actions` / `run_quiescence_loop` (`Quies`, `EndTurn`) with `// TLA+: docs/formal/durable-handles/HandleReplay.tla <Action>`.

5. **Unit test for build version threshold:**
   - Add a `#[cfg(test)]` check verifying `crate::providers::current_build_version() >= REPLAY_POLL_GROUP_SINCE`, matching `current_build_covers_the_queue_cancellation_semantic_threshold` in `src/lib.rs`.

### `Cargo.toml` and `RELEASE_POLICY.md`

- Set `version = "0.4.0"` in `Cargo.toml`.
- Add a reservation paragraph in `RELEASE_POLICY.md` for `0.4.0`.
  State that `0.4.0` carries the replay poll-group cutover (`H30`) and durable-handles series, while `0.3.x` carries part `p1` fixes only.

### `docs/formal/durable-handles/SOURCE-MAP.md` and `README.md`

- Create `SOURCE-MAP.md` mapping `HandleReplay.tla` actions (`Iter`, `MatchNext`, `ComplNext`, `Quies`, `EndTurn`) to `src/runtime/replay_engine.rs` symbols and lines.
  Note that handle-only actions ship in parts `p3a`–`p3c`.
- Run `(cd docs/formal/durable-handles && TLA2TOOLS_JAR=/workspace/toolchains/tla-tools/tla2tools.jar bash check.sh Replay Control)` and update `README.md` with the verified counts (`48/48` Replay, `9/9` Control).
