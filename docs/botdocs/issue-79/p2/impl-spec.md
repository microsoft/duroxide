# Issue 79 Part 2: Implementation Specification

**Status:** Implementation plan (`p2`, base `waldemort/issue-79-p1` at `b0764f7a`, PR #92)
**Issue:** `microsoft/duroxide#79` · **Branch:** `waldemort/issue-79-p2`

This document lists the exact files, symbols, and ordered steps for part `p2`.
Changes stay minimal, additive, and verified with failing tests before product code edits.

---

## File Ownership

| File | Change |
|---|---|
| `Cargo.toml` | Bump crate version from `0.3.0` to `0.4.0` and add `"tests/replay_poll_rule_tests.rs"` to `package.exclude` (matching `tests/queue_race_upgrade.rs`). |
| `RELEASE_POLICY.md` | Reserve version `0.4.0` for the execution-pinned replay poll-group cutover (`H30`) and durable-handles series, following the `0.1.31` paragraph. |
| `src/runtime/replay_engine.rs` | Add `REPLAY_POLL_GROUP_SINCE` (`0.4.0`), `ReplayPollPolicy`, and version resolution from the start event (keeping the old warning prefix). Apply group-boundary `must_poll`, add `TLA+:` annotations, and add a threshold unit test. |
| `docs/durable-futures-internals.md` | Update replay loop pseudocode and Key Invariant 3 to describe group-boundary polling (`H30`, `0.4.0+`) alongside legacy pre-`0.4.0` behavior. |
| `docs/formal/durable-handles/SOURCE-MAP.md` | New file mapping `HandleReplay.tla` poll-rule actions (`Iter`, `MatchNext`, `ComplNext`, `Quies`, `EndTurn`) to `src/runtime/replay_engine.rs` symbols and line ranges at HEAD. |
| `docs/formal/durable-handles/README.md` | Update scope note for part `p2`, record fresh `Replay` (48) and `Control` (9) TLC counts, keep full `check.sh` command, and add the `p2` subset command. |
| `tests/replay_poll_rule_tests.rs` | New test file with regression tests (2-second timers, history preconditions), every recorded-command arm wake test, guard test, and SHA-256-verified `0.2.1` recording replay test. |
| `tests/fixtures/replay_poll_rule_0_2_1.json` | New fixture holding real `SilentFlag` and `Case1Orch` histories recorded by published `duroxide 0.2.1` with recorder SHA-256 provenance. |
| `tests/fixtures/replay-poll-rule-recorder/` | Standalone fixture crate pinning `duroxide = "=0.2.1"` that reproduces `tests/fixtures/replay_poll_rule_0_2_1.json`. |
| `tests/fixtures/sqlx-upgrade/candidate/Cargo.toml` | Relaxed edit (`existing-test-edit`): update line 11 path dependency pin from `version = "0.3.0"` to `version = "0.4.0"`. |
| `tests/fixtures/sqlx-upgrade/README.md` | Relaxed edit (`existing-test-edit`): update line 10 candidate row core version from `0.3.0` to `0.4.0` (keep line 3 unchanged). |
| `docs/botdocs/issue-79/p2/*` | Design, implementation, test, and (at publish) implementation report documents. |

---

## Ordered Implementation Steps

| Step | Focus | Key outputs |
|---:|---|---|
| 1 | Specification docs | Commit `design-spec.md`, `impl-spec.md`, and `test-spec.md` under `docs/botdocs/issue-79/p2/`. |
| 2 | RED tests | Add `tests/replay_poll_rule_tests.rs` and confirm every regression test fails for the documented reason before product changes. |
| 3 | Version switch & `H30` | Update `Cargo.toml`, `RELEASE_POLICY.md`, `src/runtime/replay_engine.rs`, `docs/durable-futures-internals.md`, and the relaxed `sqlx-upgrade` candidate pin. |
| 4 | Real `0.2.1` fixture & GREEN tests | Add `tests/fixtures/replay-poll-rule-recorder/`, record `tests/fixtures/replay_poll_rule_0_2_1.json` with SHA-256 provenance, and run targeted tests. |
| 5 | Formal model check | Maintain `docs/formal/durable-handles/SOURCE-MAP.md`, update `README.md`, and run `bash check.sh Replay Control` with pinned TLC. |
| 6 | Full verification | Run `cargo fmt --all --check`, `cargo clippy --all-targets --all-features -- -D warnings`, `./run-tests.sh`, `cargo test --doc --all-features`, `./run-stress-tests.sh 10`, CI `sqlx-upgrade`, and `cargo package` test build. |

---

## Detailed Code Changes

### `src/runtime/replay_engine.rs`

1. **Threshold constant and policy enum:**
   - Add `pub(crate) const REPLAY_POLL_GROUP_SINCE: semver::Version = semver::Version::new(0, 4, 0);` next to `RACE_CANCELLATION_FIX_SINCE`.
   - Add a private `#[derive(Debug, Clone, Copy, PartialEq, Eq)] enum ReplayPollPolicy { Legacy, GroupBoundary }`.

2. **Execution-pinned policy selection in `execute_orchestration`:**
   - Parse `working_history[0].duroxide_version` once.
   - On `Err(error)`, emit one `warn!` keeping the existing full prefix `"Invalid pinned version; retaining legacy race cancellation semantics (and legacy replay poll policy)"` and select `Legacy` for both policies.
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

### `Cargo.toml`, `RELEASE_POLICY.md`, and Relaxed Fixture Pin

- Set `version = "0.4.0"` and add `"tests/replay_poll_rule_tests.rs"` to `package.exclude` in `Cargo.toml`.
- Add a reservation paragraph in `RELEASE_POLICY.md` for `0.4.0`.
  State that `0.4.0` carries the replay poll-group cutover (`H30`) and durable-handles series, while `0.3.x` carries part `p1` fixes only.
- Under owner relaxation `existing-test-edit`, update only `tests/fixtures/sqlx-upgrade/candidate/Cargo.toml` line 11 (`"0.3.0"` -> `"0.4.0"`) and `tests/fixtures/sqlx-upgrade/README.md` line 10 (`0.3.0` -> `0.4.0`).

### `docs/formal/durable-handles/SOURCE-MAP.md` and `README.md`

- Maintain `SOURCE-MAP.md` mapping `HandleReplay.tla` actions (`Iter`, `MatchNext`, `ComplNext`, `Quies`, `EndTurn`) to `src/runtime/replay_engine.rs` symbols and lines.
  Note that handle-only actions ship in parts `p3a`–`p3c`.
- Keep the full four-suite `check.sh` command in `README.md`, add the part `p2` subset command, and record the verified counts (`48/48` Replay, `9/9` Control).
