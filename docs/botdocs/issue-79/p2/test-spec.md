# Issue 79 Part 2: Test Specification

**Status:** Test plan (`p2`, base `waldemort/issue-79-p1` at `b0764f7a`, PR #92)
**Issue:** `microsoft/duroxide#79` · **Branch:** `waldemort/issue-79-p2`

This plan defines the new regression tests, their controls, expected RED failures before the fix, and the existing test suites covering the replay engine.
Every regression test compares the values observed by user code, because silent replay divergence raises no engine error.

---

## New Regression Tests (`tests/replay_poll_rule_tests.rs`)

| Test | Control(s) | What it proves | Expected failure before fix (RED) |
|---|---|---|---|
| `replay_select2_reverse_queue_creation_keeps_first_run_winner` (port of `case1_replay_poll_order_red`) | `replay_select2_forward_queue_creation_control` | Creating `dequeue_event("B")` before `dequeue_event("A")` and racing `select2(a, b)` when both messages are buffered replays the first-run winner (`"a"`). | Fails with `Nondeterminism` schedule mismatch (`CallActivity("GotB")` vs `ActivityScheduled("GotA")`). |
| `replay_flag_read_moves_before_flag_write_after_queue_bind` (port of `silent_flag_a_first_with_replay_red`) | `replay_flag_a_first_no_replay_control`, `replay_flag_b_first_with_replay_control` | `join2` branch 1 awaits `"B"` and sets a flag; branch 2 awaits `"A"` and reads it. With `"A"` created first and a tail timer forcing replay, user code still observes `"seen=true"`. | Completes silently with `"seen=false"` instead of `"seen=true"` (assertion fails). |
| `replay_inmemory_wake_between_matched_actions` | `replay_inmemory_wake_no_replay_control` | With no queues, branch 1 awaits an in-memory flag and schedules `"Woken"`; branch 2 sets the flag and emits a recorded command (`schedule_activity` and a second variant with `set_custom_status` + `set_kv_value`). Replay polls after the whole group matches and produces identical values. | Fails on replay with `Nondeterminism` (`"history schedule but no emitted action"`) because legacy replay never polls after matching non-queue commands. |
| `old_execution_keeps_todays_poll_points` | N/A (pins legacy compatibility) | Pre-`0.4.0` start stamps (`"0.2.1"`, `"0.3.0"`, `"0.4.0-rc.1"`, `""`) keep legacy poll points. Stamps `"0.4.0"` and `"0.4.0+build"` use group-boundary polling. Modeled on `tests/queue_race_upgrade.rs`. | Fails on the `"0.4.0"` / `"0.4.0+build"` group-boundary assertion before the fix, while confirming pre-`0.4.0` histories retain legacy outcomes. |

---

## Targeted Test Commands

Run inside `/workspace/tasks/duroxide-issue-79-p2` on `pse-devws7` with ambient `PG*` and `AZURE_*` variables unset:

```bash
source /workspace/env.sh
export CARGO_HOME=/workspace/toolchains/dx/cargo RUSTUP_HOME=/workspace/toolchains/dx/rustup PATH=/workspace/toolchains/dx/cargo/bin:$PATH
unset PGHOST PGPORT PGUSER PGPASSWORD PGDATABASE PGSSLMODE AZURE_CLIENT_ID AZURE_TENANT_ID AZURE_FEDERATED_TOKEN_FILE

# 1. New regression tests (RED before fix, GREEN after fix)
cargo nextest run --all-features --test replay_poll_rule_tests

# 2. Existing replay-engine and version-switch suites
cargo nextest run --all-features --test replay_engine_tests --test queue_race_upgrade --test cancellation_corner_cases
```

---

## Part Gates (Full Local Suite & Formal Model)

| Gate | Exact command | Pass condition |
|---|---|---|
| Format | `cargo fmt --all --check` | Exit code `0`, zero diffs. |
| Lint | `cargo clippy --all-targets --all-features -- -D warnings` | Exit code `0`, zero warnings. |
| Full test suite | `./run-tests.sh` | Both `--all-features` and no-features nextest passes succeed with zero failures and zero edited existing tests. |
| Doc tests | `cargo test --doc --all-features` | Exit code `0`, zero failures. |
| Stress tests | `./run-stress-tests.sh 10` | Exit code `0`, zero failures. |
| Formal model (TLC) | `(cd docs/formal/durable-handles && TLA2TOOLS_JAR=/workspace/toolchains/tla-tools/tla2tools.jar bash check.sh Replay Control)` | Exit code `0`; all 48 `Replay` cases and all 9 `Control` cases match expected outcomes. |
