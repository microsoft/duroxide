# Issue 79 Part 2: Test Specification

**Status:** Test plan (`p2`, base `waldemort/issue-79-p1` at `b0764f7a`, PR #92)
**Issue:** `microsoft/duroxide#79` · **Branch:** `waldemort/issue-79-p2`

This plan defines the new regression tests, guard and control tests, expected RED failures before the fix, and the full part gates.
Every regression test compares the values observed by user code, because silent replay divergence raises no engine error.
Both queue tests use a 2-second timer and assert from the recorded history that both `QueueEventDelivered` events precede the first `TimerFired`.

---

## New Regression Tests (`tests/replay_poll_rule_tests.rs`)

| Test | Control(s) | What it proves | Expected failure before fix (RED) |
|---|---|---|---|
| `replay_select2_reverse_queue_creation_keeps_first_run_winner` (port of `case1_replay_poll_order_red`) | `replay_select2_forward_queue_creation_control` | Creating `dequeue_event("B")` before `dequeue_event("A")` and racing `select2(a, b)` when both messages precede `TimerFired` replays the first-run winner (`"a"`). | Fails with `Nondeterminism` schedule mismatch (`CallActivity("GotB")` vs `ActivityScheduled("GotA")`). |
| `replay_flag_read_moves_before_flag_write_after_queue_bind` (port of `silent_flag_a_first_with_replay_red`) | `replay_flag_a_first_no_replay_control`, `replay_flag_b_first_with_replay_control` | `join2` branch 1 awaits `"B"` and sets a flag; branch 2 awaits `"A"` and reads it. With `"A"` created first, both messages buffered before `TimerFired`, and a tail timer forcing replay, user code observes `"seen=true"`. | Completes silently with `"seen=false"` instead of `"seen=true"` (assertion fails). |
| `replay_inmemory_wake_between_matched_actions` | `replay_inmemory_wake_no_replay_control` | With no queues, branch 1 awaits an in-memory flag and schedules `"Woken"`; branch 2 sets the flag and emits a recorded command (`schedule_activity`, or `set_custom_status` + `set_kv_value`). Replay polls after the whole group matches and produces identical values. | Fails on replay with `Nondeterminism` (`"history schedule but no emitted action"`) because legacy replay never polls after matching non-queue commands. |
| `replay_inmemory_wake_every_recorded_command_arm` | `replay_inmemory_wake_no_replay_control` | Exercises every remaining recorded-command arm (`TimerCreated`, `ExternalSubscribed`, `SubOrchestrationScheduled`, `OrchestrationChained`, `CustomStatusUpdated` last, `KeyValueCleared`, `KeyValuesCleared`) as the final command of a group before an in-memory wake. | Each mode fails on replay with `Nondeterminism` (`"history schedule but no emitted action"`) before the fix or if `matched_command = true` is dropped from that arm. |
| `old_execution_keeps_todays_poll_points` | Real `0.2.1` recordings + version-stamp matrix | Replays histories recorded by `tests/fixtures/replay-poll-rule-recorder` (`duroxide = "=0.2.1"`, verified by manifest and source SHA-256). Unmodified `0.2.1` recordings and stamps `< 0.4.0` keep legacy poll points; `0.4.0+` stamps use rule `H30`. | Fails on the `"0.4.0"` / `"0.4.0+build.1"` / `"0.5.0"` group-boundary assertions before the fix, while confirming real `0.2.1` recordings retain legacy outcomes. |

---

## Guard and Control Tests

These tests verify boundary invariants and build metadata; unlike the regression tests above, `skipped_carry_forward_status_does_not_trigger_group_poll` also passes on `b0764f7a`.

| Test | Location | Kind | What it proves |
|---|---|---|---|
| `skipped_carry_forward_status_does_not_trigger_group_poll` | `tests/replay_poll_rule_tests.rs` | Guard (`H30` `skip` branch) | A carry-forward `CustomStatusUpdated` event with empty `emitted_actions` pops nothing and must not trigger a synthetic group-boundary poll (`polls == 1`). Passes on `b0764f7a` because `Legacy` never polls there. |
| `runtime::replay_engine::replay_poll_policy_tests::current_build_covers_the_replay_poll_group_semantic_threshold` | `src/runtime/replay_engine.rs` | Build-threshold control | Verifies `current_build_version() >= REPLAY_POLL_GROUP_SINCE` (`0.4.0`), matching the `RACE_CANCELLATION_FIX_SINCE` control in `src/lib.rs`. Fails on `b0764f7a` (`0.3.0 < 0.4.0`). |

---

## Reproducing the `0.2.1` Recording

```bash
CARGO_TARGET_DIR=/tmp/replay-poll-rule-recorder-target \
  cargo run --manifest-path tests/fixtures/replay-poll-rule-recorder/Cargo.toml \
  -- tests/fixtures/replay_poll_rule_0_2_1.json
```

---

## Targeted Test Commands

Run inside `/workspace/tasks/duroxide-issue-79-p2` on `pse-devws7` with ambient `PG*` and `AZURE_*` variables unset:

```bash
source /workspace/env.sh
export CARGO_HOME=/workspace/toolchains/dx/cargo RUSTUP_HOME=/workspace/toolchains/dx/rustup PATH=/workspace/toolchains/dx/cargo/bin:$PATH
unset PGHOST PGPORT PGUSER PGPASSWORD PGDATABASE PGSSLMODE AZURE_CLIENT_ID AZURE_TENANT_ID AZURE_FEDERATED_TOKEN_FILE

# 1. New regression and guard tests
cargo nextest run --all-features --test replay_poll_rule_tests

# 2. Existing replay-engine, version-switch, and warning suites
cargo nextest run --all-features --test replay_engine_tests --test queue_race_upgrade --test cancellation_corner_cases --test runtime_version_warnings

# 3. Packaged-crate source test compilation check
pkg_tmp="$(mktemp -d)"
CARGO_TARGET_DIR="$pkg_tmp/pkg-target" cargo package --allow-dirty --no-verify
tar -xzf "$pkg_tmp/pkg-target/package/duroxide-0.4.0.crate" -C "$pkg_tmp"
(cd "$pkg_tmp/duroxide-0.4.0" && CARGO_TARGET_DIR="$pkg_tmp/test-target" cargo test --all-features --no-run)
rm -rf "$pkg_tmp"
```

---

## Part Gates (Full Local Suite, CI Upgrade Fixture, and Formal Model)

| Gate | Exact command | Pass condition |
|---|---|---|
| Format | `cargo fmt --all --check` | Exit code `0`, zero diffs. |
| Lint | `cargo clippy --all-targets --all-features -- -D warnings` | Exit code `0`, zero warnings. |
| Full test suite | `./run-tests.sh` | Both `--all-features` and no-features nextest passes succeed with zero failures. |
| Doc tests | `cargo test --doc --all-features` | Exit code `0`, zero failures. |
| Stress tests | `./run-stress-tests.sh 10` | Exit code `0`, zero failures. |
| CI SQLite upgrade fixture | `.github/workflows/CI.yml` step `Verify SQLite driver upgrade and replay boundary` | `legacy` (`0.2.1`) and `candidate` (`0.4.0`) format, build, pass candidate nextest (2/2), and pass all 4 phases (`seed`, `resume`, `reject-new`, `finish`) with activity calls `1 / 0 / 0 / 0`. |
| Packaged crate compile | `cargo package --allow-dirty --no-verify` + extract + `cargo test --all-features --no-run` | Exit code `0`; extracted crate compiles every shipped test target with no missing fixture error. |
| Formal model (TLC) | `(cd docs/formal/durable-handles && TLA2TOOLS_JAR=/workspace/toolchains/tla-tools/tla2tools.jar bash check.sh Replay Control)` | Exit code `0`; all 48 `Replay` cases and all 9 `Control` cases match expected outcomes. |
