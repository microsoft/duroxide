# Issue 79 Part 3a: Test Specification

**Status:** Test specification (`p3a`, stacked on `waldemort/issue-79-p2` at `61997d17`)
**Issue:** `microsoft/duroxide#79` · **Branch:** `waldemort/issue-79-p3a`

---

## 1. TDD Discipline

Every task starts with its failing test written and run before the corresponding product code is added.
Each new test uses the exact test name from `05-plan.md` section 6.
The suite covers rules `H1` to `H17`, `H25` to `H29`, `H31`, `H34`, and the kind interface.

---

## 2. New Test Files and Rule Coverage

| Test file | Task and rules | Test functions |
|---|---|---|
| `tests/handle_serde_tests.rs` | Task 1 (`H34`) | `new_fields_round_trip_with_todays_shapes`, `orchestration_without_handles_writes_todays_history_and_messages` |
| `src/runtime/handles.rs` (`#[cfg(test)]`) | Tasks 1 and 2 (Kind interface, `H2`) | `handle_id_and_wire_round_trip`, `draw_handle_seed_has_62_uniform_random_bits`, `out_of_range_wire_numbers_are_rejected`, `reply_never_settles_a_record_of_another_kind` |
| `tests/replay_engine/handles.rs` | Task 2 (`H31`, `LimitReached`) | `detach_in_old_execution_returns_unsupported`, `late_detach_in_old_execution_keeps_todays_drop_rule`, `detach_with_execution_id_at_limit_returns_limit_reached` |
| `tests/handle_tests.rs` | Task 2 (`H2`) | `handle_id_is_fixed_and_differs_per_owner_lifetime`, `id_seed_is_drawn_at_first_detach_and_read_back`, `refused_detach_takes_no_seed_and_no_position`, `cancel_and_reply_of_old_lifetime_never_reach_new_child` |
| `tests/handle_tests.rs` | Task 3 (`H1`, `H3` to `H6`, `H8`) | `export_supervisor_survives_timer_race_reports_status_and_takes_once`, `two_waits_on_new_handle_pend_then_both_finish`, `detach_works_on_plain_typed_and_versioned_calls`, `detach_sends_one_start_and_no_cancel`, `detach_after_pending_await_returns_already_started`, `detach_after_ready_await_still_works`, `detach_refuses_explicit_id_and_unsupported_kind_and_starts_nothing`, `detach_then_rollover_in_one_turn_starts_child_once`, `dropped_wait_writes_nothing_and_cancels_nothing`, `wait_fails_unknown_after_release_take_or_foreign_handle` |
| `tests/handle_tests.rs` and `tests/replay_engine/handles.rs` | Task 4 (`H7`, `H11`, `H25` to `H27`) | `wait_on_failed_child_yields_claim_and_take_returns_failure`, `owned_child_system_failure_does_not_end_parked_owner`, `handles_same_event_id_two_executions_both_outcomes_arrive`, `handle_reply_and_ordinary_reply_never_cross`, `late_reply_of_released_child_never_settles_a_later_child`, `unmatched_handle_reply_is_dropped_and_counted`, `reply_from_earlier_owner_lifetime_is_dropped`, `handle_reply_in_old_execution_is_dropped`, `handle_reply_is_tested_before_execution_and_kind`, `handle_reply_with_numbers_out_of_range_is_dropped`, `terminal_child_second_reply_overwrites_first_outcome` |
| `tests/handle_tests.rs` | Task 5 (`H9` to `H13`) | `take_returns_payload_unchanged`, `take_twice_returns_unknown_and_one_release_event`, `typed_take_separates_failed_from_decode`, `failed_typed_decode_then_raw_take_returns_payload`, `claim_dropped_in_join_is_carried_with_result` |
| `tests/handle_tests.rs` | Task 6 (`H4`, `H8`, `H14` to `H17`) | `detach_release_return_sends_no_start_and_no_cancel`, `cancel_handle_keeps_record_until_reply`, `release_handle_cancels_child_and_drops_late_reply`, `cancel_after_unseen_reply_keeps_result` |
| `tests/replay_engine/handles.rs` | Task 7 (`H28`, `H29`, `H34`) | `replay_select_wait_release_returns_same_values`, `removed_release_fails_replay_and_moved_wait_does_not`, `changed_detach_take_or_cancel_fails_replay`, `early_return_with_unmatched_commands_fails_replay`, `early_return_ordinary_and_pre_040_keep_todays_behavior`, `moved_detach_inside_poll_writes_same_history`, `early_wait_sees_no_later_event_of_the_history` |

---

## 3. Existing Test Suites Covering Touched Code

| Existing test suite | Coverage |
|---|---|
| `tests/replay_engine_tests.rs` (includes `tests/replay_engine/handles.rs`) | Replay loop, action matching, nondeterminism, cancellation breadcrumbs, sub-orchestrations. |
| `tests/replay_poll_rule_tests.rs` | Group-boundary poll rule (`H30`) and `0.2.1` legacy compatibility. |
| `tests/cancellation_tests.rs` and `tests/cancellation_corner_cases.rs` | Ordinary sub-orchestration and activity drop cancellation unchanged (`H34`). |
| `tests/scenarios/suborch_id_collision.rs` | Ordinary child id generation and collision handling unchanged (`H34`). |
| `tests/sqlite_provider_validations.rs` | SQLite event persistence and provider contracts. |
| `tests/tag_serde_tests.rs` and `tests/parent_execution_id_serde_tests.rs` | Existing event and work-item wire compatibility. |

---

## 4. Exact Commands

All commands run on `pse-devws7` in `/workspace/tasks/duroxide-issue-79-p3a` with `source /workspace/env.sh`, Rust `1.97.1` on `PATH`, and ambient `PG*` and `AZURE_*` unset.

### Targeted commands during development

```bash
cargo nextest run --all-features --test handle_serde_tests
cargo nextest run --all-features --test handle_tests
cargo nextest run --all-features --test replay_engine_tests
cargo nextest run --all-features --lib handles
cargo nextest run --all-features --test replay_poll_rule_tests --test cancellation_tests --test cancellation_corner_cases --test scenarios --test sqlite_provider_validations
```

### Publish gates (Gate F1 and Gate F4)

```bash
cargo fmt --all --check
cargo clippy --all-targets --all-features -- -D warnings
./run-tests.sh
cargo test --doc --all-features
./run-stress-tests.sh 10
# CI step 'Verify SQLite driver upgrade and replay boundary' from .github/workflows/CI.yml
(cd docs/formal/durable-handles && TLA2TOOLS_JAR=/workspace/toolchains/tla-tools/tla2tools.jar bash check.sh Protocol Replay Control Review)
```
