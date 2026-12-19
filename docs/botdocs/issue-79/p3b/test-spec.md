# Issue 79 Part 3b: Test Specification

**Status:** Test plan (`p3b`, stacked on `waldemort/issue-79-p3a` at `75db3075`)  
**Issue:** `microsoft/duroxide#79` · **Branch:** `waldemort/issue-79-p3b`

Every new regression test below fails before its corresponding `p3b` implementation step and passes afterward.
All pod runs unset `PG*` and `AZURE_*` variables before running Cargo.

---

## 1. New Regression Tests by Rule

| Rule | File | Test name | What it verifies |
|---|---|---|---|
| `H3`, `H18`, `H19` | `tests/handle_rollover_tests.rs` | `rollover_carries_every_live_record` | Running, `CancelRequested`, and untaken `Settled` handles survive `continue_as_new` with exact state and result. |
| `H19` | `tests/handle_rollover_tests.rs` | `reply_in_rollover_batch_is_carried_settled` | A child reply admitted in the rollover batch that user code never polls is carried as `Settled` into `E2`. |
| `H18` | `tests/handle_rollover_tests.rs` | `owned_child_rollover_during_owner_rollover_settles_record` | An owned child that itself rolls over while the owner rolls over still echoes `(seed, wire_id)` and settles `E2`'s carried record. |
| `H20` | `tests/handle_rollover_tests.rs` | `rollover_above_either_carry_cap_fails_owner` | 256 records roll over cleanly; 257 fail the owner and cancel earlier running children; an encoded list above 1 MiB fails the owner too. |
| `H22`, `H24` | `tests/handle_rollover_tests.rs` | `owner_end_cancels_running_children_and_drops_results` | Complete, fail, and cancel each cancel running carried and current-execution owned children; settled children get no cancel and their untaken results are dropped. |
| `H23` | `tests/handle_rollover_tests.rs` | `owner_as_child_replies_on_size_limit_failure` | An owner that is itself a child fails on size limit, cancels its running owned children, and replies `SubOrchFailed` to its parent. |
| `H23` | `tests/handle_rollover_tests.rs` | `owner_as_child_replies_on_rollover_above_carry_cap` | An owner-child exceeding the carry cap cancels its running owned children and replies `SubOrchFailed` to its parent. |
| `H23` | `tests/handle_rollover_tests.rs` | `owner_as_child_replies_on_fallback_commit` | A permanent ack failure triggers fallback commit. It cancels earlier running owned children (including carried ones on `E2` first turn) and sends `SubOrchFailed` to its parent. |
| `H23` | `tests/handle_rollover_tests.rs` | `poisoned_owner_cancels_running_owned_children` | A poisoned owner cancels running owned children (both on normal turn and poisoned first turn of `E2` with `ContinueAsNew`) and pins `pinned_duroxide_version` when writing `OrchestrationStarted`. |
| `H23` | `tests/handle_rollover_tests.rs` | `poisoned_successor_without_rollover_item_has_no_carry` | A poisoned first turn of `E2` without `ContinueAsNew` writes `carried_handles: None` on `E2` and cancels `E1`'s running owned children. |
| `H15`, `H23` | `tests/handle_rollover_tests.rs` | `release_then_size_limit_failure_still_cancels_child` | Releasing a running child and then failing on a size limit drops turn messages, yet the limit-failure commit still sends `CancelInstance`. |
| `H26` | `tests/handle_rollover_tests.rs` | `reply_from_earlier_owner_lifetime_is_dropped` | Deleting and recreating the owner produces a new seed; a late reply from the earlier lifetime is dropped at `warn` and counted, never failing or settling the new owner. |
| `H32` | `tests/handle_rollover_tests.rs` | `reply_in_v021_shape_settles_record` | A child reply deserialized from `v0.2.1` JSON shape settles a carried or live handle record. |
| `H32` | `tests/handle_rollover_tests.rs` | `old_version_range_does_not_fetch_owner_with_records` | A worker configured with `<= 0.3.x` `supported_replay_versions` cannot fetch a `0.4.0` owner carrying handles. |
| `H32` | `tests/handle_rollover_tests.rs` | `rollover_of_old_pinned_execution_is_pinned_by_its_starter` | Rolling over an old-pinned execution lets a `0.4.0` worker pin `E2` to `0.4.0`, enabling handle calls in `E2`. |
| `H33` | `tests/handle_rollover_tests.rs` | `explicit_child_id_of_handle_form_is_refused` | Explicit child id `{owner}::sub::h{seed}_{exec}_{pos}` resolves immediately to `Err` in `0.4.0` executions and schedules no child; pre-`0.4.0` executions keep legacy behavior. |
| `H35` | `tests/handle_rollover_tests.rs` | `rollover_records_carry_metrics` | Each confirmed rollover carrying `>= 1` records emits one sample to all 4 carry histograms; carrying 0 records emits none. |
| `H36` | `tests/handle_rollover_tests.rs` | `carry_above_warning_limit_logs_and_counts` | 129 carried records log exactly 1 `warn` naming the 5 oldest handles; 128 emit none; custom `handle_carry_warn_records` and `handle_carry_warn_bytes` overrides each emit 1 `warn` and increment `duroxide_handle_carry_warnings_total`. |
| `H36` | `tests/handle_rollover_tests.rs` | `carry_cap_failure_logs_error_with_oldest_handles` | Exceeding a carry cap logs 1 `error` naming the 5 oldest handles, increments `duroxide_handle_carry_cap_failures_total`, and leaves `duroxide_handle_detached_total` at 0. |
| `H37` | `tests/handle_rollover_tests.rs` | `owner_end_logs_and_counts_untaken_results_and_cancels` | Owner end logs 1 `info` line with both counts and increments `duroxide_handle_untaken_dropped_total` and `duroxide_handle_owner_end_cancels_total`; quiet when both are zero. |
| `H35`–`H37`, `H26` | `tests/handle_rollover_tests.rs` | `live_runtime_emits_post_ack_handle_metrics` | Live end-to-end runtime run inside a local recorder asserts all 4 carry histograms and all post-ack counters (including `duroxide_handle_unmatched_replies_total`). |
| `H34` | `tests/handle_serde_tests.rs` | `carried_handles_round_trip_and_omit_when_empty` | `OrchestrationStarted` and `WorkItem::ContinueAsNew` omit `carried_handles` when `None`, decode legacy JSON without the field, and round-trip populated carried lists. |
| `H3`, `H15`, `H18`, `H22`, `H26` | `src/provider_validation/handles.rs` & `tests/sqlite_provider_validations.rs` | 5 provider validation tests | Round-trip of handle events and `carried_handles`, rollover result survival, release cancel + late-reply drop, owner-end cancel of carried children, and unmatched reply drop. |
| `H32` (mixed fleet) | `tests/fixtures/mixed-fleet-handles/run.sh` | `old_worker_runs_owned_child_and_record_settles`, `old_worker_drops_handle_reply_for_recreated_owner`, `old_worker_child_size_limit_failure_settles_record` | Separate `0.3.0`, `p1` (`b0764f7a`), and `candidate` executables sharing SQLite files prove mixed-fleet interoperability. |

---

## 2. Targeted Commands While Developing

Run on `pse-devws7` in `/workspace/tasks/duroxide-issue-79-p3b`:

```bash
source /workspace/env.sh
export CARGO_HOME=/workspace/toolchains/dx/cargo RUSTUP_HOME=/workspace/toolchains/dx/rustup PATH=/workspace/toolchains/dx/cargo/bin:$PATH
unset PGHOST PGPORT PGUSER PGPASSWORD PGDATABASE PGSSLMODE AZURE_CLIENT_ID AZURE_TENANT_ID AZURE_FEDERATED_TOKEN_FILE

cargo nextest run --all-features --lib handles
cargo nextest run --all-features --test handle_serde_tests --test handle_tests --test handle_rollover_tests --test replay_engine_tests
cargo nextest run --all-features --test sqlite_provider_validations -E 'test(/handle/)'
cargo nextest run --all-features --test limit_and_fallback_reply_tests --test poison_disposition_tests --test instance_id_validation_tests
cargo nextest run --all-features --test scenarios -E 'test(/suborch_id_collision/)'
bash tests/fixtures/mixed-fleet-handles/run.sh
```

---

## 3. Existing Test Suites Covering Touched Code

| Suite / File | Coverage |
|---|---|
| `tests/handle_tests.rs` | Single-execution handle lifecycle (`p3a`), including updated `detach_then_rollover_in_one_turn_starts_child_once` |
| `tests/handle_serde_tests.rs` | Wire compatibility (`H34`) for events and work items |
| `tests/replay_engine_tests.rs` | Replay engine, `prep_completions`, and handle command replay |
| `tests/limit_and_fallback_reply_tests.rs` | Size-limit failures and fallback commit cleanup |
| `tests/poison_disposition_tests.rs` | Poison handling, poison metrics, and `MetricsSnapshot` literal compatibility |
| `tests/instance_id_validation_tests.rs` | Existing explicit child id and root id validation rules |
| `tests/scenarios/suborch_id_collision.rs` | Ordinary child rollover drop (`H21`) and child id collision handling |
| `tests/sqlite_provider_validations.rs` | Full SQLite provider contract validation |

---

## 4. Publish Gates (Final Merged Head)

1. `cargo fmt --all --check`
2. `cargo clippy --all-targets --all-features -- -D warnings`
3. `./run-tests.sh`
4. `cargo test --doc --all-features`
5. `./run-stress-tests.sh 10`
6. CI step `Verify SQLite driver upgrade and replay boundary` from `.github/workflows/CI.yml`
7. `bash tests/fixtures/mixed-fleet-handles/run.sh` (all 3 `H32` mixed-fleet tests pass)
8. `(cd docs/formal/durable-handles && TLA2TOOLS_JAR=/workspace/toolchains/tla-tools/tla2tools.jar bash check.sh Protocol Replay Control Review)`
