# Issue 79 Part 3b: Rollover Carry, Owner End, Mixed Fleets, and Observability

**Status:** Design specification (`p3b`, stacked on `waldemort/issue-79-p3a` at `75db3075`, PR #94)  
**Issue:** `microsoft/duroxide#79` · **Branch:** `waldemort/issue-79-p3b` · **Owner:** `@affandar`

---

## (a) Summary

Part `p3a` added single-execution durable handles, leaving two gaps: handles are lost across `continue_as_new`, and ending an owner leaves its running owned children alive.
Part `p3b` carries every unreleased handle record across rollover with hard count and byte caps, and cancels every running owned child on every owner-ending path.
It also blocks forged handle-shaped explicit child ids, proves mixed-fleet interoperability against older workers, exports handle metrics and warnings, and adds provider validation tests.

---

## (b) Background

A Duroxide orchestration runs in discrete executions, each with its own event history.
When an orchestration calls `continue_as_new`, the runtime ends the current execution and starts the next execution with a fresh history.

| Term | Meaning |
|---|---|
| Execution (`E1`, `E2`) | One event history of an orchestration instance; `continue_as_new` starts the next execution. |
| Record | The runtime's durable state for one detached handle, folded from history (`Running`, `CancelRequested`, `Settled`, or `Released`). |
| Carried list (`carried_handles`) | Unreleased records serialized onto `WorkItem::ContinueAsNew` and copied into the next execution's `OrchestrationStarted` event. |
| Owner end | Any terminal commit of an owner: completion, failure, cancellation, limit failure, fallback commit, or poison termination. |
| Reserved handle form | An explicit child id whose suffix after the last `::sub::` matches `h{16 lowercase hex}_{execution}_{position}`. |

---

## (c) Repro (Today on `waldemort/issue-79-p3a`)

### Scenario 1: The eight-minute export across rollover

An `Export` child takes eight minutes.
At five minutes the supervisor reports progress, passes the detached handle to `continue_as_new`, and waits in `E2`.

| Step | Time | What happens today on `p3a` | Durable state after step |
|---:|---|---|---|
| 1 | 0 min | `E1` detaches `Export` (`h = sup::sub::h5f3a61c2d4e5b7a8_1_1`) and starts a 5-minute timer. | `E1` history holds `SubOrchestrationScheduled { handle: Some(h) }`; one child start leaves. |
| 2 | 5 min | Timer wins. `E1` updates status and calls `continue_as_new(h)`. | `WorkItem::ContinueAsNew` carries no handle list. `E1` ends as `ContinuedAsNew`. |
| 3 | 5 min | `E2` starts with `OrchestrationStarted` and calls `ctx.wait_on(&h).await`. | `E2` has an empty handle table. `wait_on` returns `Err(Unknown)` immediately (wrong). |
| 4 | 8 min | `Export` finishes and sends `SubOrchCompleted` naming `h`. | No record exists in `E2`. The reply is dropped as unmatched, and the export result is lost (wrong). |

The caller observes `Err(DurableHandleError::Unknown)` in `E2` instead of collecting the original export result at eight minutes.

### Scenario 2: Owner ends while a carried child runs

Suppose `E2` fails on a deadline or a size limit while `Export` is still running.

| Step | What happens today on `p3a` | Durable state after step |
|---:|---|---|
| 1 | `E1` detached `Export` and committed its start. | `Export` runs as an independent child instance. |
| 2 | `E2` fails (application error, cancel, limit failure, fallback commit, or poison). | Terminal paths skip owned children because `get_outstanding_schedule_ids` excludes `handle: Some(_)`. |
| 3 | Owner reaches `Failed`. | No `CancelInstance` is sent to `Export`. The child runs to completion as an orphan (wrong). |

---

## (d) Why It Happens

First, `WorkItem::ContinueAsNew` and `EventKind::OrchestrationStarted` have no `carried_handles` field, so `E1` drops every handle record at rollover.
Second, `ReplayEngine` does not seed `OrchestrationContext` or the id seed from carried records before the first poll of `E2`.
Third, terminal paths in `execution.rs` and `orchestration.rs` cancel only ordinary sub-orchestrations (`handle: None`) or explicit same-turn cancels.
They ignore previously started and carried owned children.
Fourth, `fail_orchestration_as_poison` writes `OrchestrationStarted` on poisoned first turns with `pinned_duroxide_version: None`, leaving that execution unfiltered to older workers.
Fifth, `schedule_sub_orchestration_with_id` rejects only a leading `sub::`, allowing forged ids of the handle form in `0.4.0` executions.

Evidence locations are listed in the Source References table at the bottom.

---

## (e) The Fix on the Same Scenarios

### Rule for rollover carry

At `ContinueAsNew`, the runtime folds `E1`'s full history into `carried_handles`, keeping every unreleased record.
This fold includes replies admitted in the rollover batch.
If the list exceeds 256 records or 1 MiB encoded JSON, the runtime fails the owner before publishing the rollover and runs owner-end cleanup.
Otherwise it attaches `carried_handles` to `WorkItem::ContinueAsNew`, copies it into `E2`'s `OrchestrationStarted`, and seeds `E2`'s code view and id seed before poll 1.

| Step | Time | What happens with `p3b` | Durable state after step |
|---:|---|---|---|
| 1 | 0 min | `E1` detaches `Export` (`h`) and starts a 5-minute timer. | `E1` commits marked schedule and one child start. |
| 2 | 5 min | **Differs:** Timer wins; `E1` calls `continue_as_new(h)`. | Fold produces `[CarriedHandle { id: h, kind: SubOrchestration, state: Running }]` on `ContinueAsNew`. No second child start is sent. |
| 3 | 5 min | **Differs:** `E2` writes `OrchestrationStarted { carried_handles: Some([h]) }` and pre-seeds `HandleTable` and seed before poll 1. | `ctx.wait_on(&h)` finds `Running` and stays pending. |
| 4 | 8 min | **Differs:** `Export` replies with `(seed, wire_id)`. | `E2` matches `h`, appends `HandleSettled`, returns `Ok(claim)`, and `claim.take()` returns the result and writes `HandleReleased { reason: read }` (right). |

### Second path: rollover exceeds a carry cap

| Step | What happens with `p3b` | Durable state after step |
|---:|---|---|
| 1 | `E1` already started 256 running children; turn 2 detaches child 257 and calls `continue_as_new`. | Fold yields 257 carried records (`> 256`). |
| 2 | **Differs:** Rollover aborts before `OrchestrationContinuedAsNew` or `WorkItem::ContinueAsNew` is created. | Child 257 gets no start and no cancel. All 256 earlier running children receive `CancelInstance`. `E1` commits `OrchestrationFailed`, notifies its parent if any, and logs an error with the 5 oldest handles. |

### Rule for owner end

This rule covers every terminal ending that can read history: complete, fail, cancel, nondeterminism, size-limit failure, carry-cap failure, fallback commit, and poison.
Each commit cancels every owned child that satisfies three conditions:
1. An earlier commit sent its start (including a carried record).
2. No `HandleSettled` exists for it in the committed history of that turn.
3. No earlier commit already sent it a cancel (its pre-turn state is `Running`).

On a poisoned first turn of `E2`, cancels come from `ContinueAsNew.carried_handles` when that message is in the batch.
If the rollover message is missing, cancels come from `E1`'s folded history while `E2`'s `OrchestrationStarted` sets `carried_handles: None`.
On any poisoned first turn that appends `OrchestrationStarted`, metadata carries `pinned_duroxide_version`.

| Step | What happens with `p3b` on Scenario 2 | Durable state after step |
|---:|---|---|
| 1 | `E2` starts with `Export` carried as `Running`. | Pre-turn state for `Export` is `Running`. |
| 2 | **Differs:** `E2` fails on a deadline, size limit, fallback commit, or poison. | Owner-end sweep finds `Export` is `Running` with no `HandleSettled` and appends `CancelInstance` for `Export` plus `SubOrchFailed` to `E2`'s parent if any. |
| 3 | Ack commits. | `Export` is cancelled; untaken settled results are dropped and logged once with both counts (right). |

### Exact wire contracts

```rust
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct CarriedHandle {
    pub id: String,
    pub kind: HandleKind,
    pub state: CarriedState,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Hash)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum HandleKind {
    SubOrchestration,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum CarriedState {
    Running,
    CancelRequested,
    Settled(HandleOutcome),
}
```

### Rollover and owner-end state flow

<svg viewBox="0 0 760 220" xmlns="http://www.w3.org/2000/svg">
  <rect width="760" height="220" rx="8" fill="#0d1117"/>
  <rect x="20" y="24" width="165" height="58" rx="6" fill="#161b22" stroke="#30363d" stroke-width="1.5"/>
  <text x="102" y="48" fill="#79c0ff" font-family="sans-serif" font-size="13" text-anchor="middle">E1 History + Delta</text>
  <text x="102" y="67" fill="#e6edf3" font-family="sans-serif" font-size="11" text-anchor="middle">Fold HandleTable</text>

  <line x1="185" y1="53" x2="235" y2="53" stroke="#56d364" stroke-width="1.5"/>
  <polygon points="235,53 227,48 227,58" fill="#56d364"/>

  <rect x="235" y="24" width="185" height="58" rx="6" fill="#161b22" stroke="#56d364" stroke-width="1.5"/>
  <text x="327" y="48" fill="#56d364" font-family="sans-serif" font-size="13" text-anchor="middle">Rollover Cap Check</text>
  <text x="327" y="67" fill="#e6edf3" font-family="sans-serif" font-size="11" text-anchor="middle">&lt;= 256 recs &amp; &lt;= 1 MiB</text>

  <line x1="420" y1="53" x2="475" y2="53" stroke="#56d364" stroke-width="1.5"/>
  <polygon points="475,53 467,48 467,58" fill="#56d364"/>
  <text x="447" y="44" fill="#56d364" font-family="sans-serif" font-size="10" text-anchor="middle">pass</text>

  <rect x="475" y="24" width="265" height="58" rx="6" fill="#161b22" stroke="#79c0ff" stroke-width="1.5"/>
  <text x="607" y="48" fill="#79c0ff" font-family="sans-serif" font-size="13" text-anchor="middle">ContinueAsNew -&gt; E2 Started</text>
  <text x="607" y="67" fill="#e6edf3" font-family="sans-serif" font-size="11" text-anchor="middle">carried_handles + pre-seed before poll 1</text>

  <line x1="327" y1="82" x2="327" y2="132" stroke="#ffa657" stroke-width="1.5"/>
  <polygon points="327,132 322,124 332,124" fill="#ffa657"/>
  <text x="360" y="112" fill="#ffa657" font-family="sans-serif" font-size="10">exceeds cap</text>

  <rect x="20" y="132" width="165" height="62" rx="6" fill="#161b22" stroke="#ffa657" stroke-width="1.5"/>
  <text x="102" y="156" fill="#ffa657" font-family="sans-serif" font-size="13" text-anchor="middle">Any Owner End</text>
  <text x="102" y="175" fill="#e6edf3" font-family="sans-serif" font-size="11" text-anchor="middle">Complete / Fail / Poison</text>

  <line x1="185" y1="163" x2="235" y2="163" stroke="#ffa657" stroke-width="1.5"/>
  <polygon points="235,163 227,158 227,168" fill="#ffa657"/>

  <rect x="235" y="132" width="505" height="62" rx="6" fill="#161b22" stroke="#ffa657" stroke-width="1.5"/>
  <text x="487" y="156" fill="#ffa657" font-family="sans-serif" font-size="13" text-anchor="middle">Owner-End Sweep (Durable Pre-Turn Running &amp; Unsettled)</text>
  <text x="487" y="176" fill="#e6edf3" font-family="sans-serif" font-size="11" text-anchor="middle">Send CancelInstance + SubOrchFailed to parent + log/count H37 after ack</text>
</svg>

---

## (f) What This Part Does Not Cover

| Out of scope | Example | Where handled |
|---|---|---|
| Owned activities and activity cancellation transaction | `schedule_activity("Export", "42").detach_handle()` | Part `p3c` |
| Multi-handle list wait | `ctx.wait_on_any(&handles).await` | Part `p3c` |
| PostgreSQL provider validation and mixed-fleet run | Running handle validations on `duroxide-pg` | Step 4 (`duroxide-pg`) |
| Node.js and Python handle bindings | `ctx.waitOn(h)` in JS/Python | Step 5 (`duroxide-node`, `duroxide-python`) |
| Unreadable history poison cancels | Corrupted history JSON prevents reading `item.history` | Known limit (`01-spec.md` §8) |

---

## (g) Rejected Alternatives

| Alternative | Why rejected |
|---|---|
| Reconstruct carried records from user rollover input | User code may roll over before seeing a reply in the same batch; reading input loses unseen settled results (`H19`). |
| Sweep owner-end cancels from `history_delta` instead of pre-turn durable state | A child detached in a terminal turn gets no start, so sweeping `delta` would send cancels without starts (`Inv_NoCancelWithoutStart`). |
| Add handle counters to `MetricsSnapshot` struct | Adding fields breaks callers building `MetricsSnapshot` struct literals, as guarded by existing tests. |
| Put a second `duroxide` crate version into main `Cargo.toml` | Pollutes the main dependency graph; separate fixture crates match `tests/fixtures/sqlx-upgrade`. |

---

## (h) Compatibility and Risks

- Orchestrations that never detach a handle write `carried_handles: None`, which `#[serde(skip_serializing_if = "Option::is_none")]` omits from JSON (`H34`).
- Older `OrchestrationStarted` and `WorkItem::ContinueAsNew` JSON without `carried_handles` decode cleanly via `#[serde(default)]`.
- Pre-`0.4.0` executions keep their existing rule for explicit child instance ids (`H33` applies only when `handles_enabled` is true).
- Handle metrics and carry warnings execute only after `ack_orchestration_with_changes` returns `Ok(())`, preventing replay duplication or uncommitted counts.
- Risk: `old-030` pins GitHub tag `v0.3.0` (`6be9da82`) and `old-p1` pins commit `b0764f7a3d36232b20fb199acb88a0a43f88180b`. Both move to published crates.io releases once `0.3.0` or `0.3.x` ships.

---

## (i) Rules Relaxed for This Change

| Relaxed rule | Why needed | Exact edits made | Approval |
|---|---|---|---|
| `existing-test-edit` (struct literals) | Adding `carried_handles: Option<Vec<CarriedHandle>>` to `EventKind::OrchestrationStarted` and `WorkItem::ContinueAsNew` causes compile errors at existing struct literals. | Added `carried_handles: None` only (zero behavior changes) across 40 existing files (146 sites total; listed in the file-count table below). Registered 5 new validation tests in `tests/sqlite_provider_validations.rs`. | Standing approval by `@affandar`, 2026-12-18 18:36 PST ("standing approval given") for parts `p3a`, `p3b`, and `p3c` of `#79`. |
| `existing-test-edit` (`WorkItemCall` lint) | Adding `carried_handles` grows `WorkItem` from 200 to 224 bytes (`WorkItemCall::Ack` becomes 248 bytes vs `Abandon` 24 bytes, above clippy's 200-byte threshold). Boxing the new field does not help: `Option<Box<_>>` still makes 208 bytes, above 200. | Added `#[allow(clippy::large_enum_variant)]` with a one-line comment on `pub enum WorkItemCall` in `tests/common/fault_injection.rs` (line 702). Zero other changes to that helper. | Lead session `cd4f6fa0` under the owner's standing compile-completion approval, 2026-12-18 21:27 PST. |
| `existing-test-edit` (`p3a` gap test) | `tests/handle_tests.rs` `detach_then_rollover_in_one_turn_starts_child_once` returned immediately in `E2` because `p3a` lacked carry and owner-end cancellation; with `p3b`, returning before the child finishes cancels the child. | Updated `Parent` in `E2` to deserialize `DurableHandle`, wait on it, and take the result. Kept both original assertions (`child_status == "from-rollover"` and `child_starts == 1`) and verified `E2` receives `"from-rollover"`. | Extended approval by `@affandar`, 2026-12-18 20:51 PST ("Allow it and extend the approval"). |
| `documented-limit` | `EventKind::OrchestrationStarted` and `WorkItem::ContinueAsNew` gain `carried_handles: Option<Vec<CarriedHandle>>` (`0.4.0` minor break for literal builders). | Listed both changed variants and new types under What This Adds and under `0.4.0` in `docs/migration-guide.md`. JSON stays byte-identical when `None`. | Standing approval by `@affandar`, 2026-12-18 18:36 PST ("standing approval given") for parts `p3a`, `p3b`, and `p3c` of `#79`. |

### File counts for `carried_handles: None` completions (40 files, 146 sites)

| File | Sites | File | Sites |
|---|---:|---|---:|
| `src/provider_validation/atomicity.rs` | 6 | `tests/can_abandon_failure.rs` | 5 |
| `src/provider_validation/bulk_deletion.rs` | 1 | `tests/common/mod.rs` | 2 |
| `src/provider_validation/cancellation.rs` | 11 | `tests/continue_as_new_parent_link_serde_tests.rs` | 1 |
| `src/provider_validation/capability_filtering.rs` | 2 | `tests/handle_serde_tests.rs` | 1 |
| `src/provider_validation/deletion.rs` | 9 | `tests/handle_tests.rs` | 1 |
| `src/provider_validation/error_handling.rs` | 2 | `tests/invocation_cleanup_tests.rs` | 1 |
| `src/provider_validation/instance_creation.rs` | 5 | `tests/parent_execution_id_serde_tests.rs` | 1 |
| `src/provider_validation/kv_store.rs` | 3 | `tests/poison_disposition_tests.rs` | 1 |
| `src/provider_validation/lock_expiration.rs` | 2 | `tests/provider_atomic_tests.rs` | 2 |
| `src/provider_validation/management.rs` | 6 | `tests/races_tests.rs` | 1 |
| `src/provider_validation/mod.rs` | 1 | `tests/replay_engine/handles.rs` | 1 |
| `src/provider_validation/multi_execution.rs` | 7 | `tests/replay_engine/helpers.rs` | 1 |
| `src/provider_validation/poison_message.rs` | 2 | `tests/replay_poll_rule_tests.rs` | 1 |
| `src/provider_validation/prune.rs` | 4 | `tests/runtime_version_warnings.rs` | 1 |
| `src/provider_validation/queue_semantics.rs` | 2 | `tests/scenarios/replay_versioning.rs` | 1 |
| `src/provider_validation/race_replay.rs` | 13 | `tests/scenarios/suborch_id_collision.rs` | 3 |
| `src/provider_validation/tag_filtering.rs` | 1 | `tests/scenarios/version_replay_bug.rs` | 6 |
| `src/providers/sqlite.rs` | 4 | `tests/sqlite_tests.rs` | 7 |
| `src/runtime/invocation_scope.rs` | 1 | `src/runtime/replay_engine.rs` | 1 |
| `src/runtime/replay_engine_tests.rs` | 6 | `src/runtime/state_helpers.rs` | 20 |

### Exact update to `detach_then_rollover_in_one_turn_starts_child_once`

Old code in `tests/handle_tests.rs`:

```rust
        .register("Parent", |ctx: OrchestrationContext, input: String| async move {
            if input == "first" {
                let h = ctx
                    .schedule_sub_orchestration("Child", "from-rollover")
                    .detach_handle()?;
                // Roll over in the SAME turn as detach (rule H3).
                return ctx.continue_as_new(h.id().to_string()).await;
            }
            // Execution 2 receives the handle id string (carry comes in p3b).
            Ok(input)
        })
        .build();

    let rt = runtime::Runtime::start_with_store(store.clone(), activities, orchestrations).await;
    let client = Client::new(store.clone());

    client
        .start_orchestration("detach-rollover", "Parent", "first")
        .await
        .expect("start");
    let child_id = completed_output(
        client
            .wait_for_orchestration("detach-rollover", Duration::from_secs(5))
            .await
            .expect("wait"),
    );

    // The child detached in the rollover turn MUST start and complete once!
    let child_status = client
        .wait_for_orchestration(&child_id, Duration::from_secs(5))
        .await
        .expect("wait child");
    assert_eq!(completed_output(child_status), "from-rollover");
    assert_eq!(child_starts.load(Ordering::SeqCst), 1);
```

New code in `tests/handle_tests.rs`:

```rust
        .register("Parent", |ctx: OrchestrationContext, input: String| async move {
            if input == "first" {
                let h = ctx
                    .schedule_sub_orchestration("Child", "from-rollover")
                    .detach_handle()?;
                // Roll over in the SAME turn as detach (rule H3).
                return ctx.continue_as_new_typed(&h).await;
            }
            // Execution 2 receives the carried handle, waits on it, and takes the result.
            let h: DurableHandle = serde_json::from_str(&input).map_err(|e| e.to_string())?;
            let result = ctx.wait_on(&h).await?.take()?;
            Ok(format!("{}|{}", h.id(), result))
        })
        .build();

    let rt = runtime::Runtime::start_with_store(store.clone(), activities, orchestrations).await;
    let client = Client::new(store.clone());

    client
        .start_orchestration("detach-rollover", "Parent", "first")
        .await
        .expect("start");
    let parent_output = completed_output(
        client
            .wait_for_orchestration("detach-rollover", Duration::from_secs(5))
            .await
            .expect("wait"),
    );
    let (child_id, taken_result) = parent_output
        .split_once('|')
        .expect("expected child_id|result output from Parent E2");
    assert_eq!(taken_result, "from-rollover");

    // The child detached in the rollover turn MUST start and complete once!
    let child_status = client
        .wait_for_orchestration(child_id, Duration::from_secs(5))
        .await
        .expect("wait child");
    assert_eq!(completed_output(child_status), "from-rollover");
    assert_eq!(child_starts.load(Ordering::SeqCst), 1);
```

---

## What This Adds

| Category | Addition |
|---|---|
| Public types (`src/lib.rs`) | `CarriedHandle`, `HandleKind` (`#[non_exhaustive]`, variant `SubOrchestration`, method `HandleKind::as_str()`), `CarriedState` (`Running`, `CancelRequested`, `Settled(HandleOutcome)`) |
| Changed enum variants (`0.4.0` source break) | `EventKind::OrchestrationStarted { .., carried_handles: Option<Vec<CarriedHandle>> }`, `WorkItem::ContinueAsNew { .., carried_handles: Option<Vec<CarriedHandle>> }` |
| Runtime limits (`src/runtime/limits.rs`) | `MAX_CARRIED_HANDLES` (`256`), `MAX_CARRIED_HANDLES_BYTES` (`1_048_576`), `DEFAULT_HANDLE_CARRY_WARN_RECORDS` (`128`), `DEFAULT_HANDLE_CARRY_WARN_BYTES` (`524_288`) |
| `RuntimeOptions` fields (`src/runtime/mod.rs`) | `handle_carry_warn_records: usize` (default `128`), `handle_carry_warn_bytes: usize` (default `524_288`) |
| Explicit child id guard (`src/lib.rs`) | Rejects explicit child ids matching `{anything}::sub::h{seed}_{execution}_{position}` in `>= 0.4.0` executions (`H33`) |
| Poison version pin (`src/runtime/dispatchers/orchestration.rs`) | Sets `ExecutionMetadata::pinned_duroxide_version` when a poisoned first turn appends `OrchestrationStarted` |
| Metrics (`src/runtime/observability.rs`) | 4 histograms (`duroxide_handle_carried_records`, `duroxide_handle_carried_bytes`, `duroxide_handle_carried_untaken`, `duroxide_handle_carried_oldest_age`) and 8 counters (`duroxide_handle_detached_total` [non-terminal commits that send starts], `duroxide_handle_settled_total`, `duroxide_handle_released_total`, `duroxide_handle_untaken_dropped_total`, `duroxide_handle_owner_end_cancels_total`, `duroxide_handle_unmatched_replies_total`, `duroxide_handle_carry_warnings_total`, `duroxide_handle_carry_cap_failures_total`), plus `MetricsProvider::record_handle_*` methods |
| Logs (`target: "duroxide::runtime"`) | Carry warning (`warn`) and cap failure (`error`) naming up to 5 oldest handles and ages. Owner-end summary (`info`) when untaken results or cancels exceed zero. |
| Provider validation (`src/provider_validation/handles.rs`, `src/provider_validations.rs`) | Module `provider_validations::handles` with 5 tests (`test_new_events_and_fields_round_trip`, `test_handle_result_survives_rollover`, `test_handle_release_cancels_and_drops_late_reply`, `test_handle_owner_end_cancels_carried_children`, `test_handle_unmatched_reply_dropped_without_failing_owner`), registered in `tests/sqlite_provider_validations.rs` |
| Mixed-fleet fixture (`tests/fixtures/mixed-fleet-handles/`) | Separate crates (`old-030`, `old-p1`, `candidate`) and `run.sh` verifying the three `H32` mixed-fleet tests on SQLite |
| Documentation (`docs/migration-guide.md`, `docs/formal/durable-handles/SOURCE-MAP.md`) | `0.4.0` rollout order, worker version checks, and `EventKind`/`WorkItem` notes; TLA+ source-map entries for `p3b` actions |

---

## Before Merge

- Move `tests/fixtures/mixed-fleet-handles/old-030` (GitHub tag `v0.3.0`, `6be9da82`) and `old-p1` (`b0764f7a`) to the published crates.io `0.3.0` / `0.3.x` fix release once shipped.
- The PostgreSQL half of the mixed-fleet gate belongs to step 4 (`duroxide-pg`).

---

## Source References

| Claim | Pinned location (`waldemort/issue-79-p3a` at `75db3075`) |
|---|---|
| `EventKind::OrchestrationStarted` definition | `src/lib.rs:1526-1548` |
| `WorkItem::ContinueAsNew` definition | `src/providers/mod.rs:544-586` |
| `HandleTable` fold and `first_seed_in_history` | `src/runtime/handles.rs:318-425` |
| `ContinueAsNew` and terminal turn commit arms | `src/runtime/execution.rs:274-525` |
| `get_outstanding_schedule_ids` excludes `handle: Some(_)` | `src/runtime/execution.rs:684-691` |
| `fail_orchestration_for_limit`, fallback commit, start event creation, and poison path | `src/runtime/dispatchers/orchestration.rs:248-350, 1200-1398, 1520-1755` |
| Pre-poll initialization and `prep_completions` reply routing | `src/runtime/replay_engine.rs:164-285, 735-805` |
| Explicit child id validation | `src/lib.rs:4595-4630` |
| Existing `p3a` rollover test | `tests/handle_tests.rs:726-781` |
| `WorkItemCall` test helper enum | `tests/common/fault_injection.rs:702` |
| Formal protocol model (`CarryOf`, `EndCancel`, `AckPoison`, `Route`) | `docs/formal/durable-handles/DurableHandles.tla:475-520, 625-660, 1075-1115` |
