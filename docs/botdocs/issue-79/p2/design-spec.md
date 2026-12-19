# Issue 79 Part 2: Replay Poll Rule (`H30`) and Version Switch

**Status:** Design specification (`p2`, stacked on `waldemort/issue-79-p1` at `b0764f7a`, PR #92)
**Issue:** `microsoft/duroxide#79` (Part 2 of durable handles) · **Branch:** `waldemort/issue-79-p2`

---

## (a) Summary

Today, replay polls orchestration code right after each queue subscription event, even when the original poll emitted more commands in the same group.
That extra mid-group poll lets a ready branch run earlier on replay than on the first run, causing nondeterminism errors or silent wrong values.
This change makes replay poll only after each whole command group is matched, gated to executions starting on version `0.4.0` or later.

---

## (b) Background

The replay engine drives one orchestration turn from persisted history and incoming completions.
The orchestration dispatcher calls the engine on every turn to replay past events, match emitted commands, and advance new work.

| Name | Meaning |
|---|---|
| Command group | All recorded commands that one poll of user code emits before yielding. |
| `emitted_actions` | Queue of commands emitted by the last poll, popped one by one during replay. |
| `must_poll` | Flag telling the replay loop to poll user code before applying the next event. |
| `ReplayPollPolicy` | Per-execution replay poll mode: `Legacy` (pre-`0.4.0`) or `GroupBoundary` (`0.4.0`+). |
| `REPLAY_POLL_GROUP_SINCE` | Semantic threshold constant (`0.4.0`) checked against the start event version stamp. |

---

## (c) Repro

Orchestration `"Case1Orch"` waits on a 2-second timer while queue messages `"A"="va"` and `"B"="vb"` arrive before the timer fires.
After the timer fires, it creates `b = dequeue_event("B")`, then `a = dequeue_event("A")`, and runs `select2(a, b)`.
On the live turn, `"A"` wins, schedules activity `"GotA"`, and records a cancellation breadcrumb for the dropped `"B"` future.
When `"GotA"` completes on the next turn, the caller observes `Failed(Nondeterminism)` with a schedule mismatch (`GotB` vs `GotA`).

| Step | What happens | `emitted_actions` and state after step |
|---:|---|---|
| Live 1 | Timer fires (`#5`) after `#3 QueueEventDelivered("A")` and `#4 QueueEventDelivered("B")`. Poll emits `Dequeue("B")` then `Dequeue("A")`. | Group `[Dequeue("B"), Dequeue("A")]` is recorded as `#6`, `#7`. |
| Live 2 | Engine binds both `#6 QueueSubscribed("B")` and `#7 QueueSubscribed("A")`, then polls again. | Both queues are bound and ready. `select2(a, b)` polls `a` first. `"A"` wins. `#8 ActivityScheduled("GotA")` and `#9 QueueSubscriptionCancelled(src=6, "dropped_future")` commit. |
| Replay 1 | Turn 2 starts with `#10 ActivityCompleted(src=8, "a")`. After `#5 TimerFired`, replay polls user code. | `emitted_actions = [Dequeue("B"), Dequeue("A")]`. `must_poll = false`. |
| Replay 2 | Replay applies `#6 QueueSubscribed("B")`, binds `"B"`, and sets `must_poll = true`. | `emitted_actions = [Dequeue("A")]`. `"B"` is bound; `"A"` is not bound. |
| Replay 3 | Before `#7 QueueSubscribed("A")`, replay polls because `must_poll` is true. | Only `"B"` is ready. `select2(a, b)` picks `"B"` and emits `CallActivity("GotB")`. |
| Replay 4 | Replay matches `#7` (`Dequeue("A")`), then compares `#8 ActivityScheduled("GotA")` against `CallActivity("GotB")` (before `#9` and `#10`). | Engine returns `Failed(Nondeterminism)` (wrong). |

In a second variant (`SilentFlag`), branch 1 of `join2` awaits `"B"` and sets an in-memory flag, while branch 2 awaits `"A"` and reads it.
The live turn returns `"seen=true"`.
With `"A"` created first, replay polls after `QueueSubscribed("A")` and silently returns `"seen=false"` with no error.

---

## (d) Why It Happens

On a live turn, the engine converts and binds every command from one poll as a single group before polling user code again.
On replay, the engine matches that group one history event at a time.
Today, the `QueueSubscribed` handler sets `must_poll = true` unconditionally after binding that single subscription, while other recorded commands never set `must_poll = true`.

This causes two opposite divergences from the first run:

1. **Mid-group poll:** If a poll emitted `[Dequeue("B"), Dequeue("A")]`, replay polls after `"B"` while `"A"` is still unbound.
2. **Missing group-boundary poll:** A poll can emit non-queue commands (activity, status, or key-value write) while setting an in-memory flag for another branch.
   The live quiescence loop polls again after converting that group.
   Legacy replay skips that poll until the next completion event.

Pinned line references for these code paths appear in the **Source References** table below.

---

## (e) The Fix

Under `ReplayPollPolicy::GroupBoundary` (rule `H30`), replay sets `must_poll = true` after matching any recorded command only when `emitted_actions` becomes empty.
Replay never polls while commands from the same group remain unmatched.
Completion events still set `must_poll = true`, and cancellation breadcrumbs still do not.

### Same Repro Under Rule `H30`

| Step | What happens | `emitted_actions` and state after step |
|---:|---|---|
| Replay 1 | Turn 2 starts with `#10 ActivityCompleted(src=8, "a")`. After `#5 TimerFired`, replay polls user code. | `emitted_actions = [Dequeue("B"), Dequeue("A")]`. `must_poll = false`. |
| Replay 2 | **Differs:** Replay applies `#6 QueueSubscribed("B")` and binds `"B"`. Because `emitted_actions` is not empty, `must_poll` stays `false`. | `emitted_actions = [Dequeue("A")]`. `must_poll = false`. |
| Replay 3 | **Differs:** Replay skips polling and applies `#7 QueueSubscribed("A")`, binding `"A"`. Now `emitted_actions` is empty, so `must_poll` becomes `true`. | `emitted_actions = []`. Both `"A"` and `"B"` are bound. `must_poll = true`. |
| Replay 4 | Before `#8 ActivityScheduled("GotA")`, replay polls user code. `select2(a, b)` polls `a` first; `"A"` wins and emits `CallActivity("GotA")`. | `#8` matches `CallActivity("GotA")`. `#9 QueueSubscriptionCancelled(src=6)` leaves `must_poll` false. `#10` delivers `"a"`. Execution returns `Completed("a")` (right). |

### Version Switch Trace (Legacy Execution)

An execution whose `#1 OrchestrationStarted` carries a version below `0.4.0` (such as `"0.3.0"` or `"0.2.1"`) selects `ReplayPollPolicy::Legacy`.

| Step | What happens | Policy and result |
|---:|---|---|
| 1 | Engine parses `working_history[0].duroxide_version` (`"0.2.1"` or `"0.3.0"`). | Version `< 0.4.0` selects `ReplayPollPolicy::Legacy`. |
| 2 | Replay applies `#6 QueueSubscribed("B")` with `Dequeue("A")` still in `emitted_actions`. | `Legacy` sets `must_poll = true` immediately, matching pre-`0.4.0` poll points. |
| 3 | Invalid or prerelease stamps (`""`, `"not-semver"`, `"0.4.0-rc.1"`) also select `Legacy` (with a warning for invalid semver). | Existing recorded histories replay identically. |

### Group-Boundary Poll Flow

<svg viewBox="0 0 820 210" xmlns="http://www.w3.org/2000/svg" role="img" aria-label="Replay poll group boundary flow">
  <rect x="0" y="0" width="820" height="210" rx="10" fill="#0d1117" stroke="#30363d" stroke-width="1.5"/>
  <rect x="24" y="34" width="160" height="58" rx="8" fill="#161b22" stroke="#79c0ff" stroke-width="1.5"/>
  <text x="104" y="58" text-anchor="middle" fill="#e6edf3" font-family="sans-serif" font-size="13" font-weight="600">Poll User Code</text>
  <text x="104" y="76" text-anchor="middle" fill="#9aa4af" font-family="ui-monospace,monospace" font-size="11">emitted_actions = G</text>

  <path d="M184 63 H236" stroke="#79c0ff" stroke-width="1.5"/>
  <polygon points="236,63 227,58 227,68" fill="#79c0ff"/>

  <rect x="236" y="34" width="190" height="58" rx="8" fill="#161b22" stroke="#30363d" stroke-width="1.5"/>
  <text x="331" y="58" text-anchor="middle" fill="#e6edf3" font-family="sans-serif" font-size="13" font-weight="600">Match Recorded Event</text>
  <text x="331" y="76" text-anchor="middle" fill="#9aa4af" font-family="ui-monospace,monospace" font-size="11">pop 1 command from G</text>

  <path d="M426 63 H486" stroke="#79c0ff" stroke-width="1.5"/>
  <polygon points="486,63 477,58 477,68" fill="#79c0ff"/>

  <rect x="486" y="34" width="150" height="58" rx="8" fill="#161b22" stroke="#ffa657" stroke-width="1.5"/>
  <text x="561" y="58" text-anchor="middle" fill="#e6edf3" font-family="sans-serif" font-size="13" font-weight="600">G Empty?</text>
  <text x="561" y="76" text-anchor="middle" fill="#9aa4af" font-family="ui-monospace,monospace" font-size="11">GroupBoundary</text>

  <path d="M636 63 H694" stroke="#56d364" stroke-width="1.5"/>
  <polygon points="694,63 685,58 685,68" fill="#56d364"/>
  <text x="665" y="54" text-anchor="middle" fill="#56d364" font-family="sans-serif" font-size="11">Yes</text>

  <rect x="694" y="34" width="104" height="58" rx="8" fill="#161b22" stroke="#56d364" stroke-width="1.5"/>
  <text x="746" y="58" text-anchor="middle" fill="#e6edf3" font-family="sans-serif" font-size="12" font-weight="600">must_poll</text>
  <text x="746" y="76" text-anchor="middle" fill="#56d364" font-family="ui-monospace,monospace" font-size="12">= true</text>

  <path d="M561 92 V134 H331 V92" fill="none" stroke="#ffa657" stroke-width="1.5"/>
  <polygon points="331,92 326,101 336,101" fill="#ffa657"/>
  <text x="446" y="126" text-anchor="middle" fill="#ffa657" font-family="sans-serif" font-size="11">No: must_poll stays false (never poll inside a group)</text>

  <rect x="24" y="156" width="774" height="36" rx="6" fill="#161b22" stroke="#30363d" stroke-width="1"/>
  <text x="40" y="179" fill="#e6edf3" font-family="sans-serif" font-size="12">Legacy (&lt; 0.4.0): QueueSubscribed sets must_poll = true immediately; other recorded commands leave must_poll = false.</text>
</svg>

---

## (f) What the Fix Does Not Cover

| Excluded case | Concrete example |
|---|---|
| First-run poll order | Live turns still convert a whole group and loop in `run_quiescence_loop` up to 100 iterations. |
| Executions started before `0.4.0` | An in-flight `0.3.0` execution keeps `Legacy` poll points until it completes or rolls over on a `0.4.0` worker. |
| Durable handle types, events, and APIs | `detach_handle`, `wait_on`, `wait_on_any`, rollover carry, and activity handles ship in parts `p3a`–`p3c`. |
| Commands emitted by finalization callbacks | Actions drained after `cleanup.finalize()` remain one turn later, as documented in `03-runtime-design.md`. |
| Downstream providers and bindings | `duroxide-pg`, `duroxide-node`, and `duroxide-python` are untouched in part `p2`. |

---

## (g) Rejected Alternatives

| Alternative | Why rejected |
|---|---|
| Keep today's replay poll rule (`RD-6` alternative) | Leaves silent value divergence (`SilentFlag`) and `Nondeterminism` crashes (`Case1Orch`) intact, and breaks handle rules `H8` and `H28`. |
| Apply rule `H30` unconditionally to old executions | An in-flight execution started on `0.3.0` or earlier could replay differently after an upgrade. |
| `GroupBoundaryOpt` (poll after a group only if it contained a queue or release) | Misses in-memory wakes triggered by a branch that emits an activity, timer, status, or key-value write (`WAKE`), and adds extra tracking state. |

---

## (h) Compatibility and Risks

| Area | Detail |
|---|---|
| Version pin | `REPLAY_POLL_GROUP_SINCE` is `0.4.0`. `Cargo.toml` bumps from `0.3.0` to `0.4.0` so the full test suite exercises rule `H30`. |
| Release policy | `RELEASE_POLICY.md` reserves `0.4.0` for this cutover, following `0.1.31`. No tag, release, or `CHANGELOG.md` edit is made; tag `0.3.x` (`p1`) before merging `p2`. |
| Crate packaging | `Cargo.toml` excludes `tests/fixtures/**` and `tests/queue_race_upgrade.rs`. `tests/replay_poll_rule_tests.rs` is also excluded so packaged `cargo test` compiles cleanly. |
| SQLx upgrade CI fixture | `tests/fixtures/sqlx-upgrade/candidate/Cargo.toml` pins `^0.3.0`, which rejects `0.4.0`. `workload.rs` accepts minor `>= 3`, so updating only the pin and README row under owner relaxation restores CI. |
| Warning log prefix | The invalid-version warning keeps the exact prefix `"Invalid pinned version; retaining legacy race cancellation semantics"`. |
| Wire and public API | No event variant, serialized field, public trait, or configuration flag changes. |
| Extra replay polls | Sequential histories run one extra replay poll per matched group, matching first-run quiescence polls. Stress tests measure the overhead. |
| Carry-forward status/KV | A `CustomStatusUpdated` or `KeyValue*` event with empty `emitted_actions` pops nothing and leaves `must_poll` false (`skip` in `HandleReplay.tla`). |

---

## (i) Rules Relaxed for This Change

| Rule | Why needed | Exact files and lines touched | Owner approval |
|---|---|---|---|
| `existing-test-edit` | Bumping root `Cargo.toml` to `0.4.0` for `REPLAY_POLL_GROUP_SINCE` breaks Cargo path-dependency resolution (`^0.3.0` rejects `0.4.0`) in the CI `sqlx-upgrade` fixture step. | `tests/fixtures/sqlx-upgrade/candidate/Cargo.toml` line 11 (`"0.3.0"` -> `"0.4.0"`); `tests/fixtures/sqlx-upgrade/README.md` line 10 candidate table row (`0.3.0` -> `0.4.0`; line 3 kept unchanged). | Affan Dar, 2026-12-18 16:32 PST (`"Allow it"`), for part `p2` only. |

---

## What This Adds

| Kind | Item | Scope |
|---|---|---|
| Internal constant | `REPLAY_POLL_GROUP_SINCE` (`0.4.0`) in `src/runtime/replay_engine.rs` | `pub(crate)` |
| Internal enum | `ReplayPollPolicy` (`Legacy`, `GroupBoundary`) in `src/runtime/replay_engine.rs` | Private to `replay_engine` |
| Crate version & packaging | `Cargo.toml` version `0.3.0` -> `0.4.0` and `exclude` entry `"tests/replay_poll_rule_tests.rs"`; reservation note in `RELEASE_POLICY.md` | Package metadata and release policy |
| Documentation | Updated replay poll-point invariant and pseudocode in `docs/durable-futures-internals.md` | Internals documentation |
| Formal correspondence | `docs/formal/durable-handles/SOURCE-MAP.md`, `TLA+:` annotations, and updated `README.md` run counts | Formal verification artifacts |
| Tests & fixtures | `tests/replay_poll_rule_tests.rs`, real `0.2.1` recording `tests/fixtures/replay_poll_rule_0_2_1.json`, reproducible recorder `tests/fixtures/replay-poll-rule-recorder/`, and relaxed `0.4.0` pin in `tests/fixtures/sqlx-upgrade/candidate` | Integration, replay-engine, and CI upgrade tests |

No new public API, event variant, wire field, CLI flag, runtime option, or stored column is added.

---

## Source References

| Claim | Pinned file and lines (`waldemort/issue-79-p1` at `b0764f7a`) |
|---|---|
| `RACE_CANCELLATION_FIX_SINCE` threshold precedent | `src/runtime/replay_engine.rs:21-22`, `src/runtime/replay_engine.rs:579-594` |
| Replay loop, `must_poll`, and post-loop poll | `src/runtime/replay_engine.rs:637-696` |
| `CustomStatusUpdated` and `KeyValue*` matching | `src/runtime/replay_engine.rs:785-842` |
| Schedule matching and legacy `QueueSubscribed` mid-group poll | `src/runtime/replay_engine.rs:844-954`, `src/runtime/replay_engine.rs:883-894` |
| Completion event delivery and breadcrumb handling | `src/runtime/replay_engine.rs:955-1068` |
| Live group conversion and 100-iteration quiescence loop | `src/runtime/replay_engine.rs:707-711`, `src/runtime/replay_engine.rs:1073-1109`, `src/runtime/replay_engine.rs:1166-1204` |
| Formal model poll rules (`Legacy` vs `GroupBoundary`) | `docs/formal/durable-handles/HandleReplay.tla:697-781` |
| Release version reservation precedent | `RELEASE_POLICY.md:11-17` |
| Package fixture exclude precedent | `Cargo.toml:11` |
| Fixture replay test style | `tests/queue_race_upgrade.rs:276-360` |
| SQLx upgrade CI fixture pin | `tests/fixtures/sqlx-upgrade/candidate/Cargo.toml:11`, `tests/fixtures/sqlx-upgrade/README.md:10` |
| Replay internals poll invariant | `docs/durable-futures-internals.md:473-540` |
