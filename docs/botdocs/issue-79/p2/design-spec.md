# Issue 79 Part 2: Replay Poll Rule (`H30`) and Version Switch

**Status:** Design specification (`p2`, based on `main` at `b8f699e7` after PR #92 merged)
**Issue:** `microsoft/duroxide#79` (Part 2 of durable handles) · **Branch:** `waldemort/issue-79-p2`

---

## (a) Summary

Today, replay polls orchestration code right after each queue subscription event, even when the original poll emitted more commands in the same group.
That extra mid-group poll lets a ready branch run earlier on replay than on the first run, causing nondeterminism errors or silent wrong values.
It needs a narrow shape: one poll creates two or more queue listeners while their messages are already waiting. Section (c) gives the conditions.
This change makes replay poll only after each whole command group is matched, gated to executions starting on version `0.4.0` or later.

---

## (b) Background

The replay engine runs one orchestration turn. It replays stored history into the user code, then records the new commands that the code emits. A queue listener is the future that `dequeue_event` returns.

| Name | Meaning |
|---|---|
| Listener | The future from `dequeue_event`. It records a subscribe command when it is created. It is ready only after replay connects it to a stored event and a message is waiting. |
| Command group | All commands that one poll of the user code emits before it yields. |
| `emitted_actions` | Commands from the last poll that replay has not yet matched to stored history. |
| `must_poll` | Flag. When it is true, replay polls the user code before it applies the next stored event. |
| `ReplayPollPolicy` | Per-execution poll mode. `Legacy` before `0.4.0`, `GroupBoundary` from `0.4.0`, chosen by `REPLAY_POLL_GROUP_SINCE`. |

---

## (c) Repro

The bug needs three conditions together:

1. One poll of the code creates two or more queue listeners before it yields.
2. Messages for both queues are already waiting when the listeners are created.
3. The code's result depends on which listener is connected first. In this repro, a race prefers the listener that was created second.

If a message arrives after its listener is connected, the message's own stored event triggers the poll. The first run and replay both poll at that event, so condition 2 is necessary.

An orchestration that waits on one listener at a time is not affected. This holds even when it races that listener against a new timer, activity or sub-orchestration. Each of those becomes ready only at its completion event, which comes later in history.

### The orchestration

```rust
ctx.schedule_timer(Duration::from_secs(2)).await;
let b = ctx.dequeue_event("B"); // subscribe command 1
let a = ctx.dequeue_event("A"); // subscribe command 2
let which = match ctx.select2(a, b).await {
    Either2::First(_) => "GotA",
    Either2::Second(_) => "GotB",
};
ctx.schedule_activity(which, "").await
```

During the 2-second sleep, the client enqueues `A = "va"` and then `B = "vb"`.

### The stored history

The published `duroxide` 0.2.1 crate recorded this history in `tests/fixtures/replay_poll_rule_0_2_1.json`. The stored type is the serialized name. The `EventKind` variant in code is in parentheses.

| # | Stored type | Turn | Content |
|---:|---|---:|---|
| 1 | `OrchestrationStarted` | 1 | Version `0.2.1` |
| 2 | `TimerCreated` | 1 | 2-second timer |
| 3 | `ExternalEventPersistent` (`QueueEventDelivered`) | 2 | `A = "va"` |
| 4 | `ExternalEventPersistent` (`QueueEventDelivered`) | 2 | `B = "vb"` |
| 5 | `TimerFired`, source 2 | 3 | |
| 6 | `ExternalSubscribedPersistent` (`QueueSubscribed`) | 3 | Listener `B` |
| 7 | `ExternalSubscribedPersistent` (`QueueSubscribed`) | 3 | Listener `A` |
| 8 | `ActivityScheduled` | 3 | `GotA` |
| 9 | `ExternalSubscribedPersistentCancelled`, source 6 | 3 | Listener `B` dropped by the race |

Turn 4 starts when the `GotA` result arrives.

### Turn 3: the first run past the timer

Events 1 to 4 replay from storage. Event 5 is new.

| Step | Runtime | Code | State after the step |
|---:|---|---|---|
| 3.1 | Replays events 1 to 4. | Waits on the timer. | Messages `A` and `B` are buffered. No listener exists. |
| 3.2 | Applies new event 5, then polls the code. | The timer is done. The code creates listener `B`, then listener `A`. Neither is connected, so `select2` waits. | `emitted_actions` holds `[B, A]`. |
| 3.3 | Converts both commands in one step to events 6 and 7. It connects both listeners. | | Both listeners are connected. Each has a message. |
| 3.4 | Polls the code again. | `select2` checks `a` first. It is ready with `"va"`, so `a` wins and `b` is dropped. The code schedules `GotA`. | New events 8 (`GotA`) and 9 (`B` cancelled). |
| 3.5 | Commits events 5 to 9. | | |

### Turn 4: replay after `GotA` completes

Events 1 to 9 replay from storage. The `ActivityCompleted` result for event 8 is new.

| Step | Next stored event | Poll first? | Code | After the event |
|---:|---|---|---|---|
| 4.1 | 1 | Yes, first poll of the turn | Creates the timer command and waits. | |
| 4.2 | 2 `TimerCreated` | No | | The timer command matches. |
| 4.3 | 3 message `A` | No | | `A` is buffered. `must_poll` is true. |
| 4.4 | 4 message `B` | Yes | Still waits on the timer. | `B` is buffered. `must_poll` is true. |
| 4.5 | 5 `TimerFired` | Yes | Still waits. This event delivers the timer after the poll. | The timer is delivered. `must_poll` is true. |
| 4.6 | 6 listener `B` | Yes | The timer is done. The code creates listener `B`, then `A`. Neither is connected, so it waits. | Command `B` matches event 6. `B` is connected and gets `"vb"`. The `Legacy` rule sets `must_poll`. `emitted_actions` holds `[A]`. |
| 4.7 | 7 listener `A` | **Yes. Turn 3 never polled here.** | `select2` checks `a`, which is not connected yet. It checks `b`, which is ready. **`b` wins.** The code schedules **`GotB`**. | Command `A` matches event 7. `emitted_actions` holds `[GotB]`. |
| 4.8 | 8 `ActivityScheduled` (`GotA`) | Yes | Waits on `GotB`. | Replay compares `GotB` with `GotA`. **The orchestration fails.** |

Published 0.2.1 recorded this failure:

```text
Nondeterminism: schedule mismatch: action=CallActivity { .. name: "GotB" .. } vs event=ActivityScheduled { name: "GotA" .. }
```

Turn 3 polled the code once, after it connected both listeners. Turn 4 polled the code between connecting `B` and `A`, in step 4.7.

**Second shape (`SilentFlag`).** The code creates listener `A`, then `B`. Branch 1 of `join2` awaits `B` and sets an in-memory flag. Branch 2 awaits `A` and reads the flag. On the first run both listeners are connected together, so branch 2 reads `true`. A 150 ms timer follows, so the orchestration completes on a later turn. That turn's replay polls after listener `A` connects, and branch 2 reads `false`. Published 0.2.1 completed with `"seen=false"` and no error.

---

## (d) Why It Happens

Three facts about today's engine combine to cause the bug. Pinned lines are in **Source References**.

| Fact | Detail |
|---|---|
| Listeners record at creation | `dequeue_event` emits its subscribe command when it is called, not when it is polled. Its future is ready only after replay connects it and a message waits. |
| The first run converts a whole group | After a poll, the live turn converts every emitted command, connects every listener and then polls again in the quiescence loop. |
| Replay applies one event at a time | Before each stored event, replay polls if `must_poll` is true. The `QueueSubscribed` arm sets `must_poll` unconditionally after it connects one listener. |

This causes two opposite divergences from the first run:

1. **Mid-group poll:** A poll that emitted `[Dequeue("B"), Dequeue("A")]` is polled again after `B` connects and while `A` is still unconnected. This is step 4.7 above.
2. **Missing group-boundary poll:** A poll can emit non-queue commands while it sets an in-memory flag for another branch. Examples are an activity, a status write or a key-value write. The live quiescence loop polls again after it converts that group. Legacy replay skips that poll until the next completion event.

---

## (e) The Fix

Under `ReplayPollPolicy::GroupBoundary` (rule `H30`), replay sets `must_poll` after it matches a recorded command only when `emitted_actions` becomes empty. Replay never polls while commands from the same group remain unmatched. Completion and message events still set `must_poll`. Cancellation breadcrumbs still do not.

### The same orchestration started on `0.4.0`

The history has the same shape, but event 1 carries version `0.4.0`. Turn 3 runs exactly as before and records `GotA`. Turn 4 replays with the new rule:

| Step | Next stored event | Poll first? | Code | After the event |
|---:|---|---|---|---|
| 4.1 | 1 | Yes, first poll of the turn | Creates the timer command and waits. | |
| 4.2 | 2 `TimerCreated` | No | | The timer command matches. `emitted_actions` is empty, so `must_poll` is true. |
| 4.3 | 3 message `A` | Yes | Still waits on the timer. | `A` is buffered. `must_poll` is true. |
| 4.4 | 4 message `B` | Yes | Still waits on the timer. | `B` is buffered. `must_poll` is true. |
| 4.5 | 5 `TimerFired` | Yes | Still waits. This event delivers the timer after the poll. | The timer is delivered. `must_poll` is true. |
| 4.6 | 6 listener `B` | Yes | The timer is done. The code creates listener `B`, then `A`. Neither is connected, so it waits. | Command `B` matches event 6. **`emitted_actions` still holds `[A]`, so `must_poll` stays false.** |
| 4.7 | 7 listener `A` | **No** | | Command `A` matches event 7. Both listeners are connected. `emitted_actions` is empty, so `must_poll` is true. |
| 4.8 | 8 `ActivityScheduled` (`GotA`) | Yes | `select2` checks `a`, which is ready, so **`a` wins**. `b` is dropped. The code schedules **`GotA`**. | `GotA` matches event 8. `emitted_actions` is empty, so `must_poll` is true. |
| 4.9 | 9 listener `B` cancelled | Yes | Waits on `GotA`. | The breadcrumb marks `B` cancelled. It does not set `must_poll`. |
| 4.10 | New `ActivityCompleted` for event 8 | No | | The result `"a"` is delivered. `must_poll` is true. |
| 4.11 | End of history | Yes | The activity returns `"a"`, and the orchestration returns it. | **Completed with `"a"`.** |

### Version Switch Trace (Legacy Execution)

An execution whose event 1 carries a version below `0.4.0`, such as `"0.3.0"` or `"0.2.1"`, selects `ReplayPollPolicy::Legacy`. The recorded 0.2.1 history above therefore still fails after this change, as it does today. The test `old_execution_keeps_todays_poll_points` pins that result.

| Step | What happens | Policy and result |
|---:|---|---|
| 1 | The engine parses `working_history[0].duroxide_version`, for example `"0.2.1"` or `"0.3.0"`. | A version below `0.4.0` selects `ReplayPollPolicy::Legacy`. |
| 2 | Replay applies event 6 (listener `B`) while `Dequeue("A")` remains in `emitted_actions`. | `Legacy` sets `must_poll` at once, as before `0.4.0`. |
| 3 | Invalid or prerelease stamps (`""`, `"not-semver"`, `"0.4.0-rc.1"`) also select `Legacy`. An invalid stamp logs a warning. | Existing recorded histories replay as they do today. |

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

| Claim | Pinned file and lines (`main` at `b8f699e7`, same tree as `b0764f7a`) |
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
