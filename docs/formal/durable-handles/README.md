# Durable Handles Design Models

These files are bounded TLA+ models of the durable-handles protocol (`microsoft/duroxide#79`).
Part `p2` (`waldemort/issue-79-p2`) implements the `HandleReplay.tla` group-boundary replay poll rule (`PollRule = "GroupBoundary"`, rule `H30`) and its version switch (`0.4.0+`) in `src/runtime/replay_engine.rs`, mapped action-by-action in [`SOURCE-MAP.md`](SOURCE-MAP.md).
Handle-lifecycle actions (`DurableHandles.tla` and handle-specific steps in `HandleReplay.tla`) ship in parts `p3a`–`p3c`.

## Modules

| Module | Scope |
|---|---|
| `DurableHandles.tla` | Full handle lifecycle: schedule, detach mark, commit, crash/takeover, reply routing, rollover carry, owner-end cleanup, and recreation. |
| `HandleReplay.tla` | Replay engine matching of marked schedules, poll-group boundaries (`H30`), seed recovery, and changed-code detection (`G11`). |

## Recorded Verification Runs

The `results/*.results.tsv` tables hold the outcomes of the 96 directed TLC cases.
In part `p2`, the directed `Replay` (48 cases) and `Control` (9 cases) suites were re-run against the pinned `tla2tools.jar` (`bash check.sh Replay Control`): all **57/57** cases matched their expected outcomes (`Replay`: 22 comparison PASS, 16 diagnostic witnesses, 10 deliberate faults; `Control`: 4 comparison PASS, 5 diagnostic witnesses).

| Suite | Results file | Cases | Comparison (PASS) | Diagnostic witnesses | Deliberate faults | Matched |
|---|---|---:|---:|---:|---:|---:|
| Control (re-run in `p2`) | `results/Control.results.tsv` | 9 | 4 | 5 | 0 | 9/9 |
| Protocol | `results/Protocol.results.tsv` | 34 | 13 | 9 | 12 | 34/34 |
| Replay (re-run in `p2`) | `results/Replay.results.tsv` | 48 | 22 | 16 | 10 | 48/48 |
| Review | `results/Review.results.tsv` | 5 | 1 | 3 | 1 | 5/5 |
| **Total** | | **96** | **40** | **33** | **23** | **96/96** |

- **Comparison cases (40):** Exhaustive TLC completed with `PASS` (`0` invariant violations).
- **Diagnostic witnesses (33):** Negated canary invariants emitted concrete reachability traces proving each protocol branch is exercised.
- **Deliberate faults (23):** Fault-injected configurations violated their exact target invariants.

## How to Run

With Java 21 and the pinned `tla2tools.jar`:

```bash
cd docs/formal/durable-handles
TLA2TOOLS_JAR=/path/to/tla2tools.jar bash check.sh Protocol Replay Control Review
```

To run only the part `p2` directed subset (`Replay` and `Control`, 57 cases):

```bash
cd docs/formal/durable-handles
TLA2TOOLS_JAR=/path/to/tla2tools.jar bash check.sh Replay Control
```

To verify recorded result tables against expected outcomes without rerunning all cases:

```bash
python3 verify.py
```
