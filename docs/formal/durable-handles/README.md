# Durable Handles Design Models

These files are bounded TLA+ models of the durable-handles protocol (`microsoft/duroxide#79`).
Part `p2` (`waldemort/issue-79-p2`) implemented the `HandleReplay.tla` group-boundary replay poll rule (`PollRule = "GroupBoundary"`, rule `H30`) and its `0.4.0+` version switch.
Part `p3a` (`waldemort/issue-79-p3a`) implements single-execution sub-orchestration handles (tasks 1 to 7) and adds `EarlyReconcile` (`H29`/`H34`), mapped action-by-action in [`SOURCE-MAP.md`](SOURCE-MAP.md).
Rollover carry, owner-end cleanup, and owned activities ship in parts `p3b` and `p3c`.

## Modules

| Module | Scope |
|---|---|
| `DurableHandles.tla` | Full handle lifecycle: schedule, detach mark, commit, crash/takeover, reply routing, rollover carry, owner-end cleanup, and recreation. |
| `HandleReplay.tla` | Replay engine matching of marked schedules, poll-group boundaries (`H30`), seed recovery, and changed-code detection (`G11`). |

## Recorded Verification Runs

The `results/*.results.tsv` tables hold the outcomes of the 101 directed TLC cases.
In part `p3a`, `HandleReplay.tla` added `EarlyReconcile` (for early-return handle command validation under `H29` while preserving `H34` for ordinary executions) and 5 directed early-return cases (`ReplayG11EarlyReturn`, `ReplayEndpointEarlyReturn`, `ReplayFaultEarlyReturn`, `ReplayOrdinaryEarlyReturn`, `ReplayWitnessOrdinaryEarlyReturn`).

| Suite | Results file | Cases | Comparison (PASS) | Diagnostic witnesses | Deliberate faults | Matched |
|---|---|---:|---:|---:|---:|---:|
| Control | `results/Control.results.tsv` | 9 | 4 | 5 | 0 | 9/9 |
| Protocol | `results/Protocol.results.tsv` | 34 | 13 | 9 | 12 | 34/34 |
| Replay | `results/Replay.results.tsv` | 53 | 24 | 18 | 11 | 53/53 |
| Review | `results/Review.results.tsv` | 5 | 1 | 3 | 1 | 5/5 |
| **Total** | | **101** | **42** | **35** | **24** | **101/101** |

- **Comparison cases (42):** Exhaustive TLC completed with `PASS` (`0` invariant violations).
- **Diagnostic witnesses (35):** Negated canary invariants emitted concrete reachability traces proving each protocol branch is exercised.
- **Deliberate faults (24):** Fault-injected configurations violated their exact target invariants.

## How to Run

With Java 21 and the pinned `tla2tools.jar`:

```bash
cd docs/formal/durable-handles
TLA2TOOLS_JAR=/path/to/tla2tools.jar bash check.sh Protocol Replay Control Review
```

To run only the `Replay` and `Control` subset (62 cases):

```bash
cd docs/formal/durable-handles
TLA2TOOLS_JAR=/path/to/tla2tools.jar bash check.sh Replay Control
```

To verify recorded result tables against expected outcomes without rerunning all cases:

```bash
python3 verify.py
```
