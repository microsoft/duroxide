# Durable Handles Design Models

These files are bounded TLA+ design models of the planned durable-handles protocol (`microsoft/duroxide#79`).
They model the target protocol and replay rules across upcoming parts (`p2` and `p3a`–`p3c`), **not** shipped runtime code in part `p1`.

## Modules

| Module | Scope |
|---|---|
| `DurableHandles.tla` | Full handle lifecycle: schedule, detach mark, commit, crash/takeover, reply routing, rollover carry, owner-end cleanup, and recreation. |
| `HandleReplay.tla` | Replay engine matching of marked schedules, poll-group boundaries (`H30`), seed recovery, and changed-code detection (`G11`). |

## Recorded Design Run (96 Directed Cases)

The `results/*.results.tsv` tables hold the outcomes of the 96 directed TLC cases run against the design pack.
All 96 cases matched their expected outcomes.

| Suite | Results file | Cases | Comparison (PASS) | Diagnostic witnesses | Deliberate faults | Matched |
|---|---|---:|---:|---:|---:|---:|
| Control | `results/Control.results.tsv` | 9 | 4 | 5 | 0 | 9/9 |
| Protocol | `results/Protocol.results.tsv` | 34 | 13 | 9 | 12 | 34/34 |
| Replay | `results/Replay.results.tsv` | 48 | 22 | 16 | 10 | 48/48 |
| Review | `results/Review.results.tsv` | 5 | 1 | 3 | 1 | 5/5 |
| **Total** | | **96** | **40** | **33** | **23** | **96/96** |

- **Comparison cases (40):** Exhaustive TLC completed with `PASS` (`0` invariant violations).
- **Diagnostic witnesses (33):** Negated canary invariants emitted concrete reachability traces proving each protocol branch is exercised.
- **Deliberate faults (23):** Fault-injected configurations violated their exact target invariants.

## How to Run

With Java 21 and the pinned `tla2tools.jar`:

```bash
cd docs/formal/durable-handles
bash check.sh Protocol Replay Control Review
```

To verify recorded result tables against expected outcomes without rerunning all cases:

```bash
python3 verify.py
```
