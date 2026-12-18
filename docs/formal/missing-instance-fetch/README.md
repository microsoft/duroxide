# Missing-Instance Fetch Model (`MissingInstanceFetch.tla`)

Finite TLA+ model of `microsoft/duroxide#79` Part 1 (Fix 1): orchestrator-queue fetch and dispatcher handling for messages targeting an instance with no persisted history and no start item in the batch.

## Promises Checked

| Invariant | Promise |
|---|---|
| `TypeOK` | Every queue, lock, attempt, status, and counter variable stays in its finite domain. |
| `Inv_NoQueueBlock` | A message for a missing instance never blocks a ready message of another instance. |
| `Inv_EarlyCancelDelivers` | A cancel whose child start appears within the retry budget is never dropped and cancels that child. |
| `Inv_DropOnlyAfterBudget` | A cancel is dropped only after reaching the retry budget, never when the child already had history, and increments the drop counter once. |

## Recorded TLC Results

Run with OpenJDK 21 and `tla2tools.jar` on `pse-devws7`:

```bash
cd docs/formal/missing-instance-fetch
JAVA=/workspace/toolchains/jdk/bin/java TLA_JAR=/workspace/toolchains/tla-tools/tla2tools.jar bash check.sh
```

| Config | Kind | Mode | Expected | Result | States (generated / distinct) | Depth |
|---|---|---|---|---|---|---:|
| `MissingInstanceFetch.cfg` | Positive | `fix` | `PASS` | `PASS` | 409 / 149 | 16 |
| `MissingInstanceFetch_other_only.cfg` | Positive | `fix` | `PASS` | `PASS` | 15 / 9 | 5 |
| `MissingInstanceFetch_old_sqlite.cfg` | Broken variant | `old_sqlite` | Reject `Inv_NoQueueBlock` | Rejected (`Inv_NoQueueBlock`) | 75 / 38 | — |
| `MissingInstanceFetch_old_drop.cfg` | Broken variant | `old_drop` | Reject `Inv_EarlyCancelDelivers` | Rejected (`Inv_EarlyCancelDelivers`) | 126 / 73 | — |
| `MissingInstanceFetch_old_drop_budget.cfg` | Broken variant | `old_drop` | Reject `Inv_DropOnlyAfterBudget` | Rejected (`Inv_DropOnlyAfterBudget`) | 33 / 26 | — |
| `Witness_OtherInstanceRuns.cfg` | Witness | `fix` | Trace `Canary_OtherInstanceRuns` | Reached (`Canary_OtherInstanceRuns`) | 159 / 87 | — |
| `Witness_EarlyCancelDelivers.cfg` | Witness | `fix` | Trace `Canary_EarlyCancelDelivers` | Reached (`Canary_EarlyCancelDelivers`) | 156 / 86 | — |
| `Witness_CancelDropsAfterBudget.cfg` | Witness | `fix` | Trace `Canary_CancelDropsAfterBudget` | Reached (`Canary_CancelDropsAfterBudget`) | 47 / 28 | — |
| `Witness_OtherMsgDropped.cfg` | Witness | `fix` | Trace `Canary_OtherMsgDropped` | Reached (`Canary_OtherMsgDropped`) | 15 / 9 | — |

## What This Discharges

`DurableHandles.tla` assumes that an early cancel for a child whose start is delayed is not lost immediately, and that orphan replies or ghost messages do not stall the orchestrator queue.
`MissingInstanceFetch.tla` discharges both assumptions for the SQLite provider and unified dispatcher rule.
