# Missing-Instance Fetch Model (`MissingInstanceFetch.tla`)

Finite TLA+ model of `microsoft/duroxide#79` Part 1 (Fix 1): orchestrator-queue fetch and dispatcher handling for messages targeting an instance with no persisted history and no start item in the batch.

## Promises Checked

| Property | Kind | Promise |
|---|---|---|
| `TypeOK` | Invariant | Every queue, lock, attempt, status, crash, and counter variable stays in its finite domain (`cancelAttempts \in 0..(Budget + 1)`). |
| Deadlock freedom (no `-deadlock`, explicit `Terminal` self-loop) | Safety | No non-terminal state can get stuck with no enabled system transition. |
| `Live_NoQueueBlock` | Liveness (`WF`) | No permanent block: a message for a missing instance never permanently prevents another instance from completing (`<>(otherStatus = "Completed")`), even if `child` never starts and up to `Budget + 1` lock expiries occur. Running during the backoff window is witnessed by `Witness_OtherInstanceRuns` and verified in wall-clock time by `cancel_fetched_before_child_start_waits_and_cancels`. |
| `Inv_EarlyCancelDelivers` | Invariant | A cancel whose child start appeared within the retry budget is never dropped. |
| `Live_EarlyCancelDelivers` | Liveness (`WF`) | A cancel whose child start appeared within the retry budget eventually cancels that child. |
| `Inv_DropOnlyAfterBudget` | Invariant | A cancel is dropped only at `attempt >= Budget`, only when no child start appeared within the budget, and increments the drop counter once. |

## Recorded TLC Results

Run without `-deadlock` using OpenJDK 21 and `tla2tools.jar` on `pse-devws7`:

```bash
cd docs/formal/missing-instance-fetch
JAVA=/workspace/toolchains/jdk/bin/java TLA_JAR=/workspace/toolchains/tla-tools/tla2tools.jar bash check.sh
```

| Config | Kind | Mode | Expected | Result | States (generated / distinct) | Depth |
|---|---|---|---|---|---|---:|
| `MissingInstanceFetch.cfg` | Positive | `fix` | `PASS` | `PASS` | 1,610 / 602 | 18 |
| `MissingInstanceFetch_no_start.cfg` | Positive | `fix` | `PASS` | `PASS` | 159 / 94 | 13 |
| `MissingInstanceFetch_other_only.cfg` | Positive | `fix` | `PASS` | `PASS` | 70 / 43 | 13 |
| `MissingInstanceFetch_old_sqlite.cfg` | Broken variant | `old_sqlite` | Reject `Live_NoQueueBlock` | Rejected (`Live_NoQueueBlock`) | 101 / 44 | — |
| `MissingInstanceFetch_old_drop.cfg` | Broken variant | `old_drop` | Reject `Inv_EarlyCancelDelivers` | Rejected (`Inv_EarlyCancelDelivers`) | 121 / 72 | — |
| `MissingInstanceFetch_old_drop_budget.cfg` | Broken variant | `old_drop` | Reject `Inv_DropOnlyAfterBudget` | Rejected (`Inv_DropOnlyAfterBudget`) | 57 / 40 | — |
| `Witness_OtherInstanceRuns.cfg` | Witness | `fix` | Trace `Canary_OtherInstanceRuns` | Reached (`Canary_OtherInstanceRuns`) | 197 / 117 | — |
| `Witness_EarlyCancelDelivers.cfg` | Witness | `fix` | Trace `Canary_EarlyCancelDelivers` | Reached (`Canary_EarlyCancelDelivers`) | 144 / 89 | — |
| `Witness_CancelDropsAfterBudget.cfg` | Witness | `fix` | Trace `Canary_CancelDropsAfterBudget` | Reached (`Canary_CancelDropsAfterBudget`) | 147 / 94 | — |
| `Witness_OtherMsgDropped.cfg` | Witness | `fix` | Trace `Canary_OtherMsgDropped` | Reached (`Canary_OtherMsgDropped`) | 65 / 43 | — |

## What This Discharges

`DurableHandles.tla` assumes that an early cancel for a child whose start is delayed is not lost immediately, and that orphan replies or ghost messages do not stall the orchestrator queue.
`MissingInstanceFetch.tla` discharges both assumptions for the SQLite provider and unified dispatcher rule.
