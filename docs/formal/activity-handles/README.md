# Owned Activity Handles and `wait_on_any` Formal Models

These files are bounded TLA+ design models for Part `p3c` of `microsoft/duroxide#79` (owned activity handles and `OrchestrationContext::wait_on_any`, rules `H38`–`H46`).
They complement [`../durable-handles/`](../durable-handles/), which models the shared sub-orchestration handle protocol and group-boundary replay poll rule (`H1`–`H37`).

## Modules

| Module | Scope and bounds |
|---|---|
| `ActivityDetach.tla` | Pending activity schedule, detach, turn commit (including same-turn cancel/release and rollover), two worker lease generations, lease expiry and stale-ack rejection, execution pruning (`E1`), conditional cancel-versus-completion race, cross-run reply rejection, and per-execution capability pinning (`StartIncapable`, `DetachIncapableFallback`, `ProviderUpgrade`, `ReplayAfterUpgrade`, `ProviderDowngrade`). Bounded to 1 logical schedule (`E1`, event 7), up to 3 executions, and 2 lease attempts. |
| `WaitAnyReplay.tla` | Ordered list snapshot, full-list validation before selection (`Empty` / `Unknown`), lowest-ready-index tie breaking, duplicate preservation, dropped waits and dropped claims, queue/timer races, and independent prefix replay across 100 bounded scripts (24 pairs, 54 carried ties, 6 invalid lists, 16 directed cases). |

## Recorded Verification Runs

The `results/*.results.tsv` tables hold the outcomes of all 30 directed TLC cases (27 baseline `rev312` cases plus 3 `H42` capability-pinning cases: `ActivityCapPin`, `ActivityCapWitness`, and `ActivityLiveCap`).

| Suite | Results file | Cases | Comparison (PASS) | Diagnostic witnesses | Deliberate faults | Matched |
|---|---|---:|---:|---:|---:|---:|
| Activity | `results/Activity.results.tsv` | 22 | 3 (`14,120` distinct states) | 6 | 13 | 22/22 |
| Any | `results/Any.results.tsv` | 8 | 1 (`1,105` distinct states) | 4 | 3 | 8/8 |
| **Total** | | **30** | **4** | **10** | **16** | **30/30** |

- **Comparison cases (4):** Exhaustive TLC completed with `PASS` (`0` invariant violations), including `ActivityCapPin` verifying replay stability across mid-execution provider upgrade and downgrade.
- **Diagnostic witnesses (10):** Negated canary invariants emitted concrete reachability traces proving prune/redelivery, cancel-vs-completion races, same-turn cancel, queue/timer drop races, invalidation, replay boundaries, and `ActivityCapWitness` (mid-execution provider upgrade with pinned fallback) are exercised.
- **Deliberate faults (16):** Fault-injected configurations violated their exact target invariants, including `ActivityLiveCap` (broken variant reading live provider capability on replay violates `CapPinStable`).

## How to Run

With Java 21 and the pinned `tla2tools.jar`:

```bash
cd docs/formal/activity-handles
TLA2TOOLS_JAR=/path/to/tla2tools.jar bash check.sh Activity Any
```

See [`SOURCE-MAP.md`](SOURCE-MAP.md) for the action-by-action mapping to the Rust implementation.
