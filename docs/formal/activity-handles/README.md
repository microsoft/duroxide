# Owned Activity Handles and `wait_on_any` Formal Models

These files are bounded TLA+ design models for Part `p3c` of `microsoft/duroxide#79` (owned activity handles and `OrchestrationContext::wait_on_any`, rules `H38`–`H46`).
They complement [`../durable-handles/`](../durable-handles/), which models the shared sub-orchestration handle protocol and group-boundary replay poll rule (`H1`–`H37`).

## Modules

| Module | Scope and bounds |
|---|---|
| `ActivityDetach.tla` | Pending activity schedule, detach, turn commit (including same-turn cancel/release and rollover), two worker lease generations, lease expiry and stale-ack rejection, execution pruning (`E1`), conditional cancel-versus-completion race, and cross-run reply rejection. Bounded to 1 logical schedule (`E1`, event 7), up to 3 executions, and 2 lease attempts. |
| `WaitAnyReplay.tla` | Ordered list snapshot, full-list validation before selection (`Empty` / `Unknown`), lowest-ready-index tie breaking, duplicate preservation, dropped waits and dropped claims, queue/timer races, and independent prefix replay across 100 bounded scripts (24 pairs, 54 carried ties, 6 invalid lists, 16 directed cases). |

## Recorded Verification Runs

The `results/*.results.tsv` tables hold the outcomes of all 27 directed TLC cases.

| Suite | Results file | Cases | Comparison (PASS) | Diagnostic witnesses | Deliberate faults | Matched |
|---|---|---:|---:|---:|---:|---:|
| Activity | `results/Activity.results.tsv` | 19 | 2 (`4,702` distinct states) | 5 | 12 | 19/19 |
| Any | `results/Any.results.tsv` | 8 | 1 (`1,105` distinct states) | 4 | 3 | 8/8 |
| **Total** | | **27** | **3** | **9** | **15** | **27/27** |

- **Comparison cases (3):** Exhaustive TLC completed with `PASS` (`0` invariant violations).
- **Diagnostic witnesses (9):** Negated canary invariants emitted concrete reachability traces proving prune/redelivery, cancel-vs-completion races, same-turn cancel, queue/timer drop races, invalidation, and replay boundaries are exercised.
- **Deliberate faults (15):** Fault-injected configurations violated their exact target invariants.

## How to Run

With Java 21 and the pinned `tla2tools.jar`:

```bash
cd docs/formal/activity-handles
TLA2TOOLS_JAR=/path/to/tla2tools.jar bash check.sh Activity Any
```

See [`SOURCE-MAP.md`](SOURCE-MAP.md) for the action-by-action mapping to the Rust implementation.
