# Mixed-fleet durable handles fixture (SQLite, rule H32)

Tests the three mixed-fleet scenarios of rule `H32` using separate Cargo
workspaces, executables, and target directories sharing SQLite database files:

| Executable | Core | Source |
|---|---|---|
| `candidate` | `0.4.0` | This checkout (`path = "../../../.."`) |
| `old-030` | `0.3.0` | GitHub tag `v0.3.0` (`6be9da8270d62270640ff76d0fb803dc006e1812`; moves to crates.io once `0.3.0` is published) |
| `old-p1` | `0.3.0` + Part 1 fixes | Git commit `b0764f7a3d36232b20fb199acb88a0a43f88180b` (until the `0.3.x` fix release is published) |

## Scenarios

1. `old_worker_runs_owned_child_and_record_settles` (`candidate` + `old-030`):
   `candidate` detaches a child and rolls over to `E2`; `old-030` skips the `0.4.0`-pinned owner,
   runs the unpinned child, and replies; `candidate` settles the carried record and takes the result.
2. `old_worker_drops_handle_reply_for_recreated_owner` (`candidate` + `old-030`):
   `candidate` detaches a child and deletes the owner while the child's start is queued; `old-030`
   starts a new owner under the same id and drops the late handle reply via its 62-bit seed.
3. `old_worker_child_size_limit_failure_settles_record` (`candidate` + `old-p1`):
   `old-p1` fails an owned child on custom-status size limit and echoes `(seed, wire_id)` via
   `SubOrchFailed` (Part 1 Fix 2); `candidate` settles the carried record with `DurableHandleError::Failed`.

## Run

```bash
bash tests/fixtures/mixed-fleet-handles/run.sh
```
