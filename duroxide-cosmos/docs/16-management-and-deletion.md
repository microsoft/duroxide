# Management and deletion

**Detailed specification 16 · Duroxide provider for Azure Cosmos DB · Draft 2 (December 19, 2026)**

Reads follow one incarnation. A tombstone hides it before purge. A retry or range scan can finish deletion.

See the [data model](10-data-model.md), [locks](11-leases-and-locks.md), [turn](12-orchestration-turn.md), [activities](13-activities-and-sessions.md) and [relay](15-cross-partition-messaging.md).

## 1. Scope

`Provider::as_management_capability` returns `Some(self as &dyn ProviderAdmin)` without storage access. `ManagementProvider` delegates all nine reads to `ProviderAdmin`.

| Call or task | Purpose |
|---|---|
| `get_custom_status` | Read a change since a version, including a clear. |
| `get_kv_value`, `get_kv_all_values` | Read the merged key-value state of one instance. |
| `get_instance_stats` | Measure current history and merged values in bytes. |
| `get_instance_info`, `get_execution_info` | Describe the current instance or a retained execution. |
| `list_executions`, `latest_execution_id` | Enumerate retained IDs or return the highest ID. |
| `read_history`, `read_history_with_execution_id` | Return chronological events through the history reads of specification 12. `ManagementProvider::read_execution` uses the second call. |
| `list_instances`, `list_instances_by_status` | List IDs across logical partitions, optionally by current status. |
| `get_system_metrics`, `get_queue_depths` | Count instances, executions, events and messages. |
| `get_parent_id`, `list_children`, `get_instance_tree` | Follow parent relationships across logical partitions. |
| `delete_instances_atomic`, `delete_instance` | Delete an explicit closed set or a root and its descendants. |
| `delete_instance_bulk` | Delete eligible terminal roots with their descendants. |
| Tombstone recovery | Resume a stored deletion selected by [discovery §3.6](14-work-discovery.md). |
| `prune_executions`, `prune_executions_bulk` | Remove old executions without removing instance state. |

The first three rows belong to `Provider`. The next five cover both read interfaces. Only `ProviderAdmin` exposes hierarchy, deletion and pruning.

## 2. Stored state

An instance ID names a header. Its `incarnation` names one use of that ID.

| Term | Meaning here |
|---|---|
| Header | The `instance` document at `partition_key(instance_id)`. Its ID does not contain the incarnation. |
| Materialized | The header has `state = "active"` and a non-null `orchestration_name`. |
| Tombstone | The header has `state = "deleted"`. It records the deletion intent until release. |
| Member | A deletion target, including a pending child. |
| Fence | Create or conditionally replace a header with a tombstone. This ends the instance lock. |
| Purge | Remove the documents of a fenced member. Release removes the tombstone itself. |
| Stream | One source instance, its incarnation and one destination instance ID. The destination holds the `delivery` record. |
| Marked execution | An `execution` with `pruning = true`. Reads treat it as absent even while its pages remain. |

### 2.1 Documents and identity

Use [specification 10 §§2–7](10-data-model.md) for IDs, escaping, ordering and indexed paths. All requests here address `Work`. Session cleanup in specification 13 owns `session_lock` in `Leases`.

| Documents | What this specification uses |
|---|---|
| `instance` | Read identity, current execution, counts, status, timestamps and ancestry. Write `delete_id`, `delete_force`, `deleted_at_ms`, `state` and cleared lock fields. |
| `execution`, `history` | Read metadata and immutable pages by incarnation and execution. Mark an execution before deleting its pages. |
| `kv`, `custom_status` | Read the incarnation's values. Only deletion removes them here. |
| `work_item`, `work_body` | Remove activity requests and their bodies before sweeping messages. |
| `orch_msg` | Check start ancestry. Guard message deletes with the tombstone. |
| `child_link` | Remove a member's link after child purge, before child release. |
| `outbox` | Drain the emitter's incarnation in sequence order. Confirm using its full document ID. |
| `delivery` | Close internal streams at their destinations. A destination purge never removes a delivery record. |

Match full incarnation-specific IDs using the source key for output and parent key for links.

### 2.2 Reader visibility

An append or ack without metadata can leave history under an unnamed header.

| Call | Active header | Missing or deleted |
|---|---|---|
| `get_instance_info`, `get_parent_id`, `prune_executions` | Require a materialized instance. | Permanent instance error. |
| `get_instance_stats`, `get_custom_status`, `get_kv_value` | Require a materialized instance. | `Ok(None)` |
| `get_kv_all_values`, `list_children` | Require a materialized instance. | Empty map or vector. |
| `list_instances*`, instance totals | Include only materialized instances. | Exclude. |
| `list_executions`, `read_history*` | Include retained executions even without a name. | Empty vector. |
| `latest_execution_id` | Highest execution ID, default `1`. | `Ok(1)` |
| `get_execution_info` | Require a retained execution, not a name. | Permanent execution error. |
| `get_instance_tree` | Include the supplied ID and reachable children. | Singleton with the supplied ID. |
| Physical execution, event and queue totals | Count stored rows. | Residual rows can contribute until purge. |

If materialization is required but the name is null, use the missing result.

### 2.3 Errors and return values

Return `ProviderError::permanent` with the client-visible text below. Bulk selection uses typed outcomes, not substrings.

| Condition | Message |
|---|---|
| Missing instance | `Instance {id} not found` |
| Missing execution | `Execution {execution_id} not found for instance {id}` |
| Running member without force before the first fence | `Instance {id} is still running; set force=true or cancel first` |
| Direct child deletion | `Cannot delete sub-orchestration {id} directly; delete the root instance instead` |
| Materialized child omitted | `Cannot delete: instance {id} has unlisted child {child_id}; re-fetch tree and retry` |
| Strict option needs several fence batches | `Deletion requires more than one fence batch` |

Invalid data and oversized individual writes are permanent errors. Never return partial decoded data. Exhausted contention, transient storage errors, incomplete reads and uncertain writes are `ProviderError::retryable`.

## 3. Algorithms

Use Session consistency. Cache response tokens for dependent requests. Discard incomplete reads before retry. Retain one UUID `op_id` per writing call across retries. [Specification 11 §§7–8](11-leases-and-locks.md) defines ownership and lost-reply handling.

| Notation | Request and condition |
|---|---|
| `P(x)` | Logical partition `partition_key(x)`. `P` alone means the member or read subject's partition. |
| Read header or row | Point read in `P`, no condition. A link target uses `P(child_instance_id)`. |
| Query | Parameterized read in the stated scope, no condition. Follow all continuations unless a stated bound stops the query. |
| Batch | One logical partition, at most 100 operations and at most 2 MB including the encoded request envelope. Never patch. |
| `If-Match` | Use the ETag from the stated read. Replacing expired or active locks never relies on an unconditional write. |
| Confirm | Unconditional point delete in the source partition of the exact `outbox` ID, as in specification 15. |

Check encoded size before sending. Put headers first. Failure rolls back every operation, including `424` results. If the failed index is unknown, reread all members. Timeout leaves the outcome unknown.

### 3.1 Read boundary and `get_custom_status`

Single point reads need no final validation. Combined reads must not join values from different turns.

1. Read the header in `P`.
2. Apply the visibility table in §2.2.
3. Save the incarnation, ETag and the execution pointers needed by this call.
4. Read only rows of the saved incarnation.
5. For a combined result, read the header again after the last dependent request.
6. If the header disappeared or its ETag changed, discard the result.
7. Restart at most three times from the first header read.
8. On another change, return a retryable error.

An unchanged header does not fence an independent prune. Check the `execution` marker when reading historical pages. A history read alone follows the immutable prefix named by its selected execution, as defined in specification 12. Lists and global totals do not give a snapshot across instances.

For `get_custom_status(instance, last_seen_version)` use these steps inside the read boundary:

1. Compare `custom_status_version` with `last_seen_version`.
2. If it did not increase, return `Ok(None)` without a second request.
3. Read `custom_status` for this incarnation.
4. Validate the header again, including on a missing status document.
5. Require `version` to match the selected `custom_status_version`.
6. Return `Ok(Some((value, version)))`.

| Observed value | Meaning |
|---|---|
| Outer `None` | No newer change or no materialized instance. |
| `Some((None, version))` | A clear, not an unchanged value. |
| `Some((Some(""), version))` | A present empty string. |
| Missing or inconsistent document under an unchanged newer header | Return a retryable read error. Never report a clear. |

### 3.2 `get_kv_value` and `get_kv_all_values`

The client reads the latest merged value. Replay can need a different view, defined in [specification 12 §3.3](12-orchestration-turn.md). The overlay does not change when an execution ends or when pruning removes that execution.

| `delta_execution_id` | Value to use |
|---|---|
| Null | `base_value` |
| Present, including an earlier execution | `delta_value`, even if null |

| Query | Scope | Predicate | Order |
|---|---|---|---|
| Values | `P` | `c.type = 'kv' AND c.instance_id = @id` | None |

1. Start the read boundary of §3.1.
2. For a single key, point-read its `kv` ID in the selected incarnation.
3. For all keys, run Values unless `kv_version` is zero.
4. Keep only matching IDs and keys.
5. Apply the overlay to each matching row.
6. Omit null values, not empty strings.
7. Finish the read boundary, including for a missing key.
8. Return the optional string or the `HashMap<String, String>` without an ordering guarantee.

### 3.3 `get_instance_stats`

Compute `SystemStats` from the current execution and the merged values of the same instance. Count bytes of the Duroxide representation, not bytes of Cosmos DB envelopes.

1. Start the read boundary of §3.1.
2. Read the current history prefix through specification 12 using the saved header.
3. Check the decoded event count against `header.event_count`.
4. Read the merged map of §3.2 under the same boundary.
5. Compute the fields below using checked sums.
6. Finish the read boundary before accepting the sums or reporting an inconsistency.
7. Return `Ok(Some(stats))` for the materialized instance, including an empty history.

| Field | Calculation |
|---|---|
| `history_event_count` | Current event count, not the last event ID or the number of pages. |
| `history_size_bytes` | Sum of `serde_json::to_vec(&event).len()` over current events. Exclude page metadata and array separators. |
| `queue_pending_count` | Length of `carry_forward_events` on `OrchestrationStarted` at event ID `1`, else zero. Do not count stored messages. |
| `kv_user_key_count` | Number of non-null merged values, including empty strings. |
| `kv_total_value_bytes` | Sum of UTF-8 lengths of those values, excluding keys. |

Corrupt event data or a stable count mismatch is a permanent error. Do not count pages from an older execution when the current one has none.

### 3.4 Instance and execution reads

Append creates an absent header without a lock. Every page writer maintains `execution` counts and the highest ID even without terminal status.

| Query | Scope | Predicate | Order |
|---|---|---|---|
| Executions | `P` | `c.type = 'execution' AND c.instance_id = @id` | None. Sort the retained IDs locally. |

**`get_instance_info` and `get_parent_id`.**

1. Read the materialized header.
2. For `get_parent_id`, return its optional `parent_instance_id` directly.
3. For `get_instance_info`, copy the current fields into `InstanceInfo`.

| Source | Result |
|---|---|
| Header identity, name, version, parent | `instance_id`, `orchestration_name`, `orchestration_version` or `"unknown"`, `parent_instance_id` |
| Current execution | `current_execution_id`, `status` or `"Unknown"`, optional `output` |
| `created_at_ms`, `updated_at_ms` | `created_at`, `updated_at` in milliseconds since the Unix epoch |

**`get_execution_info(instance, execution_id)`.**

1. Read the header and the named `execution` by point reads in `P`.
2. Apply the marked execution rule in §2.2.
3. Copy `execution_id`, `status`, `output`, `started_at_ms` and optional `completed_at_ms` into `ExecutionInfo`.
4. Use `header.event_count` for the current execution and `execution.event_count` otherwise.
5. Validate the header before returning the result.

Use `"Running"` for a newly started execution without a reported status. Use `0` for a missing start timestamp. Never infer completion from a page count. Keep the actual stored status for retention checks.

**`list_executions` and `latest_execution_id`.**

1. For the latest ID, return the header's `current_execution_id` directly.
2. For the list, run Executions under the header boundary.
3. Exclude other incarnations and marked rows.
4. Return distinct numeric IDs in ascending order after validating the header.

**`read_history` and `read_history_with_execution_id`.** Delegate to `Provider::read` and `Provider::read_with_execution` in specification 12. Do not make a separate latest-ID call before reading history. A zero-page current execution returns an empty vector, never execution `1` by substitution. Missing pages during a prune require a fresh marker read before diagnosing corruption.

### 3.5 Instance lists, system metrics and queue depths

These calls use full-container queries, not the ready queues. Allow fan-out across all ranges of `Work`. Fail on an incomplete result. Use one `@now` from the node's clock for both depth comparisons.

| Query | Scope | Predicate | Order |
|---|---|---|---|
| Instances | All | `c.type = 'instance' AND c.state = 'active' AND IS_STRING(c.orchestration_name)` | `c.created_at_ms DESC` |
| By status | All | Instances plus `c.status = @status` | `c.created_at_ms DESC` |
| Status totals | All | Instances predicate | None. Group counts by `c.status`. |
| Execution total | All | `c.type = 'execution'` | None. Count rows. |
| Event total | All | `c.type = 'history'` | None. Sum `c.event_count`. |
| Messages | All | `c.type = 'orch_msg'` | None. Count rows. |
| Held messages | All | `c.type = 'instance' AND c.state = 'active' AND c.locked_until_ms > @now` | None. Sum `ARRAY_LENGTH(c.locked_messages)`. |
| Available activities | All | `c.type = 'work_item' AND (IS_NULL(c.locked_until_ms) OR c.locked_until_ms <= @now)` | None. Count rows. |

**`list_instances` and `list_instances_by_status`.** Project instance IDs from Instances or By status. Use the current status only. Return an empty vector for no match. Break ties in any order.

**`get_system_metrics`.**

1. Read Status totals, Execution total and Event total.
2. Sum all status groups into `total_instances`.
3. Map `Running`, `Completed` and `Failed` to their corresponding instance counters.
4. Include `ContinuedAsNew` and unknown statuses only in the total.
5. Return the execution and event sums as `total_executions` and `total_events`.

**`get_queue_depths`.**

1. Read Messages, Held messages and Available activities.
2. Compute `orchestrator_queue` by saturating subtraction of Held messages from Messages.
3. Set `worker_queue` to Available activities.
4. Set `timer_queue` to zero because Messages already includes timers.

Use zero for an empty aggregate, never for an unsuccessful query. Future visibility does not exclude a message from depth. No depth query filters on `lock_token`. Different requests can see different commits.

### 3.6 `list_children`, `get_instance_tree` and deletion membership

**Child test.** `parent_instance_id` must match the parent ID and `parent_incarnation` must match its incarnation or be null. Null attaches a client-started child by name, even after parent ID reuse. Detached starts have no parent ID.

| Query | Scope | Predicate | Order |
|---|---|---|---|
| Local children | `P(parent)` | `c.type = 'instance' AND c.parent_instance_id = @parent` | None |
| Links | `P(parent)` | `c.type = 'child_link' AND c.parent_instance_id = @parent` | None |
| Pending local starts for deletion | `P(parent)` | `c.type = 'orch_msg' AND c.source_instance_id = @parent` | None |

**`list_children`.**

1. Read the parent header under §3.1.
2. Run Local children and Links.
3. Keep materialized local children passing the child test.
4. Keep links whose IDs contain that parent incarnation.
5. Point-read each linked header in its own partition.
6. Keep materialized linked children passing the same test.
7. Validate the parent header again.
8. Return distinct direct child IDs.

**`get_instance_tree`.**

1. Put the supplied ID on a stack.
2. Pop one ID not yet visited.
3. Add that ID to `all_ids`.
4. Push its unvisited direct children from `list_children`.
5. Repeat until the stack is empty.
6. Return `InstanceTree { root_id, all_ids }`.

**Deletion and recovery.** Walk top-down. Save each incarnation, parent pair, status and ETag.

1. Start from supplied headers.
2. Run all three queries per member and incarnation.
3. Match local starts by source incarnation and parent.
4. Point-read each linked header.
5. Apply the membership table before descending.
6. Record each edge, even to an already visited member.
7. Reject cycles and conflicting identities before writing.

| Observation | Membership decision |
|---|---|
| Local or linked header passing the child test | Include, even if fenced. |
| Link to an absent header or a tombstone with this `delete_id` | Include. |
| Linked unnamed lock record before first ack | Read Due (12 §3.2) in `P(child)` for that ID, including locked inputs. Include if any `StartOrchestration` matches as below. |
| Linked header meeting none of the above tests | Do not fence. Suppress the old parent's start or cancellation during drain, then delete the stale link. |
| Matching local start, absent or unnamed active child | Include. Recheck membership if its first ack wins. |
| Explicit set omits a materialized child | Reject before a new fence, even with force. |
| New descendant during recovery | Extend the walk below the fence. |

Match `(source_instance_id, source_incarnation)` to the parent ID and incarnation. For client starts, match `parent_instance` to the parent ID alone. After reading Due, reread the header. Repeat the test if the ETag changed or the header disappeared. See [15 §2.2](15-cross-partition-messaging.md) for remote links.

### 3.7 `delete_instances_atomic`

Fence top-down, close and drain streams, then purge bottom-up.

#### Collect and check

1. Deduplicate the input IDs.
2. For an empty set, return a zero `DeleteInstanceResult`.
3. Collect the closure described in §3.6.
4. Separate tombstones and their descendants for recovery under each stored intent, regardless of `force`.
5. For new deletions, reject omitted children only if materialized: active with non-null `orchestration_name`.
6. Without force, reject running active members only if no ancestor in the set is tombstoned. Treat unknown materialized status as running.
7. Plan fence batches in ancestry order.
8. Apply the strict option to new fence batches only.

Existing intent survives unrelated preflight errors. Fence, close and purge pending members even if absent from `get_instance_tree().all_ids`.

Use one batch when possible. Each parent must be fenced first or in the same batch. Returning to an earlier partition starts another batch.

#### Fence

New intent uses `op_id` as `delete_id`. Recovery preserves `delete_id` and `delete_force`. After the first tombstone, fence every member without waiting for completion.

| Order | Operation in `P` | Condition | Effect |
|---|---|---|---|
| Each active member | Replace `instance` | `If-Match` on checked header | Retain identity, ancestry and `orchestration_name`, including null. Record known parent identity for pending children. |
| Each absent member | Create `instance` | Create-only | Fresh incarnation, known parent pair, null `orchestration_name`. |

1. Set `state = "deleted"`, `delete_id`, `delete_force` and `deleted_at_ms` from the node clock and operation.
2. Clear `lock_token`, `locked_until_ms`, `locked_messages` and `message_attempts`.
3. Submit the next fence batch.
4. Resolve the outcome using the table below.
5. Repeat for all unfenced members.
6. Walk the fenced members again to find pending children or concurrent registrations.
7. Finish fencing the discovered subtree before releasing any member.

| Outcome | Next action |
|---|---|
| Commit | Save the new ETags and session token. Invalidate local live-header entries. |
| `412`, create conflict or changed ancestry | Read affected headers again. Recheck membership and incarnation before rebuilding. Never substitute a new incarnation. |
| Changed member before the first commit | Repeat preflight for new intent only. |
| Existing tombstone | Resume its stored intent rather than writing a second tombstone. |
| Lost reply | Read every affected header. Matching tombstones prove the fence. Resume from the first unfenced member. |
| Running child after the first fence | Fence it under its current ETag, even without force. |

An earlier ack changes the ETag. A later ack fails against the old ETag. Fetch and append cannot replace tombstones.

#### Close internal streams and drain external streams

Deletion owns a tombstoned source's outbox. The regular relay never delivers from it. Specification 15 governs fresh reads of the source header, outbox and delivery record.

Keep the set until all outboxes are empty. A pending child remains internal without a header. Close the old parent's stream even if another instance now owns the name.

| Query | Scope | Predicate | Order |
|---|---|---|---|
| Pending output | `P(source)` | `c.type = 'outbox' AND c.source_instance_id = @source` | `c.seq ASC` |

1. Query Pending output for each fenced emitter.
2. Select the earliest row of its incarnation for each stream.
3. For an internal destination, close the stream as described below.
4. For destinations outside the set, use the “Deletion drain” caller row of specification 15 §3.2.
5. Require confirmed removal of the source row before advancing that stream.
6. Repeat from fresh queries until every fenced source has no pending output.

Close at the destination, separately from the source delete. An in-flight relay competes on the same delivery record.

1. Point-read `delivery` in `P(destination)` by source ID, source incarnation and destination ID.
2. If already closed, continue to confirmation.
3. If absent, create the closed delivery record with create-only semantics.
4. Otherwise replace it with `closed = true` using `If-Match` on the read ETag.
5. Preserve existing `last_seq` and `last_enqueue_id` when replacing.
6. Set `updated_at_ms` and the 30-day `ttl` on the write.
7. On conflict or unknown outcome, read the record again before deciding.
8. After proof of closure, confirm the source row as in specification 15.

Use specification 15's initial values and confirmation rules. The later sweep covers an earlier relay insertion. A losing relay observes closure before retrying. Keep the source and tombstone while delivery remains unresolved.

Detached starts are external. Hand delivered references to [specification 14 §3.5](14-work-discovery.md). Specification 15 defines retention and timing bounds.

#### Purge and release

Purge descendants first. Fencing prevents new incarnation documents. Progress assumes eventual success of retried conditional writes.

| Query | Scope | Predicate | Order |
|---|---|---|---|
| Activities | `P` | `c.type = 'work_item' AND c.instance_id = @id` | None |
| Activity bodies | `P` | `c.type = 'work_body' AND c.instance_id = @id` | None |
| All messages | `P` | `c.type = 'orch_msg' AND c.instance_id = @id` | None, no due-time filter |
| State | `P` | `c.type IN ('history','execution','kv','custom_status') AND c.instance_id = @id` | None |
| Child links | `P` | Links of §3.6 | None |

1. Verify the tombstone's incarnation and deletion identity.
2. Remove Activities with their bodies in the same batch.
3. Remove remaining bodies of the incarnation.
4. Remove State in order: `history`, `execution`, `kv`, `custom_status`.
5. Delete stale links under §3.6. Revisit any remaining child before continuing.
6. Repeat fresh queries per batch until no incarnation documents except the tombstone remain.
7. Page All messages once to collect a fixed set of IDs, including starts, timers and delayed inputs.
8. Verify the same incarnation and `delete_id` on the current tombstone before using its ETag.
9. Delete collected IDs in guarded batches, carrying each returned tombstone ETag into the next batch.
10. For a linked child, delete its exact `child_link` unconditionally in `P(parent)` before release.
11. On uncertain outcome, confirm link absence or retry that delete.
12. Release the tombstone in `P` by `If-Match` delete with the latest ETag, without checking queue emptiness.
13. Release the root last.

| Batch in `P` | Order | Operation | Condition |
|---|---|---|---|
| Incarnation | 1–100 | Delete full IDs. Keep each item with its body. | None |
| Messages | 1 | Replace the unchanged tombstone | `If-Match` on current ETag |
| Messages | 2–100 | Delete up to 99 selected `orch_msg` IDs within 2 MB including the replace | None |

After `404`, `412` or timeout, reread the header and selected IDs. Stop if incarnation or deletion identity changed or the fence disappeared. Retry surviving message IDs with the fresh guard. Incarnation-specific deletes remain unconditional. Verify missing bodies separately.

| Race | Result |
|---|---|
| Activity ack before removal | Its completion precedes the message pass. |
| Activity ack after removal | The missing `work_item` aborts the completion batch. |
| Arrival outside all committed purge batches | Survives release. Specification 12 handles stale and absent-instance inputs. |
| Stalled message batch after release | The replace fails with `404` or `412`. No message is deleted. |
| Release returns `404`, `412` or times out | Read the header again. Retry release only for the same tombstone, without another queue check. |

Scans offer survivors. A start can create a new incarnation.

#### Results

Count only committed deletes attributable to this call. Missing rows do not prove which caller removed them. Exclude uncertain counts.

| `DeleteInstanceResult` field | Contribution |
|---|---|
| `instances_deleted` | One per released tombstone with non-null `orchestration_name`. Pending children count zero. |
| `executions_deleted` | One per removed `execution`. |
| `events_deleted` | Sum `history.event_count` on removed pages. Never add the execution count again. |
| `queue_messages_deleted` | One per removed `work_item` or `orch_msg`, including timers. Exclude bodies, links, outbox and delivery records. |

### 3.8 Root deletion, bulk deletion and recovery

**`delete_instance(id, force)`.**

1. Read the header in `P(id)`.
2. For an absent or unmaterialized live root, return the missing instance error.
3. Reject direct deletion of a child even with force.
4. For a tombstone, resume the stored intent immediately.
5. Otherwise collect the deletion closure of §3.6.
6. Run §3.7 with that set and the supplied force flag.

**Shared bulk selection.** Apply all `InstanceFilter` restrictions together. `completed_before` uses milliseconds since the Unix epoch and strict inequality. The default limit is 1,000. Zero limit or an explicitly empty allowlist returns zero counts without writes.

| Query | Scope | Predicate | Order |
|---|---|---|---|
| Delete candidates | All | Instances of §3.5 plus `IS_NULL(c.parent_instance_id) AND c.status IN ('Completed','Failed')` | None |
| Prune candidates | All | Instances of §3.5, including children and running instances | None |
| Age restriction on either | Same | Add `IS_NUMBER(c.completed_at_ms) AND c.completed_at_ms < @cutoff` only when supplied | Same |

1. With an allowlist, point-read each distinct header in its own partition instead of querying all partitions.
2. Otherwise page the appropriate candidate query.
3. Apply the same status, parent and age restrictions to either path.
4. Save each candidate's ID and incarnation.
5. Apply `limit` last to distinct eligible candidates.

**`delete_instance_bulk(filter)`.**

1. Read each selected root again.
2. Skip a changed incarnation or a root that no longer matches.
3. Collect its descendants under the selected identity.
4. Skip a tree containing a materialized member other than `Completed` or `Failed`.
5. Run §3.7 without force, repeating eligibility checks only before that root's first fence.
6. Sum completed results across roots.

Skip a pre-fence running, missing or unlisted-child race. Propagate storage failures and incomplete deletions. A `ContinuedAsNew` root is not a terminal deletion candidate. A cascade can remove more instances than the number of selected roots.

**Recovery.** A repeated delete needs no waiting period. [Specification 14 §3.6](14-work-discovery.md) also passes tombstones at least 60 seconds old to this task. Age is an estimate for scheduling, never an ownership test.

1. Read the selected header again in its own partition.
2. Stop if its deletion identity no longer matches.
3. Ascend within the same deletion only while the parent still reaches this member under §3.6.
4. Recollect the subtree under §3.6, including pending links.
5. Fence all remaining members, including running children, without repeating preflight.
6. Recheck closure of every pending stream into the set under §3.7.
7. Recreate expired closed records before deleting the corresponding outbox rows.
8. Finish the drain before resuming bottom-up purge and release.

A scan returns no counts. Retries count only their own deletes. Callers must resubmit unrelated unfenced roots.

### 3.9 `prune_executions` and `prune_executions_bulk`

Pruning first hides an execution, then removes pages, then deletes the execution record. This order makes an interrupted removal distinguishable from corrupt history. It never changes the header, `kv`, `custom_status`, queues or ancestry.

1. Read the materialized header in `P`.
2. Save its incarnation and `current_execution_id` as `E`.
3. Query Executions from §3.4 for this incarnation.
4. Finish removals already marked `pruning`, regardless of the new options.
5. Sort retained IDs numerically from highest to lowest.
6. Protect the newest `max(1, keep_last.unwrap_or(1))` IDs, including `E`.
7. Apply every eligibility rule below.
8. For each selected execution, run the removal steps below.
9. Return `PruneResult` with `instances_processed = 1`, even if nothing qualified.

| Eligibility test | Required result |
|---|---|
| Identity | Same incarnation and `execution_id < E`. Never raise `E` from a later query. |
| Status | Ended. Never select `Running`, null or an unrecognized state. |
| Retention | Outside the protected IDs. `None`, `Some(0)` and `Some(1)` protect at least the current execution. |
| `PruneOptions.completed_before` | If present, require a known `completed_at_ms` strictly before the cutoff. |

An ID can only advance within an incarnation. A concurrent continue-as-new can leave one more execution than requested, but cannot make an older selection current. An execution with default metadata is not proof of completion.

**Removal of one execution.**

1. Replace its `execution` in `P` with `pruning = true` and `If-Match` on the selected ETag.
2. On conflict or unknown outcome, point-read that exact execution again.
3. Resume an existing mark or repeat eligibility before a new conditional write.
4. Enumerate its immutable page IDs from `0` through `history_pages - 1`.
5. Point-read remaining pages in bounded groups to obtain their `event_count`.
6. Delete present pages in batches of the form below.
7. After all pages are absent, point-delete `execution` in `P` with `If-Match` on the marked version.
8. Reconcile an uncertain delete by reading the same ID, never another incarnation.

| Order | Operation in `P` | Condition |
|---|---|---|
| 1 through page count in this batch | Delete the specified execution's `history` pages | None. Immutable incarnation-specific IDs. |

An empty execution needs no page batch. A `404` inside a batch requires fresh reads and resubmission of the remaining pages. If deletion removed the record concurrently, stop this removal. Count each confirmed page's events and each confirmed execution delete once. A later prune or instance deletion finishes a marked execution after a crash.

**`prune_executions_bulk(filter, options)`.**

1. Select prune candidates using §3.8.
2. Read each candidate header again before pruning.
3. Skip missing, replaced or no-longer-eligible instances.
4. Apply single-instance pruning with that header and the separate `PruneOptions`.
5. Sum `instances_processed`, `executions_deleted` and `events_deleted`.

The filter cutoff applies to the current execution. The options cutoff applies to each historical execution. Without a filter cutoff, running instances can lose eligible historical executions. Propagate storage errors instead of treating them as absent instances.

## 4. State machines

Deletion acts on a name. Pruning acts on a single execution within one incarnation.

### 4.1 Instance deletion

| State | Stored predicate |
|---|---|
| Absent | No header. Messages can exist. |
| Active | Header `state = "active"`, including an initial lock record. |
| Tombstone | Header `state = "deleted"`, whether or not documents remain. |

<img src="diagrams/sm-16-instance-deletion.svg" alt="An active or absent name can be fenced. Cleanup keeps the tombstone until release. Only an absent name can start a new incarnation." width="560">

| # | From | To | Trigger | Condition of the write | Effect |
|---|---|---|---|---|---|
| 1 | Absent | Active | Fetch or append | Create-only | Fresh incarnation |
| 2 | Active | Tombstone | Fence | Header `If-Match` | End lock and hide data |
| 3 | Absent | Tombstone | Fence pending member | Create-only | Reserve name for purge |
| 4 | Tombstone | Tombstone | Drain or purge | Stream condition, unconditional incarnation deletes or tombstone `If-Match` for messages | Advance ETag on message batches |
| 5 | Tombstone | Absent | Purge and one message pass complete, no parent link | Tombstone `If-Match` | Release name even with arrivals |

### 4.2 Execution pruning

| State | Stored predicate under a live header |
|---|---|
| Current | ID equals `current_execution_id`. |
| Historical | Lower ID and not marked, including protected rows. |
| Pruning | Lower ID and `pruning = true`. |
| Pruned | Record and pages of this previously stored execution are absent. |

<img src="diagrams/sm-16-execution-pruning.svg" alt="A successor makes an execution historical. A conditional mark hides eligible history before any page deletion. The record goes last." width="560">

| # | From | To | Trigger | Condition of the write | Effect |
|---|---|---|---|---|---|
| 1 | None | Current | First pages | Header condition in specification 12 | Record counts |
| 2 | Current | Historical | Higher ID commits | Header `If-Match` | Retain lower ID |
| 3 | Historical | Pruning | Eligible under §3.9 | Execution `If-Match` | Hide execution |
| 4 | Pruning | Pruning | Delete pages | None | Remove exact page IDs |
| 5 | Pruning | Pruned | No pages remain | Marked record `If-Match` | Remove execution |

## 5. Traces

Times are Pacific. Short letters stand for distinct UUIDs.

### 5.1 Force, reuse and a late activity ack

| Time | Node | Change |
|---|---|---|
| 10:00:10 | C | Fence running `order-42`, incarnation `u`, ETag `e1` to `e2`. B still runs `ReserveLamp`. |
| 10:00:11 | C | Deliver to detached `audit-9`. Confirm `outbox\|order-42\|u\|000000000001`. |
| 10:00:12 | C | Delete `work_item\|order-42\|u\|1\|2` and state. One message batch advances `e2` to `e3`. Release with `e3`. |
| 10:00:13 | A | Start `order-42` as `v`. Schedule activity `2` under `v`. |
| 10:00:14 | B | Ack addresses `u`. The missing item aborts the batch. No completion reaches `v`. |

### 5.2 Crash before a remote child fence

| Time | Node | Change |
|---|---|---|
| 10:10:00 | A | Fence `order-42` with force and `delete_id = d`. Stop before fencing linked `shipment-8`. |
| 10:11:05 | B | Scan finds `d`. The parent's link still names `shipment-8`. Create its absent header as a tombstone. |
| 10:11:06 | B | Close the stream into `shipment-8`. Confirm the pending child start without delivery. |
| 10:11:07 | B | Purge the child. Delete its link at `order-42`. Release the child, then purge and release the parent. |

## 6. Invariants

1. A tombstone has a deletion identity, no instance lock and no locked messages.
2. Every removed state row belongs to the selected incarnation.
3. Internal stream closure precedes deletion's confirmation of a suppressed output.
4. A tombstone outlives its member's pending output.
5. A marked execution has a lower ID than the current execution and is not running.
6. A prune leaves every key-value and custom status document unchanged.
7. Every message batch replaces the matching tombstone. Release requires one pass, not an empty queue.
8. A linked member stays fenced through purge and removal of its parent link.

## 7. Failure cases

Restart from stored evidence, not the last request sent.

| Failure | Result | Recovery |
|---|---|---|
| During reads or preflight | No new intent | Restart with fresh headers. Resume stored intent independently. |
| Between fences | Partial visibility | Recollect from the fenced ancestor. Fence remaining members regardless of status. |
| Stop before confirmation | Only deletion owns the tombstoned source's outbox. Regular relays skip it. | Recovery closes internal streams again before deleting outbox rows. Recheck external delivery under specification 15. |
| Interrupted purge | Tombstone remains | Resume incarnation cleanup after drain. If the pass was lost, collect once under the same fence. |
| New arrivals before release | Queue may remain nonempty | Finish the selected IDs and release. Do not repeat the pass for arrivals. |
| Stop after child purge | Link remains | Recheck §3.6 membership. Remove the link before release. |
| Stop after unlink | Child remains fenced | The tombstone scan recovers and releases the child independently. |
| Lost release reply | Name may be free or reused | Check identity as in §3.7. Never fence a replacement as a retry. |
| Between prune requests | Mark hides partial history | Finish marked removals on next prune or deletion. |
| Between bulk candidates | Earlier commits stand | Reapply the filter to remaining instances. |

## 8. Contract coverage

These are validation targets, not measured results.

| Validation module or test group | How the design meets it |
|---|---|
| `management`, `custom_status`, `kv_store` | §§3.1–3.5 distinguish clears, empty strings, missing values and merged byte counts. |
| `multi_execution` | §3.4 keeps anonymous execution history and the highest pointer. |
| `test_list_children` | Root returns only its two children. The second returns only the grandchild. Leaf and missing IDs return empty lists. |
| `test_delete_get_instance_tree` | Four IDs from the root. One from the leaf. |
| Tree then atomic delete | Omitted pending children are purged but not counted. Omitted materialized children block a new deletion. |
| Interrupted forced cascade | A non-force retry resumes the tombstone and fences its running child. |
| Stop after unlink | The child ID stays reserved until the scan releases its tombstone. |
| Linked first lock | Fence a matching start. Otherwise remove only the stale link. |
| Resume a stalled message purge after release | The guarded batch rolls back. A replacement's start remains available. |
| `test_cascade_delete_hierarchy` | Reject direct child deletion even with force. Root deletion removes all four instances and at least four executions. |
| `test_delete_instance_bulk_cascades_to_children` | Delete three roots and four children. Return `instances_deleted = 7`. |
| `test_kv_delete_instance_with_children` | Neither parent's nor child's values remain. |
| Stale activity and force races | §§3.7–3.8 and §5 cover invalid tokens and reuse. |
| `bulk_deletion`, `prune` | §§3.8–3.9 separate root and history cutoffs. Pruning preserves running executions. |

### Deviations from the contract

| Contract point | Provider behavior |
|---|---|
| Atomic deletion | Only the fence is atomic for one partition within 100 operations and 2 MB. Multiple batches roll forward without rollback. Unfenced unrelated roots require caller retry. |
| Deletion without force | A child that starts running after the check can be deleted. The first tombstone makes the cascade unconditional. |
| Atomic orphan check | Traversal is not transactional. Direct registration and a child's first ack can race collection even without force. A direct child can be absent from the cascade. |
| Worker cleanup | Workers can still fetch until purge. An ack can insert a completion before removal. External effects do not roll back. |
| Visibility | Physical totals can include residual rows. Other nodes can lag without session tokens. No global snapshot. |
| Atomic pruning | Marks hide individual executions. A failure can leave a subset marked, or physical cleanup unfinished until another prune or deletion. |
| Counts after interruption | Only the completing call's confirmed deletes count. Background recovery returns no counts. |

## 9. Cost

Estimates exclude retries. Each query can take several pages. `H` counts current pages and `L` counts linked children.

| Call | Point reads | Queries | Writes or batches |
|---|---|---|---|
| Header only or unchanged status | 1 | 0 | 0 |
| Changed status, single key or execution info | 3 | 0 | 0 |
| Map or execution list | 2 | 0–1 | 0 |
| Stats | `2 + H` plus history metadata | 0–1 | 0 |
| Global list / metrics / depths | 0 | 1 / 3 / 3 across all ranges | 0 |
| Direct children | `2 + L` | 2 | 0 |
| Deletion | At least one per member | Closure, incarnation queries and one message pass | Fences, streams, purges including one replace per message batch, releases |
| Prune | Header plus selected pages | 1 | Mark, page batches and final delete per execution |

## 10. Open points

| # | Point | Proposal |
|---|---|---|
| 1 | `strict_single_partition_delete` | Default off. Reject more than one fence batch before writing when enabled. |
| 2 | Batch error detail in the Rust SDK | To confirm. Reconcile all members if the failed index is unavailable. |
| 3 | Independent recovery below a fenced ancestor | Model recovery of a child before the ancestor drains in TLA+. Check stream closure before release. |
| 4 | Ambiguous first lock | Model a delayed start missing from Due and a colliding start naming the parent while an unrelated start holds the lock. |

## Source references

| Topic | Pinned Duroxide source |
|---|---|
| Status, values and statistics | [Provider](https://github.com/microsoft/duroxide/blob/5d9d53bb38c51bf2174a4ae8387016c55399703d/src/providers/mod.rs#L2150-L2192) |
| Reads and hierarchy | [ProviderAdmin](https://github.com/microsoft/duroxide/blob/5d9d53bb38c51bf2174a4ae8387016c55399703d/src/providers/mod.rs#L2296-L2636) |
| Deletion and pruning | [Contracts](https://github.com/microsoft/duroxide/blob/5d9d53bb38c51bf2174a4ae8387016c55399703d/src/providers/mod.rs#L2637-L2777) |
| Filters and results | [Management types](https://github.com/microsoft/duroxide/blob/5d9d53bb38c51bf2174a4ae8387016c55399703d/src/providers/management.rs#L344-L496) |
| Children, cascades and late acknowledgements | [Deletion tests](https://github.com/microsoft/duroxide/blob/5d9d53bb38c51bf2174a4ae8387016c55399703d/src/provider_validation/deletion.rs) |
