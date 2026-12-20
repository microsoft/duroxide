# Management and deletion

**Detailed specification 16 · Duroxide provider for Azure Cosmos DB · Draft 1 (December 19, 2026)**

Single-instance reads use point reads or single-partition queries gated on the `instance` header. System lists, metrics and queue depths run indexed queries across all partitions under Session consistency. Deletion writes tombstones to fence turns and hide instances, sweeps documents bottom-up while delivering external `outbox` items, and deletes tombstones last.

This specification depends on the [high-level design](01-high-level-design.md), [data model](10-data-model.md), [leases and locks](11-leases-and-locks.md), [orchestration turn](12-orchestration-turn.md), [activities and sessions](13-activities-and-sessions.md), [work discovery](14-work-discovery.md) and [cross-partition messaging](15-cross-partition-messaging.md).

## 1. Scope

`Provider::as_management_capability` returns `Some(self as &dyn ProviderAdmin)`. The provider also implements `ManagementProvider` by delegating each method to the matching `ProviderAdmin` call (`read_execution` calls `read_history_with_execution_id`). Core history calls `read`, `read_with_execution` and `append_with_execution` belong to [orchestration turn](12-orchestration-turn.md).

| Call or task | Trait | Scope | Purpose |
|---|---|---|---|
| `as_management_capability` | `Provider` | None | Exposes `&dyn ProviderAdmin` to clients, workers and gauges. |
| `get_custom_status` | `Provider` | 1 partition | Returns custom status and version when newer than caller version. |
| `get_kv_value` / `get_kv_all_values` | `Provider` | 1 partition | Reads one merged key or the full merged map of an active instance. |
| `get_instance_stats` | `Provider` | 1 partition | Computes UTF-8 byte sizes and counts for current execution and KV. |
| `list_instances` / `list_instances_by_status` | Admin, Mgmt | All partitions | Lists active instance IDs (optionally by `status`), newest first. |
| `list_executions` / `latest_execution_id` | Admin, Mgmt | 1 partition | Lists ascending execution IDs, or returns highest ID (default `1`). |
| `read_history_with_execution_id` / `read_history` | Admin, Mgmt | 1 partition | Delegates to `Provider::read_with_execution` and `Provider::read`. |
| `get_instance_info` / `get_execution_info` | Admin, Mgmt | 1 partition | Reads summary metadata of an instance or one execution. |
| `get_system_metrics` / `get_queue_depths` | Admin, Mgmt | All partitions | Aggregates instance/execution/event totals and items that are not locked. |
| `get_parent_id` / `list_children` / `get_instance_tree` | `ProviderAdmin` | 1 or tree partitions | Reads parent, direct children (co-located and linked) and full hierarchy. |
| `delete_instances_atomic` | `ProviderAdmin` | Listed partitions | Validates, tombstones and removes a closed set of instances. |
| `delete_instance` / `delete_instance_bulk` | `ProviderAdmin` | Tree / all partitions | Deletes one root hierarchy, or cascades terminal roots matching a filter. |
| `prune_executions` / `prune_executions_bulk` | `ProviderAdmin` | 1 / all partitions | Deletes qualifying historical `execution` and `history` documents. |
| Tombstone sweep | Background | 1 feed range | Finishes physical removal of stale tombstones during range scans. |

## 2. Stored state

All documents follow the [data model](10-data-model.md). Before the first turn commits metadata, `fetch_orchestration_item` creates `instance` with `orchestration_name = null`. Two visibility rules apply:

1. **Materialized instance.** Instance-level calls require `header.state == "active"` and non-null `header.orchestration_name`. This governs `get_instance_info`, `get_instance_stats`, `get_parent_id`, `list_children`, `list_instances*`, `get_system_metrics`, `delete_instance_bulk` and `prune_executions`.
2. **Execution scope.** `list_executions`, `get_execution_info` and `read_history*` return stored `execution` and `history` documents unless `header.state == "deleted"`. Test fixtures that ack an execution without `orchestration_name` therefore work, while tombstones hide all data at once.

| Document | Container | Read by | Written or deleted by |
|---|---|---|---|
| `instance` | `Work` | Single reads, lists, metrics, depths, tree, delete, prune | Replaced to `state = "deleted"` in Phase 1; deleted last in Phase 3. |
| `execution`, `history` | `Work` | `list_executions`, `get_execution_info`, `get_instance_stats`, metrics, `read_history*` | Deleted in Phase 2 Step 16 and by `prune_executions`. |
| `work_item`, `work_body` | `Work` | `get_queue_depths`, Phase 2 | Deleted first in Phase 2 Step 12, before `orch_msg`. |
| `orch_msg` | `Work` | `get_queue_depths`, Phase 2 | Created in `dest_pk` during `outbox` drain; deleted in Phase 2 Step 13. |
| `kv`, `custom_status` | `Work` | `get_kv_*`, `get_custom_status`, `get_instance_stats`, Phase 2 | Deleted in Phase 2 Step 15; preserved across `prune_executions`. |
| `outbox`, `delivery` | `Work` | Phase 2 outbox drain | `outbox` deleted or drained in Step 14; `delivery` kept until `ttl` expiry. |
| `child_link` | `Work` | `list_children`, `delete_instance`, `delete_instances_atomic` | Deleted in Phase 2 Step 17 after linked child partitions are gone. |
| `session_lock` | `Leases` | None here | Never deleted here; reaped by `cleanup_orphaned_sessions`. |

This specification adds two fields and eight `Work` index paths beyond Draft 1 of the [data model](10-data-model.md).

| Addition | Location | Type or path | Reason |
|---|---|---|---|
| `completed_at_ms` | `instance` | `number` or `null` | Terminal timestamp of `current_execution_id` (reset on continue-as-new) for `InstanceFilter`. |
| `event_count` | `history` | `number` | `events.len()` written once per page so event sums stay index-backed. |
| `/state/?`, `/orchestration_name/?` | `Work` index | Indexed paths | Filter `state = 'active'` and `IS_STRING(c.orchestration_name)`. |
| `/created_at_ms/?`, `/completed_at_ms/?` | `Work` index | Indexed paths | Support `ORDER BY c.created_at_ms DESC` and `c.completed_at_ms < @cutoff`. |
| `/lock_token/?`, `/locked_until_ms/?` | `Work` index | Indexed paths | Filter items that are not locked in `get_queue_depths`. |
| `/event_count/?`, `/source_instance_id/?` | `Work` index | Indexed paths | Support `SUM(c.event_count)` on `history` and Phase 2 `outbox` lookups. |

## 3. Algorithms

Every request uses Session consistency with the provider's session-token cache. Transient errors (`429`, `408`, `503`, timeouts) return `ProviderError::retryable` after SDK retries; validation, missing-item and precondition errors return `ProviderError::permanent`. Read calls mutate nothing, so callers retry lost replies directly.

Helper `read_materialized_header(id)` computes `pk = partition_key(id)`, point-reads `"instance|" + key(id)` in `pk` with no condition, and returns `Some((pk, header))` only if found with `state == "active"` and non-null `orchestration_name`.

### 3.1 Custom status read (`get_custom_status`)

1. Call `read_materialized_header(instance)`. If `None`, or `header.custom_status_version <= last_seen_version`, return `Ok(None)`.
2. Point-read `"custom_status|" + key(instance)` in `pk` with no condition.
3. On `404`, re-read `"instance|" + key(instance)` once: if absent or `state != "active"`, return `Ok(None)`; else return `ProviderError::retryable`.
4. If `doc.instance_id != instance` or `doc.version <= last_seen_version`, return `Ok(None)`.
5. Return `Ok(Some((doc.value, doc.version)))`. A `null` `doc.value` maps to `Some((None, version))` for a clear.

### 3.2 Key-value reads (`get_kv_value` and `get_kv_all_values`)

The [orchestration turn specification](12-orchestration-turn.md) defines the base and delta views on `kv`. Because an earlier execution's delta counts as merged into base without rewriting `kv`, one rule resolves every client read:

```text
client_kv_overlay(d):
    if d.delta_execution_id is not null: return d.delta_value   # "" is present; null is cleared
    return d.base_value                                         # "" is present; null is absent
```

**`get_kv_value(instance, kv_key)`:**

1. Compute `pk = partition_key(instance)` and issue `read_many` in `pk` for `["instance|" + key(instance), "kv|" + key(instance) + "|" + key(kv_key)]` with no condition.
2. If the header is absent, `state != "active"`, or `orchestration_name` is `null`, return `Ok(None)`.
3. If `kv` is absent, `kv.instance_id != instance`, or `kv.key != kv_key`, return `Ok(None)`.
4. Return `Ok(client_kv_overlay(kv))`.

**`get_kv_all_values(instance)`:**

1. Call `read_materialized_header(instance)`. If `None` or `header.kv_version == 0`, return `Ok(HashMap::new())`.
2. Query single partition `pk` with no condition: `SELECT c.key, c.base_value, c.delta_execution_id, c.delta_value FROM c WHERE c.type = 'kv' AND c.instance_id = @instance_id`.
3. Insert `(d.key, v)` for each row where `v = client_kv_overlay(d)` is a non-null string, and return the map.

### 3.3 Instance statistics and byte counts (`get_instance_stats`)

Every byte field in `SystemStats` measures exact UTF-8 byte length rather than character count.

| Field | Definition |
|---|---|
| `history_event_count` | Event count across `history` pages `0 .. header.history_pages - 1` of `header.current_execution_id`. |
| `history_size_bytes` | Sum of `serde_json::to_vec(&event).len()` in UTF-8 bytes, excluding Cosmos DB page metadata. |
| `queue_pending_count` | Length of `carry_forward_events` on `OrchestrationStarted` at `event_id == 1` (`0` if absent), not `orch_msg` count. |
| `kv_user_key_count` | Count of `kv` documents where `client_kv_overlay(d)` is non-null (`""` counts as `1`). |
| `kv_total_value_bytes` | Sum of `v.len()` in UTF-8 bytes across non-null merged values, excluding keys and tombstones. |

1. Call `read_materialized_header(instance)`. If `None`, return `Ok(None)`. Set `exec_id = header.current_execution_id` and `pages = header.history_pages`.
2. If `pages > 0`, `read_many` pages `0 .. pages - 1` (`"history|" + key(instance) + "|" + exec_id + "|" + format("{:08}", p)`) in `pk` with no condition.
3. If a page returns `404`, re-read the header once: if absent or `state != "active"`, return `Ok(None)`; if `current_execution_id != exec_id`, restart step 1 once; else return `ProviderError::retryable`.
4. Deserialize events (permanent error on corrupt JSON), count events, sum serialized UTF-8 byte lengths, and read `carry_forward_events` from `event_id == 1`.
5. If `header.kv_version > 0`, run the single-partition `kv` query of section 3.2, apply `client_kv_overlay`, and count live keys and value UTF-8 bytes. Return `Ok(Some(SystemStats { ... }))`.

### 3.4 Single-instance admin reads

All six calls operate in `pk = partition_key(instance)` with no write condition:

1. **`get_instance_info(instance)`:** Call `read_materialized_header(instance)`. If `None`, return permanent `"Instance {instance} not found"`. Map header fields (`orchestration_version` defaults to `"unknown"`, `status` defaults to `"Running"`, timestamps from `created_at_ms` and `updated_at_ms`) into `InstanceInfo`.
2. **`get_execution_info(instance, execution_id)`:** Issue `read_many` in `pk` for `"instance|" + key(instance)` and `"execution|" + key(instance) + "|" + execution_id`. If the header has `state == "deleted"` or `execution` is absent, return permanent `"Execution {execution_id} not found for instance {instance}"`. Use `execution.event_count` when `completed_at_ms` is set; while `completed_at_ms` is `null`, query `pk` for `SELECT VALUE SUM(c.event_count) FROM c WHERE c.type = 'history' AND c.instance_id = @instance_id AND c.execution_id = @execution_id` (coalescing `null` to `0`).
3. **`list_executions(instance)`:** Point-read `"instance|" + key(instance)` in `pk`; if `state == "deleted"`, return `Ok(Vec::new())`. Query `pk` for `SELECT VALUE c.execution_id FROM c WHERE c.type = 'execution' AND c.instance_id = @instance_id`, sort ascending in memory, and return.
4. **`latest_execution_id(instance)`:** Point-read `"instance|" + key(instance)` in `pk`. Return `Ok(1)` on `404` or `state == "deleted"`, else `Ok(header.current_execution_id)`.
5. **`read_history_with_execution_id` and `read_history`:** Delegate to `Provider::read_with_execution` and `Provider::read` ([orchestration turn](12-orchestration-turn.md)), returning empty vectors when `state == "deleted"`.

### 3.5 Cross-partition lists, metrics and queue depths

Each call queries `Work` with `FeedScope::full_container` and `max_fan_out = u32::MAX` (overriding the 100-partition SDK default).

| Method | Cross-partition SQL query on `Work` | Aggregation |
|---|---|---|
| `list_instances` | `SELECT VALUE c.instance_id FROM c WHERE c.type = 'instance' AND c.state = 'active' AND IS_STRING(c.orchestration_name) ORDER BY c.created_at_ms DESC` | Collect IDs. |
| `list_instances_by_status` | Same query plus `AND c.status = @status` before `ORDER BY`. | Collect IDs. |
| `get_system_metrics` (q1) | `SELECT c.status, COUNT(1) AS cnt FROM c WHERE c.type = 'instance' AND c.state = 'active' AND IS_STRING(c.orchestration_name) GROUP BY c.status` | Sum all into `total_instances`; map `Running` (plus `null`), `Completed`, `Failed`; `ContinuedAsNew` adds only to total. |
| `get_system_metrics` (q2, q3) | q2: `SELECT VALUE COUNT(1) FROM c WHERE c.type = 'execution'`; q3: `SELECT VALUE SUM(c.event_count) FROM c WHERE c.type = 'history'` | Coalesce `null` to `0` for `total_executions` and `total_events` (run concurrently with q1). |
| `get_queue_depths` (q1, q2) | q1: `SELECT VALUE COUNT(1) FROM c WHERE c.type = 'orch_msg'`; q2: `SELECT VALUE SUM(ARRAY_LENGTH(c.locked_messages)) FROM c WHERE c.type = 'instance' AND c.state = 'active' AND IS_STRING(c.lock_token) AND c.locked_until_ms > @now_ms` | `orchestrator_queue = q1.saturating_sub(q2)`; `timer_queue = 0`. |
| `get_queue_depths` (q3) | `SELECT VALUE COUNT(1) FROM c WHERE c.type = 'work_item' AND (IS_NULL(c.lock_token) OR c.locked_until_ms <= @now_ms)` | Coalesce `null` to `0` for `worker_queue`. |

**Session consistency visibility:**

1. **Same process.** Shared `ContainerClient` session tokens advance on every acknowledged write. Subsequent reads and fan-out queries in that process attach those tokens and reflect every acknowledged write at once.
2. **Another process.** Without shared session tokens, another process sees single-region replica convergence lag (an estimate of a few milliseconds). Neither mode provides an atomic multi-partition snapshot.

### 3.6 Hierarchy navigation (`get_parent_id`, `list_children` and `get_instance_tree`)

In the [data model](10-data-model.md), a **tree** is one logical partition. In `ProviderAdmin`, `InstanceTree` means sub-orchestration ancestry across partitions (`shipment-8` under `order-42`). Two paths write `"child_link|" + key(parent_id) + "|" + key(child_id)` in `partition_key(parent_id)`. The parent turn's batch writes it on child start; a non-co-located child's first ack also creates it (ignoring `409`) for direct test enqueues.

1. **`get_parent_id(id)`:** Call `read_materialized_header(id)`. If `None`, return permanent `"Instance {id} not found"`; else return `Ok(header.parent_instance_id)`.
2. **`list_children(id)`:** Call `read_materialized_header(id)`; if `None`, return `Ok(Vec::new())`. Query `pk` for `(c.type = 'instance' AND c.parent_instance_id = @id AND c.state = 'active' AND IS_STRING(c.orchestration_name)) OR (c.type = 'child_link' AND c.parent_instance_id = @id)`. Keep co-located `instance_id` rows. For each `child_link`, point-read `"instance|" + key(child_instance_id)` in `child_pk`; keep it only if materialized and `parent_instance_id == Some(id)`. Deduplicate and return.
3. **`get_instance_tree(id)`:** Traverse iteratively from `stack = [id]` with `visited`, pushing `self.list_children(&cur).await?`, and return `InstanceTree { root_id: id, all_ids }`.

### 3.7 Atomic and multi-partition deletion (`delete_instances_atomic`)

This section settles open decision 4 of the [high-level design](01-high-level-design.md). Standard Cosmos DB bounds a transactional batch to one partition, 100 operations and 2 MB. The protocol gives single-LSN logical deletion inside one partition and restartable fenced deletion across partitions.

1. If `ids` is empty, return default zeros. Otherwise deduplicate `ids` into `unique_ids` and group by `pk = partition_key(id)`.
2. If optional `strict_single_partition_delete` (default `false`) is on and `groups.len() > 1` or `unique_ids.len() > 100`, return `ProviderError::permanent`.
3. In each `pk`, `read_many` `"instance|" + key(id)` for `groups[pk]` and record each header and `_etag`.
4. When `force` is `false`, reject any materialized header with `status == "Running"` or `null` using `"Instance {id} is still running; set force=true or cancel first"`.
5. Query `pk` for orphans: `(c.type = 'instance' AND c.state = 'active' AND IS_STRING(c.orchestration_name) AND ARRAY_CONTAINS(@all_ids, c.parent_instance_id)) OR (c.type = 'child_link' AND ARRAY_CONTAINS(@pk_ids, c.parent_instance_id))`.
6. If any `type == "instance"` row has `c.instance_id` outside `unique_ids`, abort with the permanent orphan error below.
7. For each `child_link` with `child_instance_id` outside `unique_ids`, point-read `"instance|" + key(child_instance_id)` in `child_pk`. If materialized with `parent_instance_id == Some(c.parent_instance_id)`, abort with the orphan error.
8. **Phase 1 (top-down tombstones).** Order `groups` with ancestors before linked descendants, breaking ties by `pk`.
9. In each `pk`, split live (`state == "active"`) headers into chunks of up to 100 (and 2 MB) and submit one batch per chunk:

| # | Operation in `pk` | Target | Condition | Updated fields |
|---|---|---|---|---|
| 1..K | Replace | `"instance\|" + key(id)` | `If-Match` (`_etag`) | `state = "deleted"`, `lock_token = null`, `locked_until_ms = null`, `locked_messages = []`, `message_attempts = {}`, `updated_at_ms = now_ms`. |

10. On `412`, a turn changed a header (possibly starting or spawning a child); re-read `groups[pk]` and repeat from step 4 before retrying.
11. **Phase 2 (bottom-up removal).** Reverse partition order so leaf child partitions finish before parents. In each `pk` (`S = groups[pk]`), run steps 12 to 17 using batches of up to 100 deletes (dropping `404` items and resubmitting).
12. **Work items first.** Query `c.type = 'work_item' AND ARRAY_CONTAINS(@ids, c.instance_id)` in `pk`. Delete each `work_item` (`+1` to `queue_messages_deleted`) and `"work_body|" + ...` when `has_body` is `true`.
13. **Orchestrator messages second.** Query `c.type = 'orch_msg' AND ARRAY_CONTAINS(@ids, c.instance_id)` in `pk`, delete all (including timers), and add to `queue_messages_deleted`.
14. **Outbox third.** Query `c.type = 'outbox' AND ARRAY_CONTAINS(@ids, c.source_instance_id) ORDER BY c.seq ASC` in `pk`. If `dest_instance_id` is in `unique_ids`, delete `outbox` and set grace `ttl` on `"delivery|" + delivery_id` in `dest_pk` (ignoring `404`). Else deliver to `dest_pk` ([cross-partition messaging](15-cross-partition-messaging.md)), confirm and delete `outbox`.
15. **KV and custom status fourth.** Query `(c.type = 'kv' OR c.type = 'custom_status') AND ARRAY_CONTAINS(@ids, c.instance_id)` in `pk` and delete all.
16. **History and executions fifth.** Query `(c.type = 'history' OR c.type = 'execution') AND ARRAY_CONTAINS(@ids, c.instance_id)` in `pk`, sum `event_count` into `events_deleted` and `execution` rows into `executions_deleted`, and delete all.
17. **Child links sixth.** Query `c.type = 'child_link' AND ARRAY_CONTAINS(@ids, c.parent_instance_id)` in `pk` and delete all. Keep `delivery` records in `pk` and `session_lock` records in `Leases`.
18. **Phase 3 (tombstone delete).** Delete `"instance|" + key(id)` for `S` in batches of up to 100 with `If-Match` on each tombstone `_etag` (`404` or `412` counts as done).
19. Set `instances_deleted = unique_ids.len() as u64` and return `Ok(result)`.

| Batch kind in `pk` | Ordered operations (at most 100 per batch, 2 MB) | Condition per item |
|---|---|---|
| Phase 2 child-document batch | `Delete` of matched IDs for the current step (12, 13, 14, 15, 16 or 17) | None (drop `404` items and resubmit) |
| Phase 3 tombstone batch | `Delete` of `"instance\|" + key(id)` for each `id` in `S` | `If-Match` on tombstone `_etag` |

**Fencing, ID reuse and crash recovery:**

- **Turn fencing.** Phase 1 changes `_etag`, sets `state = "deleted"` and clears `lock_token`. Late turn acks, renewals and abandons fail with `412` and return permanent `Invalid lock token`.
- **Activity fencing.** `ack_work_item` checks only the `work_item` ETag. Deleting `work_item` (step 12) before `orch_msg` (step 13) fences every case. An ack after step 12 fails with `404` (or `412` after recreation); an ack before step 12 writes an unfetchable `orch_msg` removed in step 13.
- **Outbox and client enqueues.** Retained `delivery` records in `pk` turn duplicate relay retries into `409` confirmations without inserting `orch_msg`. First deliveries or client `enqueue_for_orchestrator` writes arriving before step 13 are deleted; non-start arrivals after Phase 3 are dropped or ignored as orphan messages.
- **Same ID created again.** Tombstones vanish in Phase 3 only after all child documents and outgoing `outbox` items are gone. A new start creates a header with a fresh UUID `incarnation`, `current_execution_id = 1` and `next_emit_seq = 1`, preventing `delivery_id` and `outbox` collisions and rejecting stale activity tokens.
- **Crash recovery.** Phases 2 and 3 are idempotent, and Phase 3's `If-Match` prevents deleting a recreated header. Repeated `delete_instance` or `delete_instances_atomic` calls resume at once; the range scan and `fetch_orchestration_item` sweep tombstones once `now_ms - updated_at_ms >= 30_000` so live deletes keep accurate counters.

| Reader call | `Active` | `Tombstone` / `Removing` | `Gone` |
|---|---|---|---|
| `get_instance_info`, `get_parent_id`, `prune_executions` | Live metadata | Permanent `not found` error | Permanent `not found` error |
| `get_custom_status`, `get_kv_value`, `get_instance_stats` | Live values/stats | `Ok(None)` | `Ok(None)` |
| `get_kv_all_values`, `list_executions`, `read`, `list_children` | Live data | Empty map or vector | Empty map or vector |
| `list_instances*`, `total_instances` | Included | Excluded (`state = 'active'`) | Excluded |
| `total_executions`, `total_events`, `get_queue_depths` | Included | May include residual child docs until steps 12, 13, 16 finish | Excluded |

| Error case | Permanent `ProviderError` message | Client / test match |
|---|---|---|
| Missing instance | `"Instance {id} not found"` | `"not found"` -> `InstanceNotFound` |
| Running (`force == false`) | `"Instance {id} is still running; set force=true or cancel first"` | `"still running"` -> `InstanceStillRunning` |
| Direct child delete | `"Cannot delete sub-orchestration {id} directly; delete the root instance instead"` | `"sub-orchestration"`, `"delete the root"` -> `CannotDeleteSubOrchestration` |
| Unlisted child | `"Cannot delete: instance {parent_id} has unlisted child {child_id} created after tree traversal; re-fetch tree and retry"` | `"child"`, `"tree"` -> `ClientError::Provider` |

### 3.8 Root cascade, bulk deletion and tombstone sweep

**`delete_instance(id, force)`** overrides the trait default so a crashed root tombstone (`state == "deleted"`) resumes instead of failing `get_parent_id`:

1. Point-read `"instance|" + key(id)` in `pk`. If `404`, or (`state == "active"` and `orchestration_name` is `null`), return permanent `"Instance {id} not found"`.
2. If `header.parent_instance_id` is non-null (in `"active"` or `"deleted"`), return permanent `"Cannot delete sub-orchestration {id} directly; delete the root instance instead"`.
3. If `state == "active"`, run `tree = self.get_instance_tree(id).await?` and `self.delete_instances_atomic(&tree.all_ids, force).await`.
4. If `state == "deleted"`, traverse `"active"` and `"deleted"` co-located children plus remaining `child_link` edges from `id`, then call `self.delete_instances_atomic(&all_ids, force).await`.

**`delete_instance_bulk(filter)` policy:** Unlike SQLite (which selects `ContinuedAsNew` roots and forces deletion), only `Completed` and `Failed` roots qualify, and cascading uses `force = false`:

1. Set `limit = filter.limit.unwrap_or(1000) as usize`; return zeros if `limit == 0` or `filter.instance_ids == Some(empty)`.
2. Select up to `limit` materialized root IDs (`parent_instance_id == null`, `status` in `{"Completed", "Failed"}`, optional `completed_at_ms < cutoff`) via `read_many` when `instance_ids` is `Some`, or full-container `SELECT TOP @limit` when `None`.
3. For each `root_id`, gather `get_instance_tree(&root_id)` and call `delete_instances_atomic(&tree.all_ids, false)`. Skip `"still running"` or `"unlisted child"` races; propagate storage errors; return summed counts.

**Tombstone sweep:** Each periodic range scan ([work discovery](14-work-discovery.md)) queries `c.type = 'instance' AND c.state = 'deleted' AND c.updated_at_ms <= @now_minus_30s`. It runs steps 11 to 18 of section 3.7 on stale roots and orphan leaves.

### 3.9 Execution pruning (`prune_executions` and `prune_executions_bulk`)

`prune_executions(instance_id, options)` deletes historical `history` pages and `execution` documents in `pk = partition_key(instance_id)` without touching `kv` or `custom_status`.

1. Call `read_materialized_header(instance_id)`. If `None`, return permanent `"Instance {instance_id} not found"`.
2. Query single partition `pk`: `SELECT c.id, c.execution_id, c.status, c.completed_at_ms, c.history_pages, c.event_count FROM c WHERE c.type = 'execution' AND c.instance_id = @instance_id`.
3. Set `effective_current = max(header.current_execution_id, max_seen_execution_id)` to protect both the observed current execution and any concurrent continue-as-new successor.
4. Sort returned executions by `execution_id` descending. If `options.keep_last` is `Some(n)` with `n > 0`, put the first `n` IDs into `keep_set`; `None`, `Some(0)` and `Some(1)` all keep at least `effective_current`.
5. Keep candidates where `e.execution_id < effective_current`, `e.status` is neither `None` nor `Some("Running")`, `e.execution_id` is outside `keep_set`, and optional `e.completed_at_ms < cutoff` holds.
6. If none qualify, return `Ok(PruneResult { instances_processed: 1, executions_deleted: 0, events_deleted: 0 })`.
7. For each qualifying `e`, list `"history|" + key(instance_id) + "|" + e.execution_id + "|" + format("{:08}", p)` for `p` in `0 .. e.history_pages`, then `"execution|" + key(instance_id) + "|" + e.execution_id`.
8. Pack deletes into batches of up to 100 operations. Keep all deletes of one execution in one batch whenever `e.history_pages + 1 <= 100`. When one execution has 100 or more pages, delete leading 100-page chunks first; delete the final pages with `execution` so crash retries still find `e`.
9. Execute each batch in `pk` (dropping `404` items on retry). Sum `executions_deleted` and `events_deleted`, and return `PruneResult` with `instances_processed = 1`.

| # | Prune batch operation in `pk` | Target | Condition |
|---|---|---|---|
| 1..M | Delete | `"history\|" + key(instance_id) + "\|" + exec_id + "\|" + page_8d` | None (drop `404` on retry) |
| M+1 | Delete (only in final chunk of `exec_id`) | `"execution\|" + key(instance_id) + "\|" + exec_id` | None (drop `404` on retry) |

**`prune_executions_bulk(filter, options)`:**

1. Set `limit = filter.limit.unwrap_or(1000) as usize`. Selection includes `Running` instances and sub-orchestrations so active continue-as-new workflows prune historical runs.
2. Select up to `limit` materialized instance IDs (`read_many` when `filter.instance_ids` is `Some`, or full-container `SELECT TOP @limit` when `None`), applying `c.completed_at_ms < @cutoff` when set.
3. Call `self.prune_executions(&id, options.clone()).await` per ID, skipping concurrent `not found` races, and return the summed `PruneResult`.

## 4. State machines

### 4.1 Instance deletion

| State | Stored predicate in `Work` | Meaning |
|---|---|---|
| `Active` | `instance` has `state == "active"`, `incarnation == I_1`. | Live instance; serves turns and reads. |
| `Tombstone` | `instance` has `state == "deleted"`; child docs remain. | Fences turns and hides reads. |
| `Removing` | `instance` has `state == "deleted"`; Phase 2 sweeps docs. | Removes queues, outbox, KV, history, executions, links. |
| `Gone` | No `instance` or child docs of `I_1` remain (only `delivery` TTLs). | Deletion finished; ID is free. |
| `Created again` | New `instance` has `state == "active"`, `incarnation == I_2` (`I_2 != I_1`). | Fresh run at `execution_id = 1`. |

<img src="diagrams/sm-16-instance-deletion.svg" alt="State diagram of instance deletion. States: Active, Tombstone, Removing, Gone and Created again. A first turn creates Active. Deletion writes Tombstone, sweeps documents in Removing, and deletes the tombstone to reach Gone. A new start reaches Created again, which a later delete returns to Tombstone." width="560">

| # | From | To | Trigger | Condition of the write | Effect |
|---|---|---|---|---|---|
| 1 | None | `Active` | First fetch locks header; first ack sets metadata. | Create-only, then `If-Match` | `state = "active"`, UUID `incarnation = I_1`. |
| 2 | `Active` | `Tombstone` | Phase 1 after status and orphan checks pass. | `If-Match` on header `_etag` | `state = "deleted"`, lock cleared; late turns fail. |
| 3 | `Tombstone` | `Removing` | Phase 2 starts deleting docs or draining external `outbox`. | Unconditional batch deletes | `work_item` deleted before `orch_msg`; external `outbox` delivered. |
| 4 | `Removing` | `Removing` | Next Phase 2 batch or recovery sweep removes remaining docs. | Unconditional batch deletes | `kv`, `custom_status`, `history`, `execution`, `child_link` removed. |
| 5 | `Tombstone`, `Removing` | `Gone` | Child docs and `outbox` items absent; Phase 3 runs. | `If-Match` on tombstone `_etag` | Tombstone deleted (`Tombstone -> Gone` if zero child docs). |
| 6 | `Gone` | `Created again` | New `StartOrchestration` arrives; fetch locks the ID. | Create-only on `instance` | Fresh header with `state = "active"` and `incarnation = I_2`. |
| 7 | `Created again` | `Tombstone` | Later `delete_instances_atomic` deletes `I_2`. | `If-Match` on header `_etag` | Enters `Tombstone` for `I_2`. |

### 4.2 Execution pruning

| State | Stored predicate in `Work` | Meaning |
|---|---|---|
| `Current` | `execution_id == header.current_execution_id`. | Latest execution; never pruned. |
| `Historical` | `execution_id < header.current_execution_id` and `status != "Running"`. | Ended prior execution; eligible by options. |
| `Pruned` | `execution` and its `history` pages `0 .. history_pages - 1` are absent. | Pages and record removed; `kv` stays. |

<img src="diagrams/sm-16-execution-pruning.svg" alt="State diagram of execution pruning. States: Current, Historical and Pruned. A turn creates an execution as Current and updates it across turns. Continue-as-new moves the execution to Historical when its successor starts. Retention checks keep it Historical, and pruning deletes its history pages and execution record to reach Pruned." width="560">

| # | From | To | Trigger | Condition of the write | Effect |
|---|---|---|---|---|---|
| 1 | None | `Current` | Turn starts execution `1` or successor `E`. | Create in turn batch (`If-Match` on header) | Writes `execution` and page `0`; sets `current_execution_id = E`. |
| 2 | `Current` | `Current` | Turn appends events or finishes `Current`. | Replace in turn batch (`If-Match` on header) | Appends pages; sets status, `completed_at_ms`, `event_count`. |
| 3 | `Current` | `Historical` | Successor turn commits execution `E + 1`. | `If-Match` on header in successor batch | `current_execution_id` rises to `E + 1`. |
| 4 | `Historical` | `Historical` | Retained by options, or leading 100-page chunk deleted. | No write, or unconditional batch delete | `execution` stays discoverable until final chunk. |
| 5 | `Historical` | `Pruned` | Final batch deletes remaining `history` pages and `execution`. | Unconditional batch deletes | `history` and `execution` gone; `kv` untouched. |

## 5. Traces

### 5.1 Cascade deletion of finished `order-42` across two partitions

`order-42` (`Completed`, 4 events, 1 `kv` key) has co-located child `order-42::sub::4` (`Completed`, 2 events) in `tree:order-42` and caller-chosen child `shipment-8` (`Completed`, 3 events) in `tree:shipment-8`. Node A calls `delete_instance("order-42", false)` at `10:05:00`.

| Time | Step | Partition | Storage request and changed documents |
|---|---|---|---|
| 10:05:00.010 | Root check | `tree:order-42` | Point read `instance\|order-42`: `state = "active"`, `parent_instance_id = null`. |
| 10:05:00.025 | Tree walk | Both | Query `tree:order-42` returns `order-42::sub::4` and `child_link\|order-42\|shipment-8`; point read verifies `instance\|shipment-8`. `all_ids = ["order-42", "order-42::sub::4", "shipment-8"]`. |
| 10:05:00.045 | Validate | Both | `read_many` headers (`e1`, `e2`, `e3`), all `Completed`; orphan queries in both partitions find none. |
| 10:05:00.065 | Phase 1a | `tree:order-42` | Batch replaces `instance\|order-42` (`If-Match: e1`) and `instance\|order-42::sub::4` (`If-Match: e2`) to `state = "deleted"` (`e1'`, `e2'`). |
| 10:05:00.080 | Phase 1b | `tree:shipment-8` | Batch replaces `instance\|shipment-8` (`If-Match: e3`) to `state = "deleted"` (`e3'`). |
| 10:05:00.105 | Leaf sweep | `tree:shipment-8` | Batch deletes `history\|shipment-8\|1\|00000000` (3 events) and `execution\|shipment-8\|1`; Phase 3 deletes `instance\|shipment-8` (`If-Match: e3'`). |
| 10:05:00.135 | Root sweep | `tree:order-42` | Deletes `kv\|order-42\|stage`, 2 `history` pages (6 events), 2 `execution` docs, `child_link\|order-42\|shipment-8`, then `instance\|order-42` (`e1'`) and `instance\|order-42::sub::4` (`e2'`). Returns `{ instances: 3, executions: 3, events: 9, queue_messages: 0 }`. |

### 5.2 Forced deletion of running `order-42` while `ReserveLamp` runs

`order-42` (`Running`, `incarnation = "0b6f3c2e-..."`) has `work_item|order-42|1|2` (`ReserveLamp` on session `scanner-7`) locked by node B (`token = w...5f0e`, ETag `ew1`) and undelivered `outbox|order-42|000000000001` for `audit-9`. Node C calls `delete_instance("order-42", true)` at `10:00:10`, a client recreates `order-42`, and node B acks late.

| Time | Actor | Partition | Storage request and outcome |
|---|---|---|---|
| 10:00:10.010 | Node C | `tree:order-42` | Reads `instance\|order-42` (`eh1`), checks orphans, writes tombstone (`state = "deleted"`, `eh2`). |
| 10:00:10.030 | Node C | `tree:order-42` | Step 12 deletes `work_item\|order-42\|1\|2` (`queue_messages_deleted = 1`). `session\|scanner-7` in `Leases` stays untouched. |
| 10:00:10.055 | Node C | `tree:audit-9`, `tree:order-42` | Step 14 delivers `orch_msg` + `delivery\|0b6f3c2e...1` to external `tree:audit-9`, deletes `outbox\|order-42\|000000000001`, sets `delivery.ttl`. |
| 10:00:10.080 | Node C | `tree:order-42` | Deletes `history\|order-42\|1\|00000000` (2 events), `execution\|order-42\|1`, then `instance\|order-42` (`If-Match: eh2`). Returns `{ 1, 1, 2, 1 }`. |
| 10:00:11.200 | Node A | `tree:order-42` | Client restarts `order-42`; node A creates `instance\|order-42` (`incarnation = "9a41d8c0-..."`) and acks new `work_item\|order-42\|1\|2` (`ew2`). |
| 10:00:14.000 | Node B | `tree:order-42` | Node B calls `ack_work_item("w...5f0e", Some(ActivityCompleted))`. Delete with `If-Match: ew1` fails (`412`), rolling back `orch_msg`; returns permanent error. |

### 5.3 Interrupted deletion after crash and repeated call

`order-42` (`Completed`) links to `shipment-8` (`Completed`). Node A starts `delete_instance("order-42", false)` at `10:10:00` and crashes mid-way; node B repeats it.

| Time | Actor | Partition | Storage request and outcome |
|---|---|---|---|
| 10:10:00.040 | Node A | Both | Phase 1 writes tombstones `instance\|order-42` (`et1`) and `instance\|shipment-8` (`et2`). |
| 10:10:00.090 | Node A | `tree:shipment-8` | Cleans `tree:shipment-8` and deletes `instance\|shipment-8` (`If-Match: et2`), then crashes. |
| 10:10:02.000 | Client | `tree:order-42` | `get_instance_info("order-42")` returns `not found`; `get_kv_value("order-42", "k")` returns `Ok(None)`. |
| 10:10:04.000 | Node B | Both | Repeated `delete_instance("order-42", false)` sees `state == "deleted"`, `parent_instance_id == null`, and follows `child_link\|order-42\|shipment-8`. |
| 10:10:04.050 | Node B | `tree:order-42` | `shipment-8` reads `404` (done). Node B deletes `kv`, `history`, `execution`, `child_link`, then `instance\|order-42` (`If-Match: et1`), returning `Ok`. |

### 5.4 Pruning after three executions

`order-42` is `Running` at `current_execution_id = 3` (`10:03:00`). Execution `1` (`ContinuedAsNew`, 2 pages, 5 events) and execution `2` (`ContinuedAsNew`, 1 page, 3 events, wrote `kv|order-42|cursor = "p2"`) are historical; execution `3` (`Running`, 1 page, 2 events) is current.

| Time | Step | Partition | Storage request and outcome |
|---|---|---|---|
| 10:03:00.010 | Header | `tree:order-42` | Point read `instance\|order-42`: `state = "active"`, `current_execution_id = 3`. |
| 10:03:00.025 | Select | `tree:order-42` | Query `type = 'execution'` returns `1, 2, 3`; `keep_last: Some(1)` sets `keep_set = {3}`; qualifying are `1` and `2` (5 deletes). |
| 10:03:00.045 | Batch | `tree:order-42` | One batch deletes `history\|order-42\|1\|00000000`, `history\|order-42\|1\|00000001`, `execution\|order-42\|1`, `history\|order-42\|2\|00000000`, `execution\|order-42\|2`. |
| 10:03:00.060 | Result | `tree:order-42` | Returns `PruneResult { instances_processed: 1, executions_deleted: 2, events_deleted: 8 }`; `kv\|order-42\|cursor` still reads `"p2"`. |

## 6. Invariants

1. **Tombstone read invisibility.** No read, list, tree or stats call returns data when `header.state == "deleted"`.
2. **Tombstone turn fencing.** No turn ack, renew or abandon commits when `header.state == "deleted"`.
3. **Activity before queue sweep.** All `work_item` documents of a tombstoned instance are deleted before its `orch_msg` sweep finishes.
4. **Root tombstone last.** A root tombstone is deleted only after its linked descendant tombstones, child documents and `child_link` documents are absent.
5. **External outbox preservation.** Every `outbox` item targeting an external instance is confirmed in `dest_pk` before its emitter's tombstone is deleted.
6. **Delivery receipt survival.** Instance deletion never deletes `delivery` records before their `ttl` expires.
7. **Fresh incarnation on reuse.** Every recreated `instance` header receives a new UUID `incarnation`.
8. **Active execution protection.** `prune_executions` never deletes an `execution` with `execution_id >= current_execution_id` or `status == "Running"`.
9. **Key-value survival.** `prune_executions` never modifies or deletes `kv` or `custom_status` documents.
10. **Execution deleted last.** A historical `execution` record exists until the batch deleting its final `history` page commits.

## 7. Failure cases

| Failure | Result | Recovery |
|---|---|---|
| Crash before Phase 1 | Zero writes in any partition. | Caller retries cleanly. |
| Crash midway through multi-partition Phase 1 | Ancestors are `Tombstone`; later children stay `Active` with `child_link` intact. | Repeated delete or 30 s range scan tombstones remaining children and finishes Phases 2 and 3. |
| Crash in Phase 2 between `work_item` and `orch_msg` | Instance stays `Removing`; late `orch_msg` cannot be fetched. | Repeated call or 30 s range scan re-runs steps 12 to 18 (`404` ignored). |
| Crash after external `outbox` delivery, before `outbox` delete | `delivery` exists in `dest_pk` without `ttl`; `outbox` stays in `pk`. | Retry hits `409` on `delivery`, sets `ttl`, deletes `outbox` and continues. |
| Crash before Phase 3 (or lost Phase 3 reply) | Child docs are gone; tombstone `instance` may remain. | Retry runs empty Phase 2 queries and deletes tombstone with `If-Match`. |
| Crash midway through bulk delete or bulk prune | Earlier trees or instances finished; rest stay untouched or `Removing`. | Re-running the filter processes remaining candidates; range scan sweeps stale tombstones. |
| Crash between batches of `prune_executions` (> 100 ops) | Earlier executions or leading page chunks are gone; `execution` remains. | Re-running `prune_executions` finds remaining `execution` records and finishes. |

## 8. Contract coverage

| Validation group | How this design meets it |
|---|---|
| `custom_status` (7) | `custom_status_version` gates point reads; `null` value with bumped version returns `Some((None, version))`. |
| `kv_store` (read/delete/prune) | `client_kv_overlay` merges `delta_value` (`null` tombstones and `""`) over `base_value`; delete removes `kv` and prune keeps `kv`. |
| `management` (13) | Same-process session tokens reflect writes at once; `get_instance_stats` counts UTF-8 bytes and `carry_forward_events`. |
| `deletion` (13) | Enforces root check, `!force` check, orphan check with `412` retry, queue/lock cleanup, turn fencing, stale-ack rejection and ID reuse. |
| `bulk_deletion` (4) | Selects `Completed` and `Failed` roots by allowlist, `completed_before` and `limit`, cascading with `force = false`. |
| `prune` (4) | Protects `effective_current` and `Running`, intersects `keep_last` and `completed_before`, and includes `Running` in bulk prune. |
| `cancellation` (orphan W) | Step 12 deletes `work_item` unconditionally so orphaned worker locks fail renewal and ack. |

**Deviations from the contract:**

| Contract point | SQLite behaviour | Cosmos DB behaviour and mitigation |
|---|---|---|
| `delete_instances_atomic` across partitions or > 100 headers | One `BEGIN IMMEDIATE` transaction rolls back all IDs on any failure. | One partition (`<= 100` headers, `<= 2 MB`) uses one atomic Phase 1 batch. Multi-partition or > 100 headers use ordered batches; a later `ContinuedAsNew` race cannot undo earlier tombstones. Set `strict_single_partition_delete` to reject cross-partition calls. |
| Unacked child first-ack race under `force` | `BEGIN IMMEDIATE` serializes deletion against a child's first ack. | Header `If-Match` catches new children spawned by a parent turn. Under `force == true`, an already-queued unmaterialized child can commit its first ack concurrently without changing the parent's ETag. |
| Metrics and depths during Phase 2 | Single transaction deletes instances, executions, events and queues together. | During Phase 2 (an estimate of milliseconds), `get_system_metrics` and `get_queue_depths` can count residual child docs. |
| `prune_executions` above 100 operations | One transaction deletes all qualifying executions and pages. | Up to 100 ops use one atomic batch. Larger prunes batch per execution group; a `>= 100`-page execution can briefly return a retryable missing-page error. |
| Cross-process admin read-after-write | Single SQLite file shows committed writes to all local readers at once. | Same-process reads are immediate via session tokens; separate processes without shared tokens see single-region replica lag (an estimate of milliseconds). |

## 9. Cost

All figures are estimates before measurement (`P_h` = `history_pages`, `L` = `child_link` count, `N` = physical partitions).

| Call | Point reads / `read_many` | Queries | Batches | Estimated profile |
|---|---|---|---|---|
| `get_custom_status` (unchanged / changed) | 1 / 2 | 0 | 0 | 1 read when unchanged; 2 when version rose. |
| `get_kv_value` / `get_kv_all_values` | 1 (`read_many` 2) / 1 | 0 / 0 or 1 (1 pk) | 0 | `get_kv_all_values` skips query when `kv_version == 0`. |
| `get_instance_stats` | `1 + ceil(P_h / 100)` | 0 or 1 (1 pk) | 0 | Reads current `history` pages; queries `kv` if `kv_version > 0`. |
| `get_instance_info` / `latest_execution_id` | 1 | 0 | 0 | Single header read. |
| `get_execution_info` (ended / running) | 1 (`read_many` 2) | 0 / 1 (1 pk) | 0 | Index sum on `history.event_count` only while running. |
| `list_executions` | 1 | 1 (1 pk) | 0 | Single-partition `execution_id` projection. |
| `list_instances*` | 0 | 1 (`N` pks) | 0 | Fan-out scales with `N`; cold path only. |
| `get_system_metrics` / `get_queue_depths` | 0 | 3 (`N` pks) | 0 | 3 concurrent index aggregates; 60 s default poll. |
| `get_parent_id` / `list_children` | 1 / `1 + L` | 0 / 1 (1 pk) | 0 | `list_children` adds 1 point read per `child_link`. |
| `delete_instances_atomic` (1 pk, small) | `1 + L` | 6 (1 pk) | 3 to 5 | Tombstone, child cleanup, tombstone delete, plus external outbox drains. |
| `prune_executions` (`<= 99` pages) | 1 | 1 (1 pk) | 0 or 1 | 1 query plus 1 delete batch when candidates exist. |

## 10. Open points

| # | Point | Proposal |
|---|---|---|
| 1 | How `azure_data_cosmos` 1.1.2 surfaces per-item `404` and `412` on failed batches | To confirm in the first code commit; fall back to re-reading items on batch failure. |
| 2 | `strict_single_partition_delete` default | Default `false` so cross-partition cascades and validation tests pass; expose on the builder. |
| 3 | Range-scan tombstone sweep delay | Propose 30 s (`updated_at_ms + 30_000`) to avoid competing with live delete counters. |
| 4 | `incarnation` in `outbox` document IDs | Optional change to `10-data-model.md`: `outbox\|<key(id)>\|<incarnation>\|<seq>` decouples reuse from slow drains. |
| 5 | `get_system_metrics` and `get_queue_depths` RU at high `N` | Measure on 60 s polls; add a short optional cache if multiple callers poll together. |

## Source references

| Topic | Source |
|---|---|
| Core read and stats trait methods | [Provider custom status, KV and stats](https://github.com/microsoft/duroxide/blob/5d9d53bb38c51bf2174a4ae8387016c55399703d/src/providers/mod.rs#L2109-L2193) · [SystemStats](https://github.com/microsoft/duroxide/blob/5d9d53bb38c51bf2174a4ae8387016c55399703d/src/lib.rs#L800-L811) |
| `ProviderAdmin` and `ManagementProvider` contracts | [ProviderAdmin](https://github.com/microsoft/duroxide/blob/5d9d53bb38c51bf2174a4ae8387016c55399703d/src/providers/mod.rs#L2296-L2777) · [ManagementProvider and types](https://github.com/microsoft/duroxide/blob/5d9d53bb38c51bf2174a4ae8387016c55399703d/src/providers/management.rs#L42-L500) |
| Client wrappers and delete error substring matching | [Client admin, delete and prune](https://github.com/microsoft/duroxide/blob/5d9d53bb38c51bf2174a4ae8387016c55399703d/src/client/mod.rs#L1042-L1616) · [Runtime gauge polling](https://github.com/microsoft/duroxide/blob/5d9d53bb38c51bf2174a4ae8387016c55399703d/src/runtime/mod.rs#L923-L1012) |
| SQLite reference implementation | [SQLite custom status, KV and stats](https://github.com/microsoft/duroxide/blob/5d9d53bb38c51bf2174a4ae8387016c55399703d/src/providers/sqlite.rs#L2347-L2560) · [SQLite admin, delete and prune](https://github.com/microsoft/duroxide/blob/5d9d53bb38c51bf2174a4ae8387016c55399703d/src/providers/sqlite.rs#L2565-L3397) |
| Validation tests | [management.rs](https://github.com/microsoft/duroxide/blob/5d9d53bb38c51bf2174a4ae8387016c55399703d/src/provider_validation/management.rs#L10-L793) · [deletion.rs](https://github.com/microsoft/duroxide/blob/5d9d53bb38c51bf2174a4ae8387016c55399703d/src/provider_validation/deletion.rs#L24-L1192) · [bulk_deletion.rs](https://github.com/microsoft/duroxide/blob/5d9d53bb38c51bf2174a4ae8387016c55399703d/src/provider_validation/bulk_deletion.rs#L25-L331) · [prune.rs](https://github.com/microsoft/duroxide/blob/5d9d53bb38c51bf2174a4ae8387016c55399703d/src/provider_validation/prune.rs#L20-L281) · [custom_status.rs](https://github.com/microsoft/duroxide/blob/5d9d53bb38c51bf2174a4ae8387016c55399703d/src/provider_validation/custom_status.rs#L58-L376) · [kv_store.rs](https://github.com/microsoft/duroxide/blob/5d9d53bb38c51bf2174a4ae8387016c55399703d/src/provider_validation/kv_store.rs#L1388-L2340) |
| Cosmos DB documentation | [Transactional batch](https://learn.microsoft.com/en-us/azure/cosmos-db/transactional-batch) · [Consistency levels](https://learn.microsoft.com/en-us/azure/cosmos-db/consistency-levels) · [Indexing policies](https://learn.microsoft.com/en-us/azure/cosmos-db/index-policy) · [Time to live](https://learn.microsoft.com/en-us/azure/cosmos-db/time-to-live) |


