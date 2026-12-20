# Orchestration turn

**Detailed specification 12 · Duroxide provider for Azure Cosmos DB · Draft 1 (December 19, 2026)**

An orchestration turn locks one instance header, reads its due messages and missing history pages, and commits all state changes in one transactional batch. History pages are immutable, key-value deltas merge without rewriting documents at execution end, and cross-partition outputs leave through the transactional outbox.

This specification depends on the [high-level design](01-high-level-design.md), [data model](10-data-model.md), [leases and locks](11-leases-and-locks.md), [activities and sessions](13-activities-and-sessions.md), [work discovery](14-work-discovery.md), [cross-partition messaging](15-cross-partition-messaging.md) and [management and deletion](16-management-and-deletion.md).

## 1. Scope

This specification defines eight `Provider` methods and the turn-commit rules that materialize key-value state and custom status. Read methods for key-value entries, custom status and instance statistics belong to [management and deletion](16-management-and-deletion.md).

| Call or rule | Purpose |
|---|---|
| `enqueue_for_orchestrator` | Insert one `orch_msg` document for a target instance with an optional visibility delay. |
| `fetch_orchestration_item` | Select a compatible ready instance, lock its `instance` header, and load due messages, history and base key-value state. |
| `ack_orchestration_item` | Commit history, metadata, key-value deltas, custom status, queue changes and lock release in one transactional batch. |
| `abandon_orchestration_item` | Release an instance lock, optionally delay the fetched messages, and optionally undo one attempt on each fetched message. |
| `renew_orchestration_item_lock` | Extend `locked_until_ms` on a live `instance` header lock. |
| `read` | Return all ordered `Event` records of the current execution of an instance. |
| `read_with_execution` | Return all ordered `Event` records of a named execution of an instance. |
| `append_with_execution` | Append pre-numbered `Event` records to a named execution for test setup and fault injection. |
| Key-value and custom-status materialization | Project `KeyValueSet`, `KeyValueCleared`, `KeyValuesCleared` and `CustomStatusUpdated` events during `ack_orchestration_item`. |

## 2. Stored state

All persistent state read or written by these calls lives in the `Work` container under `/pk`, where `pk` is `partition_key(instance_id)` from the [data model](10-data-model.md). None of these calls reads or writes a `range_lease` or `session_lock` in `Leases`.

| Document | Read by | Written by | Role in an orchestration turn |
|---|---|---|---|
| `instance` | Fetch, ack, abandon, renew, `read`, `read_with_execution`, `append_with_execution` | Fetch, ack, abandon, renew, `append_with_execution` | Holds the instance lock, `locked_messages`, `message_attempts`, `last_ack_token`, execution pointers and version counters. |
| `execution` | `read`, `read_with_execution`, `append_with_execution` | Ack, `append_with_execution` | Records per-execution metadata, pinned runtime version, start and completion times, page count and event count. |
| `history` | Fetch, `read`, `read_with_execution` | Ack, `append_with_execution` | Stores one immutable page of ordered `Event` records per turn (or multiple pages above 1 MiB). |
| `orch_msg` | Fetch, delayed abandon | `enqueue_for_orchestrator`, ack, delayed abandon | Holds one queued `WorkItem` for an orchestration instance, ordered by `enqueue_id` and `source_seq`. |
| `work_item`, `work_body` | Ack (cancellation check) | Ack | Schedules new `ActivityExecute` requests or deletes cancelled activities in the same tree. |
| `kv` | Fetch, ack | Ack | Holds both the base view and the current-execution delta view for one key of an instance. |
| `custom_status` | Spec 16 | Ack | Holds the latest custom status string (or `null`) and its monotonic version. |
| `outbox`, `child_link` | Relay (spec 15), tree walk (spec 16) | Ack | Stages messages and parent-child links addressed to instances in another logical partition. |

Each node also maintains three bounded in-memory caches in process memory. Storage remains the authority on every conditional write.

| Node cache | Key | Value | Invalidated or refreshed when |
|---|---|---|---|
| Lock-token table | `lock_token` | `pk`, `instance_id`, `header` snapshot, `_etag`, `locked_until_ms`, call state | Updated on fetch and renew; cleared on ack, abandon or 412. |
| History page cache | `(instance_id, incarnation, execution_id)` | Ordered `Vec<Vec<Event>>` for pages `0 .. k - 1` | Validated against `header.incarnation` and `header.history_pages` on every fetch. |
| Key-value cache | `(instance_id, incarnation, kv_version)` | Map of `key` to stored `kv` fields | Validated against `header.incarnation` and `header.kv_version` on fetch and ack. |

This specification requests one field addition to `instance` in the [data model](10-data-model.md) (and one optional field if open decision 1 adopts section 3.10).

| Document | New field | Type | Purpose |
|---|---|---|---|
| `instance` | `event_count` | number | Exact event count of `current_execution_id`, so terminal acks populate `execution.event_count` even when event IDs have gaps or the cache is cold. |
| `instance` | `committed_stage` (proposal only) | object or null | Commit manifest `{ stage_id, batch_count }` for the staged-commit proposal in section 3.10; absent under the single-batch baseline. |

## 3. Algorithms

### 3.1 Enqueue for orchestrator

`enqueue_for_orchestrator(item, delay)` inserts one `orch_msg` document into the target instance's partition without touching the `instance` header.

1. Inspect `item` to determine `target_instance`. For `SubOrchCompleted` and `SubOrchFailed`, select `parent_instance`. For `ActivityExecute`, return a permanent `ProviderError` because activity requests belong only to the worker queue. For every other `WorkItem` variant, select `instance`.
2. Serialize `item` to JSON. If serialization fails or the document exceeds 2 MB, return a permanent `ProviderError`.
3. Compute `now_ms` from the node clock. If `delay` is `Some(d)`, set `visible_at_ms` to `now_ms` plus `d` in milliseconds (saturating at `i64::MAX`). If `delay` is `None`, set `visible_at_ms` to `now_ms`, even when `item` is `TimerFired`.
4. Generate a 26-character `enqueue_id` and compute `pk = partition_key(target_instance)`. Build `orch_msg|<key(target_instance)>|<enqueue_id>` with `source_instance_id = null` and `source_seq = null`.
5. Execute a **create** request in `Work` on `pk` with condition **create-only**.
6. If the create returns 408, 503 or a transport timeout, retry the create with the same `enqueue_id`. If the retry returns 409 Conflict, treat the first write as committed. Map 429 after SDK retries or persistent transport failure to a retryable `ProviderError`.
7. If this node owns the feed range of `pk`, queue the reference in the ready queue or the timer queue. Otherwise send a best-effort hint with the Cosmos DB session token to the lease owner, and return `Ok(())`.

**Duplicate start messages.** Neither `enqueue_for_orchestrator`, `ack_orchestration_item`, nor outbox delivery deduplicates `StartOrchestration` items or reserves instance IDs in storage. Every start is stored as its own `orch_msg` document, and `fetch_orchestration_item` returns all visible messages for the instance in queue order. When the instance already has committed history, the Duroxide runtime ignores extra starts and emits `SubOrchFailed` collision replies to competing parents. When two `StartOrchestration` messages for a new child share the first fetched batch before history exists, the runtime keeps only the first. It drops the second without emitting `SubOrchFailed` and acknowledges the batch; that behavior belongs to the runtime, not the provider.

### 3.2 Fetch orchestration item

`fetch_orchestration_item(lock_timeout, poll_timeout, filter)` selects a compatible ready instance, locks its `instance` header, and loads its turn inputs. One fetch returns at most `MAX_FETCH_MESSAGES = 50` visible messages and 512 KiB of payloads so the ack fits one batch.

1. **Validate capability filter.** If `filter` is `Some(f)` and `f.supported_duroxide_versions` is empty, return `Ok(None)` without reading or writing storage. If `f.supported_duroxide_versions` is non-empty, bind `supported_range` to its first `SemverRange` entry (matching phase-1 single-range validation).
2. **Select next candidate reference.** Pop the earliest eligible instance reference `(pk, instance_id)` from the node's orchestrator ready queue, ordered by `visible_at_ms` ascending and `enqueue_id` ascending. If no candidate is ready and `poll_timeout` is zero, return `Ok(None)`. If no candidate is ready and `poll_timeout` is positive, wait on the ready-queue signal until a reference arrives or `poll_timeout` elapses; on timeout, return `Ok(None)`.
3. **Read header before locking.** Execute a **point read** of `instance|<key(instance_id)>` in `Work` on `pk` with condition **none**. A 404 response means no `instance` document exists yet.
4. **Check live lock.** Set `now_ms` from the node clock. If the header exists with `state = "active"`, `lock_token != null` and `locked_until_ms > now_ms`, place `(pk, instance_id)` into the timer queue for `locked_until_ms` and return to step 2 without writing.
5. **Apply capability filter before any lock write.** If `supported_range` is set and the header exists with `state = "active"` and `pinned_duroxide_version = Some(pin)`, compare `pin`'s `(major, minor, patch)` tuple inclusively against `supported_range.min` and `supported_range.max`. If `pin` falls outside `supported_range`, leave the header not locked, forward or retain the reference for a compatible node, and return to step 2. When no header exists, `state = "deleted"`, or `pinned_duroxide_version` is `null`, the candidate is compatible.
6. **Query due messages.** Execute a single-partition **query** in `Work` on `pk` with condition **none** for `type = "orch_msg"` and `visible_at_ms <= now_ms`. Order by `enqueue_id` ascending and cap at `MAX_FETCH_MESSAGES`, trimming the tail above 512 KiB while keeping at least one message. If zero documents return, discard the stale reference and return to step 2 without writing.
7. **Order messages from one source.** Keep the fetched slice ordered by `enqueue_id` ascending. If one non-null `source_instance_id` appears multiple times with non-null `source_seq`, sort its messages by `(source_seq, enqueue_id)` within their positions. Record whether extra due messages remained beyond the cap.
8. **Resolve orchestration context and orphan messages.** Check whether the instance has active metadata (`header` exists with `state = "active"` and `orchestration_name != null`). If not:
   - If `header` is absent or `state = "active"` with `orchestration_name = null`, execute a **point read** of `execution|<key(instance_id)>|1` on `pk` (condition **none**) to check whether `append_with_execution` pre-seeded history; if found with `history_pages > 0`, read page 0 to extract `OrchestrationStarted`.
   - Otherwise scan the fetched slice in order for the first `StartOrchestration` or `ContinueAsNew` item (accepting only `StartOrchestration` when `header.state == "deleted"`). If found, bind `orchestration_name` to its handler name, `version` to its version or `"unknown"` when `None`, and `execution_id` to `1`.
   - **Orphan rule.** If no active metadata, no pre-seeded start event, and no eligible start message exist, check whether every fetched message is `WorkItem::QueueMessage`. When all are `QueueMessage`, run one **transactional batch** on `pk` to delete those `orch_msg` documents and clean `message_attempts` via `If-Match`. Then return `Ok(None)` (or continue polling). When any message is not `QueueMessage`, perform no write, leave all messages queued with unchanged attempts, and return to step 2.
9. **Write the instance lock.** Generate `lock_token = "i.<base64url(pk|id)>.<uuid>"` and `locked_until_ms = now_ms + lock_timeout_ms`. Set `locked_messages` to the ordered `enqueue_id` list, increment `message_attempts[id]` for each fetched `id`, and preserve other entries in `message_attempts`. Compute `max_attempt_count` as the maximum `message_attempts[id]` across `locked_messages`.
   - If step 3 returned 404, execute a **create** of `instance|<key(instance_id)>` on `pk` (condition **create-only**). Initialize `state = "active"`, a fresh `incarnation` UUID, `current_execution_id = 1`, `next_event_id = 1`, `next_emit_seq = 1`, zeroed counters, null metadata, and the lock fields. Until the first ack sets `orchestration_name` and `orchestration_version`, this header acts solely as a lock record, and status reads report the instance as absent.
   - If step 3 found `header.state == "deleted"`, execute a **replace** with `If-Match: header._etag` that initializes the same fresh lock-record fields with a new `incarnation` UUID.
   - Otherwise execute a **replace** of `header` on `pk` with `If-Match: header._etag`, updating `lock_token`, `locked_until_ms`, `locked_messages`, `message_attempts` and `updated_at_ms = now_ms`.
   - On 409 or 412, re-run from step 3 once (re-reading the header and re-querying due messages so consumed messages are never locked); if the instance is now locked or empty, return to step 2. On 408, 503 or timeout, point-read `header`: if `header.lock_token == Some(lock_token)`, adopt its `_etag` and continue; otherwise return to step 2.
10. **Load complete ordered history.** Let `exec_id = header.current_execution_id` and `pages = header.history_pages`. Check the history cache for `(instance_id, header.incarnation, exec_id)`:
    - If `pages == 0`, set `history = vec![]` with zero reads.
    - If the cache holds `k` pages (`0 <= k <= pages`), run concurrent **point reads** on `pk` (condition **none**) for pages `k .. pages - 1`. If `k > pages`, discard the stale cache entry and point-read pages `0 .. pages - 1`.
    - Deserialize each page's `events` and append them in page order `0 .. pages - 1` to form the complete ordered history of `exec_id`. Update the cache.
    - **Corrupt history path.** If a point read fails with a retryable storage error, release the header lock via best-effort conditional replace with `ignore_attempt = true` and return a retryable `ProviderError`. If a page returns 404 or fails JSON deserialization, keep the committed header lock and incremented `message_attempts` in storage. Store the lock entry and return `Ok(Some((item, lock_token, max_attempt_count)))` with empty `history`, empty `kv_snapshot` and `history_error = Some(error_text)`.
11. **Load base key-value snapshot and return.** Build `kv_snapshot` using the base-view rule in section 3.3 (zero reads when `header.kv_version == 0` or cached; one partition query on `pk` on a cache miss). If step 11 encounters a storage error, release the header lock with `ignore_attempt = true` and return a retryable `ProviderError`. Otherwise record `(lock_token, header, _etag, locked_until_ms, more_due)` in the lock-token table and return `Ok(Some((item, lock_token, max_attempt_count)))`.

**Why later arrivals survive the ack.** An incoming `orch_msg` created after step 6 receives a new `enqueue_id` that does not appear in `header.locked_messages`, and its enqueue never modifies `header`. `ack_orchestration_item` deletes only the `orch_msg` documents listed in `header.locked_messages` and removes only their keys from `header.message_attempts`. Every later arrival stays in `Work` for the next turn.

### 3.3 Key-value state and custom status materialization

Each key of an instance's key-value store occupies one `kv` document (`kv|<key(instance_id)>|<key(kv_key)>`) that holds both the base view and the delta view.

| View | Used by | Rule on each `kv` document |
|---|---|---|
| Base view (`kv_snapshot`) | `fetch_orchestration_item` (replay seed) | Let `merged` be true when `delta_execution_id != null` and either `delta_execution_id < header.current_execution_id` or `header.status` is `"Completed"`, `"Failed"` or `"ContinuedAsNew"`. When `merged` is true, emit `(delta_value, delta_updated_at_ms)` if `delta_value != null`. Otherwise emit `(base_value, base_updated_at_ms)` if `base_value != null`. |
| Live view | `get_kv_value`, `get_kv_all_values`, `get_instance_stats` (spec 16) | If `delta_execution_id != null`, return `delta_value` (`null` means cleared). Otherwise return `base_value`. An empty string `""` is a valid present value, never `null`. |

**How a turn changes `kv` documents.** During `ack_orchestration_item` for execution `E = execution_id`, the provider scans `history_delta` in order for `KeyValueSet`, `KeyValueCleared` and `KeyValuesCleared`:

1. If none of those three event kinds appears in `history_delta`, emit zero `kv` operations and keep `header.kv_version` unchanged.
2. When uncached and `header.kv_version > 0`, run one single-partition **query** for `type = "kv"` on `pk` (condition **none**). Otherwise read the map from the key-value cache.
3. For every loaded entry where `delta_execution_id != null` and `delta_execution_id < E`, promote `(delta_value, delta_updated_at_ms)` into `(base_value, base_updated_at_ms)` in memory and clear the three `delta_*` fields.
4. Apply each key-value event in `history_delta` in order to the working map:
   - `KeyValueSet { key, value, last_updated_at_ms }`: insert an entry with `base_value = null` if absent, then set `delta_execution_id = E`, `delta_value = value` and `delta_updated_at_ms = last_updated_at_ms`.
   - `KeyValueCleared { key }`: if absent, do nothing. If present with `base_value == null`, mark any stored document for deletion and drop the working entry. If present with `base_value != null`, set `delta_execution_id = E`, `delta_value = null` and `delta_updated_at_ms = now_ms`.
   - `KeyValuesCleared`: apply the `KeyValueCleared` rule to every working entry whose live value is currently non-null.
5. Emit at most one batch operation (`create`, `replace` or `delete`) per changed key and increment `header.kv_version` by 1.

**Why execution end rewrites no `kv` document.** Terminal status (`"Completed"`, `"Failed"` or `"ContinuedAsNew"`) updates `header.status`, and a successor execution advances `header.current_execution_id`. Both transitions flip the `merged` predicate on existing `kv` documents without touching them, and pruning historical executions never deletes `kv` documents.

**Custom status.** During `ack_orchestration_item`, the provider scans `history_delta` in reverse for the last `CustomStatusUpdated { status }` event. If none appears, `header.custom_status_version` and `custom_status|<key(instance_id)>` stay unchanged. If one appears with `Some(text)` or `None`, the provider increments `header.custom_status_version` by 1 and upserts `custom_status|<key(instance_id)>` with `value = status`, `version = header.custom_status_version` and `updated_at_ms = now_ms`.

**Limits.** Before calling `ack_orchestration_item`, the Duroxide runtime enforces at most 150 live keys, 65,536 bytes per value and 262,144 bytes for custom status. On violation, the runtime fails the execution with an `Application` error and clears outgoing queues. One `kv` document stays below 140 KiB, while per-turn key writes share the 100-operation and 2 MB batch budget.

### 3.4 Ack orchestration item

`ack_orchestration_item(lock_token, execution_id, history_delta, worker_items, orchestrator_items, metadata, cancelled_activities)` commits the whole turn in one transactional batch on `pk = partition_key(instance_id)`.

1. **Resolve and fence the token.** Look up `lock_token` in the lock-token table. Reject a concurrent duplicate call on the same token immediately with a permanent `ProviderError`. If the token is marked `Ambiguous` from an earlier timed-out attempt, run step 9 first. If the token is uncached, point-read `instance|<key(instance_id)>` on `pk` and verify `header.lock_token == Some(lock_token)`.
2. **Check lock expiry.** Read `now_ms` from the node clock. If `now_ms >= header.locked_until_ms`, remove the token entry and return a permanent `ProviderError` (`"Instance lock expired"`) without writing.
3. **Validate `history_delta` and build pages.** Determine `effective_next_event_id = 1` when `execution_id > header.current_execution_id`, else `header.next_event_id`. Verify that every event in `history_delta` has `event_id > 0`, event IDs strictly increase, and the first event has `event_id >= effective_next_event_id`; otherwise return a permanent `ProviderError`. Split `history_delta` into pages targeting 1 MiB per page (each below 2 MB), numbered from `0` when `execution_id > header.current_execution_id`, else from `header.history_pages`.
4. **Net same-turn schedules and cancellations.** Deduplicate `cancelled_activities` by `(instance, execution_id, activity_id)`. Remove any triple that appears in both `worker_items` (`ActivityExecute`) and `cancelled_activities` from both lists so a same-turn schedule and cancel emit no storage operation.
5. **Inspect remaining cancelled activities.** For each remaining triple in `cancelled_activities`, check the local work-item cache or execute a **point read** of `work_item|<key(inst)>|<exec_id>|<act_id>` on `pk` (condition **none**). Keep a delete only if the `work_item` exists, and add a `work_body` delete when `has_body` is true.
6. **Prepare header, execution, queues and projections.** Build the operations in the exact order of the batch table below. An instance first "exists" for status and management reads when an ack supplies both `metadata.orchestration_name` and `metadata.orchestration_version` (setting `header.orchestration_name`, `header.orchestration_version` and `header.status = metadata.status.unwrap_or("Running")`).
7. **Execute the transactional batch.** Submit one **transactional batch** in `Work` on `pk`.
   - If a cancelled `work_item` or `work_body` delete returns 404 Not Found, an activity worker completed the item concurrently. Remove the 404 delete operations, re-check `now_ms < header.locked_until_ms`, and resubmit with `If-Match: lock_etag`.
   - If the batch fails with 412 Precondition Failed on `header` or 404 on `header`, remove the token entry and return a permanent `ProviderError`.
   - If the batch fails with 409 Conflict on a `history` page, return a permanent `ProviderError`.
   - If the batch returns 429 after SDK retries, keep the token entry while `now_ms < header.locked_until_ms` and return a retryable `ProviderError`.
   - If the batch returns 408, 503 or a transport timeout, mark the token `Ambiguous` and run step 9.
8. **Handoff and outbox delivery.** On commit, remove `lock_token` from the lock-token table and update the history and key-value caches. Queue new `work_item` references in the worker ready queue (or send peer hints). Queue due co-located `orch_msg` references in the orchestrator ready queue, and future timers in the timer queue. If `more_due` held at fetch, re-queue `instance_id`. For each created `outbox` message in `seq` order, attempt immediate delivery and confirmation as defined in [cross-partition messaging](15-cross-partition-messaging.md) before returning `Ok(())`; if immediate delivery fails, still return `Ok(())` because the turn is committed.
9. **Reconcile a lost reply.** Execute a **point read** of `instance|<key(instance_id)>` on `pk`:
   - If `header.last_ack_token == Some(lock_token)`, the batch committed: run step 8 and return `Ok(())`.
   - If `header.lock_token == Some(lock_token)` and `now_ms < header.locked_until_ms`, the batch did not commit: adopt `header._etag` and resubmit step 7.
   - If the point read fails transiently, keep the `Ambiguous` mark and return a retryable `ProviderError` for the runtime retry loop.
   - Otherwise another dispatcher took the lock, the lock expired, or the instance was deleted: clear the token entry and return a permanent `ProviderError`.

| Order | Operation | Document ID | Condition | Notes |
|---|---|---|---|---|
| 1 | `delete` (0..50) | `orch_msg\|<key(instance_id)>\|<enqueue_id>` | None | One per ID in `header.locked_messages`. |
| 2 | `create` (0..P) | `history\|<key(instance_id)>\|<execution_id>\|<page>` | Create-only | Appended event pages of this turn. |
| 3 | `replace` (1) | `instance\|<key(instance_id)>` | `If-Match: lock_etag` | Clears lock and `locked_messages`, cleans `message_attempts`, sets `last_ack_token`, updates pointers and versions. |
| 4 | `upsert` (0..1) | `execution\|<key(instance_id)>\|<execution_id>` | None | Emitted when execution starts, ends (`metadata.status` is `Some`), or updates `pinned_duroxide_version`. |
| 5 | `create` (0..W) | `work_item\|...` and optional `work_body\|...` | Create-only | Netted `ActivityExecute` items (`work_body` added above 4 KiB). |
| 6 | `delete` (0..C) | `work_item\|...` and optional `work_body\|...` | None | Netted `cancelled_activities` confirmed present; 404 triggers drop-and-resubmit. |
| 7 | `create` (0..M) | `orch_msg\|<key(dest)>\|<enqueue_id>` | Create-only | Co-located `orchestrator_items`; `TimerFired` sets `visible_at_ms = fire_at_ms`, others `now_ms`. |
| 8 | `create` / `upsert` (0..X) | `outbox\|<key(instance_id)>\|<seq>` and `child_link\|...` | Create-only (`upsert` on link) | Non-co-located `orchestrator_items`; `child_link` added for non-co-located child starts. |
| 9 | `create` / `replace` / `delete` / `upsert` | `kv\|...` and `custom_status\|<key(instance_id)>` | None | Changed keys from section 3.3 and updated custom status. |

**Operation budget.** Cosmos DB caps one transactional batch at 100 operations and 2 MB. Fixed turn overhead takes 2 to 5 operations: `instance` replace, optional `execution` write, `history` pages and optional `custom_status` write. `MAX_FETCH_MESSAGES = 50` caps group 1 at 50 deletes. That leaves 45 to 97 operations and about 1.5 MB for activities, cancellations, emitted messages and key-value writes.

### 3.5 Continue-as-new

Continue-as-new spans two turns and commits the transition without a gap.

1. **Predecessor's final ack (`execution_id = E`).** The runtime appends `OrchestrationContinuedAsNew` to execution `E`, sets `metadata.status = Some("ContinuedAsNew")` and `metadata.output = Some(next_input)`, cancels in-flight activities, and places `WorkItem::ContinueAsNew` into `orchestrator_items`. Because `ContinueAsNew` targets the same `instance_id`, section 3.4 commits the terminal event, `header`, `execution`, cancellations and wake `orch_msg` in one batch. `header.current_execution_id` remains `E`.
2. **Carry-forward order.** Unmatched persistent `QueueMessage` items from execution `E` (up to the runtime's 100-item limit) travel inside `ContinueAsNew.carry_forward_events` in FIFO order. Any `ExternalRaised`, `QueueMessage` or `CancelInstance` message that arrives during or after the final turn of `E` stays as an `orch_msg` document in `Work`. On the next fetch, the runtime prepends `carry_forward_events` before all other `orch_msg` items in the fetched batch, preserving FIFO order across the execution boundary.
3. **Advancing `current_execution_id`.** The fetch for `ContinueAsNew` reads `header.current_execution_id = E` and returns execution `E`'s history and merged `kv_snapshot`. The runtime then opens execution `E + 1` with empty history. On the first ack with `execution_id = E + 1`, `header.current_execution_id` advances to `E + 1` and creates `execution|<key(instance_id)>|<E + 1>`. That ack also resets `history_pages`, `event_count` and `pinned_duroxide_version` for `E + 1`, and advances `next_event_id`.
4. **Retained execution record.** `execution|<key(instance_id)>|E` keeps execution `E`'s final `status` (`"ContinuedAsNew"`), `output`, `orchestration_name`, `orchestration_version`, `pinned_duroxide_version`, `history_pages`, `event_count`, `started_at_ms` and `completed_at_ms` until pruned or deleted.

### 3.6 Abandon orchestration item

`abandon_orchestration_item(lock_token, delay, ignore_attempt)` releases an instance lock and updates only the messages fetched under that token.

1. Resolve `lock_token` in the lock-token table, or point-read `instance|<key(instance_id)>` on `pk` when uncached.
2. Check `header.lock_token == Some(lock_token)` and `now_ms < header.locked_until_ms`. If either check fails, return a permanent `ProviderError` (`"Invalid lock token"`).
3. Copy `locked_ids = header.locked_messages`. If `ignore_attempt` is true, subtract 1 (floor 0, removing zeroed keys) from `header.message_attempts[id]` for each `id` in `locked_ids`. Leave all other entries in `header.message_attempts` unchanged.
4. Clear `header.lock_token = null`, `header.locked_until_ms = null` and `header.locked_messages = []`, and set `header.updated_at_ms = now_ms`.
5. **Without delay (`delay == None`).** Execute a conditional **replace** of `instance|<key(instance_id)>` on `pk` with `If-Match: lock_etag`. Remove `lock_token` from the lock-token table, insert `(pk, instance_id)` into the orchestrator ready queue, and return `Ok(())`.
6. **With delay (`delay == Some(d)`).** Compute `new_visible_at_ms = now_ms + d` (saturating at `i64::MAX`). Read any `orch_msg` document in `locked_ids` not retained from fetch, and set `visible_at_ms = new_visible_at_ms` on those documents only. Execute one **transactional batch** on `pk`: replace `header` with `If-Match: lock_etag`, and replace each `orch_msg` in `locked_ids` (condition **none**). Place the delayed messages into the timer queue for `new_visible_at_ms`, keep `instance_id` ready if `more_due` held, and return `Ok(())`.
7. **Lost reply.** On 412 or 404, return a permanent `ProviderError`. On 408, 503 or timeout, point-read `header`: if `header.lock_token == Some(lock_token)` and `now_ms < header.locked_until_ms`, resend step 5 or step 6; if `header.lock_token == null` and `header.last_ack_token != Some(lock_token)`, return `Ok(())`; otherwise return a permanent `ProviderError`.

### 3.7 Renew orchestration item lock

`renew_orchestration_item_lock(token, extend_for)` extends a live instance lock without changing `locked_messages` or `message_attempts`.

1. Resolve `token` in the lock-token table, or point-read `instance|<key(instance_id)>` on `pk` when uncached.
2. Check `header.lock_token == Some(token)` and `now_ms < header.locked_until_ms`. If either check fails, return a permanent `ProviderError` (`"Lock token invalid, expired, or already acked"`).
3. Set `header.locked_until_ms = now_ms + extend_for` (saturating at `i64::MAX`) and `header.updated_at_ms = now_ms`.
4. Execute a conditional **replace** of `instance|<key(instance_id)>` on `pk` with `If-Match: lock_etag`. On 200, update the cached `_etag` and `locked_until_ms`, and return `Ok(())`.
5. On 412 or 404, clear the token entry and return a permanent `ProviderError`. On 408, 503 or timeout, point-read `header`: if `header.lock_token == Some(token)` and `header.locked_until_ms` matches step 3, adopt `header._etag` and return `Ok(())`; if `header.lock_token == Some(token)` and `now_ms < header.locked_until_ms`, resend step 4 once; otherwise return a permanent `ProviderError`.

### 3.8 History reads and test append

`read(instance)` returns all events of the highest execution of `instance` in ascending `event_id` order.

1. Execute a **point read** of `instance|<key(instance)>` in `Work` on `pk = partition_key(instance)` (condition **none**).
2. If `header` exists with `state = "active"` and `header.history_pages > 0`, set `exec_id = header.current_execution_id` and `pages = header.history_pages`.
3. Otherwise execute a **point read** of `execution|<key(instance)>|1` on `pk` (for pre-seeded test data when `header` is absent or uncreated). If absent or `header.state == "deleted"`, return `Ok(vec![])`. Otherwise set `exec_id = 1` and `pages = execution.history_pages`.
4. Execute concurrent **point reads** on `pk` for `history|<key(instance)>|<exec_id>|<p>` for `p` in `0 .. pages - 1`. Deserialize every `Event` in page order and return `Ok(events)`. If any page is missing or any event fails JSON deserialization, return a permanent `ProviderError`.

`read_with_execution(instance, execution_id)` reads one named execution.

1. Execute a **point read** of `instance|<key(instance)>` on `pk` (condition **none**). If `header` exists with `header.state == "deleted"`, return `Ok(vec![])`.
2. If `header` exists with `state = "active"` and `header.current_execution_id == execution_id`, set `pages = header.history_pages`.
3. Otherwise execute a **point read** of `execution|<key(instance)>|<execution_id>` on `pk` (condition **none**). If 404 or `history_pages == 0`, return `Ok(vec![])`. Otherwise set `pages = execution.history_pages`.
4. Read and deserialize pages `0 .. pages - 1` as in `read` step 4, returning a permanent `ProviderError` on corruption.

`append_with_execution(instance, execution_id, new_events)` appends pre-numbered events for tests outside a normal turn.

1. If `new_events` is empty, return `Ok(())`. Verify that every event has `event_id > 0` and strictly increasing `event_id` values; otherwise return a permanent `ProviderError`.
2. Point-read `instance|<key(instance)>` and `execution|<key(instance)>|<execution_id>` on `pk`. Determine existing `pages`, `event_count` and `min_next_event_id` (reading page `pages - 1` when targeting a non-current execution). If `new_events[0].event_id < min_next_event_id`, return a permanent `ProviderError`.
3. Split `new_events` into 1 MiB `history` pages starting at `pages`. Run one **transactional batch** on `pk`: create the `history` pages and upsert `execution|<key(instance)>|<execution_id>` with updated counts. When `header` is active at `execution_id`, also replace `header` with `If-Match` to advance `history_pages`, `event_count` and `next_event_id` while keeping lock fields. Retry once from step 2 on 412; on 408, 503 or timeout, point-read the last new page ID and return `Ok(())` if present.

### 3.9 Token validation and error mapping

Every call classifies errors into `ProviderError::permanent` (`retryable = false`) or `ProviderError::retryable` (`retryable = true`) to match the runtime's retry loops.

| Condition | Classification | Runtime or caller behavior |
|---|---|---|
| Unknown, fabricated, consumed or overwritten `lock_token` (404 or 412 on `header`) | Permanent | Stops ack or renewal immediately; turn does not overwrite the new holder. |
| Call starts with `now_ms >= locked_until_ms` | Permanent | Rejects expired ack, abandon or renew even without a competing holder. |
| Duplicate `ack_orchestration_item` call on a non-ambiguous token | Permanent | Ensures concurrent or repeated acks yield at most one `Ok(())`. |
| `event_id == 0`, non-increasing `event_id`, or `event_id < effective_next_event_id` | Permanent | Rejects duplicate or invalid event IDs; turn rolls back and lock stays held until expiry or failure ack. |
| `ActivityExecute` passed to `enqueue_for_orchestrator`, or serialization failure | Permanent | Propagated to caller immediately. |
| Corrupt `history` JSON during `fetch_orchestration_item` | `Ok(Some(...))` with `history_error` | Lock stays held and attempt increments; runtime retries until `max_attempts`, then acks sentinel event `99999`. |
| Corrupt `history` JSON or missing page during `read` or `read_with_execution` | Permanent | Client surfaces error; worker dispatcher abandons activity for 100 ms with a counted attempt. |
| Single-batch turn exceeds 100 operations or 2 MB (without section 3.10) | Permanent | Dispatcher records an `Infrastructure` failure and fails the execution. |
| HTTP 429 after SDK retry budget, or transient 408 / 503 / network failure | Retryable | Fetch backs off exponentially; ack retries 5 times (10 to 160 ms) before failing the execution. |

### 3.10 Proposal: staged commit for turns above one batch

This section is a proposal for open decision 1 of the [high-level design](01-high-level-design.md). Without this proposal, a turn whose total batch operations exceed 100 or whose serialized batch exceeds 2 MB cannot commit and returns a permanent `ProviderError`.

**Design goal.** Commit an oversized turn across several writes without exposing a partial turn to any reader, fetch, change feed or range scan.

1. **Stage invisible records (Phase 1).** Bind `stage_id = lock_token`. Write appended `history` pages directly via **upsert** at indices `header.history_pages .. header.history_pages + P - 1`; every reader ignores pages at or above `header.history_pages`. Pack all queue, outbox, link, key-value and custom-status mutations into one or more manifest documents `staged|<key(instance_id)>|<stage_id>|<b>` (`type = "staged"`, each below 1.8 MB) on `pk`. Every fetch, client read, change-feed filter and range scan ignores `type = "staged"`. Renew the instance lock during Phase 1 if needed.
2. **Atomic commit point (Phase 2).** Execute one conditional **replace** on `instance|<key(instance_id)>` with `If-Match: lock_etag` (before `locked_until_ms`). Update pointers, metadata and `last_ack_token = lock_token`, clear `lock_token`, and set `committed_stage = { stage_id, batch_count }` (plus `execution` upsert when needed). This batch is the sole commit point.
3. **Idempotent promotion and discovery (Phase 3).** Immediately after Phase 2, the committing node processes `b = 0 .. batch_count - 1`. Each batch upserts target queue, outbox, link, `kv` and `custom_status` documents, deletes consumed or cancelled items (dropping 404s), and deletes `staged|...|<b>`. Writing the real queue documents after Phase 2 produces new change-feed events and index entries, even if a reader checkpointed past Phase 1. After all `b` finish, a conditional **replace** on `header` clears `committed_stage = null`.
4. **Gate and crash recovery.** Any `fetch_orchestration_item`, `get_kv_*` or `get_custom_status` call that observes `header.committed_stage != null` runs Phase 3 before reading queues or projections. If the node crashes before Phase 2, `header.committed_stage` never names `stage_id`; after lock expiry, the range scan deletes orphan `type = "staged"` documents whose `stage_id` matches neither `header.lock_token` nor `header.committed_stage`. If the node crashes after Phase 2, the range scan finds `instance` documents with `committed_stage != null` and completes Phase 3.
5. **Estimated cost.** Normal turns inside 100 operations and 2 MB skip staging and pay zero extra requests. An oversized turn of `K` operations takes `ceil(K / 90)` staging writes, 1 commit batch, `ceil(K / 90)` promotion batches, and 1 header replace. That costs an estimated twice the write RU of the overflow items.

## 4. State machines

This specification defines the instance lifecycle across executions and the orchestrator message lifecycle. The instance lock state machine is defined in [leases and locks](11-leases-and-locks.md) section 4 and is not repeated here.

### 4.1 Instance lifecycle across executions

| State | Stored representation on `instance` | Meaning |
|---|---|---|
| Not created | No document, or `state = "active"` with `orchestration_name = null` | Messages may exist, or a fetch holds a provisional lock record, while no execution metadata is committed yet. |
| Running | `state = "active"`, `orchestration_name != null`, `status = "Running"` | Current execution is active and replays on incoming messages. |
| ContinuedAsNew | `state = "active"`, `status = "ContinuedAsNew"` | Current execution ended and queued `ContinueAsNew`; `current_execution_id` still names the ended execution until the successor's first ack. |
| Completed | `state = "active"`, `status = "Completed"` | Current execution finished with an output; late messages fast-ack without mutating history. |
| Failed | `state = "active"`, `status = "Failed"` | Current execution failed (application, infrastructure, cancellation or poison); late messages fast-ack. |
| Deleted | `state = "deleted"` | Tombstone written by instance deletion; status and history reads report the instance as absent. |

A single-turn orchestration whose first ack supplies `Completed`, `Failed` or `ContinuedAsNew` combines creation with transition 5, 6 or 7 in one batch.

<img src="diagrams/sm-12-instance-lifecycle.svg" alt="State diagram of an orchestration instance across executions. States: Not created, Running, ContinuedAsNew, Completed, Failed and Deleted. A first fetch creates a lock record in Not created. The first ack enters Running. An execution ends in ContinuedAsNew, Completed or Failed. A successor ack returns ContinuedAsNew to Running or Completed. Deletion moves any created state to Deleted, and reuse starts again at Not created." width="560">

| # | From | To | Trigger | Condition of the write | Effect |
|---|---|---|---|---|---|
| 1 | None | Not created | First `fetch_orchestration_item` for an uncreated instance | Create on `instance` | Lock record created with `orchestration_name = null` and `current_execution_id = 1`. |
| 2 | Not created | Running | First `ack_orchestration_item` with name, version and ongoing turn | `If-Match` on `instance` in batch | Sets `orchestration_name`, `orchestration_version`, `status = "Running"`, creates `execution` 1. |
| 3 | Running | Running | Non-terminal `ack_orchestration_item` | `If-Match` on `instance` in batch | Appends `history` page, updates projections and queues, releases lock. |
| 4 | ContinuedAsNew | Running | First `ack_orchestration_item` of successor `E + 1` (ongoing) | `If-Match` on `instance` in batch | Advances `current_execution_id` to `E + 1`, resets per-execution counters, creates `execution` `E + 1`. |
| 5 | Running | ContinuedAsNew | `ack_orchestration_item` with `status = Some("ContinuedAsNew")` | `If-Match` on `instance` in batch | Ends `execution` `E`, enqueues `ContinueAsNew` `orch_msg` in same batch, keeps `current_execution_id = E`. |
| 6 | Running, ContinuedAsNew | Completed | `ack_orchestration_item` with `status = Some("Completed")` | `If-Match` on `instance` in batch | Sets `status = "Completed"` and `output`, marks `execution` completed, promotes key-value delta logically. |
| 7 | Running | Failed | `ack_orchestration_item` with `status = Some("Failed")` | `If-Match` on `instance` in batch | Sets `status = "Failed"` and `output`, marks `execution` completed, deletes cancelled activities. |
| 8 | Running, ContinuedAsNew, Completed, Failed | Deleted | Instance deletion (spec 16) | Conditional replace on `instance` | Writes `state = "deleted"`, fencing any in-flight turn. |
| 9 | Deleted | Not created | `fetch_orchestration_item` sees a new `StartOrchestration` | `If-Match` on tombstone `instance` | New `incarnation` UUID, `state = "active"`, `orchestration_name = null`, `current_execution_id = 1`. |

### 4.2 Orchestrator message lifecycle

| State | Stored representation | Meaning |
|---|---|---|
| Delayed | `orch_msg` exists with `visible_at_ms > now_ms`; ID not in `header.locked_messages` | Waiting for timer deadline or retry backoff. |
| Visible | `orch_msg` exists with `visible_at_ms <= now_ms`; ID not in `header.locked_messages` (or `header` lock expired) | Eligible to be included in the next fetch of `instance_id`. |
| Fetched | `orch_msg` exists; ID listed in `header.locked_messages` with `header.locked_until_ms > now_ms` | Owned by one active turn; `header.message_attempts[id]` was incremented. |
| Consumed | `orch_msg` deleted from `Work`; ID absent from `header.locked_messages` and `header.message_attempts` | Processed by an ack, dropped as an orphan `QueueMessage`, or removed by instance deletion. |

<img src="diagrams/sm-12-orch-msg.svg" alt="State diagram of an orchestrator message. States: Delayed, Visible, Fetched and Consumed. An enqueue with a delay or a timer creates the message as Delayed. An immediate enqueue creates it as Visible. When the due time passes, Delayed becomes Visible. A fetch moves Visible to Fetched. An ack or deletion moves it to Consumed. Abandon or lock expiry returns Fetched to Visible or Delayed." width="560">

| # | From | To | Trigger | Condition of the write | Effect |
|---|---|---|---|---|---|
| 1 | None | Delayed | Delayed `enqueue_for_orchestrator` or `TimerFired` in ack | Create on `orch_msg` | Stored with `visible_at_ms > now_ms`. |
| 2 | None | Visible | Immediate `enqueue_for_orchestrator`, co-located ack output or outbox delivery | Create on `orch_msg` | Stored with `visible_at_ms <= now_ms`. |
| 3 | Delayed | Visible | Node clock reaches `visible_at_ms` | No write | Timer queue moves the instance reference to the ready queue. |
| 4 | Visible | Fetched | `fetch_orchestration_item` | Create or `If-Match` on `instance` | Adds `enqueue_id` to `locked_messages`; increments `message_attempts[enqueue_id]`. |
| 5 | Fetched | Visible | `abandon_orchestration_item` (`delay = None`), or clock reaches `locked_until_ms` | `If-Match` on `instance`, or no write | Clears lock (and decrements attempt when `ignore_attempt = true`); on expiry, next fetch overwrites lock. |
| 6 | Fetched | Delayed | `abandon_orchestration_item` (`delay = Some(d)`) | `If-Match` on `instance` in batch | Clears lock on `instance` and replaces `visible_at_ms = now_ms + d` on each fetched `orch_msg`. |
| 7 | Fetched | Consumed | `ack_orchestration_item` | `If-Match` on `instance` in batch | Deletes each `orch_msg` in `locked_messages` and removes its key from `message_attempts`. |
| 8 | Visible | Consumed | Orphan `QueueMessage` cleanup in `fetch_orchestration_item` | Batch delete (with `If-Match` if header exists) | Deletes contextless `QueueMessage` batch without creating an active instance. |
| 9 | Delayed, Visible, Fetched | Consumed | Instance deletion (spec 16) | Tombstone fence plus batch deletes | Removes queued messages of the deleted instance. |

## 5. Traces

All four traces run on `order-42` in partition `pk = "tree:order-42"` on December 19, 2026, Pacific time.

### 5.1 Normal turn of `order-42` scheduling `ReserveLamp`

A client starts `order-42`. Node A fetches the start message, runs turn 1 of `ProcessOrder`, and schedules `ReserveLamp` in one batch.

| Time | Actor | Storage request | Result in `Work` (`tree:order-42`) |
|---|---|---|---|
| 10:00:00.100 | Client | Create `orch_msg\|order-42\|01KD3Q8T...-000` (`StartOrchestration`) | Message visible (`visible_at_ms = 1797703200100`). No `instance` document exists. |
| 10:00:00.450 | Node A | Point-read `instance\|order-42` (404); query due `orch_msg` (1 row); create `instance\|order-42` | Lock record at ETag `e1`: `orchestration_name = null`, `lock_token = "i.dHJlZTpvcmRlci00Mg.3f6c1d0a"`, `locked_until_ms = 1797703205450`, `locked_messages = ["01KD3Q8T...-000"]`, `message_attempts = {"01KD3Q8T...-000": 1}`. Fetch returns execution 1, empty history, `"unknown"` version, attempt 1. |
| 10:00:00.980 | Node A | Execute 5-operation transactional batch (table below) | Batch commits (ETag `e2` on `instance\|order-42`). Node A queues `work_item\|order-42\|1\|2` locally and returns `Ok(())`. |

| # | Batch operation | Document ID | Condition | Key fields written |
|---|---|---|---|---|
| 1 | `delete` | `orch_msg\|order-42\|01KD3Q8T...-000` | None | Removes consumed `StartOrchestration` message. |
| 2 | `create` | `history\|order-42\|1\|00000000` | Create-only | `first_event_id = 1`, `last_event_id = 2`, events `[OrchestrationStarted, ActivityScheduled]`. |
| 3 | `replace` | `instance\|order-42` | `If-Match: e1` | `orchestration_name = "ProcessOrder"`, `orchestration_version = "1.0.0"`, `pinned_duroxide_version = "0.3.0"`, `status = "Running"`, `history_pages = 1`, `event_count = 2`, `next_event_id = 3`, `lock_token = null`, `locked_messages = []`, `message_attempts = {}`, `last_ack_token = "i.dHJlZTpvcmRlci00Mg.3f6c1d0a"`. |
| 4 | `upsert` | `execution\|order-42\|1` | None | `status = "Running"`, `pinned_duroxide_version = "0.3.0"`, `started_at_ms = 1797703200980`. |
| 5 | `create` | `work_item\|order-42\|1\|2` | Create-only | `ActivityExecute` for `ReserveLamp`, `attempt_count = 0`, `has_body = false`. |

### 5.2 Turn whose ack loses its reply

`ReserveLamp` completes and inserts `orch_msg|order-42|01KD3Q9A...-000`. Node A fetches turn 2, sends the ack batch, and hits a gateway timeout after Cosmos DB commits the batch.

| Time | Actor | Action and storage state |
|---|---|---|
| 10:00:02.100 | Node A | Fetches turn 2 with `lock_token = "i.dHJlZTpvcmRlci00Mg.7a1b9e02"`, `locked_until_ms = 1797703207100`, ETag `e3`. |
| 10:00:02.300 | Node A | Submits turn 2 ack batch (`If-Match: e3`, `status = "Completed"`, `output = "\"reserved\""`). Cosmos DB commits the batch (`instance\|order-42` gets ETag `e4`, `lock_token = null`, `last_ack_token = "i.dHJlZTpvcmRlci00Mg.7a1b9e02"`), while the HTTP reply times out (408). |
| 10:00:02.800 | Node A | Marks the token `Ambiguous` and point-reads `instance\|order-42`. Sees `last_ack_token == "i.dHJlZTpvcmRlci00Mg.7a1b9e02"`. Skips resubmission, runs step 8 handoff, clears the token entry, and returns `Ok(())`. |
| 10:00:02.900 | Caller | Any duplicate `ack_orchestration_item` with the same non-ambiguous token sees no active lock and fails permanently. |

### 5.3 Turn that loses its lock to another node

Node A locks `order-42` with a 5-second timeout and stalls in process pause while Node B takes over after expiry.

| Time | Actor | Action and storage state |
|---|---|---|
| 10:00:10.000 | Node A | Locks `instance\|order-42` with token `tA`, `locked_until_ms = 1797703215000`, ETag `e5`, `message_attempts = {"m2": 1}`. Node A stalls before sending its ack. |
| 10:00:15.000 | Clock | `locked_until_ms` passes. Storage is unchanged. |
| 10:00:15.400 | Node B | Point-reads `instance\|order-42`, sees `locked_until_ms <= now_ms`, and replaces `header` with `If-Match: e5`. Token `tB` wins at ETag `e6` with `message_attempts = {"m2": 2}`. |
| 10:00:15.700 | Node B | Commits turn 2 ack batch with `If-Match: e6`, advancing `instance\|order-42` to ETag `e7` (`last_ack_token = tB`). |
| 10:00:16.200 | Node A | Resumes and calls `ack_orchestration_item(tA, ...)`. Step 2 sees `now_ms >= 1797703215000` and fails permanently without writing. If Node A sent the batch at 10:00:14.990, Cosmos DB rejects `If-Match: e5` with 412 and rolls back. |

### 5.4 Continue-as-new on `order-42`

Execution 1 of `order-42` holds key `"cursor" = "page-1"` (`base_value = null`, `delta_execution_id = 1`, `delta_value = "page-1"`) and an unmatched `QueueMessage("Note", "rush")`.

| Time | Actor | Action and storage state |
|---|---|---|
| 10:00:20.100 | Node A | Turn 3 of execution 1 calls `continue_as_new`. Ack batch (`execution_id = 1`) appends `OrchestrationContinuedAsNew`, sets `header.status = "ContinuedAsNew"` (`current_execution_id` stays `1`), updates `execution\|order-42\|1` (`status = "ContinuedAsNew"`, `completed_at_ms = 1797703220100`), and creates `orch_msg` `m_can` (`ContinueAsNew` carrying `[("Note", "rush")]`). Zero `kv` documents are rewritten. |
| 10:00:20.150 | Client | Enqueues `QueueMessage("Note", "packed")` as `orch_msg` `m_late` (`enqueue_id > m_can`). |
| 10:00:20.200 | Node A | Fetches `order-42`. Header has `current_execution_id = 1` and `status = "ContinuedAsNew"`, so `kv` key `"cursor"` evaluates `merged = true` and appears in `kv_snapshot`. Fetch returns execution 1's history and `[m_can, m_late]`. |
| 10:00:20.250 | Node A | Runtime opens execution 2 with empty history, prepends carried `("Note", "rush")` ahead of `m_late` (`"packed"`), and acks with `execution_id = 2`. Batch deletes `m_can` and `m_late`, creates `history\|order-42\|2\|00000000`, advances `header.current_execution_id = 2` (`status = "Running"`, `history_pages = 1`, `event_count = 3`, `pinned_duroxide_version = "0.3.0"`), and creates `execution\|order-42\|2`. `execution\|order-42\|1` and `kv\|order-42\|cursor` remain intact (`delta_execution_id = 1 < 2` keeps `"cursor"` in execution 2's base view). |

## 6. Invariants

1. While `instance.lock_token` is `null`, `instance.locked_until_ms` is `null` and `instance.locked_messages` is empty.
2. While `instance.lock_token` is non-null, `instance.locked_until_ms` is non-null and `instance.locked_messages` is non-empty.
3. Every key in `instance.locked_messages` has a positive integer entry in `instance.message_attempts`.
4. `instance.current_execution_id` never decreases across turns of the same `incarnation`.
5. For the current execution, `history` pages `0` through `instance.history_pages - 1` exist with strictly increasing, non-overlapping `event_id` ranges.
6. Every `Event` on `history` page `instance.history_pages - 1` has `event_id < instance.next_event_id`.
7. When `instance.orchestration_name` is `null`, `instance.history_pages` is `0` and no turn has committed metadata for this `incarnation`.
8. Each `kv` document of an instance has `delta_execution_id == null` or `delta_execution_id <= instance.current_execution_id`.
9. When `instance.custom_status_version == 0`, no `CustomStatusUpdated` event has committed on this `incarnation`.
10. Every `outbox` document created by an instance carries a unique `seq < instance.next_emit_seq` and `delivery_id = "<incarnation>.<seq>"`.

## 7. Failure cases

The table covers crashes and transient failures between any two storage requests of each algorithm.

| Failure | Result | Recovery |
|---|---|---|
| Crash in `enqueue_for_orchestrator` before the `orch_msg` create commits | No document exists in `Work`. | Caller receives an error and retries the enqueue. |
| Crash in `enqueue_for_orchestrator` after `orch_msg` commits, before local queue or peer hint | `orch_msg` is durable in `Work`. | Lease owner's change-feed reader or range scan discovers the message. |
| Crash in `fetch_orchestration_item` after reading `header` or due `orch_msg`, before the lock write | Storage is unchanged; instance remains not locked and attempts are unchanged. | Next fetch selects the instance cleanly. |
| Crash in `fetch_orchestration_item` during orphan `QueueMessage` batch before commit | Orphan `QueueMessage` documents remain in `Work`. | Next fetch repeats the orphan batch and deletes them. |
| Crash in `fetch_orchestration_item` after the header lock write commits, before history or `kv` reads finish | `instance` is locked with incremented `message_attempts` on `locked_messages`. | Lock expires after `lock_timeout`; timer queue or range scan re-queues the instance for redelivery. |
| Retryable storage failure on history or `kv` read during `fetch_orchestration_item` | Provider attempts conditional lock release with `ignore_attempt = true` and returns retryable error. | If release succeeds, attempts are unchanged; if release fails, lock expiry recovers the instance. |
| Crash in `ack_orchestration_item` after cancelled-activity point reads, before the batch commits | Nothing in the turn batch is written; `instance` stays locked. | Lock expires; next dispatcher replays the turn from the last committed state. |
| Concurrent activity completion between `ack_orchestration_item` step 5 and step 7 | Batch rolls back with 404 on the `work_item` delete; activity completion `orch_msg` stays queued. | Step 7 drops the 404 delete and resubmits the batch under the same `If-Match: lock_etag`; completion arrives on the next turn. |
| Lost HTTP reply (408, 503 or timeout) on `ack_orchestration_item` batch | Turn either committed (`last_ack_token == lock_token`) or rolled back (`lock_token` unchanged). | Step 9 point-reads `instance` and either completes handoff or resubmits the batch without duplicating history. |
| Crash in `ack_orchestration_item` after batch commit, before ready-queue handoff or immediate outbox delivery | Turn history, co-located items and `outbox` records are durable in `Work`. | Change-feed reader, timer queue, range scan and outbox relay discover and deliver all pending items. |
| Crash during `abandon_orchestration_item` or `renew_orchestration_item_lock` before commit | Previous `locked_until_ms` remains in storage. | Lock expires at `locked_until_ms`, returning fetched messages to `Visible`. |
| Crash during staged commit (section 3.10 proposal) before Phase 2 | Only `type = "staged"` manifests and pages `>= history_pages` exist; all readers ignore them. | After lock expiry, range scan deletes orphan `staged` documents, and the next turn overwrites uncommitted page slots. |
| Crash during staged commit (section 3.10 proposal) after Phase 2, before Phase 3 finishes | `header.committed_stage` is non-null; turn is committed. | Next caller on the instance or the range scan runs idempotent Phase 3 promotion and clears `committed_stage`. |

## 8. Contract coverage

| Validation module or group | How this specification meets it |
|---|---|
| `instance_creation` (4 tests) | `enqueue_for_orchestrator` writes only `orch_msg`; first fetch creates a lock-only `instance` record and returns ID 1, empty history and `"unknown"` version when `None`; first ack with name and version materializes metadata. |
| `instance_locking` (11 tests) | Conditional `create` or `replace` (`If-Match`) grants one active `lock_token`; `locked_messages` fences the exact fetched batch so later arrivals stay queued and survive the ack. |
| `lock_expiration` (O tests) | Fetch overwrites an expired `locked_until_ms` via `If-Match`; ack, abandon and renew check `now_ms < locked_until_ms` before writing and fail permanently after expiry even without takeover. |
| `atomicity` (O tests) | One transactional batch commits consumed deletes, `history`, `instance`, `execution`, `work_item`, co-located `orch_msg`, `outbox` and `kv`; duplicate `event_id` or duplicate ack fails permanently and rolls back. |
| `error_handling` (7 tests) | Invalid or expired lock tokens fail permanently with `"lock_token"` / `"Invalid lock token"`; `event_id < effective_next_event_id` is rejected; missing instance `read` returns empty; corrupt `read` / `read_with_execution` returns permanent error. |
| `capability_filtering` (20 tests) | Fetch checks `pinned_duroxide_version` against the first `SemverRange` (and returns `None` on empty vector) before any lock write; corrupt compatible history returns `Ok(Some(...))` with `history_error`; sentinel event `99999` appends without re-reading old pages. |
| `poison_message` (O tests) | `header.message_attempts` tracks per-message counts, returns the batch maximum, and delays or decrements only `locked_messages` on abandon while preserving hidden messages. |
| `queue_semantics` (O and orphan tests) | `visible_at_ms` enforces relative `enqueue_for_orchestrator` delays and absolute `TimerFired` deadlines; contextless all-`QueueMessage` batches are deleted while other racing items stay queued. |
| `multi_execution` and `race_replay` (CAN) | Predecessor `OrchestrationContinuedAsNew` and `ContinueAsNew` wake commit in one batch; `current_execution_id` advances on successor ack; `execution` records isolate per-execution history. |
| `kv_store` (35 tests) | Single `kv` document per key separates replay base (`kv_snapshot`) from live overlay via `delta_execution_id` and `header.status`, surviving `ContinueAsNew` and execution pruning without terminal rewrites. |
| `custom_status` (7 tests) | Reverse scan of `history_delta` for `CustomStatusUpdated` increments `custom_status_version` once per changing turn and upserts `custom_status` (`Some` or `null`). |
| `cancellation` (turn-side tests) | Same-turn schedule and cancel net to nothing; remaining `cancelled_activities` delete `work_item` and `work_body` unconditionally, dropping 404s when already gone. |
| `long_polling` (O tests) | Ready-queue wait honors `Duration::ZERO` without blocking and wakes on arrival or returns `Ok(None)` before the upper bound. |

### Deviations from the contract

| Area | Contract or SQLite behavior | Behavior in this design |
|---|---|---|
| Cross-partition turn outputs | SQL providers commit parent/caller turns and non-co-located target queue inserts in one database transaction. | Non-co-located messages commit atomically to `outbox` in the source batch and are delivered immediately after commit (or asynchronously by the outbox relay after a crash). |
| Cross-process enqueue visibility | Enqueued work is visible to `fetch_orchestration_item` in the next query on the same database. | Cross-process writes become fetchable on the next peer hint, change-feed poll or range scan (open decision 3). |
| Turn size bound (without section 3.10) | `ack_orchestration_item` accepts unbounded message, event, activity and key-value vectors. | Under the baseline single-batch commit, one turn is capped at `MAX_FETCH_MESSAGES = 50` and a total batch of 100 operations and 2 MB; larger turns fail permanently unless section 3.10 is adopted. |
| Post-expiry wire stall with no contender | SQLite checks `locked_until > now` inside the database commit statement. | The provider checks `now_ms < locked_until_ms` before sending; if the request stalls on the network past `locked_until_ms` and no other caller touched `instance`, Cosmos DB still commits the `If-Match` write. |

## 9. Cost

All request counts below are estimates for the baseline single-batch path and exclude background change-feed polling.

| Call | Point reads | Partition queries | Single-item writes | Transactional batches | Notes (estimates) |
|---|---|---|---|---|---|
| `enqueue_for_orchestrator` | 0 | 0 | 1 create | 0 | Single `orch_msg` insert. |
| `fetch_orchestration_item` (warm cache) | 1 (`instance`) | 1 (due `orch_msg`) | 1 create or `If-Match` replace | 0 | Zero history or `kv` reads when `history_pages` and `kv_version` match cache. |
| `fetch_orchestration_item` (cold, `P` pages, `kv_version > 0`) | `1 + P` | 2 (`orch_msg`, `kv`) | 1 `If-Match` replace | 0 | Concurrent point reads for `P` missing `history` pages. |
| `fetch_orchestration_item` (orphan `QueueMessage` drop) | 2 (`instance`, `execution`) | 1 (`orch_msg`) | 0 | 1 | Deletes orphan `QueueMessage` documents. |
| `ack_orchestration_item` (co-located, `C` uncached cancels) | `C` (`0` normally) | 0 (`1` if `kv` changed and uncached) | 0 | 1 | Plus `2` cross-partition writes per `outbox` item during immediate delivery. |
| `abandon_orchestration_item` (`delay = None`) | 0 (`1` if uncached) | 0 | 1 `If-Match` replace | 0 | Updates `instance` only. |
| `abandon_orchestration_item` (`delay = Some`) | 0 (cached from fetch) | 0 | 0 | 1 | Replaces `instance` and fetched `orch_msg` documents. |
| `renew_orchestration_item_lock` | 0 (`1` if uncached) | 0 | 1 `If-Match` replace | 0 | Replaces `instance` only. |
| `read` / `read_with_execution` (`P` pages) | `1 + P` (`2 + P` for past execution) | 0 | 0 | 0 | Point-reads `instance` (and `execution` when needed), then `P` pages. |
| `append_with_execution` | 2 (`instance`, `execution`) | 0 | 0 | 1 | Test-only helper. |

## 10. Open points

| # | Point | Proposal |
|---|---|---|
| 1 | Per-operation status inspection in `azure_data_cosmos` 1.1.2 on a failed transactional batch | To confirm: verify how `execute_transactional_batch` exposes a 404 on a cancelled `work_item` delete versus a 412 on `instance`; fall back to pre-reading `work_item` headers before the batch if the SDK hides per-operation codes. |
| 2 | Multi-range `DispatcherCapabilityFilter` | Phase-1 validation tests require evaluating only `supported_duroxide_versions[0]`. Confirm when Duroxide core switches validation to accept any range in the vector. |
| 3 | Adopting staged commit (section 3.10) for open decision 1 | Keep v1 on the single-batch path (`MAX_FETCH_MESSAGES = 50`, 100 operations, 2 MB) unless workloads exceed ~45 activities or `KeyValuesCleared` over >90 keys in one turn; adopt section 3.10 if unbounded turns are required. |
| 4 | Competing `StartOrchestration` messages on an empty-history child | Confirm whether Duroxide core will emit `SubOrchFailed` for losing starts in the first batch of a new child, as it already does once history exists. |

## Source references

| Topic | Source |
|---|---|
| Orchestrator fetch, ack, abandon, renew and history trait contract | [Provider trait: fetch, ack, abandon, read, append](https://github.com/microsoft/duroxide/blob/5d9d53bb38c51bf2174a4ae8387016c55399703d/src/providers/mod.rs#L1131-L1701) · [Renew and enqueue_for_orchestrator](https://github.com/microsoft/duroxide/blob/5d9d53bb38c51bf2174a4ae8387016c55399703d/src/providers/mod.rs#L2015-L2108) |
| Data structures (`OrchestrationItem`, `ExecutionMetadata`, `WorkItem`, `Event`, limits) | [Provider structs and WorkItem](https://github.com/microsoft/duroxide/blob/5d9d53bb38c51bf2174a4ae8387016c55399703d/src/providers/mod.rs#L198-L602) · [Event and EventKind](https://github.com/microsoft/duroxide/blob/5d9d53bb38c51bf2174a4ae8387016c55399703d/src/lib.rs#L1097-L1318) · [Runtime limits](https://github.com/microsoft/duroxide/blob/5d9d53bb38c51bf2174a4ae8387016c55399703d/src/runtime/limits.rs#L9-L48) |
| SQLite reference implementation | [Enqueue](https://github.com/microsoft/duroxide/blob/5d9d53bb38c51bf2174a4ae8387016c55399703d/src/providers/sqlite.rs#L79-L131) · [History and KV helpers](https://github.com/microsoft/duroxide/blob/5d9d53bb38c51bf2174a4ae8387016c55399703d/src/providers/sqlite.rs#L569-L724) · [Fetch, ack, read, append](https://github.com/microsoft/duroxide/blob/5d9d53bb38c51bf2174a4ae8387016c55399703d/src/providers/sqlite.rs#L742-L1761) · [Renew and abandon](https://github.com/microsoft/duroxide/blob/5d9d53bb38c51bf2174a4ae8387016c55399703d/src/providers/sqlite.rs#L2181-L2269) |
| Runtime orchestration dispatcher, duplicate starts, poison and CAN | [Orchestration dispatcher](https://github.com/microsoft/duroxide/blob/5d9d53bb38c51bf2174a4ae8387016c55399703d/src/runtime/dispatchers/orchestration.rs#L303-L1607) · [WorkItemReader start/CAN separation](https://github.com/microsoft/duroxide/blob/5d9d53bb38c51bf2174a4ae8387016c55399703d/src/runtime/state_helpers.rs#L413-L535) · [Execution action mapping](https://github.com/microsoft/duroxide/blob/5d9d53bb38c51bf2174a4ae8387016c55399703d/src/runtime/execution.rs#L150-L488) |
| Validation suite modules | [atomicity](https://github.com/microsoft/duroxide/blob/5d9d53bb38c51bf2174a4ae8387016c55399703d/src/provider_validation/atomicity.rs#L12-L530) · [capability_filtering](https://github.com/microsoft/duroxide/blob/5d9d53bb38c51bf2174a4ae8387016c55399703d/src/provider_validation/capability_filtering.rs#L132-L1100) · [cancellation](https://github.com/microsoft/duroxide/blob/5d9d53bb38c51bf2174a4ae8387016c55399703d/src/provider_validation/cancellation.rs#L701-L1256) · [custom_status](https://github.com/microsoft/duroxide/blob/5d9d53bb38c51bf2174a4ae8387016c55399703d/src/provider_validation/custom_status.rs#L58-L376) · [error_handling](https://github.com/microsoft/duroxide/blob/5d9d53bb38c51bf2174a4ae8387016c55399703d/src/provider_validation/error_handling.rs#L11-L258) · [instance_creation](https://github.com/microsoft/duroxide/blob/5d9d53bb38c51bf2174a4ae8387016c55399703d/src/provider_validation/instance_creation.rs#L11-L398) · [instance_locking](https://github.com/microsoft/duroxide/blob/5d9d53bb38c51bf2174a4ae8387016c55399703d/src/provider_validation/instance_locking.rs#L12-L767) · [kv_store](https://github.com/microsoft/duroxide/blob/5d9d53bb38c51bf2174a4ae8387016c55399703d/src/provider_validation/kv_store.rs#L63-L2340) · [multi_execution](https://github.com/microsoft/duroxide/blob/5d9d53bb38c51bf2174a4ae8387016c55399703d/src/provider_validation/multi_execution.rs#L25-L537) · [poison_message](https://github.com/microsoft/duroxide/blob/5d9d53bb38c51bf2174a4ae8387016c55399703d/src/provider_validation/poison_message.rs#L18-L870) · [queue_semantics](https://github.com/microsoft/duroxide/blob/5d9d53bb38c51bf2174a4ae8387016c55399703d/src/provider_validation/queue_semantics.rs#L299-L685) · [race_replay](https://github.com/microsoft/duroxide/blob/5d9d53bb38c51bf2174a4ae8387016c55399703d/src/provider_validation/race_replay.rs#L298-L971) |
| Cosmos DB behavior and Rust SDK | [Transactional batch](https://learn.microsoft.com/en-us/azure/cosmos-db/transactional-batch) · [Optimistic concurrency](https://learn.microsoft.com/en-us/azure/cosmos-db/database-transactions-optimistic-concurrency) · [Service limits](https://learn.microsoft.com/en-us/azure/cosmos-db/concepts-limits) · [azure_data_cosmos crate](https://docs.rs/azure_data_cosmos/latest/azure_data_cosmos/) |
