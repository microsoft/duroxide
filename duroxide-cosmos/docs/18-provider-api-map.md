# Provider API map

**Detailed specification 18 · Duroxide provider for Azure Cosmos DB · Draft 1 (December 19, 2026)**

This map connects all 49 Duroxide 0.3.0 provider methods to their storage requests and ownership checks. Start with §6 for differences from the contract and the SQL providers. Sections 7 and 8 distinguish expected validation results from gaps in the design.

[Data model](10-data-model.md) · [Leases and locks](11-leases-and-locks.md) · [Turn](12-orchestration-turn.md) · [Activities](13-activities-and-sessions.md) · [Discovery](14-work-discovery.md) · [Messaging](15-cross-partition-messaging.md) · [Management](16-management-and-deletion.md) · [Invariants](17-invariants-and-failure-model.md)

## 1. How to read this map

Signatures omit `&self`. Except for the three synchronous methods, result `T` means `async fn` returning `Result<T, ProviderError>`.

| Term | Meaning |
|---|---|
| Requests | Estimates without retries or discovery. Queries can span pages. Cache misses add reads. |
| Batch | One transaction in one logical partition, up to 100 operations and 2 MB. Header writes go first. |
| Header | The `instance` document. An incarnation identifies one lifetime of its ID. |
| Conditional | Use `If-Match` with the checked ETag. Creates require absence. |
| Lock proof | Use the live token and conditional write in [11 §7](11-leases-and-locks.md), never a feed-range lease. Apply §8 there after reply loss. |
| R | Retryable error, including transient storage failures, contention or incomplete reads. |
| P | Permanent error, including malformed data, invalid tokens or size violations. |
| Modules | Include setup calls. Indirect tests exercise the underlying operation, not this entry point. |

A turn of `order-42` can commit a start for `shipment-8` in its outbox. Only the relay proves insertion at `shipment-8`.

## 2. Provider trait

The runtime uses 19 required methods and three methods with defaults. The synchronous methods are `name`, `version` and `as_management_capability`. The design exposes administration instead of returning the default `None`.

| Method | What it does | Specified in | Storage requests on the normal path | Ownership that the request proves | Result and error classes | Validation modules |
|---|---|---|---|---|---|---|
| `name()` | Identify the implementation for diagnostics. | [18 §2](#2-provider-trait) | None | None | `&str` returns `"cosmos"`; no error. | None |
| `version()` | Report the provider version, not the runtime pin. | [18 §2](#2-provider-trait) | None | None | `&str` returns the provider crate's version; no error. | None |
| `fetch_orchestration_item(lock_timeout: Duration, poll_timeout: Duration, filter: Option<&DispatcherCapabilityFilter>)` | Check the first range before locking or decoding, then bind due messages in queue order. | [12 §3.2](12-orchestration-turn.md), [14 §3.7](14-work-discovery.md) | Header on miss, due query, selected bodies, history, keys and header check. One replace, plus a create first if absent. | Take the instance lock by conditional replace or create. Bind an initially empty lock by conditional replace. | `Option<(OrchestrationItem, String, u32)>`, maximum returned attempt or `None` if ineligible. Corrupt history sets `history_error` on a locked item. R, P. | All except `sessions` |
| `ack_orchestration_item(_lock_token: &str, _execution_id: u64, _history_delta: Vec<Event>, _worker_items: Vec<WorkItem>, _orchestrator_items: Vec<WorkItem>, _metadata: ExecutionMetadata, _cancelled_activities: Vec<ScheduledActivityIdentifier>)` | Consume exact membership, append history, update projections, cancel activities and publish work or durable intent. | [12 §§3.3–3.5](12-orchestration-turn.md), [15 §3.1](15-cross-partition-messaging.md) | Read missing inputs, execution, keys and cancellation targets. Check prior outputs if needed. One batch, then local hand-off and a relay attempt. | Conditional header replace under the instance lock. Match `last_op_id` after reply loss. | `()`; R for missing bound input, P for lost lock, illegal events or limits. | All except `sessions` and `long_polling` |
| `abandon_orchestration_item(_lock_token: &str, _delay: Option<Duration>, _ignore_attempt: bool)` | Release membership and optionally refund attempts or defer those messages only. | [12 §3.6](12-orchestration-turn.md) | Read missing lock and message data. One replace or one batch with delayed messages. | Conditional header replace under the instance lock. Check `last_op_id` on uncertainty. | `()`; R, P for invalid lock or size. | `capability_filtering`, `instance_locking`, `lock_expiration`, `poison_message`, `race_replay` |
| `read(instance: &str)` | Read the highest execution in event order without falling back to an earlier one. | [12 §3.8](12-orchestration-turn.md) | Header and uncached immutable pages | None | `Vec<Event>`, empty if absent; R, P for stable corruption. | `atomicity`, `error_handling`, `multi_execution`, `race_replay` |
| `read_with_execution(_instance: &str, _execution_id: u64)` | Read only the requested execution. | [12 §3.8](12-orchestration-turn.md) | Header, historical execution if needed, uncached pages | None | `Vec<Event>`, empty if absent or pruning; R, P for corruption. | `error_handling`, `multi_execution`, `race_replay` |
| `append_with_execution(_instance: &str, _execution_id: u64, _new_events: Vec<Event>)` | Append complete events with increasing, nonzero IDs and preserve metadata. | [12 §3.8](12-orchestration-turn.md) | Empty input needs none. Otherwise read header, execution and optional tail, create missing header, then send one batch. | No live turn. Conditional header replace and execution create or conditional replace. | `()`; R for live turn, P for overlap, removed target or limits. | None directly |
| `enqueue_for_worker(_item: WorkItem)` | Store an `ActivityExecute` with an optional separate body. | [13 §3.2](13-activities-and-sessions.md) | Read header, create if absent, then batch header, item and optional body. | No live turn. Conditional header replace and create-only item and body. | `()`; R for live turn, P for tombstone, wrong variant or duplicate pending identity. | `atomicity`, `cancellation`, `deletion`, `lock_expiration`, `poison_message`, `queue_semantics`, `sessions`, `tag_filtering` |
| `fetch_work_item(lock_timeout: Duration, poll_timeout: Duration, session: Option<&SessionFetchConfig>, tag_filter: &TagFilter)` | Select visible compatible work, lock the item and confirm its session before dispatch. | [13 §§3.3–3.6](13-activities-and-sessions.md), [14 §3.7](14-work-discovery.md) | Read item on miss, replace it, read separate body if present. For a session, read on miss and write once per group. | Conditional item replace, then create or conditionally replace the eligible session lock. | `Option<(WorkItem, String, u32)>`, item attempt or `None` on exhaustion. R, P. | Worker enqueue modules plus `long_polling` |
| `ack_work_item(token: &str, completion: Option<WorkItem>)` | Remove the item and body and optionally enqueue one matching completion or failure. | [13 §§3.7–3.9](13-activities-and-sessions.md) | Item read on miss, one batch of one to three operations | Conditional item delete under its lock. No session proof. | `()`; R, P for missing item, invalid lock or completion. | Worker enqueue modules |
| `renew_work_item_lock(token: &str, extend_for: Duration)` | Extend a live item from now and record local session activity. | [13 §3.11](13-activities-and-sessions.md) | Item read on miss and one replace | Conditional item replace under its lock | `()`; R, P for expired, cancelled or missing item. | `cancellation`, `lock_expiration`, `sessions` |
| `renew_session_lock(owner_ids: &[&str], extend_for: Duration, idle_timeout: Duration)` | Extend cached live sessions of distinct requested owners, skipping idle sessions. | [13 §3.12](13-activities-and-sessions.md) | One replace per eligible cached session | Conditional session replace for that live owner, never takeover | `usize` renewed, possibly zero; R, P. | `sessions` |
| `cleanup_orphaned_sessions(idle_timeout: Duration)` | Remove expired session locks without pending work, independent of idle time. | [13 §3.13](13-activities-and-sessions.md) | Expiry query, pending-work queries by group and one delete per orphan | Conditional delete of the observed expired version | `usize` removed, excluding conflicts; R, P. | `sessions` |
| `abandon_work_item(token: &str, delay: Option<Duration>, ignore_attempt: bool)` | Clear the item lock, set visibility and optionally subtract one attempt without going below zero. | [13 §3.10](13-activities-and-sessions.md) | Item read on miss and one replace | Conditional item replace under its lock | `()`; R, P for lost or expired lock. | `cancellation`, `lock_expiration`, `poison_message`, `queue_semantics`, `sessions`, `tag_filtering` |
| `renew_orchestration_item_lock(token: &str, extend_for: Duration)` | Extend the current turn from now without changing membership. | [12 §3.7](12-orchestration-turn.md) | Header read on miss and one replace | Conditional header replace under the instance lock | `()`; R, P for lost or expired lock. | `lock_expiration` |
| `enqueue_for_orchestrator(_item: WorkItem, _delay: Option<Duration>)` | Route by destination and store one message with a relative delay. | [12 §3.1](12-orchestration-turn.md) | One create without a header read, then local hand-off | None. Create-only message ID. | `()`; R, P for `ActivityExecute`, conflict or size. | All except `sessions` and `long_polling` |
| `as_management_capability()` | Expose the administrative methods. | [16 §1](16-management-and-deletion.md) | None | None | `Option<&dyn ProviderAdmin>` returns `Some(self)`; no error. | `bulk_deletion`, `cancellation`, `capability_filtering`, `deletion`, `kv_store`, `management`, `prune` |
| `get_custom_status(_instance: &str, _last_seen_version: u64)` | Report only a newer value or a versioned clear. | [16 §3.1](16-management-and-deletion.md) | One header read, plus status and header again on change | None | `Option<(Option<String>, u64)>`; outer `None` means absent or unchanged. R, P. | `custom_status` |
| `get_kv_value(instance: &str, key: &str)` | Read a key with the current delta over its base. | [16 §3.2](16-management-and-deletion.md) | Header, key and header again | None | `Option<String>`, `None` if missing or cleared; R, P. | `kv_store` |
| `get_kv_all_values(instance: &str)` | Return merged values, omitting clears but retaining empty strings. | [16 §3.2](16-management-and-deletion.md) | Two header reads around a key query on cache miss | None | `std::collections::HashMap<String, String>`, empty if absent; R, P. | `kv_store` indirectly |
| `get_instance_stats(instance: &str)` | Count current events, carried events, merged keys and bytes. | [16 §3.3](16-management-and-deletion.md) | Two header reads, history metadata and pages, key query on miss | None | `Option<crate::SystemStats>`, `None` if absent; R, P. | `management` |

The first ack with name and resolved version materializes the instance. Continue-as-new commits the wake with the predecessor's end. Replay reads the logical base.

Without context or a start, only a pure `QueueMessage` set qualifies for cleanup. Otherwise fetch keeps every input without counting attempts. It releases the lock or deletes the provisional header conditionally. [14 §3.3](14-work-discovery.md) suppresses repeat offers until a new message arrives.

## 3. ProviderAdmin trait

The design covers all 18 methods. Unlike the public tree, deletion also follows pending starts and tombstones.

| Method | What it does | Specified in | Storage requests on the normal path | Ownership that the request proves | Result and error classes | Validation modules |
|---|---|---|---|---|---|---|
| `list_instances()` | List materialized instances, newest first. | [16 §3.5](16-management-and-deletion.md) | One query across partitions | None | `Vec<String>`, possibly empty; R, P. | `management` |
| `list_instances_by_status(status: &str)` | Filter that list by current status. | [16 §3.5](16-management-and-deletion.md) | One filtered query across partitions | None | `Vec<String>`, possibly empty; R, P. | `management` |
| `list_executions(instance: &str)` | List retained execution IDs in ascending order. | [16 §3.4](16-management-and-deletion.md) | Two header reads around an execution query | None | `Vec<u64>`, empty if absent; R, P. | `management`, `prune` |
| `read_history_with_execution_id(instance: &str, execution_id: u64)` | Delegate to `read_with_execution`. | [16 §3.4](16-management-and-deletion.md), [12 §3.8](12-orchestration-turn.md) | Header, optional execution and uncached pages | None | `Vec<Event>`, empty if absent or pruning; R, P. | `multi_execution` indirectly |
| `read_history(instance: &str)` | Delegate to `read` without a separate latest-ID lookup. | [16 §3.4](16-management-and-deletion.md), [12 §3.8](12-orchestration-turn.md) | Header and uncached current pages | None | `Vec<Event>`, empty if absent; R, P. | `multi_execution` indirectly |
| `latest_execution_id(instance: &str)` | Read the current execution pointer. | [16 §3.4](16-management-and-deletion.md) | One header read | None | `u64`, default `1` if absent; R, P. | None directly |
| `get_instance_info(instance: &str)` | Read current identity, status, timestamps and output. | [16 §3.4](16-management-and-deletion.md) | One header read | None | `InstanceInfo`; R, P if missing. | `bulk_deletion`, `cancellation`, `capability_filtering`, `deletion`, `management`, `prune` |
| `get_execution_info(instance: &str, execution_id: u64)` | Read the named execution summary and event count. | [16 §3.4](16-management-and-deletion.md) | Header, execution and header again | None | `ExecutionInfo`; R, P if missing or pruning. | `management` |
| `get_system_metrics()` | Count instances by status, execution records and stored events. | [16 §3.5](16-management-and-deletion.md) | Three aggregate queries across partitions | None | `SystemMetrics`; R, P. | `management` |
| `get_queue_depths()` | Subtract held messages and exclude locked activities. Timers count as orchestration messages. | [16 §3.5](16-management-and-deletion.md) | Three aggregate queries across partitions | None | `QueueDepths`, `timer_queue = 0`; R, P. | `management` |
| `list_children(instance_id: &str)` | Find distinct direct children, checking remote links against child headers. | [16 §3.6](16-management-and-deletion.md) | Two parent reads, two queries and one read per linked child | None | `Vec<String>`, empty if absent; R, P. | `deletion` |
| `get_parent_id(instance_id: &str)` | Return the parent ID or identify a root. | [16 §3.4](16-management-and-deletion.md) | One header read | None | `Option<String>`, `None` for root; R, P if missing. | `deletion` |
| `delete_instances_atomic(ids: &[String], force: bool)` | Check the explicit set for omitted children and running members, fence it, then purge. | [16 §3.7](16-management-and-deletion.md) | Read members and closure, send fence batches, drain streams, purge and release. | Conditional header replaces or creates, stream conditions and conditional tombstone releases | `DeleteInstanceResult`; R, P for failed preconditions or strict limits. | `deletion` |
| `get_instance_tree(instance_id: &str)` | Walk direct children once per ID, including the supplied root. | [16 §3.6](16-management-and-deletion.md) | One `list_children` per visited ID | None | `InstanceTree`, singleton if missing; R, P. | `deletion` |
| `delete_instance(instance_id: &str, force: bool)` | Delete a root and its descendants or resume an earlier deletion. | [16 §§3.7–3.8](16-management-and-deletion.md) | Root read, closure walk and deletion requests for the set | Same conditional fences, stream writes and releases as explicit deletion | `DeleteInstanceResult`; R, P for missing root, direct child or disallowed running member. | `cancellation`, `deletion`, `kv_store` |
| `delete_instance_bulk(filter: InstanceFilter)` | Select eligible terminal roots and apply nonforced deletion per tree. | [16 §3.8](16-management-and-deletion.md) | Candidate query or allowlist reads, rechecks and deletion requests per tree | Per-tree deletion proof, not one bulk lock | `DeleteInstanceResult`, zero for no matches; R, P. | `bulk_deletion` |
| `prune_executions(instance_id: &str, options: PruneOptions)` | Remove eligible ended executions but retain the current execution and live projections. | [16 §3.9](16-management-and-deletion.md) | Header and execution query, mark each selection, read and delete pages in batches, then delete the record. | Conditional execution mark and final delete. Immutable page IDs need no lock. | `PruneResult`; R, P if instance missing. | `kv_store`, `prune` |
| `prune_executions_bulk(filter: InstanceFilter, options: PruneOptions)` | Apply retention per matching instance, including running instances and children. | [16 §§3.8–3.9](16-management-and-deletion.md) | Candidate query or allowlist reads, rechecks and prune requests per instance | Per-execution mark and delete conditions | `PruneResult`, zero for no matches; R, P. | `prune` |

## 4. ManagementProvider trait

The adapter in [16 §1](16-management-and-deletion.md) forwards all nine reads to `ProviderAdmin` instead of using their defaults.

| Method | What it does | Specified in | Storage requests on the normal path | Ownership that the request proves | Result and error classes | Validation modules |
|---|---|---|---|---|---|---|
| `list_instances()` | List materialized instances. | [16 §3.5](16-management-and-deletion.md) | One global query | None | `Vec<String>`; R, P. | `management` indirectly |
| `list_instances_by_status(_status: &str)` | Filter by current status. | [16 §3.5](16-management-and-deletion.md) | One global query | None | `Vec<String>`; R, P. | `management` indirectly |
| `list_executions(_instance: &str)` | List retained execution IDs. | [16 §3.4](16-management-and-deletion.md) | Two header reads and one query | None | `Vec<u64>`; R, P. | `management`, `prune` indirectly |
| `read_execution(instance: &str, _execution_id: u64)` | Call `read_history_with_execution_id`. | [16 §3.4](16-management-and-deletion.md) | Header, optional execution and uncached pages | None | `Vec<Event>`, empty if absent; R, P. | `multi_execution` indirectly |
| `latest_execution_id(_instance: &str)` | Read the current pointer. | [16 §3.4](16-management-and-deletion.md) | One header read | None | `u64`, default `1`; R, P. | None directly |
| `get_instance_info(instance: &str)` | Read the current instance summary. | [16 §3.4](16-management-and-deletion.md) | One header read | None | `InstanceInfo`; R, P if missing. | `management`, `deletion` indirectly |
| `get_execution_info(instance: &str, _execution_id: u64)` | Read the named execution summary. | [16 §3.4](16-management-and-deletion.md) | Three reads | None | `ExecutionInfo`; R, P if missing. | `management` indirectly |
| `get_system_metrics()` | Return status, execution and event totals. | [16 §3.5](16-management-and-deletion.md) | Three global queries | None | `SystemMetrics`; R, P. | `management` indirectly |
| `get_queue_depths()` | Return available queue counts. | [16 §3.5](16-management-and-deletion.md) | Three global queries | None | `QueueDepths`; R, P. | `management` indirectly |

### Test-only interfaces

The `provider-test` feature exposes two factories. Duroxide supplies the defaults below.

| Trait | Method | Design requirement or default |
|---|---|---|
| `ProviderFactory` | `async fn create_provider() -> Arc<dyn Provider>` | Supply a fresh isolated provider per call, including fresh local queues and caches. |
| `ProviderFactory` | `fn lock_timeout() -> Duration` | Use the 5-second default unless a fixture specifies its own duration. |
| `ProviderFactory` | `fn short_poll_threshold() -> Duration` | The default is 100 ms. The long-poll tests do not use it. |
| `ProviderFactory` | `async fn corrupt_instance_history(_instance: &str)` | Override the panic. Corrupt stored history and invalidate the cached prefix under [12 §3.8](12-orchestration-turn.md). |
| `ProviderFactory` | `async fn get_max_attempt_count(_instance: &str) -> u32` | Override the panic. Inspect `message_attempts` on the tested header without taking another lock. |
| `ProviderStressFactory` | `async fn create_provider() -> Arc<dyn Provider>` | Supply a separate isolated stress fixture. |
| `ProviderStressFactory` | `fn stress_test_config() -> StressTestConfig` | The trait supplies `StressTestConfig::default()`. |

## 5. Background tasks

These periods are design settings, not latency bounds. Section 2 covers runtime calls to renew and clean up sessions.

| Task | Owner specification and section | Period or trigger | Storage requests |
|---|---|---|---|
| Lease balance | [11 §§3.1–3.3](11-leases-and-locks.md) | Every 30 seconds with jitter | Query nodes and leases, list feed ranges, create missing leases and conditionally replace leases for transfer or retirement. |
| Feed readers and checkpoint | [14 §3.2](14-work-discovery.md) | After acquisition and first scan. Empty pulls back off from 100 ms to 1 second with jitter. | Pull change pages. Every 10 seconds conditionally renew each lease with the processed continuation and `work_session_token`. |
| Range scan | [14 §3.6](14-work-discovery.md) | On acquisition, on refill and every 25 seconds with up to 2 seconds of jitter | Run four bounded queries per owned range for messages, work items, outbox documents and tombstones. |
| Backstop scan | [14 §3.6](14-work-discovery.md) | Every 30 seconds while dispatcher slots run | Run the same four queries on one other range in rotation without changing a lease. |
| Outbox relay | [15 §§3.2–3.6](15-cross-partition-messaging.md) | Unresolved or blocked streams after immediate delivery, feed, scan or retry | Reserve the stream, find its head and read source header and output together. Batch the destination effect with the cursor. Hand off only real queue rows, then confirm. |
| Deletion recovery | [16 §§3.7–3.8](16-management-and-deletion.md), [15 §3.2](15-cross-partition-messaging.md) | Scan finds a tombstone at least 60 seconds old | Fence descendants and close internal streams. Drain external streams with fresh reads and matching `delete_id`, then purge and conditionally release tombstones. |
| Timer queue | [14 §3.4](14-work-discovery.md) | Earliest visibility, reservation or lock deadline | No storage write for expiry. Reoffer references for validation by the next fetch. |
| Node heartbeat | [14 §3.1](14-work-discovery.md) | Registration, then every 10 seconds | Create `node` with 30-second expiry, conditionally replace it and refresh the registry by query. |

## 6. Deviations from the contract

This table combines the differences in §8 of specifications 12 through 16.

| # | Contract point or SQL-provider behaviour | Behaviour of this design | When a user can observe it | Declared in |
|---|---|---|---|---|
| **Visibility and timing** | | | | |
| 1 | A poll can see committed work immediately. | Discovery can lag a remote commit or local eviction. | A zero poll returns `None` before discovery catches up. | 12, 13, 14 |
| 2 | A lock must still be live at commit. | The node checks time before sending, but the ETag tests only the version. | A delayed write commits after expiry without takeover. | 12, 13 |
| 3 | One direct enqueue should insert once. | Consumption can remove the evidence for a retry after a lost reply. | A retry or late original request inserts a second message or activity. | 12, 13 |
| 4 | A management view can reflect one committed state. | Session reads can lag and global aggregates include physical rows without a shared snapshot. | Counts disagree across nodes or include rows during cleanup. | 16 |
| **Limits** | | | | |
| 5 | A fetch returns all visible inputs. | A turn binds at most 40 IDs and returns at most 512 KiB, reserving starts and wakes. | Excess messages and later arrivals wait for another turn. | 12, 14 |
| 6 | A turn can commit all its changes together. | One batch must fit 100 operations and 2 MB including the header. | An oversized turn or mandatory input set can prevent even a failure ack. | 12 |
| 7 | Attempts can persist for every outstanding message. | The proposed header limit is 512 KiB with at most 4,096 nonzero attempt entries. | An oversized header fails permanently instead of losing attempt counts. | 12 |
| 8 | Activity requests and completions can carry arbitrary payloads. | Admission checks that a poison failure fits but cannot predict the result size. | A request or its later completion fails permanently. | 13 |
| 9 | An input need only fit at the sender. | Every encoded `orch_msg` must fit 512 KiB, or 256 KiB for starts, including maximum visibility. | Direct enqueue, worker completion or a turn rejects oversized inputs before commit. | 12 §2, 13 §3.8, 15 §3.1 |
| **Deletion and pruning** | | | | |
| 10 | An explicit set deletes atomically. | Only a fence that fits one partition and one batch is atomic. | A stopped deletion leaves a fenced subset and may require retry for unrelated roots. | 16 |
| 11 | Deletion without force protects running instances. | After the first tombstone the deletion fences every member it finds. | A child that starts after the running check can disappear. | 16 |
| 12 | An atomic orphan check protects the whole tree. | Collection and registration do not share a transaction. | A racing first ack or registration can leave a child outside the cascade. | 16 |
| 13 | Deletion stops workers immediately. | Workers can fetch or complete until purge removes the item. | External effects or a completion can survive the fence. | 13, 16 |
| 14 | A prune removes the full selection atomically. | Each mark hides one execution before its pages disappear. | After failure a later prune or deletion must finish the marked subset. | 16 |
| 15 | Counts describe the entire deletion. | Only confirmed removals attributable to the completing call count. | A resumed call reports fewer deletes and background recovery reports none. | 16 |
| **Sessions and activities** | | | | |
| 16 | A session fetch takes both locks atomically. | The item lock precedes a separate session write. | A crash between writes can charge an extra attempt without dispatch. | 13, 14 |
| 17 | Session ownership excludes overlapping physical starts. | The provider serializes admission, not execution. | A stall or clock skew permits overlap, repetition or work after cancellation. | 13 |
| 18 | Compatible workers can make progress on available work. | A live owner with incompatible tags delays other owners as in SQL. | Continued renewal can delay the item indefinitely. | 13, 14 |
| 19 | A successful worker commit gives the caller success. | After a lost reply an absent item means permanent failure, not proof of completion. | The runtime can attempt abandon after a committed completion. | 13 |
| 20 | Poison handling receives failed work. | An undecodable activity request stays in storage for repair. | Healthy work continues but the runtime cannot fail that request as poison. | 13 |
| 21 | Heartbeat covers all active sessions of the requested owners. | Only cached sessions participate and item activity updates memory first. | Restart or activity on another node can shorten affinity. | 13 |
| 22 | Cleanup removes only sessions without pending work. | A stale query or concurrent enqueue can hide pending work. | The expired session disappears but the work remains. | 13 |
| 23 | Direct worker enqueue and completion accept general work items. | Enqueue may create a lock record and rejects duplicate pending identities, while completion must match the scheduled activity. | A live turn causes contention or an invalid helper request fails permanently. | 13 |
| 24 | SQLite permits expired abandon before takeover. | Worker abandon requires an unexpired token. | The runtime's requested 100 ms delay does not apply after expiry. | 13 |
| **Cross-partition delivery** | | | | |
| 25 | A turn publishes every destination row atomically. | The source commits durable intent and attempts delivery before returning. | Ack succeeds before the destination can fetch or the source can confirm. | 12, 15 |
| 26 | A direct child appears in the parent's tree immediately. | Remote registration follows first materialization and can discard a link on stale absence or deletion. | Listing or deletion can miss the child temporarily or permanently. | 12 §3.4, 15 §3.2, 16 §3.6 |
| 27 | SQL addresses some messages by name across reuse. | Client messages, starts and messages from the same parent incarnation can reach a reused name. | A new instance receives an earlier message after deletion. | 12, 15 |
| 28 | A direct start supplies a parent ID without its incarnation. | A null `parent_incarnation` attaches the child by name, even to a later incarnation with that ID. | Cancellation, listing, deletion, a late link or a reply can involve the recreated parent. | 12 §3.2, 15 §8, 16 §3.6 |
| 29 | One stream delivers in order without duplicate insertion. | Outside the five bounds in [15 §3.6](15-cross-partition-messaging.md), delivery is at least once. | After the delivery record expires, a retry can insert the same message again. | 15 |

## 7. Validation suite

These forecasts cover 235 public functions in 20 modules, not measured results. Assume isolated fixtures, a healthy local hand-off and requests within their deadlines. A pass does not prove the cross-node failure cases in [17](17-invariants-and-failure-model.md).

| Module (tests) | Specifications that cover it | Expected result |
|---|---|---|
| `atomicity` (5) | 12, 13, 15 | Pass for local rollback, not proof of remote delivery. |
| `bulk_deletion` (4) | 12, 15, 16 | Pass. `test_delete_instance_bulk_cascades_to_children` needs name matching and timely remote registration (deviations 26 and 28). |
| `cancellation` (16) | 12, 13, 16 | Pass. The orphan activity test permits either worker outcome under deviation 13. Fetch discards late completions bound to a dead incarnation. |
| `capability_filtering` (20) | 12, 14 | Needs a provider-specific test fixture for corruption and maximum attempts. Apply the first range before locking or decoding. |
| `custom_status` (7) | 12, 16 | Pass, including versioned clears. |
| `deletion` (13) | 12, 13, 15, 16 | Pass. Name matching covers `test_list_children`, `test_delete_get_instance_tree` and `test_delete_instances_atomic_orphan_detection` (deviation 28). `test_cascade_delete_hierarchy` also needs the guarded parent replacement, cursor advance and link upsert before collection (deviation 26). |
| `error_handling` (7) | 12, 16 | Needs a provider-specific test fixture for `test_read_corrupted_history_returns_error` and `test_read_with_execution_corrupted_history_returns_error`. |
| `instance_creation` (4) | 12, 14, 15 | Pass. `test_sub_orchestration_instance_creation` needs immediate delivery and a real local reference for the zero poll. Faults can delay delivery (deviation 25). |
| `instance_locking` (11) | 11, 12, 14 | Pass within the fetch bound. |
| `kv_store` (35) | 12, 15, 16 | Pass. `test_kv_delete_instance_with_children` removes the child's keys with name matching and remote registration where needed (deviations 26 and 28). |
| `lock_expiration` (13) | 11, 12, 13, 14 | Pass for expiry before submission. |
| `long_polling` (5) | 12, 13, 14 | Pass for both long polls and the upper bound. Both short-poll alternatives are inapplicable. |
| `management` (13) | 12, 16 | Pass, including carried events and merged key bytes. |
| `multi_execution` (5) | 12, 16 | Pass for current and named histories. |
| `poison_message` (11) | 11, 12, 13 | Pass for individual attempts and refunds. |
| `prune` (4) | 12, 16 | Pass, including running instances. |
| `queue_semantics` (9) | 12, 13, 14 | Pass with visibility before enqueue order. |
| `race_replay` (10) | 12, 14, 15 | Pass. `test_continue_as_new_duplicate_start` resets the successor cursor and routes the failure without attaching the rejected parent. |
| `sessions` (33) | 11, 13, 14 | Pass on one node, including ack after session expiry. |
| `tag_filtering` (10) | 13, 14 | Pass with filtering before the item lock. |

## 8. Open points

The remaining gaps concern proof after lost replies, test fixtures and direct coverage.

| Coverage gap | What remains to specify or test |
|---|---|
| `fetch_work_item`, `renew_session_lock` | In 11 §8 matching owner, expiry and activity time suffice. Section 13 §3.5 also requires an attributable ETag change and another conditional confirmation after an ambiguous create. |
| `renew_work_item_lock` | Sections 11 §8 and 13 §3.11 require the requested expiry. Worker renewal in 13 also requires an attributable ETag change. |
| Factory coverage | Specify isolation for both `create_provider` methods and the two validation overrides in §4. The default corruption and attempt hooks panic. |
| Direct test coverage | Exercise append, all-key reads, both administrative history aliases, the latest execution ID and all nine adapter methods directly. Shared tests of their underlying operations do not verify forwarding. |

## Source references

All links pin the Duroxide 0.3.0 source used for this map.

| Subject | Pinned source |
|---|---|
| Runtime contract | [Provider](https://github.com/microsoft/duroxide/blob/5d9d53bb38c51bf2174a4ae8387016c55399703d/src/providers/mod.rs#L1111-L2193) |
| Administrative contract | [ProviderAdmin](https://github.com/microsoft/duroxide/blob/5d9d53bb38c51bf2174a4ae8387016c55399703d/src/providers/mod.rs#L2297-L2777) |
| Read-only contract | [ManagementProvider](https://github.com/microsoft/duroxide/blob/5d9d53bb38c51bf2174a4ae8387016c55399703d/src/providers/management.rs#L42-L343) |
| Validation modules, direct child helper and factory | [Provider validation](https://github.com/microsoft/duroxide/blob/5d9d53bb38c51bf2174a4ae8387016c55399703d/src/provider_validation/mod.rs#L1-L205) |
| Stress fixture | [ProviderStressFactory](https://github.com/microsoft/duroxide/blob/5d9d53bb38c51bf2174a4ae8387016c55399703d/src/provider_stress_test/parallel_orchestrations.rs#L19-L32) |
| Direct child traversal and orphan detection | [Deletion fixtures](https://github.com/microsoft/duroxide/blob/5d9d53bb38c51bf2174a4ae8387016c55399703d/src/provider_validation/deletion.rs#L516-L967) |
