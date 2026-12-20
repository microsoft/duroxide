# Cross-partition messaging

**Detailed specification 15 · Duroxide provider for Azure Cosmos DB · Draft 1 (December 19, 2026)**

When a turn addresses an instance in another logical partition, it writes an `outbox` document in its commit batch. A relay delivers messages in sequence order via one destination batch creating both `orch_msg` and a `delivery` record. After deleting `outbox`, the relay sets a grace-period `ttl` on `delivery`.

This specification depends on the [high-level design](01-high-level-design.md), [data model](10-data-model.md), [leases and locks](11-leases-and-locks.md), [orchestration turn](12-orchestration-turn.md), [work discovery](14-work-discovery.md) and [management and deletion](16-management-and-deletion.md).

## 1. Scope

This specification defines cross-partition turn messaging: outbox staging, destination delivery, confirmation, ordering and retention. The turn batch belongs to [orchestration turn](12-orchestration-turn.md), and tree deletion belongs to [management and deletion](16-management-and-deletion.md).

| Call or background task | Owner | Partition scope | Purpose |
|---|---|---|---|
| `ack_orchestration_item` (staging) | `Provider` | Source partition | Routes outgoing items and stages `outbox` and `child_link` documents. |
| `ack_orchestration_item` (immediate relay) | `Provider` | Source and destination | Delivers eligible `outbox` items before `ack_orchestration_item` returns. |
| `fetch_orchestration_item` (source order) | `Provider` | Destination partition | Sorts same-source arrivals by `source_seq` inside one fetched batch. |
| `delete_instances_atomic` (Phase 2 drain) | `ProviderAdmin` | Source and destination | Delivers external `outbox` items before removing tombstones. |
| Background outbox relay | Lease owner | Source range and destinations | Retries pending `outbox` items discovered via change feed and range scan. |
| Orphan `delivery` sweep | Lease owner | Leased feed range | Sets `ttl` on old `delivery` records whose `outbox` is gone. |

### 1.1 Which messages use the outbox

Only `orchestrator_items` passed to `ack_orchestration_item` can use the outbox. `worker_items` always belong to the emitting instance and stay in `source_pk`. Client calls to `enqueue_for_orchestrator` write `orch_msg` directly into `dest_pk` without an outbox.

For a turn of `source_instance_id` (`S`) with `source_pk = partition_key(S)`, the sender routes each `WorkItem` as follows.

1. If the variant is `SubOrchCompleted` or `SubOrchFailed`, set `dest_instance_id = parent_instance`.
2. For every other `WorkItem` variant, set `dest_instance_id = instance`.
3. Compute `dest_pk = partition_key(dest_instance_id)` from the [data model](10-data-model.md).
4. Compare `dest_pk` against `source_pk`.
5. If `dest_pk == source_pk`, the target is co-located: create `orch_msg` directly in the `source_pk` turn batch.
6. If `dest_pk != source_pk`, the target is not co-located: create an `outbox` document in the `source_pk` turn batch.

Four runtime flows produce `dest_pk != source_pk`.

| Flow | `WorkItem` variant | Emitter | Receiver | `child_link` |
|---|---|---|---|---|
| Detached start | `StartOrchestration` (`parent_instance = null`) | Any instance `S` | Root `D` (`dest_pk != source_pk`) | No |
| Caller-chosen child start | `StartOrchestration` (`parent_instance = Some(S)`) | Parent `S` | Child `D` (`dest_pk != source_pk`) | Yes, in `source_pk` |
| Child completion or failure | `SubOrchCompleted` or `SubOrchFailed` | Non-co-located child `D` | Parent `S` (`dest_pk != child_pk`) | No |
| Child cancellation | `CancelInstance` | Parent `S` | Non-co-located child `D` | No |

Placement uses `partition_key` alone, not ancestry. An explicit child ID `order-42::sub::custom` hashes to `tree:order-42` and stays co-located with `order-42`. A generated child `shipment-8::sub::3` hashes to `tree:shipment-8` and is co-located with `shipment-8`, not `order-42`. Direct test calls to `ack_orchestration_item` can pass any `WorkItem` for another partition, and step 6 routes all of them through the outbox.

## 2. Stored state

All documents below live in the `Work` container defined in the [data model](10-data-model.md).

| Document | Partition key | Written by | Read by | Deleted by |
|---|---|---|---|---|
| `instance` | `source_pk` or `dest_pk` | Fetch, ack, delete | Fetch, `list_children`, delete | Phase 3 delete |
| `outbox` | `source_pk` | Source turn batch | Relays, Phase 2 delete, orphan sweep | Confirmation or co-deletion |
| `delivery` | `dest_pk` | Delivery batch, co-deletion, confirmation | Conflict check, orphan sweep | Cosmos DB TTL purge |
| `orch_msg` | `dest_pk` | Delivery batch | `fetch_orchestration_item` | Turn ack or delete |
| `child_link` | `source_pk` | Parent turn batch, child first ack | `list_children`, `delete_instances_atomic` | Phase 2 delete |

### 2.1 The `outbox` document and `delivery_id`

Each turn of `S` assigns sequence numbers from `header.next_emit_seq` in `orchestrator_items` order. Every emitted orchestrator message—co-located or cross-partition—takes `seq = next_emit_seq` and increments `next_emit_seq` by `1`. The updated `next_emit_seq` commits on `instance|<key(S)>` in the same batch.

Each cross-partition item writes `"outbox|" + key(S) + "|" + format("{:012}", seq)` in `source_pk`:

- `source_instance_id` is `S`, and `seq` is the allocated integer.
- `delivery_id` is `format!("{}.{}", header.incarnation, seq)`, fixed at turn commit.
- `dest_instance_id` is `D`, and `dest_pk` is `partition_key(D)`.
- `item` holds the serialized `WorkItem` unchanged.
- `visible_at_ms` is `fire_at_ms` for `TimerFired`, and the committing node's `now_ms` otherwise.

`delivery_id` survives instance deletion and ID reuse for two reasons. First, the runtime drops the scheduling event ID on detached `StartOrchestration` items, and providers must not parse `history_delta`. Allocating `seq` from `next_emit_seq` needs no history inspection. Second, every newly created `instance` header gets a fresh UUID v4 `incarnation`. If `order-42` is deleted and recreated, its new `next_emit_seq = 1` pairs with a new `incarnation` and never collides with earlier `delivery` records.

### 2.2 Cross-partition parent and child links (`child_link`)

Co-located children share `source_pk` and are found by querying `type = "instance"` on `parent_instance_id`. A non-co-located child lives in `child_pk`, so `source_pk` stores `"child_link|" + key(P) + "|" + key(child)` with `parent_instance_id`, `child_instance_id`, `child_pk` and `created_at_ms`. Detached starts (`parent_instance = null`) never write `child_link`.

1. When parent `P` commits a cross-partition `StartOrchestration` with `parent_instance == Some(P)`, the turn batch upserts `child_link` in `partition_key(P)`. Upsert avoids `409 Conflict` if `P` schedules the same explicit child ID again in a later execution.
2. When a child's first `ack_orchestration_item` sets `parent_instance_id = Some(P)` with `partition_key(P) != child_pk`, the provider creates `child_link` in `partition_key(P)` and ignores `409`. That covers tests that call `enqueue_for_orchestrator` directly.

A `child_link` is a candidate pointer, not proof of ownership. In [management and deletion](16-management-and-deletion.md), `list_children`, `get_instance_tree`, `delete_instance` and `delete_instances_atomic` point-read `instance|<key(child)>` in `child_pk`. They keep the child only if `state == "active"`, `orchestration_name` is non-null, and `parent_instance_id == Some(P)`. `get_parent_id` reads the child header directly.

### 2.3 Required index additions

No new document fields are needed beyond Draft 1 of the [data model](10-data-model.md). Five index entries in the `Work` container are required so outbox queries, `child_link` lookups and orphan sweeps use the index.

| Kind | Path or composite tuple | Used by |
|---|---|---|
| Included path | `/source_instance_id/?` | Outbox order check, Phase 2 outbox drain and outbox range scan. |
| Included path | `/dest_instance_id/?` | Per-destination ordering query in `source_pk`. |
| Included path | `/received_at_ms/?` | Orphan `delivery` sweep for records older than 24 hours. |
| Included path | `/ttl/?` | Filtering `NOT IS_DEFINED(c.ttl)` in the orphan `delivery` sweep. |
| Composite index | `(/source_instance_id ASC, /seq ASC)` | `ORDER BY c.source_instance_id ASC, c.seq ASC` in the outbox range scan. |

## 3. Algorithms

Every request uses Session consistency and passes and updates the provider's session tokens per partition. Transient status codes (`429`, `408`, `503` and transport timeouts) retry with backoff as stated per algorithm.

### 3.1 Outbox staging inside `ack_orchestration_item`

Before submitting the turn commit batch in `source_pk` ([orchestration turn](12-orchestration-turn.md)), the provider stages cross-partition items as follows.

1. Read `incarnation` and `seq_cursor = next_emit_seq` from the locked `instance` header of `source_instance_id` (or `1` on first ack).
2. Record `turn_first_seq = seq_cursor`.
3. Iterate through `orchestrator_items` in index order. For each `item`, assign `seq = seq_cursor` and set `seq_cursor = seq_cursor + 1`.
4. Determine `dest_instance_id` and `dest_pk` by section 1.1.
5. If `dest_pk == source_pk`, add a `create` of `orch_msg` in `source_pk` with `source_instance_id = Some(S)` and `source_seq = Some(seq)`.
6. If `dest_pk != source_pk`, build the `outbox` document of section 2.1.
7. Verify that the serialized `outbox` size plus `512` bytes of `delivery` envelope overhead does not exceed `2,097,152` bytes (2 MB). If it exceeds that bound, return `ProviderError::permanent` before submitting the turn batch so no undeliverable `outbox` document can commit.
8. Append the `outbox` creation to the turn batch. If `item` is `StartOrchestration` with `parent_instance == Some(S)`, also append an unconditional `upsert` of `child_link` in `source_pk`.
9. Store `next_emit_seq = seq_cursor` on the `instance` header replace (which carries `If-Match` with the instance lock ETag).

| Order in turn batch (`source_pk`) | Operation | Document ID | Precondition |
|---|---|---|---|
| With header update | Replace | `instance\|<key(S)>` | `If-Match` on lock ETag |
| Per cross-partition item | Create | `outbox\|<key(S)>\|<seq, 12 digits>` | Create-only (fails on `409`) |
| Per non-co-located child start | Upsert | `child_link\|<key(S)>\|<key(child)>` | None |

If the turn batch reply is lost, the retry rule in [leases and locks](11-leases-and-locks.md) reads `instance|<key(S)>`. When `last_ack_token` equals the turn's lock token, the `outbox` documents are committed, and `ack_orchestration_item` proceeds to the immediate relay of section 3.4.

### 3.2 Destination delivery batch and conflict rule

Given one `outbox` document `m` (and its `_etag` in `source_pk`), a relay delivers `m` to `m.dest_pk` as one transactional batch.

1. Generate a fresh 26-character time-ordered `enqueue_id` using the relay node's clock `now_ms`.
2. Build `delivery` with `id = "delivery|" + m.delivery_id`, `pk = m.dest_pk`, `delivery_id = m.delivery_id`, `source_instance_id = m.source_instance_id`, `dest_instance_id = m.dest_instance_id`, `received_at_ms = now_ms` and no `ttl` field.
3. Build `orch_msg` with `id = "orch_msg|" + key(m.dest_instance_id) + "|" + enqueue_id`, `pk = m.dest_pk`, `instance_id = m.dest_instance_id`, `enqueue_id`, `visible_at_ms = m.visible_at_ms`, `kind` set to the `WorkItem` variant name, `item = m.item`, `source_instance_id = m.source_instance_id` and `source_seq = m.seq`.
4. Submit one transactional batch in `m.dest_pk` with the two operations below.

| # | Operation in `m.dest_pk` | Document ID | Precondition |
|---|---|---|---|
| 1 | Create | `delivery\|<m.delivery_id>` | Create-only |
| 2 | Create | `orch_msg\|<key(m.dest_instance_id)>\|<enqueue_id>` | Create-only |

5. If the batch returns `200` or `201`, capture the `dest_pk` session token, mark `m` as Delivered, notify discovery (step 10), and proceed to section 3.3.
6. If the batch returns per-operation statuses showing `424 Failed Dependency` on operation 1 and `409 Conflict` on operation 2, `enqueue_id` collided and the batch rolled back. Repeat from step 1 with a fresh `enqueue_id`.
7. If the batch fails with `409 Conflict` on operation 1, an unsplit batch `409`, `408`, `503`, or a transport timeout, the outcome is ambiguous or conflicted. Never treat a failed batch as delivered without inspecting storage.
8. Issue a point read for `"delivery|" + m.delivery_id` in `m.dest_pk` with no precondition.
9. If the point read returns `200`, verify `doc.delivery_id == m.delivery_id`, `doc.source_instance_id == m.source_instance_id` and `doc.dest_instance_id == m.dest_instance_id`. When all three match, mark `m` as Delivered and proceed to section 3.3. If any field mismatches, quarantine `m` as permanent data corruption (section 3.5).
10. When step 5 commits `orch_msg`, update discovery for `m.dest_pk`. If this node leases `m.dest_pk`, queue the reference locally; otherwise send a peer hint with `m.dest_pk`'s session token ([work discovery](14-work-discovery.md)).
11. If step 8 returns `404 Not Found` (or the batch failed with `429`), nothing committed in `m.dest_pk`. Keep `m` in Pending for retry.

**Destination instance deleted or tombstoned.** The delivery batch never reads or writes the destination `instance` header.

- **Absent header (new or deleted).** A `StartOrchestration` triggers header creation on the next fetch. `fetch_orchestration_item` drops orphan `QueueMessage`-only batches. Other non-start variants (`CancelInstance`, `SubOrchCompleted`, `SubOrchFailed`, `ExternalRaised`) lack a header or start item, so fetch leaves them unconsumed.
- **Tombstone header (`state == "deleted"`).** `fetch_orchestration_item` skips tombstoned instances. Phase 2 deletion or the tombstone sweep ([management and deletion](16-management-and-deletion.md)) deletes every `orch_msg` for `m.dest_instance_id` before Phase 3. It keeps `delivery` documents so concurrent relays cannot insert another `orch_msg`.

### 3.3 Confirmation and grace-period retention

Once `m` reaches Delivered, the relay confirms it in two ordered writes across the two partitions.

1. Issue `delete_item` for `m.id` in `m.source_pk` with `If-Match` on `m._etag`.
2. Treat `204`, `404` and `412` as confirmed. `404` means another relay deleted `m`. `412` means `S` was recreated under a new `incarnation` at the same `seq`, and `If-Match` protects the new document.
3. On a transient error (`429`, `408`, `503` or timeout), stop confirmation for retry. Never set `ttl` on `delivery` before step 1 succeeds.
4. Issue `replace_item` on `"delivery|" + m.delivery_id` in `m.dest_pk` with no precondition, setting `ttl = delivery_grace_period_s` (proposed: `3,600` seconds). Ignore `404`.
5. If step 4 fails transiently, `m` stays Confirmed because `m` is gone from `m.source_pk`. The orphan sweep (section 3.7) sets `ttl` later.

**Why `delivery` has no `ttl` before confirmation.** Both containers enable time to live with no default expiry, so a `delivery` document without `ttl` never expires. Suppose a relay delivers `m`, loses the reply, and the source range stays offline for hours. The `delivery` record remains in `m.dest_pk` throughout the outage. When the relay recovers, step 4 of section 3.2 gets `409` and step 8 confirms the record, preventing a duplicate `orch_msg`. Expiring unconfirmed receipts or dropping old `outbox` items would break single-enqueue or at-least-once guarantees.

**Why a grace period is required.** After Relay A deletes `m`, a stalled Relay B that read `m` earlier can still send its batch. Cosmos DB caps batch execution at 5 seconds, and the Rust SDK retry window stays below 5 minutes. Retaining `delivery` for `3,600` seconds outlives every in-flight retry.

**Batching and deferring confirmation writes.** Because `m.source_pk` and `m.dest_pk` differ, steps 1 and 4 cannot share one batch.

- **`outbox` delete (`source_pk`).** Ordering (section 3.6) waits for `outbox` deletion, so step 1 runs without deferral. If one relay pass confirms items for several destinations in `source_pk`, it may batch their `If-Match` deletes together.
- **`delivery` `ttl` update (`dest_pk`).** Setting `ttl` is off the critical path. The default path runs one `replace_item` after step 1. Under high fan-in, a node may buffer confirmed `delivery` IDs per `dest_pk` and flush up to `50` `upsert` writes every `1` second. If the node crashes before flushing, the orphan sweep sets `ttl` later.

### 3.4 Immediate relay during `ack_orchestration_item`

After the `source_pk` turn batch commits with session token `st_source`, the committing node runs immediate delivery. It uses a bounded `immediate_relay_budget` (proposed: `2,000` ms) before `ack_orchestration_item` returns `Ok(())`.

1. If the turn staged no `outbox` documents, return `Ok(())`.
2. Group the turn's staged `outbox` documents by `dest_instance_id`, sorted by `seq ASC` inside each group.
3. If `turn_first_seq == 1`, set `prior_blocked = empty` with zero queries.
4. If `turn_first_seq > 1`, run one single-partition query in `source_pk` with `session_token = st_source`:
   `SELECT DISTINCT VALUE c.dest_instance_id FROM c WHERE c.type = 'outbox' AND c.source_instance_id = @s AND c.seq < @turn_first_seq`
5. If step 4 fails or exceeds `immediate_relay_budget`, skip immediate delivery. Notify the `source_pk` lease owner (step 9) and return `Ok(())`. Otherwise set `prior_blocked` to the returned IDs.
6. Run each destination group `D` concurrently within `immediate_relay_budget`.
7. If `D` is in `prior_blocked`, send nothing for `D` in this call and leave `D` for the background relay.
8. Otherwise iterate `m` in `D` by `seq ASC`, running section 3.2 and section 3.3. If any step before `outbox` deletion fails or the `2,000` ms budget expires, stop `D` immediately.
9. If any `outbox` item remains unconfirmed, queue `(S, D)` locally if this node leases `source_pk`. Otherwise send a peer hint carrying `st_source` to `source_pk`'s lease owner.
10. Return `Ok(())`. Once the `source_pk` batch commits, outbox delivery failures never fail `ack_orchestration_item`.

### 3.5 Background relay and concurrent relays

Each feed-range lease owner runs a background outbox relay for its leased `Work` ranges.

**Discovery.** Three sources feed the owner's map `(source_instance_id, dest_instance_id) -> BTreeMap<seq, OutboxRef>`:

1. **Local handoff and peer hints** from step 9 of section 3.4.
2. **Change feed** (`LatestVersion` mode): every observed `type == "outbox"` item enters its pair's `BTreeMap`.
3. **Range scan** ([work discovery](14-work-discovery.md)): on lease acquisition and every `30` seconds, the owner queries `SELECT * FROM c WHERE c.type = 'outbox' ORDER BY c.source_instance_id ASC, c.seq ASC` on the `FeedRange`.

**Worker loop.** Up to `max_concurrent_pairs` (proposed: `16`) distinct `(S, D)` pairs run concurrently, with at most **one** active task per `(S, D)` pair.

1. Pick an idle pair `(S, D)` with `next_attempt_at_ms <= now_ms` and no active `dest_pk` throttle delay.
2. Query `source_pk = partition_key(S)` for unconfirmed items:
   `SELECT * FROM c WHERE c.type = 'outbox' AND c.source_instance_id = @s AND c.dest_instance_id = @d ORDER BY c.seq ASC`
3. If empty, remove `(S, D)` from memory and finish.
4. Process each `m` in `seq ASC` order through sections 3.2 and 3.3. Advance to the next `m` only after `m`'s `outbox` delete succeeds.
5. On `429` from `m.dest_pk`, set `dest_pk`'s throttle deadline to `now_ms + retry_after_ms` and yield the slot.
6. On `408`, `503` or network failure, keep `m` Pending and back off `(S, D)` by `min(200 * 2^(failures - 1), 30_000)` ms with jitter. Never drop `m`.
7. On permanent `400`, `413`, or `403` (partition full), log an error naming `S`, `D`, `seq`, `delivery_id` and status. Set `next_attempt_at_ms = now_ms + 300_000` ms without deleting `m` or advancing `(S, D)`.

**Two relays working on one message at once.** The immediate relay can overlap the lease owner's background relay, or two lease owners can overlap briefly during lease handoff. Both stay safe without locking `outbox`:

- Both start from the lowest unconfirmed `seq` in `source_pk` for `(S, D)`.
- Both execute `create delivery|<m.delivery_id>` inside the `m.dest_pk` batch. One commits (`201`) and inserts one `orch_msg`. The other gets `409` and rolls back.
- The second relay point-reads `delivery`, confirms the match, deletes `m` (`204` or `404`), and sets `ttl`. Neither relay touches a higher `seq` until `m` is committed in `dest_pk` and deleted from `source_pk`.

### 3.6 Ordering, destination fetch order and head-of-line bounds

**Per-pair causal order.** Messages from `S` to `D` are delivered one at a time in `seq` order, waiting until every earlier message for `(S, D)` is confirmed. A cancellation (`seq = 2`) never overtakes its start (`seq = 1`), even if the start's first attempt failed and `dest_pk` recovered before Turn 2:

1. Turn 1 updated `instance|S` (`next_emit_seq = 2`) and created `outbox` `seq = 1` atomically at `LSN_1` in `source_pk`.
2. Turn 2 locked `instance|S` and wrote `outbox` `seq = 2` at `LSN_2 > LSN_1`, returning session token `st_2`.
3. Querying `source_pk` with `st_2` reads `LSN >= LSN_2 > LSN_1`. Single-partition logs apply in prefix order, so `seq = 1` is visible unless already confirmed and deleted.

**Order inside one fetch at the destination (`source_seq`).** Two relay nodes can have skewed clocks. Because `enqueue_id` starts with the relay node's clock, `enqueue_id(seq = 2)` can sort before `enqueue_id(seq = 1)`. `fetch_orchestration_item` restores causal order in memory:

1. Read due `orch_msg` items for `dest_instance_id` ordered by `enqueue_id ASC`.
2. For each non-null `source_instance_id` appearing at two or more positions `[i_1, ..., i_k]`, sort those `k` items by `source_seq ASC` and write them back into `[i_1, ..., i_k]`.
3. Client items (`source_instance_id == null`) and relative positions across distinct emitters keep their `enqueue_id` order.

**Head-of-line blocking and its bound.** Blocking is isolated to a single `(source_instance_id, dest_instance_id)` pair:

- **Across pairs.** A throttled `dest_pk` or quarantined `(S, D)` pair blocks zero messages to other destinations, even from the same `S`.
- **Within one pair.** Later messages from `S` to `D` wait behind the unconfirmed head. A caller-chosen child start plus cancel has depth at most `2`, and a child reply has depth `1`. After recovery, `B` queued messages drain in `B` sequential cycles.

### 3.7 Source deletion, late delivery after ID reuse, ID collisions and orphan sweep

**Source tree deleted with pending `outbox` documents.** When deletion removes `S` ([management and deletion](16-management-and-deletion.md)):

1. Phase 1 sets `state = "deleted"` on `instance|<key(S)>`, fencing further turns.
2. Phase 2 queries `c.type = 'outbox' AND ARRAY_CONTAINS(@ids, c.source_instance_id) ORDER BY c.seq ASC` in `source_pk`.
3. When `m.dest_instance_id` is **outside** the delete set (such as detached `audit-9`), Phase 2 delivers and confirms `m` before Phase 3 removes `S`'s tombstone. If `dest_pk` is down, deletion returns a retryable error, and both `m` and `S`'s tombstone survive for background retry.
4. When `m.dest_instance_id` is **inside** the delete set, both `S` and `D` are already tombstoned. Phase 2 upserts `delivery|<m.delivery_id>` with `ttl = 3,600` in `m.dest_pk` to fence stalled relays, then deletes `m` with `If-Match`.

**Late delivery to an instance ID that was deleted and created again.** Suppose `D` completed, finished Phase 3 deletion, and was created again before a delayed cross-partition message arrived:

| Arriving `WorkItem` | Behavior at recreated `D` |
|---|---|
| Detached `StartOrchestration` | Starts `D` if `D` has no history yet; ignored by `WorkItemReader` if `D` already has history. |
| Child `StartOrchestration` | Ignored if `D` already has history; runtime emits `SubOrchFailed` (`"already exists"`) to `parent_instance`. |
| `SubOrchCompleted` or `SubOrchFailed` | Cascading delete drains linked children before recreation. If a stalled relay delivers one past 1 hour, replay drops mismatched `parent_execution_id` or fails with `Nondeterminism` unless `parent_id` awaits a child. |
| `CancelInstance`, `ExternalRaised`, `QueueMessage` | Duroxide's `WorkItem` carries no target incarnation or execution ID on these variants, so a running recreated `D` processes them as current inputs. |

**ID collisions between two parents choosing the same child ID.** Suppose `order-42` and `order-71` both schedule child ID `shipment-8`. Their `delivery_id` values differ, so both `StartOrchestration` messages enter `shipment-8`'s queue without provider reservation, matching SQLite and PostgreSQL. The Duroxide runtime decides by fetch timing:

1. **Second start fetched while `shipment-8` has non-empty running history.** `WorkItemReader` ignores the duplicate start. `terminal_collision_notifications` emits `SubOrchFailed` (`"already exists"`) to the second parent via `shipment-8`'s outbox.
2. **Second start fetched after `shipment-8` is `Completed` or `Failed`.** The terminal fast-ack path appends no events, consumes the message, and emits `SubOrchFailed` (`"... already exists and is terminal"`) via `shipment-8`'s outbox.
3. **Both starts fetched together in the initial batch while `item.history` is empty.** `WorkItemReader` keeps the first start and skips the second. Because `item.history` is empty, the dispatcher skips `terminal_collision_notifications` and acks all locked messages. The second parent receives no `SubOrchFailed` and waits indefinitely. That behavior lives in the Duroxide runtime across all providers.

**Orphan `delivery` sweep.** Hourly, each lease owner queries `c.type = 'delivery' AND NOT IS_DEFINED(c.ttl) AND c.received_at_ms <= @now_minus_24h` on its range. It parses `seq` from `delivery_id` and point-reads `"outbox|" + key(source_instance_id) + "|" + format("{:012}", seq)` in `partition_key(source_instance_id)`. Only if `outbox` is `404` or holds a different `delivery_id` does the owner replace `delivery` with `ttl = 3,600`.

## 4. State machines

### 4.1 Outbox message

The state of one cross-partition message spans its `outbox` document in `source_pk`, in-flight relay requests, and `delivery` in `dest_pk`.

| State | Stored representation | Meaning |
|---|---|---|
| `Pending` | `outbox` exists in `source_pk`; `delivery` absent in `dest_pk`; no batch in flight | Committed by the source turn and waiting for delivery or retry. |
| `Delivering` | `outbox` exists in `source_pk`; destination batch in flight | A relay is executing the 2-item batch in `dest_pk`. |
| `Delivered` | `outbox` exists in `source_pk`; matching `delivery` exists in `dest_pk` (no `ttl`) | Arrived and enqueued once in `dest_pk`, but not yet confirmed in `source_pk`. |
| `Confirmed` | `outbox` absent in `source_pk`; `delivery` has `ttl` (or was later purged) | Terminal. No future scan can rediscover `outbox`. |

<img src="diagrams/sm-15-outbox-message.svg" alt="State diagram of an outbox message. States: Pending, Delivering, Delivered and Confirmed. A turn creates the document as Pending. A relay moves it to Delivering, then to Delivered when the destination batch commits, or back to Pending on failure. Confirmation or co-deletion moves it to Confirmed." width="560">

| # | From | To | Trigger | Condition of the write | Effect |
|---|---|---|---|---|---|
| 1 | None | Pending | Source turn commits `ack_orchestration_item`. | Turn batch with `If-Match` on `instance` header | `outbox` (and optional `child_link`) created in `source_pk`. |
| 2 | Pending | Delivering | Immediate or background relay selects head `seq` for `(S, D)`. | No storage write yet (all prior `seq` for `(S, D)` absent) | Destination batch sent to `dest_pk`. |
| 3 | Delivering | Pending | Batch throttled (`429`), rolled back (`424`/`409` on `orch_msg`), or lost reply with `delivery` `404`. | Point read of `delivery` confirms absence when ambiguous | Backoff scheduled; nothing written in `dest_pk`. |
| 4 | Delivering | Delivered | Destination batch commits (`200`/`201`), or lost reply confirmed by point read of `delivery`. | Create-only on `delivery` and `orch_msg` in `dest_pk` batch | Single `orch_msg` and `delivery` (no `ttl`) exist in `dest_pk`. |
| 5 | Delivered | Delivered | Concurrent or retrying relay hits `409` on `delivery` and point-reads it. | Create-only fails with `409`; batch rolls back | No second `orch_msg` inserted; relay proceeds to confirm. |
| 6 | Delivered | Confirmed | Relay deletes `outbox` in `source_pk`, then sets `ttl` on `delivery`. | `If-Match` on `outbox._etag` (`204`, `404` or `412` accepted) | `outbox` removed; next `seq` for `(S, D)` unblocked; `delivery` starts grace period. |
| 7 | Pending | Confirmed | `delete_instances_atomic` Phase 2 co-deletes tombstoned `S` and `D` together. | Upsert `delivery` with `ttl` in `dest_pk`, then `If-Match` delete of `outbox` | `outbox` removed without creating `orch_msg`; late relays fenced. |

### 4.2 Delivery record

The `delivery` document in `dest_pk` tracks deduplication state for one `delivery_id`.

| State | Stored representation | Meaning |
|---|---|---|
| `Absent` | No `delivery\|<delivery_id>` document in `dest_pk` | Message has never been delivered (or expired after confirmation plus grace period). |
| `Recorded` | `delivery\|<delivery_id>` exists with no `ttl` field | Message arrived; document never expires while sender confirmation is incomplete. |
| `Expiring` | `delivery\|<delivery_id>` exists with `ttl = 3,600` | Sender deleted `outbox`; document blocks stale concurrent relays during the grace period. |
| `Gone` | Document removed by Cosmos DB background TTL purge | Terminal after `ttl` elapses with `outbox` already deleted. |

<img src="diagrams/sm-15-delivery-record.svg" alt="State diagram of a delivery record. States: Absent, Recorded, Expiring and Gone. The record starts as Absent. Delivery creates it as Recorded with no expiry. Confirmation or co-deletion sets its time to live and moves it to Expiring. After the grace period Cosmos DB removes it as Gone." width="560">

| # | From | To | Trigger | Condition of the write | Effect |
|---|---|---|---|---|---|
| 1 | Absent | Recorded | Relay executes destination delivery batch. | Create-only on `delivery` and `orch_msg` in `dest_pk` batch | `delivery` stored without `ttl`; `orch_msg` enqueued. |
| 2 | Recorded | Recorded | Retry or second relay submits duplicate delivery batch. | Create-only on `delivery` fails with `409` | Batch rolls back; point read confirms matching `delivery`. |
| 3 | Recorded | Expiring | Relay confirms after deleting `outbox` (or 24-hour orphan sweep). | Unconditional replace/upsert of `delivery` setting `ttl = 3,600` | Grace-period countdown starts in `dest_pk`. |
| 4 | Expiring | Expiring | Stalled concurrent relay retries delivery (`409`) or repeats `ttl` write. | Create-only fails with `409`, or replace refreshes `ttl = 3,600` | Duplicate `orch_msg` rejected; record stays in `Expiring`. |
| 5 | Absent | Expiring | Co-deletion in `delete_instances_atomic` Phase 2 for tombstoned `S` and `D`. | Unconditional upsert of `delivery` with `ttl = 3,600` before `outbox` delete | Fences any stalled relay without inserting `orch_msg`. |
| 6 | Expiring | Gone | Cosmos DB TTL background purge after `3,600` seconds. | Automatic engine expiry (`_ts + ttl` passed) | Document removed after no live relay can hold `outbox`. |

## 5. Traces

All four traces use the running example on December 19, 2026, Pacific time. `order-42` has `incarnation = "0b6f3c2e-5a1d-4a7e-9c51-2f4f0c9a7d11"` (shortened below to `0b6f...7d11`) and `pk = "tree:order-42"`. Node A leases `tree:order-42`, and Node B leases `tree:audit-9` and `tree:shipment-8`.

### 5.1 Normal detached start (`order-42` starts `audit-9`)

`order-42` runs its first emitting turn on Node A (`next_emit_seq = 1`) and schedules detached orchestration `audit-9` (`pk = "tree:audit-9"`).

| Time | Actor and step | Storage request | Documents after the step |
|---|---|---|---|
| 10:00:05.100 | Node A commits Turn 1 of `order-42` (`turn_first_seq = 1`). | Batch in `tree:order-42` (`If-Match` on `instance\|order-42`): update header (`next_emit_seq = 2`), create `history`, create `outbox\|order-42\|000000000001` (`delivery_id = "0b6f...7d11.1"`, `dest_pk = "tree:audit-9"`). No `child_link`. | `outbox\|order-42\|000000000001` is `Pending` (ETag `e_ob1`). |
| 10:00:05.112 | Node A runs immediate relay (`turn_first_seq == 1`, so 0 order queries). | Batch in `tree:audit-9`: create `delivery\|0b6f...7d11.1` (no `ttl`) and create `orch_msg\|audit-9\|01KD...A01-000` (`source_instance_id = "order-42"`, `source_seq = 1`). Returns `201`. | `delivery\|0b6f...7d11.1` is `Recorded`; `orch_msg` queued in `tree:audit-9`; `outbox` is `Delivered`. |
| 10:00:05.113 | Node A notifies discovery for `tree:audit-9`. | Peer hint to Node B carrying `tree:audit-9` session token and `orch_msg` reference. | Node B inserts `audit-9` into its ready queue. |
| 10:00:05.120 | Node A deletes `outbox` first. | `DELETE outbox\|order-42\|000000000001` in `tree:order-42` with `If-Match: e_ob1`. Returns `204`. | `outbox` deleted (`Confirmed`). |
| 10:00:05.128 | Node A sets `ttl` on `delivery` and returns `Ok(())` from `ack_orchestration_item`. | `REPLACE delivery\|0b6f...7d11.1` in `tree:audit-9` with `ttl = 3600`. Returns `200`. | `delivery\|0b6f...7d11.1` is `Expiring` (purged after 11:00:05). |

### 5.2 Committing node stops after source commit

Node A crashes right after committing Turn 1 of `order-42`, before sending the batch to `tree:audit-9`. Node C takes over the expired feed-range lease of `tree:order-42`.

| Time | Actor and step | Storage request | Documents after the step |
|---|---|---|---|
| 10:00:05.100 | Node A commits Turn 1 of `order-42`, then stops at 10:00:05.102. | Batch in `tree:order-42` commits `instance\|order-42` (`next_emit_seq = 2`) and `outbox\|order-42\|000000000001`. | `order-42` lock released; `outbox` is `Pending`; `tree:audit-9` is empty. |
| 10:00:35.200 | Node A's `range_lease` expires; Node C acquires the lease in its balance pass. | `REPLACE range_lease` in `Leases` with `If-Match`. | Node C owns `tree:order-42`'s feed range. |
| 10:00:35.220 | Node C runs the initial outbox range scan on the leased range. | Query `type = 'outbox' ORDER BY source_instance_id ASC, seq ASC` on the range; finds `outbox\|order-42\|000000000001` (ETag `e_ob1`). | Pair `("order-42", "audit-9")` queued in Node C's background relay. |
| 10:00:35.235 | Node C's background relay delivers `seq = 1` to `tree:audit-9` and hints Node B. | Batch in `tree:audit-9` creates `delivery\|0b6f...7d11.1` and `orch_msg\|audit-9\|01KD...C01-000`. Returns `201`. | `delivery` is `Recorded`; `audit-9` becomes fetchable on Node B (30.1 s after commit). |
| 10:00:35.250 | Node C confirms delivery. | `DELETE outbox\|order-42\|000000000001` (`If-Match: e_ob1`, `204`), then `REPLACE delivery\|0b6f...7d11.1` (`ttl = 3600`, `200`). | `outbox` is `Confirmed`; `delivery` is `Expiring`. |

### 5.3 Lost reply on destination delivery followed by retry

Node A sends the delivery batch for `audit-9`. Cosmos DB commits it, and a network glitch drops the response.

| Time | Actor and step | Storage request | Documents after the step |
|---|---|---|---|
| 10:00:05.100 | Node A commits Turn 1 of `order-42`. | Batch in `tree:order-42` creates `outbox\|order-42\|000000000001` (ETag `e_ob1`). | `outbox` is `Pending`. |
| 10:00:05.115 | Node A sends delivery batch with `enqueue_id = E_first`; reply times out at 10:00:07.115. | Batch in `tree:audit-9` commits `delivery\|0b6f...7d11.1` and `orch_msg\|audit-9\|E_first` on the server; client sees transport timeout. | Server holds `Recorded` `delivery` and `orch_msg\|audit-9\|E_first`; Node A budget (2 s) expired, so `ack_orchestration_item` returns `Ok(())`. |
| 10:00:07.130 | Node A's background relay retries `seq = 1` with fresh `enqueue_id = E_second`. | Batch in `tree:audit-9`: create `delivery\|0b6f...7d11.1` and `orch_msg\|audit-9\|E_second`. Fails with `409 Conflict`. | Batch rolls back; `orch_msg\|audit-9\|E_second` is **not** created. |
| 10:00:07.138 | Node A inspects storage per the conflict rule (section 3.2 step 8). | Point read `delivery\|0b6f...7d11.1` in `tree:audit-9`. Returns `200`; `delivery_id`, `source_instance_id` and `dest_instance_id` all match. | Confirmed as `Delivered` with exactly one `orch_msg` (`E_first`) in `tree:audit-9`. |
| 10:00:07.152 | Node A deletes `outbox` and sets `ttl` on `delivery`. | `DELETE outbox\|order-42\|000000000001` (`If-Match: e_ob1`, `204`); `REPLACE delivery\|0b6f...7d11.1` (`ttl = 3600`, `200`). | `outbox` is `Confirmed`; `delivery` is `Expiring`. |

### 5.4 Start followed by cancellation while first start delivery fails

`order-42` schedules caller-chosen child `shipment-8` (`pk = "tree:shipment-8"`) in Turn 1 (`seq = 1`), and cancels `shipment-8` in Turn 2 (`seq = 2`) after an external cancellation arrives at `order-42`.

| Time | Actor and step | Storage request | Documents after the step |
|---|---|---|---|
| 10:00:05.100 | Node A commits Turn 1 of `order-42` (`StartOrchestration` for `shipment-8`, `turn_first_seq = 1`). | Batch in `tree:order-42` (`LSN 50`): update `instance\|order-42` (`next_emit_seq = 2`), create `outbox\|order-42\|000000000001` (`StartOrchestration`, ETag `e_s1`), upsert `child_link\|order-42\|shipment-8`. | `outbox` `seq = 1` is `Pending`; `child_link` stored in `tree:order-42`. |
| 10:00:05.115 | Node A's immediate relay attempts `seq = 1`; `tree:shipment-8` returns `503` past the 2 s budget. | Batch in `tree:shipment-8` fails (`503`). At 10:00:07.115 `ack_orchestration_item` returns `Ok(())` and queues `("order-42", "shipment-8")` on Node A's background relay (backoff to 10:00:07.315). | `outbox` `seq = 1` remains `Pending`; `tree:shipment-8` is still empty. |
| 10:00:07.200 | External `CancelInstance` wakes `order-42`; Node A commits Turn 2 (`CancelInstance` for `shipment-8`, `turn_first_seq = 2`). | Batch in `tree:order-42` (`LSN 53`, session token `st_53`): update `instance\|order-42` (`next_emit_seq = 3`), create `outbox\|order-42\|000000000002` (`CancelInstance`, ETag `e_s2`). | Both `outbox` `seq = 1` and `outbox` `seq = 2` are `Pending` in `tree:order-42`. |
| 10:00:07.208 | `tree:shipment-8` is now healthy, so `seq = 2` would succeed if sent, **but** Turn 2's immediate relay runs the prior-outbox check (`turn_first_seq = 2 > 1`). | Query in `tree:order-42` with `st_53` (`seq < 2`): returns `"shipment-8"` because `outbox` `seq = 1` (`LSN 50 < 53`) still exists. Turn 2 skips sending `seq = 2` and returns `Ok(())`. | `CancelInstance` (`seq = 2`) does **not** overtake `StartOrchestration` (`seq = 1`). |
| 10:00:07.315 | Node A's background relay wakes for `("order-42", "shipment-8")` and queries `ORDER BY seq ASC`. | Delivers `seq = 1` (`StartOrchestration`, `source_seq = 1`) to `tree:shipment-8` (`201`), deletes `outbox` `seq = 1` (`204`), sets `ttl = 3600` on `delivery\|0b6f...7d11.1`. | `seq = 1` is `Confirmed`; `StartOrchestration` is in `tree:shipment-8`. |
| 10:00:07.340 | Only after `outbox` `seq = 1` is deleted does the same worker task advance to `seq = 2`. | Delivers `seq = 2` (`CancelInstance`, `source_seq = 2`) to `tree:shipment-8` (`201`), deletes `outbox` `seq = 2` (`204`), sets `ttl = 3600` on `delivery\|0b6f...7d11.2`, hints Node B. | Both `seq = 1` and `seq = 2` are `Confirmed`; Node B fetches `shipment-8` with `StartOrchestration` (`source_seq = 1`) ordered before `CancelInstance` (`source_seq = 2`). |

## 6. Invariants

1. An `outbox` document exists in `source_pk` only while its turn committed and its delivery is unconfirmed.
2. Each `outbox` document from one `incarnation` of `S` holds a unique positive `seq < header.next_emit_seq`.
3. At most one `orch_msg` in `dest_pk` ever carries `(source_instance_id = S, source_seq = seq)` for one `incarnation` of `S`.
4. While `outbox` `m` exists in `m.source_pk`, any matching `delivery|<m.delivery_id>` in `m.dest_pk` has no `ttl` field.
5. A `delivery` document carries `ttl` only after the `outbox` document with that `delivery_id` is absent from `source_pk`.
6. No `delivery` or `orch_msg` for `(S, D, seq_b)` exists in `dest_pk` while `outbox` `(S, D, seq_a)` (`seq_a < seq_b`) exists in `source_pk`.
7. Inside any `OrchestrationItem.messages` batch, items sharing a non-null `source_instance_id` from one incarnation appear in ascending `source_seq` order.
8. Every committed cross-partition child start (`parent_instance == Some(P)`) has a `child_link` in `partition_key(P)` until Phase 2 deletes `P`.
9. Phase 3 of deletion never removes `instance|<key(S)>` while any `outbox` document with `source_instance_id == S` remains in `source_pk`.

## 7. Failure cases

| Failure | Result | Recovery |
|---|---|---|
| Node crashes before source turn batch commits. | No history, `outbox` or `child_link` is written. | Instance lock expires; another dispatcher replays the turn. |
| Node crashes after source turn batch commits, before delivery. | Turn is durable; `outbox` remains `Pending` in `source_pk`. | `source_pk` lease owner finds `outbox` via feed or scan and delivers it. |
| Node crashes or loses reply after destination batch commits. | `orch_msg` and `delivery` (no `ttl`) exist; `outbox` stays in `source_pk`. | Retry hits `409`, point-reads `delivery`, deletes `outbox`, and sets `ttl`. |
| Node crashes after deleting `outbox`, before setting `ttl`. | Message is delivered and confirmed; `delivery` lacks `ttl`. | Correctness holds; hourly orphan sweep checks `source_pk` after 24 h and sets `ttl`. |
| `orch_msg` hits rare `enqueue_id` `409` while `delivery` is `424`. | Whole destination batch rolled back; nothing written in `dest_pk`. | Relay sees `424` or reads `delivery` (`404`), keeps `Pending`, and retries with new `enqueue_id`. |
| Two relays send the same `outbox` message concurrently. | One batch commits (`201`); the other gets `409` and rolls back. | Second relay point-reads `delivery`, confirms match, and treats `outbox` `404` as confirmed. |
| Destination returns `429` or `503` for hours. | Immediate relay returns `Ok(())` after 2 s; `outbox` stays `Pending`. | Background relay backs off per `dest_pk` and `(S, D)` without dropping `outbox`. |
| Stored `outbox` triggers permanent `400` or `413` on delivery. | Destination rejects every identical batch. | Staging rejects `> 2 MB`; on corruption, relay logs error and rechecks `(S, D)` every 5 min. |
| Source root emits detached start and is deleted before delivery. | Phase 1 tombstones source; Phase 2 sees external `dest_instance_id`. | Phase 2 delivers and confirms `outbox` before Phase 3 deletes tombstone. |
| Stalled relay wakes after `source` was recreated at `seq = 1`. | Stalled `DELETE outbox` with old `If-Match` ETag fails with `412`. | New `outbox` is untouched; stalled relay treats old `outbox` as deleted. |
| Destination is a tombstone (`state == "deleted"`) on arrival. | Delivery batch still writes `delivery` and `orch_msg`. | Fetch skips tombstone; Phase 2 or sweep deletes `orch_msg` and retains `delivery`. |

## 8. Contract coverage

**Delivery guarantee.** This design provides at-least-once delivery from the outbox to an idempotent receiver, so each message to a live destination is enqueued once. Handler execution after `fetch_orchestration_item` remains at-least-once under peek-lock. Simultaneity with the source commit is **not** guaranteed. Because `source_pk` and `dest_pk` commit in separate transactions, readers can observe committed source history before `orch_msg` exists in `dest_pk`.

| Validation module or scenario | How this specification meets it |
|---|---|
| `instance_creation::test_sub_orchestration_instance_creation` | `"parent-instance::child-instance"` uses `dest_pk != source_pk`. Immediate relay delivers `orch_msg` and queues the local reference before `ack_orchestration_item` returns. |
| `instance_creation::test_no_instance_creation_on_enqueue` | Destination delivery creates only `delivery` and `orch_msg`, never an `instance` header. |
| `atomicity::test_atomicity_failure_rollback` | Invalid turns fail before or during the `source_pk` batch, writing no `outbox` or `child_link`. |
| `race_replay::test_continue_as_new_duplicate_start` | Colliding cross-partition starts each enqueue once; collision `SubOrchFailed` replies return via the child's outbox. |
| `deletion::test_list_children`, `test_delete_get_instance_tree`, `test_cascade_delete_hierarchy` | Parent turn upserts `child_link` (and child first ack backfills direct enqueues) for cross-partition tree traversal and cascade delete. |
| `deletion::test_delete_instances_atomic_orphan_detection` | `child_link` plus child header point read rejects deleting a parent without its active cross-partition child. |
| `deletion::test_delete_cleans_queues_and_locks` | Recreated instances get a fresh `incarnation` UUID, avoiding `delivery_id` collisions with retained `delivery` records. |
| `suborch_id_collision::explicit_child_id_reused_by_another_parent_fails_fast` | Second parent's start crosses the outbox to the terminal child, which replies with `SubOrchFailed` via its outbox. |

### Deviations from the contract

| # | Contract requirement | Behavior in this design | When the deviation is observable |
|---|---|---|---|
| 1 | `Provider::ack_orchestration_item` makes history, metadata, lock release and all `orchestrator_items` durable and fetchable atomically when the call succeeds. | `source_pk` commits history, metadata, `child_link` and `outbox` atomically. `dest_pk` receives `orch_msg` immediately afterwards before ack returns, or via the background relay on failure. | (a) The committing node stops between the `source_pk` commit and the `dest_pk` batch. (b) `dest_pk` exceeds the 2 s budget or waits behind an earlier `seq`, so ack returns `Ok(())` first. (c) Another node leases `dest_pk` and sees `orch_msg` after the peer hint or next feed poll. |

## 9. Cost

Every figure below is an unmeasured design estimate. A co-located message adds one document inside the existing turn batch and zero extra requests. One cross-partition message adds the requests below.

| Operation | Partition | Point reads | Queries | Point writes | Batches | Estimated RU |
|---|---|---|---|---|---|---|
| Stage `outbox` (plus `child_link` for a child start) | `source_pk` | 0 | 0 | 0 | 0 (in turn batch) | ~5 to 10 RU in turn batch |
| Prior-outbox order check (`turn_first_seq == 1`) | `source_pk` | 0 | 0 | 0 | 0 | 0 RU |
| Prior-outbox order check (`turn_first_seq > 1`, per turn) | `source_pk` | 0 | 1 | 0 | 0 | ~3 RU estimate |
| Destination delivery (`delivery` + `orch_msg`) | `dest_pk` | 0 | 0 | 0 | 1 (2 creates) | ~12 to 15 RU estimate |
| Confirm step 1: delete `outbox` (`If-Match`) | `source_pk` | 0 | 0 | 1 (delete) | 0 | ~5 to 6 RU estimate |
| Confirm step 2: set `ttl` on `delivery` (eager) | `dest_pk` | 0 | 0 | 1 (replace) | 0 | ~10 RU (~2 RU if batched) |
| **Normal warm total (`turn_first_seq == 1`, eager `ttl`)** | **Both** | **0** | **0** | **2** | **1** | **~32 to 41 RU (3 extra requests)** |
| Extra cost on retry after lost reply or `409` | `dest_pk` | 1 (`delivery`) | 0 | 0 | 1 (rolled back) | ~6 to 12 RU estimate |
| Caller-chosen child round-trip (start + completion) | Both ways | 0 | 0 or 1 | 4 | 2 | ~65 to 85 RU (6 extra writes) |

Background maintenance runs one range-scoped `outbox` query per feed range every `30` seconds (~3 to 5 RU estimate when empty). It also runs one range-scoped orphan `delivery` query per hour (~3 to 5 RU estimate when empty). Cosmos DB TTL purge removes expired `delivery` documents in the background at no foreground RU cost.

## 10. Open points

| # | Point | Proposal |
|---|---|---|
| 1 | How `azure_data_cosmos` 1.1.2 surfaces per-operation status codes on a failed `TransactionalBatch` (to confirm). | Always fall back to the section 3.2 step 8 point read of `delivery\|<delivery_id>` whenever per-operation status codes are unavailable or ambiguous. |
| 2 | Immediate relay time budget inside `ack_orchestration_item`. | Propose `2,000` ms total across destinations; tune against orchestration lock timeout (`5,000` ms default) once measured. |
| 3 | Grace period `delivery_grace_period_s` on confirmed `delivery` records. | Propose `3,600` seconds (1 hour), exceeding the SDK's ~270-second retry budget by more than 10x while keeping `dest_pk` storage bounded. |
| 4 | Eager versus batched `ttl` updates on `delivery` records. | Start with eager single-document `replace_item` for simplicity; add per-`dest_pk` 1-second batching only if high fan-in benchmarks show RU pressure. |
| 5 | Competing child starts in an empty-history initial fetch batch. | Documented in section 3.7 as Duroxide runtime behavior; propose a separate upstream Duroxide change so `WorkItemReader` or the orchestration dispatcher emits `SubOrchFailed` for ignored duplicate starts even when initial `item.history` is empty. |

## Source references

Duroxide source links are pinned to commit `5d9d53bb` (`0.3.0`). PostgreSQL provider links are pinned to commit `e54e7cdf` (`0.2.0`).

| Topic | Source |
|---|---|
| Turn ack contract and atomicity rules | [Provider::ack_orchestration_item](https://github.com/microsoft/duroxide/blob/5d9d53bb38c51bf2174a4ae8387016c55399703d/src/providers/mod.rs#L1287-L1511) · [WorkItem variants](https://github.com/microsoft/duroxide/blob/5d9d53bb38c51bf2174a4ae8387016c55399703d/src/providers/mod.rs#L434-L602) |
| Outgoing starts, completions, cancellations and detached starts | [Action emission in execution.rs](https://github.com/microsoft/duroxide/blob/5d9d53bb38c51bf2174a4ae8387016c55399703d/src/runtime/execution.rs#L84-L107) · [Sub-orchestration and detached items](https://github.com/microsoft/duroxide/blob/5d9d53bb38c51bf2174a4ae8387016c55399703d/src/runtime/execution.rs#L168-L338) · [Terminal child cancellation](https://github.com/microsoft/duroxide/blob/5d9d53bb38c51bf2174a4ae8387016c55399703d/src/runtime/execution.rs#L413-L453) |
| Generated and caller-chosen instance IDs | [Marker and prefix helpers](https://github.com/microsoft/duroxide/blob/5d9d53bb38c51bf2174a4ae8387016c55399703d/src/lib.rs#L885-L933) · [Detached ID assertions](https://github.com/microsoft/duroxide/blob/5d9d53bb38c51bf2174a4ae8387016c55399703d/src/lib.rs#L3320-L3384) · [Explicit sub-orchestration ID check](https://github.com/microsoft/duroxide/blob/5d9d53bb38c51bf2174a4ae8387016c55399703d/src/lib.rs#L4054-L4080) |
| Duplicate starts, ID collisions and empty-history batch | [WorkItemReader start selection](https://github.com/microsoft/duroxide/blob/5d9d53bb38c51bf2174a4ae8387016c55399703d/src/runtime/state_helpers.rs#L413-L453) · [Dispatcher collision checks](https://github.com/microsoft/duroxide/blob/5d9d53bb38c51bf2174a4ae8387016c55399703d/src/runtime/dispatchers/orchestration.rs#L635-L665) · [terminal_collision_notifications](https://github.com/microsoft/duroxide/blob/5d9d53bb38c51bf2174a4ae8387016c55399703d/src/runtime/dispatchers/orchestration.rs#L1532-L1607) · [Collision scenario test](https://github.com/microsoft/duroxide/blob/5d9d53bb38c51bf2174a4ae8387016c55399703d/tests/scenarios/suborch_id_collision.rs#L261-L320) |
| Replay correlation on completions and cancellations | [Completion nondeterminism and matching](https://github.com/microsoft/duroxide/blob/5d9d53bb38c51bf2174a4ae8387016c55399703d/src/runtime/replay_engine.rs#L244-L274) · [CancelInstance and execution filter](https://github.com/microsoft/duroxide/blob/5d9d53bb38c51bf2174a4ae8387016c55399703d/src/runtime/replay_engine.rs#L396-L463) |
| Validation tests for child creation, orphans and deletion | [Sub-orchestration creation test](https://github.com/microsoft/duroxide/blob/5d9d53bb38c51bf2174a4ae8387016c55399703d/src/provider_validation/instance_creation.rs#L260-L398) · [Orphan queue messages test](https://github.com/microsoft/duroxide/blob/5d9d53bb38c51bf2174a4ae8387016c55399703d/src/provider_validation/queue_semantics.rs#L601-L700) · [Tree and cascade deletion tests](https://github.com/microsoft/duroxide/blob/5d9d53bb38c51bf2174a4ae8387016c55399703d/src/provider_validation/deletion.rs#L681-L967) |
| SQLite and PostgreSQL reference enqueue paths | [SQLite orchestrator_items insert](https://github.com/microsoft/duroxide/blob/5d9d53bb38c51bf2174a4ae8387016c55399703d/src/providers/sqlite.rs#L1574-L1610) · [SQLite orphan and contextless fetch](https://github.com/microsoft/duroxide/blob/5d9d53bb38c51bf2174a4ae8387016c55399703d/src/providers/sqlite.rs#L1076-L1120) · [PostgreSQL ack function](https://github.com/microsoft/duroxide-pg/blob/e54e7cdf62a38a0740c62e336207702777783635/migrations/0027_continue_as_new_completed_at.sql#L55-L308) |
| Cosmos DB and Rust SDK behavior | [Transactional batch](https://learn.microsoft.com/en-us/azure/cosmos-db/transactional-batch) · [Transactional outbox pattern](https://learn.microsoft.com/en-us/azure/architecture/databases/guide/transactional-out-box-cosmos) · [Time to live](https://learn.microsoft.com/en-us/azure/cosmos-db/time-to-live) · [Consistency levels](https://learn.microsoft.com/en-us/azure/cosmos-db/consistency-levels) · [azure_data_cosmos TransactionalBatch](https://docs.rs/azure_data_cosmos/latest/azure_data_cosmos/models/struct.TransactionalBatch.html) |
