# Data model

**Detailed specification 10 · Duroxide provider for Azure Cosmos DB · Draft 2 (December 19, 2026)**

This specification defines every stored document: its container, partition key, ID and fields. It is the naming authority for the other specifications. It follows the [high-level design](01-high-level-design.md) and is not built or measured.

## 1. Containers

The provider uses one database with two containers.

| Container | Partition key path | Holds | Read through the change feed |
|---|---|---|---|
| `Work` | `/pk` | All orchestration state: instances, history, both queues, key-value state and the outbox. | Yes, by the lease owner of each feed range. |
| `Leases` | `/pk` | Coordination state: feed-range leases, node records and session locks. | No. |

Both containers enable time to live with no default expiry. A document then expires only if it carries a `ttl` field.

Every document has these common fields.

| Field | Type | Meaning |
|---|---|---|
| `id` | string | Unique inside one partition key. Section 3 gives the format for each type. |
| `pk` | string | The partition key value. |
| `type` | string | The document type. It selects the field set. |
| `v` | number | Schema version of the document. This specification defines version 1. |
| `ttl` | number | Optional. Seconds until Cosmos DB removes the document, counted from its last write. |
| `_etag` | string | Set by Cosmos DB on every write. The provider uses it for conditional writes. |
| `_ts` | number | Set by Cosmos DB: the time of the last write, in seconds. |

## 2. Partition keys

In `Work`, the partition key is a function of the instance ID. It needs no lookup.

```text
partition_key(instance_id):
    root = the text of instance_id before the first "::sub::"
           (the whole instance_id if it has no "::sub::")
    if byte_length(root) <= 1024:
        return "tree:" + root
    return "tree#" + hex(sha256(root))
```

Duroxide generates child IDs of the form `<parent>::sub::<n>`. A root and its descendants with generated IDs therefore share one key. A child with a caller-chosen ID is placed by its own ID.

| Instance ID | Partition key |
|---|---|
| `order-42` | `tree:order-42` |
| `order-42::sub::4` | `tree:order-42` |
| `order-42::sub::4::sub::2` | `tree:order-42` |
| `audit-9` | `tree:audit-9` |
| `shipment-8`, a child of `order-42` with a caller-chosen ID | `tree:shipment-8` |
| `shipment-8::sub::3`, a generated child of `shipment-8` | `tree:shipment-8` |

The term **tree** means the instances that share one partition key. Two instances are **co-located** if their partition keys are equal.

In `Leases`, the key depends on the document type.

| Document | Partition key | Reason |
|---|---|---|
| Feed-range lease | `ranges` | One query in one partition lists every lease. |
| Node record | `nodes` | One query in one partition lists every node. |
| Session lock | `session:` plus the session ID | Each session is written often and independently. |

A session ID longer than 1,024 bytes uses the hash form, as an instance ID does.

## 3. Document IDs

An ID is built from the type name and one or more key parts, joined by `|`. Cosmos DB limits an ID to 1,023 bytes and rejects some characters. The function `key` makes any text safe.

```text
key(text):
    if byte_length(text) <= 200 and every character is in [A-Za-z0-9._:-]:
        return text
    return "~" + base64url(sha256(text))        # 44 characters
```

The original text is always stored in a field of the document. The ID is never parsed back.

| Type | Container | `id` |
|---|---|---|
| `instance` | `Work` | `instance\|<key(instance_id)>` |
| `execution` | `Work` | `execution\|<key(instance_id)>\|<incarnation>\|<execution_id>` |
| `history` | `Work` | `history\|<key(instance_id)>\|<incarnation>\|<execution_id>\|<page, 8 digits>` |
| `orch_msg` | `Work` | `orch_msg\|<key(instance_id)>\|<enqueue_id>` |
| `work_item` | `Work` | `work_item\|<key(instance_id)>\|<incarnation>\|<execution_id>\|<activity_id>` |
| `work_body` | `Work` | `work_body\|<key(instance_id)>\|<incarnation>\|<execution_id>\|<activity_id>` |
| `kv` | `Work` | `kv\|<key(instance_id)>\|<incarnation>\|<key(kv_key)>` |
| `custom_status` | `Work` | `custom_status\|<key(instance_id)>\|<incarnation>` |
| `outbox` | `Work` | `outbox\|<key(instance_id)>\|<incarnation>\|<seq, 12 digits>` |
| `delivery` | `Work` | `delivery\|<key(source_instance_id)>\|<source incarnation>\|<key(dest_instance_id)>` |
| `child_link` | `Work` | `child_link\|<key(parent_instance_id)>\|<parent incarnation>\|<key(child_instance_id)>` |
| `range_lease` | `Leases` | `range\|<range_id>` |
| `node` | `Leases` | `node\|<node_id>` |
| `session_lock` | `Leases` | `session\|<key(session_id)>` |

**Incarnation.** Each time an instance ID is created, its header gets a new `incarnation`, a UUID. Every document that the instance owns holds that incarnation in its ID. An instance ID that is deleted and created again therefore never reuses a document ID. A delete, a prune or a late write that was built for an old incarnation cannot touch a document of a new one. A reader takes the incarnation from the header first.

The header and the messages are the exceptions. The header ID has no incarnation, because one header exists per instance ID. A message is addressed by instance ID, because a client that sends a message does not know the incarnation.

A `work_item` ID is deterministic on purpose. A turn can delete a `work_item` by its activity identity, with no query.

An `enqueue_id` is a 26-character, time-ordered unique ID. It holds the writer's clock in milliseconds and 80 random bits. One process never issues a smaller value after a larger one. Several messages of one batch get rising values.

## 4. Documents in the Work container

### 4.1 Instance header (`instance`)

One document per orchestration instance. It is the lock target of the instance and its summary. The first fetch for a new instance creates it. Every turn updates it.

| Field | Type | Meaning |
|---|---|---|
| `instance_id` | string | The instance ID as the caller gave it. |
| `incarnation` | string | A new UUID each time this instance ID is created. It is part of the ID of every document that the instance owns. |
| `state` | string | `active`, or `deleted` for a tombstone. |
| `delete_id`, `delete_force`, `deleted_at_ms` | string, boolean, number, or null | Set on a tombstone: the deletion that wrote it, its force flag and its time. |
| `orchestration_name` | string or null | Set by the first ack. Null while the header is only a lock record. |
| `orchestration_version` | string or null | Set by the first ack. |
| `pinned_duroxide_version` | string or null | Runtime version pinned by the current execution. Fetch filters on it. |
| `parent_instance_id` | string or null | Set for a sub-orchestration, by its first ack. |
| `parent_incarnation` | string or null | The parent's incarnation, from the start message. Null if a client enqueued the start. |
| `current_execution_id` | number | Starts at 1. Continue-as-new raises it. |
| `status` | string or null | Status of the current execution, as the runtime reports it. |
| `output` | string or null | Result or error of the current execution, once it ends. |
| `completed_at_ms` | number or null | Set when the current execution ends. Null again when continue-as-new starts the next execution. |
| `history_pages` | number | Count of `history` pages of the current execution. |
| `next_event_id` | number | The event ID that the next appended event must have. |
| `event_count` | number | Count of events in the history of the current execution. Event IDs can have gaps, so this is a separate count. |
| `kv_version` | number | Raised by every change of the instance's key-value state. |
| `custom_status_version` | number | Raised by every change of the custom status. |
| `next_emit_seq` | number | Sequence number for the next message that this instance emits. |
| `lock_token` | string or null | Set while a dispatcher holds the instance lock. |
| `locked_until_ms` | number or null | Expiry of the instance lock. |
| `locked_messages` | array | The `enqueue_id` values of the messages that the current lock holder fetched. Empty while not locked. |
| `message_attempts` | object | Fetch count of each message that was fetched and not yet consumed, by `enqueue_id`. |
| `last_op_id` | string or null | Operation ID of the last committed ack or abandon. A retry after a lost reply reads it. |
| `created_at_ms`, `updated_at_ms` | number | Writer clock, in milliseconds. |

An enqueue of a message never writes the header. Fetch, renew, ack, abandon and delete write it. An append call and a direct enqueue of a work item create it if it is absent, because they need the incarnation. They then replace it inside their batch. Each of them is a conditional write.

Each provider call that writes makes one operation ID, a UUID, and reuses it for its retries. The call stores it in the document that it writes: `last_op_id` on the header, and `op_id` on a document that it creates.

### 4.2 Execution record (`execution`)

One document per execution of an instance. A turn writes it when an execution starts and when it ends. It keeps the final values that the header loses at continue-as-new.

| Field | Type | Meaning |
|---|---|---|
| `instance_id`, `execution_id` | string, number | Identity. |
| `status`, `output` | string or null | Final status and result of this execution. |
| `orchestration_name`, `orchestration_version` | string or null | As in the header at that time. Null until an ack names the orchestration. |
| `pinned_duroxide_version` | string or null | Version pinned by this execution. |
| `history_pages`, `event_count` | number | Page and event counts of this execution. Updated when another execution becomes current, by an append call, and when the execution ends. |
| `started_at_ms`, `completed_at_ms` | number or null | Writer clock. |
| `pruning` | boolean | True while a prune removes this execution. A reader then reports that the execution does not exist. |

### 4.3 History page (`history`)

One page holds the events that one turn appended, in order. A page is written once and never changed.

| Field | Type | Meaning |
|---|---|---|
| `instance_id`, `execution_id`, `page` | string, number, number | Identity. Pages count from 0 inside an execution. |
| `first_event_id`, `last_event_id` | number | Event ID range of this page. |
| `event_count` | number | Count of events in this page. Management calls sum it from the index. |
| `events` | array | The events, each as Duroxide serializes it. |
| `op_id` | string or null | Operation ID of the append call that created the page. Null for a page that a turn's batch created. |
| `created_at_ms` | number | Writer clock. |

A turn whose events exceed 1 MiB writes several pages in the same batch.

### 4.4 Orchestrator message (`orch_msg`)

One item of an instance's orchestrator queue: a start, a completion, a timer, an external event or a cancellation.

| Field | Type | Meaning |
|---|---|---|
| `instance_id` | string | The instance that must process the message. |
| `enqueue_id` | string | Unique, time-ordered. Part of the ID. |
| `visible_at_ms` | number | The message is fetchable from this time. A timer or a delay sets it in the future. |
| `kind` | string | Name of the `WorkItem` variant, for diagnostics and filters. |
| `item` | object | The `WorkItem`, as Duroxide serializes it. |
| `op_id` | string or null | Operation ID of the call that created the message. |
| `dest_incarnation` | string or null | Set if the message is meant for one incarnation of its receiver. Null on a client message and on a start. |
| `source_instance_id`, `source_incarnation` | string or null | Set if a turn of another instance emitted the message. |
| `source_seq` | number or null | The emitter's sequence number, if an outbox delivery created the message. |
| `from_parent` | boolean | True on a message that a parent sends to its own child after the start. |

A message is inserted once and deleted by the turn that consumes it. Only an abandon with a delay updates it, to move `visible_at_ms`.

Attempt counts of messages live in the header, not here. A fetch therefore writes one document, however many messages it returns.

**Stale messages.** A message can outlive the incarnation that it was meant for. A fetch never returns such a message. It is stale in two cases. Its `dest_incarnation` is set and differs from the header's `incarnation`. Or `from_parent` is true and its source differs from the parent of the instance. After the first ack, the parent is the header's `parent_instance_id` and `parent_incarnation`, and a null ID means no parent. Before the first ack, the parent is the source of the start message that the fetch returns. A child that a client started has a parent ID and no parent incarnation. For it, only the parent ID is compared. The turn's ack deletes a stale message. The [orchestration turn specification](12-orchestration-turn.md) defines the test in full.

### 4.5 Work item (`work_item`) and its body (`work_body`)

One activity request in the worker queue. The lock of the activity lives on this document.

| Field | Type | Meaning |
|---|---|---|
| `instance_id`, `incarnation`, `execution_id`, `activity_id` | string, string, number, number | Identity of the scheduled activity. The completion copies `incarnation` into `dest_incarnation`. |
| `enqueue_id` | string | Order of scheduling. |
| `session_id` | string or null | Set for a session-bound activity. |
| `tag` | string or null | Routing tag of the activity. |
| `visible_at_ms` | number | The item is fetchable from this time. An abandon with a delay moves it. |
| `lock_token` | string or null | Set while a worker holds the item. |
| `locked_until_ms` | number or null | Expiry of the work-item lock. |
| `due_at_ms` | number | `locked_until_ms` while locked, else `visible_at_ms`. Indexed for the range scan. |
| `attempt_count` | number | Number of fetches of this item. |
| `op_id`, `last_op_id` | string or null | Operation ID of the call that created the item, and of the last abandon or release. |
| `item` | object or null | The `WorkItem`, if its serialized size is at most 4 KiB. |
| `has_body` | boolean | True if the `WorkItem` is stored in a `work_body` document. |

A lock write replaces the whole `work_item`. A large activity input would make every lock write expensive. A `WorkItem` above 4 KiB therefore goes to a `work_body` document with the same key parts. The batch that creates or deletes the item also creates or deletes the body. A `work_body` holds the same identity fields, the item's `enqueue_id` and the whole `WorkItem` in `item`.

### 4.6 Key-value entry (`kv`) and custom status (`custom_status`)

| Type | Fields | Written |
|---|---|---|
| `kv` | `instance_id`, `key`, `base_value`, `base_updated_at_ms` | The value at the start of the current execution. Null if the key had no value then. |
| `kv` | `delta_execution_id`, `delta_value`, `delta_updated_at_ms` | The last change by an execution. A null `delta_execution_id` means no change. A null `delta_value` means the key was cleared. |
| `custom_status` | `instance_id`, `value`, `version`, `updated_at_ms` | By the turn that changes the custom status. |

Both types live outside the header, because the header is rewritten on every turn. A custom status can reach 256 KiB.

Duroxide needs two views of the key-value state. Replay starts from the base view. Clients read the base view overlaid with the delta. One `kv` document per key holds both. A delta counts as merged into the base in two cases. Its `delta_execution_id` is below the header's `current_execution_id`, or the header's `status` shows that the execution ended. So the end of an execution rewrites no `kv` document. The [orchestration turn specification](12-orchestration-turn.md) defines the rules.

### 4.7 Outbox message (`outbox`) and stream record (`delivery`)

An `outbox` document is a message for an instance that is not co-located with its emitter. A **stream** is the sequence of messages from one incarnation of one emitter to one receiver. A `delivery` document is the receiver's record of one stream. It holds the highest sequence number that arrived.

| Type | Field | Meaning |
|---|---|---|
| `outbox` | `source_instance_id`, `source_incarnation`, `seq` | The emitter, its incarnation and its `next_emit_seq` value for this message. |
| `outbox` | `dest_instance_id`, `dest_pk` | The receiver and its partition key. |
| `outbox` | `kind` | `message`, or `link` for the registration of a child link. |
| `outbox` | `item` | The `WorkItem` to deliver. Null for the kind `link`. |
| `outbox` | `visible_at_ms`, `dest_incarnation`, `from_parent` | Values for the delivered message. |
| `delivery` | `source_instance_id`, `source_incarnation`, `dest_instance_id` | The stream. Part of the ID. |
| `delivery` | `last_seq` | The highest sequence number that was delivered on this stream. |
| `delivery` | `last_enqueue_id` | The `enqueue_id` of the last delivered message. The next one is larger. |
| `delivery` | `closed` | True after a deletion closed the stream. A closed stream accepts no message. |
| `delivery` | `updated_at_ms`, `ttl` | Writer clock, and a time to live of 30 days from the last write. |

An `outbox` document lives in the emitter's partition. A `delivery` document lives in the receiver's partition. Deletion of the receiver does not remove it. The [cross-partition messaging specification](15-cross-partition-messaging.md) defines both.

### 4.8 Child link (`child_link`)

One document in the parent's partition for each child that is not co-located. Tree listing and cascading deletion follow it. Co-located children need no link: a query in the partition finds them by `parent_instance_id`.

| Field | Type | Meaning |
|---|---|---|
| `parent_instance_id`, `parent_incarnation`, `child_instance_id` | string | The two ends. |
| `child_pk` | string | Partition key of the child. |
| `created_at_ms` | number | Writer clock. |

## 5. Documents in the Leases container

| Type | Field | Meaning |
|---|---|---|
| `range_lease` | `range_id`, `epk_min`, `epk_max` | The feed range: its ID and its bounds in the hashed key space. |
| `range_lease` | `owner_node_id`, `expires_at_ms` | The lease owner and the lease expiry. Null owner means not owned. |
| `range_lease` | `continuation` | The change-feed position that the owner saved last. |
| `range_lease` | `work_session_token` | The session token of the `Work` container at that position. The next owner's first scan reads at least that state. |
| `range_lease` | `parent_range_ids` | The ranges that this range replaced after a split. |
| `node` | `node_id`, `endpoint` | A node and the address of its peer channel. |
| `node` | `owner_ids`, `tags`, `accepts_sessions` | What the node can run. Other nodes use it to forward work. |
| `node` | `tag_mode` | How the node filters tags: `none`, `default_only`, `tags`, `default_and` or `any`. |
| `node` | `supported_version_range` | The runtime versions whose executions the node can replay. Null if it runs no orchestrations. |
| `node` | `heartbeat_at_ms`, `ttl` | Last heartbeat. The record expires if the node stops. |
| `session_lock` | `session_id`, `owner_id` | The session and the owner ID that holds it. |
| `session_lock` | `locked_until_ms`, `last_activity_at_ms` | Lock expiry, and the last fetch, renewal or ack of an item of the session. |

The [leases and locks specification](11-leases-and-locks.md) defines how these documents change.

## 6. Example: one order in storage

`order-42` has scheduled the activity `ReserveLamp`. A worker has locked it. The time is 10:00:05 on December 19, 2026, Pacific time.

```json
[
  { "id": "instance|order-42", "pk": "tree:order-42", "type": "instance", "v": 1,
    "instance_id": "order-42", "incarnation": "0b6f3c2e-5a1d-4a7e-9c51-2f4f0c9a7d11",
    "state": "active", "orchestration_name": "ProcessOrder", "orchestration_version": "1.0.0",
    "pinned_duroxide_version": "0.3.0", "parent_instance_id": null, "parent_incarnation": null,
    "current_execution_id": 1, "status": "Running", "output": null,
    "history_pages": 1, "next_event_id": 3, "kv_version": 0, "custom_status_version": 0,
    "next_emit_seq": 1, "lock_token": null, "locked_until_ms": null,
    "locked_messages": [], "message_attempts": {},
    "last_op_id": "3f6c1d0a-2b7e-4c1d-8a55-0e9d4f6b1c22",
    "created_at_ms": 1797703200450, "updated_at_ms": 1797703200980 },

  { "id": "history|order-42|0b6f3c2e-5a1d-4a7e-9c51-2f4f0c9a7d11|1|00000000", "pk": "tree:order-42", "type": "history", "v": 1,
    "instance_id": "order-42", "execution_id": 1, "page": 0,
    "first_event_id": 1, "last_event_id": 2,
    "events": [ { "event_id": 1, "kind": "OrchestrationStarted" },
                { "event_id": 2, "kind": "ActivityScheduled" } ],
    "created_at_ms": 1797703200980 },

  { "id": "work_item|order-42|0b6f3c2e-5a1d-4a7e-9c51-2f4f0c9a7d11|1|2", "pk": "tree:order-42", "type": "work_item", "v": 1,
    "instance_id": "order-42", "incarnation": "0b6f3c2e-5a1d-4a7e-9c51-2f4f0c9a7d11", "execution_id": 1, "activity_id": 2,
    "enqueue_id": "01KD3Q8V0M7Z4T1N9W2C5X6B8A", "session_id": null, "tag": null,
    "visible_at_ms": 1797703200980,
    "lock_token": "w.<partition key and ID>.5f0e2b9c-7a41-4f0e-9d2b-3c6a1e8f4b10", "locked_until_ms": 1797703231200, "due_at_ms": 1797703231200,
    "attempt_count": 1, "has_body": false,
    "item": { "ActivityExecute": { "instance": "order-42", "execution_id": 1, "id": 2,
                                   "name": "ReserveLamp", "input": "{\"sku\":\"lamp-7\"}" } } }
]
```

The events are shortened, and so is the middle part of the lock token. The instance lock is free, because the turn that scheduled the activity has finished.

## 7. Indexing and queries

The `Work` container indexes only the fields that queries filter or sort on. All other paths are excluded, so event bodies and payloads cost no index writes.

| Indexed path | Used by |
|---|---|
| `/type` | Every query. |
| `/instance_id` | Messages, history pages, key-value entries and work items of one instance. |
| `/enqueue_id` | Order of messages inside one instance. |
| `/visible_at_ms` | Due messages. |
| `/due_at_ms` | Due and expired work items. |
| `/session_id` | Pending items of a session, for session cleanup. |
| `/parent_instance_id` | Co-located children of an instance. |
| `/status`, `/state`, `/orchestration_name` | Instance lists and filters of management calls. The range scan finds tombstones by `/state`. |
| `/created_at_ms`, `/completed_at_ms` | Bulk deletion and bulk pruning by age. |
| `/locked_until_ms` | Queue depths: items with a valid lock. |
| `/event_count` | Event totals of management calls. |
| `/source_instance_id`, `/seq` | Pending outbox messages of one emitter, in order. |
| `/dest_instance_id` | Outbox messages for one receiver, during deletion. |

One composite index serves the outbox scan, which sorts on two fields: `/source_instance_id` and `/seq`, both ascending.

| Query | Scope | Predicate and order |
|---|---|---|
| Due messages of an instance | One partition key | `type = orch_msg`, `instance_id`, `visible_at_ms <= now`, ordered by `enqueue_id`. |
| History of an execution | One partition key | Point reads of pages `0` to `history_pages - 1`. No query. |
| Key-value state of an instance | One partition key | `type = kv`, `instance_id`. |
| Range scan: pending messages | One feed range | `type = orch_msg`, `visible_at_ms <= now + period`. |
| Range scan: pending work items | One feed range | `type = work_item`, `due_at_ms <= now + period`. |
| Range scan: outbox | One feed range | `type = outbox`, ordered by `source_instance_id`, `seq`. |
| Range scan: tombstones | One feed range | `type = instance`, `state = deleted`. |
| Children of an instance | One partition key | `type = instance`, `parent_instance_id`, plus `type = child_link`. |
| Pending items of sessions | All partitions | `type = work_item`, `session_id` in a list. Used only by session cleanup. |
| Instance lists and counts | All partitions | `type = instance`, optional `status`. Used only by management calls. |

A reference from a query or from the change feed holds `pk`, `id`, `_etag` and the scheduling fields. The node reads the full document only if it lacks the body.

The `Leases` container indexes `/type` and `/locked_until_ms`. Session cleanup uses them to find expired session locks.

## 8. Size and expiry rules

| Rule | Value | Source |
|---|---|---|
| Largest document | 2 MB | Cosmos DB limit. |
| Largest transactional batch | 100 operations and 2 MB | Cosmos DB limit. |
| Largest partition key value | 2,048 bytes | Cosmos DB limit. The functions in sections 2 and 3 stay below it. |
| Largest ID | 1,023 bytes | Cosmos DB limit. |
| History page target | 1 MiB | This design. A larger turn writes more pages. |
| Inline work item | 4 KiB | This design. A larger `WorkItem` uses a `work_body`. |
| `node` record `ttl` | 3 heartbeat intervals | This design. |
| `delivery` record `ttl` | 30 days from the last write | This design. Open decision 5 of the high-level design. |

No other document expires by time to live. Pruning and deletion remove instance data.

## 9. Model invariants

1. Every document of an instance has the partition key `partition_key(instance_id)`.
2. An instance has at most one `instance` document. Its `incarnation` changes only when the instance is created again.
3. The pages of an execution are numbered `0` to `history_pages - 1` with no gap. Their event ID ranges do not overlap.
4. A `work_item` exists exactly while its activity is scheduled and not completed or cancelled.
5. A `work_item` has `lock_token` and `locked_until_ms` both set or both null. The same holds for a header.
6. An `outbox` document exists exactly while its message is not confirmed as delivered.
7. The `last_seq` of a `delivery` document never decreases. A closed `delivery` document never opens again.
8. The header is the only document that every turn of an instance writes.
9. Every document that an instance owns holds the incarnation of the header that existed when it was written.

## 10. Open points

| # | Point | Proposal |
|---|---|---|
| 1 | Page compaction for long histories | Not in the first version. A cold read costs one point read per page. Measure before adding it. |
| 2 | Short field names | Keep the readable names. Measure the storage and RU effect before shortening them. |
| 3 | Conditional patch for lock writes | Replace the document. Patch is an unstable feature of the Rust SDK and is not available inside a batch. |
| 4 | Length limit of instance and session IDs | The hash form removes the storage limit. Confirm whether Duroxide sets its own limit. |
| 5 | Index on `locked_until_ms` | Every lock write changes it, so every lock write pays for the index. Measure it. The alternative excludes the path, and queue-depth calls scan. |
| 6 | Composite indexes | The outbox scan needs one. Confirm whether the due-message query needs one for its filter and its order. |
| 7 | Fields for turns above one batch | Open decision 1 of the high-level design. A design needs page IDs for each stage and a manifest that the header's ETag protects. |
| 8 | Mailbox document for hints | Open decision 6 of the high-level design. Needed only if the peer channel uses Cosmos DB. |

## Source references

| Topic | Source |
|---|---|
| Work item and metadata types | [WorkItem](https://github.com/microsoft/duroxide/blob/5d9d53bb38c51bf2174a4ae8387016c55399703d/src/providers/mod.rs#L434-L602) · [ExecutionMetadata](https://github.com/microsoft/duroxide/blob/5d9d53bb38c51bf2174a4ae8387016c55399703d/src/providers/mod.rs#L318-L380) · [OrchestrationItem](https://github.com/microsoft/duroxide/blob/5d9d53bb38c51bf2174a4ae8387016c55399703d/src/providers/mod.rs#L227-L316) |
| Instance ID rules | [Generated child IDs](https://github.com/microsoft/duroxide/blob/5d9d53bb38c51bf2174a4ae8387016c55399703d/src/lib.rs#L885-L932) |
| SQLite tables that this model replaces | [SQLite schema](https://github.com/microsoft/duroxide/blob/5d9d53bb38c51bf2174a4ae8387016c55399703d/src/providers/sqlite.rs#L280-L520) |
| Cosmos DB limits | [Service quotas](https://learn.microsoft.com/en-us/azure/cosmos-db/concepts-limits) · [Transactional batch](https://learn.microsoft.com/en-us/azure/cosmos-db/transactional-batch) |
| Expiry and indexing | [Time to live](https://learn.microsoft.com/en-us/azure/cosmos-db/time-to-live) · [Indexing policies](https://learn.microsoft.com/en-us/azure/cosmos-db/index-policy) · [Partial document update](https://learn.microsoft.com/en-us/azure/cosmos-db/partial-document-update) |
