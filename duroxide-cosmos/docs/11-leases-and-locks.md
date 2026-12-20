# Leases and locks

**Detailed specification 11 · Duroxide provider for Azure Cosmos DB · Draft 2 (December 19, 2026)**

The provider has four kinds of time-bound ownership. Each one is a few fields on one document, and only conditional writes change it. No storage operation checks a feed-range lease. Every operation that changes orchestration state carries the ETag of the lock it holds, in the same request.

The [data model](10-data-model.md) defines the documents and fields that this specification names.

## 1. The four kinds of ownership

| Kind | Document | Fields | Granted to | Protects |
|---|---|---|---|---|
| Feed-range lease | `range_lease` | `owner_node_id`, `expires_at_ms`, `continuation` | A node | Nothing. It decides which node discovers the work of a range. |
| Instance lock | `instance` | `lock_token`, `locked_until_ms`, `locked_messages`, `message_attempts` | One fetch call | The turn of one orchestration instance. |
| Work-item lock | `work_item` | `lock_token`, `locked_until_ms`, `attempt_count` | One fetch call | The completion of one activity. |
| Session lock | `session_lock` | `owner_id`, `locked_until_ms`, `last_activity_at_ms` | An owner ID | The start of new items of one session. |

Duroxide's API calls the last three **locks**. They are leases in the usual sense: they expire unless the holder renews them. This document keeps Duroxide's names.

The runtime sets each lock's duration in the fetch call. Its defaults are 5 seconds for an instance lock and 30 seconds for a work-item lock and a session lock. It renews each lock before the expiry.

## 2. Common rules

All four kinds follow the same rules.

1. **Conditional writes only.** A write that changes ownership carries `If-Match` with the ETag that the writer last saw. A first write is a create, which fails if the document exists.
2. **The holder keeps the ETag.** After each successful write, the holder stores the new ETag in memory. It needs that ETag for its next write.
3. **Expiry is a comparison.** A holder acts only while its clock is before the expiry. The provider rejects a renew, ack or abandon call that starts after it. Another party takes ownership only after the expiry.
4. **Proof travels with the change.** A write that depends on a lock carries the lock's ETag in the same request or batch.
5. **A failed condition means a changed version.** The writer reads the document again and decides from its content. Section 8 gives the rules. If the document still holds the writer's lock, the writer adopts the new ETag and sends its write again. A renewal by the same node is the usual cause.
6. **Expiry needs no write.** A lock that nobody renews stays in storage until the next holder overwrites it.
7. **One write at a time for each lock.** A node runs its renewals, acks and abandons for one lock token one after the other.

Cosmos DB answers a conditional write in one of these ways.

| Status | Meaning for the provider |
|---|---|
| 200, 201 or 204 | The write committed. The response holds the new ETag. |
| 412 Precondition Failed | The document changed since the writer read it. Nothing was written. |
| 409 Conflict | A create found an existing document with that ID. Nothing was written. |
| 404 Not Found | The document does not exist. |
| 429 Too Many Requests | Throttled. The provider retries after the delay that the response names. |
| 408, 503 or a timeout | The outcome is unknown. Section 8 gives the rules. |

A transactional batch returns the status of the first failed operation. No operation of a failed batch is applied.

**Time.** Expiry times are in milliseconds of UTC on the node's clock, as in the PostgreSQL provider. Nodes must run clock synchronization. Clock skew cannot break rule 4. A node with a fast clock can take a lock early. The earlier holder's next write then fails on the ETag, and the work runs again.

**Lock tokens.** The provider returns a lock token from each fetch. The token is `<kind>.<base64url of the partition key and document ID>.<UUID>`. It names its document, so any provider instance can resolve it. The provider caches the ETag for each token. If the cache has no entry, the provider reads the document and compares its `lock_token`.

## 3. Feed-range lease

A feed-range lease gives one node the task of discovering the work in one feed range. The [work discovery specification](14-work-discovery.md) defines that task. This section defines only the lease.

### 3.1 State and parameters

The lease is the `range_lease` document. Its `continuation` field is the change-feed position that the owner saved last. Its `work_session_token` field is the session token of the `Work` container at that position.

| Parameter | Proposed value | Meaning |
|---|---|---|
| Lease duration | 30 seconds | `expires_at_ms` is the write time plus this value. |
| Renewal interval | 10 seconds | The owner renews each lease this often and saves the position. |
| Balance interval | 30 seconds, with jitter | Each node runs the balance pass this often. |
| Node heartbeat | 10 seconds | Each node rewrites its `node` record. The record expires after 30 seconds. |

### 3.2 Protocol

**Renewal.** Every renewal interval, a node does this for each lease it owns:

1. Replace the lease with `If-Match`. Set `expires_at_ms` to now plus the lease duration. Set `continuation` to the last processed position, and `work_session_token` with it.
2. On success, store the new ETag.
3. On 412, read the lease. If this node still owns it, adopt the ETag and write again. If `owner_node_id` names another node, stop the reader of that range.

Each node runs one writer task for each lease that it owns. That task makes the renewals, the position saves and the release, one after the other.

**Balance pass.** Every balance interval, a node does this:

1. Read all `range_lease` documents and all `node` records. Each is one query in one partition.
2. Read the container's current feed ranges. Create a lease for each range that has none. Retire each lease whose range was split (section 3.3).
3. Compute the target: the number of leases divided by the number of live nodes, rounded up.
4. If the node owns fewer leases than the target, pick leases with no owner or with a past expiry.
5. If none exists, pick one lease from the node that owns the most. Do so only if that node owns at least two more.
6. Take each picked lease with a replace and `If-Match`. Set the owner and the expiry. Keep `continuation` and `work_session_token`.
7. For each lease taken, run the range scan with `work_session_token`, then start the reader from `continuation`.

A node takes at most one lease from another live owner in one pass. Slow transfer keeps ownership stable.

**Shutdown.** A node that stops cleanly saves the position and clears `owner_node_id` on each of its leases. Other nodes then take them in their next pass.

### 3.3 Splits

Cosmos DB splits a feed range as data grows. A read of the old range then fails with status 410.

1. The node reads the container's feed ranges and finds the child ranges.
2. It creates one lease for each child, with no owner. Each child copies the parent's `continuation` and `work_session_token`, and lists the parent in `parent_range_ids`.
3. It deletes the parent lease with `If-Match`.
4. The next balance pass assigns the child leases.

Step 2 is safe to repeat, because a create of an existing lease fails with 409. The range scan of each new owner covers any change that the copied position misses. The session token makes that scan read at least the state at the saved position.

### 3.4 State machine

<img src="diagrams/sm-range-lease.svg" alt="State diagram of a feed-range lease. States: Not owned, Owned, Expired and Retired. A new lease starts as Not owned. A node acquires it. The owner renews it, another node can take it for balance, and the owner can release it. Without renewal it expires and another node takes it. A split retires the lease from any state." width="560">

| # | From | To | Trigger | Condition of the write | Effect |
|---|---|---|---|---|---|
| 1 | None | Not owned | A node finds a feed range with no lease. | Create. A conflict means it exists. | Lease with no owner. |
| 2 | Not owned | Owned | Balance pass of a node below its target. | `If-Match` | Owner and expiry set. |
| 3 | Owned | Owned | Renewal by the owner. | `If-Match` with the owner's ETag | Expiry extended. Position saved. |
| 4 | Owned | Owned | Balance pass of a node that owns at least two fewer leases. | `If-Match` | New owner. The earlier owner's next renewal fails. |
| 5 | Owned | Not owned | Clean shutdown of the owner. | `If-Match` | Owner cleared. Position saved. |
| 6 | Owned | Expired | The clock passes `expires_at_ms`. | No write | None. |
| 7 | Expired | Owned | Balance pass of any node. | `If-Match` | New owner and expiry. |
| 8 | Any | Retired | A node finds that the range was split. | `If-Match` on the delete | Child leases exist. The parent is deleted. |

### 3.5 What the lease does not do

Two nodes can read one range for a short time. This happens after transition 4 or 7, until the earlier owner's next renewal fails. Both nodes then queue references to the same items. The item lock admits one of them.

A node that loses a lease keeps every instance lock and work-item lock that it holds. It finishes that work and acks it. The ack does not read the lease.

## 4. Instance lock

The instance lock gives one dispatcher the next turn of one instance. It lives on the instance header. The [orchestration turn specification](12-orchestration-turn.md) defines fetch and ack in full. This section defines the lock.

### 4.1 Protocol

**Lock.** The [orchestration turn specification](12-orchestration-turn.md) defines the fetch. Its lock write has two forms.

1. **The header exists.** The fetch reads the due messages of the instance first. It then replaces the header with `If-Match`. The write sets a new `lock_token` and sets `locked_until_ms` to now plus the lock timeout. It lists the fetched messages in `locked_messages`, and adds 1 to the count of each in `message_attempts`.
2. **The header does not exist.** The fetch creates the header with a lock and an empty `locked_messages`. It then reads the due messages and adds them with a second conditional replace.
3. On 409 or 412, the fetch starts again from the header.

Every consumer of messages changes the header. So the messages that form 1 read are still in storage if its write succeeds. Form 2 reads them under a lock that it already holds.

A header with `state` `deleted` is a tombstone. A fetch never locks it. The [management and deletion specification](16-management-and-deletion.md) defines when its instance ID can be created again.

**Renew.** The provider checks that the clock is before `locked_until_ms`. It then replaces the header with `If-Match` and the new expiry.

**Ack.** One transactional batch applies the turn. Its header replace is the first operation and carries `If-Match` with the lock's ETag. The same replace clears the lock fields and stores the call's operation ID in `last_op_id`. It removes the consumed messages from `message_attempts`.

**Abandon.** The provider replaces the header with `If-Match` and clears the lock fields. It stores the call's operation ID in `last_op_id`. With `ignore_attempt`, it subtracts 1 from the count of each fetched message. With a delay, the same batch also moves `visible_at_ms` of each fetched message.

**Expiry.** Nothing is written. The next fetch sees an expired lock and overwrites the token.

The fetch returns the largest attempt count among the messages it fetched. A message that arrives later keeps its own count.

### 4.2 State machine

The states describe one instance as a dispatcher sees it.

<img src="diagrams/sm-instance-lock.svg" alt="State diagram of the instance lock. States: Idle, Ready, Locked and Deleted. A first message makes a new instance Ready. A fetch locks it. The holder renews the lock. An ack returns the instance to Idle or to Ready. An abandon or an expiry returns it to Ready. A deletion ends any state." width="560">

| # | From | To | Trigger | Condition of the write | Effect |
|---|---|---|---|---|---|
| 1 | None | Ready | The first message for a new instance is enqueued. | Insert of the message | No header exists yet. |
| 2 | Idle | Ready | A message arrives, or a visible-at time passes. | Insert of the message, or no write | None on the header. |
| 3 | Ready | Locked | A fetch locks the instance. | Create, or `If-Match` on the header | Token and expiry set. Attempt count of each fetched message plus 1. |
| 4 | Locked | Locked | The holder renews. | `If-Match` with the lock's ETag | Expiry extended. |
| 5 | Locked | Idle | Ack or abandon with a delay, and no other message is due. | `If-Match` with the lock's ETag | Lock cleared. |
| 6 | Locked | Ready | Ack or abandon with a delay, and another message is due. | `If-Match` with the lock's ETag | Lock cleared. The other message stays queued. |
| 7 | Locked | Ready | Abandon with no delay. | `If-Match` with the lock's ETag | Lock cleared. The messages stay queued. |
| 8 | Locked | Ready | The clock passes `locked_until_ms`. | No write | None. |
| 9 | Any | Deleted | The instance is deleted. | `If-Match` on the header that the deletion read | Tombstone. The ETag changes, so a late ack fails. |

This machine covers a header that exists. The header itself has a longer life. A first fetch creates it. A fetch that finds nothing to run deletes a provisional header. A deletion can create a tombstone for a member that has no header. A release deletes the tombstone. The [orchestration turn specification](12-orchestration-turn.md) defines that machine.

## 5. Work-item lock

The work-item lock gives one worker the right to complete one activity. It lives on the `work_item` document. The [activities and sessions specification](13-activities-and-sessions.md) defines fetch and ack in full.

### 5.1 Protocol

**Lock.** A fetch does this for a reference whose `due_at_ms` is in the past:

1. Replace the `work_item` with `If-Match` on the ETag of the reference.
2. Set a new `lock_token`. Set `locked_until_ms` and `due_at_ms` to now plus the lock timeout. Add 1 to `attempt_count`.
3. On 412, read the item. If it is gone, drop the reference. If another worker locked it, keep the reference until its `due_at_ms`.
4. For a session-bound item, continue with the session-lock write of section 6 before the item is returned.

**Renew.** The provider checks that the clock is before `locked_until_ms`. It then replaces the item with `If-Match`, the new expiry and the new `due_at_ms`.

**Ack.** One transactional batch deletes the `work_item` with `If-Match` on the lock's ETag. The same batch deletes the `work_body`, if one exists, and inserts the completion message.

**Abandon.** The provider replaces the item with `If-Match` and clears the lock fields. A delay moves `visible_at_ms`. `due_at_ms` becomes `visible_at_ms`. With `ignore_attempt`, it subtracts 1 from `attempt_count`.

**Cancellation.** The turn that cancels the activity deletes the `work_item` in its own batch, with no condition. The lock holder's next renewal or ack then fails with 404.

### 5.2 State machine

<img src="diagrams/sm-work-item-lock.svg" alt="State diagram of a work item. States: Delayed, Ready, Locked, Completed and Cancelled. A turn creates the item as Ready. A fetch locks it. The holder renews the lock. An ack completes the item. An expiry or an abandon returns it to Ready, and an abandon with a delay makes it Delayed. A cancellation deletes the item from any state." width="560">

| # | From | To | Trigger | Condition of the write | Effect |
|---|---|---|---|---|---|
| 1 | None | Ready | A turn schedules the activity. | Insert in the turn's batch | Item with no lock. |
| 2 | Ready | Locked | A fetch locks the item. | `If-Match` on the reference's ETag | Token and expiry set. `attempt_count` plus 1. |
| 3 | Locked | Locked | The holder renews. | `If-Match` with the lock's ETag | Expiry extended. |
| 4 | Locked | Completed | The holder acks. | `If-Match` on the delete, in a batch | Item deleted. Completion inserted. |
| 5 | Locked | Ready | Expiry, abandon with no delay, or a refused session-lock write. | No write, or `If-Match` | Lock cleared or ignored. |
| 6 | Locked | Delayed | Abandon with a delay. | `If-Match` with the lock's ETag | Lock cleared. `visible_at_ms` moved. |
| 7 | Delayed | Ready | The clock passes `visible_at_ms`. | No write | None. |
| 8 | Any | Cancelled | A turn cancels the activity. | Delete in the turn's batch | Item deleted. No completion. |

## 6. Session lock

A session lock names the owner ID that can start new items of one session. It lives in the `Leases` container, outside every tree. The design is strict: no item starts under a lost session.

### 6.1 Protocol

A node keeps, for each session it has seen, the last `session_lock` document and its ETag. It runs the writes for one session one at a time.

**Session fetch.** A fetch call with the owner ID `O` does this for a session-bound reference:

1. **Check.** Use the cached `session_lock`, or read it. Continue only if it is absent, expired, or owned by `O`. Otherwise forward the reference to the owner's node.
2. **Lock the item.** Take the work-item lock, as in section 5.1.
3. **Write the session lock.** Create it, or replace it with `If-Match`. Set `owner_id` to `O`. Set `locked_until_ms` to now plus the session lock timeout. Set `last_activity_at_ms` to now.
4. **Dispatch.** If step 3 succeeded, return the item to the caller.
5. **Release.** If step 3 failed with 412 or 409, clear the work-item lock and subtract 1 from `attempt_count`. Then read the session lock and forward the reference to its owner.

Step 3 is the commit point. The session lock then names `O`, and the write started after the node took the item's lock. The SQL providers take both locks in one commit. Here the item's lock can expire, or a turn can cancel the item, between step 2 and step 4. The item's ack then fails, as it does after any fetch that stalls. The activity can have run twice.

One session-lock write can confirm several items. It must start after the work-item lock of each of them was taken.

**Heartbeat.** The runtime calls `renew_session_lock` with a list of owner IDs. For each cached session that one of them owns, the provider does this:

1. Skip the session if its lock expired.
2. Skip the session if it is idle. It is idle if the last activity is older than the idle timeout. The last activity is the later of the stored value and the value in memory.
3. Replace the lock with `If-Match`. Extend `locked_until_ms` and store the last activity time.
4. Count the session if the write succeeded.

A fetch writes the activity time to storage. A renewal or an ack of a session item updates it in memory only. The next session-lock write stores it.

**Cleanup.** The runtime calls `cleanup_orphaned_sessions`. The provider deletes, with `If-Match`, each expired session lock that no pending work item names.

### 6.2 State machine

<img src="diagrams/sm-session-lock.svg" alt="State diagram of a session lock. States: Absent, Owned and Expired. The first session fetch creates the lock. The owner extends it with each session fetch and each heartbeat. Without extension it expires. A session fetch by any eligible node takes an expired lock. Cleanup deletes an expired lock that no pending item names." width="560">

| # | From | To | Trigger | Condition of the write | Effect |
|---|---|---|---|---|---|
| 1 | Absent | Owned | The first session fetch for this session. | Create. A conflict means another node won. | Owner ID and expiry set. |
| 2 | Owned | Owned | A session fetch or a heartbeat by the owner. | `If-Match` with the owner's ETag | Expiry extended. Activity time stored. |
| 3 | Owned | Expired | The clock passes `locked_until_ms`. | No write | None. |
| 4 | Expired | Owned | A session fetch by any eligible owner ID. | `If-Match` on the expired document | New or same owner. New expiry. |
| 5 | Expired | Absent | Cleanup finds no pending item of the session. | `If-Match` on the delete | Document deleted. |

### 6.3 Takeover trace

A session lock lasts 30 seconds. Node A owns `scanner-7` and stalls. Node B is eligible.

| Time | Event | Session lock after the event |
|---|---|---|
| 10:00:25 | A fetches scan 7. Its session-lock write succeeds. | Owner A, until 10:00:55, ETag `e5`. |
| 10:00:27 | A stalls. | No change. |
| 10:00:55 | The lock expires. | No change in storage. |
| 10:00:56 | B fetches scan 9. It locks the item and replaces the session lock with `If-Match: e5`. | Owner B, until 10:01:26, ETag `e6`. |
| 10:01:02 | A resumes. A slot of A locks scan 8, then writes the session lock with `If-Match: e5`. | No change. The write fails with 412. |
| 10:01:02 | A releases scan 8 and forwards the reference to B. | No change. |
| 10:01:03 | B fetches scan 8. Its session-lock write succeeds. | Owner B, until 10:01:33, ETag `e7`. |

A can still ack scan 7 while its work-item lock is valid. That ack does not read the session lock.

## 7. Ownership check of each storage operation

This table answers one question for every write: which ownership does it need, and how does the request prove it?

| Storage operation | Ownership needed | Proof in the request | If the proof fails |
|---|---|---|---|
| Read the change feed of a range | None | None | Not applicable. |
| Save the feed position | Feed-range lease | `If-Match` on the lease | The node reads the lease. If it still owns it, it adopts the ETag and writes again. Otherwise it stops reading that range. |
| Release a lease | Feed-range lease | `If-Match` on the lease | The node reads the lease. If another node owns it, there is nothing to release. |
| Split a lease | None | A create of each child lease, then `If-Match` on the delete of the parent lease | A 409 means that the child lease exists. A 412 means that the parent changed: read it again. |
| Run the range scan | None | None | Not applicable. |
| Enqueue a message from a client | None | None. An insert. | Not applicable. |
| Lock an instance | None | `If-Match` on the header, or a create | Another dispatcher holds it. Try later. |
| Ack a turn | Instance lock | `If-Match` on the header replace, inside the batch | The whole batch fails. The turn runs again later. |
| Renew or abandon an instance lock | Instance lock | `If-Match` on the header | The lock is lost. The call returns an error. |
| Lock a work item | None | `If-Match` on the item | Another worker holds it, or it is gone. |
| Write the session lock | The session, or an absent or expired lock | `If-Match` on the session lock, or a create | The item is released and forwarded. |
| Delete an expired session lock | None | `If-Match` on the delete | The lock changed since the cleanup read it. The cleanup leaves it. |
| Ack a work item | Work-item lock | `If-Match` on the item delete, inside the batch | The whole batch fails. No completion is inserted. |
| Renew or abandon a work-item lock | Work-item lock | `If-Match` on the item | The lock is lost. The call returns an error. |
| Delete messages that have no instance | Instance lock | `If-Match` on the header, inside the batch | The whole batch fails. Another node holds the instance. |
| Delete a provisional header | Instance lock | `If-Match` on the delete | Another node changed the header. The fetch starts again. |
| Append to a history | None | A create of the header if it is absent, then `If-Match` on the header inside the batch | The call reads the header again and repeats. |
| Enqueue a work item directly | None | `If-Match` on the header, inside the batch | The call reads the header again. A tombstone refuses the enqueue. |
| Deliver an outbox message | None | A create of the stream record, or `If-Match` on it, inside the batch | The relay reads the stream record again. A sequence number at or above the message's means delivered. |
| Confirm an outbox message | None | None. A delete. | A 404 means it was confirmed before. |
| Register a child link | None | `If-Match` on the parent's header and the stream record, inside the batch that creates the link | As for a delivery. The link is dropped if the parent is absent or a tombstone. |
| Close a stream | None | A create of the stream record, or `If-Match` on it | The deletion reads the record again and repeats. |
| Write a tombstone | None | `If-Match` on the header that the deletion read, or a create | The deletion reads the header again and checks again. |
| Purge the documents of a tombstoned incarnation | The tombstone | None. Each delete names an ID that holds the incarnation. | Not applicable. An old purge cannot name a document of a new incarnation. |
| Purge the messages of a tombstoned instance | The tombstone | `If-Match` on the tombstone, inside the batch. A message ID holds no incarnation. | The whole batch fails. Another deletion released the tombstone. |
| Release a tombstone | The tombstone | `If-Match` on the delete of the header | The deletion reads the header again. If it is gone, the release is done. |
| Prune an execution | None | `If-Match` on the `execution` document, for the mark | The prune reads the document again. It stops if the execution is gone. |

Three points follow from the table.

1. **The feed-range lease protects only the saved position.** A node needs no lease to lock, renew or ack an item. Discovery by the wrong node costs RU, never correctness.
2. **Each state change proves its own lock.** The proof is an ETag condition inside the same request. Cosmos DB evaluates it atomically with the write.
3. **A node never asks "do I still own this?" before a write.** A separate check could be stale at the write. The condition in the write cannot.

## 8. Lost replies and retries

A request can commit while its reply is lost. The provider then does not know the new ETag. It reads the document and decides from its content.

| Operation with unknown outcome | What the provider reads | Decision |
|---|---|---|
| Lock write on a header or an item | The document | If `lock_token` is the new token, the lock is held, with the message list and the attempts that the write sent. Otherwise it is not. |
| Renewal | The document | If `lock_token` is the holder's token and the stored expiry is the requested one, adopt the ETag. If the token is the holder's and the expiry differs, renew again. Otherwise the lock is lost. |
| Ack or abandon of a turn | The header | If `last_op_id` is the call's operation ID, the write committed. If `lock_token` is still the holder's token and the lock has not expired, send the request again. Otherwise the lock is lost. |
| Ack of a work item | The item | If the item still holds the token, send the batch again. If it is gone, return the error for an item that no longer exists. |
| Session-lock write | The session lock | The write committed if the lock holds the writer's owner ID and the expiry and activity time that the write sent. Otherwise the node sends a new conditional write before it dispatches. |
| Lease renewal | The lease | If `owner_node_id` is this node, adopt the ETag. |
| Outbox delivery | The stream record | If its `last_seq` is at or above the message's sequence number, the delivery committed. |
| Create of a message or of an appended page | The document | If it holds the call's operation ID, the create committed. If it is absent, send the create again. |

A repeated ack of a work item cannot insert a second completion. The item is gone, so the batch fails.

An operation ID belongs to one call. A second ack call with the same lock token has another operation ID. It finds no lock and fails, as the contract requires.

A 404 or a 409 after a timeout proves nothing about the first request. Only a read of the document that the request writes is proof.

## 9. Invariants

1. **One turn at a time.** Two acks for the same instance never both commit from the same header version.
2. **At most one completion per work item.** An ack deletes the item in the batch that inserts the completion.
3. **A lost lock cannot commit.** A holder whose lock another party took cannot change orchestration state with it.
4. **No item starts under a lost session.** A session item is dispatched only after a successful session-lock write by its owner ID.
5. **One recorded owner.** Each lease or lock document names at most one owner at any time.
6. **Every lock ends.** A lock ends by ack, abandon, deletion or expiry. No lock needs its holder to recover.
7. **A lease change loses no work.** A change of feed-range ownership leaves every queue item in storage, where the new owner's scan finds it.

## 10. Failure cases

| Failure | Result | Recovery |
|---|---|---|
| A node stops while it holds instance and work-item locks. | Nothing is committed for those items. | The locks expire. Other nodes fetch the items. |
| A node stalls past a lock's expiry, and another node takes the lock. | The stalled node's ack fails with 412. | The other node's work stands. An activity may have run twice. |
| A request leaves before a lock's expiry and arrives after it. Nobody took the lock. | The request can still commit. | None needed. No other party ran the item. |
| A node stops between the work-item lock and the session-lock write. | The item stays locked with one attempt counted. | The work-item lock expires. |
| A node's clock runs fast. | It takes locks before their true expiry. | The earlier holder's writes fail. Work runs again. |
| Two nodes own one feed range for a few seconds. | Both queue the same references. | The item lock admits one. The earlier owner's renewal fails. |
| A node loses a feed-range lease while it runs items of that range. | It keeps its item locks. | It finishes and acks those items. |
| Cosmos DB throttles a lock renewal. | The renewal is late. | The provider retries first. If the lock expires, the work runs again. |

## 11. Open points

| # | Point | Proposal |
|---|---|---|
| 1 | Lock writes as patch or replace | Replace the document. Patch is an unstable feature of the Rust SDK. Revisit when it is stable. |
| 2 | Owned sessions after a node restart | The node forgets them. They expire and the next fetch takes them again. Measure whether a start-up query is worth its cost. |
| 3 | Cost of session cleanup | It needs one query across all partitions for each cleanup call. Measure it. |
| 4 | Formal model | Model the four state machines and the strict session fetch in TLA+ before code. |

## Source references

| Topic | Source |
|---|---|
| Lock contract for orchestrations | [Fetch](https://github.com/microsoft/duroxide/blob/5d9d53bb38c51bf2174a4ae8387016c55399703d/src/providers/mod.rs#L1144-L1285) · [Ack](https://github.com/microsoft/duroxide/blob/5d9d53bb38c51bf2174a4ae8387016c55399703d/src/providers/mod.rs#L1287-L1511) · [Abandon](https://github.com/microsoft/duroxide/blob/5d9d53bb38c51bf2174a4ae8387016c55399703d/src/providers/mod.rs#L1513-L1590) · [Renew](https://github.com/microsoft/duroxide/blob/5d9d53bb38c51bf2174a4ae8387016c55399703d/src/providers/mod.rs#L2016-L2048) |
| Lock contract for activities | [Fetch](https://github.com/microsoft/duroxide/blob/5d9d53bb38c51bf2174a4ae8387016c55399703d/src/providers/mod.rs#L1730-L1794) · [Ack and renew](https://github.com/microsoft/duroxide/blob/5d9d53bb38c51bf2174a4ae8387016c55399703d/src/providers/mod.rs#L1796-L1917) · [Abandon](https://github.com/microsoft/duroxide/blob/5d9d53bb38c51bf2174a4ae8387016c55399703d/src/providers/mod.rs#L1964-L2014) |
| Session contract | [Session fetch rules](https://github.com/microsoft/duroxide/blob/5d9d53bb38c51bf2174a4ae8387016c55399703d/src/providers/mod.rs#L207-L225) · [Renewal and cleanup](https://github.com/microsoft/duroxide/blob/5d9d53bb38c51bf2174a4ae8387016c55399703d/src/providers/mod.rs#L1919-L1962) · [Session validation tests](https://github.com/microsoft/duroxide/blob/5d9d53bb38c51bf2174a4ae8387016c55399703d/src/provider_validation/sessions.rs) |
| Reference implementations | [SQLite work-item fetch](https://github.com/microsoft/duroxide/blob/5d9d53bb38c51bf2174a4ae8387016c55399703d/src/providers/sqlite.rs#L1809-L1983) · [PostgreSQL work-item fetch](https://github.com/microsoft/duroxide-pg/blob/e54e7cdf62a38a0740c62e336207702777783635/migrations/0029_order_worker_queue_by_visibility.sql#L28-L131) |
| Cosmos DB behaviour | [Optimistic concurrency](https://learn.microsoft.com/en-us/azure/cosmos-db/database-transactions-optimistic-concurrency) · [Transactional batch](https://learn.microsoft.com/en-us/azure/cosmos-db/transactional-batch) · [Change feed processor leases](https://learn.microsoft.com/en-us/azure/cosmos-db/change-feed-processor) · [Time to live](https://learn.microsoft.com/en-us/azure/cosmos-db/time-to-live) |
