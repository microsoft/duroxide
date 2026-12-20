# Invariants and failure model

**Detailed specification 17 · Duroxide provider for Azure Cosmos DB · Draft 2 (December 19, 2026)**

This specification states what the provider promises, which faults it tolerates, and which storage condition keeps each promise. It defines one abstract machine for the whole provider. It also plans the TLA+ models that must pass before any provider code is written.

It depends on the [data model](10-data-model.md), [leases and locks](11-leases-and-locks.md), the [orchestration turn](12-orchestration-turn.md), [activities and sessions](13-activities-and-sessions.md), [work discovery](14-work-discovery.md), [cross-partition messaging](15-cross-partition-messaging.md) and [management and deletion](16-management-and-deletion.md).

## 1. Scope

| Part | Content |
|---|---|
| Fault model | The faults that the design tolerates, and the faults that it does not. |
| Promises | What a caller of the provider can rely on. Each promise is checkable against stored state. |
| Mechanisms | The storage condition that keeps each promise, and the specification that defines it. |
| Abstract machine | The durable state, the node state and the actions of the whole provider. |
| Failure matrix | What a user sees for each failure of a node, of the network and of Cosmos DB. |
| Formal models | The TLA+ models, their invariants, their fault runs and their witness runs. |
| Tests | How the models become tests of the code. |

The other specifications list the invariants and failure cases of their own parts. This specification joins them and adds the cases that cross parts.

## 2. Fault model

The design assumes that nodes stop, stall and lose replies at any point. It assumes that Cosmos DB keeps every write that it acknowledged.

### 2.1 Faults that the design tolerates

| Fault | Meaning | Effect |
|---|---|---|
| Node stop | A node stops between any two storage requests. Its memory is lost. | Its locks expire. Other nodes run the work again. |
| Node stall | A node pauses for any length of time, then continues. | Its next conditional write fails if another node took the lock. |
| Lost request | A request never reaches Cosmos DB. | The provider retries, or returns a retryable error. |
| Lost reply | A request commits, and its reply never arrives. | The provider reads the document and decides from its content. |
| Late request | A request commits after its sender gave up, up to 29 days later. | The condition in the request decides. A repeat of the request fails. |
| Throttling | Cosmos DB answers 429 to any request. | The provider waits and retries. A lock can expire in that time. |
| Clock skew | Node clocks differ, or a clock jumps. | A lock can be taken early or held late. Work can run twice. No promise breaks. |
| Stale read | A read from one node misses a recent write of another node. | The next conditional write fails, and the node reads again. |
| Partition split | Cosmos DB splits a physical partition. | Feed ranges change. Queue items stay in storage. |
| Feed delay | The change feed delivers a change late, or twice. | The range scan finds the item. The item lock admits one worker. |
| Hint loss | The peer channel loses, repeats or delays a hint. | The range scan finds the item. |

A stale read is bounded by Session consistency. A node never reads a version older than one that it wrote or read before. The survey of the Rust SDK lists session tokens as supported. The behaviour after a lost reply is to confirm.

### 2.2 Timing assumptions

Safety needs three assumptions about time. They protect promise 8 only.

| Assumption | Why | How the provider keeps its part |
|---|---|---|
| No storage request is applied more than 29 days after it was sent. | A stream record expires 30 days after its last write. A delivery that arrives later would not be recognized as a repeat. | A relay sends a delivery only from reads that are at most 5 minutes old. It checks a monotonic clock before each send. |
| A read for a delivery decision misses no write that is more than 1 hour old. | Session consistency gives no bound between sessions. A relay could decide from a record that lacks an old delivery. | Nothing. Replica lag in a working account is far below the bound. |
| A delivered message is confirmed within 29 days of its delivery. | Otherwise the stream record can expire first, and a relay delivers the message again. | The outbox scan retries every pending message while any relay runs. |

The bounds add up. A relay that decides without an earlier delivery read state at most 1 hour old. It sends within 5 minutes of that read. Its request is applied at most 29 days later. The sum is below the 30 days that the stream record lives after that delivery.

If an assumption fails, delivery of that message is at-least-once. Every other safety promise holds for any delay, because its condition is an ETag.

### 2.3 Faults that the design does not tolerate

| Fault | Result | Guard |
|---|---|---|
| Cosmos DB loses an acknowledged write. An example is a failover to a region that lags. | Partitions can disagree. A stream record can be ahead of a turn that was lost. | Use one write region with zone redundancy. Treat a restore as a new deployment. |
| Two worker slots use one owner ID. | Both start items of one session. Promise 7 breaks. | The runtime generates owner IDs. The SQL providers have the same rule. |
| A node writes arbitrary documents. | No promise holds. | Out of scope. Access control protects the containers. |
| A clock never advances. | Locks never expire on that node. Other nodes are not affected. | Clock synchronization on every node. |

## 3. Promises

A promise is written for the caller of the provider. The caller is the Duroxide runtime and, through it, the author of an orchestration.

### 3.1 Safety promises

These hold under every fault of section 2.1. Promise 8 also needs the timing assumptions of section 2.2. The others need no assumption about time.

| # | Promise | Statement |
|---|---|---|
| 1 | One history | Each turn starts from the history that the last committed turn left. Two turns never commit from the same history. |
| 2 | Atomic turn | An ack applies every effect of its turn inside the tree's partition, or it applies none. |
| 3 | No lost message | An accepted message stays in storage until a committed turn consumes it, or its instance is deleted. The two exceptions are below the table. |
| 4 | No lost activity | A scheduled activity stays in storage until its completion commits, a turn cancels it, or its instance is deleted. |
| 5 | One completion | A work item produces at most one completion message. |
| 6 | Fenced holder | A holder that lost its lock cannot change orchestration state with that lock. |
| 7 | Session start | A session item starts only after a session-lock write by its owner ID succeeded. That write starts after the item's lock was taken. |
| 8 | Once and in order | A cross-partition message enters its destination queue once. The messages of one stream enter it in emit order. |
| 9 | No early delivery | A fetch never returns an item before its visible-at time on the fetching node's clock. |
| 10 | Counted attempts | A fetch stores one more attempt for an item before it returns the item. |
| 11 | Final deletion | After a deletion returns, no later write restores state of the deleted incarnation. |
| 12 | Committed reads | A read call returns state that some committed turn left. It never returns a part of a turn. |
| 13 | Truthful result | A call reports success only if its own write committed. |
| 14 | No stale input | A fetch never returns a message that was meant for an earlier incarnation of its instance. |

Promise 2 covers the effects in the tree's partition. An effect on another partition is recorded in the outbox by the same commit. Promise 8 then covers its delivery.

Promise 3 has two exceptions, and both are deletes under the instance lock. A `QueueMessage` item for an instance that never started is removed, as the contract defines. Any other message for such an instance waits for the start. A stale message is removed: it was meant for an earlier incarnation of its receiver.

A stream is the messages from one incarnation of one sender to one receiver.

### 3.2 Progress promises

These need five assumptions. One node with matching capabilities and tags runs. Cosmos DB answers each request after a finite time. Clocks advance. Clock skew is smaller than the shortest lock timeout. A conditional write that is retried succeeds after a finite number of tries.

Progress does not depend on leases, on the change feed or on the peer channel. Each node also scans ranges that it does not lease, at a low rate. The [work discovery specification](14-work-discovery.md) calls this the backstop scan.

| # | Promise | Statement |
|---|---|---|
| 1 | Every due item is fetched | An item that is due and not locked reaches a fetch call. |
| 2 | Every lock ends | A lock ends by ack, abandon, deletion or expiry. No lock needs its holder to recover. |
| 3 | Every outbox message arrives | An outbox message is delivered and confirmed while its destination partition accepts writes. |
| 4 | Every session item starts | A session item is dispatched by its session's owner, or by a new owner after the session lock expires. |
| 5 | Every deletion finishes | A deletion that wrote its tombstone removes every document of that incarnation and frees the instance ID. |

### 3.3 What the provider does not promise

| Not promised | What holds instead |
|---|---|
| An activity runs once. | It runs one or more times. Its completion commits once (promise 5). |
| Order across instances. | Order holds per instance, and per source and destination pair. |
| A parent and a caller-chosen child change in one commit. | The parent's commit records the message. The child sees it after delivery. |
| Immediate visibility between processes. | Work from another process waits for a hint, a feed read or a scan. Open decision 3 of the high-level design. |
| A turn above one batch. | The ack fails with a permanent error. Open decision 1 of the high-level design. |
| One atomic deletion across partitions. | The fence is atomic inside one partition. The purge only rolls forward. Open decision 4 of the high-level design. |
| A message for a deleted instance ID never reaches a new instance with that ID. | Client messages and starts are addressed by name, as in the SQL providers. A message for one incarnation names it and is dropped otherwise. |
| A fetch returns every due message. | A fetch returns a bounded number. The rest stay queued. |

## 4. How each promise is kept

Each safety promise rests on a condition that Cosmos DB evaluates inside the write. Two promises rest on a comparison that a node makes while it holds a lock. No promise rests on a check that a stale node could pass.

| Promise | Mechanism | Condition in storage | Defined in |
|---|---|---|---|
| 1 One history | The ack batch replaces the instance header. | `If-Match` with the ETag of the instance lock. | [11](11-leases-and-locks.md), [12](12-orchestration-turn.md) |
| 2 Atomic turn | One transactional batch holds the whole turn. | A batch applies all of its operations or none. | [12](12-orchestration-turn.md) |
| 3 No lost message | Every delete of a message is in a batch that holds the instance lock. An ack deletes the messages that its fetch listed. | The header's `locked_messages` list, under the same `If-Match`. | [12](12-orchestration-turn.md) |
| 4 No lost activity | Only an ack batch, a cancelling turn or a deletion removes a work item. | The delete is inside a conditional batch. | [13](13-activities-and-sessions.md) |
| 5 One completion | One batch deletes the work item and inserts the completion. | `If-Match` on the delete, with the ETag of the work-item lock. | [13](13-activities-and-sessions.md) |
| 6 Fenced holder | Every write that depends on a lock carries the lock's ETag. | `If-Match` in the same request or batch. | [11](11-leases-and-locks.md) |
| 7 Session start | The order is fixed: item lock, session-lock write, dispatch. | A create, or `If-Match` on the `session_lock`. | [11](11-leases-and-locks.md), [13](13-activities-and-sessions.md) |
| 8 Once and in order | The destination batch advances the stream record to the message's sequence number. | A create of the `delivery` document, or `If-Match` on it. A repeat finds its sequence number there. | [15](15-cross-partition-messaging.md) |
| 9 No early delivery | A fetch compares `visible_at_ms` with its clock before it locks. | None. A comparison on the node. | [14](14-work-discovery.md) |
| 10 Counted attempts | The lock write stores the new attempt count. | The same conditional write as the lock. | [11](11-leases-and-locks.md) |
| 11 Final deletion | The tombstone replaces the header. Every owned document holds the incarnation in its ID. Deletion closes the streams into the deleted set. | A late ack fails on the header's ETag. An old purge cannot name a new document. | [16](16-management-and-deletion.md) |
| 12 Committed reads | A reader takes the header first, then the pages that it names. A read of several documents checks the header again at the end. | None. Pages are immutable after their commit. | [12](12-orchestration-turn.md), [16](16-management-and-deletion.md) |
| 13 Truthful result | Each call writes its own operation ID with its change. After an unknown outcome it reads that ID back. | The ID is stored by the same conditional write. | [11](11-leases-and-locks.md) |
| 14 No stale input | A message for one incarnation names it. The fetch compares that name with the header. | None. A comparison on the node, under the instance lock. | [12](12-orchestration-turn.md) |

Progress rests on two mechanisms. Expiry needs no write, so a stopped holder blocks nothing after its timeout. The range scan and the backstop scan read the queue items from storage. So discovery does not depend on hints, on the change feed or on a lease.

## 5. Abstract machine

The abstract machine is the provider with everything removed except ownership and queues. The TLA+ models of section 7 are parts of this machine.

### 5.1 State

| Variable | Kind | Content |
|---|---|---|
| `header[i]` | Durable | Version, incarnation, lock token, expiry, locked message list, last operation ID, next emit number, tombstone. |
| `queue[i]` | Durable | The messages of instance `i`. Each has a visible-at time and can name one incarnation. |
| `history[i]` | Durable | The sequence of committed events of the current incarnation of `i`. |
| `item[w]` | Durable | Existence, version, incarnation, lock token, expiry, attempt count and session of work item `w`. |
| `session[s]` | Durable | Version, owner ID and expiry of session `s`. |
| `outbox[i]` | Durable | The emitted messages of instance `i` that are not confirmed, in emit order. |
| `stream[i, d]` | Durable | Version, highest delivered sequence number and closed flag of the stream from `i` to `d`. |
| `lease[r]` | Durable | Version, owner node, expiry and feed position of range `r`. |
| `clock[n]` | Node | The time on node `n`. |
| `held[n]` | Node | The lock tokens that node `n` holds, each with its last ETag. Lost when the node stops. |
| `ready[n]` | Node | The references that node `n` knows. Lost when the node stops. |
| `flight` | Network | The requests that were sent and are not applied or dropped yet. |

A version stands for an ETag. Each successful write of a document gives it a new version.

### 5.2 Actions

One action is one storage request, or one step inside a node. A point write and a transactional batch are atomic. A read followed by a write is two actions.

| # | Action | Storage request | Guard | Effect |
|---|---|---|---|---|
| 1 | `Enqueue` | Create of an `orch_msg` | None | The message joins `queue[i]`. |
| 2 | `LockInstance` | Conditional replace of the header | The node read the header and then the due messages. The header is not locked, or its lock expired. It is not a tombstone. The version matches. | New token and expiry. The listed messages get one more attempt. |
| 3 | `CreateLock` | Create of the header | No header exists. | New incarnation, token and expiry. No message is listed. |
| 4 | `BindMessages` | Conditional replace of the header | The node holds the lock from action 3 and read the due messages after it. The version matches. | The listed messages get one more attempt. |
| 5 | `CleanOrphans` | Batch whose first operation is a conditional replace of the header | The node holds the lock. Every message that the batch deletes is stale, or is a `QueueMessage` of an instance that never started. The version matches. | Those messages go. A provisional header with no execution goes with the last batch. |
| 6 | `RenewInstance` | Conditional replace of the header | The node's clock is before the expiry. The version matches. | New expiry. |
| 7 | `AckTurn` | Batch whose first operation is a conditional replace of the header | The version matches. | History grows. Listed messages go. New messages, work items and outbox messages appear. Cancelled work items go. The lock clears. The operation ID is stored. |
| 8 | `AbandonTurn` | Conditional replace of the header, with the listed messages if there is a delay | The version matches. | The lock clears. Messages stay. A delay moves their visible-at time. |
| 9 | `LockWorkItem` | Conditional replace of the `work_item` | The item is due on the node's clock. The version matches. | New token and expiry. One more attempt. |
| 10 | `WriteSessionLock` | Create or conditional replace of the `session_lock` | The node took the item's lock before it sent this write. The session lock is absent, expired or owned by the caller. The version matches. | Owner and expiry set. |
| 11 | `Dispatch` | None | Action 10 succeeded for this item, or the item has no session. | The item goes to the caller. |
| 12 | `ReleaseWorkItem` | Conditional replace of the `work_item` | Action 10 failed. The version matches. | The lock clears. One attempt less. |
| 13 | `RenewWorkItem` | Conditional replace of the `work_item` | The node's clock is before the expiry. The version matches. | New expiry. |
| 14 | `AckWorkItem` | Batch with a conditional delete of the `work_item` | The version matches. | The item goes. One completion joins `queue[i]`, bound to the item's incarnation. |
| 15 | `AbandonWorkItem` | Conditional replace of the `work_item` | The version matches. | The lock clears. |
| 16 | `Deliver` | Batch in the destination partition | The message has the lowest sequence number of its stream in the outbox. The source header is active, or the caller is the deletion of that tombstone. Both reads are at most 5 minutes old. The stream is open, and its highest sequence number is below the message's. The version of the stream record matches, or no record exists. | The stream record advances. The message joins the destination's queue. |
| 17 | `Confirm` | Delete of the `outbox` document | The node read a stream record at or above the message's sequence number, or a closed stream. | The message leaves `outbox[i]`. |
| 18 | `CloseStream` | Create or conditional replace of the stream record | The source is a tombstone. The version matches. | The stream is closed. |
| 19 | `Tombstone` | Conditional replace of the header, or a create | The version matches the header that the deletion read. | The header is a tombstone with no lock. Its version changes. |
| 20 | `Purge` | Deletes in the tree's partition. A batch that deletes messages starts with a conditional replace of the tombstone. | The header is a tombstone. For messages, the version matches. | Documents of that incarnation go. Messages for that instance ID go. |
| 21 | `Release` | Conditional delete of the header | The header is a tombstone. The node found no document of the incarnation, and made one pass over the messages after that. The version matches. | No header. The instance ID is free. |
| 22 | `Prune` | Conditional replace of an `execution` document, then deletes | The execution is below the current one of that incarnation. | The execution and its pages go. |
| 23 | `TakeLease` | Create or conditional replace of the `range_lease` | The lease is absent or expired. The version matches. | New owner and expiry. |
| 24 | `SavePosition` | Conditional replace of the `range_lease` | The version matches. | New feed position and expiry. |
| 25 | `Discover` | A feed read, a range scan, a backstop scan or a hint | None | References join `ready[n]`. |
| 26 | `RenewSession` | Conditional replace of the `session_lock` | The caller owns the lock. It has not expired on the node's clock. The session is not idle. The version matches. | New expiry. The activity time is stored. |
| 27 | `CleanupSession` | Conditional delete of the `session_lock` | The lock expired. A query found no pending item of the session. The version matches. | No session lock. |
| 28 | `EnqueueWorkItem` | Batch whose first operation is a conditional replace of the header | The header is not a tombstone. The version matches. | A work item of that incarnation appears. |
| 29 | `Append` | Create of the header if it is absent, then a batch whose first operation is a conditional replace of the header | The version matches. The pages do not exist. | The history grows. The validation tests use this call. |
| 30 | `DropProvisional` | Conditional delete of the header | The node holds the lock from action 3. The due set gives nothing to run and nothing to delete. The version matches. | No header. The messages stay. |
| 31 | `RegisterLink` | Batch in the parent's partition, whose first operation is a conditional replace of the parent's header | The parent's header is active and its version matches. The stream is open. The version of the stream record matches, or no record exists. | The stream record advances. A `child_link` appears. For an absent or tombstoned parent, only the stream record advances. |
| 32 | `ReleaseLease` | Conditional replace of the `range_lease` | The node owns the lease. The version matches. | No owner. The position is saved. |
| 33 | `SplitLease` | Creates of the child leases, then a conditional delete of the parent lease | Cosmos DB split the range. | Child leases hold the parent's position. The parent lease goes. |

The other specifications give the full content of each batch. A fetch never returns a stale message, and the ack of its turn deletes it.

### 5.3 Environment actions

The environment can take any of these actions at any time.

| Action | Effect |
|---|---|
| `Tick(n)` | `clock[n]` advances by one unit. Clocks advance independently. |
| `Stop(n)` | `held[n]` and `ready[n]` become empty. The requests of `n` in `flight` stay. |
| `Drop(q)` | Request `q` leaves `flight` with no effect. Its sender sees a failure. |
| `Apply(q)` | Request `q` runs against storage. Its sender gets the reply. |
| `ApplySilent(q)` | Request `q` runs against storage. Its sender sees an unknown outcome. |
| `GiveUp(n, q)` | Node `n` stops waiting for `q`. Request `q` stays in `flight` and can still apply. |
| `StaleRead(n)` | A read by `n` returns an older version, never older than the last version that `n` saw. |
| `Refuse(q)` | Request `q` gets 429. Nothing is written. |

### 5.4 Two rules of the machine

1. **No action reads `lease[r]` except actions 23, 24, 32 and 33.** A node can lock any item at any time. This is how the machine shows that discovery cannot break a safety promise.
2. **A node acts on `held[n]`, never on a fresh read fused with a write.** After an unknown outcome, the node reads first. It then follows the lost-reply table of the leases-and-locks specification.

## 6. Failure matrix

The table lists what a user of Duroxide sees. The failure cases of single calls are in the specification of each call.

| Failure | What a user sees | Promises that cover it | Recovery |
|---|---|---|---|
| One node stops. | Its turns run again after 5 seconds. Its activities run again after 30 seconds. | 1, 3, 4, 6 | Locks expire. Its feed-range leases move to other nodes. |
| All nodes stop. | No progress. Nothing is lost. | 3, 4 | After a restart, the range scan finds every item. |
| A node stalls past a lock's expiry and then acks. | The ack fails. The node's result is dropped. | 1, 5, 6 | The new holder's result stands. |
| A node stalls after a session fetch returned, and the session lock expires. | Another node starts an item of that session. Two activities of one session can run at the same time. | 7 | None. Promise 7 orders fetches, not handler runs. The SQL providers behave the same. |
| The reply of an ack is lost. | The call can return an error for an ack that committed. | 1, 2 | The provider reads the header. The runtime drops its copy of the turn. |
| A request commits after its sender gave up. | Nothing, or one more attempt on an item. | 6, 10 | The condition in the request decides. |
| Cosmos DB throttles one tree. | Turns of that tree are slow. Other trees are not affected. | 2 | The provider retries. A lock can expire, and the work runs again. |
| A tree reaches the size limit of a logical partition. | Writes to that tree fail. Other trees are not affected. | 2 | Prune the tree, or continue as new. The status code is to confirm. |
| A turn exceeds one batch. | The ack fails with a permanent error. | 2 | Open decision 1 of the high-level design. |
| A physical partition splits. | A short delay for items of that range. | Progress 1 | New leases cover the new ranges. The range scan covers the gap. |
| The change feed is late. | A delay of at most one scan interval. | Progress 1 | The range scan. |
| The peer channel is down. | A forwarded item waits for a scan. | Progress 1, 4 | The backstop scan of a node that can run the item finds it. |
| The destination partition refuses writes. | Messages to it wait, in order. The source continues. | 8, progress 3 | The relay retries with backoff. |
| A relay stops between delivery and confirmation. | Nothing. | 8 | Another relay reads the stream record, finds the sequence number and confirms. |
| A deletion stops after its first tombstone. | The instance reads as deleted. Its documents remain for a while. | 11, progress 5 | The range scan finds the tombstone and finishes the deletion. |
| An instance ID is created again while an old request is still in flight. | Nothing. | 11 | The old request names documents of the old incarnation. |
| A message fails every turn. | The runtime fails the instance after the attempt limit. | 10 | Attempt counts are stored with each lock write. |
| A clock runs fast. | Some work runs twice. | 1, 5, 6 | The earlier holder's writes fail. |
| A clock runs slow. | That node's writes fail after others take its locks. | 6 | The node reads again and continues. |

## 7. Formal models

The provider is a set of lock and fencing protocols. TLA+ models of them must pass exhaustive TLC runs before the first code change. The models live in `duroxide-cosmos/docs/formal/`, one folder per model. They follow the layout of the existing model folder in the Duroxide repository.

### 7.1 The models

| Model | Promises | Covers | Bounds of the first run |
|---|---|---|---|
| `CosmosTurn` | 1, 2, 3, 4, 5, 6, 10, 13 | Actions 1 to 9, 13 to 15 and 30, with cancellation by a turn | 2 nodes, 1 instance, 3 messages, 1 work item |
| `CosmosSession` | 7, progress 4 | Actions 9 to 12, 26 and 27 | 2 nodes, 2 owner IDs, 1 session, 3 items |
| `CosmosOutbox` | 8, progress 3 | Actions 7, 16, 17 and 31, expiry of a stream record, a new incarnation of the sender | 2 relays, 1 sender, 2 receivers, 3 messages |
| `CosmosDeletion` | 3, 11, 14, progress 5 | Actions 18 to 21 against actions 2 to 9 and 14 to 17, with reuse of the instance ID | 2 nodes, 1 parent, 1 child in another partition, 2 incarnations |
| `CosmosDiscovery` | Progress 1 | Actions 23 to 25, 32 and 33 | 2 nodes, 2 ranges, 1 split |

The first four models have no lease variable. A fetch can pick any item in any state. Safety that holds there holds for every discovery design.

### 7.2 Rules for every model

1. One TLA+ action is one storage request or one step in a node. The action table of section 5.2 is the list.
2. Every storage request has the outcomes of section 5.3: dropped, applied, applied with a lost reply, and applied late.
3. A node can stop between any two actions. It restarts with empty memory.
4. Clocks advance independently in safety runs. No safety invariant mentions a bound on skew.
5. Each invariant is a promise of section 3, written before the protocol is modelled.
6. Each model header ends with a "Not modelled" list.
7. A liveness configuration uses weak fairness and no symmetry set.

### 7.3 Modes and fault runs

Each model has a `Mode` constant. The value `design` is this design. Every other value removes one mechanism. TLC must then report a violation of exactly one invariant.

| Model | Mode | What it removes | Invariant that must fail |
|---|---|---|---|
| `CosmosTurn` | `no_etag_on_ack` | The `If-Match` of the ack batch | One history |
| `CosmosTurn` | `split_ack` | The batch: history and message deletes are two requests | Atomic turn |
| `CosmosTurn` | `delete_all_messages` | The `locked_messages` list: the ack deletes every message | No lost message |
| `CosmosTurn` | `orphans_without_lock` | The lock of action 5: a node deletes messages with no instance from an earlier read | No lost message |
| `CosmosTurn` | `consume_without_start` | The rule of action 30: a turn consumes an event that arrived before the start | No lost message |
| `CosmosTurn` | `completion_outside_batch` | The batch of the work-item ack | One completion |
| `CosmosTurn` | `no_etag_on_item_ack` | The `If-Match` of the work-item delete | Fenced holder |
| `CosmosTurn` | `attempt_after_dispatch` | The attempt count in the lock write | Counted attempts |
| `CosmosTurn` | `token_as_proof` | The operation ID: a retry accepts the lock token as proof of its own ack | Truthful result |
| `CosmosSession` | `lease_only` | The session-lock write: the node only checks its cached lock | Session start |
| `CosmosSession` | `session_first` | The order: session-lock write before the item lock | Session start |
| `CosmosOutbox` | `no_stream_record` | The stream record in the delivery batch | Once and in order |
| `CosmosOutbox` | `relay_clock_order` | The rule for the `enqueue_id` of a delivered message | Once and in order |
| `CosmosOutbox` | `confirm_first` | The order: confirmation before delivery | No lost message |
| `CosmosOutbox` | `short_retention` | A timing assumption: a stream record expires before a late request arrives | Once and in order |
| `CosmosDeletion` | `shared_ids` | The incarnation in document IDs | Final deletion |
| `CosmosDeletion` | `lock_tombstone` | The rule that a fetch never locks a tombstone | Final deletion |
| `CosmosDeletion` | `open_streams` | The close of streams into the deleted set | Final deletion |
| `CosmosDeletion` | `blind_message_purge` | The tombstone condition of a purge batch that deletes messages | No lost message |
| `CosmosDeletion` | `unbound_completion` | The incarnation on an activity completion | No stale input |

The mode `lease_only` is the design that the high-level design rejected. Its trace must be the race in the [session affinity comparison](02-session-affinity-comparison.md).

### 7.4 Witness runs

A model that cannot reach its races proves nothing. Each witness configuration checks the negation of a reachable state. TLC must report a trace for each.

| Model | Witness | State that TLC must reach |
|---|---|---|
| `CosmosTurn` | `stale_ack_rejected` | A stalled holder's ack fails with 412, and the new holder's ack commits. |
| `CosmosTurn` | `lost_reply_resolved` | An ack commits with a lost reply, and the node finds its operation ID in `last_op_id`. |
| `CosmosTurn` | `late_message_survives` | A message arrives during a turn, the turn commits, and the message is still queued. |
| `CosmosTurn` | `cancel_beats_ack` | A turn deletes a locked work item, and the worker's ack fails with 404. |
| `CosmosTurn` | `own_renewal_retry` | An ack fails with 412 after a renewal by the same node, and its retry commits. |
| `CosmosSession` | `takeover_and_forward` | An owner's session-lock write fails, it releases the item, and the new owner starts it. |
| `CosmosSession` | `one_write_two_items` | One session-lock write confirms two locked items. |
| `CosmosOutbox` | `repeat_rejected` | A second relay reads a stream record that already holds the sequence number, and sends nothing. |
| `CosmosOutbox` | `reborn_sender` | A sender is created again, and its first message opens a new stream. |
| `CosmosDeletion` | `late_ack_rejected` | A turn acks after the tombstone, and the ack fails with 412. |
| `CosmosDeletion` | `resumed_deletion` | A deletion stops after its first tombstone, and another node finishes it. |
| `CosmosDeletion` | `reuse_after_release` | A start arrives during the purge, survives the release, and begins a new incarnation. |

### 7.5 Receipts

A model passes when an exhaustive TLC run ends with no error and a count of distinct states above zero. Simulation runs and depth-limited runs do not count. Each model folder keeps the `.tla` file, every `.cfg` file, a `README.md` and a `CORRESPONDENCE.md`. The correspondence file maps each action to the function that sends its storage request.

## 8. From the models to tests

The validation suite of Duroxide has 235 test functions in 20 modules. It checks outcomes of single calls. It injects no crash and no lost reply. The provider needs three more layers.

| Layer | What it runs | What it proves |
|---|---|---|
| Validation suite | The 235 shared tests, against the emulator and against a Cosmos DB account | The contract of each call |
| Fault tests | One test for each fault trace and each witness trace of section 7 | The code matches the models |
| Crash tests | A stop between any two storage requests of each algorithm | The failure tables of specifications 12 to 16 |
| Load tests | Many nodes, many trees, splits and throttling | The progress promises and the cost estimates |

The fault tests and crash tests need one seam in the code. The provider sends every storage request through one internal interface. A test implementation of that interface scripts the outcome of each request: dropped, applied, applied with a lost reply, applied late, 412 or 429.

Three rules connect the code to the models.

1. Each function that sends a storage request carries a comment that names its model and action. The form is `// TLA+: duroxide-cosmos/docs/formal/<model>/<Model>.tla <Action>`.
2. A change to such a function changes the model first. The affected TLC runs pass again before the change merges.
3. A trace that TLC finds in `design` mode becomes a failing test before anyone changes the design.

## 9. Open points

| # | Point | Proposal |
|---|---|---|
| 1 | Session tokens after a lost reply | The node has no token for the write that it cannot see. Confirm that a point read then returns at least the node's last known version. |
| 2 | The deletion model | It is the largest model. Write it first, because deletion with reuse of an instance ID has the most cases. |
| 3 | The bound on clock skew | Progress needs a bound below the shortest lock timeout, which is 5 seconds. State the required bound in the operations guide. |
| 4 | Loss of acknowledged writes | The design does not repair it. Decide whether a multi-region account is a supported configuration. |
| 7 | The life of a stream record | Confirm that 30 days is acceptable, and that operations can keep the assumptions of section 2.2. |
| 5 | Model size | The bounds of section 7.1 are a first guess. Raise them until a run takes about one hour. |
| 6 | The status code at the partition size limit | Confirm the code and the error mapping. A full tree must return a permanent error. |

## Source references

| Topic | Source |
|---|---|
| Layout of a model folder in Duroxide | [Model folder](https://github.com/microsoft/duroxide/tree/5d9d53bb38c51bf2174a4ae8387016c55399703d/docs/formal/activity-lock-renewal) |
| Provider contract | [Provider trait](https://github.com/microsoft/duroxide/blob/5d9d53bb38c51bf2174a4ae8387016c55399703d/src/providers/mod.rs) |
| Shared validation suite | [Validation modules](https://github.com/microsoft/duroxide/tree/5d9d53bb38c51bf2174a4ae8387016c55399703d/src/provider_validation) · [Provider testing guide](https://github.com/microsoft/duroxide/blob/5d9d53bb38c51bf2174a4ae8387016c55399703d/docs/provider-testing-guide.md) |
| Lost-reply rules | [Leases and locks, section 8](11-leases-and-locks.md) |
| The rejected session design | [Session affinity comparison](02-session-affinity-comparison.md) |
