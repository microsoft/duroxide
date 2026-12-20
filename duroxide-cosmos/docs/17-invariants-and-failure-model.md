# Invariants and failure model

**Detailed specification 17 · Duroxide provider for Azure Cosmos DB · Draft 1 (December 19, 2026)**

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
| Late request | A request commits after its sender gave up. | The condition in the request decides. A repeat of the request fails. |
| Throttling | Cosmos DB answers 429 to any request. | The provider waits and retries. A lock can expire in that time. |
| Clock skew | Node clocks differ, or a clock jumps. | A lock can be taken early or held late. Work can run twice. No promise breaks. |
| Stale read | A read from one node misses a recent write of another node. | The next conditional write fails, and the node reads again. |
| Partition split | Cosmos DB splits a physical partition. | Feed ranges change. Queue items stay in storage. |
| Feed delay | The change feed delivers a change late, or twice. | The range scan finds the item. The item lock admits one worker. |
| Hint loss | The peer channel loses, repeats or delays a hint. | The range scan finds the item. |

A stale read is bounded by Session consistency. A node never reads a version older than one that it wrote or read before. The survey of the Rust SDK lists session tokens as supported. The behaviour after a lost reply is to confirm.

### 2.2 Faults that the design does not tolerate

| Fault | Result | Guard |
|---|---|---|
| Cosmos DB loses an acknowledged write. An example is a failover to a region that lags. | Partitions can disagree. A delivery record can exist for a turn that was lost. | Use one write region with zone redundancy. Treat a restore as a new deployment. |
| Two worker slots use one owner ID. | Both start items of one session. Promise 7 breaks. | The runtime generates owner IDs. The SQL providers have the same rule. |
| A node writes arbitrary documents. | No promise holds. | Out of scope. Access control protects the containers. |
| A clock never advances. | Locks never expire on that node. Other nodes are not affected. | Clock synchronization on every node. |

## 3. Promises

A promise is written for the caller of the provider. The caller is the Duroxide runtime and, through it, the author of an orchestration.

### 3.1 Safety promises

These hold under every fault of section 2.1, with no assumption about time.

| # | Promise | Statement |
|---|---|---|
| 1 | One history | Each turn starts from the history that the last committed turn left. Two turns never commit from the same history. |
| 2 | Atomic turn | An ack applies every effect of its turn inside the tree's partition, or it applies none. |
| 3 | No lost message | An accepted message stays in storage until a committed turn consumes it, or its instance is deleted. |
| 4 | No lost activity | A scheduled activity stays in storage until its completion commits, a turn cancels it, or its instance is deleted. |
| 5 | One completion | A work item produces at most one completion message. |
| 6 | Fenced holder | A holder that lost its lock cannot change orchestration state with that lock. |
| 7 | Session start | A session item starts only after its owner ID wrote the session lock while it held the item's lock. |
| 8 | Once and in order | A cross-partition message is applied to its destination once. One source's messages to one destination are applied in emit order. |
| 9 | No early delivery | A fetch never returns an item before its visible-at time on the fetching node's clock. |
| 10 | Counted attempts | A fetch stores one more attempt for an item before it returns the item. |
| 11 | Final deletion | After a deletion returns, no later write restores state of the deleted incarnation. |
| 12 | Committed reads | A read call returns state that some committed turn left. It never returns a part of a turn. |

Promise 2 covers the effects in the tree's partition. An effect on another partition is recorded in the outbox by the same commit. Promise 8 then covers its delivery.

### 3.2 Progress promises

These need four assumptions. One node with matching capabilities and tags runs. Cosmos DB answers each request after a finite time. Clocks advance. Clock skew is smaller than the shortest lock timeout.

| # | Promise | Statement |
|---|---|---|
| 1 | Every due item is fetched | An item that is due and not locked reaches a fetch call. |
| 2 | Every lock ends | A lock ends by ack, abandon, deletion or expiry. No lock needs its holder to recover. |
| 3 | Every outbox message arrives | An outbox message is delivered and confirmed while its destination partition accepts writes. |
| 4 | Every session item starts | A session item is dispatched by its session's owner, or by a new owner after the session lock expires. |
| 5 | Every deletion finishes | A deletion that wrote its tombstone removes every document of the instance. |

### 3.3 What the provider does not promise

| Not promised | What holds instead |
|---|---|
| An activity runs once. | It runs one or more times. Its completion commits once (promise 5). |
| Order across instances. | Order holds per instance, and per source and destination pair. |
| A parent and a caller-chosen child change in one commit. | The parent's commit records the message. The child sees it after delivery. |
| Immediate visibility between processes. | Work from another process waits for a hint, a feed read or a scan. Open decision 3 of the high-level design. |
| A turn above one batch. | The ack fails with a permanent error. Open decision 1 of the high-level design. |
| One atomic deletion across partitions. | Deletion is restartable. Open decision 4 of the high-level design. |

## 4. How each promise is kept

Each safety promise rests on one condition that Cosmos DB evaluates inside the write. No promise rests on a check that a node makes before the write.

| Promise | Mechanism | Condition in storage | Defined in |
|---|---|---|---|
| 1 One history | The ack batch replaces the instance header. | `If-Match` with the ETag of the instance lock. | [11](11-leases-and-locks.md), [12](12-orchestration-turn.md) |
| 2 Atomic turn | One transactional batch holds the whole turn. | A batch applies all of its operations or none. | [12](12-orchestration-turn.md) |
| 3 No lost message | Only an ack batch deletes a message. It deletes the messages that its fetch listed. | The header's `locked_messages` list, under the same `If-Match`. | [12](12-orchestration-turn.md) |
| 4 No lost activity | Only an ack batch, a cancelling turn or a deletion removes a work item. | The delete is inside a conditional batch. | [13](13-activities-and-sessions.md) |
| 5 One completion | One batch deletes the work item and inserts the completion. | `If-Match` on the delete, with the ETag of the work-item lock. | [13](13-activities-and-sessions.md) |
| 6 Fenced holder | Every write that depends on a lock carries the lock's ETag. | `If-Match` in the same request or batch. | [11](11-leases-and-locks.md) |
| 7 Session start | The order is fixed: item lock, session-lock write, dispatch. | A create, or `If-Match` on the `session_lock`. | [11](11-leases-and-locks.md), [13](13-activities-and-sessions.md) |
| 8 Once and in order | The destination batch creates a `delivery` record. The relay sends one message per destination at a time. | The create fails with 409 for a repeat. | [15](15-cross-partition-messaging.md) |
| 9 No early delivery | A fetch compares `visible_at_ms` with its clock before it locks. | None. A comparison on the node. | [14](14-work-discovery.md) |
| 10 Counted attempts | The lock write stores the new attempt count. | The same conditional write as the lock. | [11](11-leases-and-locks.md) |
| 11 Final deletion | The tombstone replaces the header. Outbox and delivery IDs hold the incarnation. | A late ack fails on the header's ETag. | [16](16-management-and-deletion.md) |
| 12 Committed reads | A reader takes the header first, then the pages that it names. | None. Pages are immutable after their commit. | [12](12-orchestration-turn.md), [16](16-management-and-deletion.md) |

Progress rests on two mechanisms. Expiry needs no write, so a stopped holder blocks nothing after its timeout. The range scan reads the queue items from storage, so discovery does not depend on hints or on the change feed.

## 5. Abstract machine

The abstract machine is the provider with everything removed except ownership and queues. The TLA+ models of section 7 are parts of this machine.

### 5.1 State

| Variable | Kind | Content |
|---|---|---|
| `header[i]` | Durable | Version, lock token, expiry, locked message list, last ack token, next emit number, incarnation, tombstone. |
| `queue[i]` | Durable | The messages of instance `i`, each with a visible-at time. |
| `history[i]` | Durable | The sequence of committed events of instance `i`. |
| `item[w]` | Durable | Existence, version, lock token, expiry, attempt count and session of work item `w`. |
| `session[s]` | Durable | Version, owner ID and expiry of session `s`. |
| `outbox[i]` | Durable | The emitted messages of instance `i` that are not confirmed, in emit order. |
| `delivery[d]` | Durable | The delivery IDs that destination `d` applied. |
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
| 2 | `LockInstance` | Create or conditional replace of the header | The node saw the header as not locked or expired. The version matches. | New token and expiry. Listed messages get one more attempt. |
| 3 | `RenewInstance` | Conditional replace of the header | The node's clock is before the expiry. The version matches. | New expiry. |
| 4 | `AckTurn` | Batch with a conditional replace of the header | The version matches. | History grows. Listed messages go. New messages, work items and outbox messages appear. The lock clears. |
| 5 | `AbandonTurn` | Conditional replace of the header | The version matches. | The lock clears. Messages stay. |
| 6 | `LockWorkItem` | Conditional replace of the `work_item` | The item is due on the node's clock. The version matches. | New token and expiry. One more attempt. |
| 7 | `WriteSessionLock` | Create or conditional replace of the `session_lock` | The node holds the item's lock. The lock is absent, expired or owned by the caller. The version matches. | Owner and expiry set. |
| 8 | `Dispatch` | None | Action 7 succeeded for this item, or the item has no session. | The item goes to the caller. |
| 9 | `ReleaseWorkItem` | Conditional replace of the `work_item` | Action 7 failed. The version matches. | The lock clears. One attempt less. |
| 10 | `RenewWorkItem` | Conditional replace of the `work_item` | The node's clock is before the expiry. The version matches. | New expiry. |
| 11 | `AckWorkItem` | Batch with a conditional delete of the `work_item` | The version matches. | The item goes. One completion joins `queue[i]`. |
| 12 | `AbandonWorkItem` | Conditional replace of the `work_item` | The version matches. | The lock clears. |
| 13 | `Deliver` | Batch in the destination partition | The message is the oldest in `outbox[i]` for that destination. | The delivery ID joins `delivery[d]`. The message joins the destination's queue. |
| 14 | `Confirm` | Delete of the `outbox` document | Action 13 succeeded, or it failed with 409. | The message leaves `outbox[i]`. |
| 15 | `TakeLease` | Create or conditional replace of the `range_lease` | The lease is absent or expired. The version matches. | New owner and expiry. |
| 16 | `SavePosition` | Conditional replace of the `range_lease` | The version matches. | New feed position and expiry. |
| 17 | `Discover` | A feed read, a range scan or a hint | None | References join `ready[n]`. |
| 18 | `Tombstone` | Replace of the header | None | The header is a tombstone. Its version changes. |
| 19 | `Purge` | Deletes in the tree's partition | The header is a tombstone. | The documents of the incarnation go. |

Action 4 also removes the work items that the turn cancels. The other specifications give the full content of each batch.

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

1. **No action reads `lease[r]` except actions 15 and 16.** A node can lock any item at any time. This is how the machine shows that discovery cannot break a safety promise.
2. **A node acts on `held[n]`, never on a fresh read fused with a write.** After an unknown outcome, the node reads first. It then follows the lost-reply table of the leases-and-locks specification.

## 6. Failure matrix

The table lists what a user of Duroxide sees. The failure cases of single calls are in the specification of each call.

| Failure | What a user sees | Promises that cover it | Recovery |
|---|---|---|---|
| One node stops. | Its turns run again after 5 seconds. Its activities run again after 30 seconds. | 1, 3, 4, 6 | Locks expire. Its feed-range leases move to other nodes. |
| All nodes stop. | No progress. Nothing is lost. | 3, 4 | After a restart, the range scan finds every item. |
| A node stalls past a lock's expiry and then acks. | The ack fails. The node's result is dropped. | 1, 5, 6 | The new holder's result stands. |
| The reply of an ack is lost. | The call can return an error for an ack that committed. | 1, 2 | The provider reads the header. The runtime drops its copy of the turn. |
| A request commits after its sender gave up. | Nothing, or one more attempt on an item. | 6, 10 | The condition in the request decides. |
| Cosmos DB throttles one tree. | Turns of that tree are slow. Other trees are not affected. | 2 | The provider retries. A lock can expire, and the work runs again. |
| A tree reaches the size limit of a logical partition. | Writes to that tree fail. Other trees are not affected. | 2 | Prune the tree, or continue as new. The status code is to confirm. |
| A turn exceeds one batch. | The ack fails with a permanent error. | 2 | Open decision 1 of the high-level design. |
| A physical partition splits. | A short delay for items of that range. | Progress 1 | New leases cover the new ranges. The range scan covers the gap. |
| The change feed is late. | A delay of at most one scan interval. | Progress 1 | The range scan. |
| The peer channel is down. | A forwarded item waits. | Progress 4 | The work-discovery specification defines the fallback. |
| The destination partition refuses writes. | Messages to it wait, in order. The source continues. | 8, progress 3 | The relay retries with backoff. |
| A relay stops between delivery and confirmation. | Nothing. | 8 | Another relay sends the message again. The delivery record rejects it. |
| A message fails every turn. | The runtime fails the instance after the attempt limit. | 10 | Attempt counts are stored with each lock write. |
| A clock runs fast. | Some work runs twice. | 1, 5, 6 | The earlier holder's writes fail. |
| A clock runs slow. | That node's writes fail after others take its locks. | 6 | The node reads again and continues. |

## 7. Formal models

The provider is a set of lock and fencing protocols. TLA+ models of them must pass exhaustive TLC runs before the first code change. The models live in `duroxide-cosmos/docs/formal/`, one folder per model. They follow the layout of the existing model folder in the Duroxide repository.

### 7.1 The models

| Model | Promises | Covers | Bounds of the first run |
|---|---|---|---|
| `CosmosTurn` | 1, 2, 3, 4, 5, 6, 10 | Actions 1 to 6 and 10 to 12, with cancellation by a turn | 2 nodes, 1 instance, 3 messages, 1 work item |
| `CosmosSession` | 7, progress 4 | Actions 6 to 9, the heartbeat and cleanup | 2 nodes, 2 owner IDs, 1 session, 3 items |
| `CosmosOutbox` | 8, progress 3 | Actions 4, 13 and 14, expiry of delivery records, a new incarnation | 2 relays, 1 source, 2 destinations, 3 messages |
| `CosmosDeletion` | 11, progress 5 | Actions 18 and 19 against actions 2 to 5 and 13 | Written after open decision 4 closes |
| `CosmosDiscovery` | Progress 1 | Actions 15 to 17 and a split | 2 nodes, 2 ranges, 1 split |

The first three models have no lease variable. A fetch can pick any item in any state. Safety that holds there holds for every discovery design.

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
| `CosmosTurn` | `completion_outside_batch` | The batch of the work-item ack | One completion |
| `CosmosTurn` | `no_etag_on_item_ack` | The `If-Match` of the work-item delete | Fenced holder |
| `CosmosTurn` | `attempt_after_dispatch` | The attempt count in the lock write | Counted attempts |
| `CosmosSession` | `lease_only` | The session-lock write: the node only checks its cached lock | Session start |
| `CosmosSession` | `session_first` | The order: session-lock write before the item lock | Session start |
| `CosmosOutbox` | `no_delivery_record` | The create of the `delivery` record | Applied once |
| `CosmosOutbox` | `parallel_delivery` | The one-at-a-time rule per destination | Applied in order |
| `CosmosOutbox` | `confirm_first` | The order: confirmation before delivery | No lost emit |
| `CosmosOutbox` | `expire_unconfirmed` | The retention rule: a record can expire before confirmation | Applied once |

The mode `lease_only` is the design that the high-level design rejected. Its trace must be the race in the [session affinity comparison](02-session-affinity-comparison.md).

### 7.4 Witness runs

A model that cannot reach its races proves nothing. Each witness configuration checks the negation of a reachable state. TLC must report a trace for each.

| Model | Witness | State that TLC must reach |
|---|---|---|
| `CosmosTurn` | `stale_ack_rejected` | A stalled holder's ack fails with 412, and the new holder's ack commits. |
| `CosmosTurn` | `lost_reply_resolved` | An ack commits with a lost reply, and the node finds its token in `last_ack_token`. |
| `CosmosTurn` | `late_message_survives` | A message arrives during a turn, the turn commits, and the message is still queued. |
| `CosmosTurn` | `cancel_beats_ack` | A turn deletes a locked work item, and the worker's ack fails with 404. |
| `CosmosSession` | `takeover_and_forward` | An owner's session-lock write fails, it releases the item, and the new owner starts it. |
| `CosmosSession` | `one_write_two_items` | One session-lock write confirms two locked items. |
| `CosmosOutbox` | `repeat_rejected` | A second relay sends a delivered message, and the create fails with 409. |
| `CosmosOutbox` | `reborn_source` | A source is created again, and its first message is applied under the new incarnation. |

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
| 2 | The deletion model | It waits for open decision 4 of the high-level design. Write it with the deletion design, not after it. |
| 3 | The bound on clock skew | Progress needs a bound below the shortest lock timeout, which is 5 seconds. State the required bound in the operations guide. |
| 4 | Loss of acknowledged writes | The design does not repair it. Decide whether a multi-region account is a supported configuration. |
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
