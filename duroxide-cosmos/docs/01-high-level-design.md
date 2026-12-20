# Duroxide on Azure Cosmos DB

**High-level design · Proposal for discussion · Revision 4 (December 19, 2026)**

Nothing in this document is built or measured. The target is Azure Cosmos DB for NoSQL with one write region.

The [document index](README.md) lists the detailed specifications that follow this design.

## Summary

The provider is a Rust library that implements Duroxide's `Provider` trait on Cosmos DB. It adds no service, no message broker and no leader.

Three decisions define the design:

1. **Co-location.** A root orchestration and its sub-orchestrations with generated IDs share one logical partition. A turn's history, queue changes and lock release commit in one transactional batch.
2. **Leased discovery.** Each change-feed range is leased to one node. That node tracks the range's ready work in memory, so idle workers consume no request units (RU).
3. **Outbox between partitions.** A message for another logical partition leaves through a transactional outbox with an idempotent receiver. Session affinity adds one confirming write on a session lock.

Throughput scales across orchestration trees, by adding physical partitions and nodes. One tree stays inside one logical partition, which Cosmos DB caps at 20 GB and 10,000 RU/s.

## 1. Requirements and constraints

The design has four goals:

- **Scale out.** Capacity grows with the number of independent orchestrations. Nodes join and leave at any time.
- **Low RU per step.** No idle polling, few documents per write and no repeated history reads.
- **Same contract.** The Duroxide provider API stays unchanged. The validation suite is the acceptance test.
- **Standard features.** The design uses only generally available Cosmos DB features.

It has two non-goals: scaling one tree beyond a logical partition, and multi-region writes.

Each row pairs one Duroxide requirement with the Cosmos DB primitive that constrains it.

| Duroxide requires | Cosmos DB provides | Design response |
|---|---|---|
| A turn commits history, queue changes and lock release as one unit. | A transactional batch covers one logical partition, 100 operations and 2 MB. | Keep a tree in one logical partition (section 3). |
| Peek-lock with a lock token, expiry, renewal and abandon. | Conditional writes on a document's ETag. | The lock is a conditional write. The ack batch checks the same ETag (section 4). |
| Any worker can fetch any ready item. | No queue primitive. A query across partitions costs RU in every partition. | Leased feed ranges, in-memory ready queues and forwarding between nodes (section 5). |
| A timer fires at a set time. | Passing time creates no change-feed event. | A node-local timer queue, rebuilt from stored due times (section 5). |
| A turn can send a message to any instance. | No transaction across logical partitions. | Transactional outbox with an idempotent receiver (section 6). |
| A session has one owner across all orchestrations. | No transaction across logical partitions. | A session lock, confirmed by a conditional write after the work-item lock (section 7). |

**Where the guarantees differ.** The SQLite and PostgreSQL providers run each provider call as one database transaction. This design matches them inside a tree. It differs in five places.

| Area | SQL providers | This design |
|---|---|---|
| A turn's message to another tree | Same transaction as the turn. | The outbox message commits with the turn. The destination write follows, normally before the ack returns. |
| Work written by another process | Fetchable at once. | Fetchable after the lease owner's next change-feed read. |
| Session check and work-item lock | One transaction. | Two ordered conditional writes with the same guarantee. A crash between them delays the item (section 7). |
| Deletion | One transaction for any set of instances. | A restartable sequence of batches. It is not atomic (open decision 4). |
| Size of one turn | Not limited. | One batch: 100 operations and 2 MB. |

## 2. Architecture

The application and every worker node link the same provider library. Both talk to Cosmos DB directly. Nodes also exchange small hints with each other.

<img src="diagrams/hld-01-architecture.svg" alt="An application and N worker nodes use the same provider library. Each node runs the Duroxide runtime above the provider. The provider writes batches and conditional writes to the Work container, pulls its change feed, and keeps leases in the Leases container." width="560">

The application submits work to Cosmos DB, not to a node. If no node runs, requests wait in storage. Nodes are peers. Any node can rebuild its in-memory state from the two containers.

| Component | Responsibility |
|---|---|
| Duroxide client and runtime | Unchanged. The runtime's dispatchers call fetch, ack, renew and abandon on the provider. |
| Partition manager | Acquires, renews and balances this node's feed-range leases. |
| Change feed readers | Poll the changes of each leased range. Save the feed position in the lease. |
| Ready queues and timer queue | In-memory references to fetchable items in the leased ranges. A cache of storage, never the authority. |
| Outbox relay | Delivers messages addressed to another logical partition. |
| History cache | Keeps recent history pages, so a warm turn reads none. |
| Peer channel | Sends item references to a node that can run them. |
| `Work` container | All durable orchestration state: history, both queues, locks and the outbox. |
| `Leases` container | Coordination state: feed-range leases, session locks and the node registry. |

The document uses these terms:

| Term | Meaning |
|---|---|
| Node | One process that runs the Duroxide runtime and the provider. It hosts several worker slots. |
| Turn | One step of an orchestration: fetch its messages, replay, then ack the result. |
| Tree | The instances that share one partition key: an orchestration and its descendants with generated IDs. A child with a caller-chosen ID starts a new tree. |
| Logical partition | All documents that share one partition-key value. A transactional batch cannot leave it. |
| Feed range | A contiguous range of partition-key hashes, and the unit of change-feed reading. Cosmos DB splits ranges as data grows. |
| Lease | Exclusive ownership that expires unless the owner renews it. Duroxide's API calls its leases locks. |
| Lease owner | The node that currently holds the lease of a feed range. |
| Reference | The partition key, document ID and last-seen ETag of one queue item. |

Clients and nodes sign in with Microsoft Entra identities. A client needs the `Work` container only. A node also needs the `Leases` container and an authenticated peer channel. One database serves one trusted application, because partition keys do not isolate tenants.

Readers who know the Durable Task Azure Storage backend will recognize the lease idea. That backend leases control-queue partitions to workers. Here a lease controls only who discovers work. State and locks stay in Cosmos DB.

## 3. Data model and placement

The `Work` container uses the partition key `/pk`. The value is a pure function of the instance ID: `tree:` plus the ID's text before the first `::sub::`. An ID without that marker is used whole.

Duroxide generates child IDs of the form `<parent>::sub::<n>` and rejects that marker in root IDs. A root and its descendants with generated IDs therefore share the root's key. Placement needs no lookup and no index.

| Instance ID | Kind | Partition key |
|---|---|---|
| `order-42` | Root, started by a client | `tree:order-42` |
| `order-42::sub::4` | Sub-orchestration with a generated ID | `tree:order-42` |
| `order-42::sub::4::sub::2` | Sub-orchestration of that child | `tree:order-42` |
| `audit-9` | Detached orchestration, started by `order-42` | `tree:audit-9` |
| `shipment-8` | Sub-orchestration of `order-42` with a caller-chosen ID | `tree:shipment-8` |

A sub-orchestration with a caller-chosen ID is placed by its own ID, so it forms its own tree. It exchanges start, completion and cancellation with its parent through the outbox (section 6). The rule compares partition keys. A chosen ID that starts with the parent's root ID and `::sub::` has the parent's partition key, so that child is co-located. The caller thereby chooses. A generated ID gives co-location and an atomic exchange. A chosen ID gives a partition that scales on its own.

A sender compares partition keys. Equal keys mean one batch. Different keys mean the outbox.

<img src="diagrams/hld-02-data-model.svg" alt="The Work container holds one logical partition per tree. The partition tree:order-42 holds instance headers, history pages, the orchestrator queue, the worker queue, the outbox and stream records. The detached orchestration audit-9 has its own partition. The Leases container holds feed-range leases, session locks and the node registry." width="560">

| Document | Purpose | Lifetime |
|---|---|---|
| Instance header | The instance lock, status, current execution and history version. | Created by the first fetch. Updated by every turn. |
| History page | The events that one turn appended, in order. | Written once. |
| Orchestrator message | One item of an instance's orchestrator queue, with a visible-at time. | Deleted by the turn that consumes it. |
| Work item | One activity request with session ID, tag, visible-at time, lock and attempt count. | Deleted when the activity completes. |
| Key-value entry | One key of an instance's key-value state. | Updated in place. |
| Outbox message | A message for an instance in another logical partition, with its sequence number. | Deleted after delivery. |
| Stream record | The highest sequence number that one receiver got from one sender. The receiver uses it to reject duplicates. | Expires 30 days after its last write. |

**The queues are documents, not a service.** Enqueue is an insert in the same batch as the state change that caused it. Dequeue is peek-lock on the document, then a delete in the ack batch. An enqueue never writes the instance header, so it cannot disturb a lock.

**The header is the lock target.** The first fetch for a new instance creates its header as a lock record. The first ack adds the instance metadata. Until then, status reads report that the instance does not exist.

The `Leases` container holds no orchestration state. A separate container keeps lease renewals out of the `Work` change feed.

## 4. The single-partition path

Most provider calls touch one logical partition. Activities, timers, external events, continue-as-new, key-value updates and sub-orchestrations with generated IDs all stay inside the tree.

**Peek-lock maps onto optimistic concurrency.**

1. **Lock.** A conditional write puts a lock token, an expiry and the attempt count on the document. It succeeds only if the document's ETag is unchanged. It returns the new ETag.
2. **Run.** The runtime executes the turn or the activity. No database transaction is open.
3. **Ack.** One transactional batch applies every change. Its write to the locked document carries `If-Match` with that ETag.

For writes to Cosmos DB, the ETag acts as the fencing token. If another worker locked the document after an expiry, the ETag differs and the whole batch fails. The provider also rejects a call that it sees after the expiry. If nobody took the lock, a call already in flight can still commit. That is safe, because no other worker ran the item. Renewal is another conditional write. The provider keeps the current ETag for each lock token it issued.

Lock and lease expiry uses each node's clock, as in the PostgreSQL provider. Clock skew can cause an early takeover, never a double commit. The ETag check rejects the earlier holder's write.

The trace below follows one activity call. `order-42` asks the warehouse to reserve a lamp.

<img src="diagrams/hld-03-activity-sequence.svg" alt="Sequence for one activity call inside the partition tree:order-42. The orchestration dispatcher locks the instance and acks the turn in one batch. The work dispatcher locks the work item, runs the activity and acks in one batch. The orchestration dispatcher locks the instance again and acks the next turn." width="560">

1. The orchestration dispatcher locks the instance header. It reads the instance's due messages and any history pages missing from the cache.
2. The turn runs and acks in one batch. The batch deletes the consumed message, adds a history page, adds the work item and updates the header. The header update releases the lock.
3. The work dispatcher locks the work item. The activity calls the warehouse.
4. The activity acks in one batch. The batch deletes the work item and inserts the completion into the orchestrator queue.
5. The orchestration dispatcher locks the instance again.
6. The next turn records the result and acks in one batch.

A sub-orchestration with a generated ID follows the same pattern. The parent's batch inserts the child's start message. The child's final batch inserts the completion for the parent. A timer is an orchestrator message with a future visible-at time.

Four contract rules follow from this mapping:

- **Late arrivals stay queued.** The ack deletes only the messages that the fetch returned.
- **Activities are at-least-once.** A lost lock causes redelivery, so an activity must tolerate a second run.
- **A repeated ack fails.** The work item is gone, so the provider enqueues no second completion.
- **Cancellation deletes the work item.** The cancelling turn's batch removes it. The worker's later renewal or ack fails, and the runtime treats that as a cancellation. If the item is already gone, the provider drops that delete and submits the batch again.

## 5. Work discovery and dispatch

Worker slots never query Cosmos DB for work. Each feed range has one lease owner. The owner tracks the range's pending work in memory and dispatches it.

**Feed-range leases.** The `Leases` container holds one lease document per feed range. It stores the owner node, an expiry and the change-feed position. Cosmos DB's change feed processor uses the same scheme. That library exists only for .NET and Java, so the provider implements the scheme on the pull model. A node takes leases once its runtime asks for work. A client-only process takes none.

<img src="diagrams/hld-04-work-discovery.svg" alt="Inside a node, four sources feed the in-memory ready queues: the node's own commits, hints from peers, the change feed of leased ranges and the timer queue. A fetch call takes the oldest reference. If the node can run the item, it locks the item in Cosmos DB and returns it to the runtime. Otherwise it forwards the reference to a peer." width="560">

Four inputs feed the ready queues:

1. **Own commits.** After a batch commits, the node queues the new items in process.
2. **Hints from peers.** A node that writes into another owner's range sends that owner a reference.
3. **Change feed.** The owner polls the feed of each leased range. The feed reports every changed document, including writes from clients.
4. **Timer queue.** The owner holds near-term due times in memory: timers, delayed items and lock expiries. It queues each item when it falls due.

The feed and the hints are notifications. A node acts on the stored document, never on the notification alone.

**Range scan.** The scan makes discovery complete. A lease owner queries its range when it acquires the lease, and then once per scan period. The query returns every pending queue item that is overdue or due within the next period. It also returns expired locks and undelivered outbox messages. An item that the four inputs missed is found by a later scan.

**Visibility between processes.** Work that another process writes becomes fetchable when the lease owner next reads the feed or receives a hint. The poll interval and the scan period are scheduling targets, not hard bounds.

**Dispatch.** A fetch call from the runtime does the following:

1. Take the next eligible reference, ordered by visible-at time. If none exists, wait in memory until the poll timeout.
2. Lock the item in Cosmos DB with a conditional write.
3. On a conflict, read the document again. If it is gone, discard the reference. If it is locked, retry when the lock is released or expires.

**Forwarding.** The lease owner cannot always run an item. The tag filter may not match, another node may own the session, or all slots may be busy. The owner then sends the reference to an eligible node over the peer channel. That node locks the item in Cosmos DB as usual. If a hint is lost, the owner offers the item again after a timeout.

**A lease controls discovery, never correctness.** After an expiry, two nodes can both act as the owner of a range for a short time. Both may queue the same item. The conditional lock write admits one of them.

Nodes balance leases without a coordinator:

<img src="diagrams/hld-05-lease-balancing.svg" alt="Six feed ranges. Before, node A leases ranges 0 to 2 and node B leases ranges 3 to 5. After node C joins, C leases range 2 and range 5. A keeps ranges 0 and 1. B keeps ranges 3 and 4." width="560">

1. A node first takes leases that are unowned or expired.
2. Otherwise it takes one lease from the node that holds the most. It does so only if that node holds at least two more.
3. Each transfer is a conditional write on the lease's ETag. The previous owner's next renewal fails, and it stops reading that range.
4. The new owner runs the range scan, then resumes the change feed from the saved position.

When Cosmos DB splits a feed range, the provider replaces the parent lease with one lease per child range.

## 6. Cross-partition messaging

Two cases send a message to another logical partition. A detached start creates a new root. A sub-orchestration with a caller-chosen ID exchanges start, completion and cancellation with its parent.

A batch cannot span both partitions. The provider uses the transactional outbox pattern with an idempotent receiver. The example is `order-42` starting `audit-9`.

<img src="diagrams/hld-06-outbox.svg" alt="Outbox sequence. The turn batch in tree:order-42 writes history and an outbox message. The relay delivers it to tree:audit-9 in one batch that creates the start message and advances a stream record. The relay then deletes the outbox message. A retry repeats the delivery, finds the sequence number in the stream record, and counts as delivered." width="560">

1. **Commit.** The turn's batch writes an outbox message beside the history. The message carries the sender's ID, the sender's incarnation and a sequence number, fixed at commit.
2. **Deliver.** One batch in the destination partition inserts the orchestrator message and advances the stream record of that sender to the sequence number.
3. **Confirm.** The relay deletes the outbox message.
4. **Retry.** After a crash or a lost reply, step 2 runs again. The relay reads the stream record first. If it already holds that sequence number, the message arrived, and the relay continues with step 3.

A **stream** is the messages from one incarnation of one sender to one receiver. The receiver keeps one stream record per stream. This is the sender ID, epoch and sequence number scheme of an idempotent producer.

**The ack delivers first.** The node that committed the turn acts as the first relay. It runs steps 2 and 3 before the ack returns, unless an earlier message for that destination is still pending. In the normal path the destination is therefore fetchable when the ack returns. If that attempt fails, the ack still succeeds, because the turn is committed. The outbox relay on the range's lease owner then retries. It finds pending messages through the change feed and the range scan.

**Order.** Each outbox message has a sequence number from its emitting instance. Every delivery path sends the messages for one destination in that order. It sends a message only after all earlier ones for that destination are delivered. A cancellation therefore never overtakes its start.

**ID collisions.** Two parents can choose the same child ID. Both start messages reach the same orchestrator queue, as they do in the SQL providers. Collision handling stays in the Duroxide runtime. The provider needs no name reservation.

**Links and deletion.** The parent's partition keeps a link to each child in another partition. Tree listing and cascading deletion follow these links. Deleting a tree delivers its pending messages for instances outside the tree. It drops the messages for its own members and closes their streams, so that a late delivery cannot create a deleted child again.

**Guarantee.** An outbox message stays until it is delivered, so delivery is at-least-once. The stream record makes the receiver idempotent, so each message is enqueued once. The Duroxide runtime relies on that for child starts. The source commit and the destination write are not simultaneous.

**Limit.** An outbox delivers messages. It cannot provide mutual exclusion across partitions. Session affinity therefore uses its own lock (section 7).

## 7. Session affinity

A session routes activities to one worker identity. Every activity that names the same session ID goes to the session's current owner. Duroxide records the owner ID in a **session lock** with an expiry. Worker slots that share the owner ID can run the session's activities concurrently. A session gives affinity, not serialization.

The session ID is global. Orchestrations in different trees can name the same session.

**The problem.** Each work item lives in its tree's partition. The session lock belongs to no single tree, so one batch cannot write both. The SQL providers check the session and lock the item in one transaction.

**The design.** The session lock is one document per session ID in the `Leases` container. A node locks the work item first. It then writes the session lock with a condition. It dispatches the item only if that write succeeds.

| | Session lock | Work-item lock |
|---|---|---|
| Stored in | `Leases` container, one document per session ID. | The work item, in its tree's partition. |
| Granted to | An owner ID. All worker slots of a node normally share it. | One fetch call, through its lock token. |
| Controls | Which owner can fetch new items of the session. | Who can complete this item. |
| Ends | At expiry. Each session fetch renews it. | At ack, abandon or expiry. |

Example: `order-42` and `order-71` both scan documents on session `scanner-7`. Their trees sit in feed ranges leased by nodes C and B. Node A owns the session.

<img src="diagrams/hld-07-session-affinity.svg" alt="Session scanner-7 is owned by node A. Its session lock is a document in the Leases container. Nodes C and B lease the feed ranges of tree:order-42 and tree:order-71. Each discovers a scan item through the change feed and forwards the reference to node A. Node A locks each item in its own tree partition, writes the session lock, then runs the items." width="560">

The numbers match the figure:

1. **Discover.** C and B each find a scan item in the change feed of a leased range.
2. **Route.** Each node reads the session lock, from its cache or with one point read. The lock names A's owner ID, so each node forwards the item reference to A.
3. **Work-item lock.** A locks each work item in its tree's partition.
4. **Session lock.** A writes the session lock with a condition on its ETag. The write renews the lock and records the activity time. If it succeeds, A dispatches the item to a worker slot.

If the write in step 4 fails, another owner holds the session. A releases the item without counting an attempt and forwards the reference to that owner.

Completion is unchanged. The ack is one batch in the tree's partition, and it does not touch the session lock.

**An unowned session.** If no valid session lock exists, the discovering node offers the reference to an eligible node. A node is eligible if its fetch call accepts sessions and its tag filter matches. That node locks the item, then creates or takes the session lock under its owner ID in step 4. If it loses a race, it releases the item and forwards the reference to the winner.

**Takeover.** In this example a session lock lasts 30 seconds and a work-item lock lasts 60 seconds.

1. **10:00:25.** A fetches scan item 7. It locks the item until 10:01:25. Its session-lock write extends the session lock to 10:00:55.
2. **10:00:27.** A stops.
3. **10:00:55.** The session lock expires.
4. **10:00:56.** C finds scan item 9 and reads the expired lock. B is eligible. B locks item 9, then takes the session lock with a conditional write on its ETag. B now owns the session and runs item 9.
5. **10:01:25.** A's lock on item 7 expires. The item is redelivered, and it goes to B.

Suppose A was only stalled. Its next session-lock write fails, because the ETag changed. A then dispatches no more items of the session. A can still ack item 7 before 10:01:25, because the work-item lock is independent.

**What the design guarantees.**

- **One recorded owner.** Every write to the session lock is conditional on its ETag. Storage never shows two owners.
- **No item starts under a lost session.** The session-lock write in step 4 is the commit point. At that moment the node holds both locks, as at the commit of the fetch transaction in the SQL providers.
- **At most one completion per work item.** The work-item lock alone decides who completes an item. An expired session lock never invalidates a held work-item lock. Duroxide's validation suite requires this.
- **A former owner can finish.** It completes the items that it dispatched before the takeover. The SQL providers allow the same.

**Crash between the two writes.** The item stays locked until its work-item lock expires. It is then redelivered, with one extra attempt counted. The SQL providers roll back the transaction instead.

**Decision (December 19, 2026): strict.** The session-lock write runs for each session item. The SQL providers also write the session row in every session fetch. The [session affinity comparison](02-session-affinity-comparison.md) shows this design beside SQLite, PostgreSQL and the lease-only alternative.

**Cost.** A session item costs one more conditional write than other items. The owner also renews the session lock while an item runs longer than the lock period. An expired lock document equals no lock. The runtime's cleanup call removes expired documents.

## 8. Locks and failure handling

The design has four kinds of time-bound ownership. Only the two item locks protect results.

| Ownership | Stored in | Controls | If it lapses |
|---|---|---|---|
| Feed-range lease | `Leases` container | Which node discovers and dispatches a range's work. | Another node takes over discovery. Item locks are unaffected. |
| Session lock | `Leases` container | Which owner fetches new items of a session. | The next owner takes new items. Running activities complete. |
| Instance lock | Instance header | Which dispatcher runs the next turn of an instance. | The late ack fails. Another dispatcher replays the turn. |
| Work-item lock | Work item | Which worker completes an activity. | The late ack fails. The item is redelivered. |

The next table lists each failure, the mechanism that keeps the result correct, and the recovery.

| Failure | What keeps the result correct | Recovery |
|---|---|---|
| A node stops before a turn's ack. | Nothing was committed. | The instance lock expires. Another dispatcher replays the turn. |
| A node stops after the ack, before outbox delivery. | The outbox message committed with the turn. | The relay delivers it. The stream record prevents a duplicate. |
| A worker stalls past its lock expiry. | The ETag check rejects its ack if another worker took the item. | The item is redelivered. The activity may run twice. |
| A feed-range lease owner stops. | Item locks do not depend on the lease. | Another node takes the lease, runs the range scan and resumes the feed. |
| Two nodes act as owner of one range. | Every lock is a conditional write. | The stale owner's next lease renewal fails. |
| A peer hint is lost. | The item stays in its queue. | The owner offers it again. The range scan is the backstop. |
| The change feed lags. | Own commits and hints bypass the feed. | Other writes wait for the next feed read. |
| Cosmos DB throttles a range. | Renewals and acks keep priority. | The node stops fetching new work in that range first. |

## 9. Provider operation map

| Provider call | Logical partitions | Storage operations |
|---|---|---|
| Enqueue for an orchestration (start, event, cancel) | 1 | One insert: the message. |
| Fetch orchestration item | 1 | One conditional write for the lock and one query for due messages. Uncached history pages add reads. |
| Ack orchestration item | 1, plus outbox destinations | One batch, then delivery of the turn's outbox messages. |
| Fetch work item | 1, plus the session lock for a session item | One conditional write. A session item adds one on the session lock. |
| Ack work item | 1 | One batch: delete the item, insert the completion. |
| Renew or abandon a lock | 1 | One conditional write. |
| Renew session locks | 1 per session | One conditional write per session with a running item. |
| Read status, history or key-value state | 1 | Point reads, or a query inside one partition. |
| Prune an instance | 1 | Batches inside the tree's partition. |
| Delete a tree | 1, plus linked children | Several batches. The operation is restartable but not atomic. |
| Delete several instances atomically | Many | Not atomic. See open decision 4. |

Deletion starts at the root's header. The provider replaces it with a tombstone, so status reads report no instance and an in-flight turn of the root fails. Further batches remove the tree's documents. After a crash, a repeated delete call finishes the work. A late activity ack can still add a document during deletion. Open decision 4 covers that gap.

## 10. Cost model

RU cost follows the number and size of the documents written. The table counts storage requests for the activity call from section 4. It assumes a warm history cache, no lock contention and no forwarding.

| Step | Conditional writes | Batches | Reads |
|---|---|---|---|
| Turn 1: fetch, then ack | 1 | 1 | One query for due messages. |
| Activity: fetch, then ack | 1 | 1 | None. The node already holds the item. |
| Turn 2: fetch, then ack | 1 | 1 | One query for due messages. |
| **Total** | **3** | **3** | **2 small queries** |

The six write requests change about ten small documents. Microsoft's examples put a 1 KB insert near 5 RU and a replace near 10 RU. One activity call then costs roughly 60 to 100 RU, before change-feed reads. A physical partition at 10,000 RU/s would sustain 100 to 160 calls per second. Both figures are estimates until measured. A session item adds one conditional write on the session lock.

The design reduces RU in six ways:

1. **No idle cost per worker.** A waiting worker waits in memory. Feed reads are shared per range, not repeated per worker.
2. **One document per turn of history.** A turn appends one history page, not one document per event.
3. **Warm history.** The cache is checked against the header's history version. A warm turn reads no history. The provider still returns the complete history to Duroxide.
4. **Small mutable documents.** A lock write replaces the whole document, so headers and work items stay small. A large input or result is written once, in a separate payload document.
5. **Narrow indexing.** Only scheduling fields are indexed: visible-at time, document type, session and tag.
6. **Point operations.** A reference carries the partition key and the ID, so most reads are point reads.

The proposed consistency level is **Session**. This Cosmos DB read setting is unrelated to Duroxide sessions. Every lock is a conditional write, so a stale read can never grant ownership. A hint carries the writer's session token, so the receiver can read the new document.

Measure four things first: RU per activity call, change-feed RU at high write rates, range-scan RU, and renewal cost at high session counts. Compare total cost per million activity calls at equal 99th-percentile dispatch latency.

## 11. Scale and limits

| Dimension | Behaviour |
|---|---|
| More orchestration trees | Cosmos DB adds physical partitions. Each new feed range gets a lease. |
| More nodes | Leases rebalance. Extra nodes also take forwarded work, so nodes can outnumber feed ranges. |
| One tree | At most 20 GB and 10,000 RU/s. Continue-as-new and pruning bound its size. |
| One large child | A caller-chosen ID moves a sub-orchestration into its own partition. |
| One session | One owner at a time, by definition. |
| One turn | A batch holds 100 operations and 2 MB. A larger turn cannot commit yet (open decision 1). |

## 12. Decisions

**Decided.**

| Date | Decision |
|---|---|
| December 18, 2026 | Scale across trees. One tree stays in one logical partition. |
| December 19, 2026 | A sub-orchestration with a caller-chosen ID gets its own partition and uses the outbox. |
| December 19, 2026 | Session affinity is strict: item lock, then a conditional session-lock write, then dispatch. |

**Answered.** The lease management protocol, and how each storage operation proves ownership: see [leases and locks](11-leases-and-locks.md), section 7.

**Open.** Decisions 1 to 5 affect correctness or the provider contract. Decisions 6 to 8 affect cost and operations. Decision 2 is closed. The detailed specifications now propose a design for decisions 1, 3, 4 and 5. Each proposal needs a decision.

| # | Decision | Proposed direction |
|---|---|---|
| 1 | Turns above one batch | The first version keeps one batch and fails a larger turn. A fetch returns a bounded number of messages. A staged commit is not designed yet. |
| 2 | Strict session affinity | Closed on December 19, 2026: strict (section 7). |
| 3 | Visibility between processes | Work from another process waits for a hint, a feed read or a scan. [Work discovery](14-work-discovery.md) lists this as a deviation. Confirm that users and the validation suite accept the delay. |
| 4 | Atomic deletion | [Management and deletion](16-management-and-deletion.md) proposes tombstones first, then a purge that only rolls forward. The fence is atomic inside one partition, up to 100 instances. A late ack fails on the tombstone. Every stored document names its incarnation, so an old deletion cannot touch a new instance with the same ID. |
| 5 | Retention of the receiver's record | [Cross-partition messaging](15-cross-partition-messaging.md) proposes one stream record per sender and receiver, kept 30 days after its last write. It needs no confirmation write. It assumes that no request is applied more than 30 days late. |
| 6 | Peer channel transport | Direct RPC between nodes costs no RU but needs network reachability. A per-node mailbox document costs about one write per forwarded item. Propose direct RPC. |
| 7 | Change-feed and scan cost | Feed reads grow with write volume, including lock writes. Measure both. The fallback is hints plus the range scan, without the feed. |
| 8 | Session bookkeeping | Duroxide updates a session's last-activity time on fetch, renewal and ack. The fetch write records it. Propose that ack and renewal times ride on the next session-lock write. |

## 13. Alternatives considered

| Alternative | Why it was not chosen |
|---|---|
| A partition key per instance | Every sub-orchestration start and completion would cross partitions. |
| Co-locating caller-chosen child IDs with the parent | It needs a global ID index. It also needs a reservation protocol that survives a failed parent turn. |
| One shared queue container polled by all workers | Polling cost grows with workers and partitions. The ack would no longer commit with the history. |
| Lease-only session affinity | It saves one write for each session item. A stalled former owner could then start an item after a takeover. |
| Session-bound work items stored under the session's key | Each activity would need two outbox deliveries. Cancellation by the parent would become asynchronous. |
| Cosmos DB distributed transactions | The feature is in preview, has no SLA and is limited to a preview .NET SDK. |
| An external broker for the queues | It adds a second billed service. It still needs an outbox to stay consistent with the history. |

## Source references

The Cosmos DB provider is a proposal. The SQLite and PostgreSQL providers establish the behaviour to preserve. Duroxide links are pinned to commit `5d9d53bb` (0.3.0). PostgreSQL links are pinned to `e54e7cdf` (0.2.0).

| Design constraint | Source |
|---|---|
| Provider contract | [Orchestration item and history](https://github.com/microsoft/duroxide/blob/5d9d53bb38c51bf2174a4ae8387016c55399703d/src/providers/mod.rs#L227-L253) · [Turn ack](https://github.com/microsoft/duroxide/blob/5d9d53bb38c51bf2174a4ae8387016c55399703d/src/providers/mod.rs#L1287-L1384) · [Work-item fetch and ack](https://github.com/microsoft/duroxide/blob/5d9d53bb38c51bf2174a4ae8387016c55399703d/src/providers/mod.rs#L1730-L1850) |
| Sessions | [Session fetch rules](https://github.com/microsoft/duroxide/blob/5d9d53bb38c51bf2174a4ae8387016c55399703d/src/providers/mod.rs#L207-L225) · [Session lock renewal and cleanup](https://github.com/microsoft/duroxide/blob/5d9d53bb38c51bf2174a4ae8387016c55399703d/src/providers/mod.rs#L1919-L1962) · [Session lock expires first](https://github.com/microsoft/duroxide/blob/5d9d53bb38c51bf2174a4ae8387016c55399703d/src/provider_validation/sessions.rs#L1503-L1545) |
| Instance IDs | [Generated child IDs and the reserved marker](https://github.com/microsoft/duroxide/blob/5d9d53bb38c51bf2174a4ae8387016c55399703d/src/lib.rs#L899-L932) · [ID collision handled by the runtime](https://github.com/microsoft/duroxide/blob/5d9d53bb38c51bf2174a4ae8387016c55399703d/src/runtime/dispatchers/orchestration.rs#L1532-L1600) · [Collision scenario](https://github.com/microsoft/duroxide/blob/5d9d53bb38c51bf2174a4ae8387016c55399703d/tests/scenarios/suborch_id_collision.rs#L261-L320) |
| Queues and visibility | [Work emitted by a turn](https://github.com/microsoft/duroxide/blob/5d9d53bb38c51bf2174a4ae8387016c55399703d/src/runtime/execution.rs#L157-L409) · [No instance on enqueue](https://github.com/microsoft/duroxide/blob/5d9d53bb38c51bf2174a4ae8387016c55399703d/src/provider_validation/instance_creation.rs#L104-L166) · [Child fetch right after the parent ack](https://github.com/microsoft/duroxide/blob/5d9d53bb38c51bf2174a4ae8387016c55399703d/src/provider_validation/instance_creation.rs#L260-L325) |
| Cancellation and deletion | [Cancellation](https://github.com/microsoft/duroxide/blob/5d9d53bb38c51bf2174a4ae8387016c55399703d/src/provider_validation/cancellation.rs#L865-L941) · [Atomic deletion contract](https://github.com/microsoft/duroxide/blob/5d9d53bb38c51bf2174a4ae8387016c55399703d/src/providers/mod.rs#L2557-L2610) · [Deletion across roots](https://github.com/microsoft/duroxide/blob/5d9d53bb38c51bf2174a4ae8387016c55399703d/src/provider_validation/deletion.rs#L817-L960) |
| Existing providers | [SQLite turn transaction](https://github.com/microsoft/duroxide/blob/5d9d53bb38c51bf2174a4ae8387016c55399703d/src/providers/sqlite.rs#L1154-L1651) · [PostgreSQL adapter](https://github.com/microsoft/duroxide-pg/blob/e54e7cdf62a38a0740c62e336207702777783635/src/provider.rs#L1347-L1493) · [PostgreSQL function](https://github.com/microsoft/duroxide-pg/blob/e54e7cdf62a38a0740c62e336207702777783635/migrations/0027_continue_as_new_completed_at.sql#L55-L308) |

Microsoft Learn pages were reviewed on December 18 and 19, 2026 PST.

| Topic | Microsoft documentation |
|---|---|
| Data placement | [Partitioning](https://learn.microsoft.com/en-us/azure/cosmos-db/partitioning) · [Transactional batches](https://learn.microsoft.com/en-us/azure/cosmos-db/transactional-batch) · [Distributed transaction preview](https://learn.microsoft.com/en-us/azure/cosmos-db/how-to-configure-and-use-distributed-transactions) |
| Discovery | [Change feed](https://learn.microsoft.com/en-us/azure/cosmos-db/change-feed) · [Pull model and feed ranges](https://learn.microsoft.com/en-us/azure/cosmos-db/change-feed-pull-model) · [Change feed processor leases](https://learn.microsoft.com/en-us/azure/cosmos-db/change-feed-processor) |
| Messaging | [Transactional outbox on Cosmos DB](https://learn.microsoft.com/en-us/azure/architecture/databases/guide/transactional-out-box-cosmos) |
| Correctness and access | [Optimistic concurrency](https://learn.microsoft.com/en-us/azure/cosmos-db/database-transactions-optimistic-concurrency) · [Consistency levels](https://learn.microsoft.com/en-us/azure/cosmos-db/consistency-levels) · [Identity and roles](https://learn.microsoft.com/en-us/azure/cosmos-db/how-to-connect-role-based-access-control) |
| Cost | [Request units by item size](https://learn.microsoft.com/en-us/azure/cosmos-db/understand-request-unit-consumption) · [Read and write cost](https://learn.microsoft.com/en-us/azure/cosmos-db/optimize-cost-reads-writes) · [Autoscale billing](https://learn.microsoft.com/en-us/azure/cosmos-db/autoscale-faq) |
| Prior art | [Durable Task Azure Storage backend](https://learn.microsoft.com/en-us/azure/durable-task/durable-functions/durable-functions-azure-storage-provider) |
