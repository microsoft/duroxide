# Cross-partition messaging

**Detailed specification 15 · Duroxide provider for Azure Cosmos DB · Draft 2 (December 19, 2026)**

A turn cannot insert a message in another logical partition as part of its commit. It commits an outbox entry instead. A relay sends entries in order and updates one delivery record per stream in the same batch as the destination effect.

Related specifications: [data model](10-data-model.md), [leases and locks](11-leases-and-locks.md), [orchestration turn](12-orchestration-turn.md), [activities](13-activities-and-sessions.md), [work discovery](14-work-discovery.md), [management and deletion](16-management-and-deletion.md) and [failure model](17-invariants-and-failure-model.md).

## 1. Scope

All three paths use the same delivery algorithm.

| Call or task | Purpose here |
|---|---|
| `ack_orchestration_item` (ack) | Plan outputs in 12 §3.4 and attempt immediate delivery. |
| Background relay | Recover pending outputs. |
| Deletion | Serve the outbox step of 16 §3.7. |

### 1.1 Placement and routing

Let `S` be the source instance ID, `I` its incarnation and `D` the destination instance ID. Write `source_pk = partition_key(S)` and `dest_pk = partition_key(D)`. Use 10 §2, not the parent relationship, to compute them.

| Input | Destination | Path |
|---|---|---|
| `ActivityExecute` in `worker_items` | The scheduling instance | Activity in `source_pk`, under 13. Never an outbox item. |
| `SubOrchCompleted`, `SubOrchFailed` | `parent_instance` | Compare partition keys. |
| Other `orchestrator_items` except `ActivityExecute` | `instance` | Compare partition keys. |
| `ActivityExecute` in `orchestrator_items` | Invalid | Permanent error before commit. |
| Direct `enqueue_for_orchestrator` | As in 12 §3.1 | Write directly to `dest_pk`. No source turn. |
| Direct child registration | Parent ID | Internal `link` output, only for a non-co-located parent. |

Equal keys mean a co-located `orch_msg`; different keys require `outbox`. Both `order-42::sub::4` and `order-42::sub::custom` share `tree:order-42`. Placement alone says nothing about ancestry.

## 2. Stored state

All requests use the `Work` container. One stream is the tuple `(S, I, D)`. A delivery record belongs to this stream, not to the current incarnation of `D`.

| Document | Partition | Role |
|---|---|---|
| Source `instance` | `source_pk` | Supplies `incarnation`, `next_emit_seq` and the instance lock ETag. |
| `outbox` | `source_pk` | Immutable output waiting for confirmation. No `ttl`. |
| `delivery` | `dest_pk` | Highest accepted sequence, last inserted queue ID and closure flag for this stream. |
| `orch_msg` | `dest_pk` | Original `WorkItem` plus addressing and visibility information. |
| `child_link` | Parent's partition | Records a non-co-located child under the parent's incarnation. |

### 2.1 Identity and initial values

Use the ID encoding in 10 §3. `key` can shorten a long string. Retain the original IDs in the fields and compare them on reads. Do not parse an encoded key to recover a name.

| Identity | Address or meaning |
|---|---|
| Source output | `outbox\|<key(S)>\|<I>\|<seq, 12 digits>` |
| Delivery record | `delivery\|<key(S)>\|<I>\|<key(D)>` |
| Destination input | `orch_msg\|<key(D)>\|<enqueue_id>` |
| Parent edge | `child_link\|<key(parent_instance_id)>\|<parent_incarnation>\|<key(child_instance_id)>` |

The source starts `next_emit_seq` at 1. It spends a number on every emitted orchestration message, including co-located ones. A different destination also consumes a number. Sequence numbers are increasing but need not be consecutive within a stream.

For a missing delivery record use `last_seq = 0`, `last_enqueue_id = null` and `closed = false` in memory. Do not write a separate initial record. A close before first delivery uses those initial cursor values with `closed = true`. A registration can advance `last_seq` without changing `last_enqueue_id`.

Recreating `S` yields a fresh UUID and a new sequence space. Never compare sequence numbers across incarnations.

### 2.2 Parent and child registration

The parent's turn knows the intended child before the child has an instance header. A client can also enqueue a child start without any parent turn. Only the latter path needs registration from the child.

| Start | Writer of the link | Durable evidence before registration |
|---|---|---|
| Co-located child | None. Management uses local parent fields. | Local start in the parent's batch, or a direct message. |
| Remote child from the parent | Parent upserts the link in its turn batch. | The link commits with the outbox start. |
| Direct remote child from a client | First materializing ack emits `link`. The relay writes the parent-side link. | The child and registration intent commit together. |
| Detached start | None | No parent relationship |

For a parent-emitted child start, `parent_instance` equals `S`. At first materialization use the parent binding from 12 §3.4. Only `metadata.parent_instance_id = Some(parent)` can establish ancestry. A rejected competing start cannot supply it. A parent-bound remote start already has its link.

For a remote parent with a null parent incarnation, prepend one registration to the child's ordinary outputs at first materialization. Set `kind = "link"`, `item = null`, source to the child pair and destination to `parent`. Never register a root or detached start. Later acks preserve the binding without registering again.

### 2.3 Message bindings

Keep runtime correlation fields unchanged. `parent_execution_id` and `parent_id` select a scheduling execution and event. They do not identify a storage incarnation.

| Message origin | `dest_incarnation` | Other binding |
|---|---|---|
| Client, including a client-submitted start | Null | No source pair. `from_parent = false`. |
| Start from another instance, including detached start | Null | Actual source pair. `from_parent = false`. |
| Activity completion or failure from 13 | Scheduling `work_item` incarnation | Not an outbox send. |
| Turn's timer, `ContinueAsNew` wake or other non-start output to itself | `I` | No other instance is the source. |
| Completion or failure to the child's recorded parent | Child header's `parent_incarnation` | Child source pair. Preserve the runtime's parent correlation. |
| `WorkItem::CancelInstance` in `orchestrator_items` with `instance != S` | Null | Parent source pair and `from_parent = true`. With `instance == S` use the self-output rule and `from_parent = false`. |
| Other turn output to another name | Null unless a binding above applies | Actual source pair. `from_parent = false`. |

For `SubOrchFailed`, compare the matching start's `(parent_instance, source_incarnation)` with the merged header's `(parent_instance_id, parent_incarnation)`. IDs must match. If both incarnations are non-null, they must also match. If either is null, compare IDs only.

On a match use the recorded parent row above. Otherwise set `dest_incarnation` to the colliding start's `source_incarnation`, including null. For example, a start from `(P, J)` against recorded `(P, I)` routes the failure to `J`, not `I`. Never infer an incarnation from the current owner of a reused name.

Set `source_instance_id` and `source_incarnation` on every message from another instance, including co-located messages. Only outbox delivery sets `source_seq`. A delivery copies the binding values fixed at emission. Do not recompute them from destination metadata on retry.

## 3. Algorithms

The two partitions have distinct session tokens and can fail independently.

| Request convention | Meaning |
|---|---|
| Source read | Point read or query on `source_pk`, no condition. |
| Destination read | Point read or query on `dest_pk`, no condition. |
| Create | Create-only. A conflict does not replace an existing document. |
| Replace | Full document with `If-Match` on the ETag just read or cached for that document. |
| Transactional batch | One partition key, at most 100 operations and 2 MB encoded. No patch or distributed transaction. |

Use Session consistency on every request. Carry the latest applicable token for that partition, including through continuations. Merge returned tokens before publishing references. Never treat a peer hint, a lease or a timeout as evidence of a write.

### 3.1 Plan outputs in the source turn

Return a plan to 12 §3.4 without independent writes. Use the locked header, merged parent fields, original outputs and ack `op_id`.

For each `SubOrchFailed`, use the inputs loaded by 12 §3.4 even when the parent IDs agree. In queue order find the first `StartOrchestration` matching `(parent_instance, parent_execution_id, parent_id)`. If found, apply the pair test in §2.3. Without a matching start, route an ordinary failure to the recorded parent only if the ID matches. Otherwise reject invalid correlation. A missing locked input follows 12 §3.4 instead.

1. Copy `I` and `next_emit_seq` from the locked header.
2. Save the initial cursor as `turn_first_seq`.
3. Prepend any internal registration required by §2.2 to the planning list.
4. Visit `orchestrator_items` in supplied order after that registration.
5. For each output allocate the current cursor as `seq`.
6. Advance the cursor by one without wrapping.
7. Resolve `D` and `dest_pk` using §1.1.
8. Apply §2.3 to determine the binding fields.
9. Set `visible_at_ms` to `fire_at_ms` for a turn's `TimerFired`, otherwise to the source node's current time.
10. Add the operations below to the source plan.
11. Preflight the plan and destination requests as specified below.
12. Return the final cursor as the new `next_emit_seq` with the plan.

An internal registration spends a sequence number like any remote output. It has no user-visible timer. Its visibility field records the emission time. Reject an unrepresentable sequence or timestamp permanently, rather than changing the ID on retry.

| Position in 12 §3.4 | Operation on `source_pk` | Condition |
|---|---|---|
| First operation of the whole batch | Include the cursor in the existing header replacement. Do not add another header write. | `If-Match` on the instance lock ETag |
| Local messages | Create one `orch_msg` per co-located output with a fresh ordered `enqueue_id` and the call's `op_id`. | Create-only |
| Remote outputs | Create one immutable `outbox` with the identity in §2.1 for each remote output. | Create-only |
| Remote child starts | Upsert one `child_link` per distinct parent-incarnation and child pair. | None, under the header condition |

The link carries both IDs, `parent_incarnation`, `child_pk` and `created_at_ms`. Coalesce repeated edges, not repeated start messages. Serialize each ordinary `outbox` with `kind = "message"`, the exact `item`, source pair, `seq`, destination, visibility and bindings. Do not derive an output ID by inspecting history or by assuming the runtime supplies a detached scheduling ID.

#### Size admission

Check the bytes of each proposed request, not the sum of user input lengths. The source and destination encode different documents. A source that can accept an outbox entry may still produce an unsendable destination batch.

1. Encode every source document with its final ID, partition key and serialized payload.
2. Encode the complete source batch as required by 12 §3.4.
3. For each remote output construct both the first-delivery and subsequent-delivery batch shapes of §3.2.
4. Substitute maximum encoded lengths for generated IDs, timestamps, revisions and operation conditions.
5. Include repeated names, escaped values, operation headers and framing.
6. For registration include a maximum-size parent header replacement, its condition and the largest legal link.
7. Check each document, operation count and request size separately.
8. Check every local and destination `orch_msg` against 12 §2, including maximum visibility and the stricter start limit.

| Failure before source commit | Result |
|---|---|
| Source or destination exceeds a document, ID, operation or byte limit | Permanent `ProviderError` on the ack. Submit no source batch. |
| No reliable encoded upper bound for the configured SDK | Do not admit the affected request shape. Verify the encoder before enabling it, as in §10. |
| Serialization failure or invalid routing fields | Permanent error. Do not truncate the message or silently discard the output. |

Count full replacements, not a fixed overhead. Check registration and ordinary outputs separately. Recheck actual bytes and 12 §2 at delivery.

#### Source commit result

Reserve the local stream flags under §3.4 before sending the source batch. Failure rolls back the cursor, entries and links. After reply loss reconcile `last_op_id` under 12 §3.9 before immediate delivery.

### 3.2 Deliver one stream head

| Caller | Procedure | Source check at step 5 |
|---|---|---|
| Relay | Follow all steps for immediate or background delivery. | Require an active source. Leave a tombstoned source's outbox to deletion. |
| Deletion drain | Follow the same steps for external destinations under [16 §3.7](16-management-and-deletion.md). | Require a tombstone with the `delete_id` this deletion holds. Otherwise stop without sending or confirming. |

The input `m` is the lowest outstanding sequence for its stream. Select it under §3.4, §3.5 or 16 §3.7.
Both callers use the paired source read and the five-minute monotonic-clock check below. For a deletion drain, return unresolved work to 16 §3.7 instead of scheduling a relay under §3.5. This also applies during confirmation.

#### Validate the source and read the delivery record

1. Read the source header and exact `outbox` together in `source_pk` using two unconditional reads in one transactional batch.
2. On absence restart source selection without sending.
3. Verify the header incarnation, full output ID, destination, kind and payload against `m`.
4. On mismatch stop this attempt under §3.5.
5. Apply the caller's source check above to the paired read.
6. Read `delivery` by stream ID in `dest_pk` or use a fresh cached observation.
7. Verify the stream tuple before applying this table.

Check a monotonic clock immediately before each delivery batch send, including retries. Measure each age from the start of its read. Both the paired source read and the stream read must be at most five minutes old. This includes cached absence of `delivery`. If either age is unknown or too old, repeat the reads and rebuild the decision. Never send from an older cached value or absence.

| Observation | Action |
|---|---|
| `closed = true` | Do not insert. Confirm under §3.3 as suppressed. |
| Open and `m.seq <= last_seq` | Do not insert. Perform the hand-off for an already accepted message, then confirm. |
| Missing delivery record | Use initial values from §2.1 and plan a create. |
| Open and `m.seq > last_seq` | Plan a replace with the observed ETag. |
| Read error or invalid identity | Stop this attempt. Follow §3.5. Never confirm from an unverified read. |

Advance `last_seq = m.seq`, `closed = false`, `updated_at_ms = now_ms` and `ttl = 2592000` with the destination effect.

#### Ordinary message

1. Generate a fresh 26-character `enqueue_id` using 10 §3.
2. If `last_enqueue_id` exists, take the larger of the fresh ID and `successor(last_enqueue_id)`.
3. Save this result as the proposed `last_enqueue_id`.
4. Encode `orch_msg` with `instance_id = D`, that ID, the original `item`, its variant `kind` and original `visible_at_ms`.
5. Copy `source_instance_id`, `source_incarnation`, `dest_incarnation` and `from_parent` from the output.
6. Set `source_seq = m.seq` and `op_id` to the delivery attempt's operation UUID.
7. Submit the following transactional batch on `dest_pk`.

| Order | Operation | Condition |
|---|---|---|
| 1 | Create or replace `delivery` with the proposed cursor and queue ID. | Create-only if absent, otherwise `If-Match` on its ETag |
| 2 | Create `orch_msg\|<key(D)>\|<enqueue_id>`. | Create-only |

The successor is the next representable value of `last_enqueue_id` in the fixed-width ordering of 10 §3. Carry a suffix overflow into the time part. Never append a textual suffix or wrap to a smaller ID. If no successor exists, stop this stream and report the encoding limit.

This batch never touches the destination header. A locked turn keeps its membership.

#### Registration instead of a queue message

A `link` output uses `D` as the parent and `S` as the child. It consumes its position in the stream but leaves `last_enqueue_id` unchanged. Never enqueue a synthetic start, activity or completion for registration.

1. Point-read `instance|<key(D)>` in `dest_pk`.
2. For an absent or tombstoned parent choose the discard path at step 5.
3. If active, obtain the parent incarnation and header ETag.
4. Construct the `child_link` ID using the parent incarnation, not `I`.
5. Submit the applicable transactional batch on `dest_pk` below.

| Order | Active parent | Absent or tombstoned parent |
|---|---|---|
| 1 | Replace the complete parent header unchanged with `If-Match` on its ETag. | Create or replace `delivery` only, using the stream condition below. |
| 2 | Create or replace `delivery` with the new sequence. | No operation |
| 3 | Upsert `child_link` unconditionally with parent pair, child ID, `child_pk = source_pk` and creation time. | No operation |

The stream condition is create-only if missing, otherwise `If-Match` on its ETag. A failed parent condition rolls back everything. Replacement changes the parent's ETag but preserves its lock, membership and `last_op_id`. A parent turn follows the holder's 412 rule in 12 §3.9.

The discard path records the decision without creating a link. A stale absence under Session consistency can discard a legitimate registration. The parent can also change between collecting a tree and writing its deletion fence. Section 8 states the resulting visibility limits.

#### Resolve the batch

On a conflict discard the cached delivery record. On an unknown outcome repeat the destination read before making any decision. The new read can still be stale. Only a successful conditional write or a covering record permits progress.

| Result | Next action |
|---|---|
| Successful whole batch | Merge its destination session token and remember the committed record and ETag if available. Continue to hand-off. |
| 409 or 412 on the stream operation | Point-read `delivery` in `dest_pk` again. Repeat the decision table. |
| 409 on queue create | Read `delivery` again. If still eligible, regenerate the colliding queue ID above both prior candidates. |
| Parent 412 | Reread the stream first. If still eligible, repeat registration against the current parent. |
| 404 on replace | Reread the affected documents and stream. Never infer the prior outcome. |
| 408, 503, timeout or dropped connection | Read the stream again. If uncovered retry under the observed stream condition and source age rule. |
| 424 on another operation | Inspect the failing operation. Failed dependencies have no independent effect. |
| Indistinct failed batch | Read the stream again. If uncovered inspect the proposed queue ID or edge before rebuilding. |
| 429 or exhausted local budget | Yield to §3.5 without confirmation. |

Keep the operation UUID and proposed message ID through retransmission of the same request. A new plan after a proven collision can choose a new queue ID. If another relay advanced the stream, use that relay's stored result, not the losing proposal. The stream record supplies the evidence across nodes.

#### Hand-off after insertion or recognition

Merge the destination session token from the commit or verifying read before any lookup. For `link` or closure go directly to confirmation.

| Ordinary message | Reference lookup in `dest_pk` |
|---|---|
| Just inserted | Use the committed row. If its ETag is unavailable, point-read it. |
| `m.seq = last_seq` | Point-read the row at `last_enqueue_id`. |
| `m.seq < last_seq`, missing ID or lookup 404 | With the merged token run `SELECT TOP 1 * FROM c WHERE c.type = "orch_msg" AND c.instance_id = @d ORDER BY c.enqueue_id ASC` for `@d = D`. Follow empty pages to completion. |

Only with a row, pass its actual `pk`, `id`, `_etag`, `enqueue_id` and `visible_at_ms` to 14 §3.5 regardless of lease ownership. Hint the owner under 14 §3.8 with that reference and token. Never attribute a different row to `m`. Without a row send neither hand-off nor hint. Report lookup failures and rely on discovery. Never recreate an input. Confirm from the stream proof.

### 3.3 Confirm an outbox entry

Confirmation removes exactly one source document. Only a successful destination batch, a covering stream record or a closed stream authorizes this operation. A timeout, missing queue row or peer acknowledgement does not.

1. Retain the full immutable source ID from the selected entry, including `I`.
2. Point-delete that `outbox` ID in `source_pk` with no condition.
3. Apply the response table.

| Result | Meaning and action |
|---|---|
| 204 | This delete removed the output. Advance to the next head. |
| 404 | The exact ID is already absent. Advance to the next head. |
| Timeout, 408, 503 or lost connection | Repeat this same point delete while the proof is available. Otherwise recover by ordered selection. |
| 429 | Honor the response delay. Leave the stream at this head. |
| Other status, including an unexpected 412 | Do not advance. Diagnose and retry under §3.5. |

Only the point delete has this 404 rule. Do not batch deletes or rewrite `delivery` on confirmation.

### 3.4 Immediate relay before ack returns

The committing node attempts remote delivery after proof of the source commit. Propose a shared budget of 2,000 ms per ack across all streams, not per output. A slow destination cannot cause a second source commit.

#### Ordered source queries

Run both queries in `source_pk` without an ETag condition. `@s` and `@d` are raw instance IDs. Project `source_incarnation` and verify the full ID using §2.1. Keep only rows of `I` before any limit or ordering decision. Use the index policy in 10 §7.

| Name | Scope | Predicate | Order |
|---|---|---|---|
| Prior | `source_pk` | `c.type = "outbox" AND c.source_instance_id = @s AND c.seq < @turn_first_seq` | `c.seq ASC` |
| Head | `source_pk` | `c.type = "outbox" AND c.source_instance_id = @s AND c.dest_instance_id = @d` | `c.seq ASC` |

Prior needs only the source identity, sequence, ID and destination ID. Head returns the full first matching document. Follow continuations through empty pages and rows for other incarnations. Do not infer an empty result from a partial page or a failed query.

#### Immediate path

1. Before source submission, group remote outputs by stream in allocation order.
2. Atomically reserve each free local in-flight flag, deferring busy streams without taking their flags.
3. After commit proof perform 14 §3.5's token merge and local hand-off without scheduling these streams.
4. If `turn_first_seq > 1`, query Prior using at least the source commit's session token.
5. Mark streams with earlier pending rows as blocked.
6. While holding each eligible stream's flag, attempt §3.2 on its first output within budget.
7. After §3.3 confirms that output, advance to the next output of that stream.
8. Release this attempt's flags on every exit.
9. Hand only unresolved or blocked streams to §3.5 through 14 §3.5.
10. Return to the successful ack.

Skip this procedure without remote outputs. A feed or scan can merge references while a flag is held, never wake a competing local relay. Serialize release and hand-off locally. Preserve pending references from other turns, including behind a busy flag. On failed or unproved source commit release flags without publishing proposed rows. Discovery can recover committed rows.

| Condition | Decision |
|---|---|
| `turn_first_seq = 1` | No prior sequence can exist for this incarnation. Omit Prior. |
| Source token unavailable, or Prior fails or times out | Do not bypass the check. Leave all affected streams for ordered recovery. |
| Earlier unconfirmed output for this stream | Do not attempt the newer output. The background relay selects the earlier head. |
| No predecessor, but delivery or confirmation unresolved | Stop only this stream. Other eligible streams may continue. |
| Budget expires during a request | Stop new sends. The outstanding request may still commit. Recover by the same stream rule. |

Prior applies even if all previous emissions were local. The first turn still sends sequentially within a stream.

### 3.5 Background relay and recovery

Any node can process a reference from 14's discovery paths. Use its scans, not a separate schedule. Bound local stream entries containing the earliest sequence, source session token, in-flight flag and retry time.

1. Merge a reference by the full stream tuple, not by `D` alone.
2. Acquire the same local in-flight flag as §3.4 for an eligible stream.
3. Query Head with the latest applicable source session token, not a destination token.
4. If an observation lacks a usable token, refresh the exact source output by point read before relying on its order.
5. If that read supplies a newer token, repeat Head with that token.
6. If Head is empty, discard this scheduling entry unless another reference arrived during selection.
7. Otherwise select only the lowest unconfirmed sequence for that incarnation.
8. Apply §3.2 to the selected document.
9. Only after confirmation, repeat Head or yield for another eligible stream.
10. On failure set the next retry time by the table below.

Head must see at least the candidate's creation. A hint for sequence 9 says nothing about pending sequence 4.

Propose 16 concurrent streams per node. Release the flag on every exit. Rotate after confirmation. Never evict held flags. Specification 14 rediscovers evicted entries.

| Outcome after SDK handling | Relay action |
|---|---|
| 429 | Respect the returned delay on the affected partition. Yield the slot. |
| Transient transport, 408, 449 or 503 | Reconcile writes first. Retry with jitter, starting at 200 ms and doubling up to 30 seconds. |
| Competing 409 or 412 | Recheck the delivery record and source observation age. Yield after bounded contention rather than spinning. |
| Permanent 400, 403, 413, invalid encoding or mismatched identity | Report the stream, sequence, operation and status without user payloads. Retry every five minutes without skipping the head. |
| Repeated failure to establish a causal source read | Stop sends for that stream and refresh discovery. Never substitute an unverified sequence. |

Never truncate a payload, drop a source row or manually raise `last_seq`. Relay failures cannot reverse a committed ack.

### 3.6 Ordering and retention

The order guarantee concerns **insertion** into the destination queue. Neither the source turn nor the relay controls when a handler finishes.

| Boundary | Reason |
|---|---|
| Two turns of `S` | The second turn depends on the first header update. A source query carrying the second commit's session token sees earlier outstanding outputs. |
| Two relays with the same head | Both can read the old record. At most one create or conditional replacement of that version succeeds. |
| Two outputs for `D` | The relay confirms the earlier output before advancing. The next batch allocates a larger `enqueue_id`. |
| Gaps in `seq` | Other destinations and local messages consume numbers. Never wait for `last_seq + 1` without checking the source. |
| Different streams | No relative order, even for two incarnations of the same source ID. |
| Destination fetch | Use `enqueue_id` under 12 §3.2. Do not sort an already bounded subset by source sequence. |

Due inputs normally follow queue order. A delayed abandon can make a later input eligible first, as in the SQL providers. Absolute timer visibility also applies independently of insertion order. A future timer does not block delivery of later messages. Partial fetch and the mandatory start and wake rules remain those of 12.

#### Bounds that promise 8 needs

Destination deletion preserves the stream record. Reads and confirmations do not extend its lifetime. Promise 8 in specification 17 depends on all five bounds.

| Condition | Required bound |
|---|---|
| Record lifetime | `ttl` is 30 days from the last write, including closure. |
| Request lifetime | No storage request applies more than 29 days after send. |
| Read age | Check a monotonic clock before each send. The `outbox` and stream reads must each be at most five minutes old, including cached absence. |
| Confirmation | Confirm each delivered message within 29 days of delivery. |
| Read staleness | A read used for a delivery decision misses no write more than 1 hour old. |

Session consistency alone does not bound replica lag across sessions. The staleness bound is an operating assumption, not a guarantee of the monotonic clock check.

A relay that misses an earlier delivery reads state at most 1 hour old. It sends within 5 minutes of that read. Storage applies the request at most 29 days later. Since `1 hour + 5 minutes + 29 days < 30 days`, the stream record still rejects the duplicate. Scans retry pending outputs and confirm covered sequences.

### 3.7 Deletion and late arrivals

[Deletion §3.7](16-management-and-deletion.md) owns a tombstoned source's outbox. Its set includes pending children without headers. On recovery close internal streams again, recreating expired closures before deleting their source outputs.

After the first tombstone, deletion fences every member it finds without waiting for running children. Even without `force`, it can remove a child that started running after the initial check.

| Observation | Effect at the boundary |
|---|---|
| Closure wins against delivery | The losing batch rolls back. Deletion confirms without insertion. |
| Delivery wins against closure | The inserted message exists before the winning closure. The deletion path accounts for it in the destination sweep. |
| External destination | Deletion follows the Deletion drain row in §3.2 and confirms before purge. |
| Destination holds a turn lock | Delivery can append an input. It cannot amend the lock's membership. |
| Destination has no header | Delivery does not create one. The next fetch uses the lock-first path in 12 §3.2. |
| Destination has a tombstone | Fetch skips it. Purge handles queued inputs under 16. An arrival after the final query can survive release. |
| Destination is recreated | Bound messages face the stale test in 12 §3.2. Name-addressed messages have the exceptions in §8. |
| Source is recreated | New `I`, new stream and new outbox IDs. A delayed old confirmation cannot remove a new entry. |

Use [12 §3.2](12-orchestration-turn.md) for the parent test, stale messages and inputs that arrive before a start. For tree membership use [16 §3.6](16-management-and-deletion.md).

## 4. State machines

Each state below is a predicate on stored documents. Relay tasks can disagree about cached values. An in-flight request is not a new durable state.

### 4.1 One output

Evaluate the following predicates for a fixed output ID and its stream. The record covers a sequence when `closed` is true or `last_seq` is at least that sequence.

| State | Stored test |
|---|---|
| Pending | `outbox` exists and the delivery record is absent or does not cover the sequence. |
| Covered | `outbox` exists and the delivery record covers the sequence. |
| Absent | No `outbox` at this ID. Absence alone does not prove destination insertion. |

<img src="diagrams/sm-15-outbox-message.svg" alt="Source commit creates a pending output. Delivery or closure covers it. Confirmation removes it. Expiry before confirmation can remove coverage." width="560">

| # | From | To | Trigger | Condition of the write | Effect |
|---|---|---|---|---|---|
| 1 | Entry | Pending | Source commit | Header `If-Match` and output create-only | Store immutable intent |
| 2 | Pending | Covered | Destination acceptance or closure | Stream create-only or `If-Match` | Advance or close |
| 3 | Covered | Absent | Confirmation | Unconditional point delete | Remove one source row |
| 4 | Covered | Pending | Delivery record expires first | Service expiry | Lose duplicate rejection evidence |
| 5 | Absent | Absent | Duplicate confirmation | Unconditional point delete | 404 completes confirmation |
| 6 | Pending | Absent | Delayed confirmation authorized before expiry | Unconditional point delete | Remove the original output |

The last transition requires a previously authorized delete. A relay observing only Pending cannot initiate it. The fourth transition is the risk in §3.6, not a normal retry signal.

### 4.2 One stream

The destination keeps one record regardless of message count. Registration changes the sequence without allocating a queue ID.

| State | Stored test |
|---|---|
| Absent | No `delivery` at this stream ID |
| Open | `delivery` exists and `closed = false` |
| Closed | `delivery` exists and `closed = true` |

<img src="diagrams/sm-15-delivery-record.svg" alt="The first accepted sequence creates an open record. Each advance replaces it. Deletion can close a new or open stream. Expiry removes either record." width="560">

| # | From | To | Trigger | Condition of the write | Effect |
|---|---|---|---|---|---|
| 1 | Absent | Open | First accepted output | Create-only | Establish cursor and expiry |
| 2 | Open | Open | Higher eligible sequence | `If-Match` | Advance cursor and reset expiry |
| 3 | Absent | Closed | Close before delivery | Create-only | Store closed initial values |
| 4 | Open | Closed | Close by 16 | `If-Match` | Preserve cursor and reset expiry |
| 5 | Closed | Closed | Any delivery attempt | No write | Suppress |
| 6 | Open | Absent | Time to live expires | Service expiry | Remove cursor |
| 7 | Closed | Absent | Time to live expires | Service expiry | Remove closure evidence |

## 5. Traces

Times are Pacific. `J` abbreviates the same source incarnation throughout each trace. Sequence numbers in document IDs have twelve digits.

### 5.1 Detached start

The immediate attempt yields before sending. A's background relay takes over.

| Time | Action | Stored result |
|---|---|---|
| 10:00:05 | A commits the first output of `order-42`, a detached start for `audit-9`. | In `tree:order-42`, `next_emit_seq = 2` and `outbox\|order-42\|J\|000000000001`. No link. |
| 10:00:06 | A reads no delivery record and submits the destination batch. | In `tree:audit-9`, `delivery\|order-42\|J\|audit-9` has `last_seq = 1` and the new queue ID. The start carries that ID. |
| 10:00:07 | A hands off locally and hints B, the lease owner. | No change to either header. |
| 10:00:08 | A confirms by point delete. | Source row gone. The destination record and start remain until expiry and consumption respectively. |

### 5.2 Lost start reply and a slower relay clock

| Time | Action | Evidence |
|---|---|---|
| 10:00:05 | A commits a `shipment-8` start from `order-42` at sequence 4. | Parent batch creates output 4 and `child_link\|order-42\|J\|shipment-8`. |
| 10:00:06 | A's background relay commits the destination batch but loses the reply. | Record `(order-42, J, shipment-8)` holds 4 and queue ID ending `08`. |
| 10:00:07 | B commits a cancellation at sequence 6 after a local output 5. | Prior sees 4. B cannot send 6 yet. |
| 10:00:08 | C selects 4, sees the covering record and confirms. | No second start. Output 4 disappears. |
| 10:00:09 | C's clock gives a smaller ID for 6. | The destination batch takes the successor ending `09` and advances to 6. |
| 10:00:10 | A rereads the stream, observes 6 and confirms 4. | Delete of output 4 returns 404. It cannot touch 6. |

The trace establishes insertion order only. It does not establish that the child has already acknowledged its start.

## 6. Invariants

Cursor comparisons apply within one record lifetime. Promise 8 guarantees one insertion per message in stream order under the five bounds in §3.6.

1. Each outstanding output has the source pair and sequence encoded in its ID.
2. Each stream has at most one delivery record in its destination partition.
3. An open advance increases `last_seq` and never decreases `last_enqueue_id`.
4. An ordinary insertion and its stream advance share one destination batch.
5. A registration never creates an `orch_msg`.
6. A closed record never changes to open by replacement.
7. No confirmation changes a delivery record or another source incarnation's output.
8. Each remote parent start commits its link and output under the same source header condition.
9. Only deletion processes a tombstoned source's outbox.

## 7. Failure cases

After a stop, storage determines what remains. Local memory can speed up recovery but cannot authorize a destination effect.

| Failure | Result | Recovery |
|---|---|---|
| Stop during planning or failed source batch | No new durable output | Retry the turn under 12. |
| Source reply lost | Batch may have committed | Reconcile `last_op_id`. Discovery finds committed rows independently. |
| Stop after commit before Prior, or midway through Prior | Source rows persist | Background Head query for each stream |
| Stop after reading Head or delivery record | No new effect | Select again. Refresh old source observations. |
| Another relay advances between read and batch | Create or replace loses | Reread `delivery`. Do not infer success from 409. |
| Unknown destination result and stale 404 | Original request may still apply | Retry under create-only or the observed ETag. |
| Stop after insertion before hand-off | Durable queue row and cursor | Recognition repeats hand-off. Discovery also scans the queue. |
| Stop after hand-off before source delete | Covered output remains | Another relay confirms without inserting while evidence survives. |
| Stop after delete before reply | No source row | A repeat point delete observes 404. |
| Stop during link registration | Link and cursor commit together or neither does | Verify the stream before repeating the parent read. |
| Parent gone before link arrives | Registration is discarded | Confirm the decision. No synthetic parent. |
| Stop after closure before confirmation | Tombstone remains | Deletion closes the stream again before removing the output. |
| Persistent throttling or peer-channel failure | Extra delay, not a fixed delivery bound | Backoff and fair recovery by 14 |
| Reuse during an old sender's pause | Different stream identities | Recheck the old source ID. Do not substitute the current incarnation. |
| Delivery record expires before confirmation | A duplicate can enter | Retry normally under §3.2. |

## 8. Contract coverage

The following tests constrain observable behavior. The shared suite alone cannot establish the relay's fault guarantees.

| Validation module or scenario | Relationship to this design |
|---|---|
| `instance_creation::test_sub_orchestration_instance_creation` | `parent-instance::child-instance` crosses partitions. Immediate delivery and local hand-off must support the next zero poll on the normal path. |
| `instance_creation::test_no_instance_creation_on_enqueue` | Checks the start path, not physical header absence. Delivery itself creates no instance. |
| `deletion::test_cascade_delete_hierarchy` | Directly created children with distinct keys require registration before the cascade can find them. |
| `deletion` tree and orphan tests | Generated co-located IDs exercise tree rules, not remote stream closure. |
| `atomicity::test_atomicity_failure_rollback` | Tests duplicate-event rollback, not remote output rollback. Add a turn with a remote start and link. |
| `race_replay::test_continue_as_new_duplicate_start` | Route the collision failure to the rejected start's parent. Do not bind that parent or register a link for it. |
| Explicit child ID collision scenario | SQLite and sequential starts only. It cannot establish simultaneous first-start behavior here. |

Add provider-specific cases with two relays, a lost destination reply, stale reads, different clocks, an earlier throttled head and source reuse. Check insertion count before and after consumption. Exercise closure before first delivery and after an insertion. Stop after a direct child's commit. Test recovery both within retention and after expiry.

### Deviations from the contract

| Area | Observable behavior |
|---|---|
| Cross-partition atomicity | The source commits durable intent, not an immediately fetchable destination row. A successful ack can precede delivery or confirmation. |
| Direct child registration | Deletion or listing before registration can miss the child. A stale observation of absence or deletion can discard a link permanently. |
| Name reuse, same as the SQL providers | Client messages, starts and a parent's messages to a child recreated by that same parent incarnation can reach the reused name. |
| Direct parent identity | A client-started child attaches by name, even to a later incarnation of that parent. This affects cancellation, listing, deletion, registration and replies. |
| Retention | Outside the five bounds in §3.6, delivery is at-least-once. If the stream record expires before confirmation, normal retries can insert a duplicate. |
| Size | The source rejects outputs that cannot fit either request or the receiver's input bound. |

## 9. Cost

These are estimates for one output without retries. Source batch operations are incremental writes, not separate network requests. A later emitting turn normally needs one Prior query shared across its destinations.

| Operation | Point reads | Queries | Writes outside batches | Batch contribution |
|---|---|---|---|---|
| Co-located message | 0 | 0 | 0 | One source create |
| Remote emission | Uncached collision inputs if needed | 0 | 0 | One source create and optional parent link upsert |
| Prior check | 0 | 1 per later turn, possibly paged | 0 | None |
| Ordinary destination | 0 with fresh cache, otherwise 1 | 0 | 0 | One batch of two writes |
| Confirmation | 0 | 0 | 1 | None |
| Background selection | Optional reference refresh | Head per selection | 0 | None |
| Source check on either path | 0 | 0 | 0 | One batch of two reads, repeated after five minutes |
| Duplicate recognition | Stream and possible queue lookup | Up to one `TOP 1` | 1 confirmation | No second insertion |
| Active parent registration | Parent plus uncached stream | 0 | 1 confirmation | One batch of three writes |

Count discovery separately under 14.

## 10. Open points

These points need verification.

| # | Point | Proposal |
|---|---|---|
| 1 | Deletion recovery | Model recovery of a child before the ancestor drain in TLA+. Include closure expiry and recovery. |
| 2 | Failed batch status and encoded framing | Verify `azure_data_cosmos` 1.1.2 on the service for near-limit messages. |
| 3 | Immediate delivery budget and concurrency | Measure the proposed 2,000 ms and 16 streams with competing destinations. They are not delivery bounds. |
| 4 | Repeated scheduling tuple | Two locked starts from different incarnations can share all three correlation fields. Test whether the runtime preserves a one-to-one reply order before relying on the first match for repeated tuples. |

## Source references

These links pin Duroxide 0.3.0. The stream and timing rules above are provider design choices.

| Topic | Source |
|---|---|
| Atomic ack | [Provider contract](https://github.com/microsoft/duroxide/blob/5d9d53bb38c51bf2174a4ae8387016c55399703d/src/providers/mod.rs#L1287-L1511) |
| Message fields | [WorkItem](https://github.com/microsoft/duroxide/blob/5d9d53bb38c51bf2174a4ae8387016c55399703d/src/providers/mod.rs#L435-L602) |
| Runtime output construction | [Execution](https://github.com/microsoft/duroxide/blob/5d9d53bb38c51bf2174a4ae8387016c55399703d/src/runtime/execution.rs#L164-L453) |
| Child zero poll | [Instance creation](https://github.com/microsoft/duroxide/blob/5d9d53bb38c51bf2174a4ae8387016c55399703d/src/provider_validation/instance_creation.rs#L260-L398) |
| Direct children | [Cascade fixture](https://github.com/microsoft/duroxide/blob/5d9d53bb38c51bf2174a4ae8387016c55399703d/src/provider_validation/deletion.rs#L312-L389) |
| Initial start selection | [Message reader](https://github.com/microsoft/duroxide/blob/5d9d53bb38c51bf2174a4ae8387016c55399703d/src/runtime/state_helpers.rs#L417-L455) |
