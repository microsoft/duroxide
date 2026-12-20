# Orchestration turn

**Detailed specification 12 · Duroxide provider for Azure Cosmos DB · Draft 2 (December 19, 2026)**

A turn locks one instance, not every member of its tree. The lock identifies the exact inputs that the turn can consume. One conditional batch commits the results, including instructions to send work to other partitions.

Related specifications: [data model](10-data-model.md), [leases and locks](11-leases-and-locks.md), [activities](13-activities-and-sessions.md), [work discovery](14-work-discovery.md), [cross-partition messaging](15-cross-partition-messaging.md), [management](16-management-and-deletion.md) and [failure model](17-invariants-and-failure-model.md).

## 1. Scope

The dispatcher replays history. The provider binds and commits its inputs.

| Call | Purpose |
|---|---|
| `enqueue_for_orchestrator` | Add an input. |
| `fetch_orchestration_item` | Lock ordered inputs for replay. |
| `ack_orchestration_item` (ack) | Commit and release. |
| `abandon_orchestration_item` | Release without consumption. |
| `renew_orchestration_item_lock` | Move the deadline. |
| `read`, `read_with_execution` | Read current or named history. |
| `append_with_execution` | Seed test history. |

Specification 14 owns polling and local queues. Specification 16 owns client projection reads.

## 2. Stored state

`P = partition_key(instance_id)` in `Work`. An incarnation spans one lifetime of a name, possibly several executions.

| Document | Use in this specification |
|---|---|
| `instance` (header) | Lock, membership, current summary, versions and `last_op_id`. |
| `execution` | Per-execution metadata and counts. |
| `history` | Immutable pages of whole events. |
| `orch_msg` | Input and visibility. |
| `kv`, `custom_status` | Replay and client views. |
| `work_item`, `work_body` | Activity and optional body. |
| `outbox`, `child_link` | Remote outputs and child links. |

Only header and message IDs omit the incarnation (10 §3). Several instances can share `P`.

| Term | Test |
|---|---|
| Materialized | Active header with both `orchestration_name` and `orchestration_version`. |
| Lock record | Active header without that pair. Its execution records and page counts can still exist. |
| Live | Non-null `lock_token` and `locked_until_ms` strictly greater than the node clock. |
| Membership | Ordered `enqueue_id` values in `locked_messages`. The returned subset excludes stale inputs. |
| Operation ID | One UUID, `op_id`, per writing call. A repeat call gets another UUID even with the same lock token. |

New active headers start with a fresh `incarnation`, `current_execution_id = 1`, `next_event_id = 1` and `next_emit_seq = 1`. Counts and projection versions start at zero. Metadata, parent fields and `last_op_id` start null. `message_attempts` starts empty. Set both header timestamps at creation and `updated_at_ms` on changes.

### Request conventions

Reads use `Work`, `P`, without conditions unless noted. Read the header before owned documents. Messages need only the addressed instance and `enqueue_id`.

Each batch uses only `P`, with any header write first. `If-Match` uses the observed ETag. Creates require absence. All operations succeed or none commit.

Use Session consistency. Carry the latest applicable partition token through reads, continuations and writes. Merge response tokens before publishing references.

| Resource | Proposed admission rule |
|---|---|
| One document or batch | At most 2 MB each. Measure encoded bytes, including IDs, condition values, operation framing and escaping. |
| Batch operations | At most 100, including the header. Never split a turn, append or delayed abandon. |
| Single `orch_msg` | At most 512 KiB encoded, or 256 KiB for `StartOrchestration`. Allow for the longest `visible_at_ms`. |
| Returned inputs | `MAX_FETCH_MESSAGES = 40` and 512 KiB encoded, allowing for the longest visibility timestamps. |
| Membership including stale inputs | At most 40 IDs. Charge only actual returned inputs against the byte bound. |
| Header | Propose 512 KiB encoded, including lock fields and a maximum of 4,096 nonzero attempt entries. |

Check every `orch_msg` creation, including §§3.1 and 3.4, worker completions (13 §3.8) and remote outputs (15 §§3.1–3.2). Bound each header write, including terminal output and attempts.

## 3. Algorithms

The provider validates storage limits before sending a write. Section 3.9 applies to every request, including retries. A successful write call returns `Ok(())` except for fetch.

### 3.1 Enqueue for orchestrator

`enqueue_for_orchestrator(item, delay)` accepts a name-addressed client input. The delay argument controls visibility even for a directly submitted `TimerFired`.

| Variant | Target |
|---|---|
| `SubOrchCompleted`, `SubOrchFailed` | `parent_instance` |
| `ActivityExecute` | Permanent error. This item belongs to the worker queue. |
| Other orchestration messages | `instance` |

1. Select the target and its `P` from the table.
2. Allocate one `enqueue_id` using 10 §3.
3. Set `visible_at_ms` to the node clock plus the optional delay in milliseconds, saturating at `i64::MAX`.
4. Encode `orch_msg` with the original `item`, its `kind` and this call's `op_id`.
5. Leave source and destination bindings null and `from_parent` false.
6. Check the document and single-input limits in §2.
7. Create `orch_msg|<key(instance_id)>|<enqueue_id>` on `P` without touching the header.
8. After success, hand the reference to the local queues as 14 §3.5 defines.
9. Return success.

After reply loss or a subsequent 409, point-read that ID. Matching `op_id` proves success. A mismatch means permanent conflict. On absence repeat the create under §3.9, risking duplication after consumption (§8).

**Competing starts.** Store both. With empty history return both in order under §3.2. The runtime can ignore the second without notifying its parent. With existing history the dispatcher can send a collision failure.

### 3.2 Fetch orchestration item

`fetch_orchestration_item` returns `Ok(Some((item, token, max_attempt)))` for a bound turn. Continue past skipped candidates under 14 §3.7 before returning `Ok(None)`.

#### Eligibility and header selection

1. If the supplied filter contains no ranges, return `Ok(None)`.
2. Obtain a candidate from 14 §3.7 under its poll deadline.
3. Use the header and ETag cached at this node's last fetch or ack for that instance.
4. On a miss or invalidation, point-read the header.
5. Apply the following table from top to bottom before any lock write or history decode.

| Observation | Action |
|---|---|
| `state = "deleted"` | Drop this reference. Never replace a tombstone. Only 16 releases it. |
| Live lock | Keep the reference until expiry under 14 §3.4. |
| Absent header | Treat the pin as null. Use the lock-first path below. |
| No filter or null `pinned_duroxide_version` | Use the existing-header path. |
| First supplied range contains the pin | Use the existing-header path. Compare `(major, minor, patch)` inclusively. |
| Other pin | Skip without writing, decoding history or counting an attempt. Retain eligibility for another filter under 14. |

Validation uses the first range, not their union. Recheck exclusions on a newer reference, expiry or rescan without clearing retention marks. The ETag fences stale decisions.

#### Queries used by the turn

These queries have no write condition. Bind the raw instance ID, not its encoded key. The due query uses one node-clock cutoff across all pages.

| Name | Scope | Predicate | Order |
|---|---|---|---|
| Due | `P` | `c.type = "orch_msg" AND c.instance_id = @instance_id AND c.visible_at_ms <= @cutoff` | `c.enqueue_id ASC` |
| Keys | `P` | `c.type = "kv" AND c.instance_id = @instance_id` | None |

Keep only key rows whose full ID matches the selected incarnation and stored key before constructing either map.

Project message ID, `enqueue_id`, `kind`, visibility, binding fields, `item.parent_instance` and ETag for selection. Point-read uncached selected bodies. Use exact encoded sizes. A missing or changed selected row invalidates selection. Do not filter activity completions by execution ID.

#### Existing header

1. Save the selected header and its ETag.
2. Query Due through the last continuation, even when an intermediate page is empty.
3. Determine context, stale inputs and membership by the common rules below.
4. For an empty result with no cleanup, skip the candidate.
5. For cleanup or retention, use the guarded path below.
6. For dispatch, build the lock and attempts from the saved header.
7. Replace the header on `P` with `If-Match` on the saved ETag.
8. On success continue with the bound turn below.

Consumption, delay or takeover changes the header ETag. An enqueue does not. A concurrent arrival can wait for another turn.

#### Absent header

1. Prepare a fresh active header as in §2.
2. Assign a new instance lock with empty `locked_messages`.
3. Create the header on `P`.
4. On success register the token's expiry under 14 §3.4.
5. Query Due through the last continuation using at least the create's session token.
6. Determine context, stale inputs and membership by the common rules below.
7. For an empty set, delete this provisional header on `P` with `If-Match`.
8. For cleanup or retention, use the guarded path below.
9. For dispatch, put membership and attempts on the still-live lock.
10. Replace the header on `P` with `If-Match` on the create's ETag.
11. On success continue with the bound turn below.

On conflict discard the selection and cached header. Restart eligibility with a point read.

**All pre-binding errors.** Before returning an error or restarting, attempt to release any provisional or cleanup lock. Reconcile uncertain binding first (§3.9). For the same live empty lock use `If-Match` to delete this fetch's disposable header or clear the existing lock. If already bound, use the abandon rule below. Keep expiry recovery for uncertain releases.

#### Stale inputs and context

First exclude rows whose non-null `dest_incarnation` differs from `incarnation`. These are stale even without context. Reserve the mandatory start under Bounded membership before testing `from_parent`. Use this parent identity:

| Header and start | Parent test |
|---|---|
| `orchestration_name` set | Header's `(parent_instance_id, parent_incarnation)` |
| Name unset, start reserved in membership | First eligible `StartOrchestration` in queue order: `(parent_instance, source_incarnation)`. A client start supplies no source incarnation. |
| Name unset, no reserved start | Defer the test. Retain contextless cancellations until a start arrives. |

For a root or detached start, a null parent ID makes every `from_parent` input stale. With a parent ID but null incarnation, only a different `source_instance_id` makes it stale. Otherwise both `source_instance_id` and `source_incarnation` must match. Never return stale inputs or count attempts for them.

Classify the full due set after excluding stale rows. Context requires metadata, history (§3.8), an eligible start or a wake.

| First match | Name and handler version | Disposition |
|---|---|---|
| Only stale inputs | None | Guarded cleanup of all. |
| No context and only `QueueMessage` items remain | None | Clean up those and all stale rows. |
| No context and any other set | None | Clean up only stale rows. Retain the rest. |
| Materialized header | Stored name and resolved version | Dispatch. |
| Current history has `OrchestrationStarted` | First such event's name and version | Dispatch with that history. |
| Eligible `StartOrchestration` or `ContinueAsNew` | First such item's orchestration and version, or `"unknown"` for omitted version | Dispatch. |
| History cannot decode | Available header fields or empty name and `"unknown"` | Dispatch with `history_error`. Never infer orphanhood. |
| Other nonempty history | Empty name and `"unknown"` | Dispatch with history. |

Use `current_execution_id` even without metadata.

#### Bounded membership

Reserve mandatory inputs before taking a prefix. Never sort by `source_seq`.

1. With no committed history, reserve the earliest eligible start, including the first competing pair when present.
2. For `ContinuedAsNew`, reserve the eligible `ContinueAsNew` wake if due.
3. Check that the mandatory set fits both returned-input limits.
4. Fill remaining capacity from eligible inputs in ascending `enqueue_id` order, skipping already reserved IDs.
5. Stop at the first additional input that would exceed a limit.
6. Include stale IDs in spare membership slots for deletion, without loading their bodies.
7. Sort the union by `enqueue_id` for `locked_messages`.
8. Record `more_due` if any due row remains outside membership.
9. Reserve the encoded space for a delayed abandon of all returned inputs.

For delayed-abandon overflow trim optional inputs from the end. Reject oversized mandatory sets permanently (§8). A future wake stays hidden. The runtime can abandon earlier arrivals while waiting.

#### Guarded cleanup or retention

For an existing header take a conditional lock with empty membership, register expiry and repeat Due. Reevaluate context under the lock. Bind if dispatch now applies. If nothing remains, release by conditional replace and skip. For a provisional header use the post-create query.

**Retention.** Keep all nonstale rows without counting attempts. If stale rows exist, use Cleanup below for those IDs only, including its final release. Otherwise use the empty-lock release above, preserving executions and counts. After confirmed release return no item and pass all examined due IDs to [14 §3.3](14-work-discovery.md) for a negative mark. On conflict or lost reply reread and reselect instead of marking an uncertain set.

**Cleanup.** Return no item after the last batch.

1. Select at most 90 cleanup IDs per batch, reducing the count to fit the encoded byte limit.
2. Remove their attempt entries from the replacement header.
3. Send this transactional batch on `P` while the lock remains live.
4. After each intermediate commit adopt the new ETag.
5. On the final commit release the local reservation without returning an item.

| Order | Operation | Condition |
|---|---|---|
| 1 | Replace the header, retaining the lock for intermediate batches. On the last batch release it. Delete instead only for a disposable provisional header. | `If-Match` on the lock ETag |
| 2 onward | Delete exactly the selected `orch_msg` IDs. | None |

Only discard this fetch's provisional header without executions, projections or attempts. Never delete by predicate. After reply loss reread header and messages before continuing. Never adopt another lock.

#### Bound turn and return

Each new lock uses a fresh token under 11 §2 and expiry `now_ms + lock_timeout`. The binding write increments `message_attempts[id]` once per returned ID from zero, preserving hidden and unselected counts.

1. Register the bound token and deadline with 14 §3.4.
2. Load the current history prefix by §3.8.
3. Load the replay base by §3.3.
4. Verify the header ETag again after combining documents.
5. Check the token's deadline.
6. Return the `OrchestrationItem`, token and maximum of the returned IDs' updated counts as `u32`.

Fill `instance`, `orchestration_name`, `version`, `execution_id`, `history`, `messages` and `kv_snapshot`. Set `history_error = None` normally. A history decode failure returns locked messages with `history_error = Some(detail)`, empty history and empty replay base. Do not treat storage errors as poison.

If loading fails after binding, conditionally abandon with no delay and `ignore_attempt = true` while still live. On cancellation use 14's drop handling. If release cannot be proved, retain expiry recovery. On a changed header restart the combined read only while this lock still owns the same membership. Allow at most three restarts, then report a retryable error.

### 3.3 Key-value state and custom status

Use Keys or a complete cache for `(instance_id, incarnation, kv_version)`. Recompute views with the selected header even on cache hits. Use [16 §3.2](16-management-and-deletion.md) for the live view. Replay `kv_snapshot` uses the logical base and its `last_updated_at_ms`, omitting nulls.

1. Start with `base_value` and `base_updated_at_ms`.
2. If `delta_execution_id` is null, keep that pair.
3. Otherwise test whether the delta belongs to an earlier execution or the current execution has ended.
4. If so, substitute `delta_value` and `delta_updated_at_ms`, including a null clear.

`Completed`, `Failed` and `ContinuedAsNew` end an execution. An empty string is present. A clear in the current running execution must not erase its replay base.

For an ack with key changes, materialize the original base and live views before folding `history_delta` in event order. Promote earlier deltas in memory only. Keep untouched keys in their current physical form.

| Event | Effect on working entry for execution `E` |
|---|---|
| `KeyValueSet` | Keep the base. Set `delta_execution_id = E`, supplied value and supplied `last_updated_at_ms`, including legacy zero. |
| `KeyValueCleared` | For a present key record a null delta for `E`. Use the node time for the clear. |
| `KeyValuesCleared` | Apply the clear to each currently present key, including keys first set in this delta. |

1. Compare the final map with the original map by key.
2. For each changed key encode at most one operation as in §3.4.
3. If both base and live value are absent, remove the stored entry if present.
4. If any key changes, increment `kv_version` once.
5. For custom status find the last `CustomStatusUpdated` in `history_delta`.
6. If present, increment `custom_status_version` once and prepare `custom_status` with that version, timestamp and optional value.

An absent custom-status event leaves the old value and version intact. An explicit null writes a new version. No execution transition rewrites all keys. Pruning old history never removes key-value state.

### 3.4 Ack orchestration item

`ack_orchestration_item` takes the lock token, execution ID `E`, history delta, worker and orchestrator outputs, metadata and cancelled activities. The batch below is the only commit point. An empty history delta does not skip other changes.

#### Prepare the change

1. Resolve and check the live lock by §3.9.
2. Load the complete `execution` for `E` from this header version's cache or by point read.
3. Validate the history delta and prepare new pages by §3.8.
4. Apply the metadata rules below to the execution and header.
5. Compute projection changes by §3.3.
6. Prepare schedules and cancellations as described below.
7. Plan local messages, remote outputs, sequence allocation and child links under 15 §3.1.
8. Copy the resulting `next_emit_seq` into the proposed header.
9. Remove attempt entries for all `locked_messages`.
10. Clear the token, deadline and membership in the proposed header.
11. Store this call's `op_id` in `last_op_id`.
12. Check the encoded batch and each destination request against §2 and 15 §3.1.
13. Serialize the final write with other local writes for the token.
14. Reserve remote stream flags under 15 §3.4 before source submission.
15. Recheck the deadline immediately before sending the batch.

#### Execution and header merge

Start from the complete existing execution, not a replacement constructed only from optional fields. A new execution starts `Running` at `now_ms` with null output, completion and pin, zero pages and zero events.

| Input or condition | Change |
|---|---|
| Both name and resolved handler version | Store both on the execution. Materialize the instance on the first such ack. Never substitute the unresolved request version. |
| First materialization | Bind the parent from `metadata.parent_instance_id` as below. Preserve it on later turns. |
| Supplied `pinned_duroxide_version` | Replace the execution's pin even if already set. An absent pin preserves this execution's value. |
| Supplied terminal status | Set status, supplied output and `completed_at_ms = now_ms`. Preserve `started_at_ms`. |
| Explicit `Running` | Keep completion null. With no status change preserve the existing status and output. |
| Any delta, including empty | Increase `history_pages` by the number of new pages and `event_count` by the number of new events. |

At first materialization, `None` keeps both parent fields null and emits no `link`. For `Some(parent)` set `parent_instance_id = parent`. In membership order find the first `ContinueAsNew` or `StartOrchestration` with `parent_instance = Some(parent)`. Consider starts only if the previous current execution had zero events before this ack. Copy the matching input's `source_incarnation` to `parent_incarnation`, or null without a binding. Apply 15 §2.2 for direct registration.

For binding or any `SubOrchFailed` output, point-read uncached `locked_messages` by ID, even on a materialized header. Find the matching start under 15 §3.1 before comparing parents. Compare parent ID and incarnation under 15 §2.3. If either incarnation is null, compare IDs only. Never change the recorded parent to route a collision reply.

1. For older `E` leave the header summary and cursor unchanged.
2. For newer `E` set `current_execution_id = E` and reset `header.next_event_id = 1`.
3. For current `E` copy its summary including `status`, pin, counts, output and completion to the header.
4. If current `E` gained events, set `header.next_event_id = last_supplied_event_id + 1`.

For example, execution 1 ends at event 5. Execution 2 starts with events 1 and 2. The next ID is 3, not 6. With an empty first delta it would be 1.

Never create a missing historical execution below the current pointer after pruning. Reject a `pruning` target. A known older target uses its own cursor and ETag. Runtime projection writes belong to the current execution; reject a request that would replace a newer execution's live projections.

#### Activities

1. Validate `ActivityExecute` outputs and cancellation triples against the locked instance.
2. Deduplicate cancellations by `(instance, execution_id, activity_id)`.
3. Net matching same-turn schedules against cancellations before encoding any writes.
4. Encode remaining schedules with their original session, tag, scheduling ID, `op_id` and incarnation as in 13.
5. Derive both `work_item` and `work_body` IDs for every remaining triple using the locked incarnation.
6. Before the first batch, read all pairs in `P` with one `read_many` using at least the binding write's session token.
7. Match the complete result by ID and omit pairs with both documents absent.
8. Report permanent corruption for an orphan body or a body presence that disagrees with `has_body`.
9. Include each present item's delete regardless of worker lock, plus the body delete when `has_body`.

Unknown triples are harmless. Do not infer cancellation from terminal status, a negative cache entry or a missing body. A concurrent completion outside membership stays queued. Replay decides whether to use it.

#### Transactional batch on `P`

Use the original incarnation throughout. Skip empty groups. Preserve vector order within each output group. Count each document operation separately.

| Order | Operation | Condition |
|---|---|---|
| 1 | Replace `instance` with the merged header and no lock. | `If-Match` on lock ETag |
| 2 | Delete every `orch_msg` in `locked_messages`, including stale inputs. | None |
| 3 | Create each new `history` page for `E`. | Create-only |
| 4 | Create or replace `execution` for `E`, even for default metadata. | Create-only or `If-Match` on its ETag |
| 5 | Create `work_item` and any `work_body`. | Create-only |
| 6 | Delete each present cancelled `work_item` and its separate body. | None |
| 7 | Create co-located `orch_msg` outputs. | Create-only |
| 8 | Create each `outbox\|<key(instance_id)>\|<incarnation>\|<seq>` and upsert each distinct remote `child_link` in this partition. | Create-only for outbox. None for link. |
| 9 | Create, replace or delete changed `kv` entries. Upsert changed `custom_status`. | Create-only on insert. Otherwise none under operation 1. |

After commit proof discard the local token reservation. Keep stream flags through local hand-off (14 §3.5) and immediate relay (15 §3.4). Reoffer `more_due` and pending arrivals. Release flags on every exit. Return success after the attempt, even on relay failure.

| Failed operation | Result after resolving any unknown outcome (§3.9) |
|---|---|
| Header 404 or 412 | Reread the header. Retry only for the same live lock and unchanged turn inputs. |
| Input delete 404 | Retryable error. No part committed. Never shorten the membership and retry the ack. |
| Cancelled item or body delete 404 | After rollback, refresh **all remaining cancelled pairs** in one `read_many` in `P`. Reapply steps 7–9 and rebuild the whole batch under the same live lock. Never infer absence from 424. |
| Execution 412 | Reread that execution and header. Reject pruning. Rebuild only against an unchanged logical cursor, otherwise report retryable contention. |
| History or scheduled identity conflict | Permanent constraint error. Never overwrite a previously stored event. |
| Failed dependency 424 | Find the failing operation. If unavailable, reconcile the header and affected documents before retrying. Never count peers as performed. |

Allow one cancellation rebuild per ack call. If another cancelled delete returns 404, return a retryable error. Thus concurrent completions cost at most two grouped reads and two batch attempts, regardless of the cancellation count. This bound excludes unrelated retries under §3.9.

### 3.5 Continue-as-new

The runtime supplies two separate turns. The provider never infers a successor from a status or generates a wake itself.

| Turn | Durable result of §3.4 |
|---|---|
| Last of `E` | Persist `OrchestrationContinuedAsNew`, status `ContinuedAsNew`, next input as output, completion time, explicit cancellations and the `ContinueAsNew` wake together. |
| Fetch of wake | Keep the pointer at `E`. Return that history and the merged replay base. Bind the wake to this incarnation. |
| First ack of `E + 1` | Use a new execution cursor. Clear predecessor output, completion and pin before applying supplied metadata. Set fresh counts and any new terminal result. |

Retain the predecessor's complete execution record. Preserve the wake's parent tuple, `initial_custom_status` and `carry_forward_events` exactly. The runtime prepends the supplied carry list before new arrivals. It retains up to 100 unmatched arrivals. Do not enqueue the list a second time.

### 3.6 Abandon orchestration item

`abandon_orchestration_item(token, delay, ignore_attempt)` releases one live lock without consuming any message.

1. Resolve the live token by §3.9.
2. Recover the returned subset from cached membership or by point-reading its messages and applying the original stale test.
3. For `ignore_attempt`, subtract one only from each returned ID's count, removing zero entries.
4. If delayed, set each returned message's `visible_at_ms` to `now_ms + delay`, saturating at `i64::MAX`.
5. Clear the proposed header's token, deadline and membership.
6. Set `last_op_id` to this call's `op_id`.
7. For no delay, replace the header on `P` with `If-Match` on the lock ETag.
8. For a delay, send the following transactional batch on `P`.

| Order | Operation | Condition |
|---|---|---|
| 1 | Replace the header. | `If-Match` on lock ETag |
| 2 onward | Replace each returned `orch_msg`, changing only visibility. | None |

Preserve IDs, payloads, bindings and order. Stale inputs never incur attempts or delay. After success remove the local reservation. Hand released references to the local queues under 14 §3.5, including due leftovers and pending arrivals. A missing message during delayed abandon fails the batch with a retryable error after reconciliation.

### 3.7 Renew orchestration item lock

`renew_orchestration_item_lock(token, extend_for)` changes neither membership nor attempts. It never reacquires an expired lock.

1. Resolve the live token under §3.9.
2. Set `locked_until_ms` to the current node time plus the extension, not the old expiry plus the extension.
3. Replace the header on `P` with `If-Match` on the lock ETag, preserving `last_op_id`.
4. After proof of success save the new ETag and deadline.
5. Register the new expiry for this token under 14 §3.4.
6. Return success.

After an unknown result point-read the header. The same live token and requested deadline establish the requested effect. Otherwise follow §3.9. A stale expiry callback cannot release a newer lock or undo this renewal.

### 3.8 History reads and append

`read(instance)` targets the highest execution. `read_with_execution(instance, execution_id)` targets only the supplied execution. Neither substitutes execution 1 for a missing or empty current history.

1. Point-read the header to select the incarnation and current pointer.
2. For a missing header or tombstone return `Ok(vec![])`.
3. For the current execution use the header's page count.
4. Otherwise point-read the named `execution` under the selected incarnation.
5. For an absent or `pruning` execution, or zero pages, return `Ok(vec![])`.
6. Point-read uncached pages from zero through `history_pages - 1`, allowing parallel reads.
7. Check each page's incarnation, execution, page number, event count and event ID range.
8. Decode and concatenate pages by page number, preserving every event.
9. Return `Ok(events)` in increasing `event_id` order.

Cache only immutable prefixes by `(instance_id, incarnation, execution_id)`. Reject a longer cached prefix than the requested count. Invalidate the affected cache before deliberate corruption tests. A concurrent append cannot change a previously committed prefix.

For a missing page reread the header and execution. If deletion or pruning removed the target, report absence. If identity or the selected version changed, restart at most three times, then return a retryable error. A stable gap after causal rereads or invalid serialization is permanent corruption. During fetch, return corrupt history as specified in §3.2.

For combined reads outside fetch apply [16 §3.1](16-management-and-deletion.md).

#### Page construction for ack and append

1. For the current execution take the next allowed ID from `next_event_id`.
2. For an older execution point-read its last page to get the last ID, if any.
3. For a newer or empty execution start at 1, ignoring the predecessor's cursor.
4. Reject zero, duplicate, decreasing or overlapping IDs permanently. Gaps are legal.
5. Preserve all event fields, including timestamps, source IDs and runtime versions.
6. Group whole events into new pages targeting 1 MiB each, starting at the existing page count.
7. Set `first_event_id`, `last_event_id` and `event_count` on each page.

Never repair IDs or decode old current history to append a failure. A poison sentinel with ID `99999` must satisfy the same cursor check. It cannot terminate an execution whose last ID already equals or exceeds that value.

#### `append_with_execution(instance, execution_id, new_events)`

This setup call writes history without dispatching work or materializing an orchestration. It does not synthesize projection events.

1. For an empty vector return success without writing.
2. Point-read the header.
3. If absent, create an active lock record on `P` with no lock and a new incarnation.
4. On conflict reread the winner. After a timeout check the proposed incarnation before proceeding.
5. Reject a tombstone permanently and a live turn with retryable contention.
6. Pin the observed incarnation for the rest of this call.
7. Point-read the target execution and reject a `pruning` or removed historical target.
8. Prepare pages as above with this call's `op_id` on each page.
9. Apply §3.4's counts, pointer and cursor reset rules without changing existing execution metadata.
10. Check size and send one transactional batch on `P`.

| Order | Operation | Condition |
|---|---|---|
| 1 | Replace header, including the current cursor when applicable. | `If-Match` on observed header ETag |
| 2 | Create or replace the target `execution` with updated counts. | Create-only or `If-Match` on its ETag |
| 3 onward | Create the new `history` pages. | Create-only |

A 412 requires a fresh header and cursor check. Never retarget another incarnation. After an ambiguous batch, point-read the first proposed page under the original incarnation. A matching `op_id` proves the batch committed. A different one means conflict. On absence retry the same conditional batch, not a newly allocated page range. A missing header after ambiguity is not proof of rollback. Return an error if the outcome cannot be established.

### 3.9 Ownership, unknown outcomes and errors

Apply 11 §§7–8 to every write. Distinguish the lock token, which authorizes a turn, from `op_id`, which identifies one call. A later runtime retry never inherits another call's success.

1. Serialize local renew, abandon and ack writes by token.
2. Resolve the header from the token cache or point-read its address from the opaque token.
3. Require the original active incarnation, exact token, unchanged membership and an unexpired deadline.
4. Recheck time before every send, including after throttling or adopting a newer ETag.
5. Keep generated IDs, payloads, membership and operation identity stable across retries.

| Result | Decision |
|---|---|
| Unknown ack or abandon result | Point-read the header. A matching `last_op_id` proves success for this call. Otherwise retry the same logical request only under the same live token. |
| Holder's 412 | Point-read the header. For the same live token and unchanged inputs adopt its ETag. Merge renewal-only fields before retry. Otherwise reject the lost lock. |
| Unknown fetch write | Point-read the header. Require this fresh token, intended membership and counts before returning. An empty provisional lock does not prove binding. |
| Unknown create | Read its exact ID. Verify `op_id` or the call's fresh header identity. Retry a missing create with unchanged IDs if still safe. |
| 404 or 409 after an unknown outcome | Read the document that proves the original write. Neither code alone proves failure. |
| 408, 503, transport loss | Reconcile writes first. Retry transient reads within the call budget. Return retryable error on exhaustion. |
| 429 or transient contention | Honor server delay within the remaining budget. If exhausted return a retryable error, not an empty poll. |
| Bad, consumed, stolen or expired token | Permanent `ProviderError` containing `Invalid lock token`. Discard the matching local reservation. |
| Invalid variant, encoding, identity, counters or size | Permanent `ProviderError` identifying the operation and violated limit. Never truncate data. |

When proof has been overwritten, a lost lock is permanent even if the call may have committed. Never publish proposed outputs from a different call. The dispatcher can try a failure ack with the same token after ordinary retries. Neither that ack nor an immediate abandon is guaranteed.

## 4. State machines

The header records lifecycle independently of the lock machine in 11 §4. Expiry changes message eligibility without writing either document.

### 4.1 Instance lifecycle

| State | Stored test |
|---|---|
| Deleted | Tombstone |
| Absent | No header |
| Lock record | Active, no resolved name and version pair |
| Running | Materialized, `Running` |
| Continued | Materialized, `ContinuedAsNew` |
| Ended | Materialized, `Completed` or `Failed` |

<img src="diagrams/sm-12-instance-lifecycle.svg" alt="A lock record can enter any execution state. Continued can start, continue or end again. Deletion blocks reuse until release." width="560">

Active covers Lock record, Running, Continued and Ended.

| # | From | To | Trigger | Condition of the write | Effect |
|---|---|---|---|---|---|
| 1 | Absent | Lock record | Fetch or append | Create-only | New incarnation |
| 2 | Lock record | Absent | Empty set, retention, cleanup or pre-binding error | `If-Match` | Remove provisional header |
| 3 | Lock record | Lock record | Default metadata, setup or retention | `If-Match` | Maintain counts. Retention releases the lock. |
| 4 | Lock record, Running, Continued | Running | Running ack | `If-Match` | Set current summary |
| 5 | Lock record, Running, Continued | Continued | Continue ack | `If-Match` | Commit wake |
| 6 | Lock record, Running, Continued | Ended | Terminal ack | `If-Match` | Store result |
| 7 | Ended | Ended | Late input | `If-Match` | Preserve terminal status |
| 8 | Any active | Deleted | Fence by 16 | `If-Match` | Invalidate lock |
| 9 | Absent | Deleted | Fence pending child | Create-only | Prevent first fetch |
| 10 | Deleted | Absent | Release by 16 | `If-Match` | Permit reuse |

### 4.2 Message membership

| State | Test on `orch_msg` and header |
|---|---|
| Delayed | Future visibility and no live membership |
| Visible | Due and no live membership |
| Bound | In a live `locked_messages` list |
| Absent | No row at this ID |

<img src="diagrams/sm-12-orch-msg.svg" alt="A due message can join one lock. Abandon or expiry releases it. Ack, guarded cleanup or purge removes it." width="560">

| # | From | To | Trigger | Condition of the write | Effect |
|---|---|---|---|---|---|
| 1 | Entry | Delayed | Future insert | Create-only | Wait |
| 2 | Entry | Visible | Due insert | Create-only | Offer |
| 3 | Delayed | Visible | Deadline | None | Offer |
| 4 | Visible | Bound | Bind | Header `If-Match` | Count returned IDs |
| 5 | Bound | Visible | Release or expiry | `If-Match` or no write | Reoffer |
| 6 | Bound | Delayed | Delayed abandon | Header `If-Match` | Change visibility |
| 7 | Bound | Absent | Ack | Header `If-Match` | Consume |
| 8 | Visible | Absent | Orphan `QueueMessage` set or stale cleanup | Header `If-Match` | Discard |
| 9 | Delayed, Visible | Absent | Purge | Tombstone `If-Match` | Remove |
| 10 | Visible | Visible | Retention | Header `If-Match` | No attempt or consumption |

## 5. Traces

Times are Pacific. Letters abbreviate UUIDs and ETags in `tree:order-42`.

| Time | Event before the first turn | Stored result |
|---|---|---|
| 10:00:00 | A receives `Approve` for `order-42` before start. | Message 6 |
| 10:00:01 | A creates then deletes the provisional header. | Negative mark, 6 retained, no attempt |
| 10:00:02 | Start 7 clears the mark. A creates the header and binds 6 and 7. | Incarnation J, token T, attempt 1 each |
| 10:00:03 | A acks events 1 and 2 scheduling `ReserveLamp`. | Page 0, count 2, activity 2, both inputs gone |

| Time | Lost ack reply | Evidence |
|---|---|---|
| 10:00:05 | B binds completion 8. | Token U |
| 10:00:06 | B commits operation V but loses the reply. | `last_op_id = V`, no 8 |
| 10:00:07 | B reads V. A later ack with U uses W. | V succeeds. W fails because U is gone. |

## 6. Invariants

Check these after each committed turn.

1. Every bound ID identifies a message for that header's instance.
2. Each returned ID has a positive attempt count.
3. The current event count equals the sum of current page counts for this incarnation.
4. A released header has no membership.
5. A terminal execution retains its own completion time and event cursor evidence.
6. A cancelled activity has neither an item nor a separate body.

## 7. Failure cases

A stopped node loses its caches, not its committed batch.

| Failure | Result | Recovery |
|---|---|---|
| Stop before a write, including during paged reads | No new effect | Restart selection or read. |
| Enqueue committed before hand-off | Durable input | Discovery by 14 |
| Stop after provisional lock, binding or renewal | Deadline remains | Expiry and fresh selection |
| Stop before negative mark | All retained inputs persist | Rediscover and check for a start. |
| Stop between cleanup batches | Remaining messages persist | Reevaluate after expiry. |
| Ack or abandon stopped in flight | Whole batch or none | §3.9, otherwise expiry or discovery |
| Stop after ack before relay | Outbox persists | Use 15 §3.5 for active sources. Only deletion handles tombstoned sources under 16 §3.7. |
| Append stops after creating header | Empty record | Read empty or resume setup. |
| Append reply lost | Pages identify writer | §3.8 |
| Deletion or takeover wins | Header condition fails | Never reuse prior selection. |
| Worker completion races cancellation | One delete wins | Reconcile both documents under §3.4. |

## 8. Contract coverage

These are verification targets, not results.

| Validation group | Rule |
|---|---|
| `instance_creation`, `instance_locking` | §§3.1–3.4: materialization and exact membership |
| `capability_filtering`, `poison_message` | §§3.2, 3.6: filter first, preserve hidden attempts and return decode failures |
| `lock_expiration`, `atomicity`, `error_handling` | §§3.4–3.9: one winner, rollback and invalid tokens |
| `queue_semantics`, `long_polling` | §§3.1–3.2 and 14: delays, orphan cleanup and zero poll |
| `multi_execution`, `race_replay` | §§3.5, 3.8: independent histories and wake ordering |
| `kv_store`, `custom_status`, `cancellation` | §§3.3–3.4: ordered changes and paired deletes |

### Deviations from the contract

| Area | Difference |
|---|---|
| Partial fetch | Instead of all visible messages, §3.2 returns bounded membership with start and wake reservations. Later arrivals can miss the cutoff. |
| Size | §2 rejects oversized individual messages, turns, mandatory sets and attempt maps permanently. Even a failure ack may not fit. |
| Unknown enqueue | A lost reply followed by consumption before retry can duplicate a message, including after a late original send. SQL caller retries carry similar risk. |
| Remote visibility | Outbox commit precedes delivery. Direct child registration can miss concurrent deletion. Other nodes can discover messages later than a local poll. |
| Name reuse | Client messages and starts can survive deletion by name. Client-started children accept cancellations by parent ID even after reuse (15 §8). |
| Wire delay | Expiry after send cannot invalidate a still-matching ETag without another write. |

## 9. Cost

Estimates exclude retries, discovery and remote delivery. Count batches separately from individual writes.

| Call | Point reads | Queries | Writes | Batches |
|---|---|---|---|---|
| Enqueue | 0 | 0 | 1 | 0 |
| Fetch | 0–1 initial header, final check, missing bodies and pages | Due and optionally Keys | 1 existing, 2 new | 0 |
| Cleanup | Header misses | Due per selection | Provisional lock | 1 per chunk |
| Retention | Header miss | Due under lock, also before an existing lock | Lock and release or delete | 0 |
| Ack | Missing execution and start, one `read_many` for remaining cancellations if any | Keys on miss | 0 | 1 |
| Abandon | Missing token and messages | 0 | 1 immediate | 1 if delayed instead |
| Renew | 0–1 | 0 | 1 | 0 |
| Read | Header, optional execution and missing pages | 0 | 0 | 0 |
| Append | Header, execution and optional tail | 0 | 0–1 | 1 |

## 10. Open points

These decisions need evidence before implementation.

| # | Point | Proposal |
|---|---|---|
| 1 | Larger turns | Require immutable stage-specific page IDs, a fenced manifest and one commit point visible to workers and relays. Until then reject oversized turns. |
| 2 | SDK failure detail and encoded size | To confirm: inspect per-operation results and wire framing in `azure_data_cosmos` 1.1.2. |

## Source references

Duroxide 0.3.0 at the linked commit defines the following behavior.

| Topic | Source |
|---|---|
| Fetch and ack | [Provider](https://github.com/microsoft/duroxide/blob/5d9d53bb38c51bf2174a4ae8387016c55399703d/src/providers/mod.rs#L1131-L1511) |
| Release and history | [Provider](https://github.com/microsoft/duroxide/blob/5d9d53bb38c51bf2174a4ae8387016c55399703d/src/providers/mod.rs#L1512-L1701) |
| Renewal and enqueue | [Provider](https://github.com/microsoft/duroxide/blob/5d9d53bb38c51bf2174a4ae8387016c55399703d/src/providers/mod.rs#L2015-L2108) |
| Orphans | [SQLite](https://github.com/microsoft/duroxide/blob/5d9d53bb38c51bf2174a4ae8387016c55399703d/src/providers/sqlite.rs#L1038-L1119) |
| Projections | [SQLite](https://github.com/microsoft/duroxide/blob/5d9d53bb38c51bf2174a4ae8387016c55399703d/src/providers/sqlite.rs#L1193-L1573) |
