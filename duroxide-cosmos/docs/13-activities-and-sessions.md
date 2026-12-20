# Activities and sessions

**Detailed specification 13 · Duroxide provider for Azure Cosmos DB · Draft 1 (December 19, 2026)**

An activity stays in the logical partition of the instance that scheduled it. Its ack deletes the work item and inserts the optional completion in one transactional batch. For a session, the node locks the item first and dispatches it only after a conditional session-lock write succeeds.

See the [data model](10-data-model.md), [leases and locks](11-leases-and-locks.md), [orchestration turn](12-orchestration-turn.md), [work discovery](14-work-discovery.md) and [management and deletion](16-management-and-deletion.md).

## 1. Scope

One session directs activities across trees to one owner ID. Worker slots sharing that ID can run activities concurrently.

Every call below is an async method on `&self`. The result column gives `T` in `Result<T, ProviderError>`.

| Call and arguments | Result | Purpose |
|---|---|---|
| `enqueue_for_worker(_item: WorkItem)` | `()` | Insert one activity directly. |
| `fetch_work_item(lock_timeout: Duration, poll_timeout: Duration, session: Option<&SessionFetchConfig>, tag_filter: &TagFilter)` | `Option<(WorkItem, String, u32)>` | Return one item, lock token and count. |
| `ack_work_item(token: &str, completion: Option<WorkItem>)` | `()` | Consume the item with or without a completion. |
| `abandon_work_item(token: &str, delay: Option<Duration>, ignore_attempt: bool)` | `()` | Release the item now or defer it. |
| `renew_work_item_lock(token: &str, extend_for: Duration)` | `()` | Extend a live lock or report its loss. |
| `renew_session_lock(owner_ids: &[&str], extend_for: Duration, idle_timeout: Duration)` | `usize` | Count the live, non-idle sessions renewed for those owners. |
| `cleanup_orphaned_sessions(idle_timeout: Duration)` | `usize` | Count the expired sessions removed because no work names them. |

Specification 12 defines the turn batch that schedules and cancels activities. Specification 14 defines queues, range scans and forwarding.

## 2. Stored state

`P` denotes `partition_key(instance_id)` in `Work`. `S` denotes the partition key for `session_id` in `Leases`. Data model sections 2 and 3 define long keys and document IDs.

| Document | Key | Fields used here |
|---|---|---|
| `work_item` | `P` | `instance_id`, `execution_id`, `activity_id`, `enqueue_id`, `session_id`, `tag`, `item`, `has_body` |
| `work_item` scheduling and lock | `P` | `visible_at_ms`, `due_at_ms`, `lock_token`, `locked_until_ms`, `attempt_count`, `_etag` |
| `work_body` | `P` | Immutable `ActivityExecute` for a large input, with the same activity identity. |
| `orch_msg` | `P` | `instance_id`, `enqueue_id`, `visible_at_ms`, `kind`, `item`, `source_instance_id`, `source_seq` |
| `session_lock` | `S` | `session_id`, `owner_id`, `locked_until_ms`, `last_activity_at_ms`, `_etag` |
| `node` | `nodes` | Work discovery uses `owner_ids`, `accepts_sessions`, `tags` and `endpoint` to route a hint. |

Copy the **activity identity** `(instance_id, execution_id, activity_id)` from `ActivityExecute` fields `instance`, `execution_id` and `id`. Use the supplied scheduling event ID, not the queue position.

### 2.1 Additions to the data model

Add these fields to `work_body` alongside the common fields.

| Document | Field | Type and purpose |
|---|---|---|
| `work_body` | `instance_id`, `execution_id`, `activity_id` | String, number, number. Copy the activity identity for validation and deletion. |
| `work_body` | `enqueue_id` | String. Copy the item's value to distinguish reuse of the same activity identity after deletion. |
| `work_body` | `item` | Object. Store the entire serialized `ActivityExecute`, not just `input`. |

For the cleanup query, index `/type` and `/locked_until_ms` in `Leases`. The pending work query uses `/type` and `/session_id` in `Work`. None of the worker documents or session locks uses `ttl`.

### 2.2 State on a node

A restart discards these caches.

| Key | Contents | Use |
|---|---|---|
| Reference: `pk`, `id`, `_etag` | Scheduling fields and, when available, the full `work_item` for this ETag. | Select work and prepare a full replace. |
| Lock token | Locked document, current ETag, expiry and original session owner ID if known. | Serialize local renew, abandon and ack. |
| Session ID | Last `session_lock` and ETag, latest local activity time and a queue of pending writes. | Serialize local session writes across worker slots and heartbeat calls. |

Use the latest applicable Cosmos DB session token on reads, including tokens from hints. These tokens control read consistency per container, not activity ownership.

## 3. Algorithms

All point reads and queries below have no ETag condition. A create is create-only. A replace sends the full document and uses `If-Match` with the specified ETag. No worker operation checks a feed-range lease.

### 3.1 Common rules

Use the node's UTC clock in milliseconds. A lock is live only while `now < locked_until_ms`.

1. Check encoding and total request size before writing.
2. Reject a document above 2 MB or a batch above 100 operations or 2 MB.
3. Reject time or `u32` attempt overflow.
4. Before each submission under a lock, check the clock again.
5. On success, retain the new ETag and applicable Cosmos DB session token.
6. Identify the failing batch operation, not a dependent 424.

| Result | Action |
|---|---|
| Invalid input, serialization failure, corrupt data, size or constraint violation | Return permanent `ProviderError` with the operation and reason. |
| Invalid or lost lock token | Return permanent `ProviderError`. |
| 404, 409 or 412 during selection | Follow the call's conflict rules. |
| 429 | Honor the retry delay only within the remaining budget. Give renewal and ack priority over fetch. |
| 408, 503, timeout or lost connection after submission | Apply the lost-reply rule for that write. |
| Temporary storage failure, unresolved outcome or exhausted contention budget | Return retryable `ProviderError`. Never return an empty success for a storage failure. |

Bound retries, including SDK retries, by the earlier request or lock deadline. Repeat lost reads. An ETag tests version, not time.

### 3.2 Scheduling and `enqueue_for_worker`

Use the same encoding for a turn and a direct enqueue. The direct call needs no `instance` document.

1. Accept only `ActivityExecute`.
2. Determine `P` from `instance` and derive both document IDs from the activity identity.
3. Allocate `enqueue_id` in scheduling order, once for this submission.
4. Copy `session_id` and `tag` exactly, using null for absence.
5. Set `visible_at_ms` and `due_at_ms` to now.
6. Set `lock_token` and `locked_until_ms` to null and `attempt_count` to zero.
7. Measure the complete serialized `WorkItem` as UTF-8 JSON before wrapping it in a document.
8. Choose the representation below.

| Serialized size | `work_item.item` | `has_body` | `work_body` |
|---|---|---|---|
| At most 4 KiB (4,096 bytes) | Full object | `false` | Absent |
| Above 4 KiB | Null | `true` | Full object in `item` |

Use the turn batch with `If-Match` on the instance replace. Direct enqueue uses one create for inline work or one transactional batch otherwise.

| Order | Operation in `Work`, key `P` | Condition |
|---|---|---|
| 1 | Create `work_item`. | Create-only |
| 2 | If `has_body`, create `work_body`. | Create-only |

1. After commit, hand the reference to the local ready queue before returning `Ok(())`.
2. If the response lacks the item ETag, supply the address for a point read in `P` before locking.
3. If a create conflicts with another request's activity identity, return a permanent error. Never replace the existing item.
4. For a lost turn reply, use the turn's recovery procedure, not a separate worker enqueue.
5. For a lost direct reply, point-read `work_item` in `P`.
6. If its identity and `enqueue_id` match, the create committed. Schedule the current version and return success.
7. Otherwise report a retryable unknown outcome. Do not insert another copy to settle the first call.

An absent item may already have completed. Direct calls supply no deduplication key.

### 3.3 `fetch_work_item`: selection and waiting

Intersect tag and session eligibility. `DispatcherCapabilityFilter` applies to orchestration replay only.

| `TagFilter` | Null `tag` | Present `tag` |
|---|---|---|
| `DefaultOnly` (default) | Yes | No |
| `Tags(set)` | No | Exact member of `set` |
| `DefaultAnd(set)` | Yes | Exact member of `set` |
| `Any` | Yes | Yes |
| `None` | No | No |

Match opaque strings exactly. The set constructors accept one to five distinct tags.

| Fetch argument | No session | Live session owned by caller | Absent or expired session | Live session owned by another ID |
|---|---|---|---|---|
| `None` | Yes | No | No | No |
| `Some(config)` | Yes | Yes | Yes | No |

**Capacity.** The runtime counts distinct sessions in flight across worker slots, not stored locks.

1. Below `max_sessions_per_runtime` (default 10), the runtime passes `Some(config)`.
2. At capacity, it passes `None`. This excludes even sessions it already owns.
3. After fetch, it adds the activity and rechecks capacity.
4. If concurrent fetches exceeded capacity, it releases its reservation and calls `abandon_work_item(token, Some(100 ms), true)`.
5. When the last activity of a session finishes, the runtime frees that capacity.

`SessionFetchConfig` contains `owner_id: String` and `lock_timeout: Duration`, not a cap. Route by `owner_id`: either the shared `worker_node_id` or the worker slot's `work-{index}-{runtime_id}`.

**Long polling.** `poll_timeout` limits waiting for work. A zero poll can still lock available work.

1. If `tag_filter` is `None`, return `Ok(None)` without a storage request.
2. Set one deadline on a monotonic clock to entry time plus `poll_timeout`.
3. Move due references from the timer queue before examining the ready queue.
4. Among known eligible references, take the least `(visible_at_ms, enqueue_id)`. Break remaining ties by `(pk, id)`.
5. If scheduling fields or the full `work_item` are missing, point-read the item in `P`.
6. If the document is gone, drop that reference. If it changed, reconsider the returned version in order.
7. Check `visible_at_ms <= now` and either a null `lock_token` or `locked_until_ms <= now`.
8. If not due, retain the reference for `due_at_ms`. Recheck the tag and session tests on the full document.
9. For a plain item, run section 3.4. For a session item, run section 3.5.
10. On a skipped item or lost race, consider other ready references before waiting.

| Situation | Action |
|---|---|
| Filter mismatch | Retain for other callers or forward. Never increase `attempt_count`. |
| Empty zero poll | Return `Ok(None)` after one pass without waiting for the feed. |
| Empty positive poll | Register a waiter, then recheck before sleeping. Wake on work, timer or deadline. |
| Spurious wake or conflict | Keep the deadline. Skip failed versions for this pass. |
| Deadline without work | Return `Ok(None)` across all feed ranges. |
| Runtime drops fetch | Remove waiter and pending dispatch. Submitted writes may commit. |

Remote commits may wait for a hint, change feed or range scan. Time passing produces no change-feed event. Repeat the range scan for overdue items and deadlines through the next period.

### 3.4 `fetch_work_item`: locking one item

The replace decides a plain fetch. A session item still needs confirmation.

1. Validate the document identity and representation. If inline, decode `item` before the replace.
2. Generate a fresh `w` lock token using section 2 of [leases and locks](11-leases-and-locks.md).
3. Set `locked_until_ms` and `due_at_ms` to now plus the work-item `lock_timeout`.
4. Set `lock_token` and add one to `attempt_count`. Keep `visible_at_ms` unchanged.
5. Replace `work_item` in `P` with `If-Match` on the reference's ETag.
6. After success, cache the new ETag by token. Give work discovery the new expiry for the timer queue.
7. If `has_body`, point-read `work_body` in `P` using consistency information from the lock write.
8. Match the body's activity identity and `enqueue_id` to the locked version before decoding `item`.
9. Require `ActivityExecute` with matching identity, `session_id` and `tag`. Preserve `name` and `input` exactly.
10. If the lock has expired, do not dispatch. Make the reference eligible for recovery.
11. For a session item, return control to section 3.5. Otherwise return `Ok(Some((item, token, attempt_count)))`.

| Outcome | Action |
|---|---|
| Replace returns 404 | Drop this reference. Cancellation, deletion or another ack removed the item. |
| Replace returns 412 | Point-read `work_item` in `P`. Drop a missing item, schedule a future `due_at_ms`, or reinsert the current ready version. |
| Lost replace reply | Point-read `work_item` in `P`. Only the fresh token with a live expiry permits continuation. Never increment again to resolve uncertainty. |
| Missing or mismatched body | Point-read `work_item` again in `P`. A gone or replaced token ends this fetch attempt. A matching live lock with inconsistent data means corruption. |
| Invalid payload or failed body read after lock | Release with attempt undo under section 3.6. Report permanent corruption or retryable storage failure as applicable. |

**Poison handling.** Counts start at 1 on first fetch. Expiry and renewal preserve them.

1. If `attempt_count > max_attempts`, the runtime skips the activity handler. With the default limit of 10, this first happens at 11.
2. The runtime calls `ack_work_item` once with `ActivityFailed` and `ErrorDetails::Poison`.
3. The failure includes the counts, activity identity, name and serialized request. Store it unchanged.
4. If the ack fails to commit, expiry permits redelivery. The count alone never deletes work.

### 3.5 `fetch_work_item`: strict session fetch

Let `O` be `config.owner_id`. The session timeout is `config.lock_timeout`, independent of the work-item timeout. Use one local queue of writes per session ID, even when the node hosts multiple owner IDs.

1. **Check.** Consult the cached `session_lock` or point-read it in `S`. Record the version or absence.
2. If a different owner holds a live lock, forward the reference under section 3.6. Do not lock the item.
3. **Lock the item.** Complete section 3.4, including any body read.
4. Queue the locked item for confirmation with its token, ETag, expiry, `O`, session timeout and waiting caller.
5. When the session writer becomes free, take a group as described below.
6. Exclude expired locks and release dropped callers' items. If the group is empty, stop.
7. Recheck the known session version. If a different owner now holds it, release and forward the group.
8. Set `owner_id = O`, `locked_until_ms = now + config.lock_timeout` and `last_activity_at_ms = now`.
9. **Write the session lock.** In `S`, create `session_lock` if absent. Otherwise replace it with `If-Match` on the checked ETag.
10. **Dispatch.** On success, record the new session version and activity time. Return each still-live item to its own waiting caller.
11. **Release.** On 409 or 412, dispatch none of the group. Run section 3.6 for every item.

The successful session-lock write is the **commit point for session admission**. Unlike heartbeat, it can take an expired session for any eligible owner.

**One write for several items.**

1. Group only callers with the same session ID, owner ID and session timeout.
2. Close the group before submitting the write. Include only items whose lock writes already succeeded.
3. If a previous local write advanced the same owner's version, use its returned ETag for the new group.
4. Keep later arrivals for another conditional write. Do not delay the first caller to fill a group.
5. Serialize fetch confirmations, heartbeats and local cleanup deletes for `S`, including resolution of an unknown outcome.
6. Let different sessions proceed independently. Never hold the session writer while an activity runs.

| Session write outcome | Decision |
|---|---|
| Known success | Only the closed group qualifies. Its items may come from different trees. |
| Lost reply | Point-read `session_lock` in `S`. Check `owner_id = O` and a changed ETag, as in section 8 of specification 11. |
| Same owner and changed ETag | Require one serialized writer with no earlier unresolved write and matching expiry and activity time. |
| Ambiguous attribution or no previous ETag | Require fresh conditional confirmation. Owner equality alone cannot authorize dispatch. |
| Different owner, failed condition or no remaining budget | Release the items. Forward to a known live owner, or return the references to work discovery. Report unresolved storage failure as retryable. |

Suppress dispatch on known item loss. The session write cannot detect an intervening cancellation in `P`. The item delete still prevents completion.

### 3.6 Release and forward

Unlike abandon, internal release restores the original queue position.

1. For each live provisional lock, clear `lock_token` and `locked_until_ms`.
2. Restore `due_at_ms = visible_at_ms` without changing `visible_at_ms`.
3. Set `attempt_count = max(0, attempt_count - 1)`.
4. Replace `work_item` in `P` with `If-Match` on that lock's ETag.
5. On success, build a reference with the returned ETag. Never forward the provisional ETag.
6. On 404, drop the reference. On 412 or a lost reply, point-read `work_item` in `P`.
7. Retry the release only for the same live token. Otherwise use the stored version and its due time.
8. After a session conflict, point-read `session_lock` in `S` for the current owner.
9. Hand the reference, scheduling fields, applicable `Work` session token and preferred live owner ID to work discovery.

On initial owner mismatch, start at step 9. For a body error, stop after recovery. The peer hint conveys no ownership. Its receiver starts at section 3.3. Retain the reference for another offer or range scan if forwarding fails.

### 3.7 Resolve a work-item lock token

Ack, abandon and renewal use this procedure. The lock token encodes the partition key and document ID, not the item's ETag.

1. Reject malformed tokens and tokens of another kind permanently.
2. Serialize local calls for this token to prevent a renewal from replacing an ETag while ack uses it.
3. Use the cached locked version or point-read `work_item` in the token's `P` on a cache miss.
4. Check the document identity, exact `lock_token` and live `locked_until_ms`. Reject missing, different or expired tokens permanently.
5. Carry the matching version's ETag on the operation that changes the item.
6. On 412, point-read the item in `P`. A concurrent renewal may have preserved the token.
7. Only for the same live token, adopt the current ETag and retry within budget. Never adopt a replacement token.

Resolve uncertain renewals before trusting cached expiry.

### 3.8 `ack_work_item`

The completion targets the scheduling instance, never its parent. Its `instance` matches `work_item.instance_id`, so both map to `P`. Ack uses neither the outbox nor the session lock.

1. Resolve the work-item lock under section 3.7.
2. For `None`, skip to step 7.
3. Accept only `ActivityCompleted` or `ActivityFailed` for this activity identity.
4. Reject mismatches permanently. Compare with the item, not the latest execution.
5. Allocate `enqueue_id`. Set `visible_at_ms` to now and `kind` to the variant name.
6. Copy the completion into `item`. Set `source_instance_id` and `source_seq` to null.
7. Submit one transactional batch in `P` after rechecking the work-item deadline.

| Order | Operation in `Work`, key `P` | Condition |
|---|---|---|
| 1 | Delete `work_item`. | `If-Match` on the work-item lock's ETag |
| 2 | If `has_body`, delete `work_body`. | None. Operation 1 protects both deletes. |
| 3 | For `Some`, create `orch_msg` for `instance_id`. | Create-only |

1. On success, remove the cached lock and pending local reference.
2. For a session item, record the activity time in memory under section 3.12, including for `None`.
3. If present, hand the completion reference to the local ready queue before returning `Ok(())`.
4. If the instance already has a turn in progress, work discovery retains the new arrival for a later turn.

| Outcome | Effect and caller result |
|---|---|
| `work_item` delete fails with 404 | Permanent missing-item error, including cancellation and duplicate ack. No new completion. |
| `work_item` delete fails with 412 | No operation commits. Resolve under section 3.7. A takeover gives a permanent error. |
| Body delete fails with 404 | Rollback leaves the item locked. Report permanent inconsistent data. Do not omit the body delete. |
| Completion create conflicts | Rollback leaves the item locked. Report a permanent ID conflict, not success. |
| Ack starts after expiry, with or without takeover | Permanent error. Expiry alone needs no ETag change. |
| Session expired or another owner took it | No effect on a live work-item token. |

**Lost reply.** Do not apply the instance's `last_ack_token` rule to a worker ack.

1. Point-read `work_item` in `P`, bypassing the local cache.
2. If the same live token remains, resubmit the batch with the matching ETag and the same completion.
3. If the item is gone, return the permanent missing-item error. Do not infer whether cancellation or ack removed it.
4. If the token changed or expired, return a permanent lock error.
5. If the read cannot resolve the outcome within budget, return a retryable error.

The runtime makes at most five ordinary ack calls. A permanent error after a retryable error leaves the result uncertain. The runtime then neither abandons nor resends the result.

### 3.9 Cancellation in `ack_orchestration_item`

Cancellation addresses `ScheduledActivityIdentifier`, not a token. It removes even locked or delayed work. A status change alone never cancels an activity.

1. Deduplicate `cancelled_activities` by activity identity. Require the scheduling instance's partition key `P`.
2. Suppress both creates for any activity that the same turn schedules and cancels.
3. For each prior activity, use the stored representation or point-read `work_item` in `P` to determine `has_body`.
4. Use the `Work` consistency information from the instance lock to cover earlier scheduling turns.
5. For an absent prior activity, omit the pair of deletes. A cancellation of an unknown identity is harmless.
6. Include the following operations in the turn batch, even if `history_delta` is empty.

| Order within the cancellation | Operation in `Work`, key `P` | Condition |
|---|---|---|
| 1 | Delete the matching `work_item`. | None on the item. The turn's instance replace carries `If-Match`. |
| 2 | If `has_body`, delete the matching `work_body`. | None |

1. If cancellation commits first, invalidate local references. Subsequent worker renew, abandon and ack fail permanently.
2. If the worker ack wins first, the item delete returns 404. The entire turn batch rolls back.
3. Confirm which delete failed. For a missing item, rebuild the turn batch without that item's two deletes.
4. Keep all other changes and the live instance lock check. Do not remove the earlier completion.
5. If only the body is missing, report permanent corruption. Do not split the cancellation into a later batch.
6. For an unknown turn outcome, resolve the turn ack before rebuilding anything.

Force deletion follows specification 16. A tombstone alone does not invalidate a work-item ETag. Remove work items and their bodies before the final cleanup of `orch_msg` documents. A late ack can win before item removal, but cannot insert a completion after its item disappears.

### 3.10 `abandon_work_item`

1. Resolve the live token under section 3.7.
2. Set `visible_at_ms` to now plus `delay`, using zero for `None`. Set `due_at_ms = visible_at_ms`.
3. Clear `lock_token` and `locked_until_ms`.
4. If `ignore_attempt`, subtract one from `attempt_count` with a floor of zero. Otherwise preserve it.
5. Replace `work_item` in `P` with `If-Match` on the lock's ETag. Preserve payload, routing and `enqueue_id`.
6. Schedule the returned version by its new due time before returning `Ok(())`.

After a lost reply, point-read the item in `P`. Retry only with the same live token and original target time. A cleared token with the intended values can also reflect another concurrent abandon. If the outcome is uncertain, return a retryable error. Never subtract again from a later delivery. A new call with a cleared token fails permanently.

### 3.11 `renew_work_item_lock`

1. Resolve the live token under section 3.7.
2. Set `locked_until_ms` and `due_at_ms` to now plus `extend_for`, not the previous expiry plus `extend_for`.
3. Replace `work_item` in `P` with `If-Match` on the current lock's ETag. Change no other application field.
4. Update the token cache and timer queue. Record local session activity and return `Ok(())`.

After a lost reply, point-read the item in `P`. Adopt the stored ETag and expiry for the same live token. If the expiry covers the requested time, finish step 4. Otherwise retry while live. A missing item or lost token gives a permanent error. The runtime treats permanent failure or exhausted renewal time as cancellation and discards the result.

### 3.12 `renew_session_lock`

The runtime normally requests a 30-second extension every 25 seconds. Its default idle timeout is 300 seconds. Fetch records activity in `session_lock`. Successful item renewal and ack update the node's activity time in memory, without writing `S`.

1. Deduplicate `owner_ids`. If empty, return `Ok(0)`.
2. Enumerate cached sessions for those owner IDs once each. Enter each session's local writer in turn.
3. Recheck `owner_id` and `locked_until_ms > now`. Never reacquire an expired session here.
4. Take the later of `last_activity_at_ms` and the local activity time for this ownership.
5. If `last_activity + idle_timeout <= now`, skip this session. A zero idle timeout skips all sessions.
6. Replace `session_lock` in `S` with `If-Match` on the cached ETag.
7. In that replace, set `locked_until_ms = now + extend_for` and `last_activity_at_ms = last_activity`.
8. Cache the returned version. Preserve any newer local activity that arrived during the write.
9. Count each successful renewal once. Return `Ok(count)` across all requested owners.

Heartbeat itself is not activity. Record local activity only for a known original owner matching the live cached owner. Discard it on ownership loss. Restart forgets cached sessions.

On 404 or 412, point-read `session_lock` in `S`. Skip absent, expired or differently owned locks. Recheck eligibility before retrying for the same owner. Resolve lost replies as in section 3.5, without creating or taking a lock. On unresolved failure, return an error rather than a partial count. Earlier renewals stand.

### 3.13 `cleanup_orphaned_sessions`

Any node may remove any owner's expired session. This call uses expiry and pending work, not `idle_timeout`. The runtime calls it every 300 seconds by default.

1. Fix a cutoff at entry. Query all `Leases` partitions for `type = session_lock` and `locked_until_ms < cutoff`.
2. Read every page, retaining `session_id`, `pk`, `id` and `_etag`. Group distinct session IDs into bounded lists.
3. For each list, query all `Work` partitions for `type = work_item` and `session_id` in that list.
4. Read every page before deciding absence. Include locked, delayed and ready items regardless of tag.
5. Exclude every session the work query returned. If a query fails, delete nothing from its incomplete list.
6. Through the local session writer, delete each remaining `session_lock` in `S` with `If-Match` on the query ETag.
7. Count successful deletes. Skip 404 and 412 without counting. Invalidate only the removed cache version.
8. Return `Ok(count)`. For a lost delete reply, point-read `S` and retry only against the same expired version.

If a lost reply leaves removal unattributable, return a retryable error. Another sweep can finish. A new session-lock write changes the ETag and defeats the stale delete. A new work item alone does not. If it arrives after the query, cleanup can delete the expired lock despite pending work. The item survives. Its next fetch creates the lock or retries after a failed replace.

## 4. State machines

The [work-item state machine](11-leases-and-locks.md#52-state-machine) applies unchanged: Delayed, Ready, Locked, Completed and Cancelled. Provisional ownership is still Locked in `Work`. The fetch machine below records what that lock permits.

### 4.1 One strict session fetch

| State | Meaning |
|---|---|
| Checked | The tag and session checks permit a lock attempt. |
| Item locked | The provisional token exists. The runtime has not received it. |
| Confirmed | Session written. The group that includes this item passed the session condition. |
| Dispatched | The worker slot received the item. |
| Released | No dispatch. The fetch has no remaining right to use the item. |

<img src="diagrams/sm-13-fetch.svg" alt="The node checks eligibility, locks the item and writes the session lock before dispatch. A failed condition or lost item ends the fetch without dispatch." width="560">

| # | From | To | Trigger | Condition of the write | Effect |
|---|---|---|---|---|---|
| 1 | None | Checked | Eligible reference | No write | Keep session version or absence. |
| 2 | Checked | Item locked | Lock item | `If-Match` in `P` | Fresh token, expiry and one more attempt. |
| 3 | Item locked | Confirmed | Confirm group | Create or `If-Match` in `S` | Record owner, expiry and activity. |
| 4 | Confirmed | Dispatched | Live item and waiting caller | No write | Return tuple once. |
| 5 | Checked | Released | Item gone or changed | Failed item condition | Reconsider current reference. |
| 6 | Item locked | Released | Confirmation refused or body invalid | `If-Match` in `P` if still held | Undo attempt on release. Forward on ownership conflict. |
| 7 | Item locked or Confirmed | Released | Caller gone or item lost | `If-Match` if still live, otherwise no write | Release or leave recovery to expiry. |

### 4.2 One session as a node sees it

Track one owner ID here. The [stored session machine](11-leases-and-locks.md#62-state-machine) has no Idle state. Idle affects heartbeat only.

| State | Meaning |
|---|---|
| Not known | No local record. |
| Owned | The last confirmed version names this owner and is live and non-idle locally. |
| Idle | The lock still appears live, but activity is too old for heartbeat. |
| Lost | Expired, absent or held by another owner. |

<img src="diagrams/sm-13-session.svg" alt="A session starts unknown. A fetch establishes ownership. Inactivity stops heartbeat. Renewed activity can end idleness. After loss, only a fetch can take ownership again." width="560">

| # | From | To | Trigger | Condition of the write | Effect |
|---|---|---|---|---|---|
| 1 | None | Not known | Node starts | No write | Empty cache. |
| 2 | Not known or Lost | Owned | Session fetch succeeds | Create or `If-Match` in `S` | Cache owner and ETag. |
| 3 | Owned | Owned | Fetch or heartbeat | `If-Match` in `S` | Update expiry and ETag. |
| 4 | Owned | Idle | Idle cutoff reached | No write | Skip heartbeat. |
| 5 | Idle | Owned | Fetch, item renewal or ack while live | `If-Match` in `S` for fetch, in `P` otherwise | Record activity. |
| 6 | Not known, Owned or Idle | Lost | Expiry, missing lock or another owner | No write or failed condition | Stop heartbeat for this owner. Keep existing work-item locks. |
| 7 | Lost | Not known | Evict stale record | No write | Forget old activity. |

## 5. Traces

All times are Pacific time. Each trace starts independently with `ReserveLamp` in execution 1 of `order-42`. Item numbers are `activity_id` values. Tokens and ETags use short labels.

### 5.1 Normal activity

| Step | Time | Action and stored result |
|---|---|---|
| 1 | 10:00:00 | A commits a turn in `tree:order-42`. Its 5 KiB request creates `work_item` 2 and `work_body` 2. Count 0. |
| 2 | 10:00:01 | C forwards a reference to B. B matches the tag and replaces item 2. Token `t2`, ETag `e2`, count 1, due 10:00:31. |
| 3 | 10:00:02 | B reads body 2. No session applies. The worker slot runs `ReserveLamp`. |
| 4 | 10:00:05 | B deletes item 2 with `If-Match: e2`, deletes body 2 and creates one `ActivityCompleted` in `orch_msg`. |
| 5 | 10:00:06 | A fetches the completion. Its next turn records the result. |

### 5.2 A stalls and B takes `scanner-7`

| Step | Time | Action and stored result |
|---|---|---|
| 1 | 10:00:25 | A locks item 7 until 10:01:25. Its confirmation sets owner A until 10:00:55, ETag `e5`. |
| 2 | 10:00:27 | A checks `e5` for item 8 and stalls before locking it. |
| 3 | 10:00:56 | C offers item 9 to B. B locks it and replaces `e5` with owner B until 10:01:26, ETag `e6`. |
| 4 | 10:01:02 | A resumes and locks item 8 at count 1. Its session replace with `If-Match: e5` fails with 412. |
| 5 | 10:01:02 | A conditionally releases item 8 at count 0. A reads `e6` and forwards the new item reference to B. |
| 6 | 10:01:03 | B locks item 8 at count 1 and replaces `e6` before dispatch. |
| 7 | 10:01:04 | A can still ack item 7. The ack changes no document in `Leases`. |

### 5.3 Lost ack reply

| Step | Time | Action and stored result |
|---|---|---|
| 1 | 10:00:05 | B sends the ack for inline item 2 with token `t2`. The batch deletes item 2 and creates one `orch_msg`. |
| 2 | 10:00:06 | B loses the response. The recovery read times out. The provider returns a retryable error. |
| 3 | 10:00:07 | B retries with `t2`. The item is absent. The permanent error leaves the runtime uncertain. Only one completion exists. |

### 5.4 Cancellation beats ack

| Step | Time | Action and stored result |
|---|---|---|
| 1 | 10:00:05 | B holds item 2 with ETag `e2`. A cancels `(order-42, 1, 2)` in its turn batch. |
| 2 | 10:00:06 | A's conditional instance replace commits with the item and body deletes. |
| 3 | 10:00:07 | B's item delete returns 404. The batch inserts no `orch_msg`. B gets a permanent error. |

## 6. Invariants

Check these properties on committed versions, not on references.

1. Each activity identity has at most one `work_item` in its scheduling instance's logical partition.
2. A `work_body` exists exactly when its matching `work_item` has `has_body = true` and `item = null`.
3. The serialized request agrees with the stored activity identity, `session_id` and `tag`.
4. A `work_item` has both lock fields null or both set.
5. `due_at_ms` equals `locked_until_ms` when set and `visible_at_ms` otherwise.
6. `attempt_count` is nonnegative and a locked item has at least one attempt.
7. A successful worker ack removes one item and creates at most one completion in the same batch.
8. Each stored `session_lock` names exactly one owner ID.

## 7. Failure cases

A crash loses local state and does not roll back a submitted request. The same rules apply if shutdown drops a call.

| Failure | Result | Recovery |
|---|---|---|
| Before a write, including after selection or a point read | No change from that step. | Retry from storage. |
| During enqueue, ack or cancellation | All batch operations commit or none do. | Use the matching lost-reply procedure. |
| After commit, before local notification | Durable change without a hint. | Feed and range scan find remaining work. Stale references fail their condition. |
| After item lock, before body read, confirmation or release | One attempt remains charged without dispatch. | Expiry permits another fetch. |
| After session confirmation, before dispatch | Both locks can outlive the node. | Recover each independently at expiry. |
| Partway through group release | Some items remain locked. | Released items are ready. Others expire. |
| After release, before owner read or forwarding | No hint reaches the owner. | Work discovery offers the released version again. |
| After activity side effects, before ack | A retry may repeat the effect. | The activity must tolerate redelivery. |
| During abandon or renewal | Old or new deadline survives. | Read the current token and due time. Never replay against a new token. |
| After renewal or ack, before heartbeat | Local activity time disappears. | Session may expire sooner. Work-item results stand. |
| Between heartbeat writes or cleanup pages and deletes | Some independent changes may stand. | The next call reevaluates eligibility. |
| After a conflict, before a retry | The rejected request changed nothing. | Resume from current state, not the failed ETag. |

## 8. Contract coverage

These are design expectations for the shared validation suite, not test results.

| Validation module or group | How the design meets it |
|---|---|
| `sessions` | Sections 3.3–3.6 cover shared IDs, mixed work, FIFO and takeover. Sections 3.8–3.13 separate the two expiries, refresh activity and count renewals and removals. |
| `lock_expiration` | A live renewal moves both deadlines. Invalid, expired and consumed tokens fail. Abandon supports immediate and delayed visibility. |
| `poison_message` | Counts start at 1 per item, increase on redelivery and survive ignored abandon followed by refetch without a net increase. |
| `queue_semantics` | Peek-lock hides the item. Visibility precedes enqueue order, including after a 1 ms deferral. Ack publishes the completion locally before returning. |
| `cancellation` | Preserve uncancelled work even with terminal or absent metadata. Delete exact triples, including locked items, and support `ack_work_item(token, None)`. |
| `tag_filtering` | Apply all five modes before locking. Preserve tags through direct enqueue, turn ack and abandon. |
| `capability_filtering` | Orchestration only. Worker fetch does not test the execution's version. |
| `atomicity`: `test_multi_operation_atomic_ack` | Publish all three activities in the turn batch, never individually. |
| `atomicity`: `test_ack_work_item_duplicate_rejected` | A second delete fails permanently. Only one completion appears. |
| `long_polling` | Select `test_long_poll_work_item_waits_for_timeout`: an empty 500 ms wait must not end early. The short-poll alternative does not apply. |
| `deletion` | Removal invalidates the old token even after reuse of the instance ID. |

### Deviations from the contract

| Requirement or reference behavior | Difference |
|---|---|
| Atomic session fetch | The provisional lock is visible before confirmation. A crash can consume an extra attempt. Cancellation or takeover of the item can intervene before confirmation. |
| Live lock at commit | The node checks time before submission. An unchanged version permits an in-flight write to commit after expiry. |
| Immediate visibility | Another process can miss committed work on a zero poll until discovery catches up. |
| Heartbeat all active sessions | Only cached sessions participate. Restart or activity on another node can shorten affinity because item renewal and ack update memory first. |
| Cleanup only without pending work | A stale query or concurrent enqueue can hide a reference. Cleanup may remove the expired session record, never the work. |
| Unbounded request types | Oversized requests fail permanently. A poison failure embedding the original request can exceed the limit even when the request fitted. |
| SQLite direct enqueue and completion | No second pending copy of the same activity identity. Reject mismatched completion identities instead of routing elsewhere. |
| SQLite abandon | Reject an expired token even before takeover. SQLite permits abandon until the token changes. |

## 9. Cost

These request counts are estimates without contention. Writes exclude operations inside batches. A cold token cache adds one point read per token resolution.

| Call | Point reads | Queries | Writes | Batches |
|---|---:|---:|---:|---:|
| Direct enqueue, inline / separate body | 0 | 0 | 1 / 0 | 0 / 1 |
| Turn scheduling or cancellation, per item | 0–1 | 0 | 0 | 0 extra, 1–2 operations in turn |
| Empty poll | 0 | 0 | 0 | 0 |
| Plain fetch | 0–1 for item, 1 if separate body | 0 | 1 | 0 |
| Session confirmation, per group | 0–1 | 0 | 1 | 0 |
| Refused confirmation, additional | 1 for owner | 0 | 1 release per item | 0 |
| Ack | 0 | 0 | 0 | 1, with 1–3 operations |
| Abandon or item renewal | 0 | 0 | 1 | 0 |
| Heartbeat | 0 | 0 | 1 per eligible session | 0 |
| Cleanup | 0 | 1 across `Leases`, 1 across `Work` per list | 1 per orphan | 0 |

Queries can cost several requests per partition and page. Set the SDK fan-out limit to cover the physical partitions, including counts above 100. Measure cleanup separately from feed reads, retries and peer traffic.

## 10. Open points

The following points need confirmation before implementation.

| # | Point | Proposal |
|---|---|---|
| 1 | Rust SDK failed batch reporting, to confirm | Verify operation index, 404, 412 and dependent 424 results against a live account. |
| 2 | Session consistency after a lost reply, to confirm | Inject stale reads and lost replies. Require another conditional confirmation when evidence is ambiguous. |
| 3 | Cleanup query cost and timing, to confirm | Measure page counts, RU and latency with 100 session IDs per list initially. |
| 4 | Poison result size | Budget for JSON escaping and error details before admitting large activities. Define an explicit supported input ceiling. |

## Source references

The Duroxide links use the same 0.3.0 commit.

| Topic | Source |
|---|---|
| Routing and payload | [Tags](https://github.com/microsoft/duroxide/blob/5d9d53bb38c51bf2174a4ae8387016c55399703d/src/providers/mod.rs#L17-L104), [sessions](https://github.com/microsoft/duroxide/blob/5d9d53bb38c51bf2174a4ae8387016c55399703d/src/providers/mod.rs#L198-L225), [activity variants](https://github.com/microsoft/duroxide/blob/5d9d53bb38c51bf2174a4ae8387016c55399703d/src/providers/mod.rs#L456-L493) |
| All seven calls | [Worker contract](https://github.com/microsoft/duroxide/blob/5d9d53bb38c51bf2174a4ae8387016c55399703d/src/providers/mod.rs#L1703-L2014) |
| Runtime | [Defaults](https://github.com/microsoft/duroxide/blob/5d9d53bb38c51bf2174a4ae8387016c55399703d/src/runtime/mod.rs#L355-L378), [admission and poison](https://github.com/microsoft/duroxide/blob/5d9d53bb38c51bf2174a4ae8387016c55399703d/src/runtime/dispatchers/worker.rs#L197-L484), [ack retries](https://github.com/microsoft/duroxide/blob/5d9d53bb38c51bf2174a4ae8387016c55399703d/src/runtime/dispatchers/worker.rs#L838-L881), [session manager](https://github.com/microsoft/duroxide/blob/5d9d53bb38c51bf2174a4ae8387016c55399703d/src/runtime/dispatchers/worker.rs#L1275-L1349) |
| SQLite | [Worker operations](https://github.com/microsoft/duroxide/blob/5d9d53bb38c51bf2174a4ae8387016c55399703d/src/providers/sqlite.rs#L1763-L2179), [session operations](https://github.com/microsoft/duroxide/blob/5d9d53bb38c51bf2174a4ae8387016c55399703d/src/providers/sqlite.rs#L2271-L2341) |
| Validation | [Independent locks](https://github.com/microsoft/duroxide/blob/5d9d53bb38c51bf2174a4ae8387016c55399703d/src/provider_validation/sessions.rs#L1277-L1546), [duplicate ack](https://github.com/microsoft/duroxide/blob/5d9d53bb38c51bf2174a4ae8387016c55399703d/src/provider_validation/atomicity.rs#L469-L530), [cancellation](https://github.com/microsoft/duroxide/blob/5d9d53bb38c51bf2174a4ae8387016c55399703d/src/provider_validation/cancellation.rs#L701-L1256), [ordering](https://github.com/microsoft/duroxide/blob/5d9d53bb38c51bf2174a4ae8387016c55399703d/src/provider_validation/queue_semantics.rs#L121-L295) |
| Worker tests | [Tags](https://github.com/microsoft/duroxide/blob/5d9d53bb38c51bf2174a4ae8387016c55399703d/src/provider_validation/tag_filtering.rs#L28-L643), [expiry](https://github.com/microsoft/duroxide/blob/5d9d53bb38c51bf2174a4ae8387016c55399703d/src/provider_validation/lock_expiration.rs#L251-L705), [attempts](https://github.com/microsoft/duroxide/blob/5d9d53bb38c51bf2174a4ae8387016c55399703d/src/provider_validation/poison_message.rs#L344-L765), [long polling](https://github.com/microsoft/duroxide/blob/5d9d53bb38c51bf2174a4ae8387016c55399703d/src/provider_validation/long_polling.rs#L101-L146), [cleanup and activity](https://github.com/microsoft/duroxide/blob/5d9d53bb38c51bf2174a4ae8387016c55399703d/src/provider_validation/sessions.rs#L469-L765) |
| Storage references reviewed December 20, 2026 | [Batch operations](https://learn.microsoft.com/en-us/azure/cosmos-db/transactional-batch), [Rust SDK](https://docs.rs/azure_data_cosmos/1.1.2/azure_data_cosmos/clients/struct.ContainerClient.html) |
