# Activities and sessions

**Detailed specification 13 · Duroxide provider for Azure Cosmos DB · Draft 2 (December 19, 2026)**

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

`P` is `partition_key(instance_id)` in `Work`. `S` is the key of `session_lock` for `session_id` in `Leases`. Use 10 §§2–5 for keys and fields.

### 2.1 Identity

The **activity identity** combines the header's `incarnation` with `ActivityExecute` fields `(instance, execution_id, id)`. Here `id` is the scheduling event ID. Only instance recreation changes the incarnation.

| Document | ID in `P` |
|---|---|
| Request | `work_item\|<key(instance_id)>\|<incarnation>\|<execution_id>\|<activity_id>` |
| Separate body | `work_body\|<key(instance_id)>\|<incarnation>\|<execution_id>\|<activity_id>` |
| Completion | `orch_msg\|<key(instance_id)>\|<enqueue_id>` |

Read the header first to derive owned IDs by name. Never redirect an exact reference or lock token to a new incarnation.

### 2.2 State on a node

A restart discards these caches.

| Key | Cached state |
|---|---|
| Reference: `pk`, `id`, `_etag` | Scheduling fields and optional full `work_item` for this ETag. |
| Lock token | Locked version, expiry and pending writes. |
| Session ID | Last `session_lock` and ETag, local activity time and pending writes. |

Use the latest applicable Cosmos DB session token on reads, including tokens from hints. It controls consistency, not ownership. Pass every session observation to 14 §3.4.

## 3. Algorithms

All point reads and queries below have no ETag condition. A create is create-only. A replace sends the full document with `If-Match` on its source ETag. No worker operation checks a feed-range lease.

### 3.1 Common rules

Use the node's UTC clock in milliseconds. A lock is live only while `now < locked_until_ms`.

1. Allocate a UUID `op_id` per writing call and a separate `release_op_id` per provisional token (§3.6).
2. Reuse each ID only for retries of its operation.
3. Measure encoded bytes including escaping, IDs, conditions and batch framing.
4. Reject a document above 2 MB or a batch above 100 operations or 2 MB.
5. Reject time or `u32` attempt overflow.
6. Before every send under a lock, check the clock again.
7. On success, retain the returned version and applicable Cosmos DB session token.
8. Before returning success, hand proved effects to the local queues as 14 §3.5 defines.

Follow 14 §3.4 for every lock and renewal, including provisional locks. Reserve expiry tracking before submission. Pass the token or session version and expiry. Retire matching reservations on ack, abandon, release or proved loss. Preserve uncertain ones.

| Result | Action |
|---|---|
| Invalid input, serialization failure, corrupt data, size or constraint violation | Return permanent `ProviderError` with the operation and reason. |
| Invalid or lost lock token | Return permanent `ProviderError`. |
| 404, 409 or 412 during selection | Follow the call's conflict rules. |
| 429 or 449 | Apply the request budgets of 14 §3.10, including the service retry delay. |
| 408, 503, timeout or lost connection after submission | Apply the lost-reply rule for that write. |
| Temporary storage failure, unresolved outcome or exhausted contention budget | Return retryable `ProviderError`. Never return an empty success for a storage failure. |

Find the first failed batch operation, not a dependent 424. After a timeout, neither 404 nor 409 proves rollback of the earlier request. Apply 11 §§7–8 before classifying a conflict. Retry lost reads within budget. An ETag tests version, not time.

### 3.2 Scheduling and `enqueue_for_worker`

**Encoding.** A turn supplies the locked header and the turn ack's `op_id`. A direct call obtains the header as described below.

1. Accept only `ActivityExecute`.
2. Match `instance` to the header's `instance_id`.
3. Derive both IDs from the activity identity in §2.1.
4. Set the item's `op_id` to the creating call's ID.
5. Allocate `enqueue_id` in scheduling order under 10 §3.
6. Copy `session_id` and `tag` exactly, using null for absence.
7. Set `visible_at_ms` and `due_at_ms` to now.
8. Set both lock fields and `last_op_id` to null.
9. Set `attempt_count` to zero.
10. Measure the complete serialized `WorkItem` as UTF-8 JSON before wrapping it in a document.
11. Choose the representation below.

| Serialized size | `work_item.item` | `has_body` | `work_body` |
|---|---|---|---|
| At most 4 KiB (4,096 bytes) | Full object | `false` | Absent |
| Above 4 KiB | Null | `true` | Full object in `item` |

Copy the four identity fields and `enqueue_id` into a separate body. Never rewrite it on a lock change. Check the size of the locked form too. Reserve space for the largest token, dates and count. Check that the encoded poison completion fits §3.8 using maximum count widths. Reject an unsendable request before scheduling.

**Turn.** Return the encoded creates to 12 §3.4. Only that batch publishes them. The turn resolves any lost reply. Never call the direct helper to repair a turn.

**Direct call only.** An activity can precede its orchestration. Create no start or execution. The header condition prevents delayed inserts behind a tombstone.

1. Reject any variant other than `ActivityExecute`.
2. Point-read `instance` in `P`.
3. Obtain an eligible header and ETag as follows.
4. Encode the request for that incarnation once.
5. Submit one transactional batch in `P`.

| Header observation | Decision |
|---|---|
| Absent | Create an unmaterialized `instance` in `P` using 12 §2 with empty `locked_messages` and null lock fields. |
| Active, no live turn | Use the whole header, including any expired token and `last_op_id`. |
| Live turn | Return retryable contention. Do not attach work to a provisional header that a fetch may discard. |
| Tombstone | Reject the enqueue permanently for this incarnation. |

| Order | Operation in `Work`, key `P` | Condition |
|---|---|---|
| 1 | Replace `instance` unchanged. | `If-Match` on the header ETag |
| 2 | Create `work_item`. | Create-only |
| 3 | If `has_body`, create `work_body`. | Create-only |

On header create conflict or timeout, point-read the header in `P` again. Return retryable uncertainty if still absent. A crash leaves a reusable lock record.

On batch success apply §3.1 and return `Ok(())`. On header 412 reread in `P`. Retry only for the same eligible incarnation. A definite item or body conflict is permanent.

**Unknown create.** Point-read the exact `work_item` in `P`, including after a subsequent failed condition.

| Observation | Decision |
|---|---|
| Same `op_id` and identity | Hand off the observed item version. Return success even if already locked. |
| Another `op_id` | Permanent duplicate identity. Never replace it. |
| Missing item | Point-read the header in `P`. Retry the same create IDs against the same eligible incarnation. |
| Previously existing header gone, replaced or tombstoned | Stop. Never insert against another incarnation. Return permanent loss of the target. |

A missing request can mean that a worker already consumed it. The retry can create it again. No receipt outlives the item.

### 3.3 `fetch_work_item`: validation of the selected item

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

**Entry from 14 §3.7.** Zero permits storage requests without waiting for new work. During worker admission, a positive poll deadline limits only starting new item or session lock writes, including retries. It never cancels reconciliation, body loading, release or a committed fetch. Bound those requests separately.

1. Use the full `work_item` for the candidate ETag or point-read it in `P`.
2. Check `type`, schema version, `pk` and the ID derived from all four stored identity fields.
3. Check that the lock fields are both null or both set.
4. Verify `due_at_ms` against the lock expiry if set, otherwise against `visible_at_ms`.
5. Verify that `has_body` agrees with a null `item`.
6. Apply the first matching outcome below to that exact version.

| Observation | Return to discovery or continue |
|---|---|
| Missing on read | Missing. Retire this reference. |
| Different ETag or different observed scheduling fields | Changed. Supply the new version for selection in visibility order. Discard the old payload and session check. |
| Suppressed under §3.4 | Skip without locking. |
| Inconsistent stored fields | Permanent corruption under §3.4. |
| `visible_at_ms > now` on this node | Deferred until visibility, even for a local write or a hint. |
| `locked_until_ms > now` | Deferred until the recorded expiry. |
| Tag or session argument excludes this item | Incompatible. No write and no attempt. |
| `session_id` is null | Lock under §3.4. |
| Otherwise | Check the session under §3.5 before locking. |

Repeat these checks immediately before the item lock write. If the poll deadline prevents submission, return the reservation to 14 §3.7. Never reuse old fields with a new ETag.

### 3.4 `fetch_work_item`: locking one item

The replace decides a plain fetch. A session item still needs confirmation.

1. For inline work, decode and validate `item` before writing.
2. Set a fresh `w` lock token as specified in 11 §2.
3. Set `locked_until_ms` and `due_at_ms` to now plus the work-item `lock_timeout`.
4. Add one to `attempt_count`, preserving all other fields including `visible_at_ms` and `op_id`.
5. Replace `work_item` in `P` with `If-Match` on the validated ETag.
6. Cache the resulting version by token under §3.1.
7. If `has_body`, point-read `work_body` in `P` through at least the lock write's session token.
8. Match the body's identity and `enqueue_id` to the locked version.
9. Decode and validate the separate `item`, if present.
10. Check only that the caller still waits and `now < work_item.locked_until_ms`.
11. For session work, continue with §3.5 before returning anything.
12. Otherwise return `Ok(Some((item, token, attempt_count)))` from this lock.

Require `ActivityExecute` with matching triple, `session_id` and `tag`. Preserve `name` and `input`. Checking `enqueue_id` detects direct recreation of the same triple **within** one incarnation before the body read.

| Outcome | Action |
|---|---|
| Replace returns 404 | Drop this reference. Cancellation, deletion or another ack removed the item. |
| Replace returns 412 | Point-read `work_item` in `P`. Return Missing or Changed to §3.3. Restart selection, including session and tag checks. |
| Lost replace reply | Point-read `work_item` in `P`. Only this fresh token with a live expiry permits continuation. Never increment again to resolve uncertainty. |
| Unproved lock, caller gone or item expired | Never dispatch. Release proved live tokens under §3.6. Return expired references to 14 §3.4. Resume waiting callers under 14 §3.7. |
| Missing or mismatched body | Point-read `work_item` again in `P`. A gone or replaced token ends this fetch attempt. A matching live lock with inconsistent data means corruption. |
| Transient body read failure | Release and hand off under §3.6. Return a retryable error. |
| Permanent corruption | Suppress locally **before** release under §3.6. Report the damaged document and return a permanent error. |

Suppress a corrupt item by `(pk, id, ETag)`. For a corrupt `work_body`, use the item's `(pk, id, enqueue_id)` instead. The body is immutable for that enqueue. Block local ready admission and selection across all ETag changes, including peer releases. Repair by recreating the pair with a new `enqueue_id`.

**Poison handling.** Counts start at 1 on first fetch. Expiry and renewal preserve them.

1. If `attempt_count > max_attempts`, the runtime skips the activity handler. With the default limit of 10, this first happens at 11.
2. The runtime calls `ack_work_item` once with `ActivityFailed` and `ErrorDetails::Poison`.
3. The failure includes the counts, activity identity, name and serialized request. Store it unchanged.
4. If the ack fails to commit, expiry permits redelivery. The count alone never deletes work.

### 3.5 `fetch_work_item`: strict session fetch

`O` is `config.owner_id`. The session timeout `config.lock_timeout` is independent of the item timeout.

1. Consult the cached `session_lock` or point-read it in `S`.
2. Validate the stored session ID against the selected item's `session_id`.
3. For another live owner, return Incompatible with that owner to 14 §3.8 without locking the item.
4. Treat this observation as a routing check only.
5. Lock and load the item under §3.4.
6. Queue its token, ETag, expiry, `O`, timeout and waiting caller for confirmation.
7. When the session writer becomes free, close a group as described below.
8. Under that writer, use the latest cached session state, including absence after cleanup.
9. If unknown, point-read `session_lock` in `S`.
10. If another live owner holds it, release the group under §3.6 instead of writing.
11. Prepare `owner_id = O`, `locked_until_ms = now + config.lock_timeout` and `last_activity_at_ms = now`.
12. Immediately before submission exclude dropped callers, expired item locks and members whose positive poll deadline passed.
13. If members remain, create on absence or replace in `S` with `If-Match` on the writer's latest ETag.
14. Apply the outcome table to submitted members only.

The successful session-lock write is the **commit point for session admission**. Unlike heartbeat, it can take an expired session for any eligible owner.

**One write for several items.**

1. Group locked, decoded items with identical session ID, owner ID and session timeout.
2. Serialize confirmations, heartbeats, conflict refreshes and cleanup deletes per session through outcome resolution.
3. Never use a member's earlier ETag or absence for the group write.
4. Leave later arrivals for another write.

| Session write outcome | Decision |
|---|---|
| Known success | Cache the returned lock under §3.1. Only the closed group qualifies, even across trees. |
| Failed create or replace (409, 412 or 404) | Admit none. Follow §3.6 for session conflicts. |
| Lost reply | Point-read `session_lock` in `S`. Apply 11 §8 to the attempted write, not just the owner ID. |
| Same owner and changed ETag | Require matching dates and exclusive use of `O`. The writer must know the prior ETag and have no earlier unresolved write. |
| Attribution uncertain, including an ambiguous create | Require fresh confirmation under steps 8–14. If impossible, release under §3.6 and return a retryable error. |

**Finish each member independently**, including excluded members. After commit check only the caller and item lock. Neither session expiry, changed visibility nor the poll deadline reverses admission.

| Member | Decision |
|---|---|
| Caller dropped | Release a live item under §3.6. Transfer unfinished work to 14 §3.7. |
| Item expired | Preserve expiry recovery. Resume the caller under 14 §3.7. |
| Poll deadline prevented confirmation | Release under §3.6 and resume under 14 §3.7. |
| Released after conflict | For another live owner return Incompatible. Otherwise allow one fresh selection even on a zero poll. Further contention is retryable. |
| Confirmed, caller waiting, item lock live | Return `Ok(Some((item, token, attempt_count)))` once. |

The session write starts after each item lock succeeds and finishes before dispatch. It cannot check the item ETag in `P`. Only admission is serialized, not physical activity starts.

### 3.6 Release and forward

Internal release restores the original queue position. Keep each reservation through local hand-off, including during read-back. Use the same session writer for a conflict refresh, once per group.

1. For each live provisional lock, clear `lock_token` and `locked_until_ms`.
2. Restore `due_at_ms = visible_at_ms` without changing `visible_at_ms`.
3. Set `attempt_count = max(0, attempt_count - 1)`.
4. Set `last_op_id` to this token's fresh UUID `release_op_id`, not the fetch ID.
5. Replace `work_item` in `P` with `If-Match` on that lock's ETag.
6. Resolve 412 or lost replies under §3.10 before publishing any version.
7. After a session conflict, point-read `session_lock` in `S`.
8. Update the cache, including absence on 404, and reclassify session heads under 14 §§3.3–3.4.
9. Retire the reservation and hand the proved version to 14 §3.5, respecting §3.4 suppression.
10. Only for another live owner, pass its ID, ready reference and `Work` session token to 14 §3.8.

Apply steps 8–9 in one local critical section. Skip steps 7–8 and 10 without a conflict. Never forward suppressed or relocked work. If refresh fails, invalidate stale ownership and require a fresh read before selection. Retire proved releases without forwarding and report retryable failure. Keep expiry recovery for unproved releases.

### 3.7 Resolve a work-item lock token

Ack, abandon and renewal use this procedure. The lock token encodes the partition key and document ID, not the item's ETag.

1. Reject malformed tokens and tokens of another kind permanently.
2. Serialize local write attempts by token, including each attempt's cache update.
3. Use the cached locked version or point-read `work_item` in the token's `P` on a cache miss.
4. Check the document identity, exact `lock_token` and live `locked_until_ms`. Reject missing, different or expired tokens permanently.
5. Carry the matching version's ETag on the operation that changes the item.
6. On 412, point-read the item in `P`. A concurrent renewal may have preserved the token.
7. Only for the same live token, adopt the current ETag and retry within budget. Never adopt a replacement token.

Bound each request by the remaining lock budget. Release serialization before a retry delay. Give a waiting ack or abandon priority over a renewal retry. Recheck ownership when reentering. Resolve uncertain renewals before trusting cached expiry. A delayed renewal cannot overwrite a later ack.

### 3.8 `ack_work_item`

The completion targets the scheduling instance, never its parent. Its `instance` matches `work_item.instance_id`, so both map to `P`. Ack uses neither the outbox nor the session lock.

1. Resolve the work-item lock under §3.7.
2. For `Some`, validate `ActivityCompleted` or `ActivityFailed` against the item's runtime triple, not the latest execution.
3. Build the optional message below once.
4. Check its encoded size against 12 §2's 512 KiB input budget, including space for delayed visibility.
5. Submit one transactional batch in `P` under the live item lock.

| `orch_msg` fields | Value |
|---|---|
| `instance_id`, `dest_incarnation` | Copy `instance_id` and `incarnation` from the locked item. |
| `enqueue_id`, `op_id` | A fresh queue ID and this ack's operation ID. |
| `visible_at_ms`, `kind`, `item` | Now, variant name and complete unmodified result or failure. |
| `source_instance_id`, `source_incarnation`, `source_seq`, `from_parent` | Null, null, null, false. |

| Order | Operation in `Work`, key `P` | Condition |
|---|---|---|
| 1 | Delete `work_item`. | `If-Match` on the work-item lock's ETag |
| 2 | If `has_body`, delete `work_body`. | None. Operation 1 protects both deletes. |
| 3 | For `Some`, create `orch_msg` for `instance_id`. | Create-only |

On success retire the lock and hand off the optional completion under §3.1. Record local session activity under §3.12 even for `None`. Return `Ok(())`. Under 12 §3.2 a contextless completion waits for a start. A different incarnation makes it stale.

| Outcome | Effect and caller result |
|---|---|
| `work_item` delete fails with 404 | Permanent missing-item error, including cancellation and duplicate ack. No new completion. |
| `work_item` delete fails with 412 | No operation commits. Resolve under §3.7. A takeover gives a permanent error. |
| Body delete fails with 404 | Rollback leaves the item locked. Report permanent inconsistent data. Do not omit the body delete. |
| Completion create conflicts | Rollback leaves the item locked. Report a permanent ID conflict, not success. |
| Ack starts after expiry, with or without takeover | Permanent error. Expiry alone needs no ETag change. |
| Session expired or another owner took it | No effect on a live work-item token. |

**Lost reply.** Apply 11 §8 to the item, not the header. No worker ack stores `last_op_id` on the instance.

1. Point-read `work_item` in `P`, bypassing the local cache.
2. For the same live token, retry the unchanged batch with the matching ETag.
3. For an absent item, return the permanent missing-item error, even after a timeout.
4. If the token changed or expired, return a permanent lock error.
5. If the read cannot resolve the outcome within budget, return a retryable error.

Never hand off an unproved completion. Discovery finds any committed message. The runtime makes at most five ordinary ack calls. A permanent error on the first call triggers abandon and an infrastructure error count. After a retryable error it means uncertainty instead. The runtime then neither abandons nor resends the result.

### 3.9 Cancellation and deletion

Cancellation addresses `ScheduledActivityIdentifier`, not a token. It removes even locked or delayed work. A status change alone never cancels an activity.

Specification 12 §3.4 owns incarnation binding, cancellation reads, same-turn suppression and batch retries.

| First committed change | Worker result |
|---|---|
| Turn deletes the item and optional body | Invalidate local references. A later ack, renewal or abandon fails permanently. |
| Worker ack consumes the item | Cancellation omits the absent pair after reconciliation. It cannot retract a completion. A missing body alone indicates corruption. |
| Header becomes a tombstone | Fetch, renewal, abandon and ack can still succeed. No worker operation locks that header. |
| Worker ack before purge removes the item | The completion precedes the purge's single message pass. |
| Purge removes the pair first | Ack fails permanently on the missing item. Reuse gives a different item ID. |

Specification 16 §3.7 keeps each pair together. Once deletion starts, even without force, it can tombstone a child that started running after the initial check. The same worker outcomes apply.

### 3.10 `abandon_work_item`

1. Resolve the live token under section 3.7.
2. Set `visible_at_ms` and `due_at_ms` to now plus `delay`, using zero for `None`.
3. Clear `lock_token` and `locked_until_ms`.
4. If `ignore_attempt`, subtract one from `attempt_count` with a floor of zero. Otherwise preserve it.
5. Set `last_op_id` to this call's ID, preserving the creator's `op_id`.
6. Replace `work_item` in `P` with `If-Match` on the lock's ETag, preserving all other fields.
7. Hand off the released version under §3.1 before returning `Ok(())`.

**Abandon or internal release.** After 412 or an unknown outcome, point-read the item in `P`. Apply the first matching rule.

| Observation | Decision |
|---|---|
| Same live token | Adopt its ETag. Retry with the original visibility target. |
| `last_op_id` matches the abandon's `op_id` or the attempted token's `release_op_id`, respectively | Committed. Resume §3.10 step 7 or §3.6 step 7 with the observed version. |
| Missing, expired or replaced without proof | Abandon fails permanently. For internal release retire the old token and reclassify surviving work after any session refresh. |
| Read budget exhausted | Return a retryable error. Preserve expiry recovery. |

### 3.11 `renew_work_item_lock`

1. Resolve the live token under section 3.7.
2. Set `locked_until_ms` and `due_at_ms` to now plus `extend_for`, not the previous expiry plus `extend_for`.
3. Replace `work_item` in `P` with `If-Match` on the current lock's ETag. Change no other application field.
4. Update the cached version under §3.1.
5. Record local session activity under §3.12 before returning `Ok(())`.

After a lost reply, point-read the item in `P`. Adopt the ETag and expiry for the same live token. Require a changed ETag attributable to this renewal and the requested expiry before reporting success. Otherwise retry while live. A missing item or lost token gives a permanent error. The runtime treats permanent failure or exhausted renewal time as cancellation and discards the result.

### 3.12 `renew_session_lock`

The runtime normally requests a 30-second extension every 25 seconds. Its default idle timeout is 300 seconds. Fetch records activity in `session_lock`. Successful item renewal and ack update the node's activity time in memory, without writing `S`.

1. Deduplicate `owner_ids`, returning `Ok(0)` for an empty list.
2. Enter the local writer once for each cached session of those owners.
3. Recheck `owner_id` and `locked_until_ms > now` before every send.
4. Take the later of `last_activity_at_ms` and the local activity time for this ownership.
5. If `last_activity + idle_timeout <= now`, skip this session. A zero idle timeout skips all sessions.
6. Prepare `locked_until_ms = now + extend_for` and `last_activity_at_ms = last_activity`.
7. Replace `session_lock` in `S` with `If-Match` on the cached ETag.
8. Cache the returned version under §3.1, preserving newer local activity.
9. Count each proved renewal once.
10. Return `Ok(count)` across the requested owners.

Heartbeat itself is not activity. Item renewal and ack use `session_id` from the item, including on a token-cache miss. Update the local activity time for the currently cached live session, regardless of the original owner. Discard that time on ownership loss. Restart forgets cached sessions.

On 404 or 412, point-read `session_lock` in `S`. Skip absent, expired or differently owned locks. Recheck eligibility before retrying for the same owner. Resolve lost replies as in section 3.5, without creating or taking a lock. On unresolved failure, return an error rather than a partial count. Earlier renewals stand.

### 3.13 `cleanup_orphaned_sessions`

Any node may remove any owner's expired session. This call uses expiry and pending work, not `idle_timeout`. The runtime calls it every 300 seconds by default.

| Query | Scope | Predicate | Order |
|---|---|---|---|
| Expired | All `Leases` partitions | `c.type = 'session_lock' AND c.locked_until_ms < @cutoff` | None |
| Pending | All `Work` partitions | `c.type = 'work_item' AND ARRAY_CONTAINS(@ids, c.session_id)` | None |

1. Fix `cutoff` at entry.
2. Read Expired through all pages, retaining `session_id`, `pk`, `id` and `_etag`.
3. Group distinct session IDs into bounded lists.
4. Read every Pending page per list, including locked and delayed items of every tag.
5. Exclude all matching sessions, or the entire list on query failure.
6. Through the local session writer, delete each remaining `session_lock` in `S` with `If-Match` on the original ETag.
7. Invalidate only the removed cache version.
8. Return `Ok(count)` for successful deletes, excluding 404 and 412.

After a lost delete reply, point-read `session_lock` in `S`. Retry only against the same expired version. Return a retryable error for unattributable removal or failed reads, never a partial count. A new session-lock write defeats the stale delete. A concurrent enqueue does not. The item survives and its next fetch can create the missing lock.

## 4. State machines

The [work-item state machine](11-leases-and-locks.md#52-state-machine) applies unchanged: Delayed, Ready, Locked, Completed and Cancelled. Provisional ownership is still Locked in `Work`. The fetch machine below records what that lock permits.

### 4.1 One strict session fetch

| State | Meaning |
|---|---|
| Checked | The caller holds an eligible version and a session observation. |
| Item locked | The caller has a provisional token without a group confirmation. |
| Confirmed | The closed group containing that token has a proved session write. |
| Dispatched | The worker slot received the item. |
| Released | No dispatch. The fetch has no remaining right to use the item. |

<img src="diagrams/sm-13-fetch.svg" alt="A checked candidate needs an item lock and a confirmed session write. A failed attempt releases the reference without dispatch." width="560">

| # | From | To | Trigger | Condition of the write | Effect |
|---|---|---|---|---|---|
| 1 | None | Checked | Eligible reference | No write | Keep session version or absence. |
| 2 | Checked | Item locked | Lock item | `If-Match` in `P` | Fresh token, expiry and one more attempt. |
| 3 | Item locked | Confirmed | Confirm group | Create or `If-Match` in `S` | Record owner, expiry and activity. |
| 4 | Confirmed | Dispatched | Live item and waiting caller | No write | Return tuple once. |
| 5 | Checked | Released | Caller gone, deadline before send, item changed or absent | None or failed item condition | Reconsider current reference. |
| 6 | Item locked | Released | Confirmation refused, deadline before send or invalid body | `If-Match` in `P` if live | Undo attempt. Apply §3.6. |
| 7 | Item locked or Confirmed | Released | Caller gone or item expired | `If-Match` if live, otherwise no write | Preserve expiry recovery. |

### 4.2 One session as a node sees it

Track one owner ID and idle timeout here. The [stored session machine](11-leases-and-locks.md#62-state-machine) has no Idle state. Idle affects heartbeat only.

| State | Meaning |
|---|---|
| Not known | No local record. |
| Owned | The cached version names this owner and is live and non-idle locally. |
| Idle | The lock still appears live, but activity is too old for heartbeat. |
| Lost | Expired, absent or held by another owner. |

<img src="diagrams/sm-13-session.svg" alt="The cache records a live session as owned or idle. Activity can end idleness. Expiry or another owner stops heartbeat." width="560">

| # | From | To | Trigger | Condition of the write | Effect |
|---|---|---|---|---|---|
| 1 | None | Not known | Node starts | No write | Empty cache. |
| 2 | Not known or Lost | Owned | Fetch or read finds live owner | Create or `If-Match` in `S`, none for read | Cache owner and ETag. Apply idle test. |
| 3 | Owned | Owned | Fetch or heartbeat | `If-Match` in `S` | Update expiry and ETag. |
| 4 | Owned | Idle | Idle cutoff reached or observed | No write | Skip heartbeat. |
| 5 | Idle | Owned | Fetch, item renewal or ack while live | `If-Match` in `S` for fetch, in `P` otherwise | Record activity. |
| 6 | Not known, Owned or Idle | Lost | Expiry, missing lock or another owner | Includes success with expired deadline | Stop heartbeat. Keep item locks and confirmed admissions. |
| 7 | Lost | Not known | Evict stale record | No write | Forget old activity. |

## 5. Traces

All times are Pacific time. Both traces use `ReserveLamp` in execution 1 of `order-42`, incarnation `u`. Numbers identify activities. Tokens and ETags use short labels.

### 5.1 A stalls and B takes `scanner-7`

| Step | Time | Action and stored result |
|---|---|---|
| 1 | 10:00:25 | A locks item 7 until 10:01:25. Its confirmation sets owner A until 10:00:55, ETag `e5`. The slot pauses after fetch returns. |
| 2 | 10:00:27 | A's other slot checks `e5` for item 8 and stalls before locking it. A misses its heartbeat. |
| 3 | 10:00:56 | C offers item 9 to B. B locks it and replaces `e5` with owner B until 10:01:26, ETag `e6`. A's paused slot resumes as B starts. Both handlers can start together. |
| 4 | 10:01:02 | A resumes and locks item 8 at count 1. Its session replace with `If-Match: e5` fails with 412. |
| 5 | 10:01:02 | A conditionally releases item 8 at count 0. A reads `e6` and forwards the new item reference to B. |
| 6 | 10:01:03 | B locks item 8 at count 1 and replaces `e6` before dispatch. |
| 7 | 10:01:04 | A can still ack item 7. The ack changes no document in `Leases`. |

### 5.2 Lost ack reply and a competing cancellation

| Step | Time | Action and stored result |
|---|---|---|
| 1 | 10:00:00 | A schedules two 5 KiB requests with bodies in `tree:order-42`. B locks item 2. C locks item 3. |
| 2 | 10:00:05 | B acks with token `t2`. The batch deletes pair 2 and inserts one `orch_msg` with `dest_incarnation = u`. |
| 3 | 10:00:06 | B loses the response. Its recovery read times out. The provider returns a retryable error. |
| 4 | 10:00:07 | A cancels item 3 in a turn. The conditional header replace commits with both deletes. |
| 5 | 10:00:08 | B retries `t2` with a new operation ID. Permanent absence leaves its runtime uncertain. |
| 6 | 10:00:09 | C's first ack fails permanently on a 404. No completion for item 3 exists. |

## 6. Invariants

Check these properties on committed versions, not on references.

1. Each activity identity has at most one `work_item` in its scheduling instance's logical partition.
2. A `work_body` exists exactly when its matching `work_item` has `has_body = true` and `item = null`.
3. The serialized request matches the stored runtime triple, `session_id` and `tag`. The header supplies the incarnation.
4. A `work_item` has both lock fields null or both set.
5. `due_at_ms` equals `locked_until_ms` when set and `visible_at_ms` otherwise.
6. `attempt_count` is nonnegative and a locked item has at least one attempt.
7. A successful worker ack removes one item and creates at most one completion in the same batch.
8. Each stored `session_lock` names exactly one owner ID.
9. Each completion carries the deleted item's `incarnation` as `dest_incarnation`.

## 7. Failure cases

A crash loses local state and does not roll back a submitted request. The same rules apply if shutdown drops a call.

| Failure | Result | Recovery |
|---|---|---|
| Before submission or after rejection | No change from this request. | Recheck storage. |
| During enqueue, ack or cancellation | Batch commits or rolls back. | Reconcile under §3.2, §3.8 or 12 §3.9. |
| After commit or release, before hand-off | No notification. | Discovery finds surviving work. |
| After lock, before body read or confirmation | Extra attempt. | Item expires. |
| After confirmation or during group release | Some locks survive. | Each expires independently. |
| After external effects, before ack | Effects may repeat. | Activity must tolerate retries. |
| During abandon or renewal | Old or new deadline survives. | Recheck the exact token. |
| Before heartbeat | Local activity lost. | Session may expire sooner. |
| During heartbeat or cleanup | Partial independent changes. | Reevaluate on next call. |

## 8. Contract coverage

These are design expectations for the shared validation suite, not test results.

| Validation module or group | How the design meets it |
|---|---|
| `sessions` | §§3.3–3.6: seven zero-poll cases use 50 ms sessions and 5 s item locks. A 60 ms confirmation still returns the live item. §§3.8–3.13 cover takeover, cleanup and renewal. |
| `lock_expiration` | §§3.7–3.11: live renewal, expiry with or without takeover, delay and consumed tokens. |
| `poison_message` | §§3.4, 3.10: per-item counts start at 1. Ignored abandon offsets one fetch. |
| `queue_semantics` | §§3.4, 3.8 and 14 §3.3: peek-lock, visibility before enqueue order and atomic completion. |
| `cancellation` | §§3.2, 3.8–3.9: missing or terminal metadata, exact cancellation, `None`, same-turn suppression. |
| `tag_filtering`, `capability_filtering` | §§3.2–3.3: all tag modes on both creation paths. No replay filter on workers. |
| `atomicity` | §§3.2, 3.8: `test_multi_operation_atomic_ack` publishes three together. `test_ack_work_item_duplicate_rejected` expects one completion. |
| `long_polling` | §3.3 and 14 §3.7: `test_long_poll_work_item_waits_for_timeout` requires an empty 500 ms wait, not short polling. |
| `deletion` | §3.9: old tokens fail after removal and reuse. The suite does not prove isolation during purge. |

### Deviations from the contract

| Requirement or reference behavior | Difference |
|---|---|
| Atomic session fetch | Two ordered writes expose a provisional lock. A crash can charge an extra attempt. Expiry, takeover or cancellation can intervene before confirmation or dispatch. |
| Physical activity start | Only admissions serialize. Stalls or skew can overlap dispatch across owners. Work may repeat or run after cancellation. Stale ack fails on expiry, 412 or 404. |
| Session progress | As in the SQL providers, an incompatible live owner delays the item until release or expiry. Continued renewal can delay it indefinitely. |
| Live lock at commit | The node checks time before submission. An unchanged version permits an in-flight write to commit after expiry. |
| Immediate visibility | A remote or evicted local reference can miss a zero poll until discovery catches up. |
| Tombstoned activities | Until purge, a worker can fetch and complete an item, even for a newly running child deleted without force. External effects can survive. |
| Lost direct enqueue reply | Consumption before a retry can erase `op_id` and permit another insertion. |
| Uncertain worker ack | An absent item means permanent failure even on the first call. The runtime may count a failed abandon despite a committed completion. |
| Corrupt request | No decoded request reaches poison handling. Local suppression permits healthy work but leaves the damaged item for repair. |
| Heartbeat all active sessions | Only cached sessions participate. Restart or activity on another node can shorten affinity because item renewal and ack update memory first. |
| Cleanup only without pending work | A stale query or concurrent enqueue can hide a reference. Cleanup may remove the expired session record, never the work. |
| Size | Reject requests whose poison failure cannot fit. An unexpectedly large actual result can still fail permanently. |
| Direct enqueue and completion | The helper can leave an unmaterialized header. A live turn causes retryable contention. Reject duplicate pending identities and mismatched completions. |
| Cancellation cleanup | Unlike the runtime model and SQLite, §3.7 rejects expired abandon before takeover. The item becomes eligible without the requested 100 ms delay. |

## 9. Cost

These request counts are estimates without contention. Writes exclude operations inside batches. A cold token cache adds one point read per token resolution.

| Call | Point reads | Queries | Writes | Batches |
|---|---:|---:|---:|---:|
| Direct enqueue | 1 header | 0 | 1 if absent | 1, with 2–3 operations |
| Turn scheduling or cancellation | See 12 §3.4 | 0 | 0 | 0 extra, 1–2 operations per stored item |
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
| 4 | Poison size check, to confirm | Compare admission encoding with the runtime's serialized poison error for escaped input and maximum counters. |

## Source references

The Duroxide links use the same 0.3.0 commit.

| Topic | Source |
|---|---|
| Tag modes | [Filter](https://github.com/microsoft/duroxide/blob/5d9d53bb38c51bf2174a4ae8387016c55399703d/src/providers/mod.rs#L17-L124) |
| All seven calls | [Worker contract](https://github.com/microsoft/duroxide/blob/5d9d53bb38c51bf2174a4ae8387016c55399703d/src/providers/mod.rs#L1703-L2014) |
| Runtime | [Admission and poison](https://github.com/microsoft/duroxide/blob/5d9d53bb38c51bf2174a4ae8387016c55399703d/src/runtime/dispatchers/worker.rs#L197-L484), [ack and cancellation](https://github.com/microsoft/duroxide/blob/5d9d53bb38c51bf2174a4ae8387016c55399703d/src/runtime/dispatchers/worker.rs#L838-L1129) |
| SQLite | [Worker and session operations](https://github.com/microsoft/duroxide/blob/5d9d53bb38c51bf2174a4ae8387016c55399703d/src/providers/sqlite.rs#L1763-L2341) |
| Validation | [Independent locks](https://github.com/microsoft/duroxide/blob/5d9d53bb38c51bf2174a4ae8387016c55399703d/src/provider_validation/sessions.rs#L1277-L1546) |
