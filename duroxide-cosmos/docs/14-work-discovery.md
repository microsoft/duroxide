# Work discovery

**Detailed specification 14 · Duroxide provider for Azure Cosmos DB · Draft 1 (December 19, 2026)**

Each node leases feed ranges, fills in-memory ready queues and timer queues from four inputs, and serves worker slots without querying storage per slot. A peer channel routes references to nodes that match their tag, session owner or version range, and periodic range scans make discovery complete.

This specification depends on the [high-level design](01-high-level-design.md), [data model](10-data-model.md), [leases and locks](11-leases-and-locks.md), [orchestration turn](12-orchestration-turn.md), [activities and sessions](13-activities-and-sessions.md) and [cross-partition messaging](15-cross-partition-messaging.md).

## 1. Scope

This specification defines node start-up and shutdown, change-feed reading, in-memory queues, range scans, peer forwarding and fetch dispatch. The lease protocol itself (acquire, renew, balance and split) lives in [leases and locks](11-leases-and-locks.md) section 3 and is not redefined here.

| Call or background task | Purpose |
|---|---|
| `Provider::fetch_orchestration_item` | Wait in memory up to `poll_timeout`, lock an eligible `instance` header and return its due messages. |
| `Provider::fetch_work_item` | Wait in memory up to `poll_timeout`, lock an eligible `work_item` and confirm any `session_lock`. |
| Own-commit hand-off in `enqueue_*`, `ack_*`, `abandon_*` | Hand new or released references to local queues before returning so same-process zero-timeout fetches succeed. |
| `CosmosProvider::shutdown` and `Drop` | Drain readers, save each leased range's `continuation`, clear `owner_node_id` and delete the `node` record. |
| Node heartbeat and registry refresh | Rewrite this node's `node` record in `Leases` and refresh the cached peer capability table. |
| Change-feed reader (one per leased feed range) | Pull `LatestVersion` notifications from `Work`, update local queues and advance `continuation`. |
| Timer-queue driver | Promote due messages, delayed retries, lock expiries and peer re-offers when their deadline arrives. |
| Range scan (one per leased feed range) | Query overdue and near-term items in `Work` on lease acquisition and every scan period. |
| Peer channel and re-offer loop | Forward references with Cosmos DB session tokens to eligible peers and retry unacknowledged hints. |
| Throttling priority gate | Order retries on HTTP 429 so renewals and acks run before lock writes and discovery. |

## 2. Stored state

Discovery reads documents in `Work` and reads and writes coordination documents in `Leases`. Field definitions follow the [data model](10-data-model.md) sections 4 and 5.

| Container | `type` | Read by discovery | Written by discovery |
|---|---|---|---|
| `Work` | `orch_msg` | Change feed, range scan and due-message fetch query. | None (written by enqueue, ack and delayed abandon). |
| `Work` | `work_item` | Change feed, range scan and lock-conflict point read. | Conditional lock and release replace in `fetch_work_item`. |
| `Work` | `work_body` | Point read after a `work_item` lock succeeds when `has_body` is true. | None. |
| `Work` | `instance` | Change feed and lock-conflict point read. | Conditional create or replace in `fetch_orchestration_item`. |
| `Work` | `outbox` | Change feed and range scan. | None (consumed by the outbox relay). |
| `Leases` | `range_lease` | Balance pass and split check. | Conditional replace on checkpoint, split and drain ([leases and locks](11-leases-and-locks.md) section 3). |
| `Leases` | `node` | Peer registry query in partition `nodes`. | Create at start-up, replace on heartbeat and delete on shutdown. |
| `Leases` | `session_lock` | Session cache and point read. | Conditional create or replace in `fetch_work_item`. |

This specification requires six additions to the [data model](10-data-model.md).

| Target in `10-data-model.md` | Addition | Reason |
|---|---|---|
| Section 5, `node` | `tag_mode`: `none`, `default_only`, `tags`, `default_and` or `any` | Separates the five `TagFilter` variants, which `tags` alone cannot distinguish. |
| Section 5, `node` | `supported_version_range`: `{ min, max }`, `any` or null | Advertises orchestration replay versions; null means no orchestration slots run on this node. |
| Section 5, `range_lease` | `work_session_token`: string or null | Transfers the `Work` session token of `continuation` to the next lease owner. |
| Section 5, `hint` (optional) | `hint` in `Leases` (`pk` = `mailbox:<node_id>`, `id` = `hint\|<hint_id>`, `ttl` = 30) | Used only if open decision 6 chooses mailbox documents over direct RPC. |
| Section 7, `Work` indexes | Path `/source_instance_id` and composite `(/type ASC, /source_instance_id ASC, /seq ASC)` | Supports `ORDER BY c.source_instance_id, c.seq` in the outbox range scan. |
| Section 7, `Work` indexes | Composite `(/type ASC, /instance_id ASC, /enqueue_id ASC, /visible_at_ms ASC)` | Supports `visible_at_ms <= now` with `ORDER BY c.enqueue_id` on due-message queries. |

Each node keeps transient state in memory. Storage remains the sole authority.

| In-memory structure | Proposed bound or parameter | Purpose |
|---|---|---|
| Pre-activation ring | 1,024 entries per queue | Bounds own-commit entries while the provider stays in `Client only` mode. |
| Orchestration ready queue | 16,384 `instance_id` entries | Coalesces one entry per instance and holds the `pending` flag during turns. |
| Work-item ready queue | 65,536 references; 32 MiB inline `item` cap | Orders references by `(visible_at_ms, enqueue_id, id)` across tag and session indexes. |
| Timer queue | 65,536 deadlines; horizon `period` = 30 seconds | Tracks near-term `visible_at_ms`, lock expiries and peer re-offer times. |
| Scan cadence and `period` | Every 25 seconds (±2 seconds jitter); `period` = 30 seconds | Provides a 5-second overlap so timers enter memory before falling due. |
| Feed idle backoff | 0 ms on data; 100 ms doubling to 1,000 ms (±10% jitter) when empty | Limits idle RU charges while bounding feed lag. |
| Peer re-offer timeout | 2 seconds, doubling to 30 seconds | Retries unacknowledged hints until locked or rediscovered by a scan. |

## 3. Algorithms

### 3.1 Node start-up, heartbeat and shutdown

Duroxide's `Provider` trait has no start method. A `CosmosProvider` therefore begins in `Client only` mode and activates discovery only when a runtime first calls a fetch method.

**Construction (`Client only`).**

1. Generate a unique `node_id` (UUID v4 or configured identifier) and allocate empty queues, caches and throttling state.
2. Cap both ready queues and the timer queue at 1,024 entries, evicting the newest entry on overflow.
3. Start no background tasks, bind no peer listener and send no Cosmos DB requests.

**Activation on first fetch (`Client only` to `Starting` to `Active`).**

1. When `fetch_orchestration_item` or `fetch_work_item` is called first, record the caller's filter, tag and session capability in memory.
2. Compare-and-swap node state from `Client only` to `Starting`, raise queue limits to active bounds and spawn the supervisor task.
3. In the supervisor task, bind the peer-channel listener (if direct RPC is configured) and record its `endpoint`.
4. Create `node|<node_id>` in `Leases` (kind: create, `pk`: `nodes`, condition: `create-only`, `ttl`: 30); on 409 for a restarted stable ID, replace it (kind: replace, `pk`: `nodes`, condition: none).
5. Query live `node` records in `Leases` (kind: query, `pk`: `nodes`, condition: none, predicate: `type = 'node' AND heartbeat_at_ms >= now - 30000`).
6. Populate the peer registry cache, move the node state to `Active` and start the heartbeat, timer-driver and balance tasks.
7. Run the first lease balance pass ([leases and locks](11-leases-and-locks.md) section 3.2) immediately without waiting for the 30-second interval.
8. If step 4 or step 5 fails with 408, 429, 503 or a timeout, keep `Starting` and retry with backoff (100 ms to 2,000 ms).

**Capability updates and heartbeat (`Active`).**

1. On each `fetch_orchestration_item` call, set `supported_version_range` (`any` if `filter` is `None`, `null` if empty, else `supported_duroxide_versions[0]`).
2. On each `fetch_work_item` call, update `tag_mode` and `tags` from `tag_filter`.
3. If `session` is `Some(cfg)`, add `cfg.owner_id` to `owner_ids` and set `accepts_sessions` = true.
4. If all worker slots pass `session: None` (such as at `max_sessions_per_runtime`), set `accepts_sessions` = false and retain `owner_ids` for existing sessions.
5. Every 10 seconds (and within 1 second of a capability change), replace `node|<node_id>` in `Leases` (kind: replace, `pk`: `nodes`, condition: none, `ttl`: 30); on 404 after a stall, create it (`create-only`).
6. Query `Leases` (kind: query, `pk`: `nodes`, condition: none) for live `node` documents, refresh the peer cache and wake matching unroutable items.
7. On a lost reply to step 5, take no recovery action; the next heartbeat replace overwrites `node|<node_id>` because `node_id` belongs to one process.

**Draining and shutdown (`CosmosProvider::shutdown` and `Drop`).**

1. The host finishes `Runtime::shutdown` (cancelling waiting `fetch_*` calls and completing active turns) and calls `CosmosProvider::shutdown(&self)`.
2. If the node state is `Client only`, set state to `Stopped` and return `Ok(())` with zero storage requests.
3. Move the node state to `Draining`, stop the balance loop and peer receiver, and wake any blocked `fetch_*` callers with `Ok(None)`.
4. Signal every range reader to stop after its current page step and collect its `last_processed_continuation` and `work_session_token`.
5. Replace each owned `range_lease` in `Leases` (kind: replace, `pk`: `ranges`, condition: `If-Match`); clear `owner_node_id` and save `continuation` and `work_session_token`.
6. Ignore 404, 412 or transient errors on step 5; another node either took the lease or will take it after the 30-second expiry.
7. Delete `node|<node_id>` in `Leases` (kind: delete, `pk`: `nodes`, condition: none) and ignore 404; on a lost reply, `ttl` removes it within 30 seconds.
8. Clear in-memory queues, set state to `Stopped` and return `Ok(())`; late `ack_*`, `renew_*` or `abandon_*` calls still run directly against storage.
9. If `CosmosProvider` is dropped without `shutdown`, `Drop` cancels background tasks and moves to `Stopped`; leases and `node|<node_id>` expire within 30 seconds.

### 3.2 Change feed reader of one leased range

Each leased feed range runs one pull-model reader task using `ContainerClient::query_change_feed` in `azure_data_cosmos` 1.1.2 with `FeedScope::range(feed_range)` and `ChangeFeedMode::LatestVersion`.

The latest-version change feed omits deletes and can coalesce intermediate versions when a document changes multiple times between reads. Every feed item is therefore only a notification. The node never trusts the feed alone for lock state or payload presence; it acts on the stored document in `Work`.

| `type` | Action on feed notification |
|---|---|
| `orch_msg` | If `visible_at_ms <= now`, mark `instance_id` in the orchestration ready queue (or forward if version-incompatible). Else if `visible_at_ms <= now + period`, insert `OrchMsgDue` into the timer queue. |
| `work_item` | If `lock_token` is set and `locked_until_ms > now`, drop any ready entry and insert `WorkItemLockExpiry` if `<= now + period`. Else if `visible_at_ms <= now`, insert into the work-item ready queue (or forward). Else insert `WorkItemVisible` if `<= now + period`. |
| `instance` | Cache `state` and `pinned_duroxide_version`. If `state` is `deleted`, purge `instance_id` from local queues. Else if locked (`locked_until_ms > now`), schedule `InstanceLockExpiry` if `<= now + period`. Else if `pending` is true, move `instance_id` to `Queued`. |
| `outbox` | Pass `(pk, id, source_instance_id, seq, delivery_id, dest_instance_id, dest_pk, visible_at_ms)` to the local outbox relay. |
| Other types | Ignore `execution`, `history`, `work_body`, `kv`, `custom_status`, `delivery` and `child_link` for queue scheduling. |

**Reader start and poll loop.**

1. Read `continuation` and `work_session_token` from the leased `range_lease` record.
2. If `continuation` is null, query one change-feed page on `Work` (kind: query, scope: `FeedScope::range`, `ChangeFeedStartFrom::Now`, `max_item_count`: 100, condition: none).
3. If `continuation` is set and `work_session_token` is null, query one page from `ChangeFeedStartFrom::Continuation(continuation)` (kind: query, scope: `FeedScope::range`, condition: none).
4. If step 2 or step 3 ran, route any returned items through the table above and capture both the returned `continuation` and `ResponseHeaders::session_token()`.
5. Run the initial range scan of section 3.6 in `Scanning` state before starting steady-state polling.
6. Enter `Polling`, verify in memory that this node still holds `range_lease`, and check the Tier 3 throttling gate (section 3.10).
7. Pull one change-feed page from `Work` (kind: query, scope: `FeedScope::range`, `ChangeFeedStartFrom::Continuation(last_processed_continuation)`, `max_item_count`: 100, condition: none).
8. Merge `ResponseHeaders::session_token()` into the node's `Work` session-token map and record it as `last_work_session_token`.
9. If the page has documents, apply the table in page order; set `last_processed_continuation` to the page token, reset `idle_delay_ms` = 100 and repeat step 6.
10. After every 50 consecutive non-empty pages without a renewal, replace `range_lease` in `Leases` (kind: replace, `pk`: `ranges`, condition: `If-Match`) to save `last_processed_continuation` and `last_work_session_token`; on 412, move to `Stopped`.
11. If the page is empty, update `last_processed_continuation`, enter `Idle`, sleep `idle_delay_ms` (±10% jitter), double `idle_delay_ms` up to 1,000 ms, and return to step 6.
12. During lease renewal every 10 seconds ([leases and locks](11-leases-and-locks.md) section 3.2), write `last_processed_continuation` and `last_work_session_token` to `range_lease` with `If-Match`; on 412, move the reader to `Stopped`.
13. On HTTP 429, record `retry_after` in the throttling gate, enter `Throttled` and resume after the Tier 3 delay.
14. On HTTP 410, run the split retirement steps of section 3.11 and move to `Stopped`.
15. On 408, 503 or a lost reply, keep `last_processed_continuation` unchanged and retry after backoff (200 ms doubling to 5,000 ms); duplicate notifications are idempotent.

### 3.3 Ready queues, capacity bounds and eviction

Each node holds an orchestration ready queue and a work-item ready queue in memory. Neither queue performs storage I/O.

**Orchestration ready queue.**

1. Keep at most one `InstanceEntry` per `instance_id` in a map, plus an ordered set sorted by `(earliest_visible_at_ms, arrival_seq, instance_id)`.
2. Store `pk`, `instance_id`, `earliest_visible_at_ms`, optional `pinned_version`, `state` (`Queued`, `Waiting` or `Dispatched`) and boolean `pending`.
3. When a due `orch_msg` notification (`visible_at_ms <= now`) arrives for `instance_id`:
   - If absent, insert as `Queued` with `pending` = false and wake the longest-waiting compatible orchestration slot.
   - If `Queued`, set `earliest_visible_at_ms` = `min(earliest_visible_at_ms, visible_at_ms)`.
   - If `Waiting` on a future message time (and not on an active `instance` lock), move to `Queued` and wake a compatible slot.
   - If `Waiting` on an active `instance` lock, keep `Waiting` and set `pending` = true.
   - If `Dispatched` (a local slot is locking or running `instance_id`), keep `Dispatched` and set `pending` = true.
4. Retaining `Dispatched` with `pending` = true guarantees that a message arriving mid-turn or during a lost header-lock race is never discarded.

**Work-item ready queue.**

1. Keep at most one `WorkRefEntry` per `(pk, id)` in a map, storing `etag`, `instance_id`, `execution_id`, `activity_id`, `enqueue_id`, `visible_at_ms`, `tag`, `session_id`, `has_body` and optional inline `item` (`<= 4 KiB`).
2. Order `Queued` references by sort key `K = (visible_at_ms, enqueue_id, pk, id)` across tag and session indexes so lookup takes `O(log N)` time:
   - Partition by tag key `T` (`None` for untagged, `Some(tag)` for tagged) plus an `AllTags` aggregate index for `TagFilter::Any`.
   - Under each `T` and `AllTags`, maintain three `BTreeSet` structures:
     - `plain[T]`: references with `session_id` = null.
     - `unowned_sessions[T]`: `(head_key, session_id)` for sessions whose cached `session_lock` is absent or expired (`locked_until_ms <= now`).
     - `owned_sessions[owner_id][T]`: `(head_key, session_id)` for sessions whose cached `session_lock` is live and held by `owner_id`.
3. References whose live `session_lock` names a remote `owner_id` bypass `Queued`, forward a hint to that owner and enter `Waiting` (section 3.8).
4. When a newer notification arrives for `(pk, id)` in `Queued`, update its `etag`, `visible_at_ms`, routing fields and position `K`.

**Capacity bounds and eviction.**

1. In `Active` mode, cap ready instances at 16,384, ready work-item references at 65,536 and cached inline `item` payloads at 32 MiB.
2. If the 32 MiB payload cap is full, drop cached `item` JSON from the newest reference while keeping its scheduling fields in the queue.
3. If an entry cap is full, never evict a `Dispatched` entry and never evict the oldest `Queued` head.
4. Compare the new entry's sort key with the newest `Queued` tail entry: drop whichever sorts later (`Dropped`) and set `evicted_since_last_scan` = true.
5. Eviction writes nothing to Cosmos DB; the document stays in `Work`.
6. When occupancy drops below 50% while `evicted_since_last_scan` is true, trigger an early range scan (at most once per 5 seconds per range).

### 3.4 Timer queue and lease takeover rebuild

Wall-clock passage emits no change-feed entry. Each node keeps a `BTreeSet<(due_ms, seq, TimerTarget)>` capped at 65,536 deadlines within `now + period` (`period` = 30,000 ms).

| `TimerTarget` | `due_ms` source | Action when `now >= due_ms` |
|---|---|---|
| `OrchMsgDue` | `orch_msg.visible_at_ms` (timers, delayed enqueues, delayed abandons) | Mark `instance_id` `Queued` (or `pending` = true if `Dispatched`) in the orchestration ready queue. |
| `WorkItemVisible` | `work_item.visible_at_ms` while `lock_token` is null | Insert into the work-item ready queue if locally eligible, else forward over the peer channel. |
| `WorkItemLockExpiry` | `work_item.locked_until_ms` while `lock_token` is set | Insert into the work-item ready queue (or forward) so a worker can overwrite the expired lock. |
| `InstanceLockExpiry` | `instance.locked_until_ms` while locked and `pending` is true | Move `instance_id` from `Waiting` to `Queued` so a slot re-checks the header and due messages. |
| `PeerReOffer` | `now + re_offer_delay_ms` on forwarded items | Run the re-offer point read and resend of section 3.8. |

**Insertion, driver and takeover rebuild.**

1. If `due_ms <= now`, route the target straight to the ready queue or peer channel without entering the timer queue.
2. If `now < due_ms <= now + period`, insert or update `(kind, pk, id)` in the timer queue so lock renewals push existing deadlines forward.
3. If `due_ms > now + period`, drop the deadline from memory; a periodic range scan loads it once `due_ms <= scan_now + period`.
4. If 65,536 entries are already queued, drop whichever deadline is further in the future (`Dropped`) and set `evicted_since_last_scan` = true.
5. The timer driver sleeps until the earliest `due_ms`, wakes early when a sooner deadline arrives, and dispatches every due entry.
6. **Rebuild after restart or lease takeover:** Suppose node C checkpoints a timer due at 10:01:05, then loses its `range_lease` to node A at 10:00:52.
7. Node A's initial range scan queries `visible_at_ms <= now + period` and `due_at_ms <= now + period`; it loads overdue items, near-term timers, delayed retries and active work-item lock expiries.
8. Active `instance` locks need no separate `instance` query. Unconsumed `orch_msg` rows stay in `Work` until ack; Query 1 returns them and A schedules `InstanceLockExpiry`.
9. Timers due beyond `now + period` at takeover remain in `Work` and enter A's timer queue during the periodic scan before their deadline.
10. When a node loses a `range_lease`, it drops `Queued` and `Waiting` entries whose `pk` hashes into that range's `[epk_min, epk_max)`.

### 3.5 Own-commit hand-off

Every provider call that writes new or newly visible work updates the calling `CosmosProvider` instance's own queues **before** returning `Ok`. A `fetch_*` call with `poll_timeout = Duration::ZERO` in the same process therefore finds the item immediately without waiting for the change feed.

| Provider call | Storage write in `Work` | Local hand-off before returning `Ok` |
|---|---|---|
| `enqueue_for_orchestrator` | `create` `orch_msg` in `pk` (`create-only`). | Merge `session_token`. Route to orchestration ready queue (`<= now`) or timer queue (`<= now + period`); send peer `hint` if `Active` and locally version-incompatible. |
| `enqueue_for_worker` | `create` `work_item` (or batch with `work_body`) in `pk` (`create-only`). | Merge `session_token`. Cache inline `item`. If `Client only` or locally eligible, insert into work-item ready queue; else forward peer `hint` and schedule `PeerReOffer`. |
| `ack_orchestration_item` | Transactional batch in `pk` (`If-Match` on `instance`), plus immediate outbox batches in each `dest_pk`. | Merge `session_token`. Purge cancelled `work_item` entries. Queue or forward new `work_item` references. Queue or schedule co-located `orch_msg` entries. Move `instance_id` to `Queued` if `pending` is true, else `Dropped`. Queue or hint any committed `dest_pk` outbox target; pass remaining outbox rows to the relay. |
| `ack_work_item` | Transactional batch in `pk` (`If-Match` on `work_item` delete; optional `create` of completion `orch_msg`). | Merge `session_token`. Move `work_item` to `Dropped`. When `completion` is `Some`, mark `instance_id` `Queued` (or `pending` = true if `Dispatched`). |
| `abandon_orchestration_item` | `replace` `instance` (or batch delaying `locked_messages`) in `pk` (`If-Match`). | Merge `session_token`. If `delay` is `None` or `pending` is true, move `instance_id` to `Queued`; else schedule `OrchMsgDue` at `now + d` (if `<= now + period`). |
| `abandon_work_item` | `replace` `work_item` in `pk` (`If-Match`). | Merge `session_token` and new `_etag`. If `delay` is `None`, queue locally or forward; else schedule `WorkItemVisible` at `now + d` (if `<= now + period`). |

1. If the storage write fails, run no hand-off; map transient codes (408, 429, 503, network) to `retryable` and 404, 409 or 412 to `permanent`.
2. On a lost reply where read-back ([leases and locks](11-leases-and-locks.md) section 8) proves the write committed, execute the table hand-off before returning `Ok`.

### 3.6 Range scan and completeness

The range scan reconciles one leased feed range with `Work`. It runs on lease acquisition, child split acquisition, every 25 seconds (±2 s jitter), and on post-eviction refill.

**Session-token floor.**

Writing `range_lease` in `Leases` does not advance a new owner's `Work` session token. To guarantee the scan is at least as current as `continuation`:

1. Every checkpoint or release write to `range_lease` stores the owner's latest `Work` token in `work_session_token`.
2. On lease acquisition, merge `range_lease.work_session_token` into the node's `Work` session-token map; if null, obtain a `Work` session token from the initial change-feed probe (section 3.2 step 2 or 3).
3. Pass `QueryOptions::with_session_token` on all three range-scan queries.

**Queries and paging.**

Let `cutoff_ms = now + 30000`. Run three queries on `Work` (kind: query, scope: `FeedScope::range(epk_range)`, `max_item_count`: 200, condition: none, `with_session_token` set):

| # | Query from `10-data-model.md` section 7 | Classification of returned rows |
|---|---|---|
| 1 | `type = 'orch_msg' AND visible_at_ms <= @cutoff_ms` | Project `pk`, `id`, `_etag`, `instance_id`, `enqueue_id`, `visible_at_ms`. Route `<= now` to orchestration ready queue and `(now, cutoff_ms]` to `OrchMsgDue`. |
| 2 | `type = 'work_item' AND due_at_ms <= @cutoff_ms` | Project `pk`, `id`, `_etag` and scheduling fields (excluding `item`). Route active locks to `WorkItemLockExpiry`, overdue not-locked or expired locks to work-item ready queue (or peer `hint`), and future not-locked rows to `WorkItemVisible`. |
| 3 | `type = 'outbox'` ordered by `source_instance_id`, `seq` | Project `pk`, `id`, `_etag`, `source_instance_id`, `seq`, `delivery_id`, `dest_instance_id`, `dest_pk`, `visible_at_ms`. Pass in order to the outbox relay (sort in memory if the composite index is absent). |

1. Clear `evicted_since_last_scan` before Query 1 begins.
2. Advance each query via `to_continuation_token`, checking in-memory lease ownership and the Tier 3 throttling gate before each page.
3. Merge each page's `ResponseHeaders::session_token()` into the `Work` session-token store.
4. On 429, enter `Throttled` and resume from the query continuation token after the Tier 3 pause; on 410, execute section 3.11; on 408 or 503, retry the page with backoff.

**Estimated cost.** Three empty single-range indexed queries cost an estimated 7 to 11 RU every 25 seconds (0.3 to 0.45 RU/s per physical partition, estimate). Each non-empty page of 200 compact rows adds an estimated 3 to 8 RU (estimate only).

**Completeness argument.** Every committed `orch_msg`, `work_item` or `outbox` document with a compatible live node in the cluster is eventually discovered and processed:

1. Queue documents carry no `ttl`, so lost hints, feed coalescing, queue evictions, lock expiries and node crashes never delete them from `Work`.
2. Non-retired `range_lease` records partition the full EPK space of `Work`, and the balance loop assigns every unowned or expired range to a live `Active` node.
3. Once `now >= due_time - period` (including all overdue times `now >= due_time`), the document satisfies Query 1, Query 2 or Query 3 on every scan.
4. Within one write region, session-consistent replicas converge in finite time and every scan carries the node's latest `Work` session token.
5. Tail eviction preserves the oldest queue heads; as workers ack or poison-terminate older items, later scans reload evicted items and re-offer capability-mismatched items until locked.

### 3.7 Fetch calls, poll timeouts, fairness and lock conflicts

Both `fetch_orchestration_item` and `fetch_work_item` follow the long-polling contract without querying partitions per slot.

**Poll timeout and slot fairness rules.**

1. Compute `deadline = Instant::now() + poll_timeout` on entry; never multiply `poll_timeout` by feed-range or partition count.
2. If the node is `Draining` or `Stopped`, return `Ok(None)` immediately.
3. If the node is `Client only`, trigger background activation (section 3.1) without blocking a zero-timeout poll on network I/O.
4. Register waiting calls in a FIFO waiter list per queue so a newly ready item wakes the longest-waiting compatible slot first.
5. Hold popped candidates inside a synchronous drop guard. If the caller cancels `fetch_*` before a lock write leaves, the guard returns the candidate to `Queued`.
6. If `poll_timeout` is zero and no compatible `Queued` candidate can be locked at once, return `Ok(None)` with zero storage queries.
7. If `poll_timeout` is positive and no candidate is ready, await the slot's notifier with `timeout_at(deadline)` and stop starting new storage writes once `Instant::now() >= deadline`.

**`fetch_orchestration_item(lock_timeout, poll_timeout, filter)`.**

1. If `filter` is `Some(f)` and `f.supported_duroxide_versions` is empty, return `Ok(None)` immediately.
2. Pop the oldest `Queued` `InstanceEntry` compatible with `filter` (checking `f.supported_duroxide_versions[0]` when `pinned_version` is known; `null` is always compatible), moving it to `Dispatched` with `pending` = false; if none exists, wait until `deadline` or return `Ok(None)`.
3. If the header is not cached, point-read `instance|<key(instance_id)>` in `Work` (kind: point read, `pk`: `partition_key(instance_id)`, condition: none, `with_session_token`).
4. If `state` is `deleted`, move to `Dropped` and loop to step 2. If `pinned_duroxide_version` fails `filter`, leave the header untouched; forward a peer `hint` if supported elsewhere, mark skipped and loop to step 2.
5. If `lock_token` is set and `locked_until_ms > now`, set `pending` = true, schedule `InstanceLockExpiry` at `locked_until_ms` (`Waiting`), and loop to step 2.
6. Query due `orch_msg` documents in `Work` (kind: query, `pk`: `partition_key(instance_id)`, condition: none, predicate: `type = 'orch_msg' AND instance_id = @id AND visible_at_ms <= @now`, ordered by `enqueue_id`).
7. If no due messages exist, move the entry to `Dropped` and loop to step 2; if competing starts require deferring later starts ([orchestration turn](12-orchestration-turn.md)), set `pending` = true for the remaining messages.
8. Lock the header in `Work` (`pk`: `partition_key(instance_id)`): `create` (`create-only`) if absent, or `replace` (`If-Match` on header ETag), setting `lock_token`, `locked_until_ms = now + lock_timeout`, `locked_messages` and incremented `message_attempts`.
9. On 409 or 412, point-read `instance|<key>` in `pk`:
   - If 404 or `state` = `deleted`, move to `Dropped` and loop to step 2.
   - If `lock_token` is set and `locked_until_ms > now`, set `pending` = true, schedule `InstanceLockExpiry` at `locked_until_ms` (`Waiting`) and loop to step 2.
   - If not locked (`lock_token` is null or `locked_until_ms <= now`), retry from step 4 once if before `deadline`; else re-queue and return `Ok(None)`.
10. On a lost reply to step 8, point-read `instance|<key>`: if `lock_token` equals the new token, proceed; otherwise treat as step 9.
11. Load history pages and `kv` snapshot as defined in [orchestration turn](12-orchestration-turn.md) and return `Ok(Some((item, lock_token, max_attempt)))`; on transient storage failure after locking, best-effort abandon (`ignore_attempt` = true) and return `ProviderError::retryable`.

**`fetch_work_item(lock_timeout, poll_timeout, session, tag_filter)`.**

1. If `tag_filter` is `TagFilter::None`, return `Ok(None)` immediately.
2. Inspect matching tag partitions (`plain`, plus `owned_sessions[cfg.owner_id]` and `unowned_sessions` when `session` is `Some(cfg)`); pop the minimum `(visible_at_ms, enqueue_id, pk, id)` candidate into `Dispatched`, or wait until `deadline`.
3. If `session_id` is `Some(S)`, read cached or stored `session|<key(S)>` in `Leases` (`pk`: `session:<S>`, condition: none). If live with `owner_id != cfg.owner_id`, send a peer `hint`, schedule `PeerReOffer` (`Waiting`) and loop to step 2.
4. If the full `work_item` document is not cached in memory, point-read `work_item` in `Work` (kind: point read, `pk`, condition: none, `with_session_token`); on 404, move to `Dropped` and loop to step 2.
5. Replace `work_item` in `Work` (kind: replace, `pk`, condition: `If-Match` on `ref.etag`) setting `lock_token`, `locked_until_ms = due_at_ms = now + lock_timeout` and `attempt_count + 1`.
6. On 404, move to `Dropped` and loop to step 2; on 412, point-read `work_item` in `pk`:
   - If 404, move to `Dropped` and loop to step 2.
   - If `lock_token` is set and `locked_until_ms > now`, schedule `WorkItemLockExpiry` at `locked_until_ms` (`Waiting`) and loop to step 2.
   - If `lock_token` is null and `visible_at_ms > now`, schedule `WorkItemVisible` at `visible_at_ms` (if `<= now + period`, else `Dropped`) and loop to step 2.
   - Otherwise retry step 5 once with the fresh ETag if time remains before `deadline`, else return to `Queued` and return `Ok(None)`.
7. On a lost reply to step 5, point-read `work_item`: if `lock_token` matches, adopt its ETag and continue; else classify as step 6.
8. If `session_id` is `Some(S)`, confirm `session|<key(S)>` in `Leases` (`pk`: `session:<S>`, `create-only` or `If-Match`) per [leases and locks](11-leases-and-locks.md) section 6.1:
   - On 409 or 412, replace `work_item` with `If-Match` to clear `lock_token` and subtract 1 from `attempt_count`; point-read `session|<key(S)>`, forward a `hint` to its owner, enter `Waiting` and loop to step 2.
9. If `has_body` is true, point-read `work_body` in `Work` (kind: point read, `pk`, condition: none); return `Ok(Some((item, lock_token, attempt_count)))`.

### 3.8 Peer-channel forwarding, re-offer and transport comparison

A node forwards a reference through `PeerTransport` (`send_hint` and `recv_hint`) in two cases. First, local capabilities or session ownership exclude this node. Second, all local compatible slots stay busy past 50 ms while an eligible peer exists.

**Eligibility rules against cached `node` records (`heartbeat_at_ms >= now - 30000`).**

1. **Tag match (`work_item`):** A peer matches when `tag_mode` is `any`, or when `tag` is null and `tag_mode` is `default_only` or `default_and`. When `tag` is set, `tag_mode` must be `tags` or `default_and` and `tags` must contain `tag`.
2. **Session match (`work_item`):**
   - If `session_id` is null, every tag-matching peer is eligible; choose in weighted round-robin order.
   - If `session_id` is `Some(S)` and `session_lock` is live with `owner_id = O`, only the tag-matching peer whose `owner_ids` contains `O` is eligible.
   - If `session_id` is `Some(S)` and `session_lock` is absent or expired, every tag-matching peer with `accepts_sessions` = true and non-empty `owner_ids` is eligible; select deterministically by rendezvous hash of `(S, node_id)` so concurrent discoverers route `S` to the same candidate node.
3. **Version match (`orch_msg`):** A peer is eligible when `supported_version_range` is `any` or contains `pinned_duroxide_version`.

**Hint message content.**

| Field | Content |
|---|---|
| `hint_id`, `sender_node_id`, `hop_count` | Unique ID, sender `node_id` and integer hop count (`1` at origin, maximum `2`). |
| `kind`, `pk`, `id`, `etag` | `work_item` or `orch_msg`, partition key, document ID and last-seen `_etag`. |
| `instance_id`, `enqueue_id`, `visible_at_ms` | Scheduling keys for queue ordering. |
| `tag`, `session_id`, `expected_owner_id` | Activity routing attributes (null for `orch_msg`). |
| `session_token` | Sender's latest Cosmos DB `Work` `SessionToken` for `pk`, giving read-your-writes visibility on the receiver. |

**Sending, loop prevention, re-offer and unroutable behaviour.**

1. **Send and re-offer timer:** Set `hop_count` = 1, send the `Hint`, move the reference to `Waiting` and schedule `PeerReOffer` at `now + 2000` ms.
2. **Receive and loop prevention:** When a node receives a `Hint`, it merges `hint.session_token` into its `Work` session-token map:
   - If locally eligible, it inserts the reference into its ready queue (`Queued`) and wakes a compatible slot.
   - If not locally eligible and `hint.hop_count < 2`, refresh `session_lock`, pick an eligible peer other than `hint.sender_node_id`, set `hop_count` = 2 and forward once.
   - If `hint.hop_count >= 2` or only `hint.sender_node_id` matches, it drops the hint (`Dropped`) without forwarding, preventing routing loops.
3. **Re-offer execution:** When `PeerReOffer` fires on the lease owner, point-read `work_item` (or `instance`) in `Work` (`pk`, condition: none):
   - If 404 or `state` = `deleted`, move to `Dropped`.
   - If locked (`locked_until_ms > now`), replace `PeerReOffer` with `WorkItemLockExpiry` or `InstanceLockExpiry` at `locked_until_ms`.
   - If still not locked and `visible_at_ms <= now`, refresh `session_lock` if session-bound; pick the next eligible peer, send a fresh `Hint` (`hop_count` = 1) and double the delay up to `30 s`.
4. **No eligible node exists:** If zero live `node` records match, send no hint and write no lock so `attempt_count` stays 0; park in `Waiting` and recheck on each 10-second registry refresh and range scan.

**Comparison of the two transports (open decision 6).**

The algorithms above call only `PeerTransport::send_hint` and `PeerTransport::recv_hint`, remaining independent of the chosen transport.

| Property | Direct RPC (proposed) | Mailbox document in `Leases` (fallback) |
|---|---|---|
| Mechanism | Authenticated TLS/HTTP2 stream to `node.endpoint` using Microsoft Entra tokens; batches hints per peer. | `create` transient `hint\|<hint_id>` in `Leases` (`pk` = `mailbox:<target>`, `ttl` = 30); target queries every 200 ms and deletes read hints. |
| Estimated Cosmos DB cost | 0 RU per hint (estimate). | Estimated 5 to 10 RU per hint write plus 2.5 to 5 RU per poll query and delete (estimate). |
| Estimated forwarding delay | Estimated 1 to 10 ms intra-region. | Estimated 100 to 500 ms. |
| Operational requirement | Requires node-to-node network reachability and inbound port configuration. | Requires only standard outbound HTTPS access to Cosmos DB. |
| Lost-hint recovery | Handled identically by `PeerReOffer` and the periodic range scan. | Handled identically by `PeerReOffer` and the periodic range scan; `ttl` cleans unread hints. |

### 3.9 Visibility between processes

Within one `CosmosProvider` instance, own-commit hand-off (section 3.5) exposes new or released work to `fetch_*` before the write call returns (0 ms added delay). Only a failed immediate cross-partition outbox attempt falls back to the background relay.

Across separate processes, visibility delays are scheduling targets, never hard upper bounds:

| Cross-process path | Target discovery delay (estimate, not a bound) | Governing mechanism |
|---|---|---|
| Worker node A writes; peer hint reaches eligible node B | 1 to 10 ms (direct RPC) or 100 to 500 ms (mailbox) | Peer channel with writer's `session_token` (section 3.8). |
| Client-only process writes into an active feed range | 0 to 100 ms | Next change-feed poll on the range's lease owner (section 3.2). |
| Client-only process writes into an idle feed range | 100 to 1,000 ms | Idle change-feed poll backoff cap of 1,000 ms (section 3.2). |
| Hint dropped or feed throttled | 2 to 30 seconds | `PeerReOffer` timer (2 s) and periodic range scan (25 s). |
| Abrupt crash of the feed-range lease owner | 30 to 60 seconds | 30-second `range_lease` expiry plus balance pass and initial range scan. |

A zero-timeout fetch (`poll_timeout = Duration::ZERO`) on a second process can run before the next feed read; section 8 lists this deviation.

### 3.10 Throttling priority gate

By default `azure_data_cosmos` retries HTTP 429 internally for up to 270 seconds, which would stall short `poll_timeout` calls and starve lock renewals behind change-feed polls. The provider sets SDK `ThrottlingRetryOptions` to zero automatic retries and enforces three priority tiers per container and feed range using `ResponseHeaders::retry_after()`.

| Priority tier | Operations | Rule when HTTP 429 occurs on the range or container |
|---|---|---|
| Tier 1 (highest) | `renew_orchestration_item_lock`, `renew_work_item_lock`, `renew_session_lock`, `range_lease` renewal, `node` heartbeat, `ack_orchestration_item`, `ack_work_item`, `abandon_*`. | Never shed. Sleep exact `retry_after` (default 100 ms if absent) and retry while within the lock's remaining deadline or caller retry budget; return `ProviderError::retryable` if budget expires. |
| Tier 2 (medium) | Lock writes and reads inside `fetch_*`, client `enqueue_*`, and outbox `relay` deliveries. | Pause new Tier 2 attempts on the throttled range for `max(retry_after * 1.5, 100 ms)` and until zero Tier 1 retries are queued. If `fetch_*` reaches `deadline` while paused, return the candidate to `Queued` and return `Ok(None)`. |
| Tier 3 (lowest) | Change-feed polls, periodic range scans, lease balance queries and `cleanup_orphaned_sessions`. | Suspend immediately (`Throttled`). Wait `max(retry_after * 2, 1000 ms)` (doubling to 30 s on repeated 429s); resume once Tier 1 and Tier 2 clear. |

Suspending Tier 3 first stops new items from entering the ready queues, allowing in-flight turns and activities to renew and commit under RU pressure.

### 3.11 Feed-range splits and child scans

`azure_data_cosmos` 1.1.2 exposes EPK `FeedRange` bounds (`min_inclusive`, `max_exclusive`) via `ContainerClient::read_feed_ranges` and handles split continuation tokens internally without a split callback. A split is therefore observed in one of two ways:

1. **Reader sees HTTP 410:** A `query_change_feed` or range-scan call on the parent range returns status 410.
2. **Balance pass sees new EPK bounds:** `read_feed_ranges()` during the 30-second balance pass returns two or more child `FeedRange` intervals where `child.is_subset_of(parent)` replaces the parent `range_lease`.

**Parent retirement steps (on either trigger).**

1. Stop any local parent reader and read `last_processed_continuation` and `last_work_session_token` (or read stored `range_lease` values if another node saw the split).
2. Call `ContainerClient::read_feed_ranges()` on `Work` and select every current range overlapping `[parent.epk_min, parent.epk_max)`.
3. For each child range, `create` `range|<child_id>` in `Leases` (kind: create, `pk`: `ranges`, condition: `create-only`) copying `continuation`, `work_session_token` and `parent_range_ids = [parent.range_id]` with `owner_node_id` = null; ignore 409 ([leases and locks](11-leases-and-locks.md) section 3.3).
4. Delete `range|<parent_id>` in `Leases` (kind: delete, `pk`: `ranges`, condition: `If-Match` on parent ETag); ignore 404 or 412.
5. Drop `Queued` and `Waiting` entries in the parent's EPK interval (in-flight locks finish normally); trigger an immediate balance pass to assign the child leases.

**First scan of each child range.**

1. The node that acquires a child `range_lease` starts its reader in `Scanning` scoped to `FeedScope::range(child_feed_range)`.
2. Merge `child.work_session_token`; if null, run one `query_change_feed` page on `child_feed_range` from the copied `continuation` to obtain a child-scoped token and `Work` session token.
3. Run all three range-scan queries (section 3.6) on `child_feed_range` with `with_session_token`; load overdue items, near-term timers, active work-item lock expiries and pending outbox rows.
4. Once the child range scan completes, the reader transitions to `Polling` using the child-scoped continuation token; any item seen in both the inherited continuation and the child scan deduplicates by `(pk, id)` or `instance_id` and `If-Match`.

## 4. State machines

### 4.1 Node lifecycle

This machine describes one `CosmosProvider` instance inside a client or worker process.

| State | Meaning |
|---|---|
| `Client only` | Initial state. Serves direct storage calls with a 1,024-entry local ring and zero background tasks. |
| `Starting` | First fetch arrived. Binding peer transport, writing `node\|<node_id>` and loading the peer registry. |
| `Active` | Heartbeat, timer driver, lease balance loop, range readers and peer channel are running. |
| `Draining` | Graceful shutdown in progress. Stopping readers, clearing lease owners and deleting `node\|<node_id>`. |
| `Stopped` | Terminal state. Background tasks have exited; only direct `ack_*`, `renew_*` or `abandon_*` calls run. |

<img src="diagrams/sm-14-node-lifecycle.svg" alt="State diagram of a node. States: Client only, Starting, Active, Draining and Stopped. A new provider starts as Client only. The first fetch call moves it to Starting, then Active once its node record is stored. Heartbeats keep it Active. Shutdown moves it to Draining, which releases leases and ends in Stopped. Dropping the provider moves any state to Stopped." width="560">

| # | From | To | Trigger | Condition of the write | Effect |
|---|---|---|---|---|---|
| 1 | None | `Client only` | `CosmosProvider` constructed. | No write | Empty bounded queues; no leases or heartbeat. |
| 2 | `Client only` | `Starting` | First `fetch_orchestration_item` or `fetch_work_item` call. | No write | Queue bounds raised; supervisor task spawned. |
| 3 | `Starting` | `Active` | Supervisor registers node and reads peer list. | `create-only` on `node\|<node_id>` (or `replace` on 409) | `ttl` = 30 set; heartbeat and first balance pass start. |
| 4 | `Active` | `Active` | 10-second heartbeat tick or local capability change. | `replace` on `node\|<node_id>` (none) | `heartbeat_at_ms` and capabilities updated; peer cache refreshed. |
| 5 | `Starting`, `Active` | `Draining` | `CosmosProvider::shutdown` called. | No write | Balance loop and peer listener stop; waiting fetches return `None`. |
| 6 | `Draining` | `Stopped` | Readers stop, leases release and `node` record deletes. | `If-Match` on each `range_lease`; delete `node` | `owner_node_id` cleared; `continuation` saved; `node` deleted. |
| 7 | `Client only`, `Starting`, `Active` | `Stopped` | `Drop` without `shutdown` (or `shutdown` from `Client only`). | No write | Tasks cancelled; stored `node` and leases expire within 30 seconds. |

### 4.2 Reference inside a node

This machine tracks one instance (`InstanceEntry`) or one activity (`WorkRefEntry`) inside a single node's memory.

| State | Meaning |
|---|---|
| `Unknown` | The node holds no in-memory entry for this item. |
| `Waiting` | Tracked in the timer queue or unroutable set: awaiting `visible_at_ms`, lock expiry, `PeerReOffer` or a matching node. |
| `Queued` | Eligible for local execution and indexed in the orchestration or work-item ready queue. |
| `Dispatched` | Popped by a local worker slot to lock in Cosmos DB or currently executing an orchestration turn (`pending` tracks new arrivals). |
| `Dropped` | Terminal for this in-memory record: removed on completion, deletion, eviction, horizon cutoff or lease loss. |

<img src="diagrams/sm-14-reference.svg" alt="State diagram of a reference inside a node. States: Unknown, Waiting, Queued, Dispatched and Dropped. An undiscovered item is Unknown. Discovery places a ready item in Queued and a future or forwarded item in Waiting. Due items move from Waiting to Queued, and forwarded items move from Queued to Waiting. A fetch moves a Queued item to Dispatched. Late arrivals loop on Dispatched, lock conflicts move it to Queued or Waiting, and completion, deletion, eviction or lease loss moves it to Dropped." width="560">

| # | From | To | Trigger | Condition of the write | Effect |
|---|---|---|---|---|---|
| 1 | None | `Unknown` | Item does not exist in this node's memory. | No write | Storage alone holds any document. |
| 2 | `Unknown` | `Queued` | Ready, locally compatible item discovered via own commit, hint, feed or scan. | No write | Inserted into ready queue; longest-waiting slot woken. |
| 3 | `Unknown` | `Waiting` | Future `visible_at_ms` within `period`, active lock expiry, forwarded item or unroutable item discovered. | No write | Scheduled in timer queue or parked on capability. |
| 4 | `Waiting` | `Queued` | Deadline passes, feed shows lock cleared, or compatible slot opens locally. | No write | Moved to ready queue; compatible slot woken. |
| 5 | `Queued` | `Waiting` | Capability or session owner changes before fetch, so item is forwarded to a peer. | No write | Hint sent (`hop_count` = 1); `PeerReOffer` scheduled. |
| 6 | `Queued` | `Dispatched` | Local `fetch_*` pops the candidate to lock it in `Work`. | `create-only` or `If-Match` on lock target | For `InstanceEntry`, `pending` initialized to false. |
| 7 | `Dispatched` | `Dispatched` | Due `orch_msg` notification arrives while the instance is `Dispatched`. | No write | `pending` set to true on `InstanceEntry`. |
| 8 | `Dispatched` | `Queued` | Turn ack or abandon finishes with `pending` = true, or 412 re-read finds lock free. | `If-Match` on ack or abandon, or none | Instance re-queued immediately for the remaining message. |
| 9 | `Dispatched` | `Waiting` | 409 or 412 re-read finds an active remote lock or future `visible_at_ms`, or session write loses race. | `If-Match` release if session write lost | Scheduled for `locked_until_ms`, `visible_at_ms` or `PeerReOffer`. |
| 10 | `Waiting`, `Queued`, `Dispatched` | `Dropped` | Item acked (`pending` = false), 404 or `deleted`, tail-evicted, beyond `period`, or range lease lost. | `If-Match` on ack, or no write | Entry removed from memory; storage remains authoritative. |

### 4.3 Reader of one feed range

This machine describes the background task that scans and polls one leased `FeedRange` on `Work`.

| State | Meaning |
|---|---|
| `Scanning` | Executing the initial or periodic three-query range scan with `with_session_token`. |
| `Polling` | Pulling consecutive non-empty `LatestVersion` change-feed pages with zero delay. |
| `Idle` | Waiting through exponential backoff (100 ms to 1,000 ms) after an empty change-feed page. |
| `Throttled` | Paused by the Tier 3 gate after Cosmos DB returned HTTP 429. |
| `Stopped` | Terminal state for this reader instance after lease loss, node drain or range split. |

<img src="diagrams/sm-14-feed-reader.svg" alt="State diagram of the reader of one feed range. States: Scanning, Polling, Idle, Throttled and Stopped. Lease acquisition starts the reader in Scanning. After the scan it enters Polling and loops while pages hold changes. An empty page moves it to Idle, which returns to Polling after backoff. Each scan period returns Polling or Idle to Scanning. Status 429 moves Scanning or Polling to Throttled, which resumes after retry delay. Lease loss, drain or split moves any state to Stopped." width="560">

| # | From | To | Trigger | Condition of the write | Effect |
|---|---|---|---|---|---|
| 1 | None | `Scanning` | Node acquires `range_lease` in `Leases`. | `If-Match` on `range_lease` | Feed probe (if needed) sets `Work` session token; scan starts. |
| 2 | `Scanning` | `Polling` | All three range-scan queries complete. | No write | Reader begins pulling from `continuation`. |
| 3 | `Polling` | `Polling` | Change-feed page returns one or more documents. | Optional `If-Match` on `range_lease` every 50 pages | Items routed to queues; `last_processed_continuation` advances. |
| 4 | `Polling` | `Idle` | Change-feed page returns zero documents. | No write | `last_processed_continuation` updated; sleep `idle_delay_ms`. |
| 5 | `Idle` | `Polling` | Idle backoff timer elapses. | No write | Next change-feed page requested; backoff doubles up to 1,000 ms. |
| 6 | `Polling`, `Idle` | `Scanning` | 25-second scan timer fires or post-eviction refill triggers. | No write | Three range-scan queries run with latest `Work` session token. |
| 7 | `Scanning`, `Polling` | `Throttled` | Cosmos DB returns HTTP 429. | No write | Tier 3 gate pauses reader for at least `max(retry_after * 2, 1000 ms)`. |
| 8 | `Throttled` | `Scanning` | Tier 3 pause ends while a range scan was in progress. | No write | Interrupted scan query resumes from its page continuation token. |
| 9 | `Throttled` | `Polling` | Tier 3 pause ends while change-feed polling was in progress. | No write | Feed polling resumes from `last_processed_continuation`. |
| 10 | `Scanning`, `Polling`, `Idle`, `Throttled` | `Stopped` | Renewal sees 412, node enters `Draining`, or split returns 410. | `create-only` child leases and `If-Match` parent delete on split | Range entries purged locally; reader task exits. |

## 5. Traces

All times are Pacific time on December 19, 2026. Partition key `tree:order-42` falls in feed range `range|02`.

### 5.1 Client start of `order-42` discovered through the change feed

A client-only process starts `order-42`. Node C owns `range|02`, is in `Idle` feed backoff, and has orchestration slot 1 waiting in `fetch_orchestration_item(5 s, 30 s, filter)`.

| Time | Actor and action | Stored documents and node C memory |
|---|---|---|
| 10:00:05.000 | Client calls `enqueue_for_orchestrator(StartOrchestration { instance: "order-42", ... }, None)`. | `Work` (`pk` = `tree:order-42`): creates `orch_msg\|order-42\|01KD3Q8A-000` (`visible_at_ms` matching 10:00:05.000, ETag `e1`, session token `s41`). Client stays `Client only`. |
| 10:00:05.120 | Node C's `range\|02` reader wakes from `Idle` and pulls one change-feed page (`continuation` = `c4`). | Page returns `orch_msg\|order-42\|01KD3Q8A-000` with session token `s41` and new token `c5`. C merges `s41`, moves `order-42` from `Unknown` to `Queued`, sets `last_processed_continuation` = `c5` and wakes slot 1. |
| 10:00:05.122 | Slot 1 pops `order-42` (`Queued` to `Dispatched`, `pending` = false), point-reads `instance\|order-42` (404) and queries due `orch_msg` in `tree:order-42`. | Query returns `[01KD3Q8A-000]`. Slot 1 creates `instance\|order-42` (`create-only`, `lock_token` = `i.tok1`, `locked_until_ms` = 10:00:10.125, `locked_messages` = `["01KD3Q8A-000"]`, ETag `e2`). |
| 10:00:05.135 | Replay schedules `ReserveLamp` and calls `ack_orchestration_item("i.tok1", ...)`. | Batch in `tree:order-42` (`If-Match: e2`) deletes `01KD3Q8A-000`, writes `history\|order-42\|1\|00000000`, creates `work_item\|order-42\|1\|2` and clears header lock (ETag `e3`). Own-commit hand-off moves `order-42` to `Dropped` (`pending` was false) and queues `work_item\|order-42\|1\|2`. |
| 10:00:10.000 | Node C renews `range\|02` in `Leases` (`If-Match`). | `range\|02` stores `continuation` = `c5` and `work_session_token` = `s43`. |

### 5.2 Timer of `order-42` due after lease transfer from node C to node A

`order-42` schedules a timer for 10:01:05. Node C checkpoints past that write and crashes before the timer fires. Node A takes over `range|02` at 10:00:52.

| Time | Actor and action | Stored documents and node memory |
|---|---|---|
| 10:00:10.200 | Turn on node C commits `orch_msg\|order-42\|01KD3Q9F-000` (`TimerFired`, `visible_at_ms` for 10:01:05.000). | `Work` (`tree:order-42`): `01KD3Q9F-000` stored (ETag `e6`, session token `s50`). Exceeds C's 30-second horizon, so C leaves it in storage. |
| 10:00:20.000 | Node C's reader processes `01KD3Q9F-000` (still > 30 s away) and C renews `range\|02` until 10:00:50.000. | `Leases`: `range\|02` has `owner_node_id` = `node-c`, `continuation` = `c8` (already past `01KD3Q9F-000`), `work_session_token` = `s50`, ETag `L4`. |
| 10:00:22.000 | Node C crashes. | C's memory vanishes. `01KD3Q9F-000` remains in `Work`. |
| 10:00:50.000 | `range\|02` expires (`expires_at_ms` passed). | No storage write occurs. |
| 10:00:52.000 | Node A runs its balance pass and replaces `range\|02` (`If-Match: L4`). | `Leases`: `range\|02` has `owner_node_id` = `node-a`, `expires_at_ms` = 10:01:22.000, `continuation` = `c8`, `work_session_token` = `s50`, ETag `L5`. |
| 10:00:52.015 | Node A starts `range\|02` reader in `Scanning`, merges `s50` and runs Query 1 (`visible_at_ms <= 10:01:22.015`). | Query 1 returns `01KD3Q9F-000` (`10:01:05.000 <= 10:01:22.015`), even though `c8` is already past it. Node A inserts `OrchMsgDue` for `order-42` at 10:01:05.000 (`Unknown` to `Waiting`), then enters `Polling` at `c8`. |
| 10:01:05.000 | Node A's timer driver pops `OrchMsgDue` for `order-42`. | No feed event occurs at 10:01:05.000. A moves `order-42` from `Waiting` to `Queued`, wakes A's orchestration slot, locks `instance\|order-42` (`If-Match`) and replays the timer turn. |

### 5.3 Work item with tag `gpu` discovered by node C and forwarded

`order-42` schedules `ReserveLamp` with `tag` = `"gpu"`. Node C (`tag_mode` = `default_only`) leases `range|02` and cannot run `"gpu"`. Node B (`tag_mode` = `tags`, `tags` = `["gpu"]`) runs GPU worker slots. The first hint is lost in transit.

| Time | Actor and action | Stored documents and node memory |
|---|---|---|
| 10:02:00.100 | Turn on node C commits `work_item\|order-42\|1\|2` (`tag` = `"gpu"`, `session_id` = null, `visible_at_ms` = 10:02:00.100, ETag `e10`, token `s61`). | `Work` (`tree:order-42`) holds `work_item\|order-42\|1\|2` (`lock_token` = null, `attempt_count` = 0). |
| 10:02:00.102 | Own-commit hand-off on C sees `tag` = `"gpu"` does not match `default_only`; peer cache lists `node-b` with `tags` = `["gpu"]`. | C places reference in `Waiting`, schedules `PeerReOffer` for 10:02:02.102, and sends `Hint` (`hop_count` = 1, `etag` = `e10`, `session_token` = `s61`) to B. Network drops the packet. |
| 10:02:02.102 | `PeerReOffer` fires on node C. C point-reads `work_item\|order-42\|1\|2` in `tree:order-42`. | Document still has `lock_token` = null and ETag `e10`. C sends a second `Hint` (`hop_count` = 1, `session_token` = `s61`) to B and sets next `PeerReOffer` to 10:02:06.102 (4 s). |
| 10:02:02.108 | Node B receives the `Hint`, merges `s61` and checks local `TagFilter::Tags(["gpu"])` (match). | B inserts `work_item\|order-42\|1\|2` into `plain[Some("gpu")]` (`Unknown` to `Queued`) and wakes its idle GPU worker slot. |
| 10:02:02.115 | B's worker slot pops the reference (`Dispatched`), point-reads `work_item\|order-42\|1\|2` with `s61`, and replaces it with `If-Match: e10`. | `Work`: `work_item\|order-42\|1\|2` now has `lock_token` = `w.tok9`, `locked_until_ms` = 10:02:32.115, `attempt_count` = 1, ETag `e11`. B runs `ReserveLamp` and acks at 10:02:02.400 (deleting `work_item\|order-42\|1\|2`). |
| 10:02:06.102 | C's `PeerReOffer` point-reads `work_item\|order-42\|1\|2` and receives 404 Not Found. | C moves the reference from `Waiting` to `Dropped`. |

## 6. Invariants

1. A client-only process creates zero `node` documents and owns zero `range_lease` documents in `Leases`.
2. Every `range_lease` write of `continuation` and `work_session_token` reflects only change-feed pages already processed in memory by that lease's current owner.
3. Every `range_lease` has `work_session_token` at least as current in `Work` as its stored `continuation` whenever `continuation` is non-null.
4. No queue removal in memory deletes or modifies an `orch_msg`, `work_item` or `outbox` document in `Work`.
5. A `fetch_orchestration_item` call never writes an `instance` lock when `instance.pinned_duroxide_version` fails the caller's `DispatcherCapabilityFilter`.
6. A `fetch_work_item` call never returns an item whose `tag` fails `tag_filter` or whose `session_id` is non-null when `session` is `None`.
7. An unroutable `work_item` or `orch_msg` in `Work` keeps `attempt_count` (or `message_attempts`) unchanged while no compatible node exists.
8. Every `range_lease` retired by a split is replaced in `Leases` by child `range_lease` documents whose `[epk_min, epk_max)` intervals partition the parent interval.

## 7. Failure cases

| Failure | Result | Recovery |
|---|---|---|
| Crash between `node` create and initial `node` registry query during `Starting`. | `node\|<node_id>` exists in `Leases` with `ttl` = 30; no leases were taken. | Cosmos DB `ttl` deletes the `node` record within 30 seconds. |
| Crash during `Draining` after releasing half of owned `range_lease` records and before deleting `node`. | Released leases have `owner_node_id` = null; remaining leases stay owned by the dead node. | Remaining leases and `node` record expire within 30 seconds; peers acquire all ranges. |
| Crash after processing a change-feed page in memory and before renewing `range_lease`. | `continuation` in `Leases` points before that page; uncommitted items stay in `Work`. | Next owner runs the range scan and replays from the earlier `continuation`; duplicates deduplicate by ID and ETag. |
| Crash between `fetch_orchestration_item` reading due `orch_msg` rows and writing the `instance` lock. | Nothing was written in `Work`; `orch_msg` rows remain untouched. | Next fetch locks `instance` and reads the same due messages. |
| Caller cancels `fetch_*` future while waiting in memory or before sending a lock write. | Drop guard returns any popped candidate to `Queued`; storage is unchanged. | Next local slot immediately pops the candidate. |
| Crash in `fetch_work_item` after locking `work_item` and before writing `session_lock` (or reading `work_body`). | `work_item` holds a lock with `attempt_count` incremented by 1; `session_lock` is unchanged. | `work_item` lock expires after `lock_timeout`; range scan or `WorkItemLockExpiry` redelivers it. |
| Crash during split handling after creating one of two child `range_lease` records and before deleting the parent lease. | One child lease and the parent lease both exist in `Leases`. | Next split handler gets 409 on the existing child, creates the missing child, and deletes the parent with `If-Match`. |
| Peer hint dropped by network or rejected at `hop_count` = 2. | Item remains not locked in `Work`; lease owner holds `PeerReOffer`. | `PeerReOffer` point-reads after 2 seconds and sends a fresh `Hint`; range scan backs it up. |
| Cosmos DB returns sustained HTTP 429 on a hot physical partition. | Tier 3 stops feed polls and scans on that range; Tier 2 pauses new locks. | Tier 1 renewals and acks drain active locks first; discovery resumes once 429 clears. |

## 8. Contract coverage

| Validation module or test group | How this design meets it |
|---|---|
| `long_polling` (long-poll pair + upper bound) | Zero `poll_timeout` checks memory only; positive `poll_timeout` awaits an in-memory notifier bounded by `deadline` without per-partition multiplication. |
| `queue_semantics` | Work items sort by `(visible_at_ms, enqueue_id, id)`; timer queue and range scan surface delayed items once `visible_at_ms <= now`; own-commit hand-off gives immediate same-process visibility. |
| `tag_filtering` | Partitioned tag indexes (`None`, `Some(tag)` and `AllTags`) and `node.tag_mode` enforce all five `TagFilter` modes locally and across peer forwarding. |
| `capability_filtering` | `fetch_orchestration_item` checks `supported_duroxide_versions[0]` against `instance.pinned_duroxide_version` before writing any header lock. |
| `sessions` | Partitioned `owned_sessions` and `unowned_sessions` sets route session items in `O(log N)` time; strict `session_lock` confirmation releases and forwards on 409 or 412. |
| `instance_locking` and `lock_expiration` | `InstanceEntry` keeps `pending` = true across concurrent arrivals and 412 conflicts; `InstanceLockExpiry` and `WorkItemLockExpiry` timers trigger redelivery at expiry. |
| `poison_message` | Unroutable items and capability-skipped headers never write locks, keeping attempt counts intact; lost session races undo `attempt_count`. |
| `instance_creation` and `atomicity` | Own-commit hand-off in `enqueue_*` and `ack_*` (including immediate outbox delivery) populates local ready queues before returning `Ok`. |

### Deviations from the contract

| Contract point | Required behaviour | Cosmos DB behaviour and mitigation |
|---|---|---|
| Fetchable when the call returns (cross-process writes) | After `enqueue_*`, `ack_*` or `abandon_*` returns `Ok(())`, a `fetch_*` with `poll_timeout = Duration::ZERO` on any provider instance immediately observes the item. | Same-process calls meet this via own-commit hand-off (unless immediate cross-partition outbox delivery fails; see [cross-partition messaging](15-cross-partition-messaging.md)). Across processes, zero-timeout `fetch_*` can return `None` before the next feed poll, peer hint or range scan (section 3.9). Runtime dispatchers pass a 30-second `poll_timeout`. |

## 9. Cost

All request counts and RU figures below are estimates for an unmeasured design.

| Operation | Point reads | Queries | Writes | Batches | Estimated RU note |
|---|---|---|---|---|---|
| `Client only` construction and shutdown | 0 | 0 | 0 | 0 | Zero coordination cost for pure client processes. |
| Node activation (`Starting` to `Active`) | 0 | 3 (`nodes`, `ranges`, feed ranges) | 1 (`node` create) | 0 | Estimated 12 to 20 RU once on first fetch. |
| Node heartbeat + peer registry refresh (every 10 s) | 0 | 1 (`pk` = `nodes`) | 1 (`node` replace) | 0 | Estimated 8 to 14 RU per active node every 10 seconds. |
| Lease renewal + checkpoint save (every 10 s per range) | 0 | 0 | 1 (`range_lease` replace) | 0 | Estimated 8 to 12 RU per leased range every 10 seconds. |
| Change-feed poll (empty page, every 1 s idle) | 0 | 1 (`query_change_feed`) | 0 | 0 | Estimated 2 to 3 RU per leased range per idle poll. |
| Change-feed poll (page of 100 changed items) | 0 | 1 (`query_change_feed`) | 0 | 0 | Estimated 5 to 15 RU per page, shared across all slots. |
| Periodic range scan (every 25 s per range, empty) | 0 | 3 (single-range indexed) | 0 | 0 | Estimated 7 to 11 RU every 25 seconds (~0.3 to 0.45 RU/s). |
| `fetch_orchestration_item` (empty queue, any `poll_timeout`) | 0 | 0 | 0 | 0 | Zero RU; waits in memory only. |
| `fetch_orchestration_item` (warm header + history cache) | 0 | 1 (due `orch_msg` in `pk`) | 1 (`instance` replace) | 0 | Estimated 12 to 18 RU. |
| `fetch_work_item` (empty queue, any `poll_timeout`) | 0 | 0 | 0 | 0 | Zero RU; waits in memory only. |
| `fetch_work_item` (cached inline `item`, non-session) | 0 | 0 | 1 (`work_item` replace) | 0 | Estimated 8 to 12 RU; cold body or `work_body` adds 1 point read. |
| `fetch_work_item` (session-bound item) | 0 to 1 (`session_lock`) | 0 | 2 (`work_item` + `session_lock`) | 0 | Adds 1 conditional write in `Leases` (estimated +8 to 12 RU). |
| Peer hint forwarding | 0 | 0 (or 1 poll/200 ms on mailbox) | 0 (RPC) or 1+1 (mailbox) | 0 | 0 RU on direct RPC; estimated 8 to 15 RU per hint on mailbox. |

## 10. Open points

| # | Point | Proposal |
|---|---|---|
| 1 | How `azure_data_cosmos` 1.1.2 surfaces an empty change-feed page (HTTP 304) | To confirm against a live account and emulator before coding; map the empty-tail outcome of `ChangeFeedPageIterator` to the `Idle` transition. |
| 2 | Exact split behaviour of `query_change_feed` vs `read_feed_ranges` in `azure_data_cosmos` 1.1.2 | To confirm on a live partition split; implement both HTTP 410 retirement and balance-pass EPK subset detection (section 3.11). |
| 3 | How `azure_data_cosmos` 1.1.2 surfaces per-operation status on a failed transactional batch | To confirm before implementing batch error inspection in own-commit hand-off and turn acks. |
| 4 | Peer channel transport (high-level design open decision 6) | Implement behind `PeerTransport`; ship direct RPC as primary and mailbox documents in `Leases` for restricted networks. |
| 5 | Change-feed RU overhead at high lock-write rates (high-level design open decision 7) | Measure feed RU per 1,000 activities; every lock replace re-emits `instance` or `work_item` on the `LatestVersion` feed. |
| 6 | Cross-process zero-poll fallback (high-level design open decision 3) | Keep zero-poll in-memory by default; optionally offer a test-mode flag that runs a range scan on an empty zero-poll fetch. |

## Source references

| Topic | Source |
|---|---|
| Provider fetch, enqueue, ack and abandon contracts | [Provider trait](https://github.com/microsoft/duroxide/blob/5d9d53bb38c51bf2174a4ae8387016c55399703d/src/providers/mod.rs#L1109-L2108) · [TagFilter and DispatcherCapabilityFilter](https://github.com/microsoft/duroxide/blob/5d9d53bb38c51bf2174a4ae8387016c55399703d/src/providers/mod.rs#L29-L225) · [ProviderError](https://github.com/microsoft/duroxide/blob/5d9d53bb38c51bf2174a4ae8387016c55399703d/src/providers/error.rs#L40-L122) |
| Runtime startup, shutdown and slot polling loops | [Runtime options and startup](https://github.com/microsoft/duroxide/blob/5d9d53bb38c51bf2174a4ae8387016c55399703d/src/runtime/mod.rs#L270-L410) · [Runtime shutdown](https://github.com/microsoft/duroxide/blob/5d9d53bb38c51bf2174a4ae8387016c55399703d/src/runtime/mod.rs#L1639-L1750) · [Orchestration dispatcher](https://github.com/microsoft/duroxide/blob/5d9d53bb38c51bf2174a4ae8387016c55399703d/src/runtime/dispatchers/orchestration.rs#L351-L530) · [Worker dispatcher and session cap](https://github.com/microsoft/duroxide/blob/5d9d53bb38c51bf2174a4ae8387016c55399703d/src/runtime/dispatchers/worker.rs#L199-L440) |
| Validation tests for discovery, polling and routing | [Long polling](https://github.com/microsoft/duroxide/blob/5d9d53bb38c51bf2174a4ae8387016c55399703d/src/provider_validation/long_polling.rs#L17-L146) · [Queue semantics](https://github.com/microsoft/duroxide/blob/5d9d53bb38c51bf2174a4ae8387016c55399703d/src/provider_validation/queue_semantics.rs#L11-L595) · [Tag filtering](https://github.com/microsoft/duroxide/blob/5d9d53bb38c51bf2174a4ae8387016c55399703d/src/provider_validation/tag_filtering.rs#L28-L643) · [Capability filtering](https://github.com/microsoft/duroxide/blob/5d9d53bb38c51bf2174a4ae8387016c55399703d/src/provider_validation/capability_filtering.rs#L132-L998) · [Sessions](https://github.com/microsoft/duroxide/blob/5d9d53bb38c51bf2174a4ae8387016c55399703d/src/provider_validation/sessions.rs#L60-L1620) |
| Reference SQLite and PostgreSQL behaviour | [SQLite fetch and ack](https://github.com/microsoft/duroxide/blob/5d9d53bb38c51bf2174a4ae8387016c55399703d/src/providers/sqlite.rs#L742-L2069) · [PostgreSQL work-item fetch](https://github.com/microsoft/duroxide-pg/blob/e54e7cdf62a38a0740c62e336207702777783635/migrations/0029_order_worker_queue_by_visibility.sql#L28-L131) |
| Rust Cosmos DB SDK (`azure_data_cosmos` 1.1.2) | [ContainerClient queries, feed ranges and change feed](https://docs.rs/azure_data_cosmos/latest/azure_data_cosmos/clients/struct.ContainerClient.html) · [FeedRange](https://docs.rs/azure_data_cosmos/latest/azure_data_cosmos/feed/struct.FeedRange.html) · [SessionToken](https://docs.rs/azure_data_cosmos/latest/azure_data_cosmos/options/struct.SessionToken.html) · [ThrottlingRetryOptions](https://docs.rs/azure_data_cosmos/latest/azure_data_cosmos/options/struct.ThrottlingRetryOptions.html) |
| Azure Cosmos DB documentation | [Change feed pull model](https://learn.microsoft.com/en-us/azure/cosmos-db/change-feed-pull-model) · [Change feed modes](https://learn.microsoft.com/en-us/azure/cosmos-db/change-feed-modes) · [Consistency levels](https://learn.microsoft.com/en-us/azure/cosmos-db/consistency-levels) · [Indexing policies](https://learn.microsoft.com/en-us/azure/cosmos-db/index-policy) |
