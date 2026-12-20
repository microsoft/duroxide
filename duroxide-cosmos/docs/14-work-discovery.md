# Work discovery

**Detailed specification 14 · Duroxide provider for Azure Cosmos DB · Draft 2 (December 19, 2026)**

Each node serves fetch calls from local ready queues. Local commits, peer hints, the change feed and timers make work visible quickly. Bounded range scans recover missed work even if the eligible node owns no lease and cannot reach a peer.

See the [data model](10-data-model.md), [locks](11-leases-and-locks.md), [turn](12-orchestration-turn.md), [activities](13-activities-and-sessions.md), [relay](15-cross-partition-messaging.md), [deletion](16-management-and-deletion.md) and [failure model](17-invariants-and-failure-model.md).

## 1. Scope

Discovery selects candidates. Specifications 12 and 13 authorize dispatch.

| Call or task | Purpose |
|---|---|
| `fetch_orchestration_item` | Choose an eligible instance or wait until the poll deadline. Continue with specification 12 §3.2. |
| `fetch_work_item` | Choose an eligible activity or wait until the same kind of deadline. Continue with specification 13. |
| Local hand-off | Publish new work, changes of visibility, cancellations and lock changes before returning success. |
| Node supervisor | Activate discovery on first fetch, maintain the peer registry and drain on shutdown. |
| Lease writer and reader | Schedule the lease protocol of specification 11 §3 and read changes for one feed range. |
| Ready queues and timer queue | Order references, wake compatible calls and recover local reservations at expiry. |
| Range scan | Repair missed notifications and find pending outbox messages and tombstones. |
| Backstop scan | Scan one range not leased by this node per interval, independent of the peer channel. |
| Forwarding | Suggest work to an eligible peer without removing local eligibility. |
| Request scheduling | Protect renewals and completion while allowing background recovery to progress. |

A fetch never starts a full-container search.

## 2. Stored state

Cosmos DB holds the durable queues. Specification 10 defines the fields and indexes.

### 2.1 Storage and local state

| Document | Use in discovery |
|---|---|
| `Work.orch_msg` | Observe `instance_id`, `enqueue_id` and `visible_at_ms`. One due reference can make the instance ready. |
| `Work.instance` | Observe the pin, tombstone and lock. Keep the exact header and ETag saved by a local fetch or ack. |
| `Work.work_item` | Observe scheduling identity, tag, session, `visible_at_ms`, `due_at_ms`, lock and optional inline body. |
| `Work.outbox` | Offer a source, incarnation and destination to the relay. No delivery order follows from notification order. |
| `Leases.node` | Publish endpoint, heartbeat and routing capabilities under a unique process ID. |
| `Leases.range_lease` | Pair `continuation` with `work_session_token` at a processed feed position. |
| `Leases.session_lock` | Use the cached owner and expiry to route a reference. Specification 13 confirms ownership. |

A **reference** contains `pk`, `id`, ETag and scheduling fields. A **reservation** excludes other local fetches, not other nodes.

| In-memory fact | Key and use |
|---|---|
| Instance entry | `instance_id`. Earliest due input, representative message reference, optional cached pin, local state and `pending`. |
| Activity entry | `(pk, id)`. Scheduling fields, local state and optional body belonging to that exact ETag. |
| Timer entry | Subject, reason and version. A deadline can belong to a future input even while another input runs. |
| Version observations | `(pk, id, ETag)` and the action taken. |
| Corrupt body | Suppress `(pk, id, enqueue_id)` locally under 13 §3.4, across release ETags. |
| Demand | Waiting calls and their exact filters. Recent demand and active sessions inform the peer advertisement. |
| Scan position | Feed range and query class. Save the current time boundary and progress through ties, not the feed position. |
| Processed feed position | Range-local pair of an opaque continuation and a `Work` session token. Only the lease writer persists the pair. |

### 2.2 Reference states and limits

Section 4.2 defines local states. `pending` records a new arrival during a reservation. `more_due` indicates inputs beyond specification 12's selection limit.

| Proposed setting | Value | Applies to |
|---|---|---|
| Before activation | 1,024 entries per queue | Local hand-off by a client that may never fetch. |
| Ready capacity | 16,384 instances, 65,536 activities | Distinct candidates, not copies in indexes. |
| Inline activity payloads | 32 MiB total | Discard cached bodies before scheduling metadata. |
| Ordinary timer capacity | 65,536 | Future visibility, observed remote expiry and re-offers. |
| Local expiry capacity | One reserved entry per local lock | Independent of ordinary timers and the discovery horizon. |
| Forwarded capacity | 1,024 per kind | Incompatible references with re-offer or demand-change triggers. |
| Relay and recovery capacity | 256 streams and 64 tombstones | Separate bounded pending sets, independent of ready queues. |
| Owner scan | 25 seconds with up to 2 seconds of jitter | Each owned range, plus first acquisition. |
| Near-term horizon | 30 seconds | Range queries and ordinary future timers from notifications. |
| `backstop_interval` | 30 seconds | One non-owned range per node with dispatcher slots. |
| Tombstone grace | 60 seconds | Compare `deleted_at_ms` with the scanning node's clock. |
| Feed page | Up to 100 changed documents | One outstanding page per reader. |
| Scan page | Up to 200 projections and no more than free capacity | One bounded query window per class per visit. |

The scan classes are Messages, Activities, Output and Tombstones. The request groups are completion, selection and discovery.

## 3. Algorithms

Use Session consistency. Match tokens to container and scope. Never order opaque ETags, continuations or session tokens.

| Notation | Request |
|---|---|
| Read a reference | Point read of its exact `id` in `Work` at `pk`, no condition. |
| Read a header | Point read of `instance` in `Work` at `partition_key(instance_id)`, no condition. |
| Read a session | Point read of `session_lock` at its partition in `Leases` per specification 10 §2, no condition. |
| Registry operation | Point read, create, replace or delete of this node's `node` in `Leases`, partition `nodes`. Conditions appear in §3.1. |
| Feed request | Pull query on `Work`, `FeedScope::range` for one feed range, no item condition. |
| Scan query | Parameterized query on `Work` in the same single-range scope, no item condition. |
| Metadata refresh | Read `Work` feed ranges with `read_feed_ranges`, no item condition. |

Discovery writes no work documents. Retain one `op_id` per writing call across retries. Specification 11 §§7–8 defines proof of commit.

### 3.1 Node start, capabilities and shutdown

Start with a fresh `node_id` in `Client only`. Enqueues fill local queues without starting discovery traffic.

**First fetch.**

1. Register the actual demand of the call.
2. Change `Client only` to `Starting` once with a local atomic operation.
3. Raise the queue limits without discarding retained entries.
4. Start the timer driver and the supervisor independently of the caller's lifetime.
5. Start metadata refresh for the backstop scan.
6. Start the peer listener if configured.
7. Create this process's `node` record with create-only semantics and `ttl = 30`.
8. Refresh the registry.
9. Start the balance task of specification 11 §3.2.
10. Mark the supervisor `Active` when registration and the initial refresh succeed.

Do not delay polling for startup. Listener failure disables forwarding only. Retry registration or refresh after 100 ms, doubling to 2 seconds. Timers and backstop scans run in `Starting`. Report permanent configuration errors to the host.

| Query | Scope | Predicate | Order |
|---|---|---|---|
| Registry | `Leases`, partition `nodes` | `c.type = 'node'` | None |

Read all registry pages once per refresh. Reject rows older than 30 seconds by `heartbeat_at_ms` in memory. The heartbeat is a routing estimate. It is not a lock validity test.

**Demand and heartbeat.** Maintain a multiset of outstanding calls.

1. Add a demand entry on call entry.
2. Remove it on completion or cancellation.
3. Retain the filter as recent demand for at most one heartbeat interval.
4. Combine current and recent demand using the table below.
5. Include locally maintained live session owners separately from willingness to start a new session.
6. Replace the registry record every 10 seconds with `If-Match` on its saved ETag.
7. Coalesce capability changes into at most one additional publication per second.
8. Refresh the registry every 10 seconds, sharing that result with the balance task.
9. Wake forwarded entries whose routing choices changed.

| Advertisement | Rule |
|---|---|
| `tag_mode`, `tags` | Union the accepted present tags and acceptance of a null tag. `any` dominates. No activity demand gives `none`. |
| `owner_ids` | Include owners from live or recent session-aware calls and locally maintained live sessions. Remove expired entries. |
| `accepts_sessions` | True only with current or recent session-aware demand. A `None` call itself never accepts a session. |
| `supported_version_range` | Null for no orchestration demand. Use `any` for unrestricted or unrepresentable unions. Otherwise advertise the union's enclosing range. |

Keep exact filter combinations locally. A registry match cannot authorize a fetch.

| Registry fault | Action |
|---|---|
| Create conflict or lost reply | Point-read this unique process ID, no condition. Adopt only this process's record. Never replace a different process. |
| Replace `412` | Read again. Adopt the matching process record's ETag before retrying. |
| Missing after a stall | Create again with create-only semantics. |
| Stale registry or peer failure | Continue local discovery. Try the next scheduled refresh. |

**Shutdown.** The host can await provider shutdown.

1. Stop accepting new discovery work.
2. Wake empty waiting calls with `Ok(None)`.
3. Stop balance, backstop and new feed requests.
4. Let the lease writer save each last fully processed position and release under specification 11 §3.2.
5. Delete this node's registry record with `If-Match` on its latest ETag.
6. Stop the remaining background tasks.
7. Set the local supervisor to `Stopped`.

An unused client stops locally. Recheck an uncertain registry delete by point read. Report unresolved failures. Drop cancels tasks and leaves records to expire.

### 3.2 Reader and writer for a feed range

One serialized writer per owned range follows [specification 11 §3](11-leases-and-locks.md). Readers publish processed positions in memory, never to `range_lease`.

**Opening a reader.** Use `LatestVersion`. Expect repeated documents, combined changes and missing deletes. Scans cover future deadlines.

| Saved continuation | Saved `work_session_token` | Start rule |
|---|---|---|
| Usable in this range | Present | Merge the saved floor. Run the initial scan before polling from the saved position. |
| Usable in this range | Absent | Probe once at the saved position to obtain a `Work` token, then scan. |
| Missing or unusable | Either | Merge any usable floor. Probe from `Now` in this range **before** the initial scan. |

1. Bind the reader to the local acquisition of this range.
2. Select the start rule above.
3. If a probe is required, route its returned documents before recording its position.
4. Run the initial scan in §3.6 with the available `Work` floor.
5. Begin steady polling from the resulting feed position.

Resume with the SDK's opaque token in the same range and mode. On probe failure retain the old pair and continue scheduled scans.

**Polling.**

1. Wait for discovery request capacity under §3.10.
2. Pull one page from the last processed position.
3. Merge the response's `Work` session token.
4. Route the changes through the table below.
5. Publish the processed continuation and its session floor as one pair to the writer.
6. On data, reset the empty-page delay to 100 ms.
7. On an empty page, wait the current delay with 10% jitter.
8. Double the next empty-page delay up to 1 second.
9. Repeat while the reader belongs to the current local acquisition.

| Change | Action |
|---|---|
| `orch_msg` | Route the message reference through §3.3. |
| `work_item` | Route the exact observed version through §3.3. |
| `instance` | Invalidate inconsistent cached header observations. Update the existing candidate's lock or routing hint. Do not create work on a renewal alone. |
| `outbox` | Apply §3.5's stream rule unless already pending locally. |
| History, metadata, bodies, links or delivery records | No scheduling action. They still consume feed bandwidth. |

Handle a changed header according to the following table. An observation can invalidate a cache entry but cannot overwrite a locally held token or prove that a write succeeded.

| Header observation | Scheduling effect |
|---|---|
| Tombstone | Invalidate the live header. Discard stale ready references to this instance. Leave recovery to §3.6. |
| Another live lock | Keep the input reason and arrange an expiry recheck. |
| Changed pin or lock released | Reconsider a retained candidate against current demand. |
| No retained candidate | No new ready entry. A message, not a header, establishes work. |

Renewal saves the pair every 10 seconds. A failed or partial page does not advance it. Scans need not wait for reader catch-up. On `412` follow specification 11 §3.2. Restart a failed reader or release its lease.

### 3.3 Ready queues and admission

Update maps and indexes together outside storage requests. Before admission, skip locally suppressed corrupt bodies on every path.

**Classify a reference.**

1. Merge its applicable session floor.
2. Find the instance or activity entry by its local key.
3. Test whether this exact observation is already represented.
4. Apply the first matching row below.
5. Notify the oldest compatible waiter if a candidate becomes ready.

| Observation | Local action |
|---|---|
| Identical version already queued, timed, reserved or forwarded | Keep the existing placement and deadline. Do not notify again. |
| Distinct input during an instance reservation | Set `pending` for a due arrival. Keep a separate timer for a future arrival. |
| Changed version of a reserved activity | Invalidate its cached payload. Record a need to recheck without removing the reservation. |
| Visibility or a known lock deadline lies ahead | Apply §3.4. Do not put the reference ahead of eligible work. |
| Due and locally eligible, or eligibility unknown | Insert into the appropriate ready index. |
| Due but incompatible | Retain for different demand and offer to a peer under §3.8. |

Deduplicate ordinary observations while covered by a placement or mark. Invalidate payloads on ETag mismatch. Different does not mean newer.

**Orchestrations.** Coalesce by instance. Sort by earliest known `visible_at_ms`, then admission order. Retain the hint's message identity. Earlier arrivals improve the sort key without waking another slot.

| Local fact | Rule |
|---|---|
| New candidate | Assign a fresh admission number. |
| Reservation begins | Record the observed inputs and clear the old `pending` flag atomically. |
| Unseen arrival during selection or execution | Preserve the reason until release, even if membership was already chosen. |
| Reservation ends | Reoffer for `pending` or `more_due`. Otherwise remove consumed reasons and keep independent timers. |
| Pin mismatch | Retain the candidate for another filter. Recheck after a changed header, demand change or later scan. |

Use the exact header and ETag from the last local fetch or ack under 12 §3.2, never from hints. Refresh on a miss or failed condition. Invalidate cached header absence or tombstones on new messages and periodically on scan.

**Negative mark.** Specification 12 §3.2 returns “nothing consumed” for retained inputs without a start or instance context. In one critical section release the reservation and mark the instance with the set of due message IDs that fetch examined. If an unexamined due arrival raced selection, reoffer instead of marking. Keep marks separate from ready entries and header caches.

Check the mark before duplicate detection on every path. Ignore repeats of those IDs, including scans and hints. Only a new message for this instance clears the mark. Admit it normally. A future message keeps its timer and counts as new when due. The next fetch considers all due inputs, including those kept earlier.

**Activities.** Order eligible heads by `K = (visible_at_ms, enqueue_id, pk, id)`. Index each reference by its exact tag, including null, and in an all-tags index. Keep one scheduling record even when several indexes refer to it.

| Index within a tag | Members |
|---|---|
| Plain | Items without a session. |
| No live owner | Earliest eligible item per session with an absent, unknown or expired cached lock. |
| Owned by `owner_id` | Earliest item per session whose cached lock names this owner and remains live. |

1. Select the indexes allowed by the call's tag filter.
2. If the session argument is absent, use only Plain.
3. Otherwise include Plain, No live owner and the supplied owner's heads.
4. Compare all eligible heads by `K`, not by index order.
5. Temporarily remove the chosen reference from every ready index.
6. Expose the next eligible head of that session and tag.

Rebuild affected heads on visibility, tag, ownership or expiry changes. Apply 13 §3.6's fresh `session_lock` observation, including `404` absence, before classifying the released item or waking waiters. A delayed abandon cannot block ready work.

**Capacity.** Allocate space for the reservation and its expiry timer before locking. If unavailable, wait within the poll budget.

1. Drop optional cached bodies before dropping references.
2. Move incompatible or future entries out of the ready indexes.
3. Keep a share of admission capacity for each waiting class and for scans.
4. Rotate admission among ranges and classes when demand competes for that share.
5. When ordinary capacity is full, keep older eligible heads over later arrivals of the same class.
6. On overflow, flag the affected range for another bounded visit.
7. Discard the oldest inactive forwarded observation if its separate set is full.

Never evict reservations. Refill from storage when capacity returns, at most once per range per 5 seconds. Move candidates awaiting retry off the active head. Eviction writes nothing.

### 3.4 Timer queue and local lock expiry

Time alone produces no feed notification. Order deadlines by node time. Wake on minimum changes and recheck the clock.

| Timer | Key and time | Action |
|---|---|---|
| Message visible | Message identity and `visible_at_ms` | Reconsider the instance or set `pending`. |
| Activity visible | Activity identity and `visible_at_ms` | Reinsert using the current scheduling key. |
| Instance or work-item expiry | Local token and `locked_until_ms` | Requeue immediately, even without `pending`. |
| Session expiry | Session ID, owner and version | Reclassify indexed heads and `Forwarded` items for this session. |
| Observed remote expiry | Document ID, observed ETag and expiry | Recheck the candidate without assuming takeover. |
| Peer re-offer | Exact queue reference and retry time | Recheck the stored input under §3.8. |

**Local locks.** Track every lock and renewal, including provisional locks. Use `(session_id, owner_id, ETag)` locally for session timers without changing external tokens.

1. Reserve timer space before sending a lock write.
2. Associate the proposed token and expiry with the in-flight operation.
3. On success, install the confirmed deadline before dispatch.
4. On renewal, replace the token's prior deadline and advance the local timer generation.
5. On a proved end of ownership, remove only that token's deadline.
6. On an uncertain outcome, retain the reservation for reconciliation or expiry.

**At expiry.**

1. Ignore callbacks with obsolete timer identities or generations.
2. Clear the expired cached lock under the queue lock.
3. For instance or activity expiry, return the reserved candidate to `Queued` in that critical section, even if the caller disappeared.
4. For session expiry, reclassify indexed heads and every `Forwarded` entry for that `session_id` under §3.3.
5. Wake compatible waiters without waiting for storage or a peer retry.
6. Let the fetch that pops the candidate validate it under 12 or 13.
7. Only if no fetch pops it, refresh in the background without blocking selection.
8. Apply the result only to an unchanged local generation.

Drop missing activities, not messages with missing headers. Refreshes including 13 §3.6 rearm live timers and retire absent or expired ones. Reclassify affected heads and forwarded items without releasing independent activity locks.

**Ordinary timers.** Keep deadlines within the horizon and later local deadlines if space permits. On overflow keep nearer deadlines and request refill. Never evict local lock timers. Scans and polls sweep overdue reservations even if the driver stalls.

### 3.5 Own-commit hand-off

Publish proved effects locally before success, even without slots or leases. Forwarding never replaces local tracking.

For remote output, the committing node's immediate relay (15 §3.4) takes the local per-stream in-flight flag first.

For internal releases, apply the session refresh or corrupt-body suppression from 13 §3.6 before step 2. Keep reclassification, reservation removal and placement in one local critical section.

1. Merge the writer's `Work` session token into the local cache.
2. Remove only reservations and references invalidated by this operation.
3. Install any returned header version and updated local expiry entries.
4. Admit new and newly visible queue references under §§3.3–3.4.
5. Notify compatible waiters.
6. Offer hints under §3.8, subject to the operation rules below.
7. Complete the immediate attempt before returning, handing off only unresolved or blocked streams after releasing their flags.

| Operation | Local effects |
|---|---|
| `enqueue_for_orchestrator` | Retain the message by ID or its future deadline. An absent header is valid. |
| `enqueue_for_worker` | Retain the activity version even when no matching slot has called yet. |
| `ack_orchestration_item` | Remove consumed inputs and cancelled activities. Admit surviving local outputs. Preserve `pending` and `more_due` independently. |
| `ack_work_item` | Retire the activity. Admit its completion if present. |
| `abandon_orchestration_item` | Apply the new visibility to the released membership only. Reoffer other due inputs immediately. |
| `abandon_work_item` | Reindex the returned version by its new visibility. |
| Internal release after session conflict (13 §3.6) | Reclassify session heads from the refreshed cache under §§3.3–3.4. Retire the provisional reservation. Queue the released `work_item` locally for absent, expired or locally owned sessions. Otherwise forward under §3.8. |
| Internal release for a corrupt body | Retire the provisional reservation without admission, notification or forwarding. |
| Renewal | Update the matching local timer without a new ready notification. |
| `outbox` reference | Schedule the background relay (15 §3.5) once per pending stream. Never wake it while the immediate path holds that stream's flag. |
| Relay commit or proof of earlier delivery | Admit only an actual `orch_msg` reference from 15 §3.2. Without one, neither re-offer nor hint the destination. |

Read-back proof triggers the same hand-off. A timeout status is not proof. Never resurrect a cancelled pair or reuse an old token. Scans recover missed notifications.

### 3.6 Range scans and completeness

Use one scheduler for owner scans, backstop scans and bounded refills. Each visit runs the same four independent queries. A busy ready queue must not prevent outbox or tombstone recovery.

| Trigger | Range | Schedule |
|---|---|---|
| Acquisition or split child | Newly acquired range | First visit before steady feed polling. |
| Ordinary owner visit | Each locally leased range | Every 25 seconds with jitter, even on an idle feed. |
| Backstop | One range not leased locally | Every `backstop_interval` while dispatcher slots run, including during peer failure. |
| Refill | Range with overflow and newly available space | Coalesce with an existing visit when possible. |

**Backstop selection.**

1. Keep a list of current `Work` feed ranges from metadata refresh, independent of the lease table.
2. Choose a random initial position on this node.
3. Advance round-robin through ranges not leased by this node.
4. Visit one such range per interval, regardless of peer status.
5. If none exists, rely on the scheduled local owner visits.
6. On range changes, preserve the next position by range bounds rather than restarting at the first range.

Scan owned ranges despite reader failure. Include them in backstop rotation if their scans stop. Lease loss preserves scan progress and references. Backstop scans never write leases.

**Queries.** Use `TOP @free` with reserved class capacity capped at 200. Freeze `@cutoff` at visit time plus 30,000 ms for one traversal. Start with these windows.

| Query | Scope | Predicate | Order |
|---|---|---|---|
| Messages | One feed range | `c.type = 'orch_msg' AND c.visible_at_ms <= @cutoff` | `c.visible_at_ms ASC` |
| Activities | One feed range | `c.type = 'work_item' AND c.due_at_ms <= @cutoff` | `c.due_at_ms ASC` |
| Output | One feed range | `c.type = 'outbox'` | `c.source_instance_id ASC, c.seq ASC` |
| Tombstones | One feed range | `c.type = 'instance' AND c.state = 'deleted'` | `c.instance_id ASC` |

| Projection | Required data beyond `pk`, `id` and `_etag` |
|---|---|
| Messages | `instance_id`, `enqueue_id`, `visible_at_ms` |
| Activities | Instance and activity identity, `enqueue_id`, `visible_at_ms`, `due_at_ms`, `locked_until_ms`, `session_id`, `tag`, `has_body` |
| Output | `source_instance_id`, `source_incarnation`, `dest_instance_id`, `dest_pk`, `seq`, `kind` |
| Tombstones | `instance_id`, `incarnation`, `delete_id`, `deleted_at_ms` |

Check tombstone age in memory. Output uses the composite index of 10 §7. Other orders use one indexed path. Never replace a rejected order with local sorting.

**Advance bounded windows.** Keep a position per class to prevent starvation behind incompatible rows. `TOP` limits the result, not each page. A finished window cannot resume into its omitted tail.

| Window | Scope | Predicate after type and state filters | Order |
|---|---|---|---|
| Later Messages | Same range | `c.visible_at_ms > @last_time AND c.visible_at_ms <= @cutoff` | `c.visible_at_ms ASC` |
| Later Activities | Same range | `c.due_at_ms > @last_time AND c.due_at_ms <= @cutoff` | `c.due_at_ms ASC` |
| Message boundary | Same range | `c.visible_at_ms = @last_time` | `c.enqueue_id ASC` |
| Activity boundary | Same range | `c.due_at_ms = @last_time` | `c.enqueue_id ASC` |
| Later boundary rows | Same boundary | Add `c.enqueue_id > @last_enqueue` | `c.enqueue_id ASC` |
| Same source | Same range | `c.source_instance_id = @source AND c.seq > @seq` | `c.seq ASC` |
| Next source | Same range | `c.source_instance_id > @source` | `c.source_instance_id ASC` |
| Later Tombstones | Same range | `c.instance_id > @last_id` | `c.instance_id ASC` |

1. Reserve available spaces before issuing a query.
2. With no space, skip that class without advancing its position.
3. Keep type and state filters, replacing time bounds with equality for all boundary and tie windows.
4. Pass the applicable `Work` session floor on each page.
5. Follow the opaque query continuation only within that bounded window.
6. Stop at the reserved row count or the end of the result.
7. Merge the response token before admitting each page.
8. Advance the local position over processed rows, including duplicates and incompatible rows.
9. Release unused spaces at the end of this visit.

After a full time window restart its last timestamp in boundary order. Advance by `enqueue_id` until exhausted, then by time.

| Tie window | Scope | Predicate after type and time equality | Order |
|---|---|---|---|
| Equal enqueue IDs | Same time boundary | `c.enqueue_id = @last_enqueue` and, after the first window, `c.instance_id > @last_id` | `c.instance_id ASC` |

Exhaust equal IDs before skipping a full boundary's final enqueue ID. Replace the enqueue inequality with equality. Never filter by inequality on a different path from the sort key.

After full Output, exhaust Same source from the final `(source, seq)`. Then use Next source with `TOP 1` to select only the next source ID. Do not route this ID as a message. Read that source from its first sequence, omitting `c.seq > @seq` initially. Resume each full source window after its last sequence. Advance on exhaustion even if the source disappeared. Run one window per class per visit. Only outer exhaustion wraps with a fresh cutoff. Later traversals catch changes behind the cursor. Specification 15 leaves tombstoned sources to 16 §3.7.

**Route one page.**

1. Pass Messages and Activities through the admission path, including overdue lock checks.
2. On a backstop visit, offer work that the local slots can run to this node's own queues.
3. Route `outbox` references under §3.5, skipping repeats.
4. For a tombstone at least 60 seconds old, submit its identity to specification 16 §3.8.
5. Keep only one outstanding recovery task per observed deletion on this node.

An acquisition scan uses the saved `work_session_token`, or the floor obtained from the probe of §3.2. A backstop scan uses its own provider's available floor. A stale empty result cannot permanently close a range. Scan tasks retain their cadence even without changes.

**Why overdue work reaches a fetch.** A durable queue row has no discovery expiry. Unless consumed, cancelled or purged, it remains in a scan predicate after its due time. A released or expired work-item lock makes `due_at_ms` eligible. A held turn retains its inputs until commit. The scan does not need a query over all active headers.

1. A node with eligible slots visits owned ranges locally and other ranges through its backstop.
2. Bounded windows progress past unchanged and incompatible rows.
3. A due candidate reaches the local ready queue without a hint. Marked inputs already reached a fetch and await another message.
4. A stale local reservation expires independently of the caller.
5. A compatible fetch can test the stored version.

This argument needs continued service: storage eventually answers, clocks progress, scans get capacity and compatible calls continue. A finite backlog must get fair service despite new arrivals. A permanently growing earlier backlog has no finite delay guarantee. A live incompatible session owner prevents eligibility until release or expiry. Neither a lease nor a reachable peer is a safety or completeness prerequisite.

### 3.7 Fetch, fairness and cancellation

Both calls support long polling. Compute one monotonic deadline on entry. Use the node's wall clock only for visibility and expiry. Never multiply a timeout by the number of candidates or ranges.

1. Register for matching notifications before checking the ready queue.
2. Synchronously promote due timers and expire old reservations, including on a zero poll.
3. Reconsider forwarded entries matching this call's exact filter.
4. Pop the oldest eligible candidate under §3.3 into `Testing`.
5. For an instance, continue with [12 §3.2](12-orchestration-turn.md) after its candidate selection.
6. For an activity, continue with [13](13-activities-and-sessions.md) at validation of the selected item.
7. Apply the result below.

| Result | Action |
|---|---|
| Draining, stopped or empty eligibility filter | Return `Ok(None)`. |
| No candidate, zero timeout | Return `Ok(None)` without waiting or querying ranges. |
| No candidate, positive timeout | Wait on the registered notification until the deadline. Recheck after each wake. |
| Confirmed item | Return the item, lock token and attempt count from the owning specification. |
| Nothing consumed | Apply §3.3's negative mark and continue with other candidates. |
| Missing, incompatible, changed or deferred | Reclassify or discard. Continue with other candidates, not the same stale head. |
| Storage failure | Propagate the owning specification's retryable or permanent error. |

Serve the longest waiting compatible call first. Skip incompatible waiters without removing them. Test all known eligible heads before an empty zero poll, but test each unchanged candidate only once. Zero means no wait for new work. It permits the storage requests required to lock discovered work.

For a positive poll, the deadline decides only whether the fetch may start a new lock write. After a lock or session-lock write commits, finish reading `work_body`, history pages or the key-value base as needed. Lock expiry, not the poll deadline, bounds these reads and reconciliation of unknown write outcomes. Specifications 12 and 13 own these steps. Return empty on an expired wait, not on a storage timeout.

Use a local cancellation guard. Before send, put the candidate back immediately. After send, transfer its token, timer and request identity to a supervisor task. Reconcile or release using specification 12 or 13. If no reply proves release, retain expiry recovery.

### 3.8 Forwarding and re-offer

A hint carries sender, hop count, reference, scheduling fields and `Work` session token, not authority. Normally rotate matching peers on mismatch or sustained saturation. For conflict releases use the fresh observation only. Forward only to a different live session owner with a matching tag.

| Demand | Eligible route |
|---|---|
| Orchestration | `node.supported_version_range` (10 §5): null accepts none, `"any"` accepts all, `{min, max}` accepts null pins or pins in `[min, max]`. |
| Activity | `Any` accepts every tag. `None` accepts none. `DefaultOnly` accepts null, `Tags` accepts exact members and `DefaultAnd` accepts both. |
| Live session | Require the matching owner and tag. A call without session configuration cannot process it. |
| Absent or expired session | Require session-aware demand and the matching tag. |

1. Send a hint with hop count one without awaiting a peer on the commit path.
2. Merge the session floor and classify using the receiver's clock and each waiting call's exact filter.
3. Allow one further hop to a different peer, never back to the sender.
4. If still incompatible, keep a bounded forwarded entry.
5. Schedule one re-offer after 2 seconds, doubling to 30 seconds.
6. At re-offer, read the exact `orch_msg` or `work_item` first.
7. Stop on absence of that row.
8. For a surviving input, refresh its header or session as applicable.
9. Apply §3.3 again before forwarding.

An absent header can precede a start. A live header alone cannot justify another hint. If no peer matches, wait for a demand change or scan. The storage path checks the exact version again, including visibility, lock, tag and session. A changed version restarts selection. Version filtering precedes instance locking and history decode.

### 3.9 Visibility

The writer's local queues do not depend on the peer channel. Another process can miss a zero poll even after the writer returns. For `R` non-owned ranges and `N` eligible nodes, estimate a stranded item's discovery delay as `R / N × backstop_interval`. This is not a bound. Random starting positions can coincide. Backlogs, filtering and throttling add visits.

### 3.10 Request scheduling

Set explicit SDK retry budgets. Respect the service retry delay on `429`. Enforce §3.7's applicable deadline across `449`, failover and transport retries.

| Group | Rule |
|---|---|
| Completion | Prefer renewals, ack and abandon. Recheck lock validity before each retry. |
| Selection | Bound fetch work by §3.7. Limit new operations on a throttled range. |
| Discovery | Back off failed requests, doubling from 1 to 30 seconds without shortening the service delay. Reserve service for scans when capacity returns. |

### 3.11 Splits

On `410`, refresh metadata. Apply [11 §3.3](11-leases-and-locks.md) only for a strict, nonoverlapping cover by child ranges. An unchanged listing is not a split. Run §3.2 separately for each child. If the inherited cursor cannot resume there, obtain a child position before scanning. Start fresh scan windows for the children.

## 4. State machines

All states below are local facts. Storage conditions belong to the named operations.

### 4.1 Node

| State | Predicate |
|---|---|
| Client only | No supervisor yet |
| Starting | Supervisor running, registration incomplete |
| Active | Registration and initial refresh complete |
| Draining | Stop requested, tasks outstanding |
| Stopped | Tasks ended or cancelled |

<img src="diagrams/sm-14-node-lifecycle.svg" alt="First fetch starts the supervisor. Registration enables normal service. Shutdown drains tasks. Drop cancels them." width="560">

| # | From | To | Trigger | Condition of the write | Effect |
|---|---|---|---|---|---|
| 1 | None | Client only | Construct | None | Allocate queues |
| 2 | Client only | Starting | First fetch | None | Start tasks |
| 3 | Starting | Active | Registration succeeds | Create-only | Enable balance |
| 4 | Starting, Active | Draining | Shutdown | None | Stop intake |
| 5 | Draining | Stopped | Tasks end | §3.1 | Finish |
| 6 | Client only, Starting, Active, Draining | Stopped | Drop or unused shutdown | None | Cancel tasks |

### 4.2 Reference

| State | Predicate |
|---|---|
| Absent | No local entry |
| Timed | Future eligibility deadline |
| Forwarded | Waiting for a route or new demand |
| Queued | Present in ready indexes |
| Testing | Fetch guard or reconciliation owns the reservation |
| Held | Returned token has an active local reservation |

<img src="diagrams/sm-14-reference.svg" alt="A reference waits for time, routing or selection. A fetch tests it before dispatch. Release or expiry allows fresh admission." width="560">

| # | From | To | Trigger | Condition of the write | Effect |
|---|---|---|---|---|---|
| 1 | Absent | Timed | Future | None | Set timer |
| 2 | Absent | Forwarded | Incompatible | None | Retain route |
| 3 | Absent, Timed, Forwarded | Queued | Eligible | None | Notify |
| 4 | Queued | Testing | Pop | None | Reserve |
| 5 | Testing | Queued | Cancel before send | None | Restore |
| 6 | Testing | Forwarded | Mismatch | None | Offer and retain observed session expiry |
| 7 | Testing | Held | Dispatch | 12 or 13 | Track token |
| 8 | Timed, Forwarded, Queued, Testing, Held | Absent | Remove or reclassify | None locally | Clear old placement |

At local lock expiry apply 8 then 3 atomically. Session expiry can move `Forwarded` to `Queued` by 3 without waiting for re-offer. For changed eligibility or delayed release apply 8 then readmit atomically. Never evict a live reservation.

### 4.3 Reader

| State | Predicate |
|---|---|
| Opening | Initial scan outstanding |
| Polling | Reader runnable or request outstanding |
| Waiting | Backoff deadline set |
| Stopped | Reader task ended |

<img src="diagrams/sm-14-feed-reader.svg" alt="An initial scan precedes polling. Idle or throttled readers wait. Transfer or retirement ends the reader." width="560">

| # | From | To | Trigger | Condition of the write | Effect |
|---|---|---|---|---|---|
| 1 | None | Opening | Acquisition | 11 §3 | Probe if needed |
| 2 | Opening | Polling | First visit ends | None | Read feed |
| 3 | Polling | Waiting | Empty or failed read | None | Set delay |
| 4 | Waiting | Polling | Delay ends | None | Resume |
| 5 | Opening, Polling, Waiting | Stopped | Transfer, retirement or shutdown | None locally | End reader |

## 5. Traces

Times are Pacific. The feed can stay silent in both races.

### 5.1 Lost caller

| Time | Event |
|---|---|
| 10:00:00 | A locks `order-42` until 10:00:05. The caller stops without ack. |
| 10:00:05 | A requeues immediately despite `pending = false`. The original `orch_msg` remains. |
| 10:00:06 | A fetch on A replaces the expired lock under specification 12. |

### 5.2 Lost hint

| Time | Event |
|---|---|
| 10:01:00 | C observes `ReserveLamp` on `scanner-7`. The hint to owner B fails. |
| 10:01:30 | B scans C's range without taking its lease. The activity is due. |
| 10:01:31 | B's compatible slot runs specification 13. No hint was required. |

## 6. Invariants

1. Every local lock has an expiry entry for its latest known version.
2. A reservation excludes its reference from all local ready indexes.
3. A saved feed position never passes an unprocessed page.
4. An unchanged queued observation creates no duplicate entry.
5. No discovery action increments an attempt count.

## 7. Failure cases

| Failure | Result | Recovery |
|---|---|---|
| Stop between registry or lease requests | Stale routing | Expiry and backstop scans |
| Stop between feed or scan pages | Lost memory | Repeat from stored work |
| Lost feed reply | Position unchanged | Retry same page |
| Stop after commit before hint | No notification | Owner or backstop scan |
| Lost lock reply | Unknown ownership | §3.7 reconciliation and §3.4 expiry |
| Split during scan | Invalid window | §3.11 child visits |

## 8. Contract coverage

| Validation module | Target |
|---|---|
| `long_polling` | Empty positive polls wait at least 500 ms for a 500 ms budget. A 300 ms empty poll returns before 500 ms. Omit short-provider tests. |
| `queue_semantics`, `tag_filtering`, `sessions` | §§3.3–3.8: compare eligible heads after delay and filter changes. |
| Zero-poll takeover | After 50 ms session expiry, B gets the next item. After both 200 ms locks expire, B gets the original item on attempt 2. |
| `capability_filtering`, `instance_locking`, `lock_expiration` | Filter before lock. Recover dropped callers without waiting for a scan. |
| Event before start | Repeated scans do not redispatch the event. The start clears the mark and permits both inputs. |

### Deviations from the contract

| Point | Behavior |
|---|---|
| Immediate visibility | Remote and evicted local references can miss a zero poll until discovery. Hand-off covers retained local work. |
| Session eligibility | A live owner unable to run the tag delays work until release or expiry, as in the SQL providers. |
| Fetch scope | Specification 12 declares bounded membership. Discovery reoffers the remainder. Specification 13 covers the interval between the activity and session writes. |

## 9. Cost

Estimates count background work only. No discovery request uses a batch.

| Task | Estimated requests |
|---|---|
| Registry | One replace and one paged query per node per 10 seconds plus changes. With `N` nodes, refresh reads about `N²` rows across nodes. |
| Lease and feed | One replace per owned range per 10 seconds. About one empty pull per second at idle. Count all changed bytes, including history and renewals. |
| Range visits | Up to four bounded logical queries per visit plus continuation pages. One additional backstop visit per node per interval, not per range. |
| Re-offer | One queue point read and up to one header or session read. |

## 10. Open points

| # | Point | Proposal |
|---|---|---|
| 1 | Empty feed responses and split cursor compatibility | To confirm with the Rust SDK. Use child probes when needed. |
| 2 | Faster peer fallback | Keep mailbox transport optional under high-level decision 6. |
| 3 | Scan capacity and feed cost | Measure skewed queues and lock renewals before tuning limits. |
| 4 | Composite coverage | Confirm all four ordered scan classes and their windows on a live account. See [10 §10, point 6](10-data-model.md#10-open-points). |

## Source references

| Topic | Pinned Duroxide source |
|---|---|
| Tag rules | [Filters](https://github.com/microsoft/duroxide/blob/5d9d53bb38c51bf2174a4ae8387016c55399703d/src/providers/mod.rs#L111-L123) |
| Activity selection | [Worker](https://github.com/microsoft/duroxide/blob/5d9d53bb38c51bf2174a4ae8387016c55399703d/src/providers/mod.rs#L1736-L1787) |
| Poll bounds | [Polling tests](https://github.com/microsoft/duroxide/blob/5d9d53bb38c51bf2174a4ae8387016c55399703d/src/provider_validation/long_polling.rs#L17-L146) |
| Expiry | [Expiry tests](https://github.com/microsoft/duroxide/blob/5d9d53bb38c51bf2174a4ae8387016c55399703d/src/provider_validation/lock_expiration.rs#L16-L65) |
| Zero-poll takeover | [Session tests](https://github.com/microsoft/duroxide/blob/5d9d53bb38c51bf2174a4ae8387016c55399703d/src/provider_validation/sessions.rs#L973-L1020) |
