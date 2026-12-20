# Session affinity comparison: SQLite, PostgreSQL and Cosmos DB

**Companion to section 7 of the [high-level design](01-high-level-design.md) · December 19, 2026**

PostgreSQL behaves like SQLite. Both check the session owner and lock the item in one transaction. Both accept an ack from a former session owner. The Cosmos DB design is strict: two ordered conditional writes give the same guarantee. This page also shows the lease-only alternative, which was not chosen.

## Answer for PostgreSQL

- **Ack.** The function `ack_worker` deletes the work item by lock token while the work-item lock is valid. It does not check the session owner. A former owner can therefore commit its result.
- **Fetch.** The function `fetch_work_item` runs as one transaction. It selects an eligible item, locks it and writes the session row with a condition. If another owner holds the session, it releases the item and returns nothing.
- **Result.** After another owner's takeover has committed, a former owner cannot start a new item of the session. It can still finish an item that it locked before.

SQLite does the same three things in one write transaction.

## Comparison

| | SQLite | PostgreSQL | Cosmos DB, strict (chosen) | Cosmos DB, lease only (not chosen) |
|---|---|---|---|---|
| Session check and item lock | One write transaction. | One stored function, one transaction. | Two ordered conditional writes: item lock, then session lock. | Two steps: a lease check in memory, then one conditional write. |
| Session-lock write for each session item | Yes, inside the fetch. | Yes, inside the fetch. | Yes, after the item lock. | No. The owner caches its lease. |
| Former owner starts an item after a takeover | No. | No. | No. | Yes, after a stall between the two steps. |
| Former owner finishes an item it already locked | Yes. | Yes. | Yes. | Yes. |
| Ack checks the session owner | No. | No. | No. | No. |
| Clock that decides expiry | The process clock. | The calling node's clock. | Cosmos DB server timestamps plus elapsed time. | The same as strict. |

The strict design matches the SQL columns. Lease only saves the session-lock write, but it gives up the third row.

## The same stall in three places

Figures 1 to 3 use one scenario. Figure 4, further down, shows the chosen strict design under the same stall.

- Node A owns session `scanner-7`. Scan items 8 and 9 are queued.
- A session lock lasts 30 seconds. A work-item lock lasts 5 minutes.
- A stalls for 40 seconds. Its session lock expires, and node B takes the session.

A thick border marks one transaction.

**Figure 1. SQL providers, stall after the fetch.** A locks scan 8 while it owns the session. After the stall it still runs the item and commits the result.

<img src="diagrams/session-fig1-sql-stall-after-fetch.svg" alt="Figure 1, SQLite and PostgreSQL. Node A fetches scan 8 in one transaction while it owns the session. A then stalls for 40 seconds. The session lock expires and node B takes the session and locks scan 9 in one transaction. A resumes, runs scan 8 and its ack is accepted." width="560">

**Figure 2. SQL providers, stall before the fetch.** A's fetch runs after the takeover. The transaction sees B as the owner and returns nothing. Scan 8 goes to B.

<img src="diagrams/session-fig2-sql-stall-before-fetch.svg" alt="Figure 2, SQLite and PostgreSQL. Node A stalls for 40 seconds before its fetch. The session lock expires and node B takes the session and locks scan 9. A resumes and fetches in one transaction. The transaction sees B as the owner and does not return scan 8. B then locks and runs scan 8." width="560">

**Figure 3. Cosmos DB with lease only (not chosen), stall between the two fetch steps.** A passes the lease check in memory, then stalls. Its lock write succeeds after the takeover, because that write does not read the session lock.

<img src="diagrams/session-fig3-cosmos-lease-only.svg" alt="Figure 3, Cosmos DB with lease-only affinity. Node A passes the lease check in memory, then stalls for 40 seconds. The session lock expires and node B takes the session lock and locks scan 9 with two conditional writes. A resumes. Its conditional write locks scan 8, because that write does not check the session. A runs scan 8 and its ack is accepted." width="560">

## What differs

In the SQL providers the check and the lock are one transaction. A stall can fall only before it or after it. Figure 2 shows the stall before, and figure 1 shows the stall after.

With lease only, the check and the lock are two steps. A stall can also fall between them. Figure 3 then ends in the same state as figure 1. The only difference is the moment at which A locked scan 8.

The strict design adds a confirming write on the session lock. The same stall then ends as in figure 2.

**Figure 4. Cosmos DB with the strict design (chosen), the same stall.** A locks scan 8, but its session-lock write is refused. A releases the item, and B runs it.

<img src="diagrams/session-fig4-cosmos-strict.svg" alt="Figure 4, Cosmos DB with the strict option. Node A passes the lease check in memory, then stalls for 40 seconds. The session lock expires and node B locks scan 9 and takes the session lock. A resumes and locks scan 8. Its confirming write on the session lock is refused because B owns the session. A releases scan 8. B locks and runs scan 8." width="560">

The stall must outlast the remaining lease time. With a 30-second lease renewed every 10 seconds, that is 20 to 30 seconds.

Three things hold in every figure:

1. One worker at a time holds the lock of a scan item.
2. Each scan item produces at most one completion.
3. The ack of scan 8 succeeds only while A's work-item lock is valid.

## Getting the SQL guarantee

In Cosmos DB one transaction covers one logical partition. One transaction can therefore check the session and lock the item only if the session's ownership record and the work item share a partition key. The table lists the three placements.

| | Lease only | Strict (decided) | Session-keyed items |
|---|---|---|---|
| Ownership record | Session lock in `Leases`, cached by the owner. | Session lock in `Leases`. | Session lock under `session:<id>`. |
| Work item | In its tree's partition. | In its tree's partition. | Under `session:<id>`, beside the lock. |
| Check and lock | A check in memory, then one write. | Two ordered writes: item lock, then session lock. | One batch. |
| Former owner starts an item after a takeover | Yes, after a stall of 20 to 30 seconds. | No. | No. |
| Extra write requests per session activity | None. | One. | About six, for two outbox deliveries. |
| Scheduling turn and result | Same batch as the orchestration. | Same batch as the orchestration. | Each crosses partitions through the outbox. |
| Cancellation by the orchestration | A delete in the turn's batch. | A delete in the turn's batch. | A message, so it is asynchronous. |
| Crash between the steps | Nothing is held. | The item waits for its lock to expire. One extra attempt is counted. | Nothing is held. |

**Strict (decided on December 19, 2026).** It gives the same guarantee as the SQL transaction with two writes:

1. Lock the work item in its tree's partition.
2. Write the session lock with a condition on its ETag. The same write renews the lock and records the activity time.
3. If the write succeeds, dispatch the item. If it fails, release the item and forward it to the owner.

The write in step 2 is the commit point. At that moment the node holds both locks, as at the commit of the SQL transaction. The SQL providers also write the session row in every session fetch.

**Session-keyed items.** This placement makes the fetch one transaction. All items of a session also fall in one feed range, so one node discovers them. The cost moves to the orchestration. The scheduling turn and the result each need an outbox delivery, and a cancellation becomes a message.

**Pinning a session to a feed range.** The current design does not pin a session. Its work items stay in the trees that scheduled them, across many feed ranges. Suppose the range lease named the session owner. A node would still check that lease and then write the item lock in another partition. Those remain two steps, so the gap of figure 3 stays. Pinning closes the gap only together with session-keyed items.

## Source references

Links are pinned to Duroxide commit `5d9d53bb` and duroxide-pg commit `e54e7cdf`.

| Behaviour | Source |
|---|---|
| SQLite fetch: session check, item lock and session write in one transaction | [SQLite fetch_work_item](https://github.com/microsoft/duroxide/blob/5d9d53bb38c51bf2174a4ae8387016c55399703d/src/providers/sqlite.rs#L1809-L1983) |
| SQLite ack: no session-owner check | [SQLite ack_work_item](https://github.com/microsoft/duroxide/blob/5d9d53bb38c51bf2174a4ae8387016c55399703d/src/providers/sqlite.rs#L1985-L2069) |
| PostgreSQL fetch: one function, conditional session write, release on refusal | [Migration 0029, fetch_work_item](https://github.com/microsoft/duroxide-pg/blob/e54e7cdf62a38a0740c62e336207702777783635/migrations/0029_order_worker_queue_by_visibility.sql#L28-L131) |
| PostgreSQL ack: no session-owner check | [Migration 0015, ack_worker](https://github.com/microsoft/duroxide-pg/blob/e54e7cdf62a38a0740c62e336207702777783635/migrations/0015_add_custom_status.sql#L244-L293) |
| PostgreSQL takes the time from the calling node | [Clock helper](https://github.com/microsoft/duroxide-pg/blob/e54e7cdf62a38a0740c62e336207702777783635/src/provider.rs#L600-L606) · [Fetch call](https://github.com/microsoft/duroxide-pg/blob/e54e7cdf62a38a0740c62e336207702777783635/src/provider.rs#L1250-L1259) |
| Ack succeeds after the session lock expired | [Validation test](https://github.com/microsoft/duroxide/blob/5d9d53bb38c51bf2174a4ae8387016c55399703d/src/provider_validation/sessions.rs#L1503-L1545) |
