# Duroxide on Azure Cosmos DB: design documents

**Document index · Review status · Decision log**

Read the high-level design first. Then read section 6 of the provider API map. It lists every difference from the provider contract in one table. The detailed specifications define the stored data, the algorithms and the state machines.

## Documents

| # | Document | Content | State |
|---|---|---|---|
| 00 | [Layout and extraction](00-layout-and-extraction.md) | Folder layout, the `cosmos` feature and the move to a separate repository. | Written |
| 01 | [High-level design](01-high-level-design.md) | Architecture, data placement, the main paths, cost and open decisions. | Revision 4 |
| 02 | [Session affinity comparison](02-session-affinity-comparison.md) | The session takeover race in SQLite, PostgreSQL and this design. | Written |
| 10 | [Data model](10-data-model.md) | Containers, document types, IDs, indexes and expiry. | Draft 2 |
| 11 | [Leases and locks](11-leases-and-locks.md) | The lease protocol, the four kinds of ownership and the ownership check of each storage operation. | Draft 2 |
| 12 | [Orchestration turn](12-orchestration-turn.md) | Enqueue, fetch, ack, renew and abandon for orchestrations. History and key-value state. | Draft 2 |
| 13 | [Activities and sessions](13-activities-and-sessions.md) | The worker queue, cancellation and strict session affinity. | Draft 2 |
| 14 | [Work discovery](14-work-discovery.md) | Feed-range leases as tasks, change feed readers, ready queues, timers, scans and forwarding. | Draft 2 |
| 15 | [Cross-partition messaging](15-cross-partition-messaging.md) | Outbox, stream records, ordering and retention. | Draft 2 |
| 16 | [Management and deletion](16-management-and-deletion.md) | Status reads, pruning, deletion and the admin interface. | Draft 2 |
| 17 | [Invariants and failure model](17-invariants-and-failure-model.md) | Promises, fault model, the abstract machine of the whole provider and the plan for TLA+ models. | Draft 2 |
| 18 | [Provider API map](18-provider-api-map.md) | Each provider call with its specification, its storage requests and its validation tests. All deviations from the contract in one table. | Draft 1 |

Each detailed specification has the same parts: stored state, algorithms as numbered steps, an abstract state machine, invariants and failure cases.

## Review status

No code exists, and nothing is measured. The specifications went through two rounds of independent review.

| Round | Who | Result |
|---|---|---|
| Review of Draft 1 | Four reviews: two of the provider contract, one of design consistency, one of specification 13. | 42 blockers and 38 major findings. |
| Draft 2 | The contract reviewers rewrote specifications 12 to 16 to a set of design corrections. | The table below. |
| Verification of Draft 2 | Engineers who did not write Draft 2 checked each specification and the set. | 8 blockers and 20 major findings. All are fixed. The finders confirmed the fixes. |

A few small corrections came after the last confirmation. They follow the wording that the finders proposed.

Draft 2 changed the design in six areas.

| Area | Correction | Specifications |
|---|---|---|
| Reuse of an instance ID | Every stored document names its incarnation. An old deletion or a late write cannot touch a new instance with the same ID. | 10, 12, 16 |
| Fetch of a turn | One rule for the messages that a fetch locks. A new instance is locked before its messages are read. A fetch returns a bounded number of messages. | 12 |
| Lost replies | Each call stores its own operation ID with its write, and reads it back after an unknown outcome. | 11, 12, 13 |
| Cross-partition delivery | The receiver keeps one sequence record for each sender, in place of one record for each message. | 15, 17 |
| Deletion | A tombstone fences the instance. The deletion closes the streams into the deleted set, purges, and frees the ID. It only rolls forward. | 16 |
| Work discovery | Every node also scans ranges that it does not lease, at a low rate. Completeness needs no lease, no change feed and no peer channel. | 14 |

Three things are still missing. The TLA+ models of specification 17 are planned, not written. The forecast for the validation suite in specification 18 is a forecast. Some points about the Rust SDK are marked "to confirm".

## Proposals that need a decision

The specifications had to choose a design for each of these points. Each one is a proposal until it is decided.

| # | Proposal | Open decision of the high-level design | Specification |
|---|---|---|---|
| 1 | A fetch returns at most 40 messages. A turn that does not fit one batch fails with a permanent error. | 1 | 12 |
| 2 | Work from another process waits for a hint, a feed read or a scan. A fetch with a zero timeout can miss it. | 3 | 14 |
| 3 | The fence of a deletion is atomic inside one partition, up to 100 instances. The purge is not atomic. A deletion that started is never undone. | 4 | 16 |
| 4 | One sequence record for each sender and receiver, kept 30 days. "Delivered once" holds inside five stated bounds. Outside them, delivery is at-least-once. | 5 | 15 |
| 5 | The peer channel uses direct calls between nodes. The backstop scan covers its failure. | 6 | 14 |
| 6 | Every stored document names its incarnation. IDs are longer, and a reader takes the header first. | New | 10 |
| 7 | Client messages and start messages follow an instance ID that is used again, as in the SQL providers. | New | 12, 15 |
| 8 | The strict session fetch keeps two writes. It guarantees their order, not that both locks are held at one instant. | Decided as strict | 13 |

## Decision log

| Date | Decision |
|---|---|
| December 18, 2026 | Scale across orchestration trees. One tree stays in one logical partition. |
| December 19, 2026 | A sub-orchestration with a caller-chosen ID gets its own partition and uses the outbox. |
| December 19, 2026 | Session affinity is strict: item lock, then a conditional session-lock write, then dispatch. |
| December 19, 2026 | The provider is developed in one folder behind the `cosmos` feature. It moves to its own repository before code merges. |

Section 12 of the high-level design lists the open decisions.

## Conventions

- Diagrams are SVG files in `diagrams/`.
- Links to source code are pinned to a commit.
- A statement about Cosmos DB cost is an estimate until it is measured.
