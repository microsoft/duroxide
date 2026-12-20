# Duroxide on Azure Cosmos DB: design documents

**Document index · Decision log**

Read the high-level design first. The detailed specifications then define the stored data, the algorithms and the state machines.

## Documents

| # | Document | Content | State |
|---|---|---|---|
| 00 | [Layout and extraction](00-layout-and-extraction.md) | Folder layout, the `cosmos` feature and the move to a separate repository. | Written |
| 01 | [High-level design](01-high-level-design.md) | Architecture, data placement, the main paths, cost and open decisions. | Written, revision 3 |
| 02 | [Session affinity comparison](02-session-affinity-comparison.md) | The session takeover race in SQLite, PostgreSQL and this design. | Written |
| 10 | [Data model](10-data-model.md) | Containers, document types, IDs, indexes and expiry. | Draft 1 |
| 11 | [Leases and locks](11-leases-and-locks.md) | The lease protocol, the four kinds of ownership and the ownership check of each storage operation. | Draft 1 |
| 12 | Orchestration turn | Enqueue, fetch, ack, renew and abandon for orchestrations. | In progress |
| 13 | Activities and sessions | The worker queue, cancellation and strict session affinity. | In progress |
| 14 | Work discovery | Partition manager, change feed readers, ready queues, timers, range scan and forwarding. | In progress |
| 15 | Cross-partition messaging | Outbox, delivery records, ordering and retention. | In progress |
| 16 | Management and deletion | Status reads, pruning, deletion and the admin interface. | In progress |
| 17 | Invariants and failure model | Safety properties, failure cases and the plan for formal models. | Planned |
| 18 | Provider API map | Each provider call, its algorithm and its validation tests. | Planned |

Each detailed specification has the same parts: stored state, algorithms as numbered steps, an abstract state machine, invariants and failure cases.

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
