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
| 12 | [Orchestration turn](12-orchestration-turn.md) | Enqueue, fetch, ack, renew and abandon for orchestrations. | Draft 1, in review |
| 13 | [Activities and sessions](13-activities-and-sessions.md) | The worker queue, cancellation and strict session affinity. | Draft 1, in review |
| 14 | [Work discovery](14-work-discovery.md) | Partition manager, change feed readers, ready queues, timers, range scan and forwarding. | Draft 1, in review |
| 15 | [Cross-partition messaging](15-cross-partition-messaging.md) | Outbox, delivery records, ordering and retention. | Draft 1, in review |
| 16 | [Management and deletion](16-management-and-deletion.md) | Status reads, pruning, deletion and the admin interface. | Draft 1, in review |
| 17 | [Invariants and failure model](17-invariants-and-failure-model.md) | Promises, fault model, the abstract machine of the whole provider and the plan for TLA+ models. | Draft 1 |
| 18 | Provider API map | Each provider call, its algorithm and its validation tests. | Planned |

Each detailed specification has the same parts: stored state, algorithms as numbered steps, an abstract state machine, invariants and failure cases.

## Review status

Draft 1 of specifications 12 to 16 is under independent review. The first review round found open correctness issues in four areas.

| Area | Issue | Specifications |
|---|---|---|
| Fetch of a turn | Which messages a fetch locks, and how it treats messages with no instance. | 12, 14 |
| Lost replies | Proof of which ack or append committed after an unknown outcome. | 12, 13 |
| Cross-partition delivery | A stalled relay that sends a message after its delivery record expired. | 15 |
| Deletion | Reuse of an instance ID while an older deletion, prune or delivery is still in flight. | 12, 15, 16 |

Draft 2 will address them. Do not implement from Draft 1.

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
