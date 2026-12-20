# duroxide-cosmos

**A Duroxide provider for Azure Cosmos DB for NoSQL · Design stage**

This folder holds the design of a Duroxide storage provider on Azure Cosmos DB. It contains no code yet. Nothing here is built or measured.

## Status

| Item | State |
|---|---|
| High-level design | Written, revision 4. Open for review. |
| Detailed specifications | Draft 2 of specifications 10 to 17, and draft 1 of the provider API map. Reviewed twice. See the [document index](docs/README.md). |
| Formal models | Planned in the [invariants and failure model](docs/17-invariants-and-failure-model.md). Not written. |
| Code | Not started. |
| Branch | `waldemort/cosmos-provider`. It does not merge into `main`. |

## How this folder is organised

The whole provider lives in this one folder. It moves to its own repository before any code merges. The [layout and extraction plan](docs/00-layout-and-extraction.md) gives the rules.

| Path | Content |
|---|---|
| `docs/` | High-level design, detailed specifications and diagrams. |
| `src/` | Provider code. Added with the first code commit. |
| `tests/` | Validation-suite wiring and provider tests. Added with the first code commit. |

## Start here

1. [High-level design](docs/01-high-level-design.md)
2. [Provider API map](docs/18-provider-api-map.md), section 6: every deviation from the provider contract
3. [Document index, review status and decision log](docs/README.md)
