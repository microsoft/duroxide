# duroxide-cosmos

**A Duroxide provider for Azure Cosmos DB for NoSQL · Design stage**

This folder holds the design of a Duroxide storage provider on Azure Cosmos DB. It contains no code yet. Nothing here is built or measured.

## Status

| Item | State |
|---|---|
| High-level design | Written, revision 3. Open for review. |
| Detailed specifications | In progress. See the [document index](docs/README.md). |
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
2. [Session affinity comparison](docs/02-session-affinity-comparison.md)
3. [Document index and decision log](docs/README.md)
