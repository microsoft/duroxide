# Repository layout and extraction plan

**Duroxide provider for Azure Cosmos DB · Working rules for the branch**

The provider lives in one folder, `duroxide-cosmos/`, on the branch `waldemort/cosmos-provider`. A Cargo feature named `cosmos` compiles it into Duroxide. The folder moves to its own repository before any code merges.

## 1. Rules

1. Everything for the provider stays inside `duroxide-cosmos/`: code, tests, design documents and diagrams.
2. The branch does not merge into `main`. It is a working area.
3. Provider code uses only Duroxide's public API. It writes `duroxide::`, never `crate::`.
4. The default build of Duroxide does not change. Without the feature, no provider code and no Azure dependency compiles.
5. A change that the provider needs in Duroxide core goes to `main` in its own pull request. The branch then merges `main`.

## 2. Layout

```text
duroxide/                         branch waldemort/cosmos-provider
├── Cargo.toml                    feature `cosmos`, off by default          [first code commit]
├── src/lib.rs                    one line: extern crate self as duroxide   [first code commit]
├── src/providers/mod.rs          module `cosmos` behind the feature        [first code commit]
└── duroxide-cosmos/              the future repository, complete
    ├── README.md                                                           [now]
    ├── docs/                     design documents and diagrams             [now]
    ├── Cargo.toml                manifest of the future crate              [first code commit]
    ├── src/                      provider code                             [first code commit]
    └── tests/                    validation suite and provider tests       [first code commit]
```

The branch holds documents only at this stage. The entries marked "first code commit" do not exist yet.

## 3. The feature flag

SQLite sits inside the Duroxide crate behind the feature `sqlite`. The Cosmos DB provider uses the same idea, but its files stay in `duroxide-cosmos/`. Three small additions to Duroxide include them.

```toml
# Cargo.toml
[features]
cosmos = []        # will list the optional Azure SDK dependencies

[[test]]
name = "cosmos_provider"
path = "duroxide-cosmos/tests/provider_validations.rs"
required-features = ["cosmos", "provider-test"]

[workspace]
exclude = ["duroxide-cosmos"]
```

```rust
// src/lib.rs
#[cfg(feature = "cosmos")]
extern crate self as duroxide;

// src/providers/mod.rs
#[cfg(feature = "cosmos")]
#[path = "../../duroxide-cosmos/src/lib.rs"]
pub mod cosmos;
```

The line in `src/lib.rs` lets code inside the crate name it `duroxide`. The provider then uses the same paths in this repository and in its own. Applications reach the provider as `duroxide::providers::cosmos`.

These additions are not compiled yet. The first code commit must prove them.

| Purpose | Command |
|---|---|
| Build Duroxide without the provider | `cargo build` |
| Build Duroxide with the provider | `cargo build --features cosmos` |
| Run the provider validation suite | `cargo test --features cosmos,provider-test --test cosmos_provider` |
| Check that the folder builds alone | `cargo check --manifest-path duroxide-cosmos/Cargo.toml` |

## 4. Why the folder also builds alone

`duroxide-cosmos/Cargo.toml` is the manifest of the future crate. It depends on Duroxide by path, as `sqlite-stress/` does in this repository.

```toml
# duroxide-cosmos/Cargo.toml
[package]
name = "duroxide-cosmos"

[dependencies]
duroxide = { path = ".." }

[dev-dependencies]
duroxide = { path = "..", features = ["provider-test"] }
```

Inside the Duroxide crate, provider code can reach private items by mistake. The standalone build cannot reach them, so it finds that mistake. It is also the build that the new repository will use.

## 5. Move to a separate repository

1. Release the Duroxide version that holds every core change the provider needs.
2. Create the new repository. The proposed name is `duroxide-cosmos`.
3. Split the folder with its history: `git subtree split --prefix=duroxide-cosmos -b cosmos-export`.
4. Push `cosmos-export` to the new repository as `main`.
5. In its `Cargo.toml`, replace the path dependency with the released Duroxide version.
6. Delete the branch in the Duroxide repository.

| Item | After the move |
|---|---|
| `duroxide-cosmos/` with its commit history | It is the root of the new repository. |
| Provider source files | Unchanged. They already write `duroxide::`. |
| The three additions in Duroxide | Dropped with the branch. They never reach `main`. |
| Core changes for the provider | Already in `main`, through their own pull requests. |

## 6. Alternatives

| Alternative | Trade-off |
|---|---|
| Provider under `src/providers/cosmos/`, as SQLite | Code, tests and documents sit in three places. The move must rewrite every `crate::` path. |
| A standalone crate only, with no feature | It needs no additions to Duroxide. It gives no feature flag inside Duroxide. |

## 7. Open points

| # | Point | Proposal |
|---|---|---|
| 1 | Name of the folder, crate and repository | `duroxide-cosmos`, in line with `duroxide-pg`. |
| 2 | Azure SDK crates that the feature lists | Decide after a survey of the Rust SDK. |
| 3 | Emulator and live account for tests | Decide with the test plan. |
