# SQLite SQLx upgrade fixture

This tests the planned, unreleased 0.3.0 upgrade using separate executables,
Cargo workspaces and target directories. It does not ship a dual-runtime
migration bridge.

| Executable | Core | SQLx | Source |
|---|---|---|---|
| `legacy` | `=0.2.1` | `=0.8.6` | Published registry releases |
| `candidate` | `0.3.0` | `=0.9.1` | This core checkout |

Use the repository's Rust toolchain and Bash, from the repository root.
Use synthetic data only: the legacy executable intentionally retains the old
dependency graph. Do not patch its registry dependencies.

## Run

The first builds generate the ignored fixture lockfiles. The four subsequent
phases use those locks; do not commit them. Each run needs a fresh store and
evidence directory.

```bash
set -euo pipefail
fixture=tests/fixtures/sqlx-upgrade
legacy="$fixture/legacy/Cargo.toml"
candidate="$fixture/candidate/Cargo.toml"
state="$(mktemp -d)"
mkdir "$state/evidence"
printf 'Fixture state: %s\n' "$state"

cargo build --manifest-path "$legacy" --target-dir "$state/legacy-target"
cargo build --manifest-path "$candidate" --target-dir "$state/candidate-target"
cargo nextest run --locked --manifest-path "$candidate" --target-dir "$state/candidate-target"
cargo run --locked --manifest-path "$legacy" --target-dir "$state/legacy-target" \
  -- seed "$state/store.db" "$state/evidence"
cargo run --locked --manifest-path "$candidate" --target-dir "$state/candidate-target" \
  -- resume "$state/store.db" "$state/evidence"
cargo run --locked --manifest-path "$legacy" --target-dir "$state/legacy-target" \
  -- reject-new "$state/store.db" "$state/evidence"
cargo run --locked --manifest-path "$candidate" --target-dir "$state/candidate-target" \
  -- finish "$state/store.db" "$state/evidence"
```

`seed` creates completed history and a suspended orchestration with durable KV,
custom status and a queued event. `resume` recovers the old work and creates a
new-version-pinned execution. `reject-new` proves that a default old worker
cannot claim that execution, while a positive old-worker control still runs.
`finish` completes the new execution with the candidate.

Every phase checks its role and core version, requires drained shutdown, and
fails on changed prior state or unexpected activity calls. Successful runs have
activity-call counts **1 / 0 / 0 / 0**. The processes print their linked SQLite
versions; the qualified 0.2.1-to-0.3.0 graph used **3.46.0 -> 3.54.1**.

Candidate phases explicitly validate the candidate's embedded SQLx migrations
before running the workload, independently of the file-backed provider's
startup validation. Both checks reject migration errors. A checksum mismatch
fails the phase, including an LF/CRLF difference in migration files. Migration
checkouts enforce LF endings, but existing mismatched stores are not repaired.
Keep migration bytes consistent with the release that seeded the store; do not
rewrite stored checksums to make a run pass. The legacy executable does not
validate against checkout migrations.

## Evidence and limits

Keep the JSON checkpoints and phase results under `$state/evidence`, the printed
versions, and both resolved lockfiles when recording a run. Preserve failed-run
evidence before removing only that run's generated state directory. The store
is checkpointed and its pool closed between phases.

This checks a bounded, stopped-process upgrade, not production backup/restore,
rolling upgrades, arbitrary downgrades, or exactly-once external effects.
Changing replay ranges or relabeling stored version pins invalidates the
old-worker rejection control. Follow the
[operational upgrade guide](../../../README.md#planned-030-upgrade-unreleased)
for a real deployment; fixture success is not release or platform clearance.
