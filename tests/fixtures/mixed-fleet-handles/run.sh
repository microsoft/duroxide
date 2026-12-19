#!/usr/bin/env bash
set -euo pipefail

FIXTURE_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
STATE_DIR="$(mktemp -d "${TMPDIR:-/tmp}/mixed-fleet-handles.XXXXXX")"
trap 'rm -rf "$STATE_DIR"' EXIT

echo "Mixed-fleet handles state: $STATE_DIR"

for role in candidate old-030 old-p1; do
  cargo fmt --manifest-path "$FIXTURE_DIR/$role/Cargo.toml" -- --check
  CARGO_TARGET_DIR="$STATE_DIR/$role-target" cargo build --manifest-path "$FIXTURE_DIR/$role/Cargo.toml"
done

CANDIDATE="$STATE_DIR/candidate-target/debug/mixed-fleet-handles-candidate"
OLD_030="$STATE_DIR/old-030-target/debug/mixed-fleet-handles-old-030"
OLD_P1="$STATE_DIR/old-p1-target/debug/mixed-fleet-handles-old-p1"

echo "=== Test 1: old_worker_runs_owned_child_and_record_settles ==="
"$CANDIDATE" t1-start "$STATE_DIR/t1.db" "$STATE_DIR/t1.json"
"$OLD_030"   t1-run-child "$STATE_DIR/t1.db" "$STATE_DIR/t1.json"
"$CANDIDATE" t1-finish "$STATE_DIR/t1.db" "$STATE_DIR/t1.json"

echo "=== Test 2: old_worker_drops_handle_reply_for_recreated_owner ==="
"$CANDIDATE" t2-seed-delete "$STATE_DIR/t2.db" "$STATE_DIR/t2.json"
"$OLD_030"   t2-recreate-owner "$STATE_DIR/t2.db" "$STATE_DIR/t2.json"

echo "=== Test 3: old_worker_child_size_limit_failure_settles_record ==="
"$CANDIDATE" t3-start "$STATE_DIR/t3.db" "$STATE_DIR/t3.json"
"$OLD_P1"    t3-run-oversized-child "$STATE_DIR/t3.db" "$STATE_DIR/t3.json"
"$CANDIDATE" t3-finish "$STATE_DIR/t3.db" "$STATE_DIR/t3.json"

echo "ALL 3 MIXED-FLEET H32 TESTS PASSED"
