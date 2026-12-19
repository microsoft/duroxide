#!/usr/bin/env bash
set -euo pipefail

JAVA="${JAVA:-java}"
TLA_JAR="${TLA_JAR:-/workspace/toolchains/tla-tools/tla2tools.jar}"
DIR="$(cd "$(dirname "$0")" && pwd)"
TMP="$(mktemp -d)"
trap 'rm -rf "$TMP"' EXIT

run_case() {
    local cfg="$1"
    local expect="$2"
    local out="$TMP/${cfg}.out"
    set +e
    "$JAVA" -XX:+UseParallelGC -cp "$TLA_JAR" tlc2.TLC \
        -workers auto -metadir "$TMP/meta-${cfg}" \
        -config "$DIR/$cfg" "$DIR/MissingInstanceFetch.tla" >"$out" 2>&1
    local rc=$?
    set -e

    local stats
    stats=$(grep -E 'states generated,.*distinct states found' "$out" | tail -n 1 || true)
    local depth
    depth=$(grep -E 'The depth of the complete state graph search is' "$out" | tail -n 1 || true)
    local violated
    violated=$(grep -E '(Invariant .* is violated\.|Temporal properties were violated\.|Deadlock reached\.)' "$out" | head -n 1 || true)

    if [ "$expect" = "PASS" ]; then
        if [ "$rc" -ne 0 ] || ! grep -q "Model checking completed. No error has been found." "$out"; then
            echo "FAIL $cfg: expected PASS, got rc=$rc ($violated)"
            tail -n 30 "$out"
            exit 1
        fi
        echo "OK   $cfg -> PASS | $stats | $depth"
    elif [ "$expect" = "TEMPORAL" ]; then
        if [ "$rc" -eq 0 ] || ! grep -q "Temporal properties were violated." "$out"; then
            echo "FAIL $cfg: expected temporal property violation, got rc=$rc ($violated)"
            tail -n 30 "$out"
            exit 1
        fi
        echo "OK   $cfg -> REJECTED (Live_NoQueueBlock) | $stats"
    else
        if [ "$rc" -eq 0 ] || ! grep -q "Invariant $expect is violated." "$out"; then
            echo "FAIL $cfg: expected violation of $expect, got rc=$rc ($violated)"
            tail -n 30 "$out"
            exit 1
        fi
        echo "OK   $cfg -> REJECTED ($expect) | $stats"
    fi
}

run_case MissingInstanceFetch.cfg                 PASS
run_case MissingInstanceFetch_no_start.cfg        PASS
run_case MissingInstanceFetch_other_only.cfg      PASS
run_case MissingInstanceFetch_old_sqlite.cfg      TEMPORAL
run_case MissingInstanceFetch_old_drop.cfg        Inv_EarlyCancelDelivers
run_case MissingInstanceFetch_old_drop_budget.cfg Inv_DropOnlyAfterBudget
run_case Witness_OtherInstanceRuns.cfg            Canary_OtherInstanceRuns
run_case Witness_EarlyCancelDelivers.cfg          Canary_EarlyCancelDelivers
run_case Witness_CancelDropsAfterBudget.cfg       Canary_CancelDropsAfterBudget
run_case Witness_OtherMsgDropped.cfg              Canary_OtherMsgDropped

echo "ALL 10 TLC CASES MATCHED EXPECTED OUTCOMES."
