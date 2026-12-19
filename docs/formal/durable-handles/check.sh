#!/usr/bin/env bash
# Usage: TLA2TOOLS_JAR=/path/to/tla2tools.jar bash check.sh Protocol Replay Control
# No arguments never starts a full run.
set -eu -o pipefail
cd "$(dirname "$0")"
if (( $# == 0 )); then echo "Specify Protocol, Replay or Control." >&2; exit 2; fi
unset PGHOST PGPORT PGUSER PGPASSWORD PGDATABASE PGSSLMODE DATABASE_URL AZURE_CLIENT_ID AZURE_TENANT_ID AZURE_FEDERATED_TOKEN_FILE
jar=${TLA2TOOLS_JAR:-/tmp/tla2tools.jar}
echo "936a262061c914694dfd669a543be24573c45d5aa0ff20a8b96b23d01e050e88  $jar" | sha256sum -c -
mkdir -p results states
bad=0
for suite in "$@"; do
  tsv="results/$suite.results.tsv"
  : > "$tsv"
  while IFS=$'\t' read -r caseid module mode expected desc || [[ -n "$caseid" ]]; do
    log=results/$caseid.log
    cmd=(java -Xmx1400m -XX:+UseParallelGC -cp "$jar" tlc2.TLC -workers 1 -metadir "states/$caseid" -config "$caseid.cfg" "$module.tla")
    { date -u; java -version; sha256sum "$module.tla" "$caseid.cfg"; echo "${cmd[*]}"; } > "$log" 2>&1
    rc=0
    "${cmd[@]}" >> "$log" 2>&1 || rc=$?
    actual=VOID
    states=$(sed -nE 's/.*generated, ([0-9,]+) distinct states found.*/\1/p' "$log" | tail -1 | tr -d ,)
    if [[ ${states:-0} -gt 1 ]] && grep -q 'Finished in' "$log"; then
      if [[ $rc == 0 ]] && grep -q 'Model checking completed. No error has been found.' "$log" && grep -q ' 0 states left on queue' "$log"; then
        actual=PASS
      elif [[ $rc != 0 ]] && grep -q '^State 1:' "$log"; then
        actual=$(sed -nE 's/^Error: Invariant ([[:alnum:]_]+) is violated.*/\1/p' "$log" | head -1)
        actual=${actual:-VOID}
      fi
    fi
    printf '%s\t%s\t%s\t%s\t%s\t%s\t%s\n' "$caseid" "$module" "$mode" "$expected" "$actual" "${states:-0}" "$rc" | tee -a "$tsv"
    if [[ $expected != "$actual" ]]; then bad=1; grep -m 3 -E 'Error|Exception|line [0-9]' "$log" || true; fi
  done < "${suite}Cases.tsv"
  test -s "$tsv"
  test "$(wc -l < "$tsv")" -eq "$(awk 'END{print NR}' "${suite}Cases.tsv")"
done
exit "$bad"
