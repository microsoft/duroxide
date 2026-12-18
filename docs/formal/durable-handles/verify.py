"""Audit TLC receipts without invoking the checker."""
from collections import Counter
import csv
import hashlib
from pathlib import Path
import re
import sys

root = Path(__file__).parent
results = root / "results"
seen = set()
errors = []
counts = Counter()

def rows(path):
    with path.open(encoding="utf-8") as src:
        return list(csv.reader(src, delimiter="\t"))

def verify(group, case, module, mode, expected, observed, states, rc):
    log = (results / (case + ".log")).read_text()
    for filename in [module + ".tla", case + ".cfg"]:
        digest = hashlib.sha256((root / filename).read_bytes()).hexdigest()
        if digest + "  " + filename not in log:
            return "input mismatch: " + filename
    if f"-config {case}.cfg {module}.tla" not in log or "TLC2 Version 2.19" not in log:
        return "unexpected command or version"
    found = re.findall(r"generated, ([\d,]+) distinct states found", log)
    if not found or int(found[-1].replace(",", "")) != int(states) or int(states) < 2:
        return "missing or mismatched distinct-state count"
    if "Finished in" not in log or observed != expected:
        return f"expected {expected}, got {observed}"
    if mode == "comparison":
        if rc != "0" or expected != "PASS" or "0 states left on queue" not in log:
            return "incomplete positive search"
        if "Model checking completed. No error has been found." not in log:
            return "missing exhaustive verdict"
    elif mode in {"diagnostic", "deliberate"}:
        if rc != "12" or "State 1:" not in log or f"Error: Invariant {expected} is violated" not in log:
            return "missing expected trace"
    else:
        return "unknown class"
    counts[(group, mode)] += 1

for group in ["Protocol", "Replay", "Review", "Control"]:
    manifest = rows(root / (group + "Cases.tsv"))
    actual = rows(results / (group + ".results.tsv"))
    if len(actual) != len(manifest):
        errors.append(f"{group}: got {len(actual)} of {len(manifest)} results")
    for planned, row in zip(manifest, actual):
        case = planned[0]
        if row[:4] != planned[:4] or case in seen or len(row) != 7:
            errors.append(f"{case}: duplicate or mismatched identity")
            continue
        seen.add(case)
        error = verify(group, *row)
        if error:
            errors.append(f"{case}: {error}")
    print(group, *(f"{k}={counts[group,k]}" for k in ("comparison","diagnostic","deliberate")))
if seen != {p.stem for p in root.glob("*.cfg")} or seen != {p.stem for p in results.glob("*.log")}:
    errors.append("result, log and configuration lists differ")
if errors:
    print("\n".join(errors), file=sys.stderr)
    sys.exit(1)
print(f"Verified {len(seen)} cases against local inputs, exact logs and outcome classes.")
