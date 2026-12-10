#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
OUT=../output/experiments
mkdir -p "$OUT"
rm -f "$OUT/e1.jsonl" "$OUT/cache.jsonl"
DEV=2023
run() { spark-submit --master "$1" --driver-memory 8g e1_experiment.py e1 "${@:2}" 2>/dev/null | grep RESULT; }

run "local[1]" --years $DEV
run "local[2]" --years $DEV
run "local[4]" --years $DEV
run "local[*]" --years $DEV
run "local[*]" --years 2023 2024
run "local[*]" --years 2022 2023 2024
run "local[*]" --years $DEV --partitions 0
spark-submit --master "local[*]" --driver-memory 8g e1_experiment.py cache --years $DEV 2>/dev/null | grep RESULT

python3 - <<'EOF'
import json
rows = [json.loads(l) for l in open("../output/experiments/e1.jsonl")]
t1 = rows[0]["wall_s"]
out = ["| master | cores | years | input partitions | time (s) | speed-up vs local[1] | stages | tasks | shuffle write (MB) | shuffle read (MB) |",
       "|---|---|---|---|---|---|---|---|---|---|"]
for r in rows:
    sp = f"{t1 / r['wall_s']:.2f}x" if len(r["years"]) == 1 else "-"
    parts = r["partitions"] or "1 per file"
    out.append(f"| {r['master']} | {r['cores']} | {'-'.join(map(str, r['years']))} | {parts} | {r['wall_s']} | {sp} | "
               f"{r['stages']} | {r['tasks']} | {r['shuffle_write_mb']} | {r['shuffle_read_mb']} |")
out += ["", "Cache comparison (same 2 queries, 1 year):", "", "| variant | time (s) | stages | tasks |", "|---|---|---|---|"]
for r in map(json.loads, open("../output/experiments/cache.jsonl")):
    out.append(f"| {r['variant']} | {r['wall_s']} | {r['stages']} | {r['tasks']} |")
    if "storage" in r:
        out.append(f"| Storage tab: {r['storage']} | | | |")
open("../output/experiments/e1_table.md", "w").write("\n".join(out) + "\n")
print("\n".join(out))
EOF
