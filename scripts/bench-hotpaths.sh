#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
export CARGO_TARGET_DIR="${CARGO_TARGET_DIR:-$ROOT_DIR/target}"

BENCHES=(
    querier_eval_hotpath
    sg_hotpaths
    ingester_read_hotpath
)

LOG_DIR="$(mktemp -d)"
trap 'rm -rf "$LOG_DIR"' EXIT

cd "$ROOT_DIR"
for bench in "${BENCHES[@]}"; do
    echo "==> cargo bench --locked --bench $bench"
    cargo bench --locked --bench "$bench" 2>&1 | tee "$LOG_DIR/$bench.log"
done

printf '
%-42s %12s %16s %16s
' "BENCHMARK" "median_ms" "ns_per_item" "throughput"
printf '%-42s %12s %16s %16s
' "------------------------------------------" "------------" "----------------" "----------------"
awk '
    /^BENCH / {
        name = $2
        median = ns = throughput = ""
        for (i = 3; i <= NF; i++) {
            split($i, kv, "=")
            if (kv[1] == "median_ms") median = kv[2]
            else if (kv[1] == "ns_per_item") ns = kv[2]
            else if (kv[1] == "throughput") throughput = kv[2]
        }
        if (median != "" && ns != "" && throughput != "") {
            printf "%-42s %12s %16s %16s\n", name, median, ns, throughput
            count++
        }
    }
    END {
        if (count != 10) {
            printf "expected 10 BENCH results, parsed %d\n", count > "/dev/stderr"
            exit 1
        }
    }
' "$LOG_DIR"/*.log
