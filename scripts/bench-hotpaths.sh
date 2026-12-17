#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
export CARGO_TARGET_DIR="${CARGO_TARGET_DIR:-$ROOT_DIR/target}"

BENCHES=(
    querier_eval_hotpath
    sg_hotpaths
    ingester_read_hotpath
)
EXPECTED_BENCH_NAMES=(
    ingester_qs_encode_and_snappy_10k
    ingester_snappy_frame_compress_2mb
    querier_eval_sum_rate_by_region_job
    querier_eval_topk_increase
    querier_iter_1src_xor_batch
    querier_iter_3src_chained_xor
    sg_hashcache_filter_multi_gen_50k
    sg_hashcache_filter_single_gen_50k
    sg_series_for_ref_key_format
    sg_series_streaming_multi_block
)

LOG_DIR="$(mktemp -d)"
trap 'rm -rf "$LOG_DIR"' EXIT
started_at="$(date +%s)"

cd "$ROOT_DIR"
for bench in "${BENCHES[@]}"; do
    echo "==> cargo bench --locked --bench $bench"
    cargo bench --locked --bench "$bench" 2>&1 | tee "$LOG_DIR/$bench.log"
done

printf '\n%-42s %12s %16s %16s\n' "BENCHMARK" "median_ms" "ns_per_item" "throughput"
printf '%-42s %12s %16s %16s\n' "------------------------------------------" "------------" "----------------" "----------------"
awk -v expected_names="${EXPECTED_BENCH_NAMES[*]}" '
    BEGIN {
        expected_count = split(expected_names, expected, " ")
        for (i = 1; i <= expected_count; i++) {
            expected_seen[expected[i]] = 0
        }
    }
    function is_finite_number(value) {
        if (value !~ /^[+-]?([0-9]+([.][0-9]*)?|[.][0-9]+)([eE][+-]?[0-9]+)?$/) {
            return 0
        }
        number = value + 0
        return number == number && number <= 1.7976931348623157e308 && number >= -1.7976931348623157e308
    }
    /^BENCH / {
        name = $2
        if (!(name in expected_seen)) {
            printf "unexpected BENCH result: %s\n", name > "/dev/stderr"
            failed = 1
            next
        }
        expected_seen[name]++
        median = ns = throughput = ""
        median_seen = ns_seen = throughput_seen = 0
        malformed = 0
        for (i = 3; i <= NF; i++) {
            if (split($i, kv, "=") != 2) {
                printf "malformed BENCH token for %s: %s\n", name, $i > "/dev/stderr"
                malformed = 1
                continue
            }
            if (kv[1] == "median_ms") {
                median_seen++
                median = kv[2]
            } else if (kv[1] == "ns_per_item") {
                ns_seen++
                ns = kv[2]
            } else if (kv[1] == "throughput") {
                throughput_seen++
                throughput = kv[2]
            }
        }
        if (median_seen != 1 || ns_seen != 1 || throughput_seen != 1) {
            printf "expected exactly one median_ms, ns_per_item and throughput for %s: got %d, %d, %d\n", name, median_seen, ns_seen, throughput_seen > "/dev/stderr"
            failed = 1
            next
        }
        if (malformed || !is_finite_number(median) || !is_finite_number(ns) || !is_finite_number(throughput)) {
            printf "non-finite or malformed BENCH metrics for %s: median_ms=%s ns_per_item=%s throughput=%s\n", name, median, ns, throughput > "/dev/stderr"
            failed = 1
            next
        }
        printf "%-42s %12s %16s %16s\n", name, median, ns, throughput
        count++
    }
    END {
        if (count != 10) {
            printf "expected 10 BENCH results, parsed %d\n", count > "/dev/stderr"
            failed = 1
        }
        for (i = 1; i <= expected_count; i++) {
            name = expected[i]
            if (expected_seen[name] != 1) {
                printf "expected exactly one BENCH result for %s, parsed %d\n", name, expected_seen[name] > "/dev/stderr"
                failed = 1
            }
        }
        if (failed) {
            exit 1
        }
    }
' "$LOG_DIR"/*.log

printf '\nbench-hotpaths elapsed_seconds=%d\n' "$(( $(date +%s) - started_at ))"
