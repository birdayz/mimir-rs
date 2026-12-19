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
    querier_iter_2src_chained_xor
    querier_iter_3replica_overlap_xor
    querier_iter_3src_chained_xor
    sg_hashcache_filter_multi_gen_50k
    sg_hashcache_filter_single_gen_50k
    sg_chunks_phase_subranges
    sg_series_for_ref_key_format
    sg_series_overlap_merge
    sg_series_streaming_multi_block
)

parse_logs() {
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
            median = ns = throughput = checksum = ""
            median_seen = ns_seen = throughput_seen = checksum_seen = 0
            malformed = 0
            for (i = 3; i <= NF; i++) {
                if (split($i, kv, "=") != 2 || kv[1] == "" || kv[2] == "") {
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
                } else if (kv[1] == "checksum") {
                    checksum_seen++
                    checksum = kv[2]
                    if (checksum !~ /^[0-9]+$/) {
                        printf "malformed BENCH checksum for %s: %s\n", name, $i > "/dev/stderr"
                        malformed = 1
                    }
                } else {
                    printf "unknown BENCH field for %s: %s\n", name, $i > "/dev/stderr"
                    malformed = 1
                }
            }
            if (median_seen != 1 || ns_seen != 1 || throughput_seen != 1 || checksum_seen > 1) {
                printf "invalid BENCH field counts for %s: median_ms=%d ns_per_item=%d throughput=%d checksum=%d\n", name, median_seen, ns_seen, throughput_seen, checksum_seen > "/dev/stderr"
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
            if (count != expected_count) {
                printf "expected %d BENCH results, parsed %d\n", expected_count, count > "/dev/stderr"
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
    ' "$@"
}

if [[ "${1:-}" == "--parse-logs" ]]; then
    shift
    parse_logs "$@"
    exit 0
fi

LOG_DIR="$(mktemp -d)"
trap 'rm -rf "$LOG_DIR"' EXIT
started_at="$(date +%s)"

cd "$ROOT_DIR"
for bench in "${BENCHES[@]}"; do
    echo "==> cargo bench --locked --bench $bench"
    cargo bench --locked --bench "$bench" 2>&1 | tee "$LOG_DIR/$bench.log"
done

parse_logs "$LOG_DIR"/*.log
printf '\nbench-hotpaths elapsed_seconds=%d\n' "$(( $(date +%s) - started_at ))"
