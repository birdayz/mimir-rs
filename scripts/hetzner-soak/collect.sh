#!/usr/bin/env bash
# Collect metrics, logs and drain timings into /opt/soak/out and tar it up.
set -uo pipefail
cd /opt/soak
OUT=/opt/soak/out
PROM=http://172.31.0.110:9090
TS=$(cat "$OUT/t_start"); TE=$(cat "$OUT/t_write_end"); D=$((TE - TS))
mkdir -p "$OUT/prom" "$OUT/logs"
q() { curl -s -G "$PROM/api/v1/query" --data-urlencode "query=$2" --data-urlencode "time=${3:-$TE}" > "$OUT/prom/$1.json"; }
q cpu_cores "increase(process_cpu_seconds_total{component!=\"\"}[${D}s]) / $D"
q rss_avg "avg_over_time(process_resident_memory_bytes{component!=\"\"}[${D}s])"
q rss_max "max_over_time(process_resident_memory_bytes{component!=\"\"}[${D}s])"
q rss_at_2h "process_resident_memory_bytes{component!=\"\"}" $((TS + 7200))
q rss_at_end "process_resident_memory_bytes{component!=\"\"}"
q fds_max "max_over_time(process_open_fds{component!=\"\"}[${D}s])"
q fds_at_end "process_open_fds{component!=\"\"}"
q c_cpu_cores "increase(container_cpu_usage_seconds_total{name!=\"\"}[${D}s]) / $D"
q c_ws_max "max_over_time(container_memory_working_set_bytes{name!=\"\"}[${D}s])"
q c_ws_avg "avg_over_time(container_memory_working_set_bytes{name!=\"\"}[${D}s])"
q c_rss_max "max_over_time(container_memory_rss{name!=\"\"}[${D}s])"
q c_majflt "increase(container_pgmajfault_total{name!=\"\"}[${D}s])"
q tee_compared "cortex_querytee_responses_compared_total"
q tee_responses "sum by (route, backend, status_code) (cortex_querytee_responses_total)"
q tee_latency_mean "sum by (route, backend) (rate(cortex_querytee_backend_request_duration_seconds_sum[${D}s])) / sum by (route, backend) (rate(cortex_querytee_backend_request_duration_seconds_count[${D}s]))"
q req_dur_mean "sum by (job, route) (increase(cortex_request_duration_seconds_sum[${D}s])) / sum by (job, route) (increase(cortex_request_duration_seconds_count[${D}s]))"
q ing_head_series "cortex_ingester_memory_series"
q ing_ingested "increase(cortex_ingester_ingested_samples_total[${D}s])"
q shipped "cortex_ingester_shipper_uploads_total"
q compactor_runs "cortex_compactor_runs_completed_total"
q compactor_failed "cortex_compactor_runs_failed_total"
q sg_blocks "cortex_bucket_store_blocks_loaded"
q up_min "min_over_time(up[${D}s])"
q soak "{__name__=~\"soak_.*\"}"
cp configs/*.yaml docker-compose.yml procs.txt "$OUT/" 2>/dev/null
docker ps -a --format '{{.Names}}' | while read -r c; do
  docker inspect -f '{{.Name}} restarts={{.RestartCount}} oom={{.State.OOMKilled}} status={{.State.Status}} exit={{.State.ExitCode}} started={{.State.StartedAt}}' "$c"
done > "$OUT/containers.txt"
while read -r n ip impl tgt; do
  docker logs "$n" > "$OUT/logs/$n.log" 2>&1
  echo "$n impl=$impl panics=$(grep -ci panic "$OUT/logs/$n.log") errors=$(grep -c 'level=error' "$OUT/logs/$n.log") warns=$(grep -c 'level=warn' "$OUT/logs/$n.log") lines=$(wc -l < "$OUT/logs/$n.log")"
done < procs.txt > "$OUT/logcounts.txt"
docker logs query-tee > "$OUT/logs/query-tee.log" 2>&1
# drain read path first (frontends, queriers), then schedulers, then the rest
tac procs.txt | while read -r n ip impl tgt; do
  s=$(date +%s.%N); docker stop -t 90 "$n" >/dev/null; e=$(date +%s.%N)
  echo "$n impl=$impl stop_s=$(echo "$e - $s" | bc) exit=$(docker inspect -f '{{.State.ExitCode}}' "$n")"
done > "$OUT/drain.txt"
tar czf /opt/soak/out.tgz -C /opt/soak out
echo "collected -> /opt/soak/out.tgz"
