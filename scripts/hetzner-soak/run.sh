#!/usr/bin/env bash
# Mixed Go + Rust Mimir soak orchestrator. Env: DUR_S (default 43200), QPS (default 2.0).
set -uo pipefail
cd /opt/soak
DUR_S=${DUR_S:-43200}
QPS=${QPS:-2.0}
OUT=/opt/soak/out
mkdir -p "$OUT"
exec > >(tee -a "$OUT/run.log") 2>&1
log() { echo "[$(date -u +%FT%TZ)] $*"; }
P=172.31.0.
INGS="${P}31 ${P}32 ${P}33 ${P}34"

log "start DUR_S=$DUR_S QPS=$QPS SKIP_TO_VERIFY=${SKIP_TO_VERIFY:-0}"
# The query driver starts 6 minutes in and stops 30s before the writer.
[[ "$DUR_S" -ge 900 ]] || { log "ABORT: DUR_S must be at least 900"; exit 1; }
if [[ "${SKIP_TO_VERIFY:-0}" != 1 ]]; then
mkdir -p data && for n in $(awk '{print $1}' procs.txt) redpanda minio prometheus; do mkdir -p "data/$n"; done
chmod -R 777 data
systemctl stop soak-cgexporter 2>/dev/null; systemd-run --unit=soak-cgexporter python3 /opt/soak/cgexporter.py
docker compose up -d redpanda minio prometheus node-exporter $(docker compose config --services | grep '^mc-')
for i in $(seq 1 90); do docker exec redpanda rpk cluster health 2>/dev/null | grep -q 'Healthy:.*true' && break; sleep 2; done
docker exec redpanda rpk topic create mimir-ingest -p 2 -r 1 || true
docker exec redpanda rpk topic describe mimir-ingest | head -20
docker compose up -d
log "waiting for /ready"
for i in $(seq 1 120); do
  notready=""
  while read -r n ip impl tgt; do
    code=$(curl -s -o /dev/null -w '%{http_code}' --max-time 3 "http://$ip:8080/ready")
    [[ "$code" == 200 ]] || notready="$notready $n($code)"
  done < procs.txt
  [[ -z "$notready" ]] && break
  sleep 5
done
log "not ready after wait: ${notready:-none}"
[[ -n "$notready" ]] && { log "ABORT: not ready"; docker compose ps; exit 1; }
date -u +%s > "$OUT/t_start"
log "writer start"
./soakctl write -targets "http://${P}41:8080,http://${P}42:8080" -duration "${DUR_S}s" -out "$OUT/write" > "$OUT/write.log" 2>&1 &
WP=$!
sleep 360
log "query driver start"
./soakctl query -tee "http://${P}100:8090" -rust "http://${P}91:8080/prometheus" -go "http://${P}92:8080/prometheus" \
  -state "$OUT/write/state.json" -qps "$QPS" -duration "$((DUR_S - 390))s" -out "$OUT/query" > "$OUT/query.log" 2>&1 &
QP=$!
wait $QP; log "query driver exit=$?"
wait $WP; log "writer exit=$?"
date -u +%s > "$OUT/t_write_end"
sleep 120
log "flush ingesters"
PIDS=()
for ip in $INGS; do
  ( r=$(curl -s -o /dev/null -w '%{http_code} %{time_total}s' --max-time 1800 -X POST "http://$ip:8080/ingester/flush?wait=true"); log "flush $ip -> $r" ) &
  PIDS+=($!)
done
wait "${PIDS[@]}"
log "sleep 5m for shipping, bucket index, store-gateway sync"
sleep 300
fi
date -u +%s > "$OUT/t_verify_start"
V="-state $OUT/write/state.json -failures $OUT/write/failures.jsonl -out $OUT/verify"
log "verify qf-rust + qf-go"
./soakctl verify -url "http://${P}91:8080/prometheus" -name qf-rust $V > "$OUT/verify-qf-rust.log" 2>&1 &
V1=$!
./soakctl verify -url "http://${P}92:8080/prometheus" -name qf-go $V > "$OUT/verify-qf-go.log" 2>&1 &
V2=$!
wait $V1 $V2
log "verify querier-rust + querier-go"
./soakctl verify -url "http://${P}81:8080/prometheus" -name querier-rust $V > "$OUT/verify-querier-rust.log" 2>&1 &
V1=$!
./soakctl verify -url "http://${P}82:8080/prometheus" -name querier-go $V > "$OUT/verify-querier-go.log" 2>&1 &
V2=$!
wait $V1 $V2
date -u +%s > "$OUT/t_verify_end"
tail -n 2 "$OUT"/verify-*.log
./collect.sh
log "DONE"
