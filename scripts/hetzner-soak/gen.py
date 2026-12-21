#!/usr/bin/env python3
"""Generate the mixed Go + Rust Mimir soak deployment (docker compose, per-process configs,
Prometheus scrape config, process list) into an output directory.

Topology (one host, docker bridge 172.31.0.0/24):
- Write path: Kafka ingest storage with 2 partitions; each partition is owned by one Rust and one
  Go ingester (zone-a = Rust, zone-b = Go). One Rust and one Go distributor.
- Two cross-wired read paths: qf-rust -> sched-go -> querier-rust and
  qf-go -> sched-rust -> querier-go. Each frontend has its own results cache; each querier and
  store-gateway uses the index/chunks/metadata caches of its own implementation.
- One Rust and one Go store-gateway (RF=2, zone-aware) and compactor.
- Go query-tee in front of both frontends (preferred backend: qf-go).
"""
import argparse
import os

P = "172.31.0."
MC = {
    "rust": {"results": P + "20", "index": P + "21", "chunks": P + "22", "meta": P + "23"},
    "go": {"results": P + "24", "index": P + "25", "chunks": P + "26", "meta": P + "27"},
}
PROCS = [
    dict(n="ing-a-0", impl="rust", target="ingester", ip=P + "31", id="ingester-zone-a-0", zone="zone-a"),
    dict(n="ing-a-1", impl="rust", target="ingester", ip=P + "32", id="ingester-zone-a-1", zone="zone-a"),
    dict(n="ing-b-0", impl="go", target="ingester", ip=P + "33", id="ingester-zone-b-0", zone="zone-b"),
    dict(n="ing-b-1", impl="go", target="ingester", ip=P + "34", id="ingester-zone-b-1", zone="zone-b"),
    dict(n="dist-rust", impl="rust", target="distributor", ip=P + "41"),
    dict(n="dist-go", impl="go", target="distributor", ip=P + "42"),
    dict(n="sg-rust", impl="rust", target="store-gateway", ip=P + "51", zone="zone-a"),
    dict(n="sg-go", impl="go", target="store-gateway", ip=P + "52", zone="zone-b"),
    dict(n="compactor-rust", impl="rust", target="compactor", ip=P + "61"),
    dict(n="compactor-go", impl="go", target="compactor", ip=P + "62"),
    dict(n="sched-rust", impl="rust", target="query-scheduler", ip=P + "71"),
    dict(n="sched-go", impl="go", target="query-scheduler", ip=P + "72"),
    dict(n="querier-rust", impl="rust", target="querier", ip=P + "81", sched=P + "72"),
    dict(n="querier-go", impl="go", target="querier", ip=P + "82", sched=P + "71"),
    dict(n="qf-rust", impl="rust", target="query-frontend", ip=P + "91", sched=P + "72"),
    dict(n="qf-go", impl="go", target="query-frontend", ip=P + "92", sched=P + "71"),
]


def mimir_config(p):
    c = MC[p["impl"]]
    pid = p.get("id", p["n"])
    sched = p.get("sched", P + "71")
    ing_ring = ""
    if p["target"] == "ingester":
        ing_ring = f"""    instance_id: {pid}
    instance_addr: {p["ip"]}
    instance_port: 9095
    instance_availability_zone: {p["zone"]}
    min_ready_duration: 0s
    final_sleep: 0s
"""
    return f"""# {p["n"]} ({p["impl"]}) -target={p["target"]}
target: {p["target"]}
multitenancy_enabled: true

server:
  http_listen_port: 8080
  grpc_listen_port: 9095
  log_level: warn
  grpc_server_max_recv_msg_size: 104857600
  grpc_server_max_send_msg_size: 104857600
  grpc_server_max_concurrent_streams: 1000

memberlist:
  node_name: {pid}
  bind_port: 7946
  advertise_addr: {p["ip"]}
  advertise_port: 7946
  join_members:
    - {P}31:7946
    - {P}33:7946
    - {P}41:7946
    - {P}42:7946

distributor:
  ring:
    kvstore:
      store: memberlist
    instance_id: {pid}
    instance_addr: {p["ip"]}
    instance_port: 9095

ingester_client:
  grpc_client_config:
    grpc_compression: snappy
    max_recv_msg_size: 104857600
    max_send_msg_size: 104857600

ingester:
  ring:
    kvstore:
      store: memberlist
    replication_factor: 2
    zone_awareness_enabled: true
{ing_ring}  partition_ring:
    kvstore:
      store: memberlist
    min_partition_owners_count: 1
    min_partition_owners_duration: 0s
  push_grpc_method_enabled: false

ingest_storage:
  enabled: true
  kafka:
    address: {P}10:9092
    topic: mimir-ingest
    auto_create_topic_enabled: true
    auto_create_topic_default_partitions: 2

querier:
  query_store_after: 2h

frontend:
  scheduler_address: {sched}:9095
  parallelize_shardable_queries: true
  cache_results: true
  results_cache:
    backend: memcached
    memcached:
      addresses: {c["results"]}:11211

frontend_worker:
  scheduler_address: {sched}:9095
  grpc_client_config:
    max_recv_msg_size: 104857600
    max_send_msg_size: 104857600

store_gateway:
  sharding_ring:
    kvstore:
      store: memberlist
    instance_id: {pid}
    instance_addr: {p["ip"]}
    instance_port: 9095
    replication_factor: 2
    zone_awareness_enabled: true
    instance_availability_zone: {p.get("zone", "zone-a")}
    wait_stability_min_duration: 0s
    wait_stability_max_duration: 0s

compactor:
  data_dir: /data/compactor
  compaction_interval: 15m
  sharding_ring:
    kvstore:
      store: memberlist
    instance_id: {pid}
    instance_addr: {p["ip"]}
    instance_port: 9095
    wait_stability_min_duration: 0s
    wait_stability_max_duration: 0s

limits:
  # Ingesters answer only the last 3h, so readback of older data is served by the
  # store-gateways alone (query_store_after must stay below this).
  query_ingesters_within: 3h
  native_histograms_ingestion_enabled: true
  max_global_series_per_user: 0
  ingestion_rate: 1000000
  ingestion_burst_size: 2000000
  cardinality_analysis_enabled: true

blocks_storage:
  backend: s3
  s3:
    endpoint: {P}11:9000
    bucket_name: mimir-blocks
    access_key_id: mimir
    secret_access_key: mimirsupersecret
    insecure: true
    bucket_lookup_type: path
  bucket_store:
    sync_dir: /data/sg
    # The default (10h) would keep the store-gateways from loading the blocks that serve
    # queries older than query_store_after (2h).
    ignore_blocks_within: 0s
    index_cache:
      backend: memcached
      memcached:
        addresses: {c["index"]}:11211
    chunks_cache:
      backend: memcached
      memcached:
        addresses: {c["chunks"]}:11211
    metadata_cache:
      backend: memcached
      memcached:
        addresses: {c["meta"]}:11211
  tsdb:
    dir: /data/tsdb

activity_tracker:
  filepath: ""
"""


def net(ip):
    return f"    networks:\n      soak:\n        ipv4_address: {ip}\n"


def compose(rust_image, go_image, tee_image):
    out = f"""name: soak
networks:
  soak:
    driver: bridge
    ipam:
      config:
        - subnet: 172.31.0.0/24
          gateway: 172.31.0.1

services:
  redpanda:
    image: redpandadata/redpanda:v26.2.7
    container_name: redpanda
    restart: unless-stopped
    command: [redpanda, start, --smp=2, --memory=3G, --reserve-memory=0M, --overprovisioned, --node-id=0, --check=false, --default-log-level=warn,
      --kafka-addr=internal://0.0.0.0:9092, --advertise-kafka-addr=internal://{P}10:9092, --rpc-addr=0.0.0.0:33145, --advertise-rpc-addr={P}10:33145]
    volumes: [./data/redpanda:/var/lib/redpanda/data]
{net(P + "10")}
  minio:
    image: pgsty/silo:RELEASE.2026-09-03T13-18-01Z
    container_name: minio
    restart: unless-stopped
    entrypoint: ["/bin/sh", "-c", "mkdir -p /export/mimir-blocks && exec /usr/bin/docker-entrypoint.sh minio server /export --address :9000"]
    environment: {{MINIO_ROOT_USER: mimir, MINIO_ROOT_PASSWORD: mimirsupersecret}}
    volumes: [./data/minio:/export]
{net(P + "11")}
"""
    for impl, m in MC.items():
        for kind, ip in m.items():
            out += f"""  mc-{kind}-{impl}:
    image: memcached:1.6.47
    container_name: mc-{kind}-{impl}
    restart: unless-stopped
    command: [memcached, -m, "1024", -I, 8m, -c, "4096", -t, "2"]
{net(ip)}
"""
    for p in PROCS:
        out += f"""  {p["n"]}:
    image: {rust_image if p["impl"] == "rust" else go_image}
    container_name: {p["n"]}
    hostname: {p.get("id", p["n"])}
    restart: unless-stopped
    stop_grace_period: 90s
    ulimits: {{nofile: {{soft: 65536, hard: 65536}}}}
    labels: {{soak.impl: {p["impl"]}, soak.component: {p["target"]}}}
    command: ["-config.file=/etc/mimir/{p["n"]}.yaml"]
    volumes: [./configs:/etc/mimir:ro, ./data/{p["n"]}:/data]
{net(p["ip"])}
"""
    out += f"""  query-tee:
    image: {tee_image}
    container_name: query-tee
    restart: unless-stopped
    command: [-server.http-listen-port=8090, -server.grpc-listen-port=9096, "-backend.endpoints=http://qf-go:8080/prometheus,http://qf-rust:8080/prometheus",
      -backend.preferred=qf-go, -proxy.compare-responses=true, -server.metrics-port=9900, -log.level=info]
{net(P + "100")}
  prometheus:
    image: prom/prometheus:v3.2.1
    container_name: prometheus
    restart: unless-stopped
    command: [--config.file=/etc/prometheus/prometheus.yml, --storage.tsdb.path=/prometheus, --storage.tsdb.retention.time=7d]
    volumes: [./configs/prometheus.yml:/etc/prometheus/prometheus.yml:ro, ./data/prometheus:/prometheus]
{net(P + "110")}
  node-exporter:
    image: prom/node-exporter:v1.9.1
    container_name: node-exporter
    restart: unless-stopped
    pid: host
    command: [--path.procfs=/host/proc, --path.sysfs=/host/sys, --path.rootfs=/rootfs]
    volumes: [/proc:/host/proc:ro, /sys:/host/sys:ro, /:/rootfs:ro]
{net(P + "111")}
"""
    return out


def prometheus():
    out = "global:\n  scrape_interval: 15s\n  evaluation_interval: 15s\nscrape_configs:\n"
    for p in PROCS:
        out += f"""  - job_name: {p["n"]}
    static_configs:
      - targets: ['{p["ip"]}:8080']
        labels: {{impl: {p["impl"]}, component: {p["target"]}}}
"""
    out += f"""  - job_name: query-tee
    static_configs: [{{targets: ['{P}100:9900']}}]
  - job_name: soak-write
    static_configs: [{{targets: ['172.31.0.1:9106']}}]
  - job_name: soak-query
    static_configs: [{{targets: ['172.31.0.1:9107']}}]
  - job_name: cgexporter
    static_configs: [{{targets: ['172.31.0.1:9105']}}]
  - job_name: node
    static_configs: [{{targets: ['{P}111:9100']}}]
  - job_name: redpanda
    metrics_path: /public_metrics
    static_configs: [{{targets: ['{P}10:9644']}}]
"""
    return out


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--out", required=True)
    ap.add_argument("--rust-image", required=True)
    ap.add_argument("--go-image", required=True)
    ap.add_argument("--tee-image", required=True)
    a = ap.parse_args()
    os.makedirs(os.path.join(a.out, "configs"), exist_ok=True)
    for p in PROCS:
        with open(os.path.join(a.out, "configs", p["n"] + ".yaml"), "w") as f:
            f.write(mimir_config(p))
    with open(os.path.join(a.out, "docker-compose.yml"), "w") as f:
        f.write(compose(a.rust_image, a.go_image, a.tee_image))
    with open(os.path.join(a.out, "configs", "prometheus.yml"), "w") as f:
        f.write(prometheus())
    with open(os.path.join(a.out, "procs.txt"), "w") as f:
        f.write("".join(f'{p["n"]} {p["ip"]} {p["impl"]} {p["target"]}\n' for p in PROCS))


if __name__ == "__main__":
    main()
