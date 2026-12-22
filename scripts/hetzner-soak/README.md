# Hetzner mixed Go + Rust soak

Runs a mixed Go and Rust Mimir cluster on one Hetzner Cloud server (default `ccx43`: 16 dedicated vCPU, 64 GiB) for a fixed time, then flushes the ingesters and checks every written sample.

```sh
scripts/hetzner-soak/soak.sh up --duration-s 43200      # 12h; defaults to the image of the current commit (published for main only)
scripts/hetzner-soak/soak.sh status
scripts/hetzner-soak/soak.sh fetch                      # target/hetzner-soak-mimir-soak/report.md
scripts/hetzner-soak/soak.sh down
```

Needs `hcloud` (token in `HCLOUD_TOKEN` or `~/hetzner_api_key`), `python3` and an SSH key registered in the Hetzner project. Servers and firewalls carry the label `cluster=mimir-stress`, so `scripts/hetzner-teardown.sh` removes them as well.

## Topology

- **Write path:** Kafka ingest storage with 2 partitions. Each partition is owned by one Rust and one Go ingester (`zone-a` Rust, `zone-b` Go). One Rust and one Go distributor take writes round-robin.
- **Read paths, cross-wired:** `qf-rust → sched-go → querier-rust` and `qf-go → sched-rust → querier-go`. Each frontend has its own results cache; each querier and store-gateway uses the index, chunks and metadata caches of its own implementation. One Rust and one Go store-gateway (RF 2, zone-aware, shared by both read paths) and compactor.
- **Comparison:** Go `query-tee` in front of both frontends, plus `soakctl query`, which sends each query to both frontends and compares the responses (PromQL values exactly, labels, label values and cardinality in order, series and metadata as sets).
- **Store-gateway coverage:** queriers ask ingesters only for the last 3h (`query_ingesters_within`) and blocks for anything older than 2h (`query_store_after`). Readback of data older than 3h is served by the store-gateways alone, so only runs longer than about 4h (3h plus one 1h readback window) check blocks end to end; the report says when a run was too short.

## Workload and checks (`tests/soak-ctl`)

- `soakctl write`: 5 tenants, 7,800 series each (float counters and gauges, integer native histograms, metadata), one sample per series every 15s, with deterministic values.
- `soakctl query`: instant and range PromQL, labels, label values, series, metadata and cardinality at `QPS`; half the PromQL goes through `query-tee`.
- `soakctl verify`: after the write window, `run.sh` flushes the ingesters, waits for shipping, and reads back every sample through both frontends and both queriers, comparing exact values.
- `collect.sh`: per-process CPU, RSS and FDs from Prometheus, per-container cgroup usage (`cgexporter.py`), container restarts, log counts and drain times. `report.py` renders them, headed by a PASS/FAIL verdict: it fails on any wrong, missing or unexpected sample, any Go/Rust or `query-tee` difference, any failed query or write, any container restart or OOM kill, and when the comparisons did not run.
