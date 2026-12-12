# `mimir-rs` Full-Suite Port Master Plan

- **Mission:** Mechanical 1:1 drop-in Rust port of **all** Grafana Mimir components, modules, storage formats, CLI flags, Docker images, and binaries pinned in `UPSTREAM_MIMIR` (`v3.2.5` @ `06de3ebd`), matching the quality bar established by the `ingester` port.
- **Priorities:** **CONFORMANCE > PERFORMANCE > THE REST**
- **Test Bar:** 100% upstream Go test parity (`// Upstream: ...` markers, 0 missing, 0 `#[ignore]`) + 3-tier differential conformance against real Go Mimir (`go-oracle`, twin-process `go-mimir`, mixed Go+Rust clusters & full-stack `k3d` Helm e2e).
- **Execution Model:**
  - Local machine runs ONLY `git`, `gh`, and file reads/edits of coordination docs.
  - Every build, clippy, test, miri, go-oracle, conformance run, and Docker build executes on dedicated **`gce-big`** VMs (cloned from warm snapshot `mimir-rs-base-v1`).
  - Parallel **Amazon Ergo** (`openai-compat/ergo`, `us.amazon.ergo-1.0`) subagents execute disjoint tracks with strict zero-overlap file ownership; root tech lead owns design, integration, review, adversarial verification, and master status.

## Already Completed Baseline

| Component | Crate(s) | Upstream Tests | Conformance | Notes |
|-----------|----------|----------------|-------------|-------|
| `ingester` | `mimir-ingester`, `mimir-tsdb`, `mimir-storage`, `mimir-proto`, `mimir-common`, `mimir-config`, `mimir-cmd` | 800 / 800 Mimir + 2,020 / 2,020 deps | 100% (Tier 1/2/3 + k3d Helm e2e) | 2.45x less steady CPU, 2.15x less RSS vs Go |
| `memberlist-kv` | `mimir-ring`, `mimir-cmd` | Included above | 100% live Go+Rust gossip | SWIM + TLS + DNS |

## Remaining Components Dashboard (716 Go files, 257492 LOC, 2759 `Test*` functions)

| App Doc | Wave | Rust Crate(s) | Go LOC | Test Parity | Status |
|---------|------|---------------|--------|-------------|--------|
| [shared-and-all](app-shared-and-all.md) | Wave 0 (Foundation) -> Wave 5 (Final Assembly) | `crates/mimir-cache (new), crates/mimir-proto, crates/mimir-common, crates/mimir-config, crates/mimir-cmd` | 10439 | 0 / 144 | IN PROGRESS (Wave 0 kickoff) |
| [distributor](app-distributor.md) | Wave 1 (Core Write Path) | `crates/mimir-distributor` | 12,851 | **245 / 245** | PORTED (`w1-dist` @ `4cabddb`) |
| [store-gateway](app-store-gateway.md) | Wave 1 (Blocks Storage & Read Path Foundation) | `crates/mimir-storegateway + crates/mimir-storage (indexheader, bucketindex, chunk/series/sharding/lazyquery)` | 38375 | 0 / 406 | NOT STARTED |
| [compactor](app-compactor.md) | Wave 2 (Storage Lifecycle & Maintenance) | `crates/mimir-compactor` | 15514 | 0 / 142 | NOT STARTED |
| [query-scheduler](app-query-scheduler.md) | Wave 1 (Query Path Infrastructure) | `crates/mimir-scheduler (+ shared queue module in crates/mimir-common or crates/mimir-scheduler)` | 8683 | 0 / 126 | NOT STARTED |
| [query-frontend](app-query-frontend.md) | Wave 2 (Query Path Front Door) | `crates/mimir-frontend` | 26541 | 0 / 372 | NOT STARTED |
| [querier](app-querier.md) | Wave 2 (Engine) -> Wave 3 (Querier Assembly) | `crates/mimir-promql (new: PromQL parser + classic engine + streamingpromql) & crates/mimir-querier` | 91009 | 0 / 792 | NOT STARTED |
| [ruler](app-ruler.md) | Wave 3 (Rules & Alert Generation) | `crates/mimir-ruler` | 12653 | 0 / 128 | NOT STARTED |
| [alertmanager](app-alertmanager.md) | Wave 3 (Alerting & Notification Delivery) | `crates/mimir-alertmanager` | 6,232 | **73 / 73** | PORTED (`w1-am` @ `1f9a140`) |
| [usage-tracker](app-usage-tracker.md) | Wave 2 (Auxiliary Stateful Target) | `crates/mimir-usagetracker` | 9,363 | **63 / 63** | PORTED (`w1-ut` @ `10f8691`) |
| [block-builder](app-block-builder.md) | Wave 2 (Kafka-to-Block Pipeline) | `crates/mimir-blockbuilder` | 6,953 | **111 / 111** | PORTED (`w1-bb` @ `76586e8`) |
| [overrides-exporter](app-overrides-exporter.md) | Wave 0/1 (Quick Win / Independent Target) | `crates/mimir-overrides-exporter` | 774 | **17 / 17** | PORTED (`w0-overrides` @ `1275064`) |
| [continuous-test](app-continuous-test.md) | Wave 0/1 (Quick Win / Independent Target) | `crates/mimir-continuoustest` | 3,133 | **30 / 30** | PORTED (`w0-ctest` @ `70231f7`) |
| [mimirtool](app-mimirtool.md) | Wave 4 (Auxiliary Binaries) | `crates/mimirtool` | 14679 | 0 / 106 | NOT STARTED |
| [query-tee](app-query-tee.md) | Wave 0/1 (Auxiliary Binaries - Quick Win) | `crates/mimir-query-tee` | 2,166 | **33 / 33** | PORTED (`w0-qtee` @ `da91f60`) |
| [metaconvert](app-metaconvert.md) | Wave 0/1 (Auxiliary Binaries - Quick Win) | `crates/mimir-metaconvert` | 160 | **2 / 2** | PORTED (`w0-meta` @ `ad0beae`) |

## Wave Dependency DAG & Parallel Execution Plan

### Wave 0 -- Shared Foundation Unlock & Independent Quick Wins (Parallel)
1. **`T0-A` (`mimir-proto` full expansion):** All remaining 34 upstream `.proto` files + Go oracle wire round-trip parity.
2. **`T0-B` (`crates/mimir-cache`):** `dskit/cache` port (Memcached ketama/jump-hash + DNS discovery, LRU, Snappy/Zstd compression, versioned, async_queue, metrics).
3. **`T0-C` (`mimir-common` / `mimir-storage` shared utils & `pkg/vault` + `pkg/queue`):** `pkg/vault`, `pkg/queue` (65 tests), remaining `pkg/util/*`.
4. **`OE-1` (`overrides-exporter`) & `CT-1` (`continuous-test`):** Independent targets in parallel with Wave 0.
5. **`QT-1` (`query-tee`) & `MC-1` (`metaconvert`):** Independent standalone binaries + Dockerfiles in parallel with Wave 0.

### Wave 1 -- Core Write Path, Blocks Storage, Query Scheduler, Usage Tracker & PromQL Core (Parallel)
1. **`distributor`** (`crates/mimir-distributor`): RW1/RW2, OTLP, Influx, HA tracker, global/local rate limits, distributor ring, Kafka producer, `costattribution`.
2. **`store-gateway`** (`crates/mimir-storegateway` + `mimir-storage` `indexheader`/`bucketindex`): binary & sparse index-header, bucket index, Thanos StoreAPI, caching, blocks ring.
3. **`query-scheduler`** (`crates/mimir-scheduler`): fair queue broker, `FrontendLoop`/`QuerierLoop` gRPC streams, scheduler ring/DNS.
4. **`usage-tracker`** (`crates/mimir-usagetracker`): instance/partition rings, `tenantshard` v2 map, gRPC service.
5. **`mimir-promql` Part 1 (Parser + Classic Engine):** PromQL lexer/parser/AST/formatter + classic evaluator (unlocks both `query-frontend` and `querier`).

### Wave 2 -- Compaction, Block Building, Query Frontend & StreamingPromQL (Parallel)
1. **`compactor` + `compactor-scheduler`** (`crates/mimir-compactor`): split-and-merge compaction, bucket index writer, cleaner/retention, block upload HTTP API, compactor-scheduler gRPC.
2. **`block-builder` + `block-builder-scheduler`** (`crates/mimir-blockbuilder`): multi-cluster Kafka merge -> ULID block build + scheduler gRPC.
3. **`query-frontend`** (`crates/mimir-frontend`): tripperware, interval splitting, query sharding, caching, retries, `FrontendForQuerier`.
4. **`mimir-promql` Part 2 (`streamingpromql`):** streaming operators, planner, AST/plan optimizers, intermediate cache.

### Wave 3 -- Querier, Ruler & Alertmanager (Parallel)
1. **`querier`** (`crates/mimir-querier`): `DistributorQueryable`, `BlocksStoreQueryable`, `TenantFederation`, `LabelAccess`, `Cardinality`, `StreamingLabelValues`, worker loops, full Prometheus HTTP API.
2. **`ruler`** (`crates/mimir-ruler`): rule storage (bucket/local), Prometheus rule evaluation engine, remote/local write, Alertmanager notifier, ruler ring + HTTP/gRPC APIs.
3. **`alertmanager`** (`crates/mimir-alertmanager`): multi-tenant Alertmanager, Prometheus Alertmanager core (silences, nflog, routes, inhibition, templates, receivers, API v2 + UI), state persistence & gossip replication.

### Wave 4 -- Mimirtool & Full ModuleManager Assembly (`-target=all`)
1. **`mimirtool`** (`crates/mimirtool` + `Dockerfile.mimirtool`): full CLI subcommand suite + Go twin-CLI parity.
2. **`mimir-cmd` full `ModuleManager` + `-target=all`:** wire all 17 user-visible modules, validate `-modules`/`-help`/`-config` parity, remove unsupported-target guard.

### Wave 5 -- Full-Stack 3-Tier Conformance, Docker Images & Performance Hardening
1. Expand `scripts/verify-test-parity.sh` to gate **100%** of all Mimir packages and upstream deps (0 missing, 0 `#[ignore]`).
2. Twin-process `go-mimir -target=all` vs `mimir-rs -target=all` differential suite + mixed Go/Rust clusters for every component.
3. Full-stack `k3d` Helm e2e (`MODE=go`, `MODE=mixed`, `MODE=rust` across every pod in `mimir-distributed`).
4. Multi-arch Dockerfiles & GHCR publish workflow for `mimir`, `mimirtool`, `query-tee`, `metaconvert`.
5. Head-to-head Go vs Rust performance benchmarks (CPU, RSS, p99) for Distributor, Store-Gateway, Compactor, Query-Frontend, Querier, Ruler, Alertmanager.

## VM & Snapshot Inventory

| VM / Snapshot | Provider | Purpose | Status |
|---------------|----------|---------|--------|
| `mimir-base` | `gce-big` (n4-standard-8, non-spot) | Base snapshot `mimir-rs-base-v1` captured | Paused |
| `vm-w0-proto` | `gce-big` (spot, from `mimir-rs-base-v1`) | `w0-proto`: all 24 remaining `.proto` + Go oracle | Retired (`aaef373` pulled) |
| `vm-w0-cache` | `gce-big` (spot, from `mimir-rs-base-v1`) | `w0-cache`: `crates/mimir-cache` (`dskit/cache`) | Retired (`c891d1a` pulled) |
| `vm-w0-common` | `gce-big` (spot, from `mimir-rs-base-v1`) | `w0-common`: `pkg/queue`, `pkg/vault`, `pkg/util/*`, `extra_section` | Retired (`fbf7070` pulled) |
| `vm-w0-overrides` | `gce-big` (spot, from `mimir-rs-base-v1`) | `w0-overrides`: `crates/mimir-overrides-exporter` | Retired (`1275064` pulled) |
| `vm-w0-ctest` | `gce-big` (spot, from `mimir-rs-base-v1`) | `w0-ctest`: `crates/mimir-continuoustest` | Retired (`70231f7` pulled) |
| `vm-w0-qtee` | `gce-big` (spot, from `mimir-rs-base-v1`) | `w0-qtee`: `crates/mimir-query-tee` + `Dockerfile.query-tee` | Retired (`da91f60` pulled) |
| `vm-w0-idxhdr` | `gce-big` (spot, from `mimir-rs-base-v1`) | `w0-idxhdr`: `pkg/storage/indexheader` + `chunk/series/sharding/lazyquery` | Retired (`e870741` pulled) |
| `vm-w0-promql1` | `gce-big` (spot, from `mimir-rs-base-v1`) | `w0-promql1`: `crates/mimir-promql` Part 1 (Lexer/Parser/AST/Pretty) | Retired (`c2db97c` pulled) |
| `vm-w0-meta` | `gce-big` (spot, from `mimir-rs-base-v1`) | `w0-meta`: `crates/mimir-metaconvert` + `Dockerfile.metaconvert` | Retired (`ad0beae` pulled) |
| `vm-w1-dist` | `gce-big` (spot, from `mimir-rs-base-v1`) | `w1-dist`: `crates/mimir-distributor` (245 tests) | Retired (`4cabddb` pulled) |
| `vm-w1-bktidx` | `gce-big` (spot, from `mimir-rs-base-v1`) | `w1-bktidx`: `mimir-storage::tsdb_blocks` (`bucketindex`/`indexcache`/`bucketcache`/`blockvalidation`) | Retired (`024cebc` pulled) |
| `vm-w1-bb` | `gce-big` (spot, from `mimir-rs-base-v1`) | `w1-bb`: `crates/mimir-blockbuilder` (111 tests) | Retired (`76586e8` pulled) |
| `vm-w1-ut` | `gce-big` (spot, from `mimir-rs-base-v1`) | `w1-ut`: `crates/mimir-usagetracker` (63 tests) | Retired (`10f8691` pulled) |
| `vm-w1-am` | `gce-big` (spot, from `mimir-rs-base-v1`) | `w1-am`: `crates/mimir-alertmanager` (73 Mimir tests + Alertmanager core) | Retired (`1f9a140` pulled) |

## Global Coordination Log

- **Session Init:** Audited all 16 remaining apps/binaries in `.ref/mimir` (`06de3ebd`), created `docs/PORT_MASTER_PLAN.md` + 16 per-app PM docs, provisioned `mimir-base` GCE VM for warm base snapshot.
- **Wave 0 Launch:** Captured `mimir-rs-base-v1` snapshot (Rust 1.100.1, nightly/Miri, Go 1.27.4, go-mimir/go-oracle, warmed Cargo cache, 800/800 + 2020/2020 parity green). Launched 8 parallel Ergo subagents on 8 cloned `gce-big` VMs (`w0-proto`, `w0-cache`, `w0-common`, `w0-overrides`, `w0-ctest`, `w0-qtee`, `w0-idxhdr`, `w0-promql1`). `w0-meta` queued for first freed GCE instance slot (europe-west1 project quota = 30 instances).
