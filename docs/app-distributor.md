# Distributor (`-target=distributor`)

- **Status:** CRATE PORTED, INTEGRATION PENDING (branch `w1-dist` @ `4cabddb`; `mimir-cmd` still rejects `-target=distributor`, Tier 2/3 twin-process and mixed-cluster conformance not done)
- **Wave:** Wave 1 (Core Write Path)
- **Rust Crate(s):** `crates/mimir-distributor`
- **Upstream Reference:** `grafana/mimir` `v3.2.5` @ `06de3ebd` (`.ref/mimir`)
- **Upstream Scope:** 35 Go source files (12851 LOC), 28 Go test files (**245 `Test*` functions**), 55 scraped metric definitions
- **Priority Order:** **CONFORMANCE > PERFORMANCE > THE REST**

## Dependencies

- **Requires:** T0-A (`distributorpb`, `ha_tracker.proto`); T0-C (`rw2util`, `httpgrpcutil`); Existing `mimir-ring`, `mimir-storage` (Kafka producer), `mimir-proto`, `mimir-config`
- **Unblocks:** `querier` (`distributor-service` for `DistributorQueryable`); `ruler` (local & remote writes); `all`

## Module Graph Coverage (`pkg/mimir/modules.go`)

- `distributor`
- `distributor-service`
- `cost-attribution-service`
- `active-groups-cleanup-service`

## Compatibility Contract (P1: Conformance)

### HTTP Endpoints
- `POST /api/v1/push (Prometheus Remote Write v1 & v2, Snappy/Zstd, X-Prometheus-Remote-Write-Version, X-Mimir-SkipLabelNameValidation, X-Mimir-SkipLabelCountValidation)`
- `POST /otlp/v1/metrics (OTLP protobuf/HTTP metrics push -> Mimir series/histograms/exemplars/metadata, resource attribute promotion, translation strategies)`
- `POST /api/v1/push/influx/write (Influx line protocol when enabled)`
- `GET/POST /distributor/ring`
- `GET /distributor/all_user_stats`
- `GET /distributor/ha_tracker`
- `GET /api/v1/user_stats (via RegisterQueryable)`
- `GET <cost-attribution-custom-path> (custom Prometheus registry)`

### gRPC Services & Clients
- distributor.Distributor: Push (classic & ingest-storage push)
- Client pools: cortex.Ingester (all 14 RPCs) + UsageTracker client

### Storage, Ring, Wire & Cache Formats
- Distributor ring KV (`collectors/ring`) for global rate limit sharing
- HA tracker KV (`ha-tracker/<user>/<cluster>`) using `ha_tracker.proto` (`ReplicaDesc`, already has codec in `mimir-ring`)
- Kafka `ingest_storage` producer (v0/v1/v2 RW2 records with `V2CommonSymbols`, partition sharding by `PartitionTokenTable` + write compartments)

### CLI, Config & Docker Image Parity
- `mimir -target=distributor` with every `-distributor.*` flag and `distributor:` YAML block strongly typed in `mimir-config`
- Exact `Retry-After` header math (`min_backoff * 2^(RetryAttempt-1)` +/- 50% jitter), 400/429/5xx error codes and bodies, partial-write & RW2 response headers (`X-Prometheus-Remote-Write-Written-*`)

### 3-Tier Differential Conformance Plan
- Tier 1 (`tests/go-oracle`): OTLP-to-Prometheus translation (`otlptranslator` strategies, native histograms, exemplars, scope/resource attrs), Influx parser, HA deduplication, shard-by-all-labels & partition routing, metric relabeling, rate strategy calculations
- Tier 2 (Twin-process): `go-mimir -target=distributor` vs `mimir-rs -target=distributor` backed by identical ingesters (and Kafka Redpanda), pushing RW1, RW2, OTLP, Influx, HA replicas, rate-limit bursts, invalid labels/NaNs/OOO -> diff HTTP status, headers, bodies, written series, and `/metrics`
- Tier 3 (Mixed cluster): Rust Distributor -> Go Ingesters (classic gRPC + Kafka) AND Go Distributor -> Rust Ingesters; mixed Go+Rust distributor ring sharing global rate limits & HA tracker state over memberlist/etcd/consul

## Performance Plan (P2: Performance)

- Zero-copy HTTP body decompression into pooled `RequestBuffers` (`mimir-proto` zero-copy RW1/RW2 & OTLP decoders)
- Single-pass sharding & validation without cloning label strings; pre-sized per-ingester/per-partition batch buffers
- Head-to-head Go vs Rust distributor benchmark (samples/sec, CPU us/sample, p99 latency, RSS under high-cardinality multi-tenant RW2 + OTLP load)

## Work Tracks & Coordination

| Track | Scope | Status | Subagent / VM | Branch / Commit |
|-------|-------|--------|---------------|-----------------|
| D-1 | Typed `DistributorConfig` + `CostAttributionConfig` in `mimir-config` + `distributorpb` in `mimir-proto` | TODO | - | - |
| D-2 | Port `pkg/distributor/**` (221) + `pkg/costattribution/**` (24) = 245 tests into `crates/mimir-distributor` | DONE | `w1-dist` (retired) | `w1-dist` @ `4cabddb` |
| D-3 | HA tracker (`ha_tracker.go`, `ha_dedupe*.go`, HTTP status) + Distributor Ring + Ingester client pool + Kafka ingest-storage push path | TODO | - | - |
| D-4 | HTTP handlers: Prometheus RW1/RW2 (`/api/v1/push`), OTLP (`/otlp/v1/metrics` + `otlpappender`), Influx (`/api/v1/push/influx/write`), admin routes, gRPC `Distributor.Push` | TODO | - | - |
| D-5 | Query fanout methods (`pkg/distributor/query.go`, `distributor_search.go`) used by `Querier` + wire into `mimir-cmd` | TODO | - | - |
| D-6 | 100% upstream test parity (245/245 tests) + Tier 1/2/3 differential conformance + Go-vs-Rust perf bench | TODO | - | - |

## Upstream Test Parity Checklist (Target: 245 / 245, 0 `#[ignore]`)

Every ported test MUST carry `// Upstream: <rel_path>::<TestName>` and be enforced by `./scripts/verify-test-parity.sh`.

| Upstream Test File | Total `Test*` | Ported | Status |
|--------------------|----------------|--------|--------|
| `pkg/costattribution/active_tracker_test.go` | 4 | 4 | DONE |
| `pkg/costattribution/costattributionmodel/labels_test.go` | 4 | 4 | DONE |
| `pkg/costattribution/manager_test.go` | 8 | 8 | DONE |
| `pkg/costattribution/metrics_test.go` | 1 | 1 | DONE |
| `pkg/costattribution/sample_tracker_test.go` | 7 | 7 | DONE |
| `pkg/distributor/compartments_test.go` | 3 | 3 | DONE |
| `pkg/distributor/distributor_compartments_test.go` | 4 | 4 | DONE |
| `pkg/distributor/distributor_ingest_storage_test.go` | 10 | 10 | DONE |
| `pkg/distributor/distributor_max_series_limit_test.go` | 4 | 4 | DONE |
| `pkg/distributor/distributor_merge_middleware_test.go` | 7 | 7 | DONE |
| `pkg/distributor/distributor_search_test.go` | 17 | 17 | DONE |
| `pkg/distributor/distributor_test.go` | 61 | 61 | DONE |
| `pkg/distributor/distributor_validation_middleware_test.go` | 1 | 1 | DONE |
| `pkg/distributor/errors_test.go` | 15 | 15 | DONE |
| `pkg/distributor/ha_tracker_test.go` | 22 | 22 | DONE |
| `pkg/distributor/influx_test.go` | 1 | 1 | DONE |
| `pkg/distributor/influxpush/parser_test.go` | 3 | 3 | DONE |
| `pkg/distributor/instance_count_test.go` | 1 | 1 | DONE |
| `pkg/distributor/instance_limits_test.go` | 1 | 1 | DONE |
| `pkg/distributor/otel_test.go` | 16 | 16 | DONE |
| `pkg/distributor/otlpappender/mimir_appender_test.go` | 1 | 1 | DONE |
| `pkg/distributor/push_test.go` | 20 | 20 | DONE |
| `pkg/distributor/query_compartments_test.go` | 6 | 6 | DONE |
| `pkg/distributor/query_ingest_storage_test.go` | 2 | 2 | DONE |
| `pkg/distributor/query_test.go` | 7 | 7 | DONE |
| `pkg/distributor/rate_strategy_test.go` | 1 | 1 | DONE |
| `pkg/distributor/request_test.go` | 3 | 3 | DONE |
| `pkg/distributor/validate_test.go` | 15 | 15 | DONE |

## Running Log & Decisions

- **Init:** Created per-app tracking doc from exact `.ref/mimir` audit (`06de3ebd`).
- **Wave 1 (`4cabddb`):** Ported `crates/mimir-distributor` (55 files, 245/245 exact upstream marker parity, 251 tests passing, 0 `#[ignore]`, 0 fallible prod `.unwrap()`, 0 clippy warnings). Retired `w1-dist` & `vm-w1-dist`.
