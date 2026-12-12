# Query Frontend (`-target=query-frontend`)

- **Status:** NOT STARTED
- **Wave:** Wave 2 (Query Path Front Door)
- **Rust Crate(s):** `crates/mimir-frontend`
- **Upstream Reference:** `grafana/mimir` `v3.2.5` @ `06de3ebd` (`.ref/mimir`)
- **Upstream Scope:** 67 Go source files (26541 LOC), 50 Go test files (**372 `Test*` functions**), 46 scraped metric definitions
- **Priority Order:** **CONFORMANCE > PERFORMANCE > THE REST**

## Dependencies

- **Requires:** T0-A (`frontendv2pb`, `querymiddleware/model.proto`); T0-B (`mimir-cache`); QS-2 (`schedulerpb`); PromQL AST parser (from `mimir-promql` / Wave 2)
- **Unblocks:** `ruler` (when querying via query-frontend); `all`

## Module Graph Coverage (`pkg/mimir/modules.go`)

- `query-frontend`
- `query-frontend-tripperware`
- `query-frontend-codec`
- `query-frontend-cache-client`
- `query-frontend-topic-offsets-reader`
- `cache-key-generator`

## Compatibility Contract (P1: Conformance)

### HTTP Endpoints
- `POST /prometheus/api/v1/read`
- `GET/POST /prometheus/api/v1/query`
- `GET/POST /prometheus/api/v1/query_range`
- `GET/POST /prometheus/api/v1/query_exemplars`
- `GET/POST /prometheus/api/v1/labels`
- `GET /prometheus/api/v1/label/{name}/values`
- `GET/POST/DELETE /prometheus/api/v1/series`
- `GET /prometheus/api/v1/metadata`
- `GET/POST /prometheus/api/v1/cardinality/{label_names,label_values,active_series,active_native_histogram_metrics}`
- `GET/POST /prometheus/api/v1/format_query`
- `GET/POST /prometheus/api/v1/search/{metric_names,label_names,label_values}`
- `GET /prometheus/api/v1/status/buildinfo`
- `POST /api/v1/analyze`

### gRPC Services & Clients
- frontendv2pb.FrontendForQuerier: QueryResult
- Client: schedulerpb.SchedulerForFrontend (FrontendLoop) & direct downstream round-tripper

### Storage, Ring, Wire & Cache Formats
- Query results cache, metadata/labels/cardinality/error cache (exact protobuf `querymiddleware/model.proto` + cache key hashes matching Go `cache-key-generator` for mixed Go/Rust cache sharing)
- Kafka topic offsets reader (via `mimir-storage::ingest` + `IngesterPartitionRing`) for strong read consistency headers

### CLI, Config & Docker Image Parity
- `mimir -target=query-frontend` with all `-frontend.*`, `-query-range.*`, and `-querier.*` shared flags strongly typed in `mimir-config`

### 3-Tier Differential Conformance Plan
- Tier 1 (`tests/go-oracle`): PromQL AST query sharding rewrites (`astmapper`, `querysharding`, `subqueryspinoff`), cache key generation, interval splitting & response merging (float + native histogram + exemplars + stats + warnings), query/request blocker, retry & error caching
- Tier 2 (Twin-process): `go-mimir -target=query-frontend` vs `mimir-rs -target=query-frontend` over identical scheduler + querier + cache -> diff JSON/protobuf responses, HTTP headers, split sub-queries, cache hits/misses, slow query logs, and `/metrics`
- Tier 3 (Mixed cluster): Rust Query-Frontend -> Go Query-Scheduler -> Go Queriers (and reverse) with shared Memcached results cache

## Performance Plan (P2: Performance)

- Zero-copy streaming JSON/protobuf response merge (`codec_json.go`, `codec_protobuf.go`) without intermediate boxed AST trees
- Parallel sub-query fanout over single Tokio I/O runtime with pooled decompression/response buffers

## Work Tracks & Coordination

| Track | Scope | Status | Subagent / VM | Branch / Commit |
|-------|-------|--------|---------------|-----------------|
| QF-1 | Typed `FrontendConfig` + `QueryRangeConfig` in `mimir-config` + `frontendv2pb`/`model.proto` in `mimir-proto` | TODO | - | - |
| QF-2 | Transport handler (`pkg/frontend/transport`), slow-query logging, stats, inflight tracking, `frontend/v2` (`FrontendForQuerier` gRPC + scheduler client) | TODO | - | - |
| QF-3 | Tripperware core: `codec` (JSON + protobuf), `split_by_interval`, `results_cache`, `generic_query_cache`, `labels_query_cache`, `cardinality*_cache`, `error_caching`, `retry`, `query_blocker`, `request_blocker`, `request_validation`, `query_limiter`, `read_consistency`, `labelaccess` | TODO | - | - |
| QF-4 | Query sharding & AST rewrites (`querysharding`, `astmapper`, `subqueryspinoff`, `shard_active_series`, `shard_active_native_histogram_metrics`, `labels_query_optimizer`) | TODO | - | - |
| QF-5 | Wire all 6 query-frontend modules into `mimir-cmd` + 100% upstream test parity (372/372 tests) + Tier 1/2/3 conformance | TODO | - | - |

## Upstream Test Parity Checklist (Target: 372 / 372, 0 `#[ignore]`)

Every ported test MUST carry `// Upstream: <rel_path>::<TestName>` and be enforced by `./scripts/verify-test-parity.sh`.

| Upstream Test File | Total `Test*` | Ported | Status |
|--------------------|----------------|--------|--------|
| `pkg/frontend/config_test.go` | 2 | 0 | TODO |
| `pkg/frontend/inflight/inflight_test.go` | 11 | 0 | TODO |
| `pkg/frontend/querymiddleware/astmapper/astmapper_test.go` | 5 | 0 | TODO |
| `pkg/frontend/querymiddleware/astmapper/parallel_test.go` | 5 | 0 | TODO |
| `pkg/frontend/querymiddleware/astmapper/prom2_range_compat_test.go` | 2 | 0 | TODO |
| `pkg/frontend/querymiddleware/astmapper/sharding_test.go` | 3 | 0 | TODO |
| `pkg/frontend/querymiddleware/astmapper/subquery_spin_off_test.go` | 1 | 0 | TODO |
| `pkg/frontend/querymiddleware/block_internal_functions_test.go` | 2 | 0 | TODO |
| `pkg/frontend/querymiddleware/cardinality_estimation_cache_test.go` | 3 | 0 | TODO |
| `pkg/frontend/querymiddleware/cardinality_query_cache_test.go` | 2 | 0 | TODO |
| `pkg/frontend/querymiddleware/cardinality_test.go` | 5 | 0 | TODO |
| `pkg/frontend/querymiddleware/codec_json_test.go` | 4 | 0 | TODO |
| `pkg/frontend/querymiddleware/codec_protobuf_test.go` | 2 | 0 | TODO |
| `pkg/frontend/querymiddleware/codec_test.go` | 24 | 0 | TODO |
| `pkg/frontend/querymiddleware/durations_test.go` | 3 | 0 | TODO |
| `pkg/frontend/querymiddleware/error_caching_test.go` | 2 | 0 | TODO |
| `pkg/frontend/querymiddleware/errors_test.go` | 1 | 0 | TODO |
| `pkg/frontend/querymiddleware/experimental_features_test.go` | 3 | 0 | TODO |
| `pkg/frontend/querymiddleware/labels_query_cache_test.go` | 4 | 0 | TODO |
| `pkg/frontend/querymiddleware/labels_query_optimizer_test.go` | 2 | 0 | TODO |
| `pkg/frontend/querymiddleware/limits_test.go` | 15 | 0 | TODO |
| `pkg/frontend/querymiddleware/model_extra_test.go` | 4 | 0 | TODO |
| `pkg/frontend/querymiddleware/prom2_range_compat_test.go` | 1 | 0 | TODO |
| `pkg/frontend/querymiddleware/query_blocker_test.go` | 7 | 0 | TODO |
| `pkg/frontend/querymiddleware/query_limiter_test.go` | 6 | 0 | TODO |
| `pkg/frontend/querymiddleware/querysharding_test.go` | 22 | 0 | TODO |
| `pkg/frontend/querymiddleware/querysharding_test_utils_test.go` | 3 | 0 | TODO |
| `pkg/frontend/querymiddleware/read_consistency_test.go` | 3 | 0 | TODO |
| `pkg/frontend/querymiddleware/remote_execution_reservation_scope_test.go` | 2 | 0 | TODO |
| `pkg/frontend/querymiddleware/remote_read_test.go` | 6 | 0 | TODO |
| `pkg/frontend/querymiddleware/request_blocker_test.go` | 1 | 0 | TODO |
| `pkg/frontend/querymiddleware/request_validation_test.go` | 3 | 0 | TODO |
| `pkg/frontend/querymiddleware/response_parsing_edge_cases_test.go` | 1 | 0 | TODO |
| `pkg/frontend/querymiddleware/results_cache_test.go` | 7 | 0 | TODO |
| `pkg/frontend/querymiddleware/retry_test.go` | 3 | 0 | TODO |
| `pkg/frontend/querymiddleware/roundtrip_test.go` | 11 | 0 | TODO |
| `pkg/frontend/querymiddleware/running_test.go` | 4 | 0 | TODO |
| `pkg/frontend/querymiddleware/shard_active_native_histogram_metrics_test.go` | 3 | 0 | TODO |
| `pkg/frontend/querymiddleware/shard_active_series_response_decoder_test.go` | 1 | 0 | TODO |
| `pkg/frontend/querymiddleware/shard_active_series_test.go` | 7 | 0 | TODO |
| `pkg/frontend/querymiddleware/sharded_queryable_test.go` | 5 | 0 | TODO |
| `pkg/frontend/querymiddleware/spin_off_subqueries_test.go` | 6 | 0 | TODO |
| `pkg/frontend/querymiddleware/split_and_cache_test.go` | 21 | 0 | TODO |
| `pkg/frontend/querymiddleware/stats_test.go` | 2 | 0 | TODO |
| `pkg/frontend/querymiddleware/step_align_test.go` | 3 | 0 | TODO |
| `pkg/frontend/querymiddleware/subqueryspinoff/spinoff_test.go` | 1 | 0 | TODO |
| `pkg/frontend/transport/handler_test.go` | 26 | 0 | TODO |
| `pkg/frontend/v2/frontend_test.go` | 47 | 0 | TODO |
| `pkg/frontend/v2/queue_reservation_test.go` | 26 | 0 | TODO |
| `pkg/frontend/v2/remoteexec_test.go` | 39 | 0 | TODO |

## Running Log & Decisions

- **Init:** Created per-app tracking doc from exact `.ref/mimir` audit (`06de3ebd`).
