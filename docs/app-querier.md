# Querier (`-target=querier`) & PromQL / StreamingPromQL Engine (`crates/mimir-promql`)

- **Status:** IN PROGRESS (PQ-1 Lexer/Parser/AST/Pretty DONE @ `c2db97c`; ready for PQ-2 Classic Eval + PQ-3/PQ-4 StreamingPromQL in Wave 2)
- **Wave:** Wave 2 (Engine) -> Wave 3 (Querier Assembly)
- **Rust Crate(s):** `crates/mimir-promql (new: PromQL parser + classic engine + streamingpromql) & crates/mimir-querier`
- **Upstream Reference:** `grafana/mimir` `v3.2.5` @ `06de3ebd` (`.ref/mimir`)
- **Upstream Scope:** 250 Go source files (91009 LOC), 156 Go test files (**792 `Test*` functions**), 74 scraped metric definitions
- **Priority Order:** **CONFORMANCE > PERFORMANCE > THE REST**

## Dependencies

- **Requires:** T0-A (`querierpb`, `stats.proto`, `streamingpromql/*.proto`); T0-B (`mimir-cache`); D-5 (`distributor` query fanout); SG-5 (`store-gateway` client); QS-3 (`scheduler` worker)
- **Unblocks:** `query-frontend` (PromQL AST); `ruler` (rule query evaluation); `all`

## Module Graph Coverage (`pkg/mimir/modules.go`)

- `querier`
- `queryable`
- `querier-lifecycler`
- `querier-ring`
- `querier-query-planner`
- `querier-intermediate-cache-client`
- `tenant-federation`

## Compatibility Contract (P1: Conformance)

### HTTP Endpoints
- `GET/POST /querier/ring`
- `GET /api/v1/user_stats (RegisterQueryable)`
- `All Prometheus Query API routes under `/prometheus/api/v1/*` (when running standalone querier without query-frontend)`
- `POST /api/v1/analyze (QueryAnalysisAPI)`

### gRPC Services & Clients
- Clients: cortex.Ingester (all read RPCs), storegatewaypb.StoreGateway (all 5 RPCs), schedulerpb.SchedulerForQuerier (QuerierLoop), frontendv2pb.FrontendForQuerier (QueryResult)

### Storage, Ring, Wire & Cache Formats
- Querier ring KV (`collectors/querier`)
- Reads `bucket-index.json.gz` for blocks discovery (`blocks_finder_bucket_index.go`)
- Intermediate query cache (`streamingpromql/caching`, `rangevectorsplitting/cache`, `splitandcache/cache`) with exact protobuf wire format
- Prometheus PromQL parser/evaluator semantics (floats, stale NaNs, native histograms + NHCB, subqueries, `@` modifier, `offset`, UTF-8 label/metric names, experimental functions, exact annotations/warnings)

### CLI, Config & Docker Image Parity
- `mimir -target=querier` with all `-querier.*`, `-querier.worker.*`, and `-query-engine.*` flags strongly typed in `mimir-config`

### 3-Tier Differential Conformance Plan
- Tier 1 (`tests/go-oracle`): PromQL parser AST + `FormatQuery` + classic PromQL & StreamingPromQL evaluation parity across Prometheus upstream `promql/testdata/*.test` + ALL `.ref/mimir/pkg/streamingpromql/upstreamtestdata/*` (float, native histogram, stale NaN, edge cases, exact IEEE-754 / Go math semantics, exact warnings/annotations)
- Tier 2 (Twin-process): `go-mimir -target=querier` vs `mimir-rs -target=querier` over identical ingesters + store-gateways -> diff `/api/v1/query`, `/api/v1/query_range`, `/api/v1/series`, `/api/v1/labels`, `/api/v1/label/*/values`, `/api/v1/query_exemplars`, `/api/v1/metadata`, `/api/v1/read`, `/api/v1/cardinality/*`, `/api/v1/search/*`, `/api/v1/format_query`, `/api/v1/analyze`, tenant federation, label access rules, and `/metrics`
- Tier 3 (Mixed cluster): Rust Querier reading from Go Ingesters + Go Store-Gateways under Go Query-Frontend/Scheduler, AND Go Querier reading from Rust Ingesters + Rust Store-Gateways

## Performance Plan (P2: Performance)

- Streaming vectorized PromQL evaluation (`crates/mimir-promql`) operating directly on contiguous chunk/batch iterators (`pkg/querier/batch`) with zero per-sample heap allocation
- SIMD/arena label grouping & hash aggregation (`hashbrown` raw entry + interned labels) beating Go PromQL/StreamingPromQL on both p99 latency and peak query RAM
- Head-to-head Go vs Rust querier benchmark (heavy `sum by (...) (rate(...[5m]))`, high-cardinality range queries, histogram_quantile, memory per concurrent query)

## Work Tracks & Coordination

| Track | Scope | Status | Subagent / VM | Branch / Commit |
|-------|-------|--------|---------------|-----------------|
| PQ-1 | PromQL Lexer, Parser, AST, Pretty-Printer (`FormatQuery`), & Prometheus `promql/parser` upstream test suite in `crates/mimir-promql` | DONE | `w0-promql1` (retired) | `w0-promql1` @ `c2db97c` |
| PQ-2 | PromQL Classic Evaluator (`prometheus/promql`: selectors, matrix/vector/scalar, binops, aggregations, all functions, native histograms, subqueries, `@`/offset, annotations) + full upstream `testdata` compliance | TODO | - | - |
| PQ-3 | Port `pkg/streamingpromql` types, operators (`selectors`, `scalars`, `binops`, `aggregations`, `functions`), `floats`, `comparisons`, `compat` | TODO | - | - |
| PQ-4 | Port `pkg/streamingpromql` planner (`planning/*`), AST & Plan optimizers (`sharding`, `subqueryspinoff`, `commonsubexpressionelimination`, `multiaggregation`, `rangevectorsplitting`, `remoteexec`, `splitandcache`), intermediate caching | TODO | - | - |
| Q-1 | Typed `QuerierConfig` + `WorkerConfig` in `mimir-config` + `querierpb`/`stats.proto` in `mimir-proto` | TODO | - | - |
| Q-2 | Port `pkg/querier/batch`, `distributor_queryable*`, `blocks_store_queryable*`, `blocks_finder_bucket_index`, `blocks_consistency_checker`, `store_gateway_client`, `memory_tracking_queryable`, `error_translate_queryable` | TODO | - | - |
| Q-3 | Port `pkg/querier/api`, `engine`, `labelaccess` (+ `pkg/labelaccess`), `tenantfederation`, `cardinality` (+ `pkg/cardinality`), `streaminglabelvalues`, `worker` (scheduler/frontend worker), `querier_ring`, `remote_read`, `search_handler`, `metadata_handler`, `stats` | TODO | - | - |
| Q-4 | Wire all 7 querier modules into `mimir-cmd` + 100% upstream test parity (792/792 Mimir tests + Prometheus PromQL upstream tests) + Tier 1/2/3 conformance + Go-vs-Rust perf bench | TODO | - | - |

## Upstream Test Parity Checklist (Target: 792 / 792, 0 `#[ignore]`)

Every ported test MUST carry `// Upstream: <rel_path>::<TestName>` and be enforced by `./scripts/verify-test-parity.sh`.

| Upstream Test File | Total `Test*` | Ported | Status |
|--------------------|----------------|--------|--------|
| `pkg/cardinality/request_test.go` | 5 | 0 | TODO |
| `pkg/labelaccess/propagation_test.go` | 5 | 0 | TODO |
| `pkg/querier/api/consistency_test.go` | 13 | 0 | TODO |
| `pkg/querier/batch/batch_test.go` | 2 | 0 | TODO |
| `pkg/querier/batch/chunk_test.go` | 3 | 0 | TODO |
| `pkg/querier/batch/merge_test.go` | 4 | 0 | TODO |
| `pkg/querier/batch/non_overlapping_test.go` | 2 | 0 | TODO |
| `pkg/querier/batch/stream_test.go` | 5 | 0 | TODO |
| `pkg/querier/block_streaming_test.go` | 9 | 0 | TODO |
| `pkg/querier/block_test.go` | 4 | 0 | TODO |
| `pkg/querier/blocks_consistency_checker_test.go` | 1 | 0 | TODO |
| `pkg/querier/blocks_finder_bucket_index_test.go` | 5 | 0 | TODO |
| `pkg/querier/blocks_store_queryable_compartments_test.go` | 6 | 0 | TODO |
| `pkg/querier/blocks_store_queryable_search_test.go` | 22 | 0 | TODO |
| `pkg/querier/blocks_store_queryable_test.go` | 13 | 0 | TODO |
| `pkg/querier/blocks_store_replicated_set_test.go` | 4 | 0 | TODO |
| `pkg/querier/cardinality_analysis_handler_test.go` | 12 | 0 | TODO |
| `pkg/querier/dispatcher_test.go` | 5 | 0 | TODO |
| `pkg/querier/distributor_queryable_search_test.go` | 4 | 0 | TODO |
| `pkg/querier/distributor_queryable_streaming_test.go` | 3 | 0 | TODO |
| `pkg/querier/distributor_queryable_test.go` | 7 | 0 | TODO |
| `pkg/querier/engine/query_tracker_test.go` | 3 | 0 | TODO |
| `pkg/querier/error_translate_queryable_test.go` | 1 | 0 | TODO |
| `pkg/querier/errors_test.go` | 1 | 0 | TODO |
| `pkg/querier/labelaccess/middleware_test.go` | 2 | 0 | TODO |
| `pkg/querier/labelaccess/queryable_exemplar_test.go` | 2 | 0 | TODO |
| `pkg/querier/labelaccess/queryable_test.go` | 8 | 0 | TODO |
| `pkg/querier/memory_tracking_queryable_test.go` | 4 | 0 | TODO |
| `pkg/querier/metadata_handler_test.go` | 3 | 0 | TODO |
| `pkg/querier/multi_searcher_test.go` | 14 | 0 | TODO |
| `pkg/querier/querier_ring_test.go` | 2 | 0 | TODO |
| `pkg/querier/querier_test.go` | 18 | 0 | TODO |
| `pkg/querier/querierpb/annotations_test.go` | 1 | 0 | TODO |
| `pkg/querier/remote_read_test.go` | 8 | 0 | TODO |
| `pkg/querier/search_handler_test.go` | 45 | 0 | TODO |
| `pkg/querier/stats/stats_test.go` | 16 | 0 | TODO |
| `pkg/querier/stats_renderer_test.go` | 1 | 0 | TODO |
| `pkg/querier/store_gateway_client_test.go` | 1 | 0 | TODO |
| `pkg/querier/tenantfederation/merge_exemplar_queryable_test.go` | 2 | 0 | TODO |
| `pkg/querier/tenantfederation/merge_metadata_test.go` | 1 | 0 | TODO |
| `pkg/querier/tenantfederation/merge_queryable_test.go` | 21 | 0 | TODO |
| `pkg/querier/worker/scheduler_processor_test.go` | 14 | 0 | TODO |
| `pkg/querier/worker/worker_test.go` | 4 | 0 | TODO |
| `pkg/streaminglabelvalues/filters_test.go` | 22 | 0 | TODO |
| `pkg/streaminglabelvalues/params_test.go` | 2 | 0 | TODO |
| `pkg/streamingpromql/benchmarks/comparison_test.go` | 2 | 0 | TODO |
| `pkg/streamingpromql/caching/prefix_test.go` | 4 | 0 | TODO |
| `pkg/streamingpromql/comparisons/comparisons_test.go` | 2 | 0 | TODO |
| `pkg/streamingpromql/compat/fallback_engine_test.go` | 1 | 0 | TODO |
| `pkg/streamingpromql/compat/fallback_header_test.go` | 1 | 0 | TODO |
| `pkg/streamingpromql/engine_concurrency_test.go` | 1 | 0 | TODO |
| `pkg/streamingpromql/engine_test.go` | 41 | 0 | TODO |
| `pkg/streamingpromql/evaluator_test.go` | 1 | 0 | TODO |
| `pkg/streamingpromql/floats/kahan_test.go` | 1 | 0 | TODO |
| `pkg/streamingpromql/floats/quantile_test.go` | 1 | 0 | TODO |
| `pkg/streamingpromql/functions_test.go` | 1 | 0 | TODO |
| `pkg/streamingpromql/operators/aggregations/aggregation_test.go` | 4 | 0 | TODO |
| `pkg/streamingpromql/operators/aggregations/count_values_test.go` | 1 | 0 | TODO |
| `pkg/streamingpromql/operators/aggregations/histogram_counter_reset_tracker_test.go` | 2 | 0 | TODO |
| `pkg/streamingpromql/operators/aggregations/topkbottomk/instant_query_test.go` | 1 | 0 | TODO |
| `pkg/streamingpromql/operators/aggregations/topkbottomk/range_query_test.go` | 1 | 0 | TODO |
| `pkg/streamingpromql/operators/aggregations/topkbottomk/topk_bottomk_test.go` | 1 | 0 | TODO |
| `pkg/streamingpromql/operators/binops/and_unless_binary_operation_test.go` | 4 | 0 | TODO |
| `pkg/streamingpromql/operators/binops/binary_operation_test.go` | 2 | 0 | TODO |
| `pkg/streamingpromql/operators/binops/grouped_vector_vector_binary_operation_test.go` | 7 | 0 | TODO |
| `pkg/streamingpromql/operators/binops/one_to_one_vector_vector_binary_operation_test.go` | 18 | 0 | TODO |
| `pkg/streamingpromql/operators/binops/or_binary_operation_test.go` | 3 | 0 | TODO |
| `pkg/streamingpromql/operators/deduplicate_and_merge_test.go` | 1 | 0 | TODO |
| `pkg/streamingpromql/operators/drop_name_test.go` | 1 | 0 | TODO |
| `pkg/streamingpromql/operators/functions/absent_test.go` | 1 | 0 | TODO |
| `pkg/streamingpromql/operators/functions/common_test.go` | 3 | 0 | TODO |
| `pkg/streamingpromql/operators/functions/extended_histogram_rate_test.go` | 7 | 0 | TODO |
| `pkg/streamingpromql/operators/functions/factories_test.go` | 1 | 0 | TODO |
| `pkg/streamingpromql/operators/functions/function_over_instant_vector_test.go` | 2 | 0 | TODO |
| `pkg/streamingpromql/operators/functions/histogram_function_test.go` | 3 | 0 | TODO |
| `pkg/streamingpromql/operators/functions/info_test.go` | 4 | 0 | TODO |
| `pkg/streamingpromql/operators/functions/min_of_max_of_test.go` | 1 | 0 | TODO |
| `pkg/streamingpromql/operators/functions/range_vectors_test.go` | 2 | 0 | TODO |
| `pkg/streamingpromql/operators/operator_buffer_test.go` | 3 | 0 | TODO |
| `pkg/streamingpromql/operators/selectors/extend_range_vector_test.go` | 2 | 0 | TODO |
| `pkg/streamingpromql/operators/selectors/instant_vector_selector_test.go` | 2 | 0 | TODO |
| `pkg/streamingpromql/operators/selectors/range_vector_selector_test.go` | 2 | 0 | TODO |
| `pkg/streamingpromql/operators/selectors/selector_test.go` | 4 | 0 | TODO |
| `pkg/streamingpromql/operators/series_merging_test.go` | 1 | 0 | TODO |
| `pkg/streamingpromql/operators/subquery_test.go` | 1 | 0 | TODO |
| `pkg/streamingpromql/operators/test_operator_test.go` | 1 | 0 | TODO |
| `pkg/streamingpromql/optimize/ast/collapse_constants_test.go` | 1 | 0 | TODO |
| `pkg/streamingpromql/optimize/ast/insert_omitted_target_info_selector_test.go` | 1 | 0 | TODO |
| `pkg/streamingpromql/optimize/ast/propagate_matchers_test.go` | 3 | 0 | TODO |
| `pkg/streamingpromql/optimize/ast/reduce_matchers_test.go` | 2 | 0 | TODO |
| `pkg/streamingpromql/optimize/ast/reorder_histogram_aggregation_test.go` | 2 | 0 | TODO |
| `pkg/streamingpromql/optimize/ast/sharding/cardinality_estimation_test.go` | 10 | 0 | TODO |
| `pkg/streamingpromql/optimize/ast/sharding/concat_test.go` | 2 | 0 | TODO |
| `pkg/streamingpromql/optimize/ast/sharding/optimization_pass_test.go` | 2 | 0 | TODO |
| `pkg/streamingpromql/optimize/ast/sharding/sharding_test.go` | 3 | 0 | TODO |
| `pkg/streamingpromql/optimize/ast/sort_labels_and_matchers_test.go` | 2 | 0 | TODO |
| `pkg/streamingpromql/optimize/ast/subqueryspinoff/optimization_pass_test.go` | 1 | 0 | TODO |
| `pkg/streamingpromql/optimize/ast/subqueryspinoff/subquery_spinoff_test.go` | 2 | 0 | TODO |
| `pkg/streamingpromql/optimize/inspect_test.go` | 2 | 0 | TODO |
| `pkg/streamingpromql/optimize/plan/commonsubexpressionelimination/instant_vector_operator_test.go` | 13 | 0 | TODO |
| `pkg/streamingpromql/optimize/plan/commonsubexpressionelimination/optimization_pass_test.go` | 11 | 0 | TODO |
| `pkg/streamingpromql/optimize/plan/commonsubexpressionelimination/range_vector_operator_test.go` | 17 | 0 | TODO |
| `pkg/streamingpromql/optimize/plan/commonsubexpressionelimination/scalar_operator_test.go` | 7 | 0 | TODO |
| `pkg/streamingpromql/optimize/plan/commonsubexpressionelimination/series_data_ring_buffer_test.go` | 7 | 0 | TODO |
| `pkg/streamingpromql/optimize/plan/eliminate_deduplicate_and_merge_test.go` | 3 | 0 | TODO |
| `pkg/streamingpromql/optimize/plan/multiaggregation/operator_test.go` | 2 | 0 | TODO |
| `pkg/streamingpromql/optimize/plan/multiaggregation/optimization_pass_test.go` | 5 | 0 | TODO |
| `pkg/streamingpromql/optimize/plan/narrow_selectors_test.go` | 1 | 0 | TODO |
| `pkg/streamingpromql/optimize/plan/rangevectorsplitting/cache/cache_test.go` | 3 | 0 | TODO |
| `pkg/streamingpromql/optimize/plan/rangevectorsplitting/node_test.go` | 4 | 0 | TODO |
| `pkg/streamingpromql/optimize/plan/rangevectorsplitting/operator_test.go` | 2 | 0 | TODO |
| `pkg/streamingpromql/optimize/plan/rangevectorsplitting/promqltest_test.go` | 4 | 0 | TODO |
| `pkg/streamingpromql/optimize/plan/rangevectorsplitting/range_vector_splitting_test.go` | 28 | 0 | TODO |
| `pkg/streamingpromql/optimize/plan/rangevectorsplitting/ranges_test.go` | 4 | 0 | TODO |
| `pkg/streamingpromql/optimize/plan/rangevectorsplitting/rate_functions_test.go` | 1 | 0 | TODO |
| `pkg/streamingpromql/optimize/plan/rangevectorsplitting/subquery_splitting_test.go` | 5 | 0 | TODO |
| `pkg/streamingpromql/optimize/plan/remoteexec/instant_vector_operator_test.go` | 1 | 0 | TODO |
| `pkg/streamingpromql/optimize/plan/remoteexec/operators_test.go` | 1 | 0 | TODO |
| `pkg/streamingpromql/optimize/plan/remoteexec/optimization_pass_test.go` | 5 | 0 | TODO |
| `pkg/streamingpromql/optimize/plan/remoteexec/range_vector_operator_test.go` | 1 | 0 | TODO |
| `pkg/streamingpromql/optimize/plan/remoteexec/scalar_operator_test.go` | 1 | 0 | TODO |
| `pkg/streamingpromql/optimize/plan/remove_statically_empty_expressions_test.go` | 6 | 0 | TODO |
| `pkg/streamingpromql/optimize/plan/skip_histogram_decoding_test.go` | 1 | 0 | TODO |
| `pkg/streamingpromql/optimize/plan/splitandcache/cache_operator_test.go` | 6 | 0 | TODO |
| `pkg/streamingpromql/optimize/plan/splitandcache/end_to_end_test.go` | 1 | 0 | TODO |
| `pkg/streamingpromql/optimize/plan/splitandcache/merge_series_metadata_test.go` | 4 | 0 | TODO |
| `pkg/streamingpromql/optimize/plan/splitandcache/node_test.go` | 1 | 0 | TODO |
| `pkg/streamingpromql/optimize/plan/splitandcache/optimization_pass_test.go` | 2 | 0 | TODO |
| `pkg/streamingpromql/optimize/plan/splitandcache/split_operator_test.go` | 3 | 0 | TODO |
| `pkg/streamingpromql/planning/analysis/analysis_test.go` | 3 | 0 | TODO |
| `pkg/streamingpromql/planning/core/aggregate_expression_test.go` | 2 | 0 | TODO |
| `pkg/streamingpromql/planning/core/binary_expression_test.go` | 3 | 0 | TODO |
| `pkg/streamingpromql/planning/core/evaluation_root_test.go` | 2 | 0 | TODO |
| `pkg/streamingpromql/planning/core/function_call_test.go` | 2 | 0 | TODO |
| `pkg/streamingpromql/planning/core/matrix_selector_test.go` | 5 | 0 | TODO |
| `pkg/streamingpromql/planning/core/number_literal_test.go` | 1 | 0 | TODO |
| `pkg/streamingpromql/planning/core/string_literal_test.go` | 1 | 0 | TODO |
| `pkg/streamingpromql/planning/core/subquery_test.go` | 4 | 0 | TODO |
| `pkg/streamingpromql/planning/core/unary_expression_test.go` | 1 | 0 | TODO |
| `pkg/streamingpromql/planning/core/vector_selector_test.go` | 4 | 0 | TODO |
| `pkg/streamingpromql/planning/metrics/planning_metrics_tracker_test.go` | 1 | 0 | TODO |
| `pkg/streamingpromql/planning/plan_test.go` | 3 | 0 | TODO |
| `pkg/streamingpromql/planning_test.go` | 11 | 0 | TODO |
| `pkg/streamingpromql/requestoptions/options_test.go` | 6 | 0 | TODO |
| `pkg/streamingpromql/sliceutil/slices_test.go` | 1 | 0 | TODO |
| `pkg/streamingpromql/testdata_in_sync_test.go` | 1 | 0 | TODO |
| `pkg/streamingpromql/testutils/span_exporter_test.go` | 1 | 0 | TODO |
| `pkg/streamingpromql/testutils/utils_test.go` | 1 | 0 | TODO |
| `pkg/streamingpromql/types/data_test.go` | 6 | 0 | TODO |
| `pkg/streamingpromql/types/histogram_interpolation_test.go` | 2 | 0 | TODO |
| `pkg/streamingpromql/types/limiting_pool_test.go` | 7 | 0 | TODO |
| `pkg/streamingpromql/types/opts_test.go` | 1 | 0 | TODO |
| `pkg/streamingpromql/types/pool_test.go` | 3 | 0 | TODO |
| `pkg/streamingpromql/types/ring_buffer_test.go` | 22 | 0 | TODO |
| `pkg/streamingpromql/types/stats_test.go` | 40 | 0 | TODO |
| `pkg/streamingpromql/upstreamtestdata/upstreamtestdata_test.go` | 3 | 0 | TODO |

## Running Log & Decisions

- **Init:** Created per-app tracking doc from exact `.ref/mimir` audit (`06de3ebd`).
