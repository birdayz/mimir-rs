# Store Gateway (`-target=store-gateway`) & Blocks Index/Storage Layer

- **Status:** IN PROGRESS (SG-1 & SG-2 storage layer 100% DONE; ready for SG-3..SG-6 `crates/mimir-storegateway` in Wave 2)
- **Wave:** Wave 1 (Blocks Storage & Read Path Foundation)
- **Rust Crate(s):** `crates/mimir-storegateway + crates/mimir-storage (indexheader, bucketindex, chunk/series/sharding/lazyquery)`
- **Upstream Reference:** `grafana/mimir` `v3.2.5` @ `06de3ebd` (`.ref/mimir`)
- **Upstream Scope:** 92 Go source files (38375 LOC), 66 Go test files (**406 `Test*` functions**), 58 scraped metric definitions
- **Priority Order:** **CONFORMANCE > PERFORMANCE > THE REST**

## Dependencies

- **Requires:** T0-A (`storegatewaypb`, `storepb`, `indexheaderpb`); T0-B (`mimir-cache`); Existing `mimir-storage` (BucketClient), `mimir-tsdb`, `mimir-ring`
- **Unblocks:** `compactor` (bucket index + block metadata filters); `querier` (`store-queryable`, StoreGateway client); `all`

## Module Graph Coverage (`pkg/mimir/modules.go`)

- `store-gateway`
- `store-queryable`

## Compatibility Contract (P1: Conformance)

### HTTP Endpoints
- `GET/POST /store-gateway/ring`
- `GET /store-gateway/tenants`
- `GET /store-gateway/tenant/{tenant}/blocks`
- `GET/POST/DELETE /store-gateway/prepare-shutdown`

### gRPC Services & Clients
- storegatewaypb.StoreGateway: Series, LabelNames, LabelValues, SearchLabelNames, SearchLabelValues

### Storage, Ring, Wire & Cache Formats
- Prometheus TSDB v2 `index` + `chunks/NNNNNN` + `meta.json` + `deletion-mark.json` + `no-compact-mark.json`
- Mimir/Thanos binary index-header (`index-header`) v1/v2 exact byte layout (magic, TOC, symbols, postings offset table) & lazy mmap reader + snapshotter
- Mimir sparse index-header (`sparse-index-header.pb`, `indexheaderpb/sparse.proto`)
- Mimir bucket index (`bucket-index.json.gz`, `pkg/storage/tsdb/bucketindex`)
- Index cache, chunks cache, metadata cache (exact cache key formats & snappy-gob/proto codecs matching Go so shared Memcached/Redis works in mixed clusters)
- Store-gateway sharding ring (`collectors/store-gateway`) with shuffle-sharding & zone-aware block ownership

### CLI, Config & Docker Image Parity
- `mimir -target=store-gateway` with all `-store-gateway.*` and `-blocks-storage.bucket-store.*` flags strongly typed in `mimir-config`
- Exact disk layout under `-blocks-storage.bucket-store.sync-dir` so pod restarts / PVCs interchange cleanly between Go and Rust store-gateways

### 3-Tier Differential Conformance Plan
- Tier 1 (`tests/go-oracle`): binary index-header & sparse index-header byte-for-byte cross-read (Rust writes -> Go reads, Go writes -> Rust reads); bucket index JSON.gz parity; cache key & snappy-gob/proto value parity; sharding strategy block ownership parity
- Tier 2 (Twin-process): `go-mimir -target=store-gateway` vs `mimir-rs -target=store-gateway` against identical object-store bucket (MinIO/Silo & filesystem) with float/histogram/OOO/deleted/compacted blocks -> diff all 5 `StoreGateway` gRPC RPCs, hints, warnings, series chunks, limits errors, HTTP admin pages, and `/metrics`
- Tier 3 (Mixed cluster): Go Querier -> Rust Store-Gateway AND Rust Querier -> Go Store-Gateway; mixed Go+Rust store-gateway ring with shared Memcached

## Performance Plan (P2: Performance)

- Zero-copy mmap lazy index-header reader + lock-free postings intersection + streaming `Series` gRPC batch encoder
- Coalesced async chunk range reads (`partitioner.go`) with bounded concurrent object-store I/O and reusable byte pools
- Head-to-head Go vs Rust store-gateway benchmark (series fetch latency p99, CPU, RSS per 1,000 loaded blocks)

## Work Tracks & Coordination

| Track | Scope | Status | Subagent / VM | Branch / Commit |
|-------|-------|--------|---------------|-----------------|
| SG-1 | Port `pkg/storage/indexheader` + `pkg/storage/{chunk,series,sharding,lazyquery}` (131 tests) into `mimir-storage` | DONE | `w0-idxhdr` (retired) | `w0-idxhdr` @ `e870741` |
| SG-2 | Port `pkg/storage/tsdb/bucketindex`, `bucketcache`, `indexcache`, `blockvalidation` + remaining `pkg/storage/tsdb/*` into `mimir-storage::tsdb_blocks` | DONE | `w1-bktidx` (retired) | `w1-bktidx` @ `024cebc` |
| SG-3 | Typed `StoreGatewayConfig` in `mimir-config` + `storegatewaypb`/`storepb` in `mimir-proto` | TODO | - | - |
| SG-4 | Core `BucketStore`, `BucketIndexReader`, `BucketChunkReader`, `Partitioner`, `PostingsCodec`, `SnappyGobCodec`, `Limiter`, `ShardingStrategy`, `DynamicReplication` | TODO | - | - |
| SG-5 | `StoreGateway` service, sharding ring + lifecycler, all 5 gRPC RPCs, HTTP admin routes (`/ring`, `/tenants`, `/blocks`, `/prepare-shutdown`), metrics, wire into `mimir-cmd` | TODO | - | - |
| SG-6 | 100% upstream test parity (406/406 tests) + Tier 1/2/3 conformance + Go-vs-Rust perf bench | TODO | - | - |

## Upstream Test Parity Checklist (Target: 406 / 406, 0 `#[ignore]`)

Every ported test MUST carry `// Upstream: <rel_path>::<TestName>` and be enforced by `./scripts/verify-test-parity.sh`.

| Upstream Test File | Total `Test*` | Ported | Status |
|--------------------|----------------|--------|--------|
| `pkg/storage/chunk/chunk_test.go` | 3 | 3 | DONE |
| `pkg/storage/indexheader/encoding/bucket_reader_test.go` | 26 | 26 | DONE |
| `pkg/storage/indexheader/encoding/encoding_test.go` | 23 | 23 | DONE |
| `pkg/storage/indexheader/encoding/factory_test.go` | 11 | 11 | DONE |
| `pkg/storage/indexheader/encoding/file_reader_test.go` | 9 | 9 | DONE |
| `pkg/storage/indexheader/header_test.go` | 4 | 4 | DONE |
| `pkg/storage/indexheader/index/postings_test.go` | 2 | 2 | DONE |
| `pkg/storage/indexheader/index/sparse_postings_test.go` | 2 | 2 | DONE |
| `pkg/storage/indexheader/index/symbols_test.go` | 1 | 1 | DONE |
| `pkg/storage/indexheader/lazy_binary_reader_test.go` | 17 | 17 | DONE |
| `pkg/storage/indexheader/reader_pool_test.go` | 5 | 5 | DONE |
| `pkg/storage/indexheader/snapshotter_test.go` | 3 | 3 | DONE |
| `pkg/storage/indexheader/stream_binary_reader_test.go` | 6 | 6 | DONE |
| `pkg/storage/indexheader/versions_test.go` | 3 | 3 | DONE |
| `pkg/storage/lazyquery/lazyquery_test.go` | 6 | 6 | DONE |
| `pkg/storage/series/memory_tracking_series_set_test.go` | 3 | 3 | DONE |
| `pkg/storage/series/series_set_test.go` | 3 | 3 | DONE |
| `pkg/storage/sharding/label_test.go` | 4 | 4 | DONE |
| `pkg/storage/tsdb/block/block_test.go` | 8 | 8 | DONE |
| `pkg/storage/tsdb/block/blockvalidation/disk_test.go` | 7 | 7 | DONE |
| `pkg/storage/tsdb/block/blockvalidation/meta_test.go` | 14 | 14 | DONE |
| `pkg/storage/tsdb/block/fetcher_test.go` | 5 | 5 | DONE |
| `pkg/storage/tsdb/block/global_markers_bucket_client_test.go` | 9 | 9 | DONE |
| `pkg/storage/tsdb/block/global_markers_test.go` | 5 | 5 | DONE |
| `pkg/storage/tsdb/block/index_test.go` | 3 | 3 | DONE |
| `pkg/storage/tsdb/block/meta_test.go` | 1 | 1 | DONE |
| `pkg/storage/tsdb/bucketcache/caching_bucket_test.go` | 13 | 13 | DONE |
| `pkg/storage/tsdb/bucketindex/index_test.go` | 7 | 7 | DONE |
| `pkg/storage/tsdb/bucketindex/loader_test.go` | 11 | 11 | DONE |
| `pkg/storage/tsdb/bucketindex/storage_test.go` | 5 | 5 | DONE |
| `pkg/storage/tsdb/bucketindex/updater_test.go` | 6 | 6 | DONE |
| `pkg/storage/tsdb/caching_config_test.go` | 5 | 5 | DONE |
| `pkg/storage/tsdb/config_test.go` | 2 | 2 | DONE |
| `pkg/storage/tsdb/indexcache/cache_test.go` | 4 | 4 | DONE |
| `pkg/storage/tsdb/indexcache/config_test.go` | 1 | 1 | DONE |
| `pkg/storage/tsdb/indexcache/inmemory_test.go` | 4 | 4 | DONE |
| `pkg/storage/tsdb/indexcache/remote_test.go` | 11 | 11 | DONE |
| `pkg/storage/tsdb/tenant_deletion_mark_test.go` | 1 | 1 | DONE |
| `pkg/storage/tsdb/tsdb_metrics_test.go` | 2 | 2 | DONE |
| `pkg/storage/tsdb/users_scanner_test.go` | 3 | 3 | DONE |
| `pkg/storage/tsdb/util_test.go` | 1 | 1 | DONE |
| `pkg/storegateway/bucket_chunk_reader_test.go` | 4 | 0 | TODO |
| `pkg/storegateway/bucket_e2e_test.go` | 10 | 0 | TODO |
| `pkg/storegateway/bucket_index_metadata_test.go` | 4 | 0 | TODO |
| `pkg/storegateway/bucket_index_postings_test.go` | 4 | 0 | TODO |
| `pkg/storegateway/bucket_search_test.go` | 11 | 0 | TODO |
| `pkg/storegateway/bucket_stores_test.go` | 10 | 0 | TODO |
| `pkg/storegateway/bucket_test.go` | 29 | 0 | TODO |
| `pkg/storegateway/dynamic_replication_test.go` | 1 | 0 | TODO |
| `pkg/storegateway/gateway_blocks_http_test.go` | 4 | 0 | TODO |
| `pkg/storegateway/gateway_compartments_test.go` | 1 | 0 | TODO |
| `pkg/storegateway/gateway_prepare_shutdown_http_test.go` | 3 | 0 | TODO |
| `pkg/storegateway/gateway_ring_test.go` | 3 | 0 | TODO |
| `pkg/storegateway/gateway_test.go` | 16 | 0 | TODO |
| `pkg/storegateway/limiter_test.go` | 1 | 0 | TODO |
| `pkg/storegateway/metadata_fetcher_filters_test.go` | 3 | 0 | TODO |
| `pkg/storegateway/metadata_fetcher_metrics_test.go` | 1 | 0 | TODO |
| `pkg/storegateway/partitioner_test.go` | 2 | 0 | TODO |
| `pkg/storegateway/postings_codec_test.go` | 3 | 0 | TODO |
| `pkg/storegateway/series_chunks_test.go` | 5 | 0 | TODO |
| `pkg/storegateway/series_refs_streaming_test.go` | 7 | 0 | TODO |
| `pkg/storegateway/series_refs_test.go` | 19 | 0 | TODO |
| `pkg/storegateway/sharding_strategy_test.go` | 2 | 0 | TODO |
| `pkg/storegateway/snappy_gob_codec_test.go` | 1 | 0 | TODO |
| `pkg/storegateway/stats_test.go` | 2 | 0 | TODO |
| `pkg/storegateway/storepb/custom_test.go` | 1 | 0 | TODO |

## Running Log & Decisions

- **Init:** Created per-app tracking doc from exact `.ref/mimir` audit (`06de3ebd`).
- **SG-1 (`e870741`):** Ported `pkg/storage/indexheader` (112) + `chunk` (3) + `series` (6) + `sharding` (4) + `lazyquery` (6) = 131/131 exact upstream marker parity, 761 `mimir-storage` tests passing, 0 `#[ignore]`, 0 clippy warnings. Retired `w0-idxhdr` & `vm-w0-idxhdr`.
- **SG-2 (`024cebc`):** Ported `crates/mimir-storage/src/tsdb_blocks/**` (`bucketindex`, `bucketcache`, `indexcache`, `caching_config`, `block/{fetcher,index,markers,validation}`). 110/110 newly scoped upstream tests (128/128 total `pkg/storage/tsdb`), 721 `mimir-storage` tests passing, 0 clippy warnings. Retired `w1-bktidx` & `vm-w1-bktidx`.
