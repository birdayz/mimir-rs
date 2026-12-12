# Shared Infrastructure & `-target=all` Monolithic Assembly

- **Status:** IN PROGRESS (Wave 0 kickoff)
- **Wave:** Wave 0 (Foundation) -> Wave 5 (Final Assembly)
- **Rust Crate(s):** `crates/mimir-cache (new), crates/mimir-proto, crates/mimir-common, crates/mimir-config, crates/mimir-cmd`
- **Upstream Reference:** `grafana/mimir` `v3.2.5` @ `06de3ebd` (`.ref/mimir`)
- **Upstream Scope:** 48 Go source files (10439 LOC), 36 Go test files (**144 `Test*` functions**), 7 scraped metric definitions
- **Priority Order:** **CONFORMANCE > PERFORMANCE > THE REST**

## Dependencies

- **Requires:** Existing ingester + memberlist-kv foundation
- **Unblocks:** ALL 15 remaining targets and standalone binaries

## Module Graph Coverage (`pkg/mimir/modules.go`)

- `all (meta-target: query-frontend, query-scheduler, querier, ingester, distributor, store-gateway, ruler, compactor)`
- `vault (internal)`
- `api (expanded HTTP + gRPC registration for every module)`
- `active-groups-cleanup-service (internal)`
- `dskit/cache (shared Memcached + LRU + compression + jump_hash + versioned + async_queue + tracing)`
- `mimir-proto (all remaining 34 upstream .proto files)`
- `mimir-config (typed configs & Validate() for all remaining blocks)`
- `pkg/util/* remaining shared packages (gziphandler, httpgrpcutil, chunkinfologger, propagation, rootqueryid, rw2util, pool, usage, listblocks, objtools, filepool, etc.)`

## Compatibility Contract (P1: Conformance)

### HTTP Endpoints
- `GET / (index page links for all active modules)`
- `GET /ready (checks all ModuleManager services + Ingester.CheckReady + UsageTracker.CheckReady)`
- `GET /services (lists all module services and states)`
- `GET /config, GET /config?mode=diff, GET /runtime_config, GET /api/v1/user_limits`
- `GET /metrics, GET /api/v1/status/buildinfo, GET /api/v1/status/config, GET /api/v1/status/flags`
- `GET /debug/fgprof, GET /debug/pprof/*`

### gRPC Services & Clients
- All component gRPC servers registered cleanly on shared tonic server (Snappy + Gzip + TLS/mTLS + httpgrpc + grpc.health.v1.Health)

### Storage, Ring, Wire & Cache Formats
- Vault auth (token/approle/kubernetes/userpass) + TLS cert/key secret reads & lease renewal
- Memcached binary/text wire protocol (gomemcache ketama/jump-hash + DNS SRV/A discovery + Snappy/Zstd item compression)
- In-memory LRU/FIFO cache (`dskit/cache/lru.go` + `pkg/storage/tsdb/indexcache/inmemory.go`) with max-size-bytes/max-size-items + validity TTL

### CLI, Config & Docker Image Parity
- Single multi-arch distroless `mimir` image (`Dockerfile`) running ANY `-target=...` including default `-target=all`
- Exact `-help`, `-help-all`, `-modules`, `-version`, `-config.file`, `-config.expand-env`, `-print-config-stderr` parity across all modules
- Full-stack `scripts/k3d-helm-e2e.sh` running `MODE=go`, `MODE=mixed`, and `MODE=rust` with EVERY Helm component (distributor, ingester, store-gateway, compactor, querier, query-frontend, query-scheduler, ruler, alertmanager, overrides-exporter) running Rust `mimir-rs`

### 3-Tier Differential Conformance Plan
- Tier 1 (`tests/go-oracle`): byte-for-byte protobuf wire round-trips for all 34 `.proto` files; Memcached key hashing & compression parity; `pkg/util/*` parity; Vault secret path & TLS injection parity
- Tier 2 (Twin-process): `go-mimir -target=all` vs `mimir-rs -target=all` end-to-end push -> query -> compact -> store-gateway -> rule eval -> alertmanager firing diff
- Tier 3 (k3d Helm + Docker): full-stack `mimir-distributed` Helm chart with all components swapped to `mimir-rs`, plus mixed Go/Rust clusters for every ring

## Performance Plan (P2: Performance)

- Zero-copy protobuf codecs for all hot-path RPCs (`StoreGateway.Series`, `Distributor.Push`, `FrontendForQuerier.QueryResult`, `SchedulerForQuerier.QuerierLoop`)
- Lock-free/sharded FIFO cache (`mimir-cache`) + pipelined async Memcached/Redis multi-get with pooled byte buffers
- Shared `ScopedWorkerPool` + `tikv-jemallocator` + dedicated RPC runtime isolation in `-target=all` mode

## Work Tracks & Coordination

| Track | Scope | Status | Subagent / VM | Branch / Commit |
|-------|-------|--------|---------------|-----------------|
| T0-A | Port all remaining `.proto` wire definitions into `mimir-proto` + Go oracle wire parity tests | DONE | `w0-proto` (retired) | `w0-proto` @ `aaef373` |
| T0-B | Build `crates/mimir-cache` (`dskit/cache`: Memcached text/binary client + ketama/jump-hash + DNS discovery + LRU + Snappy/Zstd compression + versioned + async_queue + metrics + tests) | DONE | `w0-cache` (retired) | `w0-cache` @ `c891d1a` |
| T0-C | Port `pkg/vault` + `pkg/queue` + remaining `pkg/util/*` + `extra_section` helper | DONE | `w0-common` (retired) | `w0-common` @ `fbf7070` |
| T0-D | Expand `crates/mimir-cmd` to wire true `ModuleManager` DAG (`pkg/mimir/modules.go`) instead of ingester-only `app.rs` | TODO | - | - |
| T5-A | Enable `-target=all`, verify full-stack twin-process + `k3d` Helm e2e (`MODE=rust` for all pods) + GHCR multi-arch build | TODO | - | - |

## Upstream Test Parity Checklist (Target: 144 / 144, 0 `#[ignore]`)

Every ported test MUST carry `// Upstream: <rel_path>::<TestName>` and be enforced by `./scripts/verify-test-parity.sh`.

| Upstream Test File | Total `Test*` | Ported | Status |
|--------------------|----------------|--------|--------|
| `pkg/api/activity_tracking_test.go` | 5 | 0 | TODO |
| `pkg/api/api_test.go` | 10 | 0 | TODO |
| `pkg/api/error/error_test.go` | 3 | 0 | TODO |
| `pkg/api/handlers_test.go` | 4 | 0 | TODO |
| `pkg/api/protobuf_codec_test.go` | 2 | 0 | TODO |
| `pkg/api/tenant_test.go` | 1 | 0 | TODO |
| `pkg/mimir/grpc_call_check_test.go` | 1 | 0 | TODO |
| `pkg/mimir/mimir_config_test.go` | 5 | 0 | TODO |
| `pkg/mimir/mimir_test.go` | 13 | 0 | TODO |
| `pkg/mimir/modules_test.go` | 9 | 0 | TODO |
| `pkg/mimir/runtime_config_mapstructure_equivalence_test.go` | 1 | 0 | TODO |
| `pkg/mimir/runtime_config_test.go` | 8 | 0 | TODO |
| `pkg/mimir/sanity_check_test.go` | 2 | 0 | TODO |
| `pkg/mimir/server_service_test.go` | 4 | 0 | TODO |
| `pkg/util/chunkinfologger/chunkinfologger_test.go` | 6 | 0 | TODO |
| `pkg/util/chunkinfologger/debugheader_test.go` | 1 | 0 | TODO |
| `pkg/util/gziphandler/gzip_buffer_test.go` | 1 | 0 | TODO |
| `pkg/util/gziphandler/gzip_go18_test.go` | 2 | 0 | TODO |
| `pkg/util/gziphandler/gzip_test.go` | 21 | 0 | TODO |
| `pkg/util/httpgrpcutil/grpc_roundtripper_test.go` | 1 | 0 | TODO |
| `pkg/util/math/digits_test.go` | 3 | 0 | TODO |
| `pkg/util/math/powertwo_test.go` | 1 | 0 | TODO |
| `pkg/util/math/rate_test.go` | 1 | 0 | TODO |
| `pkg/util/net/firewall_dialer_test.go` | 1 | 0 | TODO |
| `pkg/util/pool/bucketed_pool_test.go` | 7 | 0 | TODO |
| `pkg/util/pool/fast_releasing_pool_test.go` | 2 | 0 | TODO |
| `pkg/util/pool/pool_test.go` | 2 | 0 | TODO |
| `pkg/util/propagation/middleware_test.go` | 1 | 0 | TODO |
| `pkg/util/propagation/propagation_test.go` | 6 | 0 | TODO |
| `pkg/util/rootqueryid/rootqueryid_test.go` | 2 | 0 | TODO |
| `pkg/util/rw2util/rw2util_test.go` | 1 | 0 | TODO |
| `pkg/util/sync/wait_with_timeout_test.go` | 1 | 0 | TODO |
| `pkg/util/version/info_handler_test.go` | 1 | 0 | TODO |
| `pkg/util/workerpool/pool_test.go` | 9 | 0 | TODO |
| `pkg/vault/auth_test.go` | 5 | 0 | TODO |
| `pkg/vault/vault_test.go` | 1 | 0 | TODO |

## Running Log & Decisions

- **Init:** Created per-app tracking doc from exact `.ref/mimir` audit (`06de3ebd`).
