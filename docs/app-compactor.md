# Compactor & Compactor Scheduler (`-target=compactor`, `-target=compactor-scheduler`)

- **Status:** NOT STARTED
- **Wave:** Wave 2 (Storage Lifecycle & Maintenance)
- **Rust Crate(s):** `crates/mimir-compactor`
- **Upstream Reference:** `grafana/mimir` `v3.2.5` @ `06de3ebd` (`.ref/mimir`)
- **Upstream Scope:** 30 Go source files (15514 LOC), 25 Go test files (**142 `Test*` functions**), 65 scraped metric definitions
- **Priority Order:** **CONFORMANCE > PERFORMANCE > THE REST**

## Dependencies

- **Requires:** T0-A (`compactorschedulerpb`); SG-1 & SG-2 (`indexheader`, `bucketindex`, `tsdb/block`); Existing `mimir-tsdb` (block compaction), `mimir-storage`, `mimir-ring`
- **Unblocks:** Full-stack cluster lifecycle & retention; `all`

## Module Graph Coverage (`pkg/mimir/modules.go`)

- `compactor`
- `compactor-scheduler`

## Compatibility Contract (P1: Conformance)

### HTTP Endpoints
- `GET/POST /compactor/ring`
- `POST /api/v1/upload/block/{block}/start`
- `POST /api/v1/upload/block/{block}/files (with HTTP timeouts disabled)`
- `POST /api/v1/upload/block/{block}/finish`
- `GET /api/v1/upload/block/{block}/check`
- `POST /compactor/delete_tenant`
- `GET /compactor/delete_tenant_status`
- `GET /compactor/tenants`
- `GET /compactor/tenant/{tenant}/planned_jobs`

### gRPC Services & Clients
- compactorschedulerpb.CompactorScheduler: LeaseJob, PlannedJobs, UpdatePlanJob, UpdateCompactionJob

### Storage, Ring, Wire & Cache Formats
- Produces Prometheus/Thanos ULID blocks (`meta.json`, `index`, `chunks/*`, `tombstones`) + sparse index-header (`sparse-index-header.pb`)
- Writes & maintains `bucket-index.json.gz` (atomic updates with blocks + deletion marks + status)
- Writes `deletion-mark.json`, `no-compact-mark.json`, `tenant-deletion-mark.json`
- Compactor ring KV (`collectors/compactor`) + split-and-merge compaction shard markers
- Compactor-scheduler persistent state (bbolt format compatibility or exact wire behavior for `compactor-scheduler` restart recovery)

### CLI, Config & Docker Image Parity
- `mimir -target=compactor` and `mimir -target=compactor-scheduler` with all `-compactor.*` and `-compactor-scheduler.*` flags strongly typed in `mimir-config`

### 3-Tier Differential Conformance Plan
- Tier 1 (`tests/go-oracle`): split-and-merge grouper/planner output parity; job sorting; shard-aware deduplication; retention & blocks cleaner decisions; `bucket-index.json.gz` byte-equivalent content; compacted ULID block validation by Go `prometheus/tsdb`
- Tier 2 (Twin-process): `go-mimir -target=compactor` vs `mimir-rs -target=compactor` over identical object-store buckets with overlapping, OOO, multi-shard, deletion-marked, and retention-expired blocks -> verify resulting bucket index, compacted block contents (queried via Go `tsdb`), deletion marks, and `/metrics`
- Tier 3 (Mixed cluster): Rust Compactor compacting blocks uploaded by Go Ingesters and served by Go Store-Gateways; Go Compactor <-> Rust Compactor-Scheduler gRPC interop; block upload API (`mimirtool backfill` -> Rust Compactor)

## Performance Plan (P2: Performance)

- Streaming k-way block merge compaction (matching our `mimir-tsdb` streaming Head compaction pattern) with minimal peak RSS and bounded scratch disk/memory
- Parallel tenant scanning & block upload/download concurrency with zero-copy chunk pass-through when chunks do not overlap
- Head-to-head Go vs Rust compaction benchmark (time, CPU-seconds, peak RSS compacting 24h multi-million-series blocks)

## Work Tracks & Coordination

| Track | Scope | Status | Subagent / VM | Branch / Commit |
|-------|-------|--------|---------------|-----------------|
| C-1 | Typed `CompactorConfig` & `CompactorSchedulerConfig` in `mimir-config` + `compactorschedulerpb` in `mimir-proto` | TODO | - | - |
| C-2 | Split-and-merge planner, grouper, shard-aware deduplicate filter, job wait-period filter, label remover, job sorting, multi-block TSDB vertical/horizontal merge in `mimir-tsdb` | TODO | - | - |
| C-3 | Blocks cleaner (deletion marks, retention, partial blocks, tenant deletion), bucket index updater, batch caching meta fetcher, block upload HTTP API | TODO | - | - |
| C-4 | `MultitenantCompactor` service, compactor ring, HTTP admin handlers (`/ring`, `/tenants`, `/planned_jobs`, `/delete_tenant*`), metrics | TODO | - | - |
| C-5 | `compactor-scheduler` service (`job_tracker`, `lane_policy`, `rotator`, `tenant_discovery`, persistence, gRPC server) + wire both into `mimir-cmd` | TODO | - | - |
| C-6 | 100% upstream test parity (142/142 tests) + Tier 1/2/3 conformance + Go-vs-Rust perf bench | TODO | - | - |

## Upstream Test Parity Checklist (Target: 142 / 142, 0 `#[ignore]`)

Every ported test MUST carry `// Upstream: <rel_path>::<TestName>` and be enforced by `./scripts/verify-test-parity.sh`.

| Upstream Test File | Total `Test*` | Ported | Status |
|--------------------|----------------|--------|--------|
| `pkg/compactor/batch_caching_meta_fetcher_test.go` | 2 | 0 | TODO |
| `pkg/compactor/block_upload_test.go` | 9 | 0 | TODO |
| `pkg/compactor/blocks_cleaner_test.go` | 20 | 0 | TODO |
| `pkg/compactor/bucket_compactor_e2e_test.go` | 4 | 0 | TODO |
| `pkg/compactor/bucket_compactor_test.go` | 7 | 0 | TODO |
| `pkg/compactor/compactor_compartments_test.go` | 1 | 0 | TODO |
| `pkg/compactor/compactor_test.go` | 24 | 0 | TODO |
| `pkg/compactor/executor_test.go` | 19 | 0 | TODO |
| `pkg/compactor/job_sorting_test.go` | 2 | 0 | TODO |
| `pkg/compactor/job_test.go` | 1 | 0 | TODO |
| `pkg/compactor/job_wait_period_filter_test.go` | 3 | 0 | TODO |
| `pkg/compactor/label_remover_filter_test.go` | 1 | 0 | TODO |
| `pkg/compactor/planned_jobs_http_test.go` | 1 | 0 | TODO |
| `pkg/compactor/scheduler/job_tracker_test.go` | 7 | 0 | TODO |
| `pkg/compactor/scheduler/persistence_bbolt_test.go` | 10 | 0 | TODO |
| `pkg/compactor/scheduler/persistence_test.go` | 1 | 0 | TODO |
| `pkg/compactor/scheduler/rotator_test.go` | 5 | 0 | TODO |
| `pkg/compactor/scheduler/scheduler_test.go` | 2 | 0 | TODO |
| `pkg/compactor/shard_aware_deduplicate_filter_test.go` | 3 | 0 | TODO |
| `pkg/compactor/split_merge_compactor_test.go` | 5 | 0 | TODO |
| `pkg/compactor/split_merge_grouper_test.go` | 6 | 0 | TODO |
| `pkg/compactor/split_merge_job_test.go` | 5 | 0 | TODO |
| `pkg/compactor/split_merge_planner_test.go` | 1 | 0 | TODO |
| `pkg/compactor/syncer_metrics_test.go` | 1 | 0 | TODO |
| `pkg/compactor/tenant_deletion_api_test.go` | 2 | 0 | TODO |

## Running Log & Decisions

- **Init:** Created per-app tracking doc from exact `.ref/mimir` audit (`06de3ebd`).
