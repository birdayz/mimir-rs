# Block Builder & Block Builder Scheduler (`-target=block-builder`, `-target=block-builder-scheduler`)

- **Status:** PORTED & VERIFIED (branch `w1-bb` @ `76586e8`, pending integration & `mimir-cmd` wiring + twin-process conformance)
- **Wave:** Wave 2 (Kafka-to-Block Pipeline)
- **Rust Crate(s):** `crates/mimir-blockbuilder`
- **Upstream Reference:** `grafana/mimir` `v3.2.5` @ `06de3ebd` (`.ref/mimir`)
- **Upstream Scope:** 16 Go source files (6953 LOC), 12 Go test files (**111 `Test*` functions**), 25 scraped metric definitions
- **Priority Order:** **CONFORMANCE > PERFORMANCE > THE REST**

## Dependencies

- **Requires:** T0-A (`blockbuilder/schedulerpb`); Existing `mimir-storage` (Kafka reader + BucketClient + Shipper), `mimir-tsdb` (block writer)
- **Unblocks:** Ingest-storage decoupled block building

## Module Graph Coverage (`pkg/mimir/modules.go`)

- `block-builder`
- `block-builder-scheduler`

## Compatibility Contract (P1: Conformance)

### HTTP Endpoints
- None

### gRPC Services & Clients
- blockbuilder.schedulerpb.BlockBuilderScheduler: AssignJob, UpdateJob

### Storage, Ring, Wire & Cache Formats
- Reads Kafka `ingest_storage` v0/v1/v2 records across one or multiple clusters with k-way timestamp merge (`multi_cluster_merge*.go`)
- Builds & uploads standard Prometheus/Thanos ULID blocks (`meta.json`, `index`, `chunks/*`) + sparse index-header to object storage
- Persists scheduler partition state & offset scanner metadata in object storage

### CLI, Config & Docker Image Parity
- `mimir -target=block-builder` and `mimir -target=block-builder-scheduler` with all `-block-builder.*` and `-block-builder-scheduler.*` flags strongly typed in `mimir-config`

### 3-Tier Differential Conformance Plan
- Tier 1 (`tests/go-oracle`): `multi_cluster_merge_heap` ordering, `observation_ordering`, `partition_state` serialization, generated ULID blocks verified by Go `prometheus/tsdb`
- Tier 2 (Twin-process): `go-mimir` vs `mimir-rs` block-builder + block-builder-scheduler against identical Redpanda/kfake topic -> diff uploaded ULID blocks & `/metrics`
- Tier 3 (Mixed cluster): Rust Block-Builder talking to Go Block-Builder-Scheduler (and reverse)

## Performance Plan (P2: Performance)

- Zero-copy streaming Kafka v2 decode directly into `mimir-tsdb` block builder with bounded memory per job

## Work Tracks & Coordination

| Track | Scope | Status | Subagent / VM | Branch / Commit |
|-------|-------|--------|---------------|-----------------|
| BB-1 | Typed `BlockBuilderConfig` & `BlockBuilderSchedulerConfig` in `mimir-config` + `blockbuilder/schedulerpb` in `mimir-proto` | TODO | - | - |
| BB-2 | Port `blockbuilder` + `blockbuilder/scheduler` (111 tests) into `crates/mimir-blockbuilder` | DONE | `w1-bb` (retired) | `w1-bb` @ `76586e8` |
| BB-3 | Port `blockbuilder` (`blockbuilder`, `multi_cluster_merge*`, `tsdb`, `metrics`) + wire both into `mimir-cmd` | TODO | - | - |
| BB-4 | 100% upstream test parity (111/111 tests) + Tier 1/2/3 conformance | TODO | - | - |

## Upstream Test Parity Checklist (Target: 111 / 111, 0 `#[ignore]`)

Every ported test MUST carry `// Upstream: <rel_path>::<TestName>` and be enforced by `./scripts/verify-test-parity.sh`.

| Upstream Test File | Total `Test*` | Ported | Status |
|--------------------|----------------|--------|--------|
| `pkg/blockbuilder/blockbuilder_test.go` | 5 | 5 | DONE |
| `pkg/blockbuilder/config_test.go` | 2 | 2 | DONE |
| `pkg/blockbuilder/multi_cluster_merge_test.go` | 4 | 4 | DONE |
| `pkg/blockbuilder/scheduler/jobs_test.go` | 7 | 7 | DONE |
| `pkg/blockbuilder/scheduler/metrics_test.go` | 1 | 1 | DONE |
| `pkg/blockbuilder/scheduler/observation_ordering_test.go` | 1 | 1 | DONE |
| `pkg/blockbuilder/scheduler/offset_scanner_test.go` | 6 | 6 | DONE |
| `pkg/blockbuilder/scheduler/partition_state_test.go` | 15 | 15 | DONE |
| `pkg/blockbuilder/scheduler/scheduler_test.go` | 50 | 50 | DONE |
| `pkg/blockbuilder/schedulerpb/client_test.go` | 4 | 4 | DONE |
| `pkg/blockbuilder/schedulerpb/custom_test.go` | 3 | 3 | DONE |
| `pkg/blockbuilder/tsdb_test.go` | 13 | 13 | DONE |

## Running Log & Decisions

- **Init:** Created per-app tracking doc from exact `.ref/mimir` audit (`06de3ebd`).
- **Wave 1 (`76586e8`):** Ported `crates/mimir-blockbuilder` (37 files, 111/111 exact upstream marker parity, 123 tests passing, real per-tenant shipper upload & sparse index-header builder, 0 `#[ignore]`, 0 `src/` `.unwrap()`, 0 clippy warnings). Retired `w1-bb` & `vm-w1-bb`.
