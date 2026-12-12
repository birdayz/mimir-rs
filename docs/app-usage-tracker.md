# Usage Tracker (`-target=usage-tracker`)

- **Status:** PORTED & VERIFIED (branch `w1-ut` @ `10f8691`, pending integration & `mimir-cmd` wiring)
- **Wave:** Wave 2 (Auxiliary Stateful Target)
- **Rust Crate(s):** `crates/mimir-usagetracker`
- **Upstream Reference:** `grafana/mimir` `v3.2.5` @ `06de3ebd` (`.ref/mimir`)
- **Upstream Scope:** 16 Go source files (9363 LOC), 11 Go test files (**63 `Test*` functions**), 22 scraped metric definitions
- **Priority Order:** **CONFORMANCE > PERFORMANCE > THE REST**

## Dependencies

- **Requires:** T0-A (`usagetrackerpb`); Existing `mimir-ring` (instance ring + partition ring), `mimir-config`
- **Unblocks:** `distributor` (usage-tracker client for proactive limit enforcement)

## Module Graph Coverage (`pkg/mimir/modules.go`)

- `usage-tracker`
- `usage-tracker-instance-ring`
- `usage-tracker-partition-ring`

## Compatibility Contract (P1: Conformance)

### HTTP Endpoints
- `GET/POST/DELETE /usage-tracker/prepare-instance-ring-downscale`
- `GET /usage-tracker/partitions`
- `GET /usage-tracker/partitions/{partition}`
- `GET/POST /usage-tracker/instance-ring`
- `GET/POST /usage-tracker/partition-ring`

### gRPC Services & Clients
- usagetrackerpb.UsageTracker: TrackSeriesBatch, GetUsersCloseToLimit

### Storage, Ring, Wire & Cache Formats
- Usage tracker instance ring & partition ring KV
- Local/bucket snapshot persistence (`tracker_store_snapshot.go`)
- Compact tenant-shard v2 open-addressed hash map (`pkg/usagetracker/tenantshard/v2`)

### CLI, Config & Docker Image Parity
- `mimir -target=usage-tracker` with all `-usage-tracker.*` flags strongly typed in `mimir-config`

### 3-Tier Differential Conformance Plan
- Tier 1 (`tests/go-oracle`): `tenantshard` v2 hash map & minute clock window math, snapshot wire format, partition assignment
- Tier 2 (Twin-process): `go-mimir -target=usage-tracker` vs `mimir-rs -target=usage-tracker` handling `TrackSeriesBatch` & `GetUsersCloseToLimit`, `/ready` (`UsageTracker.CheckReady`), partition HTTP pages, and `/metrics`
- Tier 3 (Mixed cluster): Go Distributor -> Rust Usage-Tracker AND Rust Distributor -> Go Usage-Tracker

## Performance Plan (P2: Performance)

- Cache-line-aligned open-addressed `tenantshard` table with SIMD/SwissTable probing (zero GC pressure vs Go `map_nonsimd.go`), minimal RSS per tracked series hash

## Work Tracks & Coordination

| Track | Scope | Status | Subagent / VM | Branch / Commit |
|-------|-------|--------|---------------|-----------------|
| UT-1 | Typed `UsageTrackerConfig` in `mimir-config` + `usagetrackerpb` in `mimir-proto` | TODO | - | - |
| UT-2 | Port `pkg/usagetracker/**` (63 tests) into `crates/mimir-usagetracker` | DONE | `w1-ut` (retired) | `w1-ut` @ `10f8691` |
| UT-3 | Port `UsageTracker`, instance/partition rings, `partition_handler`, `usagetrackerclient`, `debug_http`, gRPC service, wire into `mimir-cmd` + `CheckReady` in `/ready` | TODO | - | - |
| UT-4 | 100% upstream test parity (63/63 tests) + Tier 1/2/3 conformance | TODO | - | - |

## Upstream Test Parity Checklist (Target: 63 / 63, 0 `#[ignore]`)

Every ported test MUST carry `// Upstream: <rel_path>::<TestName>` and be enforced by `./scripts/verify-test-parity.sh`.

| Upstream Test File | Total `Test*` | Ported | Status |
|--------------------|----------------|--------|--------|
| `pkg/usagetracker/clock/minutes_test.go` | 1 | 1 | DONE |
| `pkg/usagetracker/debug_http_test.go` | 2 | 2 | DONE |
| `pkg/usagetracker/partition_handler_test.go` | 1 | 1 | DONE |
| `pkg/usagetracker/tenant_validation_test.go` | 4 | 4 | DONE |
| `pkg/usagetracker/tenantshard/tenantshard_test.go` | 4 | 4 | DONE |
| `pkg/usagetracker/tenantshard/v2/map_nonsimd_test.go` | 3 | 3 | DONE |
| `pkg/usagetracker/tenantshard/v2/map_test.go` | 10 | 10 | DONE |
| `pkg/usagetracker/tracker_store_snapshot_test.go` | 8 | 8 | DONE |
| `pkg/usagetracker/tracker_store_test.go` | 14 | 14 | DONE |
| `pkg/usagetracker/tracker_test.go` | 10 | 10 | DONE |
| `pkg/usagetracker/usagetrackerclient/client_test.go` | 6 | 6 | DONE |

## Running Log & Decisions

- **Init:** Created per-app tracking doc from exact `.ref/mimir` audit (`06de3ebd`).
- **Wave 1 (`10f8691`):** Ported `crates/mimir-usagetracker` (all 16 src files, 63/63 exact upstream test marker match, 64 passing, 0 `#[ignore]`, 0 clippy warnings). Retired `w1-ut` & `vm-w1-ut`. Remaining: unify `usagetrackerpb` import with `mimir-proto`, wire into `mimir-cmd` + `/ready` `CheckReady`, twin-process conformance.
