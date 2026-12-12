# Continuous Test (`-target=continuous-test`)

- **Status:** PORTED & VERIFIED (branch `w0-ctest` @ `70231f7`, pending Wave 0 `mimir-cmd` wiring & twin-process test)
- **Wave:** Wave 0/1 (Quick Win / Independent Target)
- **Rust Crate(s):** `crates/mimir-continuoustest`
- **Upstream Reference:** `grafana/mimir` `v3.2.5` @ `06de3ebd` (`.ref/mimir`)
- **Upstream Scope:** 12 Go source files (3133 LOC), 6 Go test files (**30 `Test*` functions**), 24 scraped metric definitions
- **Priority Order:** **CONFORMANCE > PERFORMANCE > THE REST**

## Dependencies

- **Requires:** Existing `mimir-proto` (RW1/RW2/Snappy), `mimir-storage` (Kafka record), `mimir-config`
- **Unblocks:** Synthetic live cluster conformance verification

## Module Graph Coverage (`pkg/mimir/modules.go`)

- `continuous-test`

## Compatibility Contract (P1: Conformance)

### HTTP Endpoints
- None

### gRPC Services & Clients
- None

### Storage, Ring, Wire & Cache Formats
- HTTP client pushing Prometheus RW1, RW2, and OTLP synthetic series + OOO samples, and querying `/prometheus/api/v1/query` & `/query_range` to verify exact read-back values

### CLI, Config & Docker Image Parity
- `mimir -target=continuous-test` with all `-continuous-test.*` flags strongly typed in `mimir-config`

### 3-Tier Differential Conformance Plan
- Tier 2 (Twin-process): `go-mimir -target=continuous-test` vs `mimir-rs -target=continuous-test` running against a live Mimir instance -> diff synthetic write payloads, query checks, and `mimir_continuous_test_*` metrics

## Performance Plan (P2: Performance)

- Lightweight async Tokio ticker tasks using reusable HTTP keep-alive client and pooled Snappy buffers

## Work Tracks & Coordination

| Track | Scope | Status | Subagent / VM | Branch / Commit |
|-------|-------|--------|---------------|-----------------|
| CT-1 | Port `pkg/continuoustest/*` (all 12 files, 30 tests) into `crates/mimir-continuoustest` | DONE | `w0-ctest` (retired) | `w0-ctest` @ `70231f7` |
| CT-2 | 100% upstream test parity (30/30 tests) + Tier 2 twin-process conformance | TODO | - | - |

## Upstream Test Parity Checklist (Target: 30 / 30, 0 `#[ignore]`)

Every ported test MUST carry `// Upstream: <rel_path>::<TestName>` and be enforced by `./scripts/verify-test-parity.sh`.

| Upstream Test File | Total `Test*` | Ported | Status |
|--------------------|----------------|--------|--------|
| `pkg/continuoustest/client_test.go` | 6 | 6 | DONE |
| `pkg/continuoustest/ingest_storage_record_test.go` | 5 | 5 | DONE |
| `pkg/continuoustest/manager_test.go` | 2 | 2 | DONE |
| `pkg/continuoustest/util_test.go` | 9 | 9 | DONE |
| `pkg/continuoustest/write_read_ooo_test.go` | 4 | 4 | DONE |
| `pkg/continuoustest/write_read_series_test.go` | 4 | 4 | DONE |

## Running Log & Decisions

- **Init:** Created per-app tracking doc from exact `.ref/mimir` audit (`06de3ebd`).
- **Wave 0 (`70231f7`):** Ported `crates/mimir-continuoustest` (all 12 upstream Go files, 30/30 exact upstream test marker match, 35 tests passing, 0 `#[ignore]`, 0 clippy warnings). Retired `w0-ctest` & `vm-w0-ctest`. Remaining: wire into `mimir-cmd` + twin-process test in Wave 0 integration.
