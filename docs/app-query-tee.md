# Query Tee (`cmd/query-tee` + `tools/querytee` + `Dockerfile.query-tee`)

- **Status:** PORTED & VERIFIED (branch `w0-qtee` @ `da91f60`, pending Wave 0 integration)
- **Wave:** Wave 0/1 (Auxiliary Binaries - Quick Win)
- **Rust Crate(s):** `crates/mimir-query-tee`
- **Upstream Reference:** `grafana/mimir` `v3.2.5` @ `06de3ebd` (`.ref/mimir`)
- **Upstream Scope:** 7 Go source files (2166 LOC), 6 Go test files (**33 `Test*` functions**)
- **Priority Order:** **CONFORMANCE > PERFORMANCE > THE REST**

## Dependencies

- **Requires:** Existing `mimir-common`, `mimir-config`, `mimir-cmd` server + `pkg/util/instrumentation`
- **Unblocks:** 100% parity across all upstream Mimir binaries & Docker images

## Module Graph Coverage

- Standalone binary `query-tee` (`cmd/query-tee`, `tools/querytee`)

## Compatibility Contract (P1: Conformance)

### HTTP Endpoints
- `GET/POST /api/v1/query` (with `SamplesComparator` + optional `AddMissingTimeParam`)
- `GET/POST /api/v1/query_range` (with `SamplesComparator`)
- `GET/POST /api/v1/query_exemplars`, `/api/v1/labels`, `/api/v1/label/{name}/values`, `/api/v1/series`, `/api/v1/metadata`, `/prometheus/config/v1/rules`, `/api/v1/alerts`, `POST /api/v1/read`, `/api/v1/format_query`, `/api/v1/search/{metric_names,label_names,label_values}`
- Pass-through streaming for unregistered routes (explicitly `/api/v1/cardinality/*` so multi-GB bodies are never buffered)
- Separate instrumentation server on `-server.metrics-port` (default `9900`) serving `/metrics` and `/debug/pprof/*`

### CLI, Config & Docker Image Parity
- Exact CLI flags from `.ref/mimir/cmd/query-tee/main.go` & `.ref/mimir/tools/querytee/proxy.go`
- Distroless multi-arch `Dockerfile.query-tee` (`ENTRYPOINT ["/query-tee"]`, matching `.ref/mimir/cmd/query-tee/Dockerfile`)

### 3-Tier Differential Conformance Plan
- Tier 2 (Twin-process): Go `query-tee` (`go build -mod=vendor ./cmd/query-tee`) vs Rust `query-tee` proxying identical requests to mock primary + secondary backends (matching, tolerance-matched, relative-error, mismatched, skip-recent, timeout, 5xx) -> diff returned responses and `/metrics`

## Performance Plan (P2: Performance)

- Async fanout with pooled HTTP connections and streaming body passthrough on non-compared routes

## Work Tracks & Coordination

| Track | Scope | Status | Subagent / VM | Branch / Commit |
|-------|-------|--------|---------------|-----------------|
| QT-1 | Port `cmd/query-tee` + `tools/querytee` + `pkg/util/instrumentation` + `Dockerfile.query-tee` + 100% upstream tests (33/33) + twin-process conformance | DONE | `w0-qtee` (retired) | `w0-qtee` @ `da91f60` |

## Upstream Test Parity Checklist (Target: 33 / 33, 0 `#[ignore]`)

Every ported test MUST carry `// Upstream: <rel_path>::<TestName>` and be enforced by `./scripts/verify-test-parity.sh`.

| Upstream Test File | Total `Test*` | Ported | Status |
|--------------------|----------------|--------|--------|
| `cmd/query-tee/main_test.go` | 2 | 2 | DONE |
| `tools/querytee/instant_query_transform_test.go` | 1 | 1 | DONE |
| `tools/querytee/proxy_backend_test.go` | 4 | 4 | DONE |
| `tools/querytee/proxy_endpoint_test.go` | 10 | 10 | DONE |
| `tools/querytee/proxy_test.go` | 11 | 11 | DONE |
| `tools/querytee/response_comparator_test.go` | 5 | 5 | DONE |

## Running Log & Decisions

- **Init:** Audited `cmd/query-tee` + `tools/querytee` (7 src files, 2166 LOC, 33 `Test*` functions).
- **Wave 0 (`da91f60`):** Ported `crates/mimir-query-tee` (7,723 LOC) + `Dockerfile.query-tee`. 33/33 exact upstream test marker parity, 0 `#[ignore]`, 0 `.unwrap()`/`.expect()` in `src/`, 0 clippy warnings, Go-vs-Rust twin-process differential test green. Retired `w0-qtee` & `vm-w0-qtee`.
