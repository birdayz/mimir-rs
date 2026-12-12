# Overrides Exporter (`-target=overrides-exporter`)

- **Status:** PORTED & VERIFIED (branch `w0-overrides` @ `1275064`, pending Wave 0 `mimir-cmd` wiring & twin-process diff)
- **Wave:** Wave 0/1 (Quick Win / Independent Target)
- **Rust Crate(s):** `crates/mimir-overrides-exporter`
- **Upstream Reference:** `grafana/mimir` `v3.2.5` @ `06de3ebd` (`.ref/mimir`)
- **Upstream Scope:** 2 Go source files (774 LOC), 2 Go test files (**17 `Test*` functions**), 0 scraped metric definitions
- **Priority Order:** **CONFORMANCE > PERFORMANCE > THE REST**

## Dependencies

- **Requires:** Existing `mimir-config` (`Overrides`, `LimitsConfig`), `mimir-ring` (Ring + Lifecycler)
- **Unblocks:** Helm `overrides-exporter` deployment in `k3d` e2e

## Module Graph Coverage (`pkg/mimir/modules.go`)

- `overrides-exporter`

## Compatibility Contract (P1: Conformance)

### HTTP Endpoints
- `GET/POST /overrides-exporter/ring`
- `GET /metrics (exports `cortex_overrides{user,limit_name}` + `cortex_overrides_last_reload_successful` etc.)`

### gRPC Services & Clients
- None

### Storage, Ring, Wire & Cache Formats
- Overrides-exporter ring KV (`collectors/overrides-exporter`) when ring enabled (single-instance leader election / sharding)

### CLI, Config & Docker Image Parity
- `mimir -target=overrides-exporter` with all `-overrides-exporter.*` flags strongly typed in `mimir-config`

### 3-Tier Differential Conformance Plan
- Tier 2 (Twin-process): `go-mimir -target=overrides-exporter` vs `mimir-rs -target=overrides-exporter` with identical runtime-config YAML overrides -> diff exact `/metrics` exposition lines (`cortex_overrides{...}`) and `/overrides-exporter/ring`

## Performance Plan (P2: Performance)

- Zero-allocation scrape collector walking `Overrides` snapshot directly

## Work Tracks & Coordination

| Track | Scope | Status | Subagent / VM | Branch / Commit |
|-------|-------|--------|---------------|-----------------|
| OE-1 | Port `pkg/util/validation/exporter` (`exporter.go`, `ring.go`) + typed `OverridesExporterConfig` (crate `mimir-overrides-exporter`) | DONE | `w0-overrides` (retired) | `w0-overrides` @ `1275064` |
| OE-2 | 100% upstream test parity (17/17 tests) + Tier 2 twin-process `/metrics` diff against `go-mimir` | TODO | - | - |

## Upstream Test Parity Checklist (Target: 17 / 17, 0 `#[ignore]`)

Every ported test MUST carry `// Upstream: <rel_path>::<TestName>` and be enforced by `./scripts/verify-test-parity.sh`.

| Upstream Test File | Total `Test*` | Ported | Status |
|--------------------|----------------|--------|--------|
| `pkg/util/validation/exporter/exporter_test.go` | 15 | 15 | DONE |
| `pkg/util/validation/exporter/ring_test.go` | 2 | 2 | DONE |

## Running Log & Decisions

- **Init:** Created per-app tracking doc from exact `.ref/mimir` audit (`06de3ebd`).
- **Wave 0 (`1275064`):** Ported `crates/mimir-overrides-exporter` (4,495 LOC, 17/17 exact upstream marker parity, 26 tests passing, 0 `#[ignore]`, 0 prod `.unwrap()`/`.expect()`, 0 clippy warnings). Retired `w0-overrides` & `vm-w0-overrides`.
