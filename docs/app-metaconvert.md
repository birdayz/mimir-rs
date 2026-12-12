# Metaconvert (`cmd/metaconvert` + `Dockerfile.metaconvert`)

- **Status:** PORTED & VERIFIED (branch `w0-meta` @ `ad0beae`, pending Wave 0 integration)
- **Wave:** Wave 0/1 (Auxiliary Binaries - Quick Win)
- **Rust Crate(s):** `crates/mimir-metaconvert`
- **Upstream Reference:** `grafana/mimir` `v3.2.5` @ `06de3ebd` (`.ref/mimir`)
- **Upstream Scope:** 1 Go source files (160 LOC), 1 Go test files (**2 `Test*` functions**), 0 scraped metric definitions
- **Priority Order:** **CONFORMANCE > PERFORMANCE > THE REST**

## Dependencies

- **Requires:** Existing `mimir-storage` (BucketClient + BlockMeta)
- **Unblocks:** 100% parity across all upstream Mimir binaries & Docker images

## Module Graph Coverage (`pkg/mimir/modules.go`)

- `Standalone binary `metaconvert``

## Compatibility Contract (P1: Conformance)

### HTTP Endpoints
- None

### gRPC Services & Clients
- None

### Storage, Ring, Wire & Cache Formats
- Reads/converts Thanos/Cortex/Mimir `meta.json` blocks in object storage buckets

### CLI, Config & Docker Image Parity
- Exact CLI flags from `.ref/mimir/cmd/metaconvert/main.go`
- Distroless multi-arch `Dockerfile.metaconvert` (`ENTRYPOINT ["/metaconvert"]`, matching `.ref/mimir/cmd/metaconvert/Dockerfile`)

### 3-Tier Differential Conformance Plan
- Tier 2 (Twin-CLI): Go `metaconvert` vs Rust `metaconvert` over identical test buckets -> byte-for-byte `meta.json` output diff

## Performance Plan (P2: Performance)

- Parallel async object-store scan & conversion

## Work Tracks & Coordination

| Track | Scope | Status | Subagent / VM | Branch / Commit |
|-------|-------|--------|---------------|-----------------|
| MC-1 | Port `cmd/metaconvert` + `Dockerfile.metaconvert` + 100% upstream tests (2/2) + twin-CLI conformance | DONE | `w0-meta` (retired) | `w0-meta` @ `ad0beae` |

## Upstream Test Parity Checklist (Target: 2 / 2, 0 `#[ignore]`)

Every ported test MUST carry `// Upstream: <rel_path>::<TestName>` and be enforced by `./scripts/verify-test-parity.sh`.

| Upstream Test File | Total `Test*` | Ported | Status |
|--------------------|----------------|--------|--------|
| `cmd/metaconvert/main_test.go` | 2 | 2 | DONE |

## Running Log & Decisions

- **Init:** Created per-app tracking doc from exact `.ref/mimir` audit (`06de3ebd`).
- **Wave 0 (`ad0beae`):** Ported `crates/mimir-metaconvert` + `Dockerfile.metaconvert`. 2/2 exact upstream test marker parity, byte-identical `meta.json` SHA-256 and exact log/exit/stderr parity vs Go `metaconvert` in twin-CLI tests, 0 clippy warnings. Retired `w0-meta` & `vm-w0-meta`. (Docker build verification queued for Wave 0/5 integration with bounded `BUILD_JOBS`.)
