# Mimirtool CLI (`cmd/mimirtool` + `Dockerfile.mimirtool`)

- **Status:** NOT STARTED
- **Wave:** Wave 4 (Auxiliary Binaries)
- **Rust Crate(s):** `crates/mimirtool`
- **Upstream Reference:** `grafana/mimir` `v3.2.5` @ `06de3ebd` (`.ref/mimir`)
- **Upstream Scope:** 70 Go source files (14679 LOC), 35 Go test files (**106 `Test*` functions**), 9 scraped metric definitions
- **Priority Order:** **CONFORMANCE > PERFORMANCE > THE REST**

## Dependencies

- **Requires:** `mimir-promql` (PromQL analysis/lint/parse); `mimir-ruler` (rule formats); `mimir-alertmanager` (alert config validation); `mimir-storage` (bucket/blocks/indexheader); `mimir-tsdb`
- **Unblocks:** 100% parity across all upstream Mimir release artifacts & Docker images

## Module Graph Coverage (`pkg/mimir/modules.go`)

- `Standalone binary `mimirtool``

## Compatibility Contract (P1: Conformance)

### HTTP Endpoints
- `Client-only CLI (talks to Mimir Ruler, Alertmanager, Querier, Distributor, Compactor upload API, Grafana, Prometheus, S3/GCS/Azure/FS buckets)`

### gRPC Services & Clients
- None

### Storage, Ring, Wire & Cache Formats
- Reads/writes Prometheus/Mimir rule YAML files, Alertmanager configs, TSDB ULID blocks (`blocks copy/list/mark/split/undelete`, `backfill`), `bucket-index.json.gz`, runtime-config YAML, partition ring KV

### CLI, Config & Docker Image Parity
- Exact `kingpin` CLI subcommand tree, flags, env vars (`MIMIR_ADDRESS`, `MIMIR_TENANT_ID`, `MIMIR_API_KEY`, etc.), exit codes, JSON/YAML/table stdout formatting
- Distroless multi-arch `Dockerfile.mimirtool` (`ENTRYPOINT ["/bin/mimirtool"]`, matching `.ref/mimir/cmd/mimirtool/Dockerfile`)

### 3-Tier Differential Conformance Plan
- Tier 2 (Twin-CLI): build Go `mimirtool` (`go build -mod=vendor ./cmd/mimirtool`) and Rust `mimirtool`; run identical subcommands (`rules`, `alertmanager`, `analyze`, `backfill`, `blocks`, `promql`, `remote-read`, `runtimeconfig`, `partition-ring`, `version`) and diff stdout, exit codes, and side effects

## Performance Plan (P2: Performance)

- Parallel block verification/splitting/analysis with streaming TSDB readers

## Work Tracks & Coordination

| Track | Scope | Status | Subagent / VM | Branch / Commit |
|-------|-------|--------|---------------|-----------------|
| MT-1 | CLI parser (`kingpin`-compatible flags/env/subcommands) + `client` (`rules`, `alerts`, `backfill`, `sigv4`) + `config`, `log`, `printer`, `version`, `util` | TODO | - | - |
| MT-2 | Port `rules` (`rwrulefmt`, lint/check/sync/diff/load/delete/print) + `alerts` commands | TODO | - | - |
| MT-3 | Port `analyze` (`grafana`, `prometheus`, `ruler`, `dashboards`, `rulefiles`) + `backfill` (`verify/*`) + `blocks` (`copy`, `list`, `mark`, `split`, `undelete`) + `bucket_validation`, `loadgen`, `migrate`, `partition_ring`, `promql`, `push_gateway`, `remote_read`, `runtimeconfig`, `access_control`/`minisdk` | TODO | - | - |
| MT-4 | `Dockerfile.mimirtool` + 100% upstream test parity (106/106 tests) + Go-vs-Rust twin-CLI conformance | TODO | - | - |

## Upstream Test Parity Checklist (Target: 106 / 106, 0 `#[ignore]`)

Every ported test MUST carry `// Upstream: <rel_path>::<TestName>` and be enforced by `./scripts/verify-test-parity.sh`.

| Upstream Test File | Total `Test*` | Ported | Status |
|--------------------|----------------|--------|--------|
| `pkg/mimirtool/analyze/grafana_test.go` | 1 | 0 | TODO |
| `pkg/mimirtool/backfill/verify/duplicateday_test.go` | 1 | 0 | TODO |
| `pkg/mimirtool/backfill/verify/metacheck_test.go` | 6 | 0 | TODO |
| `pkg/mimirtool/backfill/verify/overlappingblock_test.go` | 1 | 0 | TODO |
| `pkg/mimirtool/backfill/verify/singleutcday_test.go` | 1 | 0 | TODO |
| `pkg/mimirtool/backfill/verify/verify_test.go` | 7 | 0 | TODO |
| `pkg/mimirtool/backfill/verify/wellformed_test.go` | 4 | 0 | TODO |
| `pkg/mimirtool/client/backfill_test.go` | 3 | 0 | TODO |
| `pkg/mimirtool/client/client_test.go` | 4 | 0 | TODO |
| `pkg/mimirtool/client/rules_test.go` | 1 | 0 | TODO |
| `pkg/mimirtool/commands/alerts_test.go` | 4 | 0 | TODO |
| `pkg/mimirtool/commands/analyse_grafana_test.go` | 1 | 0 | TODO |
| `pkg/mimirtool/commands/analyse_rulefiles_test.go` | 1 | 0 | TODO |
| `pkg/mimirtool/commands/analyse_rules_test.go` | 1 | 0 | TODO |
| `pkg/mimirtool/commands/analyse_test.go` | 1 | 0 | TODO |
| `pkg/mimirtool/commands/backfill_test.go` | 1 | 0 | TODO |
| `pkg/mimirtool/commands/blocks/mark/mark_test.go` | 5 | 0 | TODO |
| `pkg/mimirtool/commands/blocks/split/split_test.go` | 2 | 0 | TODO |
| `pkg/mimirtool/commands/blocks/undelete/undelete_test.go` | 9 | 0 | TODO |
| `pkg/mimirtool/commands/env_var_test.go` | 1 | 0 | TODO |
| `pkg/mimirtool/commands/migrate_test.go` | 1 | 0 | TODO |
| `pkg/mimirtool/commands/partition_ring_test.go` | 6 | 0 | TODO |
| `pkg/mimirtool/commands/remote_read_test.go` | 4 | 0 | TODO |
| `pkg/mimirtool/commands/rules_test.go` | 4 | 0 | TODO |
| `pkg/mimirtool/commands/runtimeconfig_test.go` | 1 | 0 | TODO |
| `pkg/mimirtool/commands/template_render_test.go` | 1 | 0 | TODO |
| `pkg/mimirtool/commands/validate_test.go` | 1 | 0 | TODO |
| `pkg/mimirtool/config/convert_test.go` | 11 | 0 | TODO |
| `pkg/mimirtool/config/inspect_test.go` | 8 | 0 | TODO |
| `pkg/mimirtool/minisdk/client_test.go` | 5 | 0 | TODO |
| `pkg/mimirtool/minisdk/panel_test.go` | 1 | 0 | TODO |
| `pkg/mimirtool/printer/printer_test.go` | 1 | 0 | TODO |
| `pkg/mimirtool/rules/compare_test.go` | 3 | 0 | TODO |
| `pkg/mimirtool/rules/parser_test.go` | 1 | 0 | TODO |
| `pkg/mimirtool/rules/rules_test.go` | 3 | 0 | TODO |

## Running Log & Decisions

- **Init:** Created per-app tracking doc from exact `.ref/mimir` audit (`06de3ebd`).
