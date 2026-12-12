# Ruler (`-target=ruler`)

- **Status:** NOT STARTED
- **Wave:** Wave 3 (Rules & Alert Generation)
- **Rust Crate(s):** `crates/mimir-ruler`
- **Upstream Reference:** `grafana/mimir` `v3.2.5` @ `06de3ebd` (`.ref/mimir`)
- **Upstream Scope:** 31 Go source files (12653 LOC), 24 Go test files (**128 `Test*` functions**), 22 scraped metric definitions
- **Priority Order:** **CONFORMANCE > PERFORMANCE > THE REST**

## Dependencies

- **Requires:** T0-A (`ruler.proto`, `rulespb/rules.proto`); D-5 (`distributor-service` / remote-write client); Q-4 (`querier` / `mimir-promql` engine); Existing `mimir-storage` (BucketClient), `mimir-ring`
- **Unblocks:** `all`; End-to-end Alerting (Ruler -> Alertmanager)

## Module Graph Coverage (`pkg/mimir/modules.go`)

- `ruler`
- `ruler-storage`
- `ruler-distributor-client`

## Compatibility Contract (P1: Conformance)

### HTTP Endpoints
- `GET/POST /ruler/ring`
- `POST /ruler/delete_tenant_config`
- `GET /ruler/rule_groups`
- `GET /ruler/tenants`
- `GET /ruler/tenant/{tenant}/rule_groups`
- `GET /prometheus/api/v1/rules`
- `GET /prometheus/api/v1/alerts`
- `GET /prometheus/api/v1/status/buildinfo`
- `GET /prometheus/config/v1/rules`
- `GET/POST/DELETE /prometheus/config/v1/rules/{namespace}`
- `GET/DELETE /prometheus/config/v1/rules/{namespace}/{groupName}`

### gRPC Services & Clients
- ruler.Ruler: Rules

### Storage, Ring, Wire & Cache Formats
- Rule store object layout in bucket (`rules/<user>/<base64-ns>/<base64-group>` protobuf `rulespb.RuleGroupDesc`) + local filesystem rule store (`pkg/ruler/rulestore/{bucketclient,local}`) -- byte-identical so Go & Rust rulers share the exact same rule storage bucket
- Ruler ring KV (`collectors/ruler`) with shuffle-sharding & evaluation state sync
- Prometheus Alertmanager notifier v2 HTTP push (`POST /api/v2/alerts`) + optional DNS/static Alertmanager discovery

### CLI, Config & Docker Image Parity
- `mimir -target=ruler` with all `-ruler.*` and `-ruler-storage.*` flags strongly typed in `mimir-config`

### 3-Tier Differential Conformance Plan
- Tier 1 (`tests/go-oracle`): `rulespb.RuleGroupDesc` serialization, bucket key base64/URL escaping, rule YAML parsing & validation, rule evaluation (recording + alerting `for`/`keep_firing_for`/templates/annotations/labels), namespace protection
- Tier 2 (Twin-process): `go-mimir -target=ruler` vs `mimir-rs -target=ruler` running CRUD on `/prometheus/config/v1/rules`, evaluating recording & alerting rules against identical data, verifying written series, fired alerts, `/prometheus/api/v1/rules`, `/prometheus/api/v1/alerts`, and `/metrics`
- Tier 3 (Mixed cluster): Rust Ruler reading rules written by Go Ruler/mimirtool, querying Go Query-Frontend/Querier, writing to Go Distributor, notifying Go Alertmanager (and reverse)

## Performance Plan (P2: Performance)

- Zero-alloc rule evaluation scheduling + shared `mimir-promql` engine + batched async remote-write / distributor push

## Work Tracks & Coordination

| Track | Scope | Status | Subagent / VM | Branch / Commit |
|-------|-------|--------|---------------|-----------------|
| R-1 | Typed `RulerConfig` & `RulerStorageConfig` in `mimir-config` + `ruler.proto`/`rulespb` in `mimir-proto` | TODO | - | - |
| R-2 | Port `pkg/ruler/rulestore` (`bucketclient` + `local`) + `rulespb/compat` + `mapper` + `namespace_protection` | TODO | - | - |
| R-3 | Port Prometheus `rules` manager/group/recording/alerting evaluation engine + Go text/template alert annotation/label rendering + `notifier` (Alertmanager client + service discovery) | TODO | - | - |
| R-4 | Port `Ruler`, `ruler_ring`, `ruler_sync_queue`, `remotequerier`, `distributor_client`, `tenant_federation`, `rule_concurrency`, `rule_query_consistency`, gRPC `Rules`, HTTP API (`/prometheus/api/v1/{rules,alerts}`, `/prometheus/config/v1/rules/*`, `/ruler/*`), wire into `mimir-cmd` | TODO | - | - |
| R-5 | 100% upstream test parity (128/128 Mimir tests + Prometheus rules tests) + Tier 1/2/3 conformance | TODO | - | - |

## Upstream Test Parity Checklist (Target: 128 / 128, 0 `#[ignore]`)

Every ported test MUST carry `// Upstream: <rel_path>::<TestName>` and be enforced by `./scripts/verify-test-parity.sh`.

| Upstream Test File | Total `Test*` | Ported | Status |
|--------------------|----------------|--------|--------|
| `pkg/ruler/api_test.go` | 17 | 0 | TODO |
| `pkg/ruler/client_pool_test.go` | 2 | 0 | TODO |
| `pkg/ruler/compat_test.go` | 15 | 0 | TODO |
| `pkg/ruler/distributor_client_test.go` | 6 | 0 | TODO |
| `pkg/ruler/lifecycle_test.go` | 2 | 0 | TODO |
| `pkg/ruler/manager_metrics_test.go` | 2 | 0 | TODO |
| `pkg/ruler/manager_test.go` | 5 | 0 | TODO |
| `pkg/ruler/mapper_test.go` | 8 | 0 | TODO |
| `pkg/ruler/namespace_protection_test.go` | 4 | 0 | TODO |
| `pkg/ruler/notifier/notifier_config_test.go` | 1 | 0 | TODO |
| `pkg/ruler/notifier_test.go` | 2 | 0 | TODO |
| `pkg/ruler/remotequerier_decoder_test.go` | 1 | 0 | TODO |
| `pkg/ruler/remotequerier_test.go` | 11 | 0 | TODO |
| `pkg/ruler/rule_concurrency_test.go` | 4 | 0 | TODO |
| `pkg/ruler/rule_detail_headers_test.go` | 3 | 0 | TODO |
| `pkg/ruler/rule_query_consistency_test.go` | 3 | 0 | TODO |
| `pkg/ruler/ruler_sync_queue_test.go` | 4 | 0 | TODO |
| `pkg/ruler/ruler_test.go` | 22 | 0 | TODO |
| `pkg/ruler/rulespb/compat_test.go` | 4 | 0 | TODO |
| `pkg/ruler/rulestore/bucketclient/bucket_client_test.go` | 7 | 0 | TODO |
| `pkg/ruler/rulestore/config_test.go` | 1 | 0 | TODO |
| `pkg/ruler/rulestore/local/local_test.go` | 1 | 0 | TODO |
| `pkg/ruler/service_discovery_test.go` | 2 | 0 | TODO |
| `pkg/ruler/tenant_federation_test.go` | 1 | 0 | TODO |

## Running Log & Decisions

- **Init:** Created per-app tracking doc from exact `.ref/mimir` audit (`06de3ebd`).
