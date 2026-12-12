# Alertmanager (`-target=alertmanager`)

- **Status:** PORTED & VERIFIED (branch `w1-am` @ `1f9a140`, pending integration & `mimir-cmd` wiring + twin-process conformance)
- **Wave:** Wave 3 (Alerting & Notification Delivery)
- **Rust Crate(s):** `crates/mimir-alertmanager`
- **Upstream Reference:** `grafana/mimir` `v3.2.5` @ `06de3ebd` (`.ref/mimir`)
- **Upstream Scope:** 26 Go source files (6232 LOC), 18 Go test files (**73 `Test*` functions**), 28 scraped metric definitions
- **Priority Order:** **CONFORMANCE > PERFORMANCE > THE REST**

## Dependencies

- **Requires:** T0-A (`alertmanagerpb`, `alertspb`); Existing `mimir-storage` (BucketClient), `mimir-ring` (ring + memberlist gossip), `mimir-config`
- **Unblocks:** `all`; Full-stack alerting e2e

## Module Graph Coverage (`pkg/mimir/modules.go`)

- `alertmanager`

## Compatibility Contract (P1: Conformance)

### HTTP Endpoints
- `GET /multitenant_alertmanager/status`
- `GET /multitenant_alertmanager/configs`
- `GET/POST /multitenant_alertmanager/ring`
- `POST /multitenant_alertmanager/delete_tenant_config`
- `GET /api/v1/alerts, POST /api/v1/alerts, DELETE /api/v1/alerts (Mimir multi-tenant config API)`
- `GET /alertmanager/api/v1/status/buildinfo`
- `ALL /alertmanager/* (Alertmanager HTTP API v2: /api/v2/alerts, /api/v2/alerts/groups, /api/v2/silences, /api/v2/silence/{id}, /api/v2/receivers, /api/v2/status, plus UI assets)`

### gRPC Services & Clients
- alertmanagerpb.Alertmanager: HandleRequest (HTTP-over-gRPC forwarding for sharded tenants)

### Storage, Ring, Wire & Cache Formats
- Alertmanager tenant config store (`alertstore/bucketclient` & `alertstore/local`, `alertspb.AlertConfigDesc` protobuf at `alerts/<user>`)
- Alertmanager state persistence (`alertmanager_state/<user>`, protobuf `alertspb.FullStateDesc` containing nflog + silences snapshots) -- byte-identical to Go
- Alertmanager sharding ring KV (`collectors/alertmanager`) & state replication over `memberlist` KV/gossip
- Full Prometheus Alertmanager YAML config schema, Go `text/template` & `html/template` notification templates, inhibition rules, silence regex matchers (UTF-8 & classic), and receiver integrations

### CLI, Config & Docker Image Parity
- `mimir -target=alertmanager` with all `-alertmanager.*` and `-alertmanager-storage.*` flags strongly typed in `mimir-config`

### 3-Tier Differential Conformance Plan
- Tier 1 (`tests/go-oracle`): `alertspb` config & full-state protobuf parity; Alertmanager route matching, grouping, inhibition, silence matching, `merger` v2 API response merging (`v2_alerts`, `v2_alert_groups`, `v2_silences`, `v2_silence_id`), template rendering
- Tier 2 (Twin-process): `go-mimir -target=alertmanager` vs `mimir-rs -target=alertmanager` receiving alert pushes, creating/expiring silences, inhibiting alerts, dispatching to mock webhook/SMTP/Slack receivers, persisting & reloading state -> diff API v2 JSON, webhook payloads, persisted state, and `/metrics`
- Tier 3 (Mixed cluster): mixed Go+Rust Alertmanager sharding ring forwarding `HandleRequest` gRPC + replicating silence/nflog state + loading configs written by `mimirtool`

## Performance Plan (P2: Performance)

- Compact per-tenant Alertmanager instances with lazy template compilation and zero-copy state snapshot replication

## Work Tracks & Coordination

| Track | Scope | Status | Subagent / VM | Branch / Commit |
|-------|-------|--------|---------------|-----------------|
| AM-1 | Typed `AlertmanagerConfig` & `AlertstoreConfig` in `mimir-config` + `alertmanagerpb`/`alertspb` in `mimir-proto` | TODO | - | - |
| AM-2 | Port `pkg/alertmanager/**` (73 tests) + Prometheus Alertmanager core engine into `crates/mimir-alertmanager` | DONE | `w1-am` (retired) | `w1-am` @ `1f9a140` |
| AM-3 | Port Prometheus Alertmanager core engine (alert provider, silence store, nflog, routing tree, dispatcher, inhibitor, Go template renderer, API v2 endpoints + embedded UI, webhook/email/slack/pagerduty/opsgenie/etc. receivers) | TODO | - | - |
| AM-4 | Port `MultitenantAlertmanager`, ring sharding, `distributor` (gRPC forwarding + quorum fanout), `state_persister`, `state_replication`, `rate_limited_notifier`, HTTP config/status APIs, metrics, wire into `mimir-cmd` | TODO | - | - |
| AM-5 | 100% upstream test parity (73/73 Mimir tests + Alertmanager core tests) + Tier 1/2/3 conformance | TODO | - | - |

## Upstream Test Parity Checklist (Target: 73 / 73, 0 `#[ignore]`)

Every ported test MUST carry `// Upstream: <rel_path>::<TestName>` and be enforced by `./scripts/verify-test-parity.sh`.

| Upstream Test File | Total `Test*` | Ported | Status |
|--------------------|----------------|--------|--------|
| `pkg/alertmanager/alertmanager_config_test.go` | 1 | 1 | DONE |
| `pkg/alertmanager/alertmanager_http_test.go` | 1 | 1 | DONE |
| `pkg/alertmanager/alertmanager_metrics_test.go` | 2 | 2 | DONE |
| `pkg/alertmanager/alertmanager_ring_test.go` | 1 | 1 | DONE |
| `pkg/alertmanager/alertmanager_template_test.go` | 2 | 2 | DONE |
| `pkg/alertmanager/alertmanager_test.go` | 9 | 9 | DONE |
| `pkg/alertmanager/alertstore/local/store_test.go` | 4 | 4 | DONE |
| `pkg/alertmanager/alertstore/store_test.go` | 5 | 5 | DONE |
| `pkg/alertmanager/api_test.go` | 4 | 4 | DONE |
| `pkg/alertmanager/distributor_test.go` | 1 | 1 | DONE |
| `pkg/alertmanager/merger/v2_alert_groups_test.go` | 2 | 2 | DONE |
| `pkg/alertmanager/merger/v2_alerts_test.go` | 2 | 2 | DONE |
| `pkg/alertmanager/merger/v2_silence_id_test.go` | 2 | 2 | DONE |
| `pkg/alertmanager/merger/v2_silences_test.go` | 2 | 2 | DONE |
| `pkg/alertmanager/multitenant_test.go` | 27 | 27 | DONE |
| `pkg/alertmanager/rate_limited_notifier_test.go` | 1 | 1 | DONE |
| `pkg/alertmanager/state_persister_test.go` | 2 | 2 | DONE |
| `pkg/alertmanager/state_replication_test.go` | 5 | 5 | DONE |

## Running Log & Decisions

- **Init:** Created per-app tracking doc from exact `.ref/mimir` audit (`06de3ebd`).
- **Wave 1 (`1f9a140`):** Ported `crates/mimir-alertmanager` (51 files, 73/73 exact upstream Mimir marker parity + embedded Prometheus Alertmanager core, 136 tests passing, 0 `#[ignore]`, 0 prod `.unwrap()`, 0 clippy warnings). Retired `w1-am` & `vm-w1-am`. Remaining: unify `alertmanagerpb`/`alertspb` with `mimir-proto`, wire into `mimir-cmd`, Tier 2/3 twin-process & mixed-cluster conformance.
