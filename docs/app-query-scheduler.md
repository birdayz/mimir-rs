# Query Scheduler (`-target=query-scheduler`) & Multi-Tenant Fair Queue (`pkg/queue`)

- **Status:** IN PROGRESS (QS-1 `pkg/queue` 65/65 DONE in `w0-common`; ready for QS-2..QS-4 `crates/mimir-scheduler` in Wave 2)
- **Wave:** Wave 1 (Query Path Infrastructure)
- **Rust Crate(s):** `crates/mimir-scheduler (+ shared queue module in crates/mimir-common or crates/mimir-scheduler)`
- **Upstream Reference:** `grafana/mimir` `v3.2.5` @ `06de3ebd` (`.ref/mimir`)
- **Upstream Scope:** 19 Go source files (8683 LOC), 14 Go test files (**126 `Test*` functions**), 17 scraped metric definitions
- **Priority Order:** **CONFORMANCE > PERFORMANCE > THE REST**

## Dependencies

- **Requires:** T0-A (`schedulerpb`); Existing `mimir-ring` (ring + DNS discovery), `mimir-common`, `mimir-config`
- **Unblocks:** `query-frontend` (dispatch to scheduler); `querier` (worker loop to scheduler); `all`

## Module Graph Coverage (`pkg/mimir/modules.go`)

- `query-scheduler`

## Compatibility Contract (P1: Conformance)

### HTTP Endpoints
- `GET/POST /query-scheduler/ring`

### gRPC Services & Clients
- schedulerpb.SchedulerForFrontend: FrontendLoop (bidirectional streaming)
- schedulerpb.SchedulerForQuerier: QuerierLoop (bidirectional streaming)

### Storage, Ring, Wire & Cache Formats
- Query scheduler ring KV (`collectors/query-scheduler`) when ring discovery is enabled
- DNS service discovery (`dnssrv+` / `dns+`) via `mimir-ring::dns`

### CLI, Config & Docker Image Parity
- `mimir -target=query-scheduler` with all `-query-scheduler.*` flags strongly typed in `mimir-config`

### 3-Tier Differential Conformance Plan
- Tier 1 (`tests/go-oracle`): `pkg/queue` tree queuing algorithms (round-robin, tenant-consumer, consumer-worker-queue priority, shuffle-sharding consumer shards, reservation & max-queue-length) parity
- Tier 2 (Twin-process): `go-mimir -target=query-scheduler` vs `mimir-rs -target=query-scheduler` under identical frontend/querier streams, cancellations, tenant queue limits (429), shuffle-sharding, and `/metrics`
- Tier 3 (Mixed cluster): Go Query-Frontend -> Rust Query-Scheduler -> Go Queriers AND Rust Query-Frontend -> Go Query-Scheduler -> Rust Queriers

## Performance Plan (P2: Performance)

- Lock-minimized async queue broker with zero-copy `httpgrpc.HTTPRequest` passthrough (no decode/re-encode of query bodies)
- O(log N) fair scheduling tree with bounded memory and zero per-request heap churn on hot dispatch loops

## Work Tracks & Coordination

| Track | Scope | Status | Subagent / VM | Branch / Commit |
|-------|-------|--------|---------------|-----------------|
| QS-1 | Port `pkg/queue` & `pkg/queue/tree` (all 65 upstream tests) into `mimir-common::queue` | DONE | `w0-common` (retired) | `w0-common` @ `fbf7070` |
| QS-2 | Typed `QuerySchedulerConfig` in `mimir-config` + `schedulerpb` in `mimir-proto` | TODO | - | - |
| QS-3 | Core `Scheduler`, `SchedulerQueue`, `SchedulerRequest`, `QueryComponentUtilization`, `schedulerdiscovery` (ring + DNS), gRPC `FrontendLoop` & `QuerierLoop`, `/query-scheduler/ring`, metrics, wire into `mimir-cmd` | TODO | - | - |
| QS-4 | 100% upstream test parity (126/126 tests) + Tier 1/2/3 conformance | TODO | - | - |

## Upstream Test Parity Checklist (Target: 126 / 126, 0 `#[ignore]`)

Every ported test MUST carry `// Upstream: <rel_path>::<TestName>` and be enforced by `./scripts/verify-test-parity.sh`.

| Upstream Test File | Total `Test*` | Ported | Status |
|--------------------|----------------|--------|--------|
| `pkg/queue/consumer_connections_test.go` | 2 | 2 | DONE |
| `pkg/queue/max_queue_length_test.go` | 5 | 5 | DONE |
| `pkg/queue/multi_queuing_algorithm_tree_queue_benchmark_test.go` | 2 | 2 | DONE |
| `pkg/queue/queue_broker_test.go` | 15 | 15 | DONE |
| `pkg/queue/queue_reservation_test.go` | 16 | 16 | DONE |
| `pkg/queue/queue_test.go` | 8 | 8 | DONE |
| `pkg/queue/tenant_consumer_shards_test.go` | 2 | 2 | DONE |
| `pkg/queue/tree/multi_algorithm_tree_queue_test.go` | 12 | 12 | DONE |
| `pkg/queue/tree/tree_queue_algo_consumer_worker_queue_priority_test.go` | 3 | 3 | DONE |
| `pkg/scheduler/query_component_utilization_test.go` | 8 | 0 | TODO |
| `pkg/scheduler/scheduler_queue_test.go` | 1 | 0 | TODO |
| `pkg/scheduler/scheduler_test.go` | 48 | 0 | TODO |
| `pkg/scheduler/schedulerdiscovery/config_test.go` | 1 | 0 | TODO |
| `pkg/scheduler/schedulerdiscovery/ring_test.go` | 3 | 0 | TODO |

## Running Log & Decisions

- **Init:** Created per-app tracking doc from exact `.ref/mimir` audit (`06de3ebd`).
