<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="assets/brand/wordmark-on-dark.svg">
    <img alt="mimir-rs" src="assets/brand/wordmark-on-light.svg" height="96">
  </picture>
</p>

<p align="center">A drop-in Rust implementation of Grafana Mimir 3.2.5. Same flags, same wire, same disk.</p>

<p align="center">
  <a href="https://github.com/birdayz/mimir-rs/actions/workflows/ci.yml"><img alt="CI" src="https://github.com/birdayz/mimir-rs/actions/workflows/ci.yml/badge.svg"></a>
  <a href="https://github.com/birdayz/mimir-rs/actions/workflows/k3d-helm-e2e.yml"><img alt="k3d Helm e2e" src="https://github.com/birdayz/mimir-rs/actions/workflows/k3d-helm-e2e.yml/badge.svg"></a>
  <a href="LICENSE"><img alt="License: AGPL-3.0-only" src="https://img.shields.io/badge/license-AGPL--3.0--only-blue.svg"></a>
</p>

<p align="center">
  <a href="#run">Run</a> · <a href="#build">Build</a> · <a href="#benchmarks">Benchmarks</a> · <a href="#conformance">Conformance</a> · <a href="PORT_STATUS.md">Port status</a> · <a href="HETZNER_STRESS_REPORT.md">Stress report</a>
</p>

mimir-rs is a translation of [Grafana Mimir](https://github.com/grafana/mimir) v3.2.5 from Go to Rust,
pinned to upstream `06de3ebd` in [`UPSTREAM_MIMIR`](UPSTREAM_MIMIR). Each Rust file names the Go
files it was ported from.

A mimir-rs process can replace a Go Mimir process in a running cluster. Both read the same CLI
flags and strict YAML, join the same memberlist, Consul or etcd rings, read and write the same
Kafka records (v0, v1, v2) and WAL, WBL, `chunks_head` and ULID blocks, and serve the same gRPC
and HTTP APIs, error payloads and Prometheus metrics.

> mimir-rs is an independent project. It is not affiliated with, endorsed by, or sponsored by
> Grafana Labs. Grafana® and Mimir™ are trademarks of Grafana Labs, used here only to identify
> the upstream project. See [`NOTICE`](NOTICE).

## Targets

All 17 Mimir targets are wired, `all` included, plus the three standalone tools.

| Kind | Targets |
| --- | --- |
| Write path | `distributor`, `ingester`, `block-builder`, `block-builder-scheduler`, `usage-tracker` |
| Read path | `querier`, `query-frontend`, `query-scheduler`, `store-gateway` |
| Storage | `compactor`, `compactor-scheduler` |
| Rules and alerts | `ruler`, `alertmanager` |
| Operations | `overrides-exporter`, `continuous-test`, `memberlist-kv` |
| Single binary | `all` (the default) |
| Standalone binaries | `mimirtool`, `query-tee`, `metaconvert` |

Settings mimir-rs cannot honour fail at startup with an explicit error instead of being ignored,
for example the `swift` storage backend and TLS 1.0/1.1. [`PORT_STATUS.md`](PORT_STATUS.md) lists
every known gap.

## Run

Multi-arch (`linux/amd64`, `linux/arm64`) distroless images are published on every push to `main`.
The entrypoint is `/bin/mimir`, as in `grafana/mimir`.

```sh
docker pull ghcr.io/birdayz/mimir-rs:main        # or :<git-sha>
```

Single binary, or one microservice per process:

```sh
mimir -target=all -config.file=/etc/mimir/mimir.yaml
mimir -target=ingester -config.file=/etc/mimir/mimir.yaml
mimir -target=distributor,query-frontend -config.file=/etc/mimir/mimir.yaml
mimir -print.config -config.file=/etc/mimir/mimir.yaml
mimir -modules
```

### Mixed Go and Rust clusters

Replace one component at a time. With the upstream `mimir-distributed` chart, start with the ingesters:

```sh
helm upgrade --install mimir grafana/mimir-distributed -n mimir \
  --set ingester.image.repository=ghcr.io/birdayz/mimir-rs \
  --set ingester.image.tag=main
```

To roll back, point the image at `grafana/mimir` again on the same PVCs. Go Mimir reads the
`wal/`, `wbl/`, `chunks_head/`, ULID blocks and tokens file without migration.
[`docs/k3d-helm-e2e.md`](docs/k3d-helm-e2e.md) runs this setup in k3d in CI.

## Build

Rust stable. The conformance suites also need Go and the upstream checkout in `.ref/mimir`
(`./scripts/fetch-upstream-mimir.sh`).

```sh
cargo build --release -p mimir-cmd                 # target/release/mimir
just docker-build                                  # Dockerfile -> mimir-rs:local
docker build -f Dockerfile.mimirtool .             # also Dockerfile.query-tee, Dockerfile.metaconvert
just qa                                            # Go oracle, check, clippy, test parity, tests
just conformance                                   # Go-vs-Rust differential suites
```

All crates inherit the lint settings in [`Cargo.toml`](Cargo.toml). New crates
should opt in with `[lints]` and `workspace = true` in their manifest.

## Why it uses less CPU and memory

Go Mimir pays for a garbage collector and for per-series object graphs. With `GOGC=100`, `RssAnon`
sits near twice the live heap: in a 2M-series ingester profile Go held 1,514 MB live heap against
2,936 MiB `RssAnon`. mimir-rs keeps the same data in flat, owned memory:

- **Interned labels.** Per-tenant tables map label names and values to `u32` IDs. Label sets are
  contiguous `stringlabels` byte slices. A series entry is 176 bytes.
- **Paged tables.** Series lookup (`PagedById`) and active-series timestamps (`NanosSlab`) live in
  two-level paged tables. Empty pages go back to the kernel with `madvise(MADV_DONTNEED)`.
- **Single-pass decoding.** Classic and RW2 `WriteRequest` decoders validate UTF-8, resolve symbols,
  write `stringlabels` into per-worker arenas and hash with `xxhash64` in one pass, without
  intermediate `LabelPair` structs.
- **Direct encoding.** `QueryStream` and `MetricsForLabelMatchers` write protobuf frames straight into
  `BytesMut`, without building message trees.
- **WAL compression off the lock.** Records are Snappy or Zstd compressed on worker threads before the
  WAL writer lock is taken.
- **jemalloc.** Linux builds use `tikv-jemallocator` with short decay and an arena purge after WAL
  replay. [`docs/allocator-benchmark.md`](docs/allocator-benchmark.md) compares it with glibc.

## Benchmarks

All numbers compare mimir-rs with upstream Go Mimir on the same hardware and workload.

### Full cluster

Two 12-process clusters (1 distributor, 3 ingesters, query-frontend, query-scheduler, 2 queriers,
2 store-gateways, 2 compactors), one all Go 3.2.5 and one all Rust (`225badf`), each on its own
8 vCPU / 31 GB VM with Redpanda, S3-compatible storage and Memcached. 5 tenants, 600 s of writes and
queries, then a rolling SIGTERM/SIGKILL of every process.

| Component | CPU-s, Go → Rust | Peak `RssAnon`, Go → Rust |
| --- | --- | --- |
| Distributor | 47.3 → 21.5 (-55%) | 113 → 56 MB (-50%) |
| Ingester (×3) | 624 → 304 (-51%) | 3,916 → 1,775 MB (-55%); steady -59% |
| Compactor (×2) | 248 → 90 (-64%) | 5,958 → 471 MB (-92%) |
| Query-scheduler | 8.8 → 4.5 (-48%) | 51 → 39 MB (-24%) |
| Query-frontend | 32.3 → 26.6 (-18%) | 228 → 108 MB (-53%) |
| **All 12 processes** | **3,070 → 1,498 (-51%)** | **21,375 → 4,213 MB (-80%)** |

Rust accepted 28% more samples and compacted 50% more groups in the same window. No write was lost:
the post-run read-back of every sample matched for all tenants. A third cluster ran Go, Rust and
mixed stacks behind `query-tee` and saw 0 value differences across the whole run, chaos included.

Queriers and store-gateways are left out of the table. A store-gateway series hash cache bug in that
build made Rust serve fewer block reads than Go; the fix ([#78](https://github.com/birdayz/mimir-rs/pull/78))
awaits re-measurement. Store-gateway streaming work is in progress.

### Single component

Isolated Go-vs-Rust runs of one component, measured with each optimization PR.

| Component | Result | Source |
| --- | --- | --- |
| Distributor | -55% CPU per 1M samples, -66% peak `RssAnon` | [#76](https://github.com/birdayz/mimir-rs/pull/76) |
| Querier | -48% CPU, +34% QPS, -41% p99 (30k series) | [#76](https://github.com/birdayz/mimir-rs/pull/76) |
| Query-frontend | -49% to -53% CPU, -70% on cache hits, 3.4× lower p99 (16 shards, Memcached) | [#76](https://github.com/birdayz/mimir-rs/pull/76) |
| Query-scheduler | -15% CPU, -49% RSS | [#74](https://github.com/birdayz/mimir-rs/pull/74) |

### Ingester

Kafka ingest storage, 2M series, Zstd RW2 records, 4 historical blocks, mixed reads, live head
compaction and a SIGKILL restart (`just prod-bench`). See [`PORT_STATUS.md`](PORT_STATUS.md), wave P7.

| Metric | Go | Rust |
| --- | ---: | ---: |
| Write CPU | 3.96 µs/sample | 2.05 µs/sample (-48%) |
| CPU with reads | 6.15 µs/sample | 2.51 µs/sample (-59%) |
| Steady `RssAnon` | 5,690 MiB | 2,651 MiB (-53%) |
| `QueryStream` p99, 28k series | 919.6 ms | 244.5 ms |
| Head compaction peak `RssAnon` | 7,270 MiB | 3,122 MiB |

Multi-node, on Hetzner Cloud: RF=3, zone-aware, two Rust ingesters and one Go ingester side by side
(4 vCPU / 7.75 GiB each), 73 minutes, 878M samples. [`HETZNER_STRESS_REPORT.md`](HETZNER_STRESS_REPORT.md)
has every stage.

| Stage | Rust ingesters | Go ingester |
| --- | --- | --- |
| Kafka, 1.3M series, 25 min | 2.09–2.42 cores, 1.48–1.53 GB avg `RssAnon` | 3.39 cores, 4.71 GB |
| Classic push, 1M series | 0.53–1.00 cores, 1.25–1.40 GB | 1.28 cores, 3.48 GB |
| Classic push, 2.5M series | 0.85–1.56 cores, 2.40–2.86 GB | OOM-killed at 7.56 GB |
| Classic push, 3.5M series | 0.42–0.77 cores, 3.44–3.83 GB | OOM-killed |

## Conformance

Hand-ported tests can repeat the same misunderstanding as the port, so every subsystem is also
checked against the real Go code.

- **Upstream tests:** 3,536 of 3,536 Go tests in `pkg/` and `cmd/` ported (`just parity`, no `#[ignore]`).
- **Flags:** 2,609 of 2,609 Mimir 3.2.5 CLI flags.
- **Go package oracle** (`tests/go-oracle`): a Go CLI built from `.ref/mimir` that checks hashes,
  ring token tables, protobuf and Kafka bytes, config parsing and TSDB files bit for bit, in both
  directions.
- **Twin process:** the unmodified Go `mimir` binary and the Rust one run side by side on the same
  config and workload; responses, errors, HTTP endpoints and `/metrics` are diffed.
- **Mixed clusters:** Go and Rust processes in one cluster over memberlist and etcd, in Testcontainers
  and in k3d with the upstream Helm chart.
- **Unsafe code and decoders:** Miri over the `unsafe` primitives, and seeded fuzzing of every wire and
  disk decoder.

## Documentation

- [`PORT_STATUS.md`](PORT_STATUS.md): what is ported, verified and still missing
- [`docs/k3d-helm-e2e.md`](docs/k3d-helm-e2e.md): k3d and Helm end-to-end test
- [`docs/allocator-benchmark.md`](docs/allocator-benchmark.md): jemalloc vs glibc
- [`HETZNER_STRESS_REPORT.md`](HETZNER_STRESS_REPORT.md): multi-node ingester stress test
- [`scripts/hetzner-soak/`](scripts/hetzner-soak/README.md): mixed Go + Rust cluster soak on one Hetzner server
- [`docs/`](docs): per-component port notes

---

[AGPL-3.0-only](LICENSE), as upstream Mimir. mimir-rs is a modified work of Grafana Mimir and parts of
its Go dependencies; [`NOTICE`](NOTICE) lists them and [`LICENSES/`](LICENSES) holds their license texts.
