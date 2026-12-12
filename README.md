# Pledge

[![License](https://img.shields.io/badge/License-Apache_2.0-blue.svg)](https://opensource.org/licenses/Apache-2.0)

> **Experimental software: use only in development and test environments.** Pledge is not production-ready. Protocol
> compatibility and cached-response correctness have not yet been comprehensively verified.

Pledge is an experimental Postgres caching proxy written in Rust.

It sits between a Postgres client and Postgres, recognizes explicitly configured SQL query templates, and caches
selected responses for a configurable TTL. Cached responses are stored as Postgres wire-protocol bytes and replayed
without an intermediate serialization format.

The intended use case is expensive, repeatable, read-only queries where some staleness is acceptable—for example,
reporting queries and dashboards.

Pledge is not a general replacement for Postgres indexes, materialized views, application-level caching, or a connection
pooler.

## Current implementation status

This repository contains the **initial implementation** of the Postgres wire proxy. The following code paths exist:

See the [support and verification matrix](SUPPORT.md) for current protocol compatibility, cache semantics, transaction
behavior, driver compatibility, operational limits, and verification status.

- A Tokio-based TCP proxy between Postgres clients and Postgres
- Initial handling of simple and extended query protocol flows
- Exact SQL-template matching through `pledge.toml`
- Parameterized extended-protocol queries
- Capture and replay of raw wire-protocol response bytes
- Initial prepared-statement and portal tracking
- Per-query TTL configuration
- A custom sharded LFU cache with approximate byte-based capacity accounting
- HTTP health and Prometheus-format metrics endpoints

Cache storage has unit tests. The wire implementation still needs comprehensive differential testing against direct
Postgres, driver-compatibility testing, and fuzzing. Prepared-statement replay and less common protocol flows should be
considered implemented but unverified.

## How it works

1. A client connects to Pledge instead of connecting directly to Postgres.
2. Pledge creates a corresponding backend connection to Postgres.
3. For configured read queries, Pledge constructs a cache key from the query and its parameters.
4. On a cache hit, Pledge replays the cached wire response.
5. On a cache miss, Pledge forwards the query, captures the response, and stores it for the configured TTL.
6. Unconfigured queries are intended to pass through without caching.

Only exact SQL template matches are considered for caching. This is deliberately conservative: whitespace or formatting
differences generally result in a cache miss rather than an approximate match.

## Important limitations

### Consistency and correctness

- Invalidation is TTL-only. Writes do **not** invalidate cached entries.
- Read-your-writes is not guaranteed.
- Configure only deterministic, read-only queries. Pledge does not currently enforce this restriction.
- Do not configure volatile functions, writes hidden inside functions, or session-dependent queries.
- Transaction-state handling is incomplete. Do not rely on cached templates inside transactions.
- Cache keys do not yet cover every role, session-setting, and wire-format distinction. Use one database role and fixed
  session settings.
- Cached responses may be stale until their TTL expires.

### Protocol and deployment

- Wire-protocol behavior has been exercised primarily with psql, not a broad driver compatibility matrix.
- Prepared statements, portals, pipelining, error recovery, and unsupported messages require further verification.
- `COPY`, notifications, cancellation, and other protocol features are not yet claimed as supported.
- Wire TLS is not supported. Current local testing uses the plaintext Docker Postgres setup described below.
- Startup authentication messages are proxied to Postgres, but Pledge does not provide its own authorization layer.
- There is no backend pooling. Each client connection creates its own backend connection.
- Metrics are still being migrated from the original HTTP implementation.

Do not use Pledge for financial balances, inventory decisions, authorization queries, sensitive multi-role deployments,
or other workloads where stale or incorrect results could cause harm.

## Quickstart

### Requirements

- A recent stable Rust toolchain with Rust edition 2024 support
- Docker for the example database
- `psql`

### Start the example database

```bash
./startdb.sh
```

This starts Postgres 16 in Docker and loads `seed.sql`.

### Start Pledge

Review `pledge.toml`, then run:

```bash
cargo run
```

The Postgres wire listener uses port `1337`. The HTTP health and metrics server uses the port configured under
`[server]`, currently `3000`.

### Connect through Pledge

```bash
psql "host=localhost port=1337 user=postgres password=password dbname=pledge"
```

An unconfigured query should pass through:

```bash
psql "host=localhost port=1337 user=postgres password=password dbname=pledge" \
  -c 'SELECT 1'
```

The example configuration contains this exact template:

```sql
SELECT u.id, u.name, p.id AS post_id, p.title FROM users u JOIN posts p ON u.id = p.user_id
```

Run it through Pledge:

```bash
psql "host=localhost port=1337 user=postgres password=password dbname=pledge" \
  -c 'SELECT u.id, u.name, p.id AS post_id, p.title FROM users u JOIN posts p ON u.id = p.user_id'
```

The first execution populates the entry. Later executions may be served from cache until the entry expires or is
evicted.

### Health and metrics

```bash
curl http://localhost:3000/health
curl http://localhost:3000/metrics # Currently not wired up completely
```

The metrics endpoint currently provides useful cache-entry and accounted-byte gauges (`pledge_cache_entries` and
`pledge_cache_memory_bytes`), refreshed every ten seconds. Hit/miss counters and latency histograms are not yet wired
into the wire path, so their zero values do not represent real query activity.

## Configuration

Queries are explicitly configured in `pledge.toml`:

```toml
[database]
url = "postgres://postgres:password@localhost:5432/pledge"
host = "localhost"
port = "5432"
user = "postgres"
password = "password"
database = "pledge"

[cache]
global_ttl = 30
max_size_mib = 100
cache_shards = 16

[server]
port = 3000

[[queries]]
name = "get_user"
sql = "SELECT id, name FROM users WHERE id = $1"
ttl = 300
```

- `global_ttl` is measured in seconds and used when a template has no `ttl`.
- `max_size_mib` sets an approximate accounted cache budget, not a strict process RSS limit.
- `cache_shards` controls the number of independently locked cache shards.
- The SQL string must match the client’s query text exactly.

Only configure deterministic, read-only queries. Adding a write query as a cache template is unsupported and can produce
incorrect behavior.

## Preliminary performance

Current local benchmarks demonstrate workload-specific cache-hit improvements; they do not establish a universal speedup
or Pledge’s throughput ceiling.

| Workload                                 | Uncached execution | Warm-cache execution |
| ---------------------------------------- | ------------------ | -------------------- |
| Expensive parameterized ILIKE/join query | ~490ms             | 48–59µs              |
| Query returning a 3.3MB result           | ~550ms             | ~2.5ms               |

A separate concurrency run reached approximately 17.3k requests/second at 50 concurrent clients, with the benchmark
client appearing CPU-bound. This does not measure Pledge’s maximum throughput.

These results come from a local development setup with Pledge and Postgres on the same machine. Full hardware details
and a reproducible benchmark methodology have not yet been published, so treat the numbers as preliminary development
evidence rather than independent benchmark results.

The measurements primarily show the benefit of avoiding repeated execution of expensive queries. Direct-Postgres,
proxy-miss, passthrough, tail-latency, and cheap-query overhead measurements still need to be expanded.

## Roadmap

Before a public alpha:

- Differential tests comparing Pledge with direct Postgres
- An explicit driver and protocol support matrix
- Framer fuzzing
- Correct transaction-state bypass
- Complete cache-key handling for wire formats and session context
- Safe handling of unsupported messages and startup negotiation
- Verified prepared-statement lifecycle behavior
- Connection lifecycle and backpressure hardening
- Reproducible benchmarks and compatibility documentation

Possible later work, subject to user feedback:

- Backend connection pooling
- Wire TLS
- Miss coalescing
- Write-through invalidation
- WAL-based invalidation
- MySQL support

## License

Pledge is licensed under the Apache License 2.0. See [LICENSE](LICENSE) and [NOTICE](NOTICE).
