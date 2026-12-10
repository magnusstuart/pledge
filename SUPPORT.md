# Pledge support and verification matrix

This matrix describes Pledge's current behavior and its verification status.
Implementation alone does not establish PostgreSQL compatibility. Unless a row
is marked `tested-pass`, its behavior has not been fully verified by the listed
automated tests.

Unsupported features must either pass through with the described behavior or
disconnect cleanly. They must not silently discard client traffic.

## Glossary

- absent: no implementation exists.
- implemented-untested: implementation exists, but automated tests do not convincingly prove behavior.
- tested-pass: listed automated test passes.
- tested-fail: listed automated test demonstrates a divergence.
- unsupported: deliberately outside alpha scope, with defined passthrough or disconnect behavior.

Important rule: suspected bug without failing test remains implemented-untested, not tested-fail.

## Support and verification matrices

### Protocol features

PostgreSQL protocol capabilities supported by Pledge, independent of any particular client or driver.
Rows describe complete client-facing flows rather than individual wire bytes.

| Feature | State | Client-visible behavior | Evidence | Notes |
| ------- | ----- | ----------------------- | -------- | ----- |
| Simple query (Q), single statement | implemented-untested | Exact-template hits replay cached responses; misses and unconfigured queries are forwarded to Postgres |  |  |
| Simple query (Q), multi-statement string |  |  |  |  |
| Extended query flow |  |  |  |  |
| Named prepared statements |  |  |  |  |
| Statement and portal `Describe` |  |  |  |  |
| Portals and suspended execution |  |  |  |  |
| `Close` |  |  |  |  |
| `Flush` |  |  |  |  |
| `Sync` and error recovery |  |  |  |  |
| `COPY` |  |  |  |  |
| `LISTEN` / `NOTIFY` |  |  |  |  |
| Query cancellation |  |  |  |  |
| `Terminate` and connection shutdown |  |  |  |  |

### Cache semantics

Behavior of cache admission, lookup, replay, expiry, and invalidation. These rows define when clients may receive cached or stale results.

| Behavior | State | Client-visible behavior | Evidence | Notes |
| --- | --- | --- | --- | --- |
| Exact SQL template matching |  |  |  |  |
| Configured cache miss and capture |  |  |  |  |
| Cache-hit replay |  |  |  |  |
| Unconfigured-query passthrough |  |  |  |  |
| TTL expiry and stale results |  |  |  |  |
| Parameter values in cache identity |  |  |  |  |
| Parameter and result formats in cache identity |  |  |  |  |
| Role and session-settings scope |  |  |  |  |
| Capture or replay failure |  |  |  |  |
| Write invalidation |  |  |  |  |
| Read-your-writes |  |  |  |  |

### Transactions

Client-visible behavior for transaction sequences, including whether queries use the cache and whether transaction status matches direct PostgreSQL behavior.

| Scenario | State | Client-visible behavior | Evidence | Notes |
| --- | --- | --- | --- | --- |
| Cached query before `BEGIN` |  |  |  |  |
| Same query inside an open transaction |  |  |  |  |
| Commit and return to idle |  |  |  |  |
| Rollback and return to idle |  |  |  |  |
| Failed transaction status (`E`) |  |  |  |  |
| Error followed by `Sync` |  |  |  |  |
| `ReadyForQuery` status on cache-only responses |  |  |  |  |

### Client and driver compatibility

Results of running the standard compatibility workload through specific client and driver versions. An untested cell makes no compatibility claim.

| Client/driver | Version | Startup/auth | Simple query | Extended query | Repeated prepared | Error handling | Disconnect | Evidence | Notes |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `psql` | | untested | untested | untested | untested | untested | untested | | |
| `tokio-postgres` | | untested | untested | untested | untested | untested | untested | | |
| `sqlx` | | untested | untested | untested | untested | untested | untested | | |
| `psycopg` | | untested | untested | untested | untested | untested | untested | | |
| `node-postgres` | | untested | untested | untested | untested | untested | untested | | |

### Startup, authentication and TLS

Connection negotiation and security behavior. Plaintext SSL negotiation is distinct from actual TLS support.

| Feature | State | Client-visible behavior | Evidence | Notes |
| --- | --- | --- | --- | --- |
| Direct `StartupMessage` |  |  |  |  |
| `SSLRequest` negotiation |  |  |  |  |
| GSS encryption request |  |  |  |  |
| PostgreSQL authentication passthrough |  |  |  |  |
| Client-to-Pledge TLS |  |  |  |  |
| Pledge-to-PostgreSQL TLS |  |  |  |  |
| Authorization boundary |  |  |  |  |

### Operational behavior and limits

Current resource limits and connection behavior. Values describe current implementation or configuration; they are not compatibility claims.

| Limit | Current value or behavior | Configurable | Evidence | Notes |
| --- | --- | --- | --- | --- |
| Backend connections per client |  |  |  |  |
| Maximum client connections |  |  |  |  |
| Maximum queued cycles |  |  |  |  |
| Maximum queued bytes or memory |  |  |  |  |
| Cache entry capacity |  |  |  |  |
| Cache byte accounting |  |  |  |  |
| Backend connection pooling |  |  |  |  |
| Disconnect and task cleanup |  |  |  |  |
