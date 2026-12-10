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
| --- | --- | --- | --- | --- |
| Simple query (Q), single statement | implemented-untested | Exact-template hit replay cached responses; misses and unconfigured queries are forwarded to Postgres | - | Not yet tested |

### Cache semantics

Behavior of cache admission, lookup, replay, expiry, and invalidation. These rows define when clients may receive cached or stale results.

| Behavior | State | Client-visible behavior | Evidence | Notes |
| --- | --- | --- | --- | --- |

### Transactions

Client-visible behavior for transaction sequences, including whether queries use the cache and whether transaction status matches direct PostgreSQL behavior.

| Scenario | State | Client-visible behavior | Evidence | Notes |
| --- | --- | --- | --- | --- |

### Client and driver compatibility

Results of running the standard compatibility workload through specific client and driver versions. An untested cell makes no compatibility claim.

| Client/driver | Version | Startup/auth | Simple query | Extended query | Repeated prepared | Error handling | Disconnect | Evidence | Notes |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |

### Startup, authentication and TLS

Connection negotiation and security behavior. Plaintext SSL negotiation is distinct from actual TLS support.

| Feature | State | Client-visible behavior | Evidence | Notes |
| --- | --- | --- | --- | --- |

### Operation behavior and limits

Current resource limits and connection behavior. Values describe current implementation or configuration; they are not compatibility claims.

| Limit | Current value or behavior | Configurable | Evidence | Notes |
| --- | --- | --- | --- | --- |
