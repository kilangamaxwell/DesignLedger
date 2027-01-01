# DesignLedger
### Distributed engineering metadata platform

An independent, AI-assisted portfolio prototype for learning backend platform engineering. It manages **synthetic engineering asset metadata**, not actual CAD files. It is unrelated to Autodesk software or proprietary infrastructure.

## Why this project?

Engineering assets such as beams, housings and assemblies have properties that users need to retrieve, filter, sort and aggregate. A single storage service is easy to implement but creates a scaling boundary. DesignLedger demonstrates how a gateway can distribute records across two independent Java services and combine query results.

## Implemented features

- Java 21 standard-library HTTP server and HTTP client; no external Java dependencies.
- Three independent processes: gateway plus two storage shards.
- Deterministic routing with `floorMod(id.hashCode(), shardCount)`.
- Version-checked writes, exact-payload replay as a no-op, and conflict detection.
- Per-shard category index, bounded 256-entry LRU cache with 30-second TTL, cache invalidation on update.
- Durable local snapshots with atomic file replacement and file-data synchronization.
- Concurrent fan-out, deterministic global sorting, pagination and count/sum/average.
- Explicit 503 responses when relevant shards are unavailable; no silent partial query results.
- JSON responses, URL-encoded PUT request bodies, input validation and JSON counters.
- Docker Compose and GitHub Actions configurations (provided, not executed in the authoring environment).

## Architecture

```mermaid
flowchart TD
  C[Client] --> G[Gateway :8080]
  G -->|Key routing / concurrent query| A[Shard A :8081]
  G -->|Key routing / concurrent query| B[Shard B :8082]
  A --> CA[LRU cache + category index]
  B --> CB[LRU cache + category index]
  A --> SA[Atomic TSV snapshot A]
  B --> SB[Atomic TSV snapshot B]
```

A point read/write touches one node; a query fans out to all nodes. Each node owns its dataset and serializes its writes; the gateway is stateless. Do not change the shard count/order while data exists: this fixed-partition demo does not rebalance data.

## Run locally

Prerequisites: Java 21 JDK and Python 3 (Python is used for integration tests and the optional seed utility). No Maven, database or external account is needed.

From the repository root open three terminals, PowerShell or Bash:

```sh
java src/DesignLedger.java node 8081 data/shard-a.tsv
```

```sh
java src/DesignLedger.java node 8082 data/shard-b.tsv
```

```sh
java src/DesignLedger.java gateway 8080 http://127.0.0.1:8081 http://127.0.0.1:8082
```

Then, from a fourth terminal:

```sh
python3 tests/seed_demo.py
```

On Windows, use `python` if `python3` is unavailable. Services default to loopback; do not expose the prototype publicly. Stop each service with Ctrl+C. The snapshot files persist under `data/`.

### Docker alternative (configuration supplied; validate locally)

Run `docker compose up --build`, wait for all services to listen, then seed using the same command. The gateway is published on localhost:8080 only; the storage nodes share an internal Compose network. Named volumes preserve snapshots. `docker compose down` stops services without removing volumes; `docker compose down -v` destroys demo data.

## API examples

Use curl (on Windows PowerShell, use curl.exe) or Postman.

Create an asset on a fresh store:

```sh
curl -X PUT http://127.0.0.1:8080/v1/assets/bracket-42 -H "Content-Type: application/x-www-form-urlencoded" --data "category=component&material=aluminum&massKg=2.75&expectedVersion=0"
```

Expected JSON:
```json
{"id":"bracket-42","category":"component","material":"aluminum","massKg":2.75,"version":1}
```

Update with the current version:
```sh
curl -X PUT http://127.0.0.1:8080/v1/assets/bracket-42 -H "Content-Type: application/x-www-form-urlencoded" --data "category=component&material=aluminum&massKg=3.1&expectedVersion=1"
```

Read and query:
```sh
curl http://127.0.0.1:8080/v1/assets/bracket-42
curl "http://127.0.0.1:8080/v1/assets?category=component&minMass=2&sort=massDesc&limit=10&offset=0"
curl http://127.0.0.1:8081/metrics
```

The query returns `count`, `totalMassKg` and `averageMassKg` across all matches (not just the page); `items` is the requested page. Empty average is null.

| Endpoint | Purpose |
|---|---|
| GET /health | Process liveness; not a cluster-readiness check |
| PUT /v1/assets/{id} | Create/update; version 0 for creation |
| GET /v1/assets/{id} | Read one asset from its owner |
| GET /v1/assets | Global filter/sort/pagination/aggregation |
| GET /metrics (direct shard) | Counters for records, cache hits/misses, writes and conflicts |
| GET /internal/assets (direct shard) | Internal TSV query protocol; not public API |

Valid input: identifiers, categories and materials are 1–64 ASCII letters/digits/underscore/hyphen; mass is finite and between 0 and 1e9 kg. Sort options are id, massAsc and massDesc. Limit is 1–200; offset is 0–10000. The service rejects unknown/duplicate fields and caps PUT bodies at 8 KiB. The teaching dataset capacity is 5,000 records per shard. HTTP statuses include 200, 400, 404, 405, 409, 413, 415, 429, 503, 507 and 500.

An identical-payload replay returns the existing record even with an old expectedVersion because it makes no state change; a stale version with a different payload returns 409. This is a limited replay rule, not a general idempotency-key protocol.

## Verification

```sh
python3 tests/test_integration.py
```

The six black-box scenarios start three processes on temporary ports and test routing, input validation, cross-node aggregation/pagination, caching and replay, concurrent conflicting writes, restart persistence and node outage, and HTTP protocol errors. The suite uses a shared seeded cluster and runs in numbered order. See `docs/test-results.txt` for the observed local run. No performance benchmark or cloud deployment is claimed.

## Design limitations and next steps

This is an educational prototype: no replication, consensus, dynamic rebalancing, authentication, TLS, authorization, production-grade JSON request parsing, or distributed transaction/snapshot isolation. Fan-out results can span different moments in time; bounded demo datasets are collected in gateway memory. Persistence rewrites a complete snapshot per update, and disk durability after sudden power loss is not fully guaranteed (directory metadata is not synced). Java's lightweight HTTP server is intentionally chosen to permit local testing without Maven. The gateway is a single process; storage-shard failure is detected, not masked.

A production evolution would use Spring Boot, PostgreSQL or DynamoDB, Redis, async events, indexed/paginated database queries, authentication and CloudWatch or OpenTelemetry. See `docs/architecture-and-interview.md` for migration and interview notes. AWS deployment is proposed, not deployed or verified.

