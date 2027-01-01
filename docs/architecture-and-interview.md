# Architecture and interview notes

## Data model
Asset: (id, category, material, massKg, version). The ID is the partition key and category has a local secondary index. Versions support optimistic concurrency; the gateway calculates aggregates only after all shards respond successfully.

## Request flows
1. PUT: validate fields at the shard; route by deterministic ID hash; acquire write lock; compare current version; build a replacement snapshot; synchronize the file; move it atomically; publish in-memory state and invalidate cache under the lock. A crash after persistence but before acknowledgement can be retried using the same payload.
2. GET: route to owner; acquire read lock; check synchronized LRU cache; fetch from in-memory dataset on miss; populate cache; return JSON.
3. Global query: send one request to each shard concurrently; use per-shard category index and minimum mass; combine; globally sort with ID tie-breaker; calculate aggregates over all matches; return page. No global consistent snapshot is implemented.
4. Failure: shard timeout/connect error -> 503 for a point request targeting that shard, or for global queries requiring all nodes. A different shard can still serve point requests. Restart reloads local snapshot.

## Design tradeoffs
- Hash routing is simple and predictable but fixed shard count is a limitation. Consistent hashing and online resharding need a migration protocol.
- Atomic file replacement keeps a snapshot simple and inspectable, but writes cost O(n). A database or WAL is a better production solution.
- The LRU cache has limited benefit on an in-memory source of truth; it primarily establishes the invalidation pattern. With a remote database, caching would reduce network/storage reads.
- Local locks prevent lost updates on one shard. There is no cross-shard transaction or replica.
- Failure responses prioritize explicit correctness of results over query availability; no retry storm or inaccurate partial results.
- The query service pulls all matches into memory; production APIs should push down aggregates and implement bounded merge/cursor pagination.

## AWS / Spring Boot migration (not implemented)
1. Convert gateway and storage handlers to Spring Boot controllers and services; use Jackson JSON DTOs and Jakarta validation.
2. Replace snapshot storage with DynamoDB keyed by asset ID (conditional version writes) or PostgreSQL with indexed query columns. Design secondary access patterns and document consistency semantics.
3. Replace local cache with Redis only if measurements justify it; define invalidation/TTL and cache failure behavior.
4. Containerize and deploy gateway on ECS/Fargate behind an ALB, and services in private subnets using service discovery. Move durable state to managed storage; avoid local filesystem persistence on ephemeral tasks. If retaining fixed demo shards, isolate each shard's storage and preserve routing configuration.
5. Add CloudWatch logs, OpenTelemetry trace IDs, latency/error metrics, IAM least privilege, private networking, authentication, TLS and budget alerts.
6. Add a transactional outbox or DynamoDB Streams + SQS for downstream indexing; consumers must handle duplicate deliveries. Test retry, dead-letter and replay paths.
7. Run load and failure tests before scaling; publish actual throughput and p95 measurements with test configuration, rather than inventing results.

## Interview questions to prepare
- How do you know which shard owns an asset? Why use floorMod?
- How does optimistic concurrency prevent a lost update? What if the same payload is retried?
- What consistency guarantees do reads and global queries provide?
- Why invalidate the cache after the durable commit?
- What happens if a shard becomes unavailable? What is still usable?
- What changes when you add a third shard?
- How would you move data storage to DynamoDB and use conditional updates?
- What would you change to support millions of properties, arbitrary query attributes, and reliable asynchronous indexing?
- How would you implement security, tracing and production monitoring?

## 20-minute reviewer demo
1. Start three processes and seed five synthetic assets.
2. Query by category and sort; compare aggregate totals with the seed data.
3. Perform two reads for the same ID and inspect per-shard metrics.
4. Update with an expected version, then attempt a conflicting change.
5. Stop one shard; demonstrate 503 on global queries. Restart it and confirm records persist.
6. Run the integration suite, explain its limitations, and show your next improvement.

## Application entry
Project name: DesignLedger – Distributed Engineering Metadata Platform

Description: AI-assisted Java 21 portfolio prototype exploring distributed storage and querying of synthetic engineering asset properties. It uses a REST gateway and two independently running storage shards, deterministic routing, concurrent query fan-out, filtering, sorting, pagination, aggregate calculations, version-checked writes, cache invalidation, and persistent local snapshots. Integration tests exercise concurrent updates, node failure and recovery. Docker and CI configurations are provided; a future AWS and Spring Boot migration is documented.

Only describe this as your completed work once you have run, reviewed and personalized it. Add a repository link after you publish it yourself; do not imply that the prototype was commissioned by Autodesk or deployed on AWS.
