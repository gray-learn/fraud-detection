# Design Decisions

## 1. Why KRaft (No ZooKeeper)

Apache Kafka 4.0 made KRaft the default metadata management system, removing ZooKeeper entirely. This project uses KRaft in **combined mode** (each broker also acts as a controller) for several reasons:

- **Simplified operations**: No separate ZooKeeper ensemble to manage
- **Faster metadata propagation**: Controller is colocated with brokers
- **Reduced infrastructure**: 3 nodes instead of 3 brokers + 3 ZK nodes
- **Production-supported**: KRaft has been production-ready since Kafka 3.3, and is the only option in 4.x

**Trade-off**: Combined mode means controller failures also lose a broker. In production, dedicated controller nodes (separate `process.roles=controller`) provide better fault isolation.

## 2. Why Kafka Streams over Apache Flink

- **Library, not framework**: Kafka Streams is a Java library embedded in your application. No separate cluster to deploy and manage.
- **Microservice-friendly**: Each instance is a standard JVM process. Scales horizontally by adding instances.
- **State co-partitioning**: State stores are automatically co-partitioned with input topics, enabling efficient joins without shuffle.
- **Interactive Queries**: Built-in ability to query state stores via REST, enabling real-time fraud score lookups.
- **Confluent alignment**: As a Confluent interview project, Kafka Streams demonstrates deep ecosystem knowledge.

**When to choose Flink instead**: Complex event processing with temporal patterns, SQL-based analytics, or when you need exactly-once across multiple sink systems (Flink's 2PC support).

## 3. Why Sliding Windows over Tumbling Windows

Transaction velocity detection uses a **5-minute sliding window** (`SlidingWindows.ofTimeDifferenceAndGrace`):

- **No blind spots**: Tumbling windows have boundary effects where a burst split across two windows might not be detected. Sliding windows capture all events within any 5-minute span.
- **Continuous evaluation**: Every new transaction triggers re-evaluation of the velocity count.
- **Grace period**: 1-minute grace handles late-arriving events from network delays.

**Trade-off**: Sliding windows produce more intermediate results and use more state store space than tumbling windows. For our fraud detection use case, accuracy is more important than storage efficiency.

## 4. Why Avro over Protobuf/JSON

- **Schema evolution**: Avro's backward/forward compatibility rules ensure producers and consumers can evolve independently.
- **Schema Registry integration**: Confluent Schema Registry provides centralized schema management, compatibility checks, and automatic serialization.
- **Compact binary format**: ~50% smaller than JSON for our transaction events.
- **Generated classes**: Type-safe Java classes with builders reduce runtime errors.

**Why not Protobuf**: While Protobuf is also binary and schema-based, Avro has deeper Confluent ecosystem integration (Schema Registry, Kafka Connect, ksqlDB). For a Confluent interview, demonstrating Avro mastery is more relevant.

## 5. Why Exactly-Once Semantics (EOS v2)

Financial fraud detection demands correctness:

- **No duplicate alerts**: At-least-once could trigger multiple fraud alerts for the same transaction, causing operational noise and customer frustration.
- **Accurate velocity counts**: Duplicate processing would inflate transaction velocity, causing false positives.
- **EOS v2** (`processing.guarantee=exactly_once_v2`): Uses transactional producers internally, with read-committed isolation on consumers.

**Performance trade-off**: EOS adds ~10-20% latency overhead due to transaction coordination. For sub-second fraud detection, this is acceptable. For high-throughput, low-value events (telemetry, logs), `at_least_once` with idempotent deduplication is often better.

**Requirements**: EOS v2 requires `min.insync.replicas >= 2` and `replication.factor >= 3`, which our Docker Compose provides.

## 6. Why Share Groups for the Review Queue (KIP-932)

Traditional consumer groups have a limitation: the number of active consumers is bounded by the number of partitions. Share Groups (KIP-932, GA in Kafka 4.2) solve this:

- **Point-to-point delivery**: Each message goes to exactly one worker, not broadcast to all.
- **Per-record acknowledgement**: ACCEPT (done), REJECT (dead-letter), RELEASE (retry).
- **Elastic scaling**: Worker count can exceed partition count — add workers without repartitioning.
- **Natural retry semantics**: RELEASE'd messages are automatically re-delivered to another worker.

**Design choice**: The `review-queue` topic uses Share Groups because:
1. Medium-risk fraud alerts need manual/automated review
2. Review can fail transiently (external API calls)
3. Worker count should scale independently of partition count
4. Failed reviews should retry on a different worker

## 7. Why FixedKeyProcessor for Geo Anomaly Detection

The `GeoAnomalyProcessor` uses `processValues()` with `ContextualFixedKeyProcessor` rather than a simple `mapValues()`:

- **State store access**: Need to read/write the last-known location for each card from a persistent `KeyValueStore`.
- **Key preservation**: `processValues()` guarantees the key doesn't change, maintaining partition affinity.
- **Haversine calculation**: Computing implied travel speed requires comparing current location against the stateful last-known location — not possible with stateless `mapValues()`.

**Why not a KTable join for location tracking**: Location state is per-transaction (not per-key snapshot). Each transaction updates the location, and the comparison needs the previous value, making a processor with explicit state store access the right pattern.

## 8. Fraud Scoring Algorithm

Composite score = `0.35 * velocityScore + 0.35 * geoScore + 0.30 * amountScore`

**Weight rationale**:
- **Velocity (35%)**: Rapid-fire transactions are the strongest single indicator of card compromise.
- **Geo anomaly (35%)**: Impossible travel is nearly definitive proof of fraud — a card can't be in New York and Tokyo within 30 minutes.
- **Amount (30%)**: Slightly lower weight because legitimate high-value purchases are common.

**Threshold rationale**:
- **CRITICAL (≥ 0.85)**: Multiple strong signals — block immediately
- **HIGH (≥ 0.75)**: Strong single signal — auto-flag, notify customer
- **MEDIUM (≥ 0.40)**: Moderate signals — route to review queue
- **LOW (< 0.40)**: Normal transaction — clear

In production, these weights and thresholds would be tuned via ML model feedback loops.

## 9. State Store Partitioning

Kafka Streams co-partitions state stores with input topics:

- The `fraud-scores-store` is partitioned by `cardId` (the stream key)
- Each stream thread owns a subset of partitions and their corresponding state store segments
- During rebalance, state stores migrate with their partitions (standby replicas can speed this up)

This means Interactive Queries for a specific `cardId` must be routed to the correct instance. In a multi-instance deployment, `KafkaStreams.queryMetadataForKey()` provides this routing information. Our single-instance demo doesn't need this, but the `InteractiveQueriesServer` is designed to support it.
