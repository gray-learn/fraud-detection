# Real-Time Fraud Detection on Apache Kafka 4.2

A production-grade fraud detection system built on Apache Kafka 4.2, demonstrating KRaft mode, Kafka Streams, Share Groups (KIP-932), the new consumer rebalance protocol (KIP-848), and full observability with Prometheus/Grafana.

## Architecture

```mermaid
graph LR
    subgraph Producer
        TG[Transaction<br/>Generator] -->|Avro| TT[transactions<br/>6 partitions]
        CS[Customer<br/>Seeder] -->|Avro| CT[customers<br/>compact]
    end

    subgraph "Kafka Cluster (KRaft, 3 brokers)"
        TT
        CT
        FA[fraud-alerts]
        RQ[review-queue]
        CL[cleared]
    end

    subgraph "Kafka Streams (EOS v2)"
        TT -->|KStream| JOIN[KStream-KTable<br/>Join]
        CT -->|KTable| JOIN
        JOIN --> GEO[GeoAnomalyProcessor<br/>Haversine]
        GEO --> SCORE[Score Aggregator<br/>35% vel + 35% geo + 30% amt]
        SCORE -->|"≥0.75"| FA
        SCORE -->|"≥0.40"| RQ
        SCORE -->|"<0.40"| CL
    end

    subgraph "Share Group (KIP-932)"
        RQ --> W1[Worker 1]
        RQ --> W2[Worker 2]
        RQ --> W3[Worker 3]
    end

    subgraph Monitoring
        STREAMS[Streams App] -->|Micrometer| PROM[Prometheus]
        PROM --> GRAF[Grafana]
        STREAMS -->|Interactive<br/>Queries| REST[REST API<br/>:7077]
    end
```

## Kafka 4.2 Features Demonstrated

| Feature | KIP | Description |
|---------|-----|-------------|
| **KRaft Mode** | KIP-500 | 3-broker cluster with no ZooKeeper, combined broker+controller mode |
| **Share Groups** | KIP-932 | Point-to-point delivery for review queue with per-record ACCEPT/REJECT/RELEASE |
| **New Consumer Protocol** | KIP-848 | Server-side rebalance with `group.protocol=consumer`, benchmarked against legacy |
| **Exactly-Once v2** | KIP-447 | `processing.guarantee=exactly_once_v2` for fraud detection accuracy |
| **Sliding Windows** | — | 5-minute sliding window for transaction velocity detection |
| **Interactive Queries** | — | REST API exposing real-time fraud scores from RocksDB state stores |

## Prerequisites

- Java 17+
- Docker & Docker Compose
- ~4GB RAM for the full stack

## Quick Start

```bash
# Clone and enter project
cd fraud-detection

# Run the full demo (starts everything)
bash scripts/demo.sh
```

Or step by step:

```bash
# 1. Start infrastructure
docker compose -f docker/docker-compose.yml up -d

# 2. Build
./gradlew build

# 3. Start Streams app
./gradlew :streams-app:run

# 4. Start Share Group workers (in another terminal)
WORKER_COUNT=3 ./gradlew :share-group-consumer:run

# 5. Start producer (in another terminal)
TARGET_TPS=100 FRAUD_PERCENTAGE=0.05 ./gradlew :producer:run

# 6. Run rebalance benchmark (optional)
./gradlew :rebalance-benchmark:run
```

## API Endpoints

| Endpoint | Description |
|----------|-------------|
| `GET /api/scores/{cardId}` | Real-time fraud risk score from state store |
| `GET /api/velocity/{cardId}` | Transaction velocity windows (last 10 min) |
| `GET /api/topology` | Kafka Streams topology metadata |
| `GET /api/stats` | Stream processing statistics |
| `GET /api/health` | Health check with streams state |
| `GET /prometheus` | Prometheus metrics scrape endpoint |

```bash
# Example queries
curl http://localhost:7077/api/scores/4532-8901-2345-0001
curl http://localhost:7077/api/velocity/4532-8901-2345-0010
curl http://localhost:7077/api/stats
```

## Project Structure

```
fraud-detection/
├── docker/                         # Infrastructure
│   ├── docker-compose.yml          # 3 KRaft brokers + Schema Registry + Prometheus + Grafana
│   ├── prometheus/prometheus.yml
│   └── grafana/
├── avro-schemas/                   # Avro schema definitions + generated classes
│   └── src/main/avro/              # TransactionEvent, CustomerProfile, FraudAlert, FraudScore
├── common/                         # Shared utilities
│   └── src/main/java/.../          # KafkaConfig, SerdeFactory, JacksonSerde
├── producer/                       # Transaction producer
│   └── src/main/java/.../          # DataGenerator, TransactionProducer, CustomerProfileSeeder
├── streams-app/                    # Kafka Streams fraud detection
│   └── src/main/java/.../
│       ├── FraudDetectionTopology.java   # Core topology
│       ├── processor/GeoAnomalyProcessor.java  # Haversine impossible travel
│       ├── scoring/FraudScoreAggregator.java   # Weighted composite scoring
│       └── api/InteractiveQueriesServer.java   # REST API
├── share-group-consumer/           # KIP-932 Share Group workers
│   └── src/main/java/.../          # RetryWorker with ACCEPT/REJECT/RELEASE
├── rebalance-benchmark/            # KIP-848 benchmark
│   └── src/main/java/.../          # Eager vs Cooperative vs KIP-848 comparison
├── monitoring/                     # Micrometer metrics
│   └── src/main/java/.../          # FraudMetrics (counters, timers, summaries)
├── docs/
│   └── design-decisions.md
├── scripts/demo.sh
└── build.gradle                    # Gradle multi-module build
```

## Fraud Detection Logic

### Scoring Algorithm

| Signal | Weight | Detection Method |
|--------|--------|-----------------|
| Transaction Velocity | 35% | Sliding window count (5-min window) |
| Geolocation Anomaly | 35% | Haversine impossible travel detection |
| Amount Anomaly | 30% | Ratio against customer's historical max |

### Risk Routing

| Risk Level | Score | Action |
|-----------|-------|--------|
| CRITICAL | ≥ 0.85 | → `fraud-alerts` topic (block) |
| HIGH | ≥ 0.75 | → `fraud-alerts` topic (flag) |
| MEDIUM | ≥ 0.40 | → `review-queue` topic (Share Group) |
| LOW | < 0.40 | → `cleared` topic |

### Fraud Pattern Injection

The producer injects 5% fraudulent transactions:
- **40% Velocity bursts**: 5 rapid transactions on the same card
- **30% Geo anomalies**: Transaction from impossibly distant location
- **30% Large amounts**: Transaction 10-40x the customer's normal max

## Monitoring

- **Prometheus**: http://localhost:9090
- **Grafana**: http://localhost:3000 (admin/admin)

Dashboard panels:
1. Transaction Throughput (TPS)
2. Fraud Score Distribution (P50/P95/P99)
3. Risk Level Distribution (pie chart)
4. Streams Processing Latency
5. Share Group Worker Activity

## Configuration

All applications support environment variable configuration:

| Variable | Default | Description |
|----------|---------|-------------|
| `BOOTSTRAP_SERVERS` | `localhost:9092,localhost:9093,localhost:9094` | Kafka broker addresses |
| `SCHEMA_REGISTRY_URL` | `http://localhost:8081` | Schema Registry URL |
| `TARGET_TPS` | `100` | Producer transactions per second |
| `FRAUD_PERCENTAGE` | `0.05` | Fraction of fraudulent transactions |
| `WORKER_COUNT` | `3` | Number of Share Group workers |
| `REST_PORT` | `7077` | Interactive Queries REST port |

## Design Decisions

See [docs/design-decisions.md](docs/design-decisions.md) for detailed rationale on:
- Why KRaft over ZooKeeper
- Why Kafka Streams over Flink
- Why Sliding Windows over Tumbling
- Why Avro over Protobuf/JSON
- Why Exactly-Once Semantics
- Why Share Groups for the Review Queue
- Scoring algorithm weights and thresholds

## Testing

```bash
# Run all tests
./gradlew test

# Run specific module tests
./gradlew :streams-app:test          # TopologyTestDriver + Haversine tests
./gradlew :producer:test             # DataGenerator unit tests
```

## Tech Stack

| Component | Version |
|-----------|---------|
| Apache Kafka | 4.2.0 |
| Kafka Streams | 4.2.0 |
| Java | 17 (Corretto) |
| Confluent Schema Registry | 8.1.0 |
| Apache Avro | 1.12.1 |
| Javalin | 6.7.0 |
| Micrometer | 1.16.0 |
| Gradle | 8.12 |
| Docker | 28.x |
