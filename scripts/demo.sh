#!/bin/bash
set -euo pipefail

# Disable MSYS path conversion (fixes docker exec on Windows Git Bash)
export MSYS_NO_PATHCONV=1

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_DIR="$(cd "$SCRIPT_DIR/.." && pwd)"
cd "$PROJECT_DIR"

echo "============================================================"
echo "   Kafka 4.2 Real-Time Fraud Detection Demo"
echo "   KRaft + Kafka Streams + Share Groups + KIP-848"
echo "============================================================"
echo ""

STREAMS_PID=""
SHARE_PID=""
PRODUCER_PID=""

cleanup() {
    echo ""
    echo "[Cleanup] Stopping application processes..."
    [ -n "$STREAMS_PID" ] && kill $STREAMS_PID 2>/dev/null || true
    [ -n "$SHARE_PID" ] && kill $SHARE_PID 2>/dev/null || true
    [ -n "$PRODUCER_PID" ] && kill $PRODUCER_PID 2>/dev/null || true
    sleep 2
    echo "[Cleanup] Stopping Docker containers..."
    docker compose -f docker/docker-compose.yml down 2>/dev/null || true
    echo "[Cleanup] Done."
}
trap cleanup EXIT

wait_for_healthy() {
    local container=$1
    local max_wait=$2
    local elapsed=0
    echo -n "       Waiting for $container to be healthy..."
    while [ $elapsed -lt $max_wait ]; do
        local status
        status=$(docker inspect --format='{{.State.Health.Status}}' "$container" 2>/dev/null || echo "not_found")
        if [ "$status" = "healthy" ]; then
            echo " ready! (${elapsed}s)"
            return 0
        fi
        sleep 5
        elapsed=$((elapsed + 5))
        echo -n "."
    done
    echo " timeout after ${max_wait}s (status: $status)"
    return 1
}

# Clean up leftover state from previous runs
rm -rf data/kafka-streams-state 2>/dev/null || true

# Step 1: Start infrastructure
echo "[1/7] Starting Kafka KRaft cluster (3 brokers) + Schema Registry + Monitoring..."
echo "       (First run will pull Docker images - this may take a few minutes)"
docker compose -f docker/docker-compose.yml up -d

echo ""
echo "       Waiting for Kafka brokers to become healthy..."
wait_for_healthy kafka-1 180
wait_for_healthy kafka-2 180
wait_for_healthy kafka-3 180

echo ""
echo "       Waiting for Schema Registry..."
wait_for_healthy schema-registry 120

echo "       All infrastructure services are healthy."

# Step 2: Create topics
echo ""
echo "[2/7] Creating topics..."
docker exec kafka-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:19092 \
    --create --topic transactions --partitions 6 --replication-factor 3 \
    --if-not-exists 2>/dev/null || true
docker exec kafka-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:19092 \
    --create --topic customers --partitions 6 --replication-factor 3 \
    --config cleanup.policy=compact --config segment.ms=100 \
    --if-not-exists 2>/dev/null || true
docker exec kafka-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:19092 \
    --create --topic fraud-alerts --partitions 6 --replication-factor 3 \
    --if-not-exists 2>/dev/null || true
docker exec kafka-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:19092 \
    --create --topic review-queue --partitions 6 --replication-factor 3 \
    --if-not-exists 2>/dev/null || true
docker exec kafka-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:19092 \
    --create --topic cleared --partitions 6 --replication-factor 3 \
    --if-not-exists 2>/dev/null || true
echo "       Topics created: transactions, customers, fraud-alerts, review-queue, cleared"

# Step 3: Build project
echo ""
echo "[3/7] Building project..."
./gradlew build -x test --quiet
echo "       Build successful"

# Step 4: Start Streams app
echo ""
echo "[4/7] Starting Fraud Detection Streams app (exactly-once, 3 threads)..."
./gradlew :streams-app:run &
STREAMS_PID=$!
echo "       Waiting for Streams app to initialize (30s)..."
sleep 30
echo "       Streams app running (PID=$STREAMS_PID)"

# Step 5: Start Share Group workers
echo ""
echo "[5/7] Starting Share Group retry workers (3 workers, KIP-932)..."
WORKER_COUNT=3 ./gradlew :share-group-consumer:run &
SHARE_PID=$!
sleep 15
echo "       Share Group workers running (PID=$SHARE_PID)"

# Step 6: Start Producer
echo ""
echo "[6/7] Starting Transaction Producer (100 TPS, 5% fraud injection)..."
TARGET_TPS=100 FRAUD_PERCENTAGE=0.05 ./gradlew :producer:run &
PRODUCER_PID=$!
sleep 15
echo "       Producer running (PID=$PRODUCER_PID)"

# Step 7: Display endpoints
echo ""
echo "[7/7] Demo running!"
echo ""
echo "============================================================"
echo "  Endpoints"
echo "============================================================"
echo ""
echo "  Interactive Queries:"
echo "    http://localhost:7077/api/stats"
echo "    http://localhost:7077/api/scores/{cardId}"
echo "    http://localhost:7077/api/velocity/{cardId}"
echo "    http://localhost:7077/api/health"
echo ""
echo "  Monitoring:"
echo "    http://localhost:9090  (Prometheus)"
echo "    http://localhost:3000  (Grafana - admin/admin)"
echo ""
echo "  Example card IDs:"
echo "    4532-8901-2345-0001"
echo "    4532-8901-2345-0010"
echo "    4532-8901-2345-0025"
echo "============================================================"
echo ""
echo "Try: curl http://localhost:7077/api/scores/4532-8901-2345-0001"
echo ""
echo "Press Ctrl+C to stop the demo..."
wait
