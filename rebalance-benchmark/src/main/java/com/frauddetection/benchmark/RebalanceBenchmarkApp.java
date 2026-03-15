package com.frauddetection.benchmark;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Rebalance Protocol Benchmark Application.
 *
 * Compares three consumer rebalance strategies:
 *   1. Eager (Range) - legacy protocol, stop-the-world rebalance
 *   2. Cooperative Sticky - incremental rebalance (Kafka 2.4+)
 *   3. KIP-848 Server-Side - new consumer protocol (Kafka 4.0+)
 *
 * Measures:
 *   - Rebalance latency (revoke → assign)
 *   - Processing gap (time consumers are unable to process)
 *   - Total throughput impact
 */
public class RebalanceBenchmarkApp {
    private static final Logger LOG = LoggerFactory.getLogger(RebalanceBenchmarkApp.class);

    public static void main(String[] args) throws Exception {
        String bootstrapServers = System.getenv().getOrDefault(
                "BOOTSTRAP_SERVERS", "localhost:9092,localhost:9093,localhost:9094");
        int partitionCount = Integer.parseInt(
                System.getenv().getOrDefault("PARTITION_COUNT", "30"));
        int consumerCount = Integer.parseInt(
                System.getenv().getOrDefault("CONSUMER_COUNT", "6"));

        LOG.info("=== KIP-848 Rebalance Protocol Benchmark ===");
        LOG.info("Bootstrap servers: {}", bootstrapServers);
        LOG.info("Partitions:        {}", partitionCount);
        LOG.info("Consumers:         {}", consumerCount);

        // Create test topic with many partitions to stress rebalance
        String benchmarkTopic = "benchmark-topic";
        TopicManager.createTopic(bootstrapServers, benchmarkTopic,
                partitionCount, (short) 3);

        // Seed some data for consumers to process
        TopicManager.seedTopic(bootstrapServers, benchmarkTopic, 100_000);

        // Run benchmarks sequentially
        LOG.info("Starting benchmark 1/3: Eager (Range) rebalance...");
        var eagerResult = new RebalanceBenchmark(
                "Eager (Range)", bootstrapServers, consumerCount,
                benchmarkTopic,
                "org.apache.kafka.clients.consumer.RangeAssignor"
        ).run();

        LOG.info("Starting benchmark 2/3: Cooperative Sticky rebalance...");
        var cooperativeResult = new RebalanceBenchmark(
                "Cooperative Sticky", bootstrapServers, consumerCount,
                benchmarkTopic,
                "org.apache.kafka.clients.consumer.CooperativeStickyAssignor"
        ).run();

        LOG.info("Starting benchmark 3/3: KIP-848 Server-Side rebalance...");
        var kip848Result = new RebalanceBenchmark(
                "KIP-848 (New)", bootstrapServers, consumerCount,
                benchmarkTopic,
                null  // uses group.protocol=consumer
        ).run();

        // Generate comparison report
        BenchmarkReport.generate(eagerResult, cooperativeResult, kip848Result);

        LOG.info("Benchmark complete!");
    }
}
