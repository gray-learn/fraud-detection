package com.frauddetection.benchmark;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

/**
 * Runs a single rebalance benchmark scenario.
 *
 * Phases:
 *   1. Start N-2 consumers, wait for stable assignment
 *   2. Add 2 more consumers (trigger join rebalance)
 *   3. Remove 1 consumer (trigger leave rebalance)
 *   4. Collect rebalance latency and processing gap metrics
 */
public class RebalanceBenchmark {
    private static final Logger LOG = LoggerFactory.getLogger(RebalanceBenchmark.class);

    private final String name;
    private final String bootstrapServers;
    private final int consumerCount;
    private final String topic;
    private final String assignmentStrategy;

    public RebalanceBenchmark(String name, String bootstrapServers,
                               int consumerCount, String topic, String assignmentStrategy) {
        this.name = name;
        this.bootstrapServers = bootstrapServers;
        this.consumerCount = consumerCount;
        this.topic = topic;
        this.assignmentStrategy = assignmentStrategy;
    }

    public BenchmarkResult run() throws Exception {
        LOG.info("========================================");
        LOG.info("  Benchmark: {}", name);
        LOG.info("  Strategy:  {}", assignmentStrategy != null ? assignmentStrategy : "KIP-848 (group.protocol=consumer)");
        LOG.info("  Consumers: {}", consumerCount);
        LOG.info("========================================");

        List<Long> rebalanceLatencies = new CopyOnWriteArrayList<>();
        List<Long> processingGaps = new CopyOnWriteArrayList<>();

        ExecutorService executor = Executors.newFixedThreadPool(consumerCount + 2);
        List<BenchmarkConsumer> consumers = new ArrayList<>();
        String groupId = "benchmark-" + name + "-" + System.currentTimeMillis();

        // Phase 1: Start initial consumers
        int initialCount = Math.max(1, consumerCount - 2);
        LOG.info("[Phase 1] Starting {} initial consumers...", initialCount);
        for (int i = 0; i < initialCount; i++) {
            var bc = new BenchmarkConsumer(i, bootstrapServers, groupId, topic,
                    assignmentStrategy, rebalanceLatencies, processingGaps);
            consumers.add(bc);
            executor.submit(bc::run);
        }
        Thread.sleep(15_000);
        LOG.info("[Phase 1] Complete. Initial stabilization done.");

        // Phase 2: Add consumers (trigger join rebalance)
        int toAdd = consumerCount - initialCount;
        LOG.info("[Phase 2] Adding {} consumers (triggering rebalance)...", toAdd);
        long addStart = System.currentTimeMillis();
        for (int i = initialCount; i < consumerCount; i++) {
            var bc = new BenchmarkConsumer(i, bootstrapServers, groupId, topic,
                    assignmentStrategy, rebalanceLatencies, processingGaps);
            consumers.add(bc);
            executor.submit(bc::run);
        }
        Thread.sleep(15_000);
        LOG.info("[Phase 2] Complete. Join rebalance measured.");

        // Phase 3: Remove consumer (trigger leave rebalance)
        LOG.info("[Phase 3] Removing 1 consumer (triggering rebalance)...");
        consumers.get(0).shutdown();
        Thread.sleep(15_000);
        LOG.info("[Phase 3] Complete. Leave rebalance measured.");

        // Cleanup
        consumers.forEach(BenchmarkConsumer::shutdown);
        executor.shutdown();
        executor.awaitTermination(10, TimeUnit.SECONDS);

        BenchmarkResult result = new BenchmarkResult(name,
                rebalanceLatencies,
                processingGaps,
                consumers.stream().mapToLong(BenchmarkConsumer::getRecordsProcessed).sum()
        );

        LOG.info("Result: avg={:.1f}ms, p99={:.1f}ms, maxGap={:.1f}ms, records={}",
                result.avgRebalanceLatencyMs(), result.p99RebalanceLatencyMs(),
                result.maxProcessingGapMs(), result.totalRecordsProcessed());

        return result;
    }
}
