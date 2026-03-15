package com.frauddetection.sharegroup;

import com.frauddetection.common.KafkaConfig;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

/**
 * Share Group Retry Application.
 *
 * Demonstrates KIP-932 (Queues for Kafka) by launching multiple workers
 * in the same Share Group. Key behaviors demonstrated:
 *
 *   1. Point-to-point delivery: each message goes to exactly ONE worker
 *   2. Per-record acknowledgement: ACCEPT, REJECT, RELEASE
 *   3. Automatic retry: RELEASE'd records are re-delivered to another worker
 *   4. Worker count can exceed partition count (unlike consumer groups)
 */
public class ShareGroupRetryApp {
    private static final Logger LOG = LoggerFactory.getLogger(ShareGroupRetryApp.class);

    public static void main(String[] args) throws InterruptedException {
        String bootstrapServers = System.getenv().getOrDefault(
                "BOOTSTRAP_SERVERS", KafkaConfig.BOOTSTRAP_SERVERS);
        String schemaRegistryUrl = System.getenv().getOrDefault(
                "SCHEMA_REGISTRY_URL", KafkaConfig.SCHEMA_REGISTRY_URL);
        int workerCount = Integer.parseInt(
                System.getenv().getOrDefault("WORKER_COUNT", "3"));

        LOG.info("=== Share Group Retry Application ===");
        LOG.info("Bootstrap servers: {}", bootstrapServers);
        LOG.info("Schema registry:   {}", schemaRegistryUrl);
        LOG.info("Worker count:      {}", workerCount);
        LOG.info("Share group:       fraud-review-share-group");
        LOG.info("Topic:             {}", KafkaConfig.REVIEW_QUEUE_TOPIC);

        ExecutorService executor = Executors.newFixedThreadPool(workerCount);
        List<RetryWorker> workers = new ArrayList<>();

        for (int i = 0; i < workerCount; i++) {
            RetryWorker worker = new RetryWorker(
                    "worker-" + i, bootstrapServers, schemaRegistryUrl,
                    new ReviewService()
            );
            workers.add(worker);
            executor.submit(worker::start);
        }

        LOG.info("All {} workers started", workerCount);

        // Shutdown hook
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            LOG.info("Shutdown requested, stopping workers...");
            workers.forEach(RetryWorker::shutdown);
            executor.shutdown();
            try {
                if (!executor.awaitTermination(10, TimeUnit.SECONDS)) {
                    executor.shutdownNow();
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                executor.shutdownNow();
            }

            // Print per-worker stats
            LOG.info("=== Worker Statistics ===");
            workers.forEach(w -> LOG.info("  {}: {}", w.getWorkerId(), w.getStats()));

            // Close consumers
            workers.forEach(RetryWorker::close);
        }));

        // Keep main alive
        Thread.currentThread().join();
    }
}
