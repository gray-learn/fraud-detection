package com.frauddetection.benchmark;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

public class BenchmarkConsumer {
    private static final Logger LOG = LoggerFactory.getLogger(BenchmarkConsumer.class);

    private final int id;
    private final KafkaConsumer<String, String> consumer;
    private final AtomicBoolean running = new AtomicBoolean(true);
    private final AtomicLong recordsProcessed = new AtomicLong(0);
    private final List<Long> rebalanceLatencies;
    private final List<Long> processingGaps;
    private volatile long lastProcessedTime = 0;

    public BenchmarkConsumer(int id, String bootstrapServers, String groupId,
                              String topic, String assignmentStrategy,
                              List<Long> rebalanceLatencies, List<Long> processingGaps) {
        this.id = id;
        this.rebalanceLatencies = rebalanceLatencies;
        this.processingGaps = processingGaps;

        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 100);

        if (assignmentStrategy != null) {
            // Classic protocol with specified strategy
            props.put(ConsumerConfig.PARTITION_ASSIGNMENT_STRATEGY_CONFIG, assignmentStrategy);
        } else {
            // KIP-848: server-side rebalance protocol
            props.put("group.protocol", "consumer");
        }

        this.consumer = new KafkaConsumer<>(props);
        consumer.subscribe(Collections.singletonList(topic), new TimingRebalanceListener());
    }

    public void run() {
        LOG.info("[Consumer-{}] Started", id);
        try {
            while (running.get()) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(100));
                for (var record : records) {
                    recordsProcessed.incrementAndGet();
                    long now = System.currentTimeMillis();
                    if (lastProcessedTime > 0) {
                        long gap = now - lastProcessedTime;
                        if (gap > 1000) {
                            processingGaps.add(gap);
                            LOG.debug("[Consumer-{}] Processing gap: {}ms", id, gap);
                        }
                    }
                    lastProcessedTime = now;
                }
            }
        } finally {
            consumer.close();
            LOG.info("[Consumer-{}] Stopped. Records processed: {}", id, recordsProcessed.get());
        }
    }

    public void shutdown() {
        running.set(false);
    }

    public long getRecordsProcessed() {
        return recordsProcessed.get();
    }

    private class TimingRebalanceListener implements ConsumerRebalanceListener {
        private long revokeStart;

        @Override
        public void onPartitionsRevoked(Collection<TopicPartition> partitions) {
            revokeStart = System.currentTimeMillis();
            LOG.info("[Consumer-{}] Partitions revoked: {} (count={})",
                    id, partitions, partitions.size());
        }

        @Override
        public void onPartitionsAssigned(Collection<TopicPartition> partitions) {
            if (revokeStart > 0) {
                long latency = System.currentTimeMillis() - revokeStart;
                rebalanceLatencies.add(latency);
                LOG.info("[Consumer-{}] Partitions assigned: {} (count={}, rebalance={}ms)",
                        id, partitions, partitions.size(), latency);
            } else {
                LOG.info("[Consumer-{}] Initial assignment: {} (count={})",
                        id, partitions, partitions.size());
            }
        }
    }
}
