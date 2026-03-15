package com.frauddetection.sharegroup;

import com.frauddetection.avro.FraudAlert;
import com.frauddetection.common.KafkaConfig;
import io.confluent.kafka.serializers.KafkaAvroDeserializer;
import io.confluent.kafka.serializers.KafkaAvroDeserializerConfig;
import org.apache.kafka.clients.consumer.AcknowledgeType;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaShareConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.Collections;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Share Group consumer worker that processes fraud alerts from the review-queue topic.
 *
 * Uses KIP-932 Share Groups for point-to-point delivery:
 *   - Each message is delivered to exactly ONE worker (not broadcast)
 *   - Per-record acknowledgement: ACCEPT, REJECT, or RELEASE
 *   - RELEASE'd records are re-delivered to another worker (retry semantics)
 *   - Multiple workers can consume the same partition concurrently
 */
public class RetryWorker implements AutoCloseable {
    private static final Logger LOG = LoggerFactory.getLogger(RetryWorker.class);

    private final KafkaShareConsumer<String, FraudAlert> consumer;
    private final AtomicBoolean running = new AtomicBoolean(true);
    private final String workerId;
    private final ReviewService reviewService;

    private final AtomicInteger processedCount = new AtomicInteger(0);
    private final AtomicInteger acceptedCount = new AtomicInteger(0);
    private final AtomicInteger rejectedCount = new AtomicInteger(0);
    private final AtomicInteger releasedCount = new AtomicInteger(0);

    public RetryWorker(String workerId, String bootstrapServers, String schemaRegistryUrl,
                       ReviewService reviewService) {
        this.workerId = workerId;
        this.reviewService = reviewService;

        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "fraud-review-share-group");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, KafkaAvroDeserializer.class.getName());
        props.put(KafkaAvroDeserializerConfig.SCHEMA_REGISTRY_URL_CONFIG, schemaRegistryUrl);
        props.put(KafkaAvroDeserializerConfig.SPECIFIC_AVRO_READER_CONFIG, true);

        this.consumer = new KafkaShareConsumer<>(props);
    }

    public void start() {
        consumer.subscribe(Collections.singletonList(KafkaConfig.REVIEW_QUEUE_TOPIC));
        LOG.info("[Worker-{}] Started, consuming from {} via Share Group",
                workerId, KafkaConfig.REVIEW_QUEUE_TOPIC);

        while (running.get()) {
            ConsumerRecords<String, FraudAlert> records = consumer.poll(Duration.ofMillis(500));

            for (ConsumerRecord<String, FraudAlert> record : records) {
                processedCount.incrementAndGet();
                FraudAlert alert = record.value();
                LOG.info("[Worker-{}] Processing alert {} for card {} (score={}, partition={}, offset={})",
                        workerId, alert.getAlertId(), alert.getCardId(),
                        String.format("%.2f", alert.getFraudScore()),
                        record.partition(), record.offset());

                try {
                    ReviewResult result = reviewService.review(alert);

                    switch (result) {
                        case CONFIRMED_FRAUD -> {
                            consumer.acknowledge(record, AcknowledgeType.ACCEPT);
                            acceptedCount.incrementAndGet();
                            LOG.info("[Worker-{}] ACCEPTED (confirmed fraud): {} score={}",
                                    workerId, alert.getAlertId(),
                                    String.format("%.2f", alert.getFraudScore()));
                        }
                        case FALSE_POSITIVE -> {
                            consumer.acknowledge(record, AcknowledgeType.ACCEPT);
                            acceptedCount.incrementAndGet();
                            LOG.info("[Worker-{}] ACCEPTED (false positive resolved): {}",
                                    workerId, alert.getAlertId());
                        }
                        case NEEDS_RETRY -> {
                            consumer.acknowledge(record, AcknowledgeType.RELEASE);
                            releasedCount.incrementAndGet();
                            LOG.warn("[Worker-{}] RELEASED for retry: {}",
                                    workerId, alert.getAlertId());
                        }
                        case UNPROCESSABLE -> {
                            consumer.acknowledge(record, AcknowledgeType.REJECT);
                            rejectedCount.incrementAndGet();
                            LOG.error("[Worker-{}] REJECTED (unprocessable): {}",
                                    workerId, alert.getAlertId());
                        }
                    }
                } catch (Exception e) {
                    LOG.error("[Worker-{}] Error processing {}, releasing for retry",
                            workerId, alert.getAlertId(), e);
                    consumer.acknowledge(record, AcknowledgeType.RELEASE);
                    releasedCount.incrementAndGet();
                }
            }

            if (!records.isEmpty()) {
                consumer.commitSync();
            }
        }

        LOG.info("[Worker-{}] Shutting down. Stats: {}", workerId, getStats());
    }

    public void shutdown() {
        running.set(false);
    }

    @Override
    public void close() {
        consumer.close();
    }

    public Map<String, Integer> getStats() {
        return Map.of(
                "workerId", workerId.hashCode(),
                "processed", processedCount.get(),
                "accepted", acceptedCount.get(),
                "rejected", rejectedCount.get(),
                "released", releasedCount.get()
        );
    }

    public String getWorkerId() {
        return workerId;
    }
}
