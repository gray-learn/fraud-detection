package com.frauddetection.producer;

import com.frauddetection.avro.TransactionEvent;
import com.frauddetection.common.KafkaConfig;
import io.confluent.kafka.serializers.KafkaAvroSerializer;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Properties;
import java.util.concurrent.atomic.AtomicBoolean;

public class TransactionProducer implements AutoCloseable {
    private static final Logger LOG = LoggerFactory.getLogger(TransactionProducer.class);

    private final KafkaProducer<String, TransactionEvent> producer;
    private final DataGenerator dataGenerator;
    private final AtomicBoolean running = new AtomicBoolean(true);
    private final int targetTps;
    private final double fraudPercentage;
    private final Counter sentCounter;
    private final Counter fraudInjectedCounter;

    public TransactionProducer(String bootstrapServers, String schemaRegistryUrl,
                                int targetTps, double fraudPercentage,
                                MeterRegistry meterRegistry) {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, KafkaAvroSerializer.class.getName());
        props.put("schema.registry.url", schemaRegistryUrl);
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        props.put(ProducerConfig.LINGER_MS_CONFIG, 5);
        props.put(ProducerConfig.BATCH_SIZE_CONFIG, 16384);
        props.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, "zstd");
        props.put(ProducerConfig.CLIENT_ID_CONFIG, "fraud-detection-producer");

        this.producer = new KafkaProducer<>(props);
        this.dataGenerator = new DataGenerator();
        this.targetTps = targetTps;
        this.fraudPercentage = fraudPercentage;
        this.sentCounter = Counter.builder("producer.transactions.sent")
                .description("Total transactions sent")
                .register(meterRegistry);
        this.fraudInjectedCounter = Counter.builder("producer.fraud.injected")
                .description("Total fraudulent transactions injected")
                .register(meterRegistry);
    }

    public void produce() {
        LOG.info("Starting producer at {} TPS with {}% fraud injection",
                targetTps, fraudPercentage * 100);

        long intervalNanos = 1_000_000_000L / targetTps;
        long nextSendTime = System.nanoTime();
        long messageCount = 0;
        long lastLogTime = System.currentTimeMillis();

        while (running.get()) {
            long now = System.nanoTime();
            if (now < nextSendTime) {
                Thread.onSpinWait();
                continue;
            }
            nextSendTime += intervalNanos;

            if (Math.random() < fraudPercentage) {
                double r = Math.random();
                if (r < 0.4) {
                    // Velocity burst: 5 rapid transactions on same card
                    var burst = dataGenerator.generateVelocityBurst(5);
                    burst.forEach(this::send);
                    fraudInjectedCounter.increment(5);
                    messageCount += 5;
                } else if (r < 0.7) {
                    // Geo anomaly: transaction from impossible location
                    send(dataGenerator.generateGeoAnomaly());
                    fraudInjectedCounter.increment();
                    messageCount++;
                } else {
                    // Large amount: unusually high transaction
                    send(dataGenerator.generateLargeAmount());
                    fraudInjectedCounter.increment();
                    messageCount++;
                }
            } else {
                send(dataGenerator.generateNormalTransaction());
                messageCount++;
            }

            // Log throughput every 10 seconds
            long currentTime = System.currentTimeMillis();
            if (currentTime - lastLogTime >= 10_000) {
                LOG.info("Produced {} total messages (target: {} TPS)", messageCount, targetTps);
                lastLogTime = currentTime;
            }
        }

        producer.flush();
        LOG.info("Producer stopped. Total messages sent: {}", messageCount);
    }

    private void send(TransactionEvent event) {
        ProducerRecord<String, TransactionEvent> record =
                new ProducerRecord<>(KafkaConfig.TRANSACTIONS_TOPIC,
                        event.getCardId().toString(), event);
        producer.send(record, (metadata, exception) -> {
            if (exception != null) {
                LOG.error("Failed to send transaction {}", event.getTransactionId(), exception);
            } else {
                sentCounter.increment();
            }
        });
    }

    public void shutdown() {
        running.set(false);
    }

    @Override
    public void close() {
        producer.close();
    }
}
