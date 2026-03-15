package com.frauddetection.benchmark;

import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Collections;
import java.util.Properties;
import java.util.concurrent.ExecutionException;

public class TopicManager {
    private static final Logger LOG = LoggerFactory.getLogger(TopicManager.class);

    public static void createTopic(String bootstrapServers, String topicName,
                                    int partitions, short replicationFactor) {
        Properties props = new Properties();
        props.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);

        try (AdminClient admin = AdminClient.create(props)) {
            NewTopic topic = new NewTopic(topicName, partitions, replicationFactor);
            admin.createTopics(Collections.singleton(topic)).all().get();
            LOG.info("Created topic '{}' with {} partitions", topicName, partitions);
        } catch (ExecutionException e) {
            if (e.getCause() instanceof org.apache.kafka.common.errors.TopicExistsException) {
                LOG.info("Topic '{}' already exists", topicName);
            } else {
                throw new RuntimeException("Failed to create topic: " + topicName, e);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException("Interrupted while creating topic", e);
        }
    }

    public static void seedTopic(String bootstrapServers, String topicName, int messageCount) {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.LINGER_MS_CONFIG, 5);
        props.put(ProducerConfig.BATCH_SIZE_CONFIG, 16384);

        try (var producer = new KafkaProducer<String, String>(props)) {
            for (int i = 0; i < messageCount; i++) {
                producer.send(new ProducerRecord<>(topicName,
                        "key-" + (i % 100), "benchmark-message-" + i));
            }
            producer.flush();
            LOG.info("Seeded {} messages to topic '{}'", messageCount, topicName);
        }
    }
}
