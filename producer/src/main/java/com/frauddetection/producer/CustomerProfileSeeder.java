package com.frauddetection.producer;

import com.frauddetection.avro.CustomerProfile;
import com.frauddetection.common.KafkaConfig;
import io.confluent.kafka.serializers.KafkaAvroSerializer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Properties;

public class CustomerProfileSeeder {
    private static final Logger LOG = LoggerFactory.getLogger(CustomerProfileSeeder.class);

    public void seed(String bootstrapServers, String schemaRegistryUrl) {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, KafkaAvroSerializer.class.getName());
        props.put("schema.registry.url", schemaRegistryUrl);
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        props.put(ProducerConfig.CLIENT_ID_CONFIG, "customer-profile-seeder");

        DataGenerator gen = new DataGenerator();
        int count = DataGenerator.getCardCount();

        try (var producer = new KafkaProducer<String, CustomerProfile>(props)) {
            for (int i = 0; i < count; i++) {
                CustomerProfile profile = gen.generateCustomerProfile(i);
                producer.send(new ProducerRecord<>(
                    KafkaConfig.CUSTOMERS_TOPIC,
                    profile.getCardId().toString(),
                    profile
                )).get();
                LOG.info("Seeded customer profile {}/{}: cardId={}, riskTier={}",
                        i + 1, count, profile.getCardId(), profile.getRiskTier());
            }
            LOG.info("Successfully seeded {} customer profiles", count);
        } catch (Exception e) {
            LOG.error("Failed to seed customer profiles", e);
            throw new RuntimeException(e);
        }
    }
}
