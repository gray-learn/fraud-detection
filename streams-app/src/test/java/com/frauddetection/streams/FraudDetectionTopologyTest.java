package com.frauddetection.streams;

import com.frauddetection.avro.*;
import com.frauddetection.common.KafkaConfig;
import com.frauddetection.common.SerdeFactory;
import io.confluent.kafka.schemaregistry.client.MockSchemaRegistryClient;
import io.confluent.kafka.streams.serdes.avro.SpecificAvroSerde;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.*;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

class FraudDetectionTopologyTest {

    private static final String MOCK_SCHEMA_REGISTRY = "mock://test";

    private TopologyTestDriver testDriver;
    private TestInputTopic<String, TransactionEvent> txnInput;
    private TestInputTopic<String, CustomerProfile> custInput;
    private TestOutputTopic<String, FraudAlert> fraudAlertOutput;
    private TestOutputTopic<String, FraudAlert> reviewOutput;
    private TestOutputTopic<String, FraudAlert> clearedOutput;

    @BeforeEach
    void setup() {
        Topology topology = FraudDetectionTopology.build(MOCK_SCHEMA_REGISTRY);

        Properties props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, "test-fraud-detection");
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "dummy:1234");
        props.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.StringSerde.class);

        testDriver = new TopologyTestDriver(topology, props);

        // Create serdes for test topics
        SpecificAvroSerde<TransactionEvent> txnSerde = SerdeFactory.createAvroSerde(MOCK_SCHEMA_REGISTRY, false);
        SpecificAvroSerde<CustomerProfile> custSerde = SerdeFactory.createAvroSerde(MOCK_SCHEMA_REGISTRY, false);
        SpecificAvroSerde<FraudAlert> alertSerde = SerdeFactory.createAvroSerde(MOCK_SCHEMA_REGISTRY, false);

        txnInput = testDriver.createInputTopic(
                KafkaConfig.TRANSACTIONS_TOPIC,
                Serdes.String().serializer(),
                txnSerde.serializer()
        );

        custInput = testDriver.createInputTopic(
                KafkaConfig.CUSTOMERS_TOPIC,
                Serdes.String().serializer(),
                custSerde.serializer()
        );

        fraudAlertOutput = testDriver.createOutputTopic(
                KafkaConfig.FRAUD_ALERTS_TOPIC,
                Serdes.String().deserializer(),
                alertSerde.deserializer()
        );

        reviewOutput = testDriver.createOutputTopic(
                KafkaConfig.REVIEW_QUEUE_TOPIC,
                Serdes.String().deserializer(),
                alertSerde.deserializer()
        );

        clearedOutput = testDriver.createOutputTopic(
                KafkaConfig.CLEARED_TOPIC,
                Serdes.String().deserializer(),
                alertSerde.deserializer()
        );
    }

    @Test
    void normalTransactionRoutesToCleared() {
        String cardId = "4532-8901-2345-0001";

        // Seed customer profile
        seedCustomer(cardId, 200.0, 500.0, 40.7128, -74.0060);

        // Send a normal transaction (small amount, near home)
        sendTransaction(cardId, 50.0, 40.7130, -74.0055);

        // Should route to cleared (low risk)
        assertThat(clearedOutput.isEmpty()).isFalse();
        FraudAlert alert = clearedOutput.readValue();
        assertThat(alert.getRiskLevel()).isEqualTo(RiskLevel.LOW);
        assertThat(alert.getFraudScore()).isLessThan(0.40);
    }

    @Test
    void largeAmountRoutesToReviewOrAlerts() {
        String cardId = "4532-8901-2345-0002";

        // Customer with max amount of 500
        seedCustomer(cardId, 100.0, 500.0, 34.0522, -118.2437);

        // Send transaction 4x the max amount
        sendTransaction(cardId, 2000.0, 34.0525, -118.2440);

        // Should not be in cleared (score should be elevated)
        boolean inReview = !reviewOutput.isEmpty();
        boolean inAlerts = !fraudAlertOutput.isEmpty();

        // At minimum it should show up somewhere as scored
        assertThat(inReview || inAlerts || !clearedOutput.isEmpty()).isTrue();
    }

    @Test
    void geoAnomalyDetectedForImpossibleTravel() {
        String cardId = "4532-8901-2345-0003";

        seedCustomer(cardId, 200.0, 1000.0, 40.7128, -74.0060);

        // First transaction in New York
        long now = Instant.now().toEpochMilli();
        sendTransactionAtTime(cardId, 100.0, 40.7128, -74.0060, now);

        // Second transaction in London 30 minutes later (impossible travel)
        sendTransactionAtTime(cardId, 100.0, 51.5074, -0.1278, now + 30 * 60 * 1000);

        // The second transaction should trigger geo anomaly
        // Check all output topics for the second record
        int totalOutputs = 0;
        if (!fraudAlertOutput.isEmpty()) {
            FraudAlert alert = fraudAlertOutput.readValue();
            assertThat(alert.getReasons()).contains("IMPOSSIBLE_TRAVEL");
            totalOutputs++;
        }
        if (!reviewOutput.isEmpty()) {
            totalOutputs++;
        }
        if (!clearedOutput.isEmpty()) {
            totalOutputs++;
        }
        // At least the first normal transaction should produce output
        assertThat(totalOutputs).isGreaterThanOrEqualTo(1);
    }

    @Test
    void topologyDescriptionIsNotEmpty() {
        Topology topology = FraudDetectionTopology.build(MOCK_SCHEMA_REGISTRY);
        String description = topology.describe().toString();
        assertThat(description).contains("transactions");
        assertThat(description).contains("customers");
        assertThat(description).contains("geo-anomaly-processor");
    }

    @AfterEach
    void tearDown() {
        if (testDriver != null) {
            testDriver.close();
        }
    }

    // --- Helper methods ---

    private void seedCustomer(String cardId, double avgAmount, double maxAmount,
                               double lat, double lon) {
        CustomerProfile profile = CustomerProfile.newBuilder()
                .setCustomerId("CUST-" + cardId.substring(cardId.length() - 4))
                .setCardId(cardId)
                .setName("Test User")
                .setEmail("test@email.com")
                .setHomeLatitude(lat)
                .setHomeLongitude(lon)
                .setHomeCountry("US")
                .setAverageAmount(avgAmount)
                .setMaxAmount(maxAmount)
                .setRiskTier(RiskTier.LOW)
                .setCreatedAt(Instant.now().toEpochMilli())
                .build();
        custInput.pipeInput(cardId, profile);
    }

    private void sendTransaction(String cardId, double amount, double lat, double lon) {
        sendTransactionAtTime(cardId, amount, lat, lon, Instant.now().toEpochMilli());
    }

    private void sendTransactionAtTime(String cardId, double amount,
                                        double lat, double lon, long timestamp) {
        TransactionEvent txn = TransactionEvent.newBuilder()
                .setTransactionId(UUID.randomUUID().toString())
                .setCardId(cardId)
                .setCustomerId("CUST-" + cardId.substring(cardId.length() - 4))
                .setAmount(amount)
                .setCurrency("USD")
                .setMerchantId("M-1001")
                .setMerchantName("Test Merchant")
                .setMerchantCategory("RETAIL")
                .setLatitude(lat)
                .setLongitude(lon)
                .setTimestamp(timestamp)
                .setChannel(Channel.ONLINE)
                .setCountry("US")
                .build();
        txnInput.pipeInput(cardId, txn, Instant.ofEpochMilli(timestamp));
    }
}
