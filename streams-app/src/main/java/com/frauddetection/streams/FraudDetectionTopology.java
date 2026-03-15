package com.frauddetection.streams;

import com.frauddetection.avro.CustomerProfile;
import com.frauddetection.avro.FraudAlert;
import com.frauddetection.avro.FraudScore;
import com.frauddetection.avro.TransactionEvent;
import com.frauddetection.common.JacksonSerde;
import com.frauddetection.common.KafkaConfig;
import com.frauddetection.common.SerdeFactory;
import com.frauddetection.streams.processor.GeoAnomalyProcessor;
import com.frauddetection.streams.scoring.FraudScoreAggregator;
import io.confluent.kafka.streams.serdes.avro.SpecificAvroSerde;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.kstream.Branched;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.Grouped;
import org.apache.kafka.streams.kstream.Joined;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.KTable;
import org.apache.kafka.streams.kstream.Materialized;
import org.apache.kafka.streams.kstream.Named;
import org.apache.kafka.streams.kstream.Produced;
import org.apache.kafka.streams.kstream.SlidingWindows;
import org.apache.kafka.streams.kstream.Windowed;
import org.apache.kafka.streams.state.Stores;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.Map;

/**
 * Core Kafka Streams topology for real-time fraud detection.
 *
 * Data flow:
 *   1. Consume transactions (KStream) and customer profiles (KTable)
 *   2. KStream-KTable join to enrich transactions with customer data
 *   3. Sliding window aggregation for velocity detection (5-min window)
 *   4. Geo anomaly detection via custom Processor (Haversine impossible travel)
 *   5. Composite fraud score aggregation
 *   6. Branch routing: HIGH → fraud-alerts, MEDIUM → review-queue, LOW → cleared
 */
public class FraudDetectionTopology {

    private static final Logger LOG = LoggerFactory.getLogger(FraudDetectionTopology.class);

    private static final double HIGH_RISK_THRESHOLD   = 0.75;
    private static final double MEDIUM_RISK_THRESHOLD = 0.40;

    private FraudDetectionTopology() {}

    public static Topology build(String schemaRegistryUrl) {
        StreamsBuilder builder = new StreamsBuilder();

        // --- Serdes ---
        SpecificAvroSerde<TransactionEvent> txnSerde = SerdeFactory.createAvroSerde(schemaRegistryUrl, false);
        SpecificAvroSerde<CustomerProfile> custSerde  = SerdeFactory.createAvroSerde(schemaRegistryUrl, false);
        SpecificAvroSerde<FraudAlert> alertSerde      = SerdeFactory.createAvroSerde(schemaRegistryUrl, false);
        SpecificAvroSerde<FraudScore> scoreSerde      = SerdeFactory.createAvroSerde(schemaRegistryUrl, false);
        var enrichedSerde = new JacksonSerde<>(EnrichedTransaction.class);

        // --- State store for geo anomaly processor ---
        builder.addStateStore(
                Stores.keyValueStoreBuilder(
                        Stores.persistentKeyValueStore(KafkaConfig.FRAUD_SCORES_STORE),
                        Serdes.String(),
                        scoreSerde
                )
        );

        // --- 1. Source: transactions stream keyed by cardId ---
        KStream<String, TransactionEvent> transactions = builder.stream(
                KafkaConfig.TRANSACTIONS_TOPIC,
                Consumed.with(Serdes.String(), txnSerde)
                        .withTimestampExtractor(new TransactionTimestampExtractor())
        );

        // --- 2. Source: customer profiles as KTable (compact topic) ---
        KTable<String, CustomerProfile> customers = builder.table(
                KafkaConfig.CUSTOMERS_TOPIC,
                Consumed.with(Serdes.String(), custSerde),
                Materialized.as(KafkaConfig.CUSTOMER_STORE)
        );

        // --- 3. KStream-KTable join: enrich transactions with customer profile ---
        KStream<String, EnrichedTransaction> enriched = transactions.leftJoin(
                customers,
                EnrichedTransaction::new,
                Joined.with(Serdes.String(), txnSerde, custSerde)
        );

        // --- 4. Sliding window aggregation: velocity count per card (5-min window) ---
        // This creates a windowed KTable. We use it to detect rapid-fire transactions.
        transactions
                .groupByKey(Grouped.with(Serdes.String(), txnSerde))
                .windowedBy(SlidingWindows.ofTimeDifferenceAndGrace(
                        Duration.ofMinutes(5), Duration.ofMinutes(1)))
                .count(Materialized.as(KafkaConfig.VELOCITY_WINDOW_STORE));

        // --- 5. Geo anomaly detection via custom FixedKeyProcessor ---
        KStream<String, EnrichedTransaction> withGeoScore = enriched
                .processValues(
                        GeoAnomalyProcessor::new,
                        Named.as("geo-anomaly-processor"),
                        KafkaConfig.FRAUD_SCORES_STORE
                );

        // --- 6. Score aggregation: combine velocity + geo + amount anomaly ---
        KStream<String, FraudAlert> scoredAlerts = withGeoScore.mapValues(
                (readOnlyKey, enrichedTxn) -> FraudScoreAggregator.score(enrichedTxn)
        );

        // --- 7. Branch by risk level ---
        Map<String, KStream<String, FraudAlert>> branches = scoredAlerts
                .split(Named.as("risk-"))
                .branch((key, alert) -> alert.getFraudScore() >= HIGH_RISK_THRESHOLD,
                        Branched.as("high"))
                .branch((key, alert) -> alert.getFraudScore() >= MEDIUM_RISK_THRESHOLD,
                        Branched.as("medium"))
                .defaultBranch(Branched.as("low"));

        // --- 8. Sink: route to appropriate topics ---
        branches.get("risk-high").to(KafkaConfig.FRAUD_ALERTS_TOPIC,
                Produced.with(Serdes.String(), alertSerde));
        branches.get("risk-medium").to(KafkaConfig.REVIEW_QUEUE_TOPIC,
                Produced.with(Serdes.String(), alertSerde));
        branches.get("risk-low").to(KafkaConfig.CLEARED_TOPIC,
                Produced.with(Serdes.String(), alertSerde));

        Topology topology = builder.build();
        LOG.info("Fraud Detection Topology built:\n{}", topology.describe());
        return topology;
    }
}
