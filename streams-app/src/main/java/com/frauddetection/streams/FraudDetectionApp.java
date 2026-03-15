package com.frauddetection.streams;

import com.frauddetection.common.KafkaConfig;
import com.frauddetection.streams.api.InteractiveQueriesServer;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.Topology;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Properties;

public class FraudDetectionApp {
    private static final Logger LOG = LoggerFactory.getLogger(FraudDetectionApp.class);

    public static void main(String[] args) {
        String bootstrapServers = System.getenv().getOrDefault(
                "BOOTSTRAP_SERVERS", KafkaConfig.BOOTSTRAP_SERVERS);
        String schemaRegistryUrl = System.getenv().getOrDefault(
                "SCHEMA_REGISTRY_URL", KafkaConfig.SCHEMA_REGISTRY_URL);
        int restPort = Integer.parseInt(
                System.getenv().getOrDefault("REST_PORT", "7077"));

        LOG.info("=== Fraud Detection Streams App ===");
        LOG.info("Bootstrap servers: {}", bootstrapServers);
        LOG.info("Schema registry:   {}", schemaRegistryUrl);

        Properties props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, "fraud-detection-streams");
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(StreamsConfig.PROCESSING_GUARANTEE_CONFIG, StreamsConfig.EXACTLY_ONCE_V2);
        props.put(StreamsConfig.COMMIT_INTERVAL_MS_CONFIG, 100);
        props.put(StreamsConfig.NUM_STREAM_THREADS_CONFIG, 3);
        props.put(StreamsConfig.REPLICATION_FACTOR_CONFIG, 3);
        String stateDir = System.getenv().getOrDefault("STATE_DIR",
                System.getProperty("user.dir") + "/data/kafka-streams-state");
        props.put(StreamsConfig.STATE_DIR_CONFIG, stateDir);

        Topology topology = FraudDetectionTopology.build(schemaRegistryUrl);
        KafkaStreams streams = new KafkaStreams(topology, props);

        // State listener for logging
        streams.setStateListener((newState, oldState) ->
                LOG.info("Streams state changed: {} -> {}", oldState, newState));

        // Uncaught exception handler
        streams.setUncaughtExceptionHandler(exception -> {
            LOG.error("Uncaught exception in streams thread", exception);
            return org.apache.kafka.streams.errors.StreamsUncaughtExceptionHandler
                    .StreamThreadExceptionResponse.REPLACE_THREAD;
        });

        // Start streams
        streams.start();
        LOG.info("Kafka Streams started");

        // Start Interactive Queries REST server
        var queryServer = new InteractiveQueriesServer(streams, restPort, schemaRegistryUrl);
        LOG.info("Interactive Queries REST API started on port {}", restPort);

        // Graceful shutdown
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            LOG.info("Shutdown requested...");
            queryServer.stop();
            streams.close();
            LOG.info("Shutdown complete");
        }));
    }
}
