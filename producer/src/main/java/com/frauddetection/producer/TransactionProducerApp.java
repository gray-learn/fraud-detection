package com.frauddetection.producer;

import com.frauddetection.common.KafkaConfig;
import io.micrometer.prometheusmetrics.PrometheusConfig;
import io.micrometer.prometheusmetrics.PrometheusMeterRegistry;
import io.javalin.Javalin;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class TransactionProducerApp {
    private static final Logger LOG = LoggerFactory.getLogger(TransactionProducerApp.class);

    public static void main(String[] args) {
        String bootstrapServers = System.getenv().getOrDefault(
                "BOOTSTRAP_SERVERS", KafkaConfig.BOOTSTRAP_SERVERS);
        String schemaRegistryUrl = System.getenv().getOrDefault(
                "SCHEMA_REGISTRY_URL", KafkaConfig.SCHEMA_REGISTRY_URL);
        int targetTps = Integer.parseInt(
                System.getenv().getOrDefault("TARGET_TPS", "100"));
        double fraudPct = Double.parseDouble(
                System.getenv().getOrDefault("FRAUD_PERCENTAGE", "0.05"));

        LOG.info("=== Transaction Producer ===");
        LOG.info("Bootstrap servers: {}", bootstrapServers);
        LOG.info("Schema registry:   {}", schemaRegistryUrl);
        LOG.info("Target TPS:        {}", targetTps);
        LOG.info("Fraud percentage:  {}%", fraudPct * 100);

        var registry = new PrometheusMeterRegistry(PrometheusConfig.DEFAULT);

        // Metrics endpoint on port 7071
        Javalin.create()
               .get("/prometheus", ctx -> ctx.contentType("text/plain; version=0.0.4")
                                             .result(registry.scrape()))
               .start(7071);
        LOG.info("Prometheus metrics available at http://localhost:7071/prometheus");

        // Seed customer profiles
        LOG.info("Seeding customer profiles...");
        new CustomerProfileSeeder().seed(bootstrapServers, schemaRegistryUrl);

        // Start producing transactions
        try (var producer = new TransactionProducer(bootstrapServers, schemaRegistryUrl,
                                                     targetTps, fraudPct, registry)) {
            Runtime.getRuntime().addShutdownHook(new Thread(() -> {
                LOG.info("Shutdown requested...");
                producer.shutdown();
            }));
            producer.produce();
        }
    }
}
