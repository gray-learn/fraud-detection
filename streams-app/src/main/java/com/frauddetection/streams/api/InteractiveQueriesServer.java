package com.frauddetection.streams.api;

import com.frauddetection.avro.FraudScore;
import com.frauddetection.common.KafkaConfig;
import io.javalin.Javalin;
import io.javalin.http.Context;
import io.micrometer.prometheusmetrics.PrometheusConfig;
import io.micrometer.prometheusmetrics.PrometheusMeterRegistry;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StoreQueryParameters;
import org.apache.kafka.streams.state.QueryableStoreTypes;
import org.apache.kafka.streams.state.ReadOnlyKeyValueStore;
import org.apache.kafka.streams.state.ReadOnlyWindowStore;
import org.apache.kafka.streams.state.WindowStoreIterator;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * REST API server exposing Kafka Streams Interactive Queries.
 *
 * Endpoints:
 *   GET /api/scores/{cardId}   - Real-time fraud risk score for a card
 *   GET /api/velocity/{cardId} - Transaction velocity windows for a card
 *   GET /api/topology          - Streams topology description
 *   GET /api/stats             - Stream processing statistics
 *   GET /prometheus            - Prometheus metrics scrape endpoint
 */
public class InteractiveQueriesServer {

    private static final Logger LOG = LoggerFactory.getLogger(InteractiveQueriesServer.class);

    private final KafkaStreams streams;
    private final Javalin app;
    private final PrometheusMeterRegistry metricsRegistry;

    public InteractiveQueriesServer(KafkaStreams streams, int port, String schemaRegistryUrl) {
        this.streams = streams;
        this.metricsRegistry = new PrometheusMeterRegistry(PrometheusConfig.DEFAULT);

        // Bind JVM metrics
        new io.micrometer.core.instrument.binder.jvm.JvmMemoryMetrics().bindTo(metricsRegistry);
        new io.micrometer.core.instrument.binder.jvm.JvmGcMetrics().bindTo(metricsRegistry);
        new io.micrometer.core.instrument.binder.jvm.JvmThreadMetrics().bindTo(metricsRegistry);

        this.app = Javalin.create();

        // Routes
        app.get("/api/scores/{cardId}",   this::getScore);
        app.get("/api/velocity/{cardId}", this::getVelocity);
        app.get("/api/topology",          this::getTopology);
        app.get("/api/stats",             this::getStats);
        app.get("/prometheus",            this::getMetrics);
        app.get("/api/health",            ctx -> ctx.json(Map.of(
                "status", "UP",
                "streamsState", streams.state().name()
        )));

        app.start(port);
        LOG.info("Interactive Queries server started on port {}", port);
    }

    private void getScore(Context ctx) {
        String cardId = ctx.pathParam("cardId");
        try {
            ReadOnlyKeyValueStore<String, FraudScore> store = streams.store(
                    StoreQueryParameters.fromNameAndType(
                            KafkaConfig.FRAUD_SCORES_STORE,
                            QueryableStoreTypes.keyValueStore()
                    )
            );
            FraudScore score = store.get(cardId);
            if (score != null) {
                Map<String, Object> response = new LinkedHashMap<>();
                response.put("cardId", score.getCardId().toString());
                response.put("compositeScore", score.getCompositeScore());
                response.put("velocityScore", score.getVelocityScore());
                response.put("geoAnomalyScore", score.getGeoAnomalyScore());
                response.put("amountAnomalyScore", score.getAmountAnomalyScore());
                response.put("velocityCount", score.getVelocityCount());
                response.put("lastTransactionId", score.getLastTransactionId().toString());
                response.put("lastLatitude", score.getLastLatitude());
                response.put("lastLongitude", score.getLastLongitude());
                response.put("lastTimestamp", Instant.ofEpochMilli(score.getLastTimestamp()).toString());
                ctx.json(response);
            } else {
                ctx.status(404).json(Map.of("error", "No score found for card: " + cardId));
            }
        } catch (Exception e) {
            LOG.error("Error querying score for card {}", cardId, e);
            ctx.status(503).json(Map.of(
                    "error", "Store not available",
                    "streamsState", streams.state().name()
            ));
        }
    }

    private void getVelocity(Context ctx) {
        String cardId = ctx.pathParam("cardId");
        try {
            ReadOnlyWindowStore<String, Long> store = streams.store(
                    StoreQueryParameters.fromNameAndType(
                            KafkaConfig.VELOCITY_WINDOW_STORE,
                            QueryableStoreTypes.windowStore()
                    )
            );

            Instant from = Instant.now().minusSeconds(600);
            Instant to = Instant.now();
            var results = new ArrayList<Map<String, Object>>();

            try (WindowStoreIterator<Long> iter = store.fetch(cardId, from, to)) {
                iter.forEachRemaining(kv -> results.add(Map.of(
                        "windowStart", Instant.ofEpochMilli(kv.key).toString(),
                        "count", kv.value
                )));
            }

            ctx.json(Map.of("cardId", cardId, "windows", results));
        } catch (Exception e) {
            LOG.error("Error querying velocity for card {}", cardId, e);
            ctx.status(503).json(Map.of("error", "Store not available"));
        }
    }

    private void getTopology(Context ctx) {
        var metadata = streams.metadataForLocalThreads();
        ctx.contentType("text/plain").result(metadata.toString());
    }

    private void getStats(Context ctx) {
        var stats = new HashMap<String, Object>();
        stats.put("state", streams.state().name());
        stats.put("threadCount", streams.metadataForLocalThreads().size());

        var metrics = streams.metrics();
        var streamMetrics = new HashMap<String, Object>();
        metrics.forEach((name, metric) -> {
            String metricName = name.name();
            if (metricName.contains("process-rate") ||
                metricName.contains("records-consumed") ||
                metricName.contains("records-produced") ||
                metricName.contains("commit-rate")) {
                streamMetrics.put(name.group() + "." + metricName,
                        metric.metricValue());
            }
        });
        stats.put("metrics", streamMetrics);
        ctx.json(stats);
    }

    private void getMetrics(Context ctx) {
        ctx.contentType("text/plain; version=0.0.4; charset=utf-8")
           .result(metricsRegistry.scrape());
    }

    public void stop() {
        app.stop();
    }
}
