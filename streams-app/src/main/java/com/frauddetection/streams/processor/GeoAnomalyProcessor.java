package com.frauddetection.streams.processor;

import com.frauddetection.avro.FraudScore;
import com.frauddetection.common.KafkaConfig;
import com.frauddetection.streams.EnrichedTransaction;
import org.apache.kafka.streams.processor.api.ContextualFixedKeyProcessor;
import org.apache.kafka.streams.processor.api.FixedKeyProcessorContext;
import org.apache.kafka.streams.processor.api.FixedKeyRecord;
import org.apache.kafka.streams.state.KeyValueStore;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Detects geolocation anomalies using the Haversine formula.
 *
 * Compares each transaction's location against the card's last-known location
 * stored in a persistent state store. If the implied travel speed exceeds
 * physically possible thresholds, it assigns a high geo anomaly score.
 *
 * Thresholds:
 *   > 900 km/h  → score 1.0 (impossible by ground travel)
 *   > 500 km/h  → score 0.7 (suspicious)
 *   > 200 km/h  → score 0.3 (mild concern)
 */
public class GeoAnomalyProcessor
        extends ContextualFixedKeyProcessor<String, EnrichedTransaction, EnrichedTransaction> {

    private static final Logger LOG = LoggerFactory.getLogger(GeoAnomalyProcessor.class);
    private KeyValueStore<String, FraudScore> scoreStore;

    @Override
    public void init(FixedKeyProcessorContext<String, EnrichedTransaction> context) {
        super.init(context);
        this.scoreStore = context.getStateStore(KafkaConfig.FRAUD_SCORES_STORE);
    }

    @Override
    public void process(FixedKeyRecord<String, EnrichedTransaction> record) {
        String cardId = record.key();
        EnrichedTransaction enriched = record.value();
        var txn = enriched.getTransaction();

        FraudScore lastScore = scoreStore.get(cardId);
        double geoScore = 0.0;

        if (lastScore != null) {
            double distanceKm = haversine(
                    lastScore.getLastLatitude(), lastScore.getLastLongitude(),
                    txn.getLatitude(), txn.getLongitude()
            );
            long timeDeltaMs = txn.getTimestamp() - lastScore.getLastTimestamp();
            double timeDeltaHours = timeDeltaMs / (1000.0 * 60 * 60);

            if (timeDeltaHours > 0.001) { // More than ~3.6 seconds
                double impliedSpeedKmh = distanceKm / timeDeltaHours;

                if (impliedSpeedKmh > 900) {
                    geoScore = 1.0;
                    LOG.debug("IMPOSSIBLE TRAVEL: card={}, distance={:.0f}km in {:.1f}h = {:.0f}km/h",
                            cardId, distanceKm, timeDeltaHours, impliedSpeedKmh);
                } else if (impliedSpeedKmh > 500) {
                    geoScore = 0.7;
                } else if (impliedSpeedKmh > 200) {
                    geoScore = 0.3;
                }
            } else if (distanceKm > 10) {
                // Nearly simultaneous transactions at different locations
                geoScore = 1.0;
            }
        }

        enriched.setGeoAnomalyScore(geoScore);

        // Update last-known location in state store
        FraudScore updatedScore = FraudScore.newBuilder()
                .setCardId(cardId)
                .setVelocityCount(lastScore != null ? lastScore.getVelocityCount() : 0)
                .setVelocityScore(lastScore != null ? lastScore.getVelocityScore() : 0.0)
                .setAmountAnomalyScore(0.0)
                .setGeoAnomalyScore(geoScore)
                .setCompositeScore(0.0)
                .setWindowStartMs(0L)
                .setWindowEndMs(0L)
                .setLastTransactionId(txn.getTransactionId().toString())
                .setLastLatitude(txn.getLatitude())
                .setLastLongitude(txn.getLongitude())
                .setLastTimestamp(txn.getTimestamp())
                .build();
        scoreStore.put(cardId, updatedScore);

        context().forward(record.withValue(enriched));
    }

    /**
     * Haversine formula: distance between two lat/lon points in kilometers.
     */
    static double haversine(double lat1, double lon1, double lat2, double lon2) {
        final double R = 6371.0; // Earth's radius in km
        double dLat = Math.toRadians(lat2 - lat1);
        double dLon = Math.toRadians(lon2 - lon1);
        double a = Math.sin(dLat / 2) * Math.sin(dLat / 2)
                 + Math.cos(Math.toRadians(lat1)) * Math.cos(Math.toRadians(lat2))
                 * Math.sin(dLon / 2) * Math.sin(dLon / 2);
        double c = 2 * Math.atan2(Math.sqrt(a), Math.sqrt(1 - a));
        return R * c;
    }
}
