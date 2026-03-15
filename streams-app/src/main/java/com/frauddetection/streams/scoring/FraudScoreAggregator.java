package com.frauddetection.streams.scoring;

import com.frauddetection.avro.FraudAlert;
import com.frauddetection.avro.RiskLevel;
import com.frauddetection.streams.EnrichedTransaction;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

/**
 * Aggregates individual fraud signal scores into a composite fraud score.
 *
 * Weighting:
 *   - Velocity (rapid transactions):    35%
 *   - Geolocation anomaly:              35%
 *   - Amount anomaly:                   30%
 *
 * Risk level thresholds:
 *   - CRITICAL: >= 0.85
 *   - HIGH:     >= 0.75
 *   - MEDIUM:   >= 0.40
 *   - LOW:      < 0.40
 */
public class FraudScoreAggregator {

    private static final double VELOCITY_WEIGHT = 0.35;
    private static final double GEO_WEIGHT      = 0.35;
    private static final double AMOUNT_WEIGHT   = 0.30;

    private FraudScoreAggregator() {}

    public static FraudAlert score(EnrichedTransaction enriched) {
        var txn = enriched.getTransaction();
        var profile = enriched.getCustomerProfile();

        // Amount anomaly score
        double amountScore = computeAmountScore(txn.getAmount(), profile);
        enriched.setAmountAnomalyScore(amountScore);

        // Composite weighted score
        double composite = VELOCITY_WEIGHT * enriched.getVelocityScore()
                         + GEO_WEIGHT * enriched.getGeoAnomalyScore()
                         + AMOUNT_WEIGHT * amountScore;

        composite = Math.min(1.0, Math.max(0.0, composite));

        // Determine risk level
        RiskLevel level;
        if (composite >= 0.85) level = RiskLevel.CRITICAL;
        else if (composite >= 0.75) level = RiskLevel.HIGH;
        else if (composite >= 0.40) level = RiskLevel.MEDIUM;
        else level = RiskLevel.LOW;

        // Collect reasons
        List<CharSequence> reasons = new ArrayList<>();
        if (enriched.getGeoAnomalyScore() > 0.5) reasons.add("IMPOSSIBLE_TRAVEL");
        if (enriched.getVelocityScore() > 0.5) reasons.add("HIGH_VELOCITY");
        if (amountScore > 0.5) reasons.add("UNUSUAL_AMOUNT");
        if (reasons.isEmpty()) reasons.add("NORMAL");

        return FraudAlert.newBuilder()
                .setAlertId(UUID.randomUUID().toString())
                .setTransactionId(txn.getTransactionId().toString())
                .setCardId(txn.getCardId().toString())
                .setCustomerId(txn.getCustomerId().toString())
                .setAmount(txn.getAmount())
                .setFraudScore(composite)
                .setRiskLevel(level)
                .setReasons(reasons)
                .setTransactionTimestamp(txn.getTimestamp())
                .setDetectedAt(Instant.now().toEpochMilli())
                .setMerchantName(txn.getMerchantName().toString())
                .setLatitude(txn.getLatitude())
                .setLongitude(txn.getLongitude())
                .build();
    }

    private static double computeAmountScore(double amount,
                                              com.frauddetection.avro.CustomerProfile profile) {
        if (profile != null && profile.getMaxAmount() > 0) {
            double ratio = amount / profile.getMaxAmount();
            if (ratio > 3.0) return 1.0;
            if (ratio > 2.0) return 0.7;
            if (ratio > 1.5) return 0.4;
            if (ratio > 1.0) return 0.2;
            return 0.0;
        } else {
            // No profile: moderate suspicion for high amounts
            if (amount > 5000) return 0.6;
            if (amount > 1000) return 0.3;
            return 0.0;
        }
    }
}
