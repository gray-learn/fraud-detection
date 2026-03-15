package com.frauddetection.sharegroup;

import com.frauddetection.avro.FraudAlert;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.atomic.AtomicInteger;

/**
 * Simulated fraud review service.
 *
 * In production, this would call an external fraud investigation API
 * or rules engine. Here it simulates:
 *   - 20% transient failures (NEEDS_RETRY) to demonstrate Share Group retry semantics
 *   - Score-based routing for remaining cases
 */
public class ReviewService {
    private static final Logger LOG = LoggerFactory.getLogger(ReviewService.class);

    private final AtomicInteger callCount = new AtomicInteger(0);

    public ReviewResult review(FraudAlert alert) {
        int count = callCount.incrementAndGet();

        // Simulate transient failures (20%)
        if (count % 5 == 0) {
            LOG.debug("Simulated transient failure for alert {}", alert.getAlertId());
            return ReviewResult.NEEDS_RETRY;
        }

        double score = alert.getFraudScore();
        if (score >= 0.85) {
            return ReviewResult.CONFIRMED_FRAUD;
        }
        if (score >= 0.60) {
            return ReviewResult.FALSE_POSITIVE;
        }
        if (score >= 0.40) {
            return ReviewResult.NEEDS_RETRY;
        }
        return ReviewResult.UNPROCESSABLE;
    }
}
