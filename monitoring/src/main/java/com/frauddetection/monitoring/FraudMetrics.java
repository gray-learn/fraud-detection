package com.frauddetection.monitoring;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.DistributionSummary;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;

/**
 * Centralized fraud detection metrics using Micrometer.
 * Registered with a PrometheusMeterRegistry for Prometheus scraping.
 */
public class FraudMetrics {
    private final Counter alertsHigh;
    private final Counter alertsMedium;
    private final Counter alertsLow;
    private final Counter alertsCritical;
    private final DistributionSummary fraudScores;
    private final Timer processingLatency;

    public FraudMetrics(MeterRegistry registry) {
        this.alertsCritical = Counter.builder("fraud_alerts_total")
                .tag("risk", "CRITICAL")
                .description("Total fraud alerts by risk level")
                .register(registry);
        this.alertsHigh = Counter.builder("fraud_alerts_total")
                .tag("risk", "HIGH")
                .description("Total fraud alerts by risk level")
                .register(registry);
        this.alertsMedium = Counter.builder("fraud_alerts_total")
                .tag("risk", "MEDIUM")
                .description("Total fraud alerts by risk level")
                .register(registry);
        this.alertsLow = Counter.builder("fraud_alerts_total")
                .tag("risk", "LOW")
                .description("Total fraud alerts by risk level")
                .register(registry);

        this.fraudScores = DistributionSummary.builder("fraud_score")
                .description("Distribution of computed fraud scores")
                .publishPercentileHistogram()
                .register(registry);

        this.processingLatency = Timer.builder("fraud_processing_latency")
                .description("End-to-end fraud processing latency")
                .publishPercentileHistogram()
                .register(registry);
    }

    public void recordAlert(String riskLevel, double score) {
        fraudScores.record(score);
        switch (riskLevel) {
            case "CRITICAL" -> alertsCritical.increment();
            case "HIGH" -> alertsHigh.increment();
            case "MEDIUM" -> alertsMedium.increment();
            default -> alertsLow.increment();
        }
    }

    public Timer.Sample startTimer() {
        return Timer.start();
    }

    public void stopTimer(Timer.Sample sample) {
        sample.stop(processingLatency);
    }

    public Counter getAlertsHigh() { return alertsHigh; }
    public Counter getAlertsMedium() { return alertsMedium; }
    public Counter getAlertsLow() { return alertsLow; }
    public Counter getAlertsCritical() { return alertsCritical; }
}
