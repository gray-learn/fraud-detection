package com.frauddetection.common;

public final class KafkaConfig {
    private KafkaConfig() {}

    // Topics
    public static final String TRANSACTIONS_TOPIC = "transactions";
    public static final String CUSTOMERS_TOPIC    = "customers";
    public static final String FRAUD_ALERTS_TOPIC = "fraud-alerts";
    public static final String REVIEW_QUEUE_TOPIC = "review-queue";
    public static final String CLEARED_TOPIC      = "cleared";

    // Defaults
    public static final String BOOTSTRAP_SERVERS  = "localhost:9092,localhost:9093,localhost:9094";
    public static final String SCHEMA_REGISTRY_URL = "http://localhost:8081";

    // State stores
    public static final String FRAUD_SCORES_STORE    = "fraud-scores-store";
    public static final String VELOCITY_WINDOW_STORE = "velocity-window-store";
    public static final String CUSTOMER_STORE        = "customer-store";
}
