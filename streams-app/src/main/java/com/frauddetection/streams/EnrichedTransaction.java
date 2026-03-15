package com.frauddetection.streams;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.frauddetection.avro.CustomerProfile;
import com.frauddetection.avro.TransactionEvent;

@JsonIgnoreProperties(ignoreUnknown = true)
public class EnrichedTransaction {
    private TransactionEvent transaction;
    private CustomerProfile customerProfile;
    private double geoAnomalyScore;
    private double velocityScore;
    private double amountAnomalyScore;

    public EnrichedTransaction() {}

    public EnrichedTransaction(TransactionEvent transaction, CustomerProfile customerProfile) {
        this.transaction = transaction;
        this.customerProfile = customerProfile;
    }

    public TransactionEvent getTransaction() {
        return transaction;
    }

    public void setTransaction(TransactionEvent transaction) {
        this.transaction = transaction;
    }

    public CustomerProfile getCustomerProfile() {
        return customerProfile;
    }

    public void setCustomerProfile(CustomerProfile customerProfile) {
        this.customerProfile = customerProfile;
    }

    public double getGeoAnomalyScore() {
        return geoAnomalyScore;
    }

    public void setGeoAnomalyScore(double geoAnomalyScore) {
        this.geoAnomalyScore = geoAnomalyScore;
    }

    public double getVelocityScore() {
        return velocityScore;
    }

    public void setVelocityScore(double velocityScore) {
        this.velocityScore = velocityScore;
    }

    public double getAmountAnomalyScore() {
        return amountAnomalyScore;
    }

    public void setAmountAnomalyScore(double amountAnomalyScore) {
        this.amountAnomalyScore = amountAnomalyScore;
    }

    @Override
    public String toString() {
        return "EnrichedTransaction{" +
                "txnId=" + (transaction != null ? transaction.getTransactionId() : "null") +
                ", cardId=" + (transaction != null ? transaction.getCardId() : "null") +
                ", geoScore=" + geoAnomalyScore +
                ", velocityScore=" + velocityScore +
                ", amountScore=" + amountAnomalyScore +
                '}';
    }
}
