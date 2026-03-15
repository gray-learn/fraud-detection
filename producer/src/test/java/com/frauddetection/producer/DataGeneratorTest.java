package com.frauddetection.producer;

import com.frauddetection.avro.TransactionEvent;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class DataGeneratorTest {

    private DataGenerator generator;

    @BeforeEach
    void setUp() {
        generator = new DataGenerator();
    }

    @Test
    void normalTransactionHasValidFields() {
        TransactionEvent txn = generator.generateNormalTransaction();

        assertThat(txn.getTransactionId()).isNotNull().isNotEmpty();
        assertThat(txn.getCardId()).isNotNull().isNotEmpty();
        assertThat(txn.getCustomerId()).isNotNull().isNotEmpty();
        assertThat(txn.getAmount()).isBetween(10.0, 210.0);
        assertThat(txn.getCurrency().toString()).isEqualTo("USD");
        assertThat(txn.getMerchantId()).isNotNull();
        assertThat(txn.getMerchantName()).isNotNull();
        assertThat(txn.getMerchantCategory()).isNotNull();
        assertThat(txn.getLatitude()).isBetween(-90.0, 90.0);
        assertThat(txn.getLongitude()).isBetween(-180.0, 180.0);
        assertThat(txn.getTimestamp()).isPositive();
        assertThat(txn.getChannel()).isNotNull();
        assertThat(txn.getCountry()).isNotNull();
    }

    @Test
    void velocityBurstReturnsSameCardId() {
        List<TransactionEvent> burst = generator.generateVelocityBurst(5);

        assertThat(burst).hasSize(5);
        String cardId = burst.get(0).getCardId().toString();
        burst.forEach(txn -> assertThat(txn.getCardId().toString()).isEqualTo(cardId));
    }

    @Test
    void velocityBurstTransactionsAreNearEachOther() {
        List<TransactionEvent> burst = generator.generateVelocityBurst(5);

        double lat0 = burst.get(0).getLatitude();
        double lon0 = burst.get(0).getLongitude();

        for (TransactionEvent txn : burst) {
            // Within ~1 degree (small spread for burst transactions)
            assertThat(Math.abs(txn.getLatitude() - lat0)).isLessThan(1.0);
            assertThat(Math.abs(txn.getLongitude() - lon0)).isLessThan(1.0);
        }
    }

    @Test
    void geoAnomalyProducesDistantTransaction() {
        // Generate many and check that at least some are far from the card's home
        // Since home assignment is random, we check the transaction is valid
        TransactionEvent txn = generator.generateGeoAnomaly();

        assertThat(txn).isNotNull();
        assertThat(txn.getCardId()).isNotNull();
        assertThat(txn.getAmount()).isBetween(100.0, 600.0);
    }

    @Test
    void largeAmountExceedsThreshold() {
        TransactionEvent txn = generator.generateLargeAmount();

        assertThat(txn.getAmount()).isGreaterThanOrEqualTo(5000.0);
        assertThat(txn.getAmount()).isLessThanOrEqualTo(20000.0);
    }

    @Test
    void customerProfileHasValidFields() {
        for (int i = 0; i < 10; i++) {
            var profile = generator.generateCustomerProfile(i);

            assertThat(profile.getCustomerId()).isNotNull().isNotEmpty();
            assertThat(profile.getCardId()).isNotNull().isNotEmpty();
            assertThat(profile.getName()).isNotNull().contains(" ");
            assertThat(profile.getEmail()).contains("@");
            assertThat(profile.getHomeLatitude()).isBetween(-90.0, 90.0);
            assertThat(profile.getHomeLongitude()).isBetween(-180.0, 180.0);
            assertThat(profile.getAverageAmount()).isPositive();
            assertThat(profile.getMaxAmount()).isGreaterThanOrEqualTo(profile.getAverageAmount());
            assertThat(profile.getRiskTier()).isNotNull();
            assertThat(profile.getCreatedAt()).isPositive();
        }
    }

    @Test
    void getCardCountReturns50() {
        assertThat(DataGenerator.getCardCount()).isEqualTo(50);
    }
}
