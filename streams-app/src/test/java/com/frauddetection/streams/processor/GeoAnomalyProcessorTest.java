package com.frauddetection.streams.processor;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class GeoAnomalyProcessorTest {

    @Test
    void haversineNewYorkToLondon() {
        // New York (40.7128, -74.0060) to London (51.5074, -0.1278) ≈ 5,570 km
        double distance = GeoAnomalyProcessor.haversine(40.7128, -74.0060, 51.5074, -0.1278);
        assertThat(distance).isBetween(5560.0, 5580.0);
    }

    @Test
    void haversineNewYorkToLosAngeles() {
        // New York to Los Angeles ≈ 3,944 km
        double distance = GeoAnomalyProcessor.haversine(40.7128, -74.0060, 34.0522, -118.2437);
        assertThat(distance).isBetween(3930.0, 3960.0);
    }

    @Test
    void haversineSameLocation() {
        double distance = GeoAnomalyProcessor.haversine(40.7128, -74.0060, 40.7128, -74.0060);
        assertThat(distance).isEqualTo(0.0);
    }

    @Test
    void haversineNearbyLocations() {
        // Two points ~5km apart within New York
        double distance = GeoAnomalyProcessor.haversine(40.7128, -74.0060, 40.7580, -73.9855);
        assertThat(distance).isBetween(4.0, 6.0);
    }

    @Test
    void haversineSingaporeToTokyo() {
        // Singapore (1.3521, 103.8198) to Tokyo (35.6762, 139.6503) ≈ 5,316 km
        double distance = GeoAnomalyProcessor.haversine(1.3521, 103.8198, 35.6762, 139.6503);
        assertThat(distance).isBetween(5300.0, 5330.0);
    }
}
