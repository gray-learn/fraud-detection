package com.frauddetection.producer;

import com.frauddetection.avro.Channel;
import com.frauddetection.avro.CustomerProfile;
import com.frauddetection.avro.RiskTier;
import com.frauddetection.avro.TransactionEvent;

import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ThreadLocalRandom;

public class DataGenerator {

    private static final String[] CARD_IDS = {
        "4532-8901-2345-0001", "4532-8901-2345-0002", "4532-8901-2345-0003",
        "4532-8901-2345-0004", "4532-8901-2345-0005", "4532-8901-2345-0006",
        "4532-8901-2345-0007", "4532-8901-2345-0008", "4532-8901-2345-0009",
        "4532-8901-2345-0010", "4532-8901-2345-0011", "4532-8901-2345-0012",
        "4532-8901-2345-0013", "4532-8901-2345-0014", "4532-8901-2345-0015",
        "4532-8901-2345-0016", "4532-8901-2345-0017", "4532-8901-2345-0018",
        "4532-8901-2345-0019", "4532-8901-2345-0020", "4532-8901-2345-0021",
        "4532-8901-2345-0022", "4532-8901-2345-0023", "4532-8901-2345-0024",
        "4532-8901-2345-0025", "4532-8901-2345-0026", "4532-8901-2345-0027",
        "4532-8901-2345-0028", "4532-8901-2345-0029", "4532-8901-2345-0030",
        "4532-8901-2345-0031", "4532-8901-2345-0032", "4532-8901-2345-0033",
        "4532-8901-2345-0034", "4532-8901-2345-0035", "4532-8901-2345-0036",
        "4532-8901-2345-0037", "4532-8901-2345-0038", "4532-8901-2345-0039",
        "4532-8901-2345-0040", "4532-8901-2345-0041", "4532-8901-2345-0042",
        "4532-8901-2345-0043", "4532-8901-2345-0044", "4532-8901-2345-0045",
        "4532-8901-2345-0046", "4532-8901-2345-0047", "4532-8901-2345-0048",
        "4532-8901-2345-0049", "4532-8901-2345-0050"
    };

    private static final String[] CUSTOMER_IDS = new String[50];
    static {
        for (int i = 0; i < 50; i++) {
            CUSTOMER_IDS[i] = String.format("CUST-%04d", i + 1);
        }
    }

    private static final String[] FIRST_NAMES = {
        "James", "Mary", "Robert", "Patricia", "John", "Jennifer", "Michael", "Linda",
        "David", "Elizabeth", "William", "Barbara", "Richard", "Susan", "Joseph", "Jessica",
        "Thomas", "Sarah", "Christopher", "Karen", "Wei", "Priya", "Akira", "Fatima", "Carlos"
    };

    private static final String[] LAST_NAMES = {
        "Smith", "Johnson", "Williams", "Brown", "Jones", "Garcia", "Miller", "Davis",
        "Rodriguez", "Martinez", "Anderson", "Taylor", "Thomas", "Hernandez", "Moore",
        "Chen", "Patel", "Tanaka", "Al-Rashid", "Silva"
    };

    private static final String[] MERCHANT_NAMES = {
        "Amazon", "Walmart", "Target", "Starbucks", "Shell Gas",
        "Best Buy", "Apple Store", "Uber", "DoorDash", "Netflix",
        "Delta Airlines", "Marriott Hotels", "CVS Pharmacy", "Home Depot", "Costco",
        "Whole Foods", "McDonald's", "Spotify", "Airbnb", "Lyft"
    };

    private static final String[] MERCHANT_CATEGORIES = {
        "RETAIL", "GROCERY", "FOOD_DRINK", "GAS", "ELECTRONICS",
        "TRAVEL", "HOTEL", "TRANSPORT", "ENTERTAINMENT", "HEALTHCARE"
    };

    private static final String[] COUNTRIES = {"US", "US", "US", "US", "CA", "GB", "DE", "JP", "SG", "BR"};

    // City coordinates: {latitude, longitude, country}
    private static final double[][] CITY_COORDS = {
        {40.7128, -74.0060},   // New York
        {34.0522, -118.2437},  // Los Angeles
        {41.8781, -87.6298},   // Chicago
        {29.7604, -95.3698},   // Houston
        {33.4484, -112.0740},  // Phoenix
        {51.5074, -0.1278},    // London
        {48.8566, 2.3522},     // Paris
        {35.6762, 139.6503},   // Tokyo
        {1.3521, 103.8198},    // Singapore
        {-23.5505, -46.6333}   // Sao Paulo
    };

    private static final String[] CITY_COUNTRIES = {
        "US", "US", "US", "US", "US", "GB", "DE", "JP", "SG", "BR"
    };

    private final Map<String, Integer> cardCityIndex = new HashMap<>();

    public DataGenerator() {
        ThreadLocalRandom random = ThreadLocalRandom.current();
        for (String cardId : CARD_IDS) {
            cardCityIndex.put(cardId, random.nextInt(CITY_COORDS.length));
        }
    }

    public TransactionEvent generateNormalTransaction() {
        ThreadLocalRandom random = ThreadLocalRandom.current();
        int cardIdx = random.nextInt(CARD_IDS.length);
        String cardId = CARD_IDS[cardIdx];
        int cityIdx = cardCityIndex.get(cardId);
        double[] home = CITY_COORDS[cityIdx];

        double lat = home[0] + (random.nextGaussian() * 0.05);
        double lon = home[1] + (random.nextGaussian() * 0.05);
        double amount = 10.0 + random.nextDouble() * 200.0;

        return buildTransaction(cardId, CUSTOMER_IDS[cardIdx], amount, lat, lon,
                CITY_COUNTRIES[cityIdx]);
    }

    public List<TransactionEvent> generateVelocityBurst(int count) {
        ThreadLocalRandom random = ThreadLocalRandom.current();
        int cardIdx = random.nextInt(CARD_IDS.length);
        String cardId = CARD_IDS[cardIdx];
        int cityIdx = cardCityIndex.get(cardId);
        double[] home = CITY_COORDS[cityIdx];

        List<TransactionEvent> burst = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            burst.add(buildTransaction(cardId, CUSTOMER_IDS[cardIdx],
                    50 + random.nextDouble() * 150,
                    home[0] + random.nextGaussian() * 0.01,
                    home[1] + random.nextGaussian() * 0.01,
                    CITY_COUNTRIES[cityIdx]));
        }
        return burst;
    }

    public TransactionEvent generateGeoAnomaly() {
        ThreadLocalRandom random = ThreadLocalRandom.current();
        int cardIdx = random.nextInt(CARD_IDS.length);
        String cardId = CARD_IDS[cardIdx];
        int homeCity = cardCityIndex.get(cardId);

        // Pick a city far from home (offset by at least 4)
        int farCity = (homeCity + 4 + random.nextInt(3)) % CITY_COORDS.length;
        double[] farCoords = CITY_COORDS[farCity];

        return buildTransaction(cardId, CUSTOMER_IDS[cardIdx],
                100 + random.nextDouble() * 500,
                farCoords[0], farCoords[1],
                CITY_COUNTRIES[farCity]);
    }

    public TransactionEvent generateLargeAmount() {
        ThreadLocalRandom random = ThreadLocalRandom.current();
        int cardIdx = random.nextInt(CARD_IDS.length);
        String cardId = CARD_IDS[cardIdx];
        int cityIdx = cardCityIndex.get(cardId);
        double[] home = CITY_COORDS[cityIdx];

        double amount = 5000.0 + random.nextDouble() * 15000.0;
        return buildTransaction(cardId, CUSTOMER_IDS[cardIdx], amount,
                home[0], home[1], CITY_COUNTRIES[cityIdx]);
    }

    public CustomerProfile generateCustomerProfile(int index) {
        ThreadLocalRandom random = ThreadLocalRandom.current();
        String cardId = CARD_IDS[index];
        int cityIdx = cardCityIndex.get(cardId);
        double[] home = CITY_COORDS[cityIdx];

        RiskTier tier;
        double avg, max;
        if (index % 5 == 0) {
            tier = RiskTier.HIGH;
            avg = 500 + random.nextDouble() * 1000;
            max = 5000 + random.nextDouble() * 10000;
        } else if (index % 3 == 0) {
            tier = RiskTier.MEDIUM;
            avg = 200 + random.nextDouble() * 500;
            max = 2000 + random.nextDouble() * 5000;
        } else {
            tier = RiskTier.LOW;
            avg = 50 + random.nextDouble() * 200;
            max = 500 + random.nextDouble() * 2000;
        }

        String firstName = FIRST_NAMES[random.nextInt(FIRST_NAMES.length)];
        String lastName = LAST_NAMES[random.nextInt(LAST_NAMES.length)];

        return CustomerProfile.newBuilder()
                .setCustomerId(CUSTOMER_IDS[index])
                .setCardId(cardId)
                .setName(firstName + " " + lastName)
                .setEmail(firstName.toLowerCase() + "." + lastName.toLowerCase() + "@email.com")
                .setHomeLatitude(home[0])
                .setHomeLongitude(home[1])
                .setHomeCountry(CITY_COUNTRIES[cityIdx])
                .setAverageAmount(Math.round(avg * 100.0) / 100.0)
                .setMaxAmount(Math.round(max * 100.0) / 100.0)
                .setRiskTier(tier)
                .setCreatedAt(Instant.now().toEpochMilli())
                .build();
    }

    private TransactionEvent buildTransaction(String cardId, String customerId,
                                               double amount, double lat, double lon,
                                               String country) {
        ThreadLocalRandom random = ThreadLocalRandom.current();
        return TransactionEvent.newBuilder()
                .setTransactionId(UUID.randomUUID().toString())
                .setCardId(cardId)
                .setCustomerId(customerId)
                .setAmount(Math.round(amount * 100.0) / 100.0)
                .setCurrency("USD")
                .setMerchantId("M-" + (1000 + random.nextInt(9000)))
                .setMerchantName(MERCHANT_NAMES[random.nextInt(MERCHANT_NAMES.length)])
                .setMerchantCategory(MERCHANT_CATEGORIES[random.nextInt(MERCHANT_CATEGORIES.length)])
                .setLatitude(lat)
                .setLongitude(lon)
                .setTimestamp(Instant.now().toEpochMilli())
                .setChannel(Channel.values()[random.nextInt(Channel.values().length)])
                .setCountry(country)
                .build();
    }

    public static int getCardCount() {
        return CARD_IDS.length;
    }
}
