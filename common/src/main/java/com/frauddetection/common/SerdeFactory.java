package com.frauddetection.common;

import io.confluent.kafka.serializers.AbstractKafkaSchemaSerDeConfig;
import io.confluent.kafka.streams.serdes.avro.SpecificAvroSerde;
import org.apache.avro.specific.SpecificRecord;

import java.util.Map;

public final class SerdeFactory {
    private SerdeFactory() {}

    public static <T extends SpecificRecord> SpecificAvroSerde<T> createAvroSerde(
            String schemaRegistryUrl, boolean isKey) {
        var serde = new SpecificAvroSerde<T>();
        serde.configure(
            Map.of(AbstractKafkaSchemaSerDeConfig.SCHEMA_REGISTRY_URL_CONFIG, schemaRegistryUrl),
            isKey
        );
        return serde;
    }
}
