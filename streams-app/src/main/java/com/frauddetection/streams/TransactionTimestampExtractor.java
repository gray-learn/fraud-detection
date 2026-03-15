package com.frauddetection.streams;

import com.frauddetection.avro.TransactionEvent;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.streams.processor.TimestampExtractor;

/**
 * Extracts event time from TransactionEvent.timestamp field
 * for event-time processing semantics in the streams topology.
 */
public class TransactionTimestampExtractor implements TimestampExtractor {
    @Override
    public long extract(ConsumerRecord<Object, Object> record, long partitionTime) {
        if (record.value() instanceof TransactionEvent txn) {
            long timestamp = txn.getTimestamp();
            if (timestamp > 0) {
                return timestamp;
            }
        }
        return partitionTime;
    }
}
