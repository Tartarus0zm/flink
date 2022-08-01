package org.apache.flink.streaming.connectors.kafka.internals;

import org.apache.flink.api.common.serialization.SerializationSchema;

import org.apache.kafka.clients.producer.ProducerRecord;

/**
 * KafkaNewRecordSerializationSchema is support kafka new record format.
 */
public interface KafkaNewRecordSerializationSchema<T> extends SerializationSchema<T> {
	default ProducerRecord<byte[], byte[]> wrap(ProducerRecord<byte[], byte[]> record, T element){
		return record;
	}
}
