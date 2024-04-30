package org.apache.flink.streaming.connectors.kafka.internals;

import org.apache.flink.api.common.serialization.SerializationSchema;

import java.util.List;

/**
 * KafkaTagRecordSerializationSchema is support kafka new record format.
 */
public interface KafkaTagRecordSerializationSchema<T> extends SerializationSchema<T> {

	/**
	 * Getting tag information from data.
	 */
	default List<String> tags(T element) {
		return null;
	}
}
