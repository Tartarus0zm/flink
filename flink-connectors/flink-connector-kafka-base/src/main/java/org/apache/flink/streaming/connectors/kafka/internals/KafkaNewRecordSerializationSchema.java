package org.apache.flink.streaming.connectors.kafka.internals;

import org.apache.flink.api.common.serialization.SerializationSchema;

import java.util.ArrayList;

public abstract  class KafkaNewRecordSerializationSchema<T> implements SerializationSchema<T> {
	public abstract ArrayList<String> extractTag(T element);
}
