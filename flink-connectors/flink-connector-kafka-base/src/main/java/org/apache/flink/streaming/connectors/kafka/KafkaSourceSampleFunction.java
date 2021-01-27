package org.apache.flink.streaming.connectors.kafka;

import java.io.Serializable;

/**
 * Users implement the interface and setKafkaSourceSampleFunction in FlinkKafkaConsumer010.
 * Flink will do sample based on the function.
 * @param <T>
 */
public interface KafkaSourceSampleFunction<T> extends Serializable {
	/**
	 * Whether the data is a sample.
	 * @param data the input user data.
	 * @return true if data is a sample.
	 */
	boolean isSample(T data);
}
