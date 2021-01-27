package org.apache.flink.streaming.connectors.kafka;

import java.io.Serializable;

/**
 * Implement the interface and setKafkaProducerSampleReplayFunction in FlinkKafkaProducer010 or FlinkKafkaTwoClustersProducer010.
 * @param <T>
 */
public interface KafkaProducerSampleReplayFunction<T> extends Serializable {
	/**
	 * Replay the field which is sampled.
	 * For example, sample data by rate 0.1, you may want to replay the data by multiply 10 (1/0.1).
	 * @param value sampled data.
	 * @return replayed data.
	 */
	T replaySample(T value);
}
