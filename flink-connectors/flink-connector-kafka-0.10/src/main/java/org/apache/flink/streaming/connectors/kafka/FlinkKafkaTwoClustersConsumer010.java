package org.apache.flink.streaming.connectors.kafka;

import org.apache.flink.api.common.serialization.DeserializationSchema;
import org.apache.flink.streaming.api.functions.AssignerWithPeriodicWatermarks;
import org.apache.flink.streaming.api.functions.source.MultipleSourceFunctions;
import org.apache.flink.streaming.api.functions.source.SourceFunction;
import org.apache.flink.streaming.connectors.kafka.internal.KafkaConsumerThread;
import org.apache.flink.streaming.connectors.kafka.internals.KafkaTopicPartition;

import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Properties;

/**
 * Consume the same topic in different clusters.
 * You can use getKafkaConsumer0 and getKafkaConsumer1 which is standard FlinkKafkaConsumer010 for more.
 * @param <T>
 */
public class FlinkKafkaTwoClustersConsumer010<T> extends MultipleSourceFunctions<T> {
	private static final long DEFAULT_PARTITION_IDLE_TIMEOUT = 60 * 1000;

	private FlinkKafkaConsumer010<T> kafkaConsumer0;
	private FlinkKafkaConsumer010<T> kafkaConsumer1;

	public FlinkKafkaTwoClustersConsumer010(String topic, DeserializationSchema<T> deserializer,
											Properties props0, Properties props1, int parallelism) {
		this(topic, deserializer, props0, props1);
		setParallelism(parallelism);
	}

	public FlinkKafkaTwoClustersConsumer010(String topic, DeserializationSchema<T> deserializer,
											Properties props0, Properties props1) {
		checkAndSetProperties(props0, props1);

		kafkaConsumer0 = new FlinkKafkaConsumer010<>(topic, deserializer, props0);
		kafkaConsumer1 = new FlinkKafkaConsumer010<>(topic, deserializer, props1);
	}

	private void checkAndSetProperties(Properties props0, Properties props1) {
		if (!Objects.equals(props0.getProperty(KafkaConsumerThread.KAFKA_CONSUMER_FAIL_CHECK_THRESHOLD),
			props1.getProperty(KafkaConsumerThread.KAFKA_CONSUMER_FAIL_CHECK_THRESHOLD))) {
			throw new IllegalArgumentException(KafkaConsumerThread.KAFKA_CONSUMER_FAIL_CHECK_THRESHOLD + " not equals.");
		}
		if (!Objects.equals(props0.getProperty(KafkaConsumerThread.KAFKA_CONSUMER_FAIL_CHECK_INTERVAL),
			props1.getProperty(KafkaConsumerThread.KAFKA_CONSUMER_FAIL_CHECK_INTERVAL))) {
			throw new IllegalArgumentException(KafkaConsumerThread.KAFKA_CONSUMER_FAIL_CHECK_INTERVAL + " not equals.");
		}

		props0.setProperty(FlinkKafkaConsumerBase.TWO_CLUSTERS_CONSUMER, "true");
		props1.setProperty(FlinkKafkaConsumerBase.TWO_CLUSTERS_CONSUMER, "true");
	}

	@Override
	public List<SourceFunction<T>> getSourceFunctions() {
		return Arrays.asList(kafkaConsumer0, kafkaConsumer1);
	}

	public FlinkKafkaConsumer010<T> getKafkaConsumer0() {
		return kafkaConsumer0;
	}

	public FlinkKafkaConsumer010<T> getKafkaConsumer1() {
		return kafkaConsumer1;
	}

	public FlinkKafkaTwoClustersConsumer010<T> assignTimestampsAndWatermarks(
		AssignerWithPeriodicWatermarks<T> assigner) {
		kafkaConsumer0.assignTimestampsAndWatermarks(assigner);
		kafkaConsumer1.assignTimestampsAndWatermarks(assigner);

		if (kafkaConsumer0.getPartitionIdleTimeout() == FlinkKafkaConsumerBase.PARTITION_IDLE_DISABLED
			&& kafkaConsumer1.getPartitionIdleTimeout() == FlinkKafkaConsumerBase.PARTITION_IDLE_DISABLED) {
			setPartitionIdleTimeout(DEFAULT_PARTITION_IDLE_TIMEOUT);
		}
		return this;
	}

	// Be careful that the earliest position may be different for two clusters's topics.
	public FlinkKafkaTwoClustersConsumer010<T> setStartFromEarliest() {
		kafkaConsumer0.setStartFromEarliest();
		kafkaConsumer1.setStartFromEarliest();
		return this;
	}

	public FlinkKafkaTwoClustersConsumer010<T> setStartFromLatest() {
		kafkaConsumer0.setStartFromLatest();
		kafkaConsumer1.setStartFromLatest();
		return this;
	}

	public FlinkKafkaTwoClustersConsumer010<T> setStartFromTimestamp(long startupOffsetsTimestamp) {
		kafkaConsumer0.setStartFromTimestamp(startupOffsetsTimestamp);
		kafkaConsumer1.setStartFromTimestamp(startupOffsetsTimestamp);
		return this;
	}

	public FlinkKafkaTwoClustersConsumer010<T> setStartFromSpecificOffsets(
		Map<KafkaTopicPartition, Long> specificStartupOffsets0,
		Map<KafkaTopicPartition, Long> specificStartupOffsets1) {
		kafkaConsumer0.setStartFromSpecificOffsets(specificStartupOffsets0);
		kafkaConsumer1.setStartFromSpecificOffsets(specificStartupOffsets1);
		return this;
	}

	public FlinkKafkaTwoClustersConsumer010<T> setStartFromGroupOffsets() {
		kafkaConsumer0.setStartFromGroupOffsets();
		kafkaConsumer1.setStartFromGroupOffsets();
		return this;
	}

	public FlinkKafkaTwoClustersConsumer010<T> enableDataDecryption() {
		kafkaConsumer0.enableDataDecryption();
		kafkaConsumer1.enableDataDecryption();
		return this;
	}

	public FlinkKafkaTwoClustersConsumer010<T> setPartitionIdleTimeout(long partitionIdleTimeout) {
		kafkaConsumer0.setPartitionIdleTimeout(partitionIdleTimeout);
		kafkaConsumer1.setPartitionIdleTimeout(partitionIdleTimeout);
		return this;
	}

	public FlinkKafkaTwoClustersConsumer010<T> setCommitOffsetsOnCheckpoints(boolean commitOnCheckpoints) {
		kafkaConsumer0.setCommitOffsetsOnCheckpoints(commitOnCheckpoints);
		kafkaConsumer1.setCommitOffsetsOnCheckpoints(commitOnCheckpoints);
		return this;
	}

	public FlinkKafkaTwoClustersConsumer010<T> enableKafkaSourceMetric(KafkaSourceMetricConfig<T> kafkaSourceMetricConfig) {
		kafkaConsumer0.enableKafkaSourceMetric(kafkaSourceMetricConfig);
		kafkaConsumer1.enableKafkaSourceMetric(kafkaSourceMetricConfig);
		return this;
	}

	public FlinkKafkaTwoClustersConsumer010<T> setKafkaSourceSampleFunction(KafkaSourceSampleFunction<T> kafkaSourceSampleFunction) {
		kafkaConsumer0.setKafkaSourceSampleFunction(kafkaSourceSampleFunction);
		kafkaConsumer1.setKafkaSourceSampleFunction(kafkaSourceSampleFunction);
		return this;
	}
}
