package org.apache.flink.streaming.connectors.kafka;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.io.ratelimiting.FlinkConnectorRateLimiter;
import org.apache.flink.streaming.api.functions.AssignerWithPeriodicWatermarks;
import org.apache.flink.streaming.api.functions.AssignerWithPunctuatedWatermarks;
import org.apache.flink.streaming.connectors.kafka.internals.KafkaTopicPartition;

import java.util.Map;

public interface FlinkUnifiedKafkaConsumer<T> {

	/**
	 * offset recovery strategy at job start.
	 */
	FlinkUnifiedKafkaConsumer<T> setStartFromTimestamp(long startupOffsetsTimestamp);
	FlinkUnifiedKafkaConsumer<T> setStartFromEarliest();
	FlinkUnifiedKafkaConsumer<T> setStartFromLatest();
	FlinkUnifiedKafkaConsumer<T> setStartFromGroupOffsets();
	FlinkUnifiedKafkaConsumer<T> setStartFromSpecificOffsets(Map<KafkaTopicPartition, Long> specificStartupOffsets);

	/** Watermark Strategy. */
	FlinkUnifiedKafkaConsumer<T> assignTimestampsAndWatermarks(WatermarkStrategy<T> watermarkStrategy);
	@Deprecated
	FlinkUnifiedKafkaConsumer<T> assignTimestampsAndWatermarks(AssignerWithPunctuatedWatermarks<T> assigner);
	@Deprecated
	FlinkUnifiedKafkaConsumer<T> assignTimestampsAndWatermarks(AssignerWithPeriodicWatermarks<T> assigner);

	/** checkpoint  */
	FlinkUnifiedKafkaConsumer<T> disableFilterRestoredPartitionsWithSubscribedTopics();
	FlinkUnifiedKafkaConsumer<T> setCommitOffsetsPeriodAfterCheckpointDynamicDisabled(long commitOffsetsPeriod);
	FlinkUnifiedKafkaConsumer<T> setCommitOffsetsOnCheckpoints(boolean commitOnCheckpoints);

	/** Rate Limiter & Sample Strategy. */
	void setKafkaSourceSampleFunction(KafkaSourceSampleFunction<T> kafkaSourceSampleFunction);
	default void setRateLimiter(FlinkConnectorRateLimiter kafkaRateLimiter) {
		throw new UnsupportedOperationException();
	}
	default FlinkConnectorRateLimiter getRateLimiter() {
		throw new UnsupportedOperationException();
	}

	FlinkUnifiedKafkaConsumer<T> enableDataDecryption();
	FlinkUnifiedKafkaConsumer<T> enableKafkaSourceMetric(KafkaSourceMetricConfig<T> kafkaSourceMetricConfig);
}
