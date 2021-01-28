/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.flink.streaming.connectors.kafka.internal;

import org.apache.flink.annotation.Internal;
import org.apache.flink.api.common.io.ratelimiting.FlinkConnectorRateLimiter;
import org.apache.flink.metrics.MetricGroup;
import org.apache.flink.runtime.metrics.IncrementRecordLatency;
import org.apache.flink.runtime.metrics.IncrementRecordLatencyDistributions;
import org.apache.flink.runtime.metrics.MetricNames;
import org.apache.flink.runtime.metrics.RecordLatency;
import org.apache.flink.streaming.api.functions.AssignerWithPeriodicWatermarks;
import org.apache.flink.streaming.api.functions.AssignerWithPunctuatedWatermarks;
import org.apache.flink.streaming.api.functions.source.SourceFunction.SourceContext;
import org.apache.flink.streaming.api.operators.StreamingRuntimeContext;
import org.apache.flink.streaming.connectors.kafka.ExtractTimestampFunction;
import org.apache.flink.streaming.connectors.kafka.KafkaDeserializationSchema;
import org.apache.flink.streaming.connectors.kafka.KafkaSourceMetricConfig;
import org.apache.flink.streaming.connectors.kafka.KafkaSourceMetrics;
import org.apache.flink.streaming.connectors.kafka.KafkaSourceSampleFunction;
import org.apache.flink.streaming.connectors.kafka.internals.KafkaTopicPartition;
import org.apache.flink.streaming.connectors.kafka.internals.KafkaTopicPartitionState;
import org.apache.flink.streaming.connectors.kafka.internals.metrics.KafkaConsumerMetricConstants;
import org.apache.flink.util.Preconditions;
import org.apache.flink.util.SerializedValue;

import org.apache.flink.shaded.guava18.com.google.common.util.concurrent.RateLimiter;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.TopicPartition;

import javax.annotation.Nullable;

import java.util.HashMap;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.TimeUnit;

/**
 * A fetcher that fetches data from Kafka brokers via the Kafka 0.10 consumer API.
 *
 * <p>This fetcher re-uses basically all functionality of the 0.9 fetcher. It only additionally
 * takes the KafkaRecord-attached timestamp and attaches it to the Flink records.
 *
 * @param <T> The type of elements produced by the fetcher.
 */
@Internal
public class Kafka010Fetcher<T> extends Kafka09Fetcher<T> {

	private RecordLatency kafkaToFlinkRecordLatency;
	private long emitCounter = 0;

	private KafkaSourceMetricConfig<T> kafkaSourceMetricConfig = null;
	private RateLimiter sampleRateLimiter;
	private Map<String, KafkaSourceMetrics> kafkaSourceMetrics;
	private long maxRecordTime = Long.MIN_VALUE;

	public Kafka010Fetcher(
			SourceContext<T> sourceContext,
			Map<KafkaTopicPartition, Long> assignedPartitionsWithInitialOffsets,
			SerializedValue<AssignerWithPeriodicWatermarks<T>> watermarksPeriodic,
			SerializedValue<AssignerWithPunctuatedWatermarks<T>> watermarksPunctuated,
			long partitionIdleTimeout,
			StreamingRuntimeContext runtimeContext,
			KafkaDeserializationSchema<T> deserializer,
			Properties kafkaProperties,
			long pollTimeout,
			MetricGroup subtaskMetricGroup,
			MetricGroup consumerMetricGroup,
			boolean useMetrics,
			FlinkConnectorRateLimiter rateLimiter,
			@Nullable KafkaSourceMetricConfig<T> kafkaSourceMetricConfig,
			KafkaSourceSampleFunction<T> kafkaSourceSampleFunction) throws Exception {
		super(
				sourceContext,
				assignedPartitionsWithInitialOffsets,
				watermarksPeriodic,
				watermarksPunctuated,
				partitionIdleTimeout,
				runtimeContext,
				deserializer,
				kafkaProperties,
				pollTimeout,
				subtaskMetricGroup,
				consumerMetricGroup,
				useMetrics, rateLimiter,
				kafkaSourceSampleFunction);
		Preconditions.checkNotNull(subtaskMetricGroup);

		registerKafkaSourceMetric(subtaskMetricGroup, kafkaSourceMetricConfig);
	}

	@Override
	protected void emitRecord(
			T record,
			KafkaTopicPartitionState<TopicPartition> partition,
			long offset,
			ConsumerRecord<?, ?> consumerRecord) throws Exception {
		partition.setKafkaTimestamp(consumerRecord.timestamp());

		updateKafkaSourceMetric(record, consumerRecord);

		// we attach the Kafka 0.10 timestamp here
		emitRecordWithTimestamp(record, partition, offset, consumerRecord.timestamp());
	}

	/**
	 * This method needs to be overridden because Kafka broke binary compatibility between 0.9 and 0.10,
	 * changing binary signatures.
	 */
	@Override
	protected KafkaConsumerCallBridge010 createCallBridge() {
		return new KafkaConsumerCallBridge010();
	}

	@Override
	protected String getFetcherName() {
		return "Kafka 0.10 Fetcher";
	}

	private void registerKafkaSourceMetric(MetricGroup subtaskMetricGroup, KafkaSourceMetricConfig<T> kafkaSourceMetricConfig) {
		this.kafkaToFlinkRecordLatency = subtaskMetricGroup.gauge(
			KafkaConsumerMetricConstants.KAFKA_TO_FLINK_RECORD_LATENCY,
			new RecordLatency(128));

		if (kafkaSourceMetricConfig != null) {
			int sampleNumberPerMinute = kafkaSourceMetricConfig.getSampleNumberPerMinute();
			this.kafkaSourceMetricConfig = kafkaSourceMetricConfig;
			this.kafkaSourceMetrics = new HashMap<>();
			this.sampleRateLimiter = RateLimiter.create(
				sampleNumberPerMinute / 60.0, 1, TimeUnit.SECONDS);

			MetricGroup kafkaSourceMetricGroup = subtaskMetricGroup.addGroup(MetricNames.KAFKA_TIMESTAMP_TAG);
			for (String timestampTag : kafkaSourceMetricConfig.getExtractTimestampFunctionMap().keySet()) {
				MetricGroup kafkaSourceTimestampTagMetricGroup = kafkaSourceMetricGroup.addGroup(timestampTag);

				IncrementRecordLatency kafkaSourceLatency = kafkaSourceTimestampTagMetricGroup
					.gauge(MetricNames.KAFKA_SOURCE_LATENCY, new IncrementRecordLatency(sampleNumberPerMinute));

				IncrementRecordLatencyDistributions kafkaSourceLatencyDistributions = kafkaSourceTimestampTagMetricGroup
					.gauge(MetricNames.KAFKA_SOURCE_LATENCY_DISTRIBUTIONS, new IncrementRecordLatencyDistributions());

				IncrementRecordLatency kafkaSourceOutOfOrder = kafkaSourceTimestampTagMetricGroup
					.gauge(MetricNames.KAFKA_SOURCE_OUT_OF_ORDER_LATENCY, new IncrementRecordLatency(sampleNumberPerMinute));

				IncrementRecordLatencyDistributions kafkaSourceOutOfOrderDistributions = kafkaSourceTimestampTagMetricGroup
					.gauge(MetricNames.KAFKA_SOURCE_OUT_OF_ORDER_LATENCY_DISTRIBUTIONS, new IncrementRecordLatencyDistributions());

				kafkaSourceMetrics.put(timestampTag, new KafkaSourceMetrics(
					kafkaSourceLatency,
					kafkaSourceLatencyDistributions,
					kafkaSourceOutOfOrder,
					kafkaSourceOutOfOrderDistributions));
			}
		}
	}

	private void updateKafkaSourceMetric(T record, ConsumerRecord<?, ?> consumerRecord) throws Exception {
		if (emitCounter++ % 100 == 0 &&
			consumerRecord.timestamp() != 0) {
			kafkaToFlinkRecordLatency.update(System.currentTimeMillis() - consumerRecord.timestamp());
		}

		if (kafkaSourceMetricConfig != null && sampleRateLimiter != null && sampleRateLimiter.tryAcquire()) {
			long currentSystemTime = System.currentTimeMillis();
			for (Map.Entry<String, ExtractTimestampFunction<T>> entry : kafkaSourceMetricConfig.getExtractTimestampFunctionMap().entrySet()) {
				String timestampTag = entry.getKey();
				ExtractTimestampFunction<T> extractTimestampFunction = entry.getValue();

				KafkaSourceMetrics kafkaSourceMetric = kafkaSourceMetrics.get(timestampTag);
				if (kafkaSourceMetric == null) {
					continue;
				}

				long recordTime = extractTimestampFunction.extractTimestamp(record);

				if (recordTime <= 0) {
					continue;
				}

				long latency = Math.abs(currentSystemTime - recordTime);

				if (recordTime - currentSystemTime <= kafkaSourceMetricConfig.getSyncToleranceTime()) {
					maxRecordTime = Math.max(recordTime, maxRecordTime);
				}
				long outOfOrderLatency = Math.abs(maxRecordTime - recordTime);

				kafkaSourceMetric.updateKafkaSourceLatency(latency);
				kafkaSourceMetric.updateKafkaSourceLatencyDistributions(latency);
				kafkaSourceMetric.updateKafkaSourceOutOfOrderLatency(outOfOrderLatency);
				kafkaSourceMetric.updateKafkaSourceOutOfOrderLatencyDistributions(outOfOrderLatency);
			}
		}
	}
}
