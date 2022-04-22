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
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.io.ratelimiting.FlinkConnectorRateLimiter;
import org.apache.flink.metrics.MetricGroup;
import org.apache.flink.runtime.util.ReservedGlobalAggregateName;
import org.apache.flink.streaming.api.functions.source.SourceFunction.SourceContext;
import org.apache.flink.streaming.api.operators.StreamingRuntimeContext;
import org.apache.flink.streaming.connectors.kafka.KafkaDeserializationSchema;
import org.apache.flink.streaming.connectors.kafka.KafkaSourceSampleFunction;
import org.apache.flink.streaming.connectors.kafka.internals.AbstractFetcher;
import org.apache.flink.streaming.connectors.kafka.internals.KafkaCommitCallback;
import org.apache.flink.streaming.connectors.kafka.internals.KafkaTopicPartition;
import org.apache.flink.streaming.connectors.kafka.internals.KafkaTopicPartitionState;
import org.apache.flink.util.SerializedValue;

import com.kuaishou.keycenter.security.CoderException;
import com.kuaishou.keycenter.security.KeyExchangeEncryptor;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nonnull;

import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;

import static org.apache.flink.util.Preconditions.checkState;

/**
 * A fetcher that fetches data from Kafka brokers via the Kafka 0.9 consumer API.
 *
 * @param <T> The type of elements produced by the fetcher.
 */
@Internal
public class Kafka09Fetcher<T> extends AbstractFetcher<T, TopicPartition> {

	protected static final Logger LOG = LoggerFactory.getLogger(Kafka09Fetcher.class);

	private static final String NULL_DECRYPTOR = "Decryptor is null for topic ";

	// ------------------------------------------------------------------------

	/** The schema to convert between Kafka's byte messages, and Flink's objects. */
	protected final KafkaDeserializationSchema<T> deserializer;

	/** The handover of data and exceptions between the consumer thread and the task thread. */
	protected final Handover handover;

	/** The thread that runs the actual KafkaConsumer and hand the record batches to this fetcher. */
	private final KafkaConsumerThread consumerThread;

	/** Flag to mark the main work loop as alive. */
	protected volatile boolean running = true;

	final Set<Integer> lossIndexSet = new HashSet<>();

	KafkaSourceSampleFunction<T> kafkaSourceSampleFunction;

	// ------------------------------------------------------------------------

	public Kafka09Fetcher(
			SourceContext<T> sourceContext,
			Map<KafkaTopicPartition, Long> assignedPartitionsWithInitialOffsets,
			SerializedValue<WatermarkStrategy<T>> watermarkStrategy,
			StreamingRuntimeContext runtimeContext,
			KafkaDeserializationSchema<T> deserializer,
			Properties kafkaProperties,
			long pollTimeout,
			MetricGroup subtaskMetricGroup,
			MetricGroup consumerMetricGroup,
			boolean useMetrics,
			FlinkConnectorRateLimiter rateLimiter,
			KafkaSourceSampleFunction<T> kafkaSourceSampleFunction) throws Exception {
		super(
				sourceContext,
				assignedPartitionsWithInitialOffsets,
				watermarkStrategy,
				runtimeContext,
				consumerMetricGroup,
				useMetrics);

		this.deserializer = deserializer;
		this.handover = new Handover();
		setBrokerList(kafkaProperties.getProperty("bootstrap.servers"));
		this.consumerThread = initKafkaConsumerThread(kafkaProperties, runtimeContext, pollTimeout, useMetrics, consumerMetricGroup, subtaskMetricGroup, rateLimiter);
		this.kafkaSourceSampleFunction = kafkaSourceSampleFunction;
		if (kafkaSourceSampleFunction != null) {
			LOG.info("kafkaSourceSampleFunction is {}", kafkaSourceSampleFunction);
		}
	}

	public Kafka09Fetcher(
		SourceContext<T> sourceContext,
		Map<KafkaTopicPartition, Long> assignedPartitionsWithInitialOffsets,
		SerializedValue<WatermarkStrategy<T>> watermarkStrategy,
		StreamingRuntimeContext runtimeContext,
		KafkaDeserializationSchema<T> deserializer,
		Properties kafkaProperties,
		long pollTimeout,
		MetricGroup subtaskMetricGroup,
		MetricGroup consumerMetricGroup,
		boolean useMetrics,
		FlinkConnectorRateLimiter rateLimiter,
		KafkaSourceSampleFunction<T> kafkaSourceSampleFunction,
		boolean createConsumerThread) throws Exception {
		super(
			sourceContext,
			assignedPartitionsWithInitialOffsets,
			watermarkStrategy,
			runtimeContext,
			consumerMetricGroup,
			useMetrics);

		this.deserializer = deserializer;
		this.handover = new Handover();
		setBrokerList(kafkaProperties.getProperty("bootstrap.servers"));
		if (createConsumerThread) {
			this.consumerThread = initKafkaConsumerThread(kafkaProperties, runtimeContext, pollTimeout, useMetrics, consumerMetricGroup, subtaskMetricGroup, rateLimiter);
		} else {
			this.consumerThread = null;
		}

		this.kafkaSourceSampleFunction = kafkaSourceSampleFunction;
		if (kafkaSourceSampleFunction != null) {
			LOG.info("kafkaSourceSampleFunction is {}", kafkaSourceSampleFunction);
		}
	}

	public KafkaConsumerThread initKafkaConsumerThread(
		Properties kafkaProperties,
		StreamingRuntimeContext runtimeContext,
		long pollTimeout,
		boolean useMetrics,
		MetricGroup consumerMetricGroup,
		MetricGroup subtaskMetricGroup,
		FlinkConnectorRateLimiter rateLimiter) {
		KafkaConsumerThread consumerThread = new KafkaConsumerThread(
			LOG,
			handover,
			kafkaProperties,
			unassignedPartitionsQueue,
			createCallBridge(),
			getFetcherName() + " for " + runtimeContext.getTaskNameWithSubtasks(),
			runtimeContext.getGlobalAggregateManager(),
			pollTimeout,
			useMetrics,
			consumerMetricGroup,
			subtaskMetricGroup,
			rateLimiter);
		return consumerThread;
	}

	// ------------------------------------------------------------------------
	//  Fetcher work methods
	// ------------------------------------------------------------------------

	@Override
	public void runFetchLoop() throws Exception {
		try {
			final Handover handover = this.handover;

			// kick off the actual Kafka consumer
			consumerThread.start();

			while (running) {
				checkProgress();

				// this blocks until we get the next records
				// it automatically re-throws exceptions encountered in the consumer thread
				final ConsumerRecords<byte[], byte[]> records = handover.pollNext();

				// get the records for each topic partition
				for (KafkaTopicPartitionState<T, TopicPartition> partition : subscribedPartitionStates()) {

					List<ConsumerRecord<byte[], byte[]>> partitionRecords =
							records.records(partition.getKafkaPartitionHandle());

					initLossIndexSet(partitionRecords.size());
					int index = 0;
					for (ConsumerRecord<byte[], byte[]> record : partitionRecords) {
						if (samplingLossRate > 0 && lossIndexSet.contains(index++)) {
							continue;
						}

						T value = deserialize(record);

						if (kafkaSourceSampleFunction != null && !kafkaSourceSampleFunction.isSample(value)) {
							// No continue here because offset will be set in emitRecord.
							value = null;
						}

						if (deserializer.isEndOfStream(value)) {
							// end of stream signaled
							running = false;
							break;
						}

						limitSpeed();
						// emit the actual record. this also updates offset state atomically
						// and deals with timestamps and watermark generation
						if (!running) {
							break;
						}
						emitRecord(value, partition, record.offset(), record);
						if (isSeekToEnd()) {
							consumerThread.setSeekToEnd(true);
							setSeekToEnd(false);
							LOG.warn("trigger consumer thread seek to end, set the fetcher's flag to false.");
						}
					}
				}
			}
		}
		finally {
			// this signals the consumer thread that no more work is to be done
			consumerThread.shutdown();
		}

		// on a clean exit, wait for the runner thread
		try {
			consumerThread.join();
		}
		catch (InterruptedException e) {
			// may be the result of a wake-up interruption after an exception.
			// we ignore this here and only restore the interruption state
			Thread.currentThread().interrupt();
		}
	}

	public void checkProgress() {
		long currentTime = System.currentTimeMillis();
		long currentProgress = getProgress();
		long sleepTime = 0;

		synchronized (alignLock) {
			if (isFast(currentTime, currentProgress)) {
				if (speedCounter.isStopped()) {
					LOG.warn("speedCounter is stopped by other thread. Maybe source is reporting to master.");
				} else {
					speedCounter.stop(currentTime, currentProgress);
					sleepTime = sourceAlignInfo.getTargetProcessingTime() - currentTime;

					LOG.info("currentProgress is {}, sourceAlignInfo is {}, sleepTime is {}",
						currentProgress, sourceAlignInfo, sleepTime);
				}
			}
		}

		if (sleepTime > 0) {
			try {
				Thread.sleep(sleepTime);
			} catch (InterruptedException e) {
				LOG.warn("System sleep failed when slow down", e);
			}
		}
	}

	private boolean isFast(long currentTime, long currentProgress) {
		return currentTime < sourceAlignInfo.getTargetProcessingTime()
			&& currentProgress > sourceAlignInfo.getTargetProgress();
	}

	public T deserialize(ConsumerRecord<byte[], byte[]> record) throws Exception {
		try {
			return deserializer.deserialize(decryptRecordValue(record));
		} catch (Exception e) {
			if (maxFailDeserializedRecordNum <= 0
				|| e instanceof RuntimeException && e.getMessage() != null && e.getMessage().contains(NULL_DECRYPTOR)) {
				throw e;
			}

			int totalFailDeserializedRecordNum = globalAggregateManager.updateGlobalAggregate(
				ReservedGlobalAggregateName.TOTAL_FAIL_DESERIALIZED_RECORD_NUM.toString(), null, null);
			LOG.warn("Fail to deserialize ConsumerRecord, totalFailDeserializedRecordNum is {}, " +
				"maxFailDeserializedRecordNum is {}", totalFailDeserializedRecordNum, maxFailDeserializedRecordNum);

			if (totalFailDeserializedRecordNum > maxFailDeserializedRecordNum) {
				throw e;
			} else {
				return null;
			}
		}
	}

	public void initLossIndexSet(int size) {
		if (samplingLossRate > 0) {
			if (!lossIndexSet.isEmpty()) {
				lossIndexSet.clear();
			}

			int lossNum = (int) (size * samplingLossRate);
			while (lossIndexSet.size() < lossNum) {
				lossIndexSet.add((int) (Math.random() * size));
			}
		}
	}

	public void limitSpeed() {
		getInputCounter().count();
		if (getRateLimiter() != null) {
			getRateLimiter().acquire();
		}
	}

	private ConsumerRecord<byte[], byte[]> decryptRecordValue(ConsumerRecord<byte[], byte[]> record)
		throws CoderException {
		if (enableDataDecryption) {
			KeyExchangeEncryptor decryptor = decryptors.get(record.topic());

			if (decryptor == null) {
				throw new RuntimeException(NULL_DECRYPTOR + record.topic());
			}

			return new ConsumerRecord<>(record.topic(), record.partition(), record.offset(),
				record.key(), decryptor.decrypt(record.value()));
		} else {
			return record;
		}
	}

	@Override
	public void cancel() {
		// flag the main thread to exit. A thread interrupt will come anyways.
		running = false;
		handover.close();
		consumerThread.shutdown();
	}

	// ------------------------------------------------------------------------
	//  The below methods are overridden in the 0.10 fetcher, which otherwise
	//   reuses most of the 0.9 fetcher behavior
	// ------------------------------------------------------------------------

	protected void emitRecord(
			T record,
			KafkaTopicPartitionState<T, TopicPartition> partition,
			long offset,
			@SuppressWarnings("UnusedParameters") ConsumerRecord<?, ?> consumerRecord) throws Exception {

		// the 0.9 Fetcher does not try to extract a timestamp
		emitRecord(record, partition, offset);
	}

	/**
	 * Gets the name of this fetcher, for thread naming and logging purposes.
	 */
	protected String getFetcherName() {
		return "Kafka 0.9 Fetcher";
	}

	protected KafkaConsumerCallBridge09 createCallBridge() {
		return new KafkaConsumerCallBridge09();
	}

	// ------------------------------------------------------------------------
	//  Implement Methods of the AbstractFetcher
	// ------------------------------------------------------------------------

	@Override
	public TopicPartition createKafkaPartitionHandle(KafkaTopicPartition partition) {
		return new TopicPartition(partition.getTopic(), partition.getPartition());
	}

	@Override
	protected void doCommitInternalOffsetsToKafka(
			Map<KafkaTopicPartition, Long> offsets,
			@Nonnull KafkaCommitCallback commitCallback) throws Exception {

		@SuppressWarnings("unchecked")
		List<KafkaTopicPartitionState<T, TopicPartition>> partitions = subscribedPartitionStates();

		Map<TopicPartition, OffsetAndMetadata> offsetsToCommit = new HashMap<>(partitions.size());

		for (KafkaTopicPartitionState<T, TopicPartition> partition : partitions) {
			Long lastProcessedOffset = offsets.get(partition.getKafkaTopicPartition());
			if (lastProcessedOffset != null) {
				checkState(lastProcessedOffset >= 0, "Illegal offset value to commit");

				// committed offsets through the KafkaConsumer need to be 1 more than the last processed offset.
				// This does not affect Flink's checkpoints/saved state.
				long offsetToCommit = lastProcessedOffset + 1;

				offsetsToCommit.put(partition.getKafkaPartitionHandle(), new OffsetAndMetadata(offsetToCommit));
				partition.setCommittedOffset(offsetToCommit);
			}
		}

		// record the work to be committed by the main consumer thread and make sure the consumer notices that
		consumerThread.setOffsetsToCommit(offsetsToCommit, commitCallback);
	}
}
