/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.flink.streaming.connectors.kafka;

import org.apache.flink.annotation.Internal;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.io.ratelimiting.FlinkConnectorRateLimiter;
import org.apache.flink.metrics.MetricGroup;
import org.apache.flink.runtime.metrics.IncrementRecordLatency;
import org.apache.flink.runtime.metrics.IncrementRecordLatencyDistributions;
import org.apache.flink.runtime.metrics.MetricNames;
import org.apache.flink.runtime.metrics.gauge.IntervalRecordLatency;
import org.apache.flink.runtime.util.ReservedGlobalAggregateName;
import org.apache.flink.streaming.api.functions.source.SourceFunction;
import org.apache.flink.streaming.api.operators.StreamSourceContexts;
import org.apache.flink.streaming.api.operators.StreamingRuntimeContext;
import org.apache.flink.streaming.connectors.kafka.internals.AbstractFetcher;
import org.apache.flink.streaming.connectors.kafka.internals.Handover;
import org.apache.flink.streaming.connectors.kafka.internals.KafkaCommitCallback;
import org.apache.flink.streaming.connectors.kafka.internals.KafkaConsumerCallBridge010;
import org.apache.flink.streaming.connectors.kafka.internals.KafkaConsumerThread010;
import org.apache.flink.streaming.connectors.kafka.internals.KafkaTopicPartition;
import org.apache.flink.streaming.connectors.kafka.internals.KafkaTopicPartitionState;
import org.apache.flink.util.KwaiConstants;
import org.apache.flink.util.Preconditions;
import org.apache.flink.util.SerializedValue;

import org.apache.flink.shaded.guava31.com.google.common.util.concurrent.RateLimiter;

import com.kuaishou.keycenter.security.CoderException;
import com.kuaishou.keycenter.security.KeyExchangeEncryptor;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;

import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.TimeUnit;

import static org.apache.flink.util.Preconditions.checkState;

/**
 * A fetcher that fetches data from Kafka brokers via the Kafka 0.10 consumer API.
 *
 * <p>This fetcher re-uses basically all functionality of the 0.9 fetcher. It only additionally
 * takes the KafkaRecord-attached timestamp and attaches it to the Flink records.
 *
 * @param <T> The type of elements produced by the fetcher.
 */
@Internal
public class Kafka010Fetcher<T> extends AbstractFetcher<T, TopicPartition> {

    protected static final Logger LOG = LoggerFactory.getLogger(Kafka010Fetcher.class);
    private static final String NULL_DECRYPTOR = "Decryptor is null for topic ";

    /** The schema to convert between Kafka's byte messages, and Flink's objects. */
    protected final KafkaDeserializationSchema<T> deserializer;

    /** The handover of data and exceptions between the consumer thread and the task thread. */
    protected final Handover handover;

    private IntervalRecordLatency kafkaToFlinkRecordLatency;
    private long emitCounter = 0;

    private KafkaSourceMetricConfig<T> kafkaSourceMetricConfig = null;
    private RateLimiter sampleRateLimiter;
    private Map<String, KafkaSourceMetrics> kafkaSourceMetrics;
    private long maxRecordTime = Long.MIN_VALUE;
    private final KafkaConsumerThread010 consumerThread010;
    protected final Set<Integer> lossIndexSet = new HashSet<>();
    protected KafkaSourceSampleFunction<T> kafkaSourceSampleFunction;
    private final Map<KafkaTopicPartition, Long> partitionsStoppingOffsets;

    /** Flag to mark the main work loop as alive. */
    protected volatile boolean running = true;

    public Kafka010Fetcher(
            SourceFunction.SourceContext<T> sourceContext,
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
            @Nullable KafkaSourceMetricConfig<T> kafkaSourceMetricConfig,
            KafkaSourceSampleFunction<T> kafkaSourceSampleFunction,
            String topic,
            Map<KafkaTopicPartition, Long> partitionsStoppingOffsets)
            throws Exception {
        super(
                sourceContext,
                assignedPartitionsWithInitialOffsets,
                watermarkStrategy,
                runtimeContext,
                consumerMetricGroup,
                useMetrics);

        this.deserializer = deserializer;

        if (sourceContext instanceof StreamSourceContexts.IdleTimeGaugeContext) {
            StreamSourceContexts.IdleTimeGaugeContext timeGaugeContext =
                    (StreamSourceContexts.IdleTimeGaugeContext) sourceContext;
            timeGaugeContext.enableIdleTimeGauge(true);
            this.idleTimeGauge = timeGaugeContext.getIdleTimeGauge();
        }

        this.handover = new Handover();
        setBrokerList(kafkaProperties.getProperty("bootstrap.servers"));
        this.partitionsStoppingOffsets = partitionsStoppingOffsets;

        this.consumerThread010 =
                new KafkaConsumerThread010(
                        LOG,
                        handover,
                        kafkaProperties,
                        unassignedPartitionsQueue,
                        getFetcherName() + " for " + runtimeContext.getTaskNameWithSubtasks(),
                        runtimeContext.getGlobalAggregateManager(),
                        pollTimeout,
                        useMetrics,
                        consumerMetricGroup,
                        subtaskMetricGroup,
                        rateLimiter,
                        topic);
        this.kafkaSourceSampleFunction = kafkaSourceSampleFunction;
        if (kafkaSourceSampleFunction != null) {
            LOG.info("kafkaSourceSampleFunction is {}", kafkaSourceSampleFunction);
        }

        Preconditions.checkNotNull(subtaskMetricGroup);

        registerKafkaSourceMetric(subtaskMetricGroup, kafkaSourceMetricConfig);
    }

    protected void emitRecord(
            T record,
            KafkaTopicPartitionState<T, TopicPartition> partition,
            long offset,
            ConsumerRecord<?, ?> consumerRecord)
            throws Exception {
        partition.setKafkaTimestamp(consumerRecord.timestamp());

        updateKafkaSourceMetric(record, consumerRecord);

        // we attach the Kafka 0.10 timestamp here
        emitRecordWithTimestamp(record, partition, offset, consumerRecord.timestamp());
    }

    /**
     * This method needs to be overridden because Kafka broke binary compatibility between 0.9 and
     * 0.10, changing binary signatures.
     */
    protected KafkaConsumerCallBridge010 createCallBridge() {
        return new KafkaConsumerCallBridge010();
    }

    protected String getFetcherName() {
        return "Kafka 0.10 Fetcher";
    }

    private void registerKafkaSourceMetric(
            MetricGroup subtaskMetricGroup, KafkaSourceMetricConfig<T> kafkaSourceMetricConfig) {
        this.kafkaToFlinkRecordLatency =
                subtaskMetricGroup.gauge(
                        KwaiConstants.KAFKA_TO_FLINK_RECORD_LATENCY,
                        new IntervalRecordLatency(128));

        if (kafkaSourceMetricConfig != null) {
            int sampleNumberPerMinute = kafkaSourceMetricConfig.getSampleNumberPerMinute();
            this.kafkaSourceMetricConfig = kafkaSourceMetricConfig;
            this.kafkaSourceMetrics = new HashMap<>();
            this.sampleRateLimiter =
                    RateLimiter.create(sampleNumberPerMinute / 60.0, 1, TimeUnit.SECONDS);

            MetricGroup kafkaSourceMetricGroup =
                    subtaskMetricGroup.addGroup(MetricNames.KAFKA_TIMESTAMP_TAG);
            for (String timestampTag :
                    kafkaSourceMetricConfig.getExtractTimestampFunctionMap().keySet()) {
                MetricGroup kafkaSourceTimestampTagMetricGroup =
                        kafkaSourceMetricGroup.addGroup(timestampTag);

                IncrementRecordLatency kafkaSourceLatency =
                        kafkaSourceTimestampTagMetricGroup.gauge(
                                MetricNames.KAFKA_SOURCE_LATENCY,
                                new IncrementRecordLatency(sampleNumberPerMinute));

                IncrementRecordLatencyDistributions kafkaSourceLatencyDistributions =
                        kafkaSourceTimestampTagMetricGroup.gauge(
                                MetricNames.KAFKA_SOURCE_LATENCY_DISTRIBUTIONS,
                                new IncrementRecordLatencyDistributions());

                IncrementRecordLatency kafkaSourceOutOfOrder =
                        kafkaSourceTimestampTagMetricGroup.gauge(
                                MetricNames.KAFKA_SOURCE_OUT_OF_ORDER_LATENCY,
                                new IncrementRecordLatency(sampleNumberPerMinute));

                IncrementRecordLatencyDistributions kafkaSourceOutOfOrderDistributions =
                        kafkaSourceTimestampTagMetricGroup.gauge(
                                MetricNames.KAFKA_SOURCE_OUT_OF_ORDER_LATENCY_DISTRIBUTIONS,
                                new IncrementRecordLatencyDistributions());

                kafkaSourceMetrics.put(
                        timestampTag,
                        new KafkaSourceMetrics(
                                kafkaSourceLatency,
                                kafkaSourceLatencyDistributions,
                                kafkaSourceOutOfOrder,
                                kafkaSourceOutOfOrderDistributions));
            }
        }
    }

    private void updateKafkaSourceMetric(T record, ConsumerRecord<?, ?> consumerRecord)
            throws Exception {
        if (emitCounter++ % 100 == 0 && consumerRecord.timestamp() != 0) {
            kafkaToFlinkRecordLatency.update(
                    System.currentTimeMillis() - consumerRecord.timestamp());
        }

        if (kafkaSourceMetricConfig != null
                && sampleRateLimiter != null
                && sampleRateLimiter.tryAcquire()) {
            long currentSystemTime = System.currentTimeMillis();
            for (Map.Entry<String, ExtractTimestampFunction<T>> entry :
                    kafkaSourceMetricConfig.getExtractTimestampFunctionMap().entrySet()) {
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

                if (recordTime - currentSystemTime
                        <= kafkaSourceMetricConfig.getSyncToleranceTime()) {
                    maxRecordTime = Math.max(recordTime, maxRecordTime);
                }
                long outOfOrderLatency = Math.abs(maxRecordTime - recordTime);

                kafkaSourceMetric.updateKafkaSourceLatency(latency);
                kafkaSourceMetric.updateKafkaSourceLatencyDistributions(latency);
                kafkaSourceMetric.updateKafkaSourceOutOfOrderLatency(outOfOrderLatency);
                kafkaSourceMetric.updateKafkaSourceOutOfOrderLatencyDistributions(
                        outOfOrderLatency);
            }
        }
    }

    @Override
    public void runFetchLoop() throws Exception {
        try {
            final Handover handover = this.handover;

            // kick off the actual Kafka consumer
            consumerThread010.start();

            while (running) {
                checkProgress();

                // this blocks until we get the next records
                // it automatically re-throws exceptions encountered in the consumer thread
                if (idleTimeGauge != null) {
                    idleTimeGauge.markStart();
                }
                final ConsumerRecords<byte[], byte[]> records;
                try {
                    records = handover.pollNext();
                    if (idleTimeGauge != null && !records.partitions().isEmpty()) {
                        idleTimeGauge.markEnd();
                    }
                } catch (Handover.ClosedException e) {
                    LOG.info("Fetcher received Handover.ClosedException, exiting fetch loop.");
                    break;
                }

                // get the records for each topic partition
                Set<KafkaTopicPartition> removedPartitions = new HashSet<>();
                for (KafkaTopicPartitionState<T, TopicPartition> partition :
                        subscribedPartitionStates()) {

                    List<ConsumerRecord<byte[], byte[]>> partitionRecords =
                            records.records(partition.getKafkaPartitionHandle());

                    initLossIndexSet(partitionRecords.size());
                    int index = 0;
                    for (ConsumerRecord<byte[], byte[]> record : partitionRecords) {
                        if (partitionsStoppingOffsets.get(partition.getKafkaTopicPartition())
                                        != null
                                && record.offset()
                                        >= partitionsStoppingOffsets.get(
                                                partition.getKafkaTopicPartition())) {
                            removedPartitions.add(partition.getKafkaTopicPartition());
                            LOG.info(
                                    "Finished read the partition {} at the current offset {}",
                                    partitionsStoppingOffsets.get(
                                            partition.getKafkaTopicPartition()),
                                    record.offset());
                            break;
                        }

                        if (samplingLossRate > 0 && lossIndexSet.contains(index++)) {
                            continue;
                        }

                        T value = deserialize(record);

                        if (kafkaSourceSampleFunction != null
                                && !kafkaSourceSampleFunction.isSample(value)) {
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
                            consumerThread010.setSeekToEnd(true);
                            setSeekToEnd(false);
                            LOG.warn(
                                    "trigger consumer thread seek to end, set the fetcher's flag to false.");
                        }
                    }
                }
                removedPartitions.forEach(this::removeKafkaSubscribedPartition);
                if (subscribedPartitionStates().isEmpty()) {
                    LOG.info(
                            "All subscribed partitions are finished read record or no subscribed partitions found.");
                    break;
                }
            }
        } finally {

            // Calling markEnd() is safe even if markStart() was never called.
            // So to avoid reporting incorrect idle metrics after exceptions, end the idle time
            // gauge here.
            if (idleTimeGauge != null) {
                idleTimeGauge.markEnd();
            }

            // this signals the consumer thread that no more work is to be done
            consumerThread010.shutdown();
        }

        // on a clean exit, wait for the runner thread
        try {
            consumerThread010.join();
        } catch (InterruptedException e) {
            // may be the result of a wake-up interruption after an exception.
            // we ignore this here and only restore the interruption state
            Thread.currentThread().interrupt();
        }
    }

    @Override
    public TopicPartition createKafkaPartitionHandle(KafkaTopicPartition partition) {
        return new TopicPartition(partition.getTopic(), partition.getPartition());
    }

    @Override
    protected void doCommitInternalOffsetsToKafka(
            Map<KafkaTopicPartition, Long> offsets, @Nonnull KafkaCommitCallback commitCallback)
            throws Exception {

        @SuppressWarnings("unchecked")
        List<KafkaTopicPartitionState<T, TopicPartition>> partitions = subscribedPartitionStates();

        Map<TopicPartition, OffsetAndMetadata> offsetsToCommit = new HashMap<>(partitions.size());

        for (KafkaTopicPartitionState<T, TopicPartition> partition : partitions) {
            Long lastProcessedOffset = offsets.get(partition.getKafkaTopicPartition());
            if (lastProcessedOffset != null) {
                checkState(lastProcessedOffset >= 0, "Illegal offset value to commit");

                // committed offsets through the KafkaConsumer need to be 1 more than the last
                // processed offset.
                // This does not affect Flink's checkpoints/saved state.
                long offsetToCommit = lastProcessedOffset + 1;

                offsetsToCommit.put(
                        partition.getKafkaPartitionHandle(), new OffsetAndMetadata(offsetToCommit));
                partition.setCommittedOffset(offsetToCommit);
            }
        }

        // record the work to be committed by the main consumer thread and make sure the consumer
        // notices that
        consumerThread010.setOffsetsToCommit(offsetsToCommit, commitCallback);
    }

    public void checkProgress() {
        long currentTime = System.currentTimeMillis();
        long currentProgress = getProgress();
        long sleepTime = 0;

        synchronized (alignLock) {
            if (isFast(currentTime, currentProgress)) {
                if (speedCounter.isStopped()) {
                    LOG.warn(
                            "speedCounter is stopped by other thread. Maybe source is reporting to master.");
                } else {
                    speedCounter.stop(currentTime, currentProgress);
                    sleepTime = sourceAlignInfo.getTargetProcessingTime() - currentTime;

                    LOG.info(
                            "currentProgress is {}, sourceAlignInfo is {}, sleepTime is {}",
                            currentProgress,
                            sourceAlignInfo,
                            sleepTime);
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

    public T deserialize(ConsumerRecord<byte[], byte[]> record) throws Exception {
        try {
            return deserializer.deserialize(decryptRecordValue(record));
        } catch (Exception e) {
            if (maxFailDeserializedRecordNum <= 0
                    || e instanceof RuntimeException
                            && e.getMessage() != null
                            && e.getMessage().contains(NULL_DECRYPTOR)) {
                throw e;
            }

            int totalFailDeserializedRecordNum =
                    globalAggregateManager.updateGlobalAggregate(
                            ReservedGlobalAggregateName.TOTAL_FAIL_DESERIALIZED_RECORD_NUM
                                    .toString(),
                            null,
                            null);
            LOG.warn(
                    "Fail to deserialize ConsumerRecord, totalFailDeserializedRecordNum is {}, "
                            + "maxFailDeserializedRecordNum is {}",
                    totalFailDeserializedRecordNum,
                    maxFailDeserializedRecordNum);

            if (totalFailDeserializedRecordNum > maxFailDeserializedRecordNum) {
                throw e;
            } else {
                return null;
            }
        }
    }

    private ConsumerRecord<byte[], byte[]> decryptRecordValue(ConsumerRecord<byte[], byte[]> record)
            throws CoderException {
        if (enableDataDecryption) {
            KeyExchangeEncryptor decryptor = decryptors.get(record.topic());

            if (decryptor == null) {
                throw new RuntimeException(NULL_DECRYPTOR + record.topic());
            }

            return new ConsumerRecord<>(
                    record.topic(),
                    record.partition(),
                    record.offset(),
                    record.key(),
                    decryptor.decrypt(record.value()));
        } else {
            return record;
        }
    }

    @Override
    public void cancel() {
        // flag the main thread to exit. A thread interrupt will come anyways.
        running = false;
        handover.close();
        consumerThread010.shutdown();
    }
}
