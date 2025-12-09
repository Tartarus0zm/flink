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

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.io.ratelimiting.FlinkConnectorRateLimiter;
import org.apache.flink.api.common.serialization.DeserializationSchema;
import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.api.common.typeinfo.TypeHint;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.api.java.typeutils.ResultTypeQueryable;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.GlobalConfiguration;
import org.apache.flink.connector.kafka.util.KwaiKafkaUtils;
import org.apache.flink.metrics.Counter;
import org.apache.flink.runtime.metrics.gauge.IntervalRecordLatency;
import org.apache.flink.runtime.rest.handler.hotupdate.HotUpdateType;
import org.apache.flink.runtime.state.CheckpointListener;
import org.apache.flink.runtime.state.FunctionInitializationContext;
import org.apache.flink.runtime.state.FunctionSnapshotContext;
import org.apache.flink.streaming.api.checkpoint.CheckpointedFunction;
import org.apache.flink.streaming.api.functions.AssignerWithPeriodicWatermarks;
import org.apache.flink.streaming.api.functions.AssignerWithPunctuatedWatermarks;
import org.apache.flink.streaming.api.functions.source.RichParallelSourceFunction;
import org.apache.flink.streaming.api.operators.StreamSourceContexts;
import org.apache.flink.streaming.api.operators.StreamingRuntimeContext;
import org.apache.flink.streaming.connectors.kafka.config.OffsetCommitMode;
import org.apache.flink.streaming.connectors.kafka.config.StartupMode;
import org.apache.flink.streaming.connectors.kafka.internals.KafkaCommitCallback;
import org.apache.flink.streaming.connectors.kafka.internals.KafkaDeserializationSchemaWrapper;
import org.apache.flink.streaming.connectors.kafka.internals.KafkaTopicPartition;
import org.apache.flink.streaming.runtime.tasks.mailbox.GaugePeriodTimer;
import org.apache.flink.util.ExceptionUtils;
import org.apache.flink.util.KwaiConstants;
import org.apache.flink.util.PropertiesUtil;

import com.kuaishou.keycenter.security.CoderException;
import com.kuaishou.keycenter.security.KeyExchangeEncryptor;
import org.apache.commons.collections.map.LinkedMap;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.consumer.OffsetCommitCallback;
import org.apache.kafka.common.TopicPartition;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.regex.Pattern;

import static org.apache.flink.streaming.connectors.kafka.internals.metrics.KafkaConsumerMetricConstants.COMMITS_FAILED_METRICS_COUNTER;
import static org.apache.flink.streaming.connectors.kafka.internals.metrics.KafkaConsumerMetricConstants.COMMITS_SUCCEEDED_METRICS_COUNTER;
import static org.apache.flink.util.Preconditions.checkArgument;
import static org.apache.flink.util.PropertiesUtil.getBoolean;

/**
 * A high-level Kafka consumer implementation for Flink streaming.
 *
 * <p>This class extends {@link RichParallelSourceFunction} and implements multiple interfaces,
 * including {@link CheckpointListener}, {@link ResultTypeQueryable}, and {@link
 * CheckpointedFunction}. It provides the functionality to read data from Kafka topics and convert
 * it into a Flink data stream. It supports various configuration options and features such as
 * checkpointing, offset management, and data decryption.
 */
public class FlinkHighLevelKafkaConsumer<T> extends RichParallelSourceFunction<T>
        implements CheckpointListener,
                ResultTypeQueryable<T>,
                CheckpointedFunction,
                FlinkUnifiedKafkaConsumer<T> {

    protected static final Logger LOG = LoggerFactory.getLogger(FlinkHighLevelKafkaConsumer.class);

    private static final int MAX_ABNORMAL_COMMIT_NUM = 3;
    private static final String OFFSETS_STATE_NAME = "topic-partition-offset-states";
    public static final String BYTE_ARRAY_DESERIALIZER =
            "org.apache.kafka.common.serialization.ByteArrayDeserializer";
    public static final String CONFIG_OFFSET_COMMIT_RETRY_NUM =
            "kwai.kafka.offset.commit.retry.num";
    public static final String CONFIG_OFFSET_COMMIT_WAIT_TIMEOUT =
            "kwai.kafka.offset.commit.wait.timeout";

    private static final String NULL_DECRYPTOR = "Decryptor is null for topic ";

    private volatile boolean running = true;
    private volatile boolean commitOffsetSuccess = true;

    private Object checkpointLock;

    private StartupMode startupMode = StartupMode.GROUP_OFFSETS;

    private transient ListState<Tuple2<TopicPartition, Long>> unionOffsetStates;
    private transient volatile TreeMap<TopicPartition, Long> restoredState;

    private final Map<TopicPartition, Long> subscribedPartitionStates = new ConcurrentHashMap<>();
    private final LinkedMap pendingOffsetsToCommit = new LinkedMap();

    private volatile boolean commitInProgress;
    private transient KafkaCommitCallback offsetCommitCallback;
    private final AtomicReference<
                    Tuple2<Map<TopicPartition, OffsetAndMetadata>, KafkaCommitCallback>>
            nextOffsetsToCommit;
    private int abnormalCommitNum = 0;
    private int maxCommitRetries = 3;
    private long commitOffsetWaitTimeout = 10 * 1000L;

    private final String topic;
    private final Properties properties;
    private final KafkaDeserializationSchema<T> deserializer;

    private KafkaConsumer<byte[], byte[]> consumer;

    private IntervalRecordLatency kafkaToFlinkRecordLatency;

    /** Counter for successful Kafka offset commits. */
    private transient Counter successfulCommits;

    /** Counter for failed Kafka offset commits. */
    private transient Counter failedCommits;

    private AtomicInteger failCommitTimes = new AtomicInteger(0);

    private boolean enableDataDecryption = false;
    protected Map<String, KeyExchangeEncryptor> decryptors;

    private long commitOffsetsPeriod = 30 * 1000L;

    private transient ScheduledFuture<?> currentPeriodicCommitOffsetsHandler;

    private transient ScheduledExecutorService executor;

    private OffsetCommitMode offsetCommitMode;

    private final Configuration conf;

    public FlinkHighLevelKafkaConsumer(
            String topic, DeserializationSchema<T> valueDeserializer, Properties props) {
        this(
                Collections.singletonList(topic),
                new KafkaDeserializationSchemaWrapper<>(valueDeserializer),
                props);
    }

    public FlinkHighLevelKafkaConsumer(
            List<String> topics,
            KafkaDeserializationSchema<T> valueDeserializer,
            Properties props) {
        this.topic = topics.get(0);
        this.deserializer = valueDeserializer;
        this.properties = props;
        this.nextOffsetsToCommit = new AtomicReference<>();
        this.conf = GlobalConfiguration.loadConfiguration();
        this.maxCommitRetries =
                Integer.parseInt(props.getProperty(CONFIG_OFFSET_COMMIT_RETRY_NUM, "3"));
        this.commitOffsetWaitTimeout =
                Long.parseLong(props.getProperty(CONFIG_OFFSET_COMMIT_WAIT_TIMEOUT, "10000"));
    }

    public FlinkHighLevelKafkaConsumer(
            Pattern subscriptionPattern,
            KafkaDeserializationSchema<T> valueDeserializer,
            Properties props) {
        throw new UnsupportedOperationException();
    }

    // No use, actually.
    @Override
    public void initializeState(FunctionInitializationContext context) throws Exception {
        this.unionOffsetStates =
                context.getOperatorStateStore()
                        .getUnionListState(
                                new ListStateDescriptor<>(
                                        OFFSETS_STATE_NAME,
                                        TypeInformation.of(
                                                new TypeHint<Tuple2<TopicPartition, Long>>() {})));
        this.restoredState = new TreeMap<>(new TopicPartitionComparator());
        for (Tuple2<TopicPartition, Long> tuple2 : unionOffsetStates.get()) {
            restoredState.put(tuple2.f0, tuple2.f1);
        }
        LOG.info(
                "Consumer subtask {} restored state: {}.",
                getRuntimeContext().getIndexOfThisSubtask(),
                restoredState);
    }

    @Override
    public void open(Configuration parameters) throws Exception {
        KwaiKafkaUtils.initKafkaAuthProperties(properties);

        kafkaToFlinkRecordLatency =
                getRuntimeContext()
                        .getMetricGroup()
                        .gauge(
                                KwaiConstants.KAFKA_TO_FLINK_RECORD_LATENCY,
                                new IntervalRecordLatency(128));
        successfulCommits =
                getRuntimeContext().getMetricGroup().counter(COMMITS_SUCCEEDED_METRICS_COUNTER);
        failedCommits =
                getRuntimeContext().getMetricGroup().counter(COMMITS_FAILED_METRICS_COUNTER);

        this.executor = Executors.newSingleThreadScheduledExecutor();

        offsetCommitCallback =
                new KafkaCommitCallback() {
                    @Override
                    public void onSuccess() {
                        successfulCommits.inc();
                    }

                    @Override
                    public void onException(Throwable cause) {
                        LOG.warn(
                                String.format(
                                        "Consumer subtask %d failed async Kafka commit.",
                                        getRuntimeContext().getIndexOfThisSubtask()),
                                cause);
                        failedCommits.inc();
                        commitOffsetSuccess = false;
                    }
                };

        // If enable checkpointing, commit the offset when the snapshot completed by force.
        this.offsetCommitMode =
                OffsetCommitMode.fromConfiguration(
                        getIsAutoCommitEnabled(),
                        true,
                        ((StreamingRuntimeContext) getRuntimeContext()).isCheckpointingEnabled());

        adjustAutoCommitConfig(properties, offsetCommitMode);
        properties.setProperty(
                ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, BYTE_ARRAY_DESERIALIZER);
        properties.setProperty(
                ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, BYTE_ARRAY_DESERIALIZER);

        consumer = new KafkaConsumer<>(properties);
        consumer.subscribe(
                Collections.singleton(topic),
                new ConsumerRebalanceListener() {
                    @Override
                    public void onPartitionsRevoked(Collection<TopicPartition> partitions) {
                        // Kafka log: Revoking previously assigned partitions
                        for (TopicPartition topicPartition : partitions) {
                            subscribedPartitionStates.remove(topicPartition);
                        }
                    }

                    @Override
                    public void onPartitionsAssigned(Collection<TopicPartition> partitions) {
                        // Kafka log: Setting newly assigned partitions
                        for (TopicPartition topicPartition : partitions) {
                            if (subscribedPartitionStates.containsKey(topicPartition)) {
                                LOG.info(
                                        "Newly assigned partition {} already exists.",
                                        topicPartition);
                            } else {
                                long offset = consumer.position(topicPartition);
                                LOG.info(
                                        "For at-least-once, use the committed kafka offset {}: {}.",
                                        topicPartition,
                                        offset);
                                subscribedPartitionStates.put(topicPartition, offset);
                            }
                        }
                    }
                });

        if (enableDataDecryption) {
            this.decryptors = KwaiKafkaUtils.getTopicEncryptor(properties, topic, conf);
        }
    }

    protected boolean getIsAutoCommitEnabled() {
        return getBoolean(properties, ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, true)
                && PropertiesUtil.getLong(
                                properties, ConsumerConfig.AUTO_COMMIT_INTERVAL_MS_CONFIG, 5000)
                        > 0;
    }

    static void adjustAutoCommitConfig(Properties properties, OffsetCommitMode offsetCommitMode) {
        if (offsetCommitMode == OffsetCommitMode.ON_CHECKPOINTS
                || offsetCommitMode == OffsetCommitMode.DISABLED) {
            properties.setProperty(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        }
    }

    @Override
    public void run(SourceContext<T> sourceContext) throws Exception {
        this.checkpointLock = sourceContext.getCheckpointLock();

        // TODO: Use the producer and consumer model.
        long emitCounter = 0;

        @Nullable GaugePeriodTimer idleTimeGauge = null;
        if (sourceContext instanceof StreamSourceContexts.IdleTimeGaugeContext) {
            StreamSourceContexts.IdleTimeGaugeContext idleTimeGaugeContext =
                    (StreamSourceContexts.IdleTimeGaugeContext) sourceContext;
            idleTimeGaugeContext.enableIdleTimeGauge(true);
            idleTimeGauge = idleTimeGaugeContext.getIdleTimeGauge();
        }

        try {
            while (running && commitOffsetSuccess) {
                // Ensure to be in the same kafka thread, or kafka client will throw exception.
                if (!commitInProgress) {
                    final Tuple2<Map<TopicPartition, OffsetAndMetadata>, KafkaCommitCallback>
                            commitOffsetsAndCallback = nextOffsetsToCommit.get();
                    if (commitOffsetsAndCallback != null) {
                        if (failCommitTimes.get() > 0) {
                            try {
                                Thread.sleep(commitOffsetWaitTimeout);
                            } catch (Throwable ignore) {
                            }
                        }
                        commitInProgress = true;
                        // We can consider the sync way which is fast to detect the failure
                        // but may slow in normal case.
                        consumer.commitAsync(
                                commitOffsetsAndCallback.f0,
                                new CommitCallback(commitOffsetsAndCallback.f1));
                        LOG.info("Begin to commitAsync kafka's offset.");
                    }
                }

                if (idleTimeGauge != null) {
                    idleTimeGauge.markStart();
                }

                ConsumerRecords<byte[], byte[]> records = consumer.poll(1000);

                if (idleTimeGauge != null && !records.partitions().isEmpty()) {
                    idleTimeGauge.markEnd();
                }

                for (TopicPartition partition : records.partitions()) {
                    List<ConsumerRecord<byte[], byte[]>> partitionRecords =
                            records.records(partition);
                    for (ConsumerRecord<byte[], byte[]> record : partitionRecords) {
                        synchronized (checkpointLock) {
                            if (running) {
                                sourceContext.collect(
                                        deserializer.deserialize(decryptRecordValue(record)));
                                subscribedPartitionStates.put(partition, record.offset() + 1);
                            }
                        }
                        if (emitCounter++ % 100 == 0 && record.timestamp() != 0) {
                            kafkaToFlinkRecordLatency.update(
                                    System.currentTimeMillis() - record.timestamp());
                        }
                    }
                }
            }
        } catch (Throwable throwable) {
            // Calling markEnd() is safe even if markStart() was never called.
            // So to avoid reporting incorrect idle metrics after exceptions, end the idle time
            // gauge
            // here.
            if (idleTimeGauge != null) {
                idleTimeGauge.markEnd();
            }

            throw new RuntimeException(throwable);
        }

        if (!commitOffsetSuccess) {
            throw new RuntimeException(
                    "Fail the task when failing to commit kafka's offset. "
                            + "The restarted task will restore the committed kafka offset.");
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
    public void snapshotState(FunctionSnapshotContext context) throws Exception {
        if (!running) {
            LOG.info("snapshotState() called on closed source");
            return;
        }

        assert Thread.holdsLock(checkpointLock);

        unionOffsetStates.clear();
        Map<TopicPartition, OffsetAndMetadata> currentSnapshot =
                new HashMap<>(subscribedPartitionStates.size());
        for (Map.Entry<TopicPartition, Long> entry : subscribedPartitionStates.entrySet()) {
            unionOffsetStates.add(Tuple2.of(entry.getKey(), entry.getValue()));
            currentSnapshot.put(entry.getKey(), new OffsetAndMetadata(entry.getValue()));
        }
        pendingOffsetsToCommit.put(context.getCheckpointId(), currentSnapshot);
        failCommitTimes.set(0);
        LOG.info(
                "For checkpoint {}, the snapshot offset is {}.",
                context.getCheckpointId(),
                currentSnapshot);
    }

    @Override
    public void notifyCheckpointComplete(long checkpointId) throws Exception {
        try {
            final int posInMap = pendingOffsetsToCommit.indexOf(checkpointId);
            if (posInMap == -1) {
                LOG.warn(
                        "Consumer subtask {} received confirmation for unknown checkpoint id {}",
                        getRuntimeContext().getIndexOfThisSubtask(),
                        checkpointId);
                return;
            }

            @SuppressWarnings("unchecked")
            Map<TopicPartition, OffsetAndMetadata> offsetsToCommit =
                    (Map<TopicPartition, OffsetAndMetadata>)
                            pendingOffsetsToCommit.remove(posInMap);

            // remove older checkpoints in map
            for (int i = 0; i < posInMap; i++) {
                pendingOffsetsToCommit.remove(0);
            }

            if (offsetsToCommit != null) {
                for (Iterator<Map.Entry<TopicPartition, OffsetAndMetadata>> it =
                                offsetsToCommit.entrySet().iterator();
                        it.hasNext(); ) {
                    Map.Entry<TopicPartition, OffsetAndMetadata> entry = it.next();
                    TopicPartition topicPartition = entry.getKey();
                    OffsetAndMetadata offsetAndMetadata = entry.getValue();
                    if (!subscribedPartitionStates.containsKey(topicPartition)) {
                        LOG.warn(
                                "The partition {} may be revoked and skip committing the offset {}.",
                                topicPartition,
                                offsetAndMetadata);
                        it.remove();
                    }
                }
            }

            if (offsetsToCommit == null || offsetsToCommit.size() == 0) {
                LOG.debug(
                        "Consumer subtask {} has empty checkpoint state.",
                        getRuntimeContext().getIndexOfThisSubtask());
                return;
            }

            if (nextOffsetsToCommit.getAndSet(Tuple2.of(offsetsToCommit, offsetCommitCallback))
                    != null) {
                ++abnormalCommitNum;
                LOG.warn(
                        "Committing offsets to Kafka takes longer than the checkpoint interval. "
                                + "Skipping commit of previous offsets because newer complete checkpoint offsets are available. "
                                + "This does not compromise Flink's checkpoint integrity.");
            } else if (commitInProgress) {
                ++abnormalCommitNum;
                LOG.warn(
                        "When checkpoint {} completed, the previous commits are still in progress. "
                                + "The abnormalCommitNum is {}.",
                        checkpointId,
                        abnormalCommitNum);
            } else {
                abnormalCommitNum = 0;
                LOG.debug(
                        "The checkpoint {} finished and commit the kafka offset {}.",
                        checkpointId,
                        offsetsToCommit);
            }

            if (abnormalCommitNum >= MAX_ABNORMAL_COMMIT_NUM) {
                commitOffsetSuccess = false;
                String failInfo =
                        String.format(
                                "Fail to commit kafka's offset for %s times and should fail the job.",
                                abnormalCommitNum);
                LOG.error(failInfo);
                throw new RuntimeException(failInfo);
            }
        } catch (Exception e) {
            if (running) {
                throw e;
            }
            // else ignore exception if we are no longer running
        }
    }

    public FlinkHighLevelKafkaConsumer<T> enableDataDecryption() {
        this.enableDataDecryption = true;
        return this;
    }

    public FlinkHighLevelKafkaConsumer<T> setCommitOffsetsPeriodAfterCheckpointDynamicDisabled(
            long commitOffsetsPeriod) {
        checkArgument(
                commitOffsetsPeriod >= 5000L,
                "commit offsets period must be greater than or equal to 5000 ms");
        this.commitOffsetsPeriod = commitOffsetsPeriod;
        return this;
    }

    @Override
    public FlinkUnifiedKafkaConsumer<T> setCommitOffsetsOnCheckpoints(boolean commitOnCheckpoints) {
        checkArgument(
                commitOnCheckpoints,
                "kwai high level kafka consumer must be commit offset on checkpoint!");
        return this;
    }

    public String getName() {
        return KwaiConstants.KWAI_HIGH_LEVEL_KAFKA_SOURCE_NAME_PREFIX
                + "("
                + properties.getProperty(KwaiConstants.KWAI_KAFKA_TOPIC_CLUSTER)
                + ";"
                + getTopics()
                + ";"
                + properties.getProperty(ConsumerConfig.GROUP_ID_CONFIG)
                + ")";
    }

    public FlinkHighLevelKafkaConsumer<T> setStartFromEarliest() {
        // not support yet
        throw new UnsupportedOperationException();
    }

    public FlinkHighLevelKafkaConsumer<T> setStartFromLatest() {
        // not support yet
        throw new UnsupportedOperationException();
    }

    private String getTopics() {
        return topic;
    }

    @Override
    public FlinkUnifiedKafkaConsumer<T> setStartFromGroupOffsets() {
        // not support yet
        throw new UnsupportedOperationException();
    }

    @Override
    public FlinkUnifiedKafkaConsumer<T> setStartFromTimestamp(long startupOffsetsTimestamp) {
        // not support yet
        throw new UnsupportedOperationException();
    }

    @Override
    public FlinkUnifiedKafkaConsumer<T> setStartFromSpecificOffsets(
            Map<KafkaTopicPartition, Long> specificStartupOffsets) {
        // not support yet
        throw new UnsupportedOperationException();
    }

    @Override
    public FlinkUnifiedKafkaConsumer<T> assignTimestampsAndWatermarks(
            WatermarkStrategy<T> watermarkStrategy) {
        // not support yet
        throw new UnsupportedOperationException();
    }

    @Override
    public FlinkUnifiedKafkaConsumer<T> assignTimestampsAndWatermarks(
            AssignerWithPunctuatedWatermarks<T> assigner) {
        // not support yet
        throw new UnsupportedOperationException();
    }

    @Override
    public FlinkUnifiedKafkaConsumer<T> assignTimestampsAndWatermarks(
            AssignerWithPeriodicWatermarks<T> assigner) {
        // not support yet
        throw new UnsupportedOperationException();
    }

    @Override
    public FlinkUnifiedKafkaConsumer<T> disableFilterRestoredPartitionsWithSubscribedTopics() {
        // not support yet
        throw new UnsupportedOperationException();
    }

    @Override
    public FlinkUnifiedKafkaConsumer<T> enableKafkaSourceMetric(
            KafkaSourceMetricConfig<T> kafkaSourceMetricConfig) {
        // not support yet
        throw new UnsupportedOperationException();
    }

    @Override
    public void setKafkaSourceSampleFunction(
            KafkaSourceSampleFunction<T> kafkaSourceSampleFunction) {
        // not support yet
        throw new UnsupportedOperationException();
    }

    @Override
    public void setRateLimiter(FlinkConnectorRateLimiter kafkaRateLimiter) {
        // not support yet
        throw new UnsupportedOperationException();
    }

    @Override
    public FlinkConnectorRateLimiter getRateLimiter() {
        // not support yet
        throw new UnsupportedOperationException();
    }

    @Override
    public void triggerSourceControl(String key, String value) {
        if (!HotUpdateType.hasType(key)) {
            LOG.warn("Unsupported reserved dynamic info key {}.", key);
        } else {
            if (HotUpdateType.getType(key) == HotUpdateType.ENABLE_CHECKPOINT) {
                configureCommitOffsetsHandler(!Boolean.parseBoolean(value));
            } else {
                String msg = "Unsupported SourceControl " + key;
                LOG.error(msg);
                throw new IllegalArgumentException(msg);
            }
        }
    }

    public final void configureCommitOffsetsHandler(boolean enable) {
        if (offsetCommitMode != OffsetCommitMode.ON_CHECKPOINTS) {
            return;
        }

        if (!running) {
            LOG.debug("configureCommitOffsetsHandler called on closed source");
            return;
        }

        if (enable) {
            stopCommitOffsetsHandler();
            currentPeriodicCommitOffsetsHandler =
                    executor.scheduleAtFixedRate(
                            () -> commitOffsets(), 0L, commitOffsetsPeriod, TimeUnit.MILLISECONDS);
            LOG.info("start commit offsets handler");
        } else {
            stopCommitOffsetsHandler();
            LOG.info("stop commit offsets handler");
        }
    }

    private void commitOffsets() {
        if (!running) {
            LOG.debug("commitOffsets called on closed source");
            return;
        }

        try {
            Map<TopicPartition, OffsetAndMetadata> currentSnapshot =
                    new HashMap<>(subscribedPartitionStates.size());
            for (Map.Entry<TopicPartition, Long> entry : subscribedPartitionStates.entrySet()) {
                currentSnapshot.put(entry.getKey(), new OffsetAndMetadata(entry.getValue()));
            }
            nextOffsetsToCommit.getAndSet(Tuple2.of(currentSnapshot, offsetCommitCallback));
        } catch (Exception e) {
            LOG.warn("commitInternalOffsetsToKafka got Exception ", e);
        }
    }

    private void stopCommitOffsetsHandler() {
        if (currentPeriodicCommitOffsetsHandler != null) {
            currentPeriodicCommitOffsetsHandler.cancel(true);
            currentPeriodicCommitOffsetsHandler = null;
        }
    }

    @Override
    public void cancel() {
        running = false;
        if (executor != null) {
            try {
                executor.shutdownNow();
            } catch (Exception e) {
                executor.shutdownNow();
            }
        }
        // try best for savepoint to commit kafka offset
        LOG.warn("Cancel task and check if the offset needs to be submitted.");
        // this will be exec in task thread
        if (!commitInProgress) {
            final Tuple2<Map<TopicPartition, OffsetAndMetadata>, KafkaCommitCallback>
                    commitOffsetsAndCallback = nextOffsetsToCommit.get();
            if (commitOffsetsAndCallback != null) {
                commitInProgress = true;
                LOG.info("Begin commit kafka's offset with sync for savepoint?");
                consumer.commitSync(commitOffsetsAndCallback.f0);
                LOG.info("After commit kafka's offset with sync for savepoint?");
                nextOffsetsToCommit.set(null);
                commitInProgress = false;
            }
        }
    }

    @Override
    public void close() throws Exception {
        cancel();
        Exception exception = null;
        try {
            // make sure the KafkaConsumer is closed
            if (consumer != null) {
                consumer.close();
            }
        } catch (Throwable t) {
            LOG.warn("Error while closing Kafka consumer", t);
        }
        try {
            super.close();
        } catch (Exception e) {
            exception = ExceptionUtils.firstOrSuppressed(e, exception);
        }
        if (exception != null) {
            throw exception;
        }
    }

    @Override
    public TypeInformation<T> getProducedType() {
        return deserializer.getProducedType();
    }

    private class CommitCallback implements OffsetCommitCallback {

        private final KafkaCommitCallback internalCommitCallback;

        CommitCallback(KafkaCommitCallback internalCommitCallback) {
            this.internalCommitCallback = internalCommitCallback;
        }

        @Override
        public void onComplete(Map<TopicPartition, OffsetAndMetadata> offsets, Exception ex) {
            commitInProgress = false;

            if (ex != null) {
                int failTimes = failCommitTimes.addAndGet(1);
                if (failTimes >= maxCommitRetries) {
                    LOG.warn(
                            "Committing offsets to Kafka failed. This does not compromise Flink's checkpoints.",
                            ex);
                    internalCommitCallback.onException(ex);
                } else {
                    LOG.warn("Fail to commit offsets {} times and retry.", failTimes, ex);
                }
            } else {
                nextOffsetsToCommit.set(null);
                failCommitTimes.set(0);
                LOG.info("Succeed to commit offset {}.", offsets);
                internalCommitCallback.onSuccess();
            }
        }
    }

    /** TopicPartitionComparator. */
    public static class TopicPartitionComparator implements java.util.Comparator<TopicPartition> {
        @Override
        public int compare(TopicPartition p1, TopicPartition p2) {
            if (!p1.topic().equals(p2.topic())) {
                return p1.topic().compareTo(p2.toString());
            } else {
                return Integer.compare(p1.partition(), p2.partition());
            }
        }
    }
}
