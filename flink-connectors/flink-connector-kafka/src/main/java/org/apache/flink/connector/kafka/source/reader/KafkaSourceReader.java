/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.flink.connector.kafka.source.reader;

import org.apache.flink.annotation.Internal;
import org.apache.flink.annotation.VisibleForTesting;
import org.apache.flink.api.connector.source.SourceReaderContext;
import org.apache.flink.api.connector.source.SplitsAssignment;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.connector.base.source.reader.RecordEmitter;
import org.apache.flink.connector.base.source.reader.RecordsWithSplitIds;
import org.apache.flink.connector.base.source.reader.SingleThreadMultiplexSourceReaderBase;
import org.apache.flink.connector.base.source.reader.synchronization.FutureCompletingBlockingQueue;
import org.apache.flink.connector.kafka.source.KafkaSourceOptions;
import org.apache.flink.connector.kafka.source.metrics.KafkaSourceReaderMetrics;
import org.apache.flink.connector.kafka.source.reader.fetcher.KafkaSourceFetcherManager;
import org.apache.flink.connector.kafka.source.split.KafkaPartitionSplit;
import org.apache.flink.connector.kafka.source.split.KafkaPartitionSplitState;
import org.apache.flink.runtime.rest.handler.hotupdate.HotUpdateType;

import org.apache.flink.shaded.guava31.com.google.common.util.concurrent.ThreadFactoryBuilder;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.SortedMap;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;

/** The source reader for Kafka partitions. */
@Internal
public class KafkaSourceReader<T>
        extends SingleThreadMultiplexSourceReaderBase<
                ConsumerRecord<byte[], byte[]>, T, KafkaPartitionSplit, KafkaPartitionSplitState> {
    private static final Logger LOG = LoggerFactory.getLogger(KafkaSourceReader.class);
    // These maps need to be concurrent because it will be accessed by both the main thread
    // and the split fetcher thread in the callback.
    private final SortedMap<Long, Map<TopicPartition, OffsetAndMetadata>> offsetsToCommit;
    private final ConcurrentMap<TopicPartition, OffsetAndMetadata> offsetsOfFinishedSplits;
    private final KafkaSourceReaderMetrics kafkaSourceReaderMetrics;
    private final boolean commitOffsetsOnCheckpoint;

    // dynamic disable/enable checkpoint
    private transient ScheduledExecutorService executor;
    private transient ScheduledFuture<?> currentPeriodicCommitOffsetsHandler;
    private final long commitOffsetsPeriod;

    public KafkaSourceReader(
            FutureCompletingBlockingQueue<RecordsWithSplitIds<ConsumerRecord<byte[], byte[]>>>
                    elementsQueue,
            KafkaSourceFetcherManager kafkaSourceFetcherManager,
            RecordEmitter<ConsumerRecord<byte[], byte[]>, T, KafkaPartitionSplitState>
                    recordEmitter,
            Configuration config,
            SourceReaderContext context,
            KafkaSourceReaderMetrics kafkaSourceReaderMetrics,
            long commitOffsetsPeriod) {
        super(elementsQueue, kafkaSourceFetcherManager, recordEmitter, config, context);
        this.offsetsToCommit = Collections.synchronizedSortedMap(new TreeMap<>());
        this.offsetsOfFinishedSplits = new ConcurrentHashMap<>();
        this.kafkaSourceReaderMetrics = kafkaSourceReaderMetrics;
        this.commitOffsetsPeriod = commitOffsetsPeriod;
        this.commitOffsetsOnCheckpoint =
                config.get(KafkaSourceOptions.COMMIT_OFFSETS_ON_CHECKPOINT);
        if (!commitOffsetsOnCheckpoint) {
            LOG.warn(
                    "Offset commit on checkpoint is disabled. "
                            + "Consuming offset will not be reported back to Kafka cluster.");
        }
        ThreadFactory threadFactory =
                new ThreadFactoryBuilder()
                        .setDaemon(true)
                        .setNameFormat("Flink Kafka Auto Commit Offset Thread %d")
                        .build();
        executor = Executors.newSingleThreadScheduledExecutor(threadFactory);
    }

    @Override
    protected void onSplitFinished(Map<String, KafkaPartitionSplitState> finishedSplitIds) {
        finishedSplitIds.forEach(
                (ignored, splitState) -> {
                    if (splitState.getCurrentOffset() >= 0) {
                        offsetsOfFinishedSplits.put(
                                splitState.getTopicPartition(),
                                new OffsetAndMetadata(splitState.getCurrentOffset()));
                    }
                });
    }

    @Override
    public List<KafkaPartitionSplit> snapshotState(long checkpointId) {
        List<KafkaPartitionSplit> splits = super.snapshotState(checkpointId);
        if (!commitOffsetsOnCheckpoint) {
            return splits;
        }

        if (splits.isEmpty() && offsetsOfFinishedSplits.isEmpty()) {
            offsetsToCommit.put(checkpointId, Collections.emptyMap());
        } else {
            Map<TopicPartition, OffsetAndMetadata> offsetsMap =
                    offsetsToCommit.computeIfAbsent(checkpointId, id -> new HashMap<>());
            // Put the offsets of the active splits.
            for (KafkaPartitionSplit split : splits) {
                // If the checkpoint is triggered before the partition starting offsets
                // is retrieved, do not commit the offsets for those partitions.
                if (split.getStartingOffset() >= 0) {
                    offsetsMap.put(
                            split.getTopicPartition(),
                            new OffsetAndMetadata(split.getStartingOffset()));
                }
            }
            // Put offsets of all the finished splits.
            offsetsMap.putAll(offsetsOfFinishedSplits);
        }
        return splits;
    }

    @Override
    public void notifyCheckpointComplete(long checkpointId) throws Exception {
        LOG.debug("Committing offsets for checkpoint {}", checkpointId);
        if (!commitOffsetsOnCheckpoint) {
            return;
        }

        Map<TopicPartition, OffsetAndMetadata> committedPartitions =
                offsetsToCommit.get(checkpointId);
        if (committedPartitions == null) {
            LOG.debug("Offsets for checkpoint {} have already been committed.", checkpointId);
            return;
        }

        if (committedPartitions.isEmpty()) {
            LOG.debug("There are no offsets to commit for checkpoint {}.", checkpointId);
            removeAllOffsetsToCommitUpToCheckpoint(checkpointId);
            return;
        }

        ((KafkaSourceFetcherManager) splitFetcherManager)
                .commitOffsets(
                        committedPartitions,
                        (ignored, e) -> {
                            // The offset commit here is needed by the external monitoring. It won't
                            // break Flink job's correctness if we fail to commit the offset here.
                            if (e != null) {
                                kafkaSourceReaderMetrics.recordFailedCommit();
                                LOG.warn(
                                        "Failed to commit consumer offsets for checkpoint {}",
                                        checkpointId,
                                        e);
                            } else {
                                LOG.debug(
                                        "Successfully committed offsets for checkpoint {}",
                                        checkpointId);
                                kafkaSourceReaderMetrics.recordSucceededCommit();
                                // If the finished topic partition has been committed, we remove it
                                // from the offsets of the finished splits map.
                                committedPartitions.forEach(
                                        (tp, offset) ->
                                                kafkaSourceReaderMetrics.recordCommittedOffset(
                                                        tp, offset.offset()));
                                offsetsOfFinishedSplits
                                        .entrySet()
                                        .removeIf(
                                                entry ->
                                                        committedPartitions.containsKey(
                                                                entry.getKey()));
                                removeAllOffsetsToCommitUpToCheckpoint(checkpointId);
                            }
                        });
    }

    private void removeAllOffsetsToCommitUpToCheckpoint(long checkpointId) {
        while (!offsetsToCommit.isEmpty() && offsetsToCommit.firstKey() <= checkpointId) {
            offsetsToCommit.remove(offsetsToCommit.firstKey());
        }
    }

    @Override
    protected KafkaPartitionSplitState initializedState(KafkaPartitionSplit split) {
        return new KafkaPartitionSplitState(split);
    }

    @Override
    protected KafkaPartitionSplit toSplitType(String splitId, KafkaPartitionSplitState splitState) {
        return splitState.toKafkaPartitionSplit();
    }

    @Override
    public void triggerSourceControl(String key, String value) {
        LOG.info("Kafka Reader triggerSourceControl key = {}. value = {}", key, value);
        switch (HotUpdateType.getType(key)) {
            case ENABLE_CHECKPOINT:
                // enable cp then stop handler; disable cp then start handler.
                configureCommitOffsetsHandler(!Boolean.valueOf(value));
                break;
            case SEEK_TO_END:
                ((KafkaSourceFetcherManager) splitFetcherManager).seekToEnd();
                break;
            case JOB_SOURCE_SAMPLING_LOSS_RATE:
                ((KafkaSourceFetcherManager) splitFetcherManager)
                        .updateSourceSamplingLossRate(Double.parseDouble(value));
                break;
            case JOB_SOURCE_LIMIT_QPS:
                ((KafkaSourceFetcherManager) splitFetcherManager)
                        .setRateLimiter(Double.parseDouble(value) / context.currentParallelism());
                if (currentFetch != null) {
                    ((KafkaPartitionSplitReader.KafkaPartitionSplitRecords) currentFetch)
                            .setRateLimiter(
                                    Double.parseDouble(value) / context.currentParallelism());
                }
                break;
            case JOB_SOURCE_LIMIT_RATE:
                ((KafkaSourceFetcherManager) splitFetcherManager)
                        .updateSourceLimitRate(Double.parseDouble(value));
                if (currentFetch != null) {
                    ((KafkaPartitionSplitReader.KafkaPartitionSplitRecords) currentFetch)
                            .setLimitRate(Double.parseDouble(value));
                }
                break;
            default:
                LOG.warn("Hot update type {} and value {} is not support!", key, value);
                break;
        }
    }

    private void configureCommitOffsetsHandler(boolean enable) {
        if (!commitOffsetsOnCheckpoint) {
            return;
        }

        if (splitFetcherManager.isClosed()) {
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
        // mock a checkpoint id
        List<KafkaPartitionSplit> splits = super.snapshotState(-1);
        if (!splits.isEmpty()) {
            Map<TopicPartition, OffsetAndMetadata> offsetsMap = new HashMap<>();
            for (KafkaPartitionSplit split : splits) {
                // If the checkpoint is triggered before the partition starting offsets
                // is retrieved, do not commit the offsets for those partitions.
                if (split.getStartingOffset() >= 0) {
                    offsetsMap.put(
                            split.getTopicPartition(),
                            new OffsetAndMetadata(split.getStartingOffset()));
                }
            }
            // Put offsets of all the finished splits.
            offsetsMap.putAll(offsetsOfFinishedSplits);

            if (!offsetsMap.isEmpty()) {
                ((KafkaSourceFetcherManager) splitFetcherManager)
                        .commitOffsets(
                                offsetsMap,
                                (ignored, e) -> {
                                    // The offset commit here is needed by the external monitoring.
                                    // It won't
                                    // break Flink job's correctness if we fail to commit the offset
                                    // here.
                                    if (e != null) {
                                        kafkaSourceReaderMetrics.recordFailedCommit();
                                        LOG.warn(
                                                "Failed to commit consumer offsets for period thread",
                                                e);
                                    } else {
                                        LOG.info(
                                                "Successfully committed offsets for period thread, {}",
                                                offsetsMap);
                                        kafkaSourceReaderMetrics.recordSucceededCommit();
                                        // If the finished topic partition has been committed, we
                                        // remove it from the offsets of the finished splits map.
                                        offsetsMap.forEach(
                                                (tp, offset) ->
                                                        kafkaSourceReaderMetrics
                                                                .recordCommittedOffset(
                                                                        tp, offset.offset()));
                                        offsetsOfFinishedSplits
                                                .entrySet()
                                                .removeIf(
                                                        entry ->
                                                                offsetsMap.containsKey(
                                                                        entry.getKey()));
                                    }
                                });
            }
        }
    }

    private void stopCommitOffsetsHandler() {
        if (currentPeriodicCommitOffsetsHandler != null) {
            currentPeriodicCommitOffsetsHandler.cancel(true);
            currentPeriodicCommitOffsetsHandler = null;
        }
    }

    public Map<String, SplitsAssignment.SplitAssignmentStatus> getStatedSplits() {
        Map<String, SplitsAssignment.SplitAssignmentStatus> splits = super.getStatedSplits();
        offsetsOfFinishedSplits.forEach(
                (tp, offsetAndMetadata) ->
                        splits.put(tp.toString(), SplitsAssignment.SplitAssignmentStatus.FINISHED));
        return splits;
    }

    // ------------------------

    @VisibleForTesting
    SortedMap<Long, Map<TopicPartition, OffsetAndMetadata>> getOffsetsToCommit() {
        return offsetsToCommit;
    }

    @VisibleForTesting
    int getNumAliveFetchers() {
        return splitFetcherManager.getNumAliveFetchers();
    }
}
