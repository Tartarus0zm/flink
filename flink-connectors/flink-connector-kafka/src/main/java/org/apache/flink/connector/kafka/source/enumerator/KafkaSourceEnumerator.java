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

package org.apache.flink.connector.kafka.source.enumerator;

import org.apache.flink.annotation.Internal;
import org.apache.flink.annotation.VisibleForTesting;
import org.apache.flink.api.connector.source.Boundedness;
import org.apache.flink.api.connector.source.SplitEnumerator;
import org.apache.flink.api.connector.source.SplitEnumeratorContext;
import org.apache.flink.api.connector.source.SplitsAssignment;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.connector.kafka.source.KafkaSourceOptions;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.connector.kafka.source.enumerator.subscriber.KafkaSubscriber;
import org.apache.flink.connector.kafka.source.reader.KafkaSourceReader;
import org.apache.flink.connector.kafka.source.split.KafkaPartitionSplit;
import org.apache.flink.connector.kafka.util.KwaiKafkaUtils;
import org.apache.flink.core.io.SimpleVersionedSerializer;
import org.apache.flink.runtime.jobgraph.OperatorID;
import org.apache.flink.runtime.state.RecoverableFromMasterFailover;
import org.apache.flink.runtime.taskexecutor.TaskExecutionInfo;
import org.apache.flink.util.CollectionUtil;
import org.apache.flink.util.FlinkRuntimeException;

import org.apache.flink.shaded.guava31.com.google.common.collect.Sets;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndTimestamp;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.function.Consumer;
import java.util.stream.Collectors;

import static org.apache.flink.runtime.source.coordinator.SourceCoordinatorSerdeUtils.deserializeSplitWithStatus;

/** The enumerator class for Kafka source. */
@Internal
public class KafkaSourceEnumerator
        implements SplitEnumerator<KafkaPartitionSplit, KafkaSourceEnumState>,
                RecoverableFromMasterFailover {
    private static final Logger LOG = LoggerFactory.getLogger(KafkaSourceEnumerator.class);
    private final KafkaSubscriber subscriber;
    private final OffsetsInitializer startingOffsetInitializer;
    private final OffsetsInitializer stoppingOffsetInitializer;
    private final OffsetsInitializer newDiscoveryOffsetsInitializer;
    private final Properties properties;
    private final long partitionDiscoveryIntervalMs;
    private final SplitEnumeratorContext<KafkaPartitionSplit> context;
    private final Boundedness boundedness;

    /** Partitions that have been assigned to readers. */
    private final Set<TopicPartition> assignedPartitions;

    /**
     * The partitions that have been discovered during initialization but not assigned to readers
     * yet.
     */
    private final Set<TopicPartition> unassignedInitialPartitions;

    /**
     * The discovered and initialized partition splits that are waiting for owner reader to be
     * ready.
     */
    private final Map<Integer, Set<KafkaPartitionSplit>> pendingPartitionSplitAssignment;

    /** The consumer group id used for this KafkaSource. */
    private final String consumerGroupId;

    // Lazily instantiated or mutable fields.
    private KafkaConsumer<byte[], byte[]> consumer;

    // This flag will be marked as true if periodically partition discovery is disabled AND the
    // initializing partition discovery has finished.
    private boolean noMoreNewPartitionSplits = false;
    // this flag will be marked as true if initial partitions are discovered after enumerator starts
    private boolean initialDiscoveryFinished;
    private final int partitionSampleNum;
    private final Set<Integer> splitsBackReaders;

    private boolean hasSplitsUnInitialized = true;

    public KafkaSourceEnumerator(
            KafkaSubscriber subscriber,
            OffsetsInitializer startingOffsetInitializer,
            OffsetsInitializer stoppingOffsetInitializer,
            Properties properties,
            SplitEnumeratorContext<KafkaPartitionSplit> context,
            Boundedness boundedness) {
        this(
                subscriber,
                startingOffsetInitializer,
                stoppingOffsetInitializer,
                properties,
                context,
                boundedness,
                new KafkaSourceEnumState(Collections.emptySet(), Collections.emptySet(), false));
    }

    public KafkaSourceEnumerator(
            KafkaSubscriber subscriber,
            OffsetsInitializer startingOffsetInitializer,
            OffsetsInitializer stoppingOffsetInitializer,
            Properties properties,
            SplitEnumeratorContext<KafkaPartitionSplit> context,
            Boundedness boundedness,
            KafkaSourceEnumState kafkaSourceEnumState) {
        this.subscriber = subscriber;
        this.startingOffsetInitializer = startingOffsetInitializer;
        this.stoppingOffsetInitializer = stoppingOffsetInitializer;
        this.newDiscoveryOffsetsInitializer = OffsetsInitializer.earliest();
        this.properties = properties;
        this.context = context;
        this.boundedness = boundedness;
        this.partitionSampleNum = KwaiKafkaUtils.getPartitionSampleNum(properties);

        this.assignedPartitions = new HashSet<>(kafkaSourceEnumState.assignedPartitions());
        this.pendingPartitionSplitAssignment = new HashMap<>();
        this.partitionDiscoveryIntervalMs =
                KafkaSourceOptions.getOption(
                        properties,
                        KafkaSourceOptions.PARTITION_DISCOVERY_INTERVAL_MS,
                        Long::parseLong);
        this.consumerGroupId = properties.getProperty(ConsumerConfig.GROUP_ID_CONFIG);
        this.unassignedInitialPartitions =
                new HashSet<>(kafkaSourceEnumState.unassignedInitialPartitions());
        this.initialDiscoveryFinished = kafkaSourceEnumState.initialDiscoveryFinished();
        this.splitsBackReaders = new HashSet<>();
    }

    /**
     * Start the enumerator.
     *
     * <p>Depending on {@link #partitionDiscoveryIntervalMs}, the enumerator will trigger a one-time
     * partition discovery, or schedule a callable for discover partitions periodically.
     *
     * <p>The invoking chain of partition discovery would be:
     *
     * <ol>
     *   <li>{@link #getSubscribedTopicPartitions} in worker thread
     *   <li>{@link #checkPartitionChanges} in coordinator thread
     *   <li>{@link #initializePartitionSplits} in worker thread
     *   <li>{@link #handlePartitionSplitChanges} in coordinator thread
     * </ol>
     */
    @Override
    public void start() {
        this.consumer = getKafkaConsumer();
        if (partitionDiscoveryIntervalMs > 0) {
            LOG.info(
                    "Starting the KafkaSourceEnumerator for consumer group {} "
                            + "with partition discovery interval of {} ms.",
                    consumerGroupId,
                    partitionDiscoveryIntervalMs);
            context.callAsync(
                    this::getSubscribedTopicPartitions,
                    this::checkPartitionChanges,
                    0,
                    partitionDiscoveryIntervalMs);
        } else {
            LOG.info(
                    "Starting the KafkaSourceEnumerator for consumer group {} "
                            + "without periodic partition discovery.",
                    consumerGroupId);
            context.callAsync(this::getSubscribedTopicPartitions, this::checkPartitionChanges);
        }
    }

    @Override
    public void handleSplitRequest(int subtaskId, @Nullable String requesterHostname) {
        // the kafka source pushes splits eagerly, rather than act upon split requests
    }

    @Override
    public void addSplitsBack(List<KafkaPartitionSplit> splits, int subtaskId) {
        addPartitionSplitChangeToPendingAssignments(splits);
        splitsBackReaders.add(subtaskId);
        // If the failed subtask has already restarted, we need to assign pending splits to it
        if (context.registeredReaders().containsKey(subtaskId)) {
            assignPendingPartitionSplits(Collections.singleton(subtaskId));
        }
    }

    @Override
    public void addReader(int subtaskId) {
        LOG.debug(
                "Adding reader {} to KafkaSourceEnumerator for consumer group {}.",
                subtaskId,
                consumerGroupId);
        assignPendingPartitionSplits(Collections.singleton(subtaskId));
    }

    @Override
    public void registerSplits(int subtaskId, List<KafkaPartitionSplit> splits) {
        if (CollectionUtil.isNullOrEmpty(splits)) {
            return;
        }
        LOG.info("Registering splits {} from subtask {}.", splits, subtaskId);
        Map<Integer, List<KafkaPartitionSplit>> registerAssignment =
                Collections.singletonMap(subtaskId, splits);
        context.registerSplitsAssignment(new SplitsAssignment<>(registerAssignment));

        if (context.getAssignedAssignments().size() == context.currentParallelism()) {
            hasSplitsUnInitialized = false;
        }
    }

    @Override
    public boolean hasSplitsUnInitialized() {
        return hasSplitsUnInitialized;
    }

    @Override
    public KafkaSourceEnumState snapshotState(long checkpointId) throws Exception {
        return new KafkaSourceEnumState(
                assignedPartitions, unassignedInitialPartitions, initialDiscoveryFinished);
    }

    @Override
    public void close() {
        if (consumer != null) {
            consumer.close();
        }
    }

    @Override
    public boolean recoverFromTaskExecutionInfo(
            SimpleVersionedSerializer<?> serializer,
            List<TaskExecutionInfo> taskExecutionInfos,
            OperatorID coordinatorAssociatedOperatorID) {
        // to recover enumerator states from tasks
        // deserialize from byte[] and update enumerator state
        LOG.info(
                "Start to recover coordinator states for operator {}",
                coordinatorAssociatedOperatorID);
        Set<TopicPartition> allAssignedTopicPartitions = new HashSet<>();
        Set<TopicPartition> allFinishedTopicPartitions = new HashSet<>();
        for (TaskExecutionInfo taskExecutionInfo : taskExecutionInfos) {
            Map<OperatorID, byte[]> operatorStates = taskExecutionInfo.getOperatorStates();
            for (Map.Entry<OperatorID, byte[]> operatorState : operatorStates.entrySet()) {
                OperatorID operatorId = operatorState.getKey();
                if (operatorId == null || !operatorId.equals(coordinatorAssociatedOperatorID)) {
                    LOG.debug("Skip to recover coordinator states for operator {}.", operatorId);
                    continue;
                }
                byte[] splitWithStatusBytes = operatorState.getValue();
                try {
                    SimpleVersionedSerializer<Map<String, SplitsAssignment.SplitAssignmentStatus>>
                            typedSerializer =
                                    (SimpleVersionedSerializer<
                                                    Map<
                                                            String,
                                                            SplitsAssignment
                                                                    .SplitAssignmentStatus>>)
                                            serializer;
                    Tuple2<String, Map<String, SplitsAssignment.SplitAssignmentStatus>>
                            readerClassAndsplitWithStatus =
                                    deserializeSplitWithStatus(
                                            splitWithStatusBytes, typedSerializer);
                    String readerClass = readerClassAndsplitWithStatus.f0;
                    LOG.info("Deserialized reader class is {}", readerClass);
                    if (readerClass.equals(KafkaSourceReader.class.getSimpleName())) {
                        Map<String, SplitsAssignment.SplitAssignmentStatus> splitWithStatus =
                                readerClassAndsplitWithStatus.f1;
                        Set<TopicPartition> assignedTopicPartitions =
                                getPartitionsWithStatus(
                                        splitWithStatus,
                                        SplitsAssignment.SplitAssignmentStatus.ASSIGNED);
                        Set<TopicPartition> finishedTopicPartitions =
                                getPartitionsWithStatus(
                                        splitWithStatus,
                                        SplitsAssignment.SplitAssignmentStatus.FINISHED);

                        LOG.info(
                                "Reported assigned splits {} and finished splits {} for operator {}",
                                assignedTopicPartitions,
                                finishedTopicPartitions,
                                operatorId);
                        allAssignedTopicPartitions.addAll(assignedTopicPartitions);
                        allFinishedTopicPartitions.addAll(finishedTopicPartitions);
                    }
                } catch (IOException e) {
                    LOG.warn("Failed to deserialize splitWithStatus", e);
                    return false;
                }
            }
        }
        LOG.info(
                "origin kafka states are assignedPartitions = {}, unassignedInitialPartitions = {}, initialDiscoveryFinished = {}, pendingPartitionSplitAssignment = {}",
                assignedPartitions,
                unassignedInitialPartitions,
                initialDiscoveryFinished,
                pendingPartitionSplitAssignment);

        if (assignedPartitions.size() > 0
                || unassignedInitialPartitions.size() > 0
                || allFinishedTopicPartitions.containsAll(
                        Sets.union(assignedPartitions, unassignedInitialPartitions))) {
            initialDiscoveryFinished = true;
        }

        assignedPartitions.addAll(allAssignedTopicPartitions);
        assignedPartitions.removeAll(allFinishedTopicPartitions);

        Set<TopicPartition> tpAssignedOrFinished =
                Sets.union(assignedPartitions, allFinishedTopicPartitions);
        unassignedInitialPartitions.removeAll(tpAssignedOrFinished);

        pendingPartitionSplitAssignment.forEach(
                (ignored, splitSet) -> {
                    for (TopicPartition tp : tpAssignedOrFinished) {
                        splitSet.removeIf(split -> split.splitId().equals(tp.toString()));
                    }
                });
        LOG.info(
                "After recovered from JM failover, kafka states are assignedPartitions = {}, unassignedInitialPartitions = {}, initialDiscoveryFinished = {}, pendingPartitionSplitAssignment = {}",
                assignedPartitions,
                unassignedInitialPartitions,
                initialDiscoveryFinished,
                pendingPartitionSplitAssignment);
        return true;
    }

    private Set<TopicPartition> getPartitionsWithStatus(
            Map<String, SplitsAssignment.SplitAssignmentStatus> splitWithStatus,
            SplitsAssignment.SplitAssignmentStatus status) {
        return splitWithStatus.entrySet().stream()
                .filter(entry -> entry.getValue().equals(status))
                .map(entry -> createTopicPartitionFromSplitId(entry.getKey()))
                .collect(Collectors.toSet());
    }

    private TopicPartition createTopicPartitionFromSplitId(String splitId) {
        String topic = splitId.split("-")[0];
        int partition = Integer.parseInt(splitId.split("-")[1]);
        return new TopicPartition(topic, partition);
    }

    // ----------------- private methods -------------------

    /**
     * List subscribed topic partitions on Kafka brokers.
     *
     * <p>NOTE: This method should only be invoked in the worker executor thread, because it
     * requires network I/O with Kafka brokers.
     *
     * @return Set of subscribed {@link TopicPartition}s
     */
    private Set<TopicPartition> getSubscribedTopicPartitions() {
        Set<TopicPartition> partitions = subscriber.getSubscribedTopicPartitions(consumer);
        if (partitionSampleNum > 0) {
            // partition sampling is enabled, we should ensure that the return set is consistent
            Set<TopicPartition> samplePartitions = new HashSet<>();
            for (TopicPartition partition : partitions) {
                if (partition.partition() < partitionSampleNum) {
                    samplePartitions.add(partition);
                }
            }
            return samplePartitions;
        }
        return partitions;
    }

    /**
     * Check if there's any partition changes within subscribed topic partitions fetched by worker
     * thread, and invoke {@link KafkaSourceEnumerator#initializePartitionSplits(PartitionChange)}
     * in worker thread to initialize splits for new partitions.
     *
     * <p>NOTE: This method should only be invoked in the coordinator executor thread.
     *
     * @param fetchedPartitions Map from topic name to its description
     * @param t Exception in worker thread
     */
    private void checkPartitionChanges(Set<TopicPartition> fetchedPartitions, Throwable t) {
        if (t != null) {
            throw new FlinkRuntimeException(
                    "Failed to list subscribed topic partitions due to ", t);
        }

        if (!initialDiscoveryFinished) {
            unassignedInitialPartitions.addAll(fetchedPartitions);
            initialDiscoveryFinished = true;
        }

        final PartitionChange partitionChange = getPartitionChange(fetchedPartitions);
        if (partitionChange.isEmpty()) {
            return;
        }
        context.callAsync(
                () -> initializePartitionSplits(partitionChange),
                this::handlePartitionSplitChanges);
    }

    /**
     * Initialize splits for newly discovered partitions.
     *
     * <p>Enumerator will be responsible for fetching offsets when initializing splits if:
     *
     * <ul>
     *   <li>using timestamp for initializing offset
     *   <li>or using specified offset, but the offset is not provided for the newly discovered
     *       partitions
     * </ul>
     *
     * <p>Otherwise offsets will be initialized by readers.
     *
     * <p>NOTE: This method should only be invoked in the worker executor thread, because it
     * potentially requires network I/O with Kafka brokers for fetching offsets.
     *
     * @param partitionChange Newly discovered and removed partitions
     * @return {@link KafkaPartitionSplit} of new partitions and {@link TopicPartition} of removed
     *     partitions
     */
    private PartitionSplitChange initializePartitionSplits(PartitionChange partitionChange) {
        Set<TopicPartition> newPartitions =
                Collections.unmodifiableSet(partitionChange.getNewPartitions());

        OffsetsInitializer.PartitionOffsetsRetriever offsetsRetriever = getOffsetsRetriever();
        // initial partitions use OffsetsInitializer specified by the user while new partitions use
        // EARLIEST
        Map<TopicPartition, Long> startingOffsets = new HashMap<>();
        startingOffsets.putAll(
                newDiscoveryOffsetsInitializer.getPartitionOffsets(
                        newPartitions, offsetsRetriever));
        startingOffsets.putAll(
                startingOffsetInitializer.getPartitionOffsets(
                        unassignedInitialPartitions, offsetsRetriever));

        Map<TopicPartition, Long> stoppingOffsets =
                stoppingOffsetInitializer.getPartitionOffsets(newPartitions, offsetsRetriever);

        Set<KafkaPartitionSplit> partitionSplits = new HashSet<>(newPartitions.size());
        for (TopicPartition tp : newPartitions) {
            Long startingOffset = startingOffsets.get(tp);
            long stoppingOffset =
                    stoppingOffsets.getOrDefault(tp, KafkaPartitionSplit.NO_STOPPING_OFFSET);
            partitionSplits.add(new KafkaPartitionSplit(tp, startingOffset, stoppingOffset));
        }
        return new PartitionSplitChange(partitionSplits, partitionChange.getRemovedPartitions());
    }

    /**
     * Mark partition splits initialized by {@link
     * KafkaSourceEnumerator#initializePartitionSplits(PartitionChange)} as pending and try to
     * assign pending splits to registered readers.
     *
     * <p>NOTE: This method should only be invoked in the coordinator executor thread.
     *
     * @param partitionSplitChange Partition split changes
     * @param t Exception in worker thread
     */
    private void handlePartitionSplitChanges(
            PartitionSplitChange partitionSplitChange, Throwable t) {
        if (t != null) {
            throw new FlinkRuntimeException("Failed to initialize partition splits due to ", t);
        }
        if (partitionDiscoveryIntervalMs <= 0) {
            LOG.debug("Partition discovery is disabled.");
            noMoreNewPartitionSplits = true;
        }
        // TODO: Handle removed partitions.
        addPartitionSplitChangeToPendingAssignments(partitionSplitChange.newPartitionSplits);
        assignPendingPartitionSplits(context.registeredReaders().keySet());
    }

    // This method should only be invoked in the coordinator executor thread.
    private void addPartitionSplitChangeToPendingAssignments(
            Collection<KafkaPartitionSplit> newPartitionSplits) {
        int numReaders = context.currentParallelism();
        for (KafkaPartitionSplit split : newPartitionSplits) {
            int ownerReader = getSplitOwner(split.getTopicPartition(), numReaders);
            pendingPartitionSplitAssignment
                    .computeIfAbsent(ownerReader, r -> new HashSet<>())
                    .add(split);
        }
        LOG.debug(
                "Assigned {} to {} readers of consumer group {}.",
                newPartitionSplits,
                numReaders,
                consumerGroupId);
    }

    // This method should only be invoked in the coordinator executor thread.
    private void assignPendingPartitionSplits(Set<Integer> pendingReaders) {
        Map<Integer, List<KafkaPartitionSplit>> incrementalAssignment = new HashMap<>();

        // Check if there's any pending splits for given readers
        for (int pendingReader : pendingReaders) {
            checkReaderRegistered(pendingReader);

            // Remove pending assignment for the reader
            final Set<KafkaPartitionSplit> pendingAssignmentForReader =
                    pendingPartitionSplitAssignment.remove(pendingReader);

            if (pendingAssignmentForReader != null && !pendingAssignmentForReader.isEmpty()) {
                // adjust start offset
                final Set<KafkaPartitionSplit> finalPendingAssignmentForReader =
                        adjustSplitStartOffset(pendingAssignmentForReader, pendingReader);

                // Put pending assignment into incremental assignment
                incrementalAssignment
                        .computeIfAbsent(pendingReader, (ignored) -> new ArrayList<>())
                        .addAll(finalPendingAssignmentForReader);

                // Mark pending partitions as already assigned
                finalPendingAssignmentForReader.forEach(
                        split -> {
                            assignedPartitions.add(split.getTopicPartition());
                            unassignedInitialPartitions.remove(split.getTopicPartition());
                        });
            }
        }

        // Assign pending splits to readers
        if (!incrementalAssignment.isEmpty()) {
            LOG.info("Assigning splits to readers {}", incrementalAssignment);
            context.assignSplits(new SplitsAssignment<>(incrementalAssignment));
        }

        // If periodically partition discovery is disabled and the initializing discovery has done,
        // signal NoMoreSplitsEvent to pending readers
        if (noMoreNewPartitionSplits && boundedness == Boundedness.BOUNDED) {
            LOG.debug(
                    "No more KafkaPartitionSplits to assign. Sending NoMoreSplitsEvent to reader {}"
                            + " in consumer group {}.",
                    pendingReaders,
                    consumerGroupId);
            pendingReaders.forEach(context::signalNoMoreSplits);
        }
        splitsBackReaders.removeAll(pendingReaders);
    }

    private Set<KafkaPartitionSplit> adjustSplitStartOffset(
            Set<KafkaPartitionSplit> pendingAssignmentForReader, int reader) {
        // only split reassign need adjust start offset
        if (startingOffsetInitializer.isDynamicStartOffset()
                && splitsBackReaders.contains(reader)) {
            OffsetsInitializer.PartitionOffsetsRetriever offsetsRetriever = getOffsetsRetriever();
            Set<TopicPartition> tmpUnassignedInitialPartitions =
                    pendingAssignmentForReader.stream()
                            .map(KafkaPartitionSplit::getTopicPartition)
                            .collect(Collectors.toSet());
            final Map<TopicPartition, Long> startingOffsets =
                    startingOffsetInitializer.getPartitionOffsets(
                            tmpUnassignedInitialPartitions, offsetsRetriever);
            Set<KafkaPartitionSplit> newPendingAssignmentForReader = new HashSet<>();
            pendingAssignmentForReader.stream()
                    .forEach(
                            split -> {
                                long stopOffset =
                                        split.getStoppingOffset()
                                                .orElse(KafkaPartitionSplit.NO_STOPPING_OFFSET);
                                newPendingAssignmentForReader.add(
                                        new KafkaPartitionSplit(
                                                split.getTopicPartition(),
                                                startingOffsets.get(split.getTopicPartition()),
                                                stopOffset));
                            });
            return newPendingAssignmentForReader;
        }
        return pendingAssignmentForReader;
    }

    private void checkReaderRegistered(int readerId) {
        if (!context.registeredReaders().containsKey(readerId)) {
            throw new IllegalStateException(
                    String.format("Reader %d is not registered to source coordinator", readerId));
        }
    }

    @VisibleForTesting
    PartitionChange getPartitionChange(Set<TopicPartition> fetchedPartitions) {
        final Set<TopicPartition> removedPartitions = new HashSet<>();
        Consumer<TopicPartition> dedupOrMarkAsRemoved =
                (tp) -> {
                    if (!fetchedPartitions.remove(tp)) {
                        removedPartitions.add(tp);
                    }
                };

        assignedPartitions.forEach(dedupOrMarkAsRemoved);
        pendingPartitionSplitAssignment.forEach(
                (reader, splits) ->
                        splits.forEach(
                                split -> dedupOrMarkAsRemoved.accept(split.getTopicPartition())));

        if (!fetchedPartitions.isEmpty()) {
            LOG.info("Discovered new partitions: {}", fetchedPartitions);
        }
        if (!removedPartitions.isEmpty()) {
            LOG.info("Discovered removed partitions: {}", removedPartitions);
        }

        return new PartitionChange(fetchedPartitions, removedPartitions);
    }

    private KafkaConsumer<byte[], byte[]> getKafkaConsumer() {
        Properties dynamicConsumerProperties = new Properties();
        deepCopyProperties(properties, dynamicConsumerProperties);
        String clientIdPrefix =
                dynamicConsumerProperties.getProperty(KafkaSourceOptions.CLIENT_ID_PREFIX.key());
        dynamicConsumerProperties.setProperty(
                ConsumerConfig.CLIENT_ID_CONFIG, clientIdPrefix + "-enumerator-consumer");
        dynamicConsumerProperties.setProperty(
                ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG,
                ByteArrayDeserializer.class.getCanonicalName());
        dynamicConsumerProperties.setProperty(
                ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG,
                ByteArrayDeserializer.class.getCanonicalName());
        return new KafkaConsumer<byte[], byte[]>(dynamicConsumerProperties);
    }

    private OffsetsInitializer.PartitionOffsetsRetriever getOffsetsRetriever() {
        String groupId = properties.getProperty(ConsumerConfig.GROUP_ID_CONFIG);
        return new PartitionOffsetsRetrieverImpl(getKafkaConsumer(), groupId);
    }

    /**
     * Returns the index of the target subtask that a specific Kafka partition should be assigned
     * to.
     *
     * <p>The resulting distribution of partitions of a single topic has the following contract:
     *
     * <ul>
     *   <li>1. Uniformly distributed across subtasks
     *   <li>2. Partitions are round-robin distributed (strictly clockwise w.r.t. ascending subtask
     *       indices) by using the partition id as the offset from a starting index (i.e., the index
     *       of the subtask which partition 0 of the topic will be assigned to, determined using the
     *       topic name).
     * </ul>
     *
     * @param tp the Kafka partition to assign.
     * @param numReaders the total number of readers.
     * @return the id of the subtask that owns the split.
     */
    @VisibleForTesting
    static int getSplitOwner(TopicPartition tp, int numReaders) {
        int startIndex = ((tp.topic().hashCode() * 31) & 0x7FFFFFFF) % numReaders;

        // here, the assumption is that the id of Kafka partitions are always ascending
        // starting from 0, and therefore can be used directly as the offset clockwise from the
        // start index
        return (startIndex + tp.partition()) % numReaders;
    }

    @VisibleForTesting
    static void deepCopyProperties(Properties from, Properties to) {
        for (String key : from.stringPropertyNames()) {
            to.setProperty(key, from.getProperty(key));
        }
    }

    @VisibleForTesting
    public Set<TopicPartition> getAssignedPartitions() {
        return assignedPartitions;
    }

    @VisibleForTesting
    public Set<TopicPartition> getUnassignedInitialPartitions() {
        return unassignedInitialPartitions;
    }

    @VisibleForTesting
    public Map<Integer, Set<KafkaPartitionSplit>> getPendingPartitionSplitAssignment() {
        return pendingPartitionSplitAssignment;
    }

    @VisibleForTesting
    public boolean isInitialDiscoveryFinished() {
        return initialDiscoveryFinished;
    }

    // --------------- private class ---------------

    /** A container class to hold the newly added partitions and removed partitions. */
    @VisibleForTesting
    static class PartitionChange {
        private final Set<TopicPartition> newPartitions;
        private final Set<TopicPartition> removedPartitions;

        PartitionChange(Set<TopicPartition> newPartitions, Set<TopicPartition> removedPartitions) {
            this.newPartitions = newPartitions;
            this.removedPartitions = removedPartitions;
        }

        public Set<TopicPartition> getNewPartitions() {
            return newPartitions;
        }

        public Set<TopicPartition> getRemovedPartitions() {
            return removedPartitions;
        }

        public boolean isEmpty() {
            return newPartitions.isEmpty() && removedPartitions.isEmpty();
        }
    }

    private static class PartitionSplitChange {
        private final Set<KafkaPartitionSplit> newPartitionSplits;
        private final Set<TopicPartition> removedPartitions;

        private PartitionSplitChange(
                Set<KafkaPartitionSplit> newPartitionSplits,
                Set<TopicPartition> removedPartitions) {
            this.newPartitionSplits = Collections.unmodifiableSet(newPartitionSplits);
            this.removedPartitions = Collections.unmodifiableSet(removedPartitions);
        }
    }

    /** The implementation for offsets retriever with a consumer and an admin client. */
    @VisibleForTesting
    public static class PartitionOffsetsRetrieverImpl
            implements OffsetsInitializer.PartitionOffsetsRetriever, AutoCloseable {
        private final KafkaConsumer<byte[], byte[]> consumer;
        private final String groupId;

        public PartitionOffsetsRetrieverImpl(
                KafkaConsumer<byte[], byte[]> consumer, String groupId) {
            this.consumer = consumer;
            this.groupId = groupId;
        }

        @Override
        public Map<TopicPartition, Long> committedOffsets(Collection<TopicPartition> partitions) {
            Map<TopicPartition, Long> offsets = new HashMap<>();
            partitions.forEach(
                    topicPartition ->
                            offsets.put(
                                    topicPartition, consumer.committed(topicPartition).offset()));
            return offsets;
        }

        @Override
        public Map<TopicPartition, Long> endOffsets(Collection<TopicPartition> partitions) {
            return consumer.endOffsets(partitions);
        }

        @Override
        public Map<TopicPartition, Long> beginningOffsets(Collection<TopicPartition> partitions) {
            return consumer.beginningOffsets(partitions);
        }

        @Override
        public Map<TopicPartition, OffsetAndTimestamp> offsetsForTimes(
                Map<TopicPartition, Long> timestampsToSearch) {
            return consumer.offsetsForTimes(timestampsToSearch);
        }

        @Override
        public void close() throws Exception {
            if (null != consumer) {
                consumer.close();
            }
        }
    }
}
