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

import org.apache.flink.annotation.PublicEvolving;
import org.apache.flink.api.common.functions.RuntimeContext;
import org.apache.flink.api.common.serialization.SerializationSchema;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.KwaiKafkaOptions;
import org.apache.flink.connector.kafka.util.KwaiKafkaUtils;
import org.apache.flink.streaming.api.operators.StreamingRuntimeContext;
import org.apache.flink.streaming.connectors.kafka.config.ProducerMode;
import org.apache.flink.streaming.connectors.kafka.internals.FlinkKafkaProducerStrategy;
import org.apache.flink.streaming.connectors.kafka.internals.KeyedSerializationSchemaWrapper;
import org.apache.flink.streaming.connectors.kafka.internals.ProducerRecordWrapper;
import org.apache.flink.streaming.connectors.kafka.internals.ProducerWrapper;
import org.apache.flink.streaming.connectors.kafka.internals.ProducerWrapper010;
import org.apache.flink.streaming.connectors.kafka.partitioner.FlinkFixedPartitioner;
import org.apache.flink.streaming.connectors.kafka.partitioner.FlinkKafkaDelegatePartitioner;
import org.apache.flink.streaming.connectors.kafka.partitioner.FlinkKafkaPartitioner;
import org.apache.flink.streaming.util.serialization.KeyedSerializationSchema;

import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;

import javax.annotation.Nullable;

import java.util.ArrayDeque;
import java.util.Deque;
import java.util.Properties;

/**
 * Flink Sink to produce data into two Kafka topics with the same name but in different clusters.
 * This producer is compatible with Kafka 0.10.x
 */
@PublicEvolving
public class FlinkKafkaTwoClustersProducer010<T> extends FlinkKafkaTwoClustersProducerBase<T> {

    private static final long serialVersionUID = 1L;

    /** Flag controlling whether we are writing the Flink record's timestamp into Kafka. */
    private boolean writeTimestampToKafka = false;

    private KafkaProducerSampleReplayFunction<T> kafkaProducerSampleReplayFunction;

    // ---------------------- Regular constructors------------------

    /**
     * Creates a FlinkKafkaTwoClustersProducer for a given topic. the sink produces a DataStream to
     * the topic.
     *
     * <p>Using this constructor, the default {@link FlinkFixedPartitioner} will be used as the
     * partitioner. This default partitioner maps each sink subtask to a single Kafka partition
     * (i.e. all records received by a sink subtask will end up in the same Kafka partition).
     *
     * <p>To use a custom partitioner, please use {@link #FlinkKafkaTwoClustersProducer010(String,
     * SerializationSchema, Properties, Properties, FlinkKafkaPartitioner)} instead.
     *
     * @param topicId ID of the Kafka topic.
     * @param serializationSchema User defined key-less serialization schema.
     * @param producerConfig1 Properties with the producer1 configuration.
     * @param producerConfig2 Properties with the producer2 configuration.
     */
    public FlinkKafkaTwoClustersProducer010(
            String topicId,
            SerializationSchema<T> serializationSchema,
            Properties producerConfig1,
            Properties producerConfig2) {
        this(
                topicId,
                new KeyedSerializationSchemaWrapper<>(serializationSchema),
                producerConfig1,
                producerConfig2,
                new FlinkFixedPartitioner<T>());
    }

    /**
     * Creates a FlinkKafkaTwoClustersProducer for a given topic. The sink produces its input to the
     * topic. It accepts a key-less {@link SerializationSchema} and possibly a custom {@link
     * FlinkKafkaPartitioner}.
     *
     * <p>Since a key-less {@link SerializationSchema} is used, all records sent to Kafka will not
     * have an attached key. Therefore, if a partitioner is also not provided, records will be
     * distributed to Kafka partitions in a round-robin fashion.
     *
     * @param topicId The topic to write data to
     * @param serializationSchema A key-less serializable serialization schema for turning user
     *     objects into a kafka-consumable byte[]
     * @param producerConfig1 Configuration properties for the KafkaProducer. 'bootstrap.servers.'
     *     is the only required argument.
     * @param producerConfig2 Configuration properties for the KafkaProducer. 'bootstrap.servers.'
     *     is the only required argument.
     * @param customPartitioner A serializable partitioner for assigning messages to Kafka
     *     partitions. If set to {@code null}, records will be distributed to Kafka partitions in a
     *     round-robin fashion.
     */
    public FlinkKafkaTwoClustersProducer010(
            String topicId,
            SerializationSchema<T> serializationSchema,
            Properties producerConfig1,
            Properties producerConfig2,
            @Nullable FlinkKafkaPartitioner<T> customPartitioner) {

        this(
                topicId,
                new KeyedSerializationSchemaWrapper<>(serializationSchema),
                producerConfig1,
                producerConfig2,
                customPartitioner);
    }

    // ------------------- Key/Value serialization schema constructors ----------------------

    /**
     * Creates a FlinkKafkaTwoClustersProducer for a given topic. The sink produces a DataStream to
     * the topic.
     *
     * <p>Using this constructor, the default {@link FlinkFixedPartitioner} will be used as the
     * partitioner. This default partitioner maps each sink subtask to a single Kafka partition
     * (i.e. all records received by a sink subtask will end up in the same Kafka partition).
     *
     * <p>To use a custom partitioner, please use {@link #FlinkKafkaTwoClustersProducer010(String,
     * KeyedSerializationSchema, Properties, Properties, FlinkKafkaPartitioner)} instead.
     *
     * @param topicId ID of the Kafka topic.
     * @param serializationSchema User defined serialization schema supporting key/value messages
     * @param producerConfig1 Properties with the producer configuration.
     * @param producerConfig2 Properties with the producer configuration.
     */
    public FlinkKafkaTwoClustersProducer010(
            String topicId,
            KeyedSerializationSchema<T> serializationSchema,
            Properties producerConfig1,
            Properties producerConfig2) {
        this(
                topicId,
                serializationSchema,
                producerConfig1,
                producerConfig2,
                new FlinkFixedPartitioner<T>());
    }

    /**
     * Creates a FlinkKafkaTwoClustersProducer for a given topic. The sink produces its input to the
     * topic. It accepts a keyed {@link KeyedSerializationSchema} and possibly a custom {@link
     * FlinkKafkaPartitioner}.
     *
     * <p>If a partitioner is not provided, written records will be partitioned by the attached key
     * of each record (as determined by {@link KeyedSerializationSchema#serializeKey(Object)}). If
     * written records do not have a key (i.e., {@link
     * KeyedSerializationSchema#serializeKey(Object)} returns {@code null}), they will be
     * distributed to Kafka partitions in a round-robin fashion.
     *
     * @param topicId The topic to write data to
     * @param serializationSchema A serializable serialization schema for turning user objects into
     *     a kafka-consumable byte[] supporting key/value messages
     * @param producerConfig1 Configuration properties for the KafkaProducer. 'bootstrap.servers.'
     *     is the only required argument.
     * @param producerConfig2 Configuration properties for the KafkaProducer. 'bootstrap.servers.'
     *     is the only required argument.
     * @param customPartitioner A serializable partitioner for assigning messages to Kafka
     *     partitions. If set to {@code null}, records will be partitioned by the key of each record
     *     (determined by {@link KeyedSerializationSchema#serializeKey(Object)}). If the keys are
     *     {@code null}, then records will be distributed to Kafka partitions in a round-robin
     *     fashion.
     */
    public FlinkKafkaTwoClustersProducer010(
            String topicId,
            KeyedSerializationSchema<T> serializationSchema,
            Properties producerConfig1,
            Properties producerConfig2,
            @Nullable FlinkKafkaPartitioner<T> customPartitioner) {

        super(topicId, serializationSchema, producerConfig1, producerConfig2, customPartitioner);
    }

    // ------------------- User configuration ----------------------

    /**
     * If set to true, Flink will write the (event time) timestamp attached to each record into
     * Kafka. Timestamps must be positive for Kafka to accept them.
     *
     * @param writeTimestampToKafka Flag indicating if Flink's internal timestamps are written to
     *     Kafka.
     */
    public void setWriteTimestampToKafka(boolean writeTimestampToKafka) {
        this.writeTimestampToKafka = writeTimestampToKafka;
    }

    // ----------------------------- Generic element processing  ---------------------------

    /** Initializes the connection to Kafka. */
    @Override
    public void open(Configuration configuration) throws Exception {
        checkAndAddDefaultClientID(producerConfig1);
        checkAndAddDefaultClientID(producerConfig2);

        producerConfigTimeoutInit(producerConfig1);
        producerConfigTimeoutInit(producerConfig2);

        KwaiKafkaUtils.initKafkaAuthProperties(producerConfig1);
        KwaiKafkaUtils.initKafkaAuthProperties(producerConfig2);

        LOG.info("FlinkKafkaTwoClustersProducer uses {} producer strategy", producerMode);
        if (producerMode == ProducerMode.MASTER_SLAVE) {
            producer1 = new ProducerWrapper010("producer1", producerConfig1, 10);
            producer2 = new ProducerWrapper010("producer2", producerConfig2, 0);
            flinkKafkaProducerStrategy = new FlinkMasterSlaveProducerStrategy();
        } else if (producerMode == ProducerMode.ROUND_ROBIN) {
            producer1 = new ProducerWrapper010("producer1", producerConfig1, 5);
            producer2 = new ProducerWrapper010("producer2", producerConfig2, 5);
            flinkKafkaProducerStrategy = new FlinkRoundRobinProducerStrategy();
        } else {
            throw new RuntimeException("Unknown producer mode: " + producerMode);
        }

        RuntimeContext ctx = getRuntimeContext();
        int subtaskIndex = ctx.getIndexOfThisSubtask();

        if (null != flinkKafkaPartitioner) {
            if (flinkKafkaPartitioner instanceof FlinkKafkaDelegatePartitioner) {
                throw new RuntimeException("FlinkKafkaDelegatePartitioner is unsupported");
            }
            flinkKafkaPartitioner.open(subtaskIndex, ctx.getNumberOfParallelSubtasks());
        }

        LOG.info(
                "Starting FlinkKafkaTwoClustersProducer ({}/{}) to produce into default topic {}",
                subtaskIndex,
                ctx.getNumberOfParallelSubtasks(),
                defaultTopicId);

        registerKafkaMetrics();

        if (flushOnCheckpoint
                && !((StreamingRuntimeContext) this.getRuntimeContext()).isCheckpointingEnabled()) {
            LOG.warn(
                    "Flushing on checkpoint is enabled, but checkpointing is not enabled. Disabling flushing.");
            flushOnCheckpoint = false;
        }

        if (partitionDiscoveryIntervalMillis1 != PARTITION_DISCOVERY_DISABLED) {
            LOG.info(
                    "FlinkKafkaTwoClustersProducer subtask {} enable partitionDiscovery1, discovery interval = {}ms",
                    subtaskIndex,
                    partitionDiscoveryIntervalMillis1);

            discoveryLoopThread1 =
                    new Thread(
                            new PartitionDiscovererThread(
                                    subtaskIndex,
                                    producer1.getName(),
                                    partitionDiscoveryIntervalMillis1,
                                    producerConfig1),
                            producer1.getName() + " discovery");
            discoveryLoopThread1.start();
        }

        if (partitionDiscoveryIntervalMillis2 != PARTITION_DISCOVERY_DISABLED) {
            LOG.info(
                    "FlinkKafkaTwoClustersProducer subtask {} enable partitionDiscovery2, discovery interval = {}ms",
                    subtaskIndex,
                    partitionDiscoveryIntervalMillis2);

            discoveryLoopThread2 =
                    new Thread(
                            new PartitionDiscovererThread(
                                    subtaskIndex,
                                    producer2.getName(),
                                    partitionDiscoveryIntervalMillis2,
                                    producerConfig2),
                            producer2.getName() + " discovery");
            discoveryLoopThread2.start();
        }

        resendRecordThread = new ResendRecordThread(producerLatch);
        resendRecordThread.start();

        setRateLimiter(
                conf.getDouble(KwaiKafkaOptions.JOB_SINK_LIMIT_QPS)
                        / ctx.getNumberOfParallelSubtasks());
    }

    @Override
    public void invoke(T value, Context context) throws Exception {

        producerLatch.waitUntilWakeup(false);

        if (kafkaProducerSampleReplayFunction != null) {
            value = kafkaProducerSampleReplayFunction.replaySample(value);
        }

        byte[] serializedKey = schema.serializeKey(value);
        byte[] serializedValue = schema.serializeValue(value);
        String targetTopic = schema.getTargetTopic(value);
        if (targetTopic == null) {
            targetTopic = defaultTopicId;
        }

        Long timestamp = null;
        if (this.writeTimestampToKafka) {
            timestamp = context.timestamp();
        }

        if (rateLimiter != null) {
            rateLimiter.acquire();
        }

        flinkKafkaProducerStrategy.send(
                value, targetTopic, timestamp, serializedKey, serializedValue);
    }

    @Override
    protected void flush() {
        if (this.producer1 != null) {
            producer1.flush();
        }

        if (this.producer2 != null) {
            producer2.flush();
        }
    }

    @Override
    public void close() throws Exception {
        super.close();

        if (resendRecordThread != null) {
            resendRecordThread.close();
            resendRecordThread.interrupt();
            resendRecordThread.join();
        }

        if (producer1 != null) {
            producer1.close();
        }

        if (producer2 != null) {
            producer2.close();
        }

        if (discoveryLoopThread1 != null) {
            discoveryLoopThread1.interrupt();
            discoveryLoopThread1.join();
            discoveryLoopThread1 = null;
        }

        if (discoveryLoopThread2 != null) {
            discoveryLoopThread2.interrupt();
            discoveryLoopThread2.join();
            discoveryLoopThread2 = null;
        }

        // make sure we propagate pending errors
        producerLatch.checkError();
    }

    // ----------------------------------- Utilities --------------------------

    private void trySend(
            T value,
            String targetTopic,
            Long timestamp,
            byte[] serializedKey,
            byte[] serializedValue,
            ProducerWrapper producer) {
        ProducerRecord<byte[], byte[]> record;
        int[] partitions = getTopicPartitions(targetTopic + producer.getName());
        if (null == partitions) {
            partitions = getPartitionsByTopic(targetTopic, producer.getKafkaProducer());
            addTopicPartitions(targetTopic + producer.getName(), partitions);
        }

        if (flinkKafkaPartitioner == null) {
            record =
                    new ProducerRecord<>(
                            targetTopic, null, timestamp, serializedKey, serializedValue);
        } else {
            record =
                    new ProducerRecord<>(
                            targetTopic,
                            flinkKafkaPartitioner.partition(
                                    value, serializedKey, serializedValue, targetTopic, partitions),
                            timestamp,
                            serializedKey,
                            serializedValue);
        }
        if (schema instanceof KeyedSerializationSchemaWrapper) {
            ((KeyedSerializationSchemaWrapper<T>) schema).wrap(record, value);
        }
        if (flushOnCheckpoint) {
            synchronized (pendingRecordsLock) {
                pendingRecords++;
            }
        }

        RecordCallBack callback =
                new RecordCallBack(new ProducerRecordWrapper<>(value, record), producer);
        producer.send(record, callback);
    }

    private ProducerRecord<byte[], byte[]> generateResendRecord(
            ProducerRecordWrapper<T> producerRecordWrapper, ProducerWrapper producer) {
        ProducerRecord<byte[], byte[]> newRecord;
        ProducerRecord<byte[], byte[]> oldRecord = producerRecordWrapper.getRecord();
        String targetTopic = oldRecord.topic();

        int[] partitions = getTopicPartitions(targetTopic + producer.getName());
        if (null == partitions) {
            partitions = getPartitionsByTopic(targetTopic, producer.getKafkaProducer());
            addTopicPartitions(targetTopic + producer.getName(), partitions);
        }
        if (flinkKafkaPartitioner == null) {
            newRecord =
                    new ProducerRecord<>(
                            targetTopic,
                            null,
                            oldRecord.timestamp(),
                            oldRecord.key(),
                            oldRecord.value());
        } else {
            newRecord =
                    new ProducerRecord<>(
                            targetTopic,
                            flinkKafkaPartitioner.partition(
                                    producerRecordWrapper.getValue(),
                                    oldRecord.key(),
                                    oldRecord.value(),
                                    targetTopic,
                                    partitions),
                            oldRecord.timestamp(),
                            oldRecord.key(),
                            oldRecord.value());
        }

        return newRecord;
    }

    private void producerConfigTimeoutInit(Properties producerConfig) {
        producerConfig.remove(ProducerConfig.BLOCK_ON_BUFFER_FULL_CONFIG);
        producerConfig.remove(ProducerConfig.METADATA_FETCH_TIMEOUT_CONFIG);

        producerConfig.setProperty(
                ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, String.valueOf(producerSendTimeout));
        LOG.warn(
                "Kafka Producer overwrite {} = {}",
                ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG,
                producerSendTimeout);

        producerConfig.setProperty(
                ProducerConfig.MAX_BLOCK_MS_CONFIG, String.valueOf(producerSendTimeout));
        LOG.warn(
                "Kafka Producer overwrite {} = {}",
                ProducerConfig.MAX_BLOCK_MS_CONFIG,
                producerSendTimeout);
    }

    private void checkProducerStatus() throws Exception {
        if (!producer1.isResendQueueEmpty() && !producer2.isResendQueueEmpty()) {
            throw new Exception(
                    "Two producers failed at the same time", producer1.getAsyncException());
        }
    }

    public void setKafkaProducerSampleReplayFunction(
            KafkaProducerSampleReplayFunction<T> kafkaProducerSampleReplayFunction) {
        this.kafkaProducerSampleReplayFunction = kafkaProducerSampleReplayFunction;
    }

    // ----------------------------------- Utility classes --------------------------

    /** FlinkMasterSlaveProducerStrategy. */
    private class FlinkMasterSlaveProducerStrategy implements FlinkKafkaProducerStrategy<T> {

        @Override
        public void send(
                T value,
                String targetTopic,
                Long timestamp,
                byte[] serializedKey,
                byte[] serializedValue)
                throws Exception {
            try {
                if (producer1.getWeight() > producer2.getWeight()) {
                    trySend(
                            value,
                            targetTopic,
                            timestamp,
                            serializedKey,
                            serializedValue,
                            producer1);
                } else {
                    trySend(
                            value,
                            targetTopic,
                            timestamp,
                            serializedKey,
                            serializedValue,
                            producer2);
                }
            } catch (Exception e) {
                LOG.warn("FlinkMasterSlaveProducerStrategy send got Exception", e);
                if (producer1.getWeight() > producer2.getWeight()) {
                    adjustProducerWeight(producer1, producer2);
                    trySend(
                            value,
                            targetTopic,
                            timestamp,
                            serializedKey,
                            serializedValue,
                            producer2);
                } else {
                    adjustProducerWeight(producer2, producer1);
                    trySend(
                            value,
                            targetTopic,
                            timestamp,
                            serializedKey,
                            serializedValue,
                            producer1);
                }
            }
        }

        @Override
        public void resend() throws Exception {
            checkProducerStatus();

            findNewMaterProducerToResend(producer1, producer2);

            if (producerLatch.isCheckpoint()) {
                flush();
            }
        }

        private void adjustProducerWeight(
                ProducerWrapper currentMasterProducer, ProducerWrapper currentSlaveProducer)
                throws Exception {
            failover.getAndIncrement();
            lastFailoverTime = System.currentTimeMillis();

            if (failover.get() * producerSendTimeout > failureInterval) {
                throw new Exception(
                        "Kafka producer failover "
                                + failover.get()
                                + " times in "
                                + failureInterval
                                + " ms",
                        currentMasterProducer.getAsyncException());
            }

            currentMasterProducer.setWeight(0);
            currentSlaveProducer.setWeight(10);
            LOG.info(
                    "After weight adjustment, current producer master is {} weight:{}",
                    currentSlaveProducer.getName(),
                    currentSlaveProducer.getWeight());
        }

        private void findNewMaterProducerToResend(
                ProducerWrapper producer1, ProducerWrapper producer2) throws Exception {
            if (producer1.isResendQueueEmpty() && producer2.isResendQueueEmpty()) {
                return;
            }

            producerLatch.block();

            ProducerWrapper currentMasterProducer;
            ProducerWrapper currentSlaveProducer;
            if (producer1.getWeight() > producer2.getWeight()) {
                currentMasterProducer = producer1;
                currentSlaveProducer = producer2;
            } else {
                currentMasterProducer = producer2;
                currentSlaveProducer = producer1;
            }

            // After master and slave switched, resend previous master producer remaining records if
            // exist
            ProducerRecordWrapper<T> producerRecordWrapper;
            if (!currentSlaveProducer.isResendQueueEmpty()) {
                while ((producerRecordWrapper = currentSlaveProducer.takeResendQueue()) != null) {
                    ProducerRecord<byte[], byte[]> newRecord =
                            generateResendRecord(producerRecordWrapper, currentMasterProducer);
                    currentMasterProducer.send(
                            newRecord,
                            new RecordCallBack(
                                    new ProducerRecordWrapper<>(
                                            producerRecordWrapper.getValue(), newRecord),
                                    currentMasterProducer));
                }
                return;
            }

            adjustProducerWeight(currentMasterProducer, currentSlaveProducer);

            while ((producerRecordWrapper = currentMasterProducer.takeResendQueue()) != null) {
                ProducerRecord<byte[], byte[]> newRecord =
                        generateResendRecord(producerRecordWrapper, currentSlaveProducer);
                currentSlaveProducer.send(
                        newRecord,
                        new RecordCallBack(
                                new ProducerRecordWrapper<>(
                                        producerRecordWrapper.getValue(), newRecord),
                                currentSlaveProducer));
            }

            LOG.info(
                    "{} resend these records, now {} weight:{}, {} weight:{}",
                    currentSlaveProducer.getName(),
                    currentMasterProducer.getName(),
                    currentMasterProducer.getWeight(),
                    currentSlaveProducer.getName(),
                    currentSlaveProducer.getWeight());
        }
    }

    /** FlinkRoundRobinProducerStrategy. */
    private class FlinkRoundRobinProducerStrategy implements FlinkKafkaProducerStrategy<T> {

        private static final long MAX_INCREASE_WEIGHT_INTERVAL = 30 * 60 * 1000;
        private static final long MIN_INCREASE_WEIGHT_INTERVAL = 3 * 60 * 1000;
        private final Deque<ProducerWrapper> queue;
        private volatile long lastAdjustWeightTime;
        private long increaseWeightInterval;
        private volatile boolean isLastRoundRobin = true;

        public FlinkRoundRobinProducerStrategy() {
            this.queue = new ArrayDeque<>();
            this.lastAdjustWeightTime = Long.MAX_VALUE;
            this.increaseWeightInterval = producerRecoveryInterval;
        }

        @Override
        public void send(
                T value,
                String targetTopic,
                Long timestamp,
                byte[] serializedKey,
                byte[] serializedValue)
                throws Exception {
            ProducerWrapper producer = getProducer();
            try {
                trySend(value, targetTopic, timestamp, serializedKey, serializedValue, producer);
            } catch (Exception e) {
                LOG.warn("FlinkRoundRobinProducerStrategy send got Exception", e);
                queue.clear();
                if (producer.getName().equals(producer1.getName())) {
                    adjustProducerWeight(producer, producer2);
                    trySend(
                            value,
                            targetTopic,
                            timestamp,
                            serializedKey,
                            serializedValue,
                            producer2);
                } else {
                    adjustProducerWeight(producer, producer1);
                    trySend(
                            value,
                            targetTopic,
                            timestamp,
                            serializedKey,
                            serializedValue,
                            producer1);
                }
            }
        }

        @Override
        public void resend() throws Exception {
            checkProducerStatus();

            findProducerToResend(producer1, producer2);
            findProducerToResend(producer2, producer1);

            if (producerLatch.isCheckpoint()) {
                flush();
            }
        }

        private ProducerWrapper getProducer() {
            if (queue.isEmpty()) {
                int weight1 = producer1.getWeight();
                int weight2 = producer2.getWeight();

                while (weight1 != 0 || weight2 != 0) {
                    if (weight1 > 0) {
                        queue.offerLast(producer1);
                        weight1--;
                    }
                    if (weight2 > 0) {
                        queue.offerLast(producer2);
                        weight2--;
                    }
                }

                long now = System.currentTimeMillis();
                if (now - lastAdjustWeightTime > increaseWeightInterval) {
                    lastAdjustWeightTime = now;
                    increaseWeightInterval =
                            calculateIncreaseWeightInterval(increaseWeightInterval);
                    tryIncreaseProducerWeight(producer1, producer2);
                    LOG.debug(
                            "Current increaseWeightInterval: {}, lastAdjustWeightTime: {}",
                            increaseWeightInterval,
                            lastAdjustWeightTime);
                }
            }

            return queue.pollFirst();
        }

        private long calculateIncreaseWeightInterval(long oldIncreaseWeightInterval) {
            long newIncreaseWeightInterval;
            if ((producer1.getWeight() == 0 || producer2.getWeight() == 0)
                    && !isLastRoundRobin
                    && oldIncreaseWeightInterval < MAX_INCREASE_WEIGHT_INTERVAL) {
                newIncreaseWeightInterval = oldIncreaseWeightInterval << 1;
                newIncreaseWeightInterval =
                        newIncreaseWeightInterval <= MAX_INCREASE_WEIGHT_INTERVAL
                                ? newIncreaseWeightInterval
                                : MAX_INCREASE_WEIGHT_INTERVAL;
            } else if (producer1.getWeight() >= 1
                    && producer2.getWeight() >= 1
                    && oldIncreaseWeightInterval > MIN_INCREASE_WEIGHT_INTERVAL) {
                newIncreaseWeightInterval = oldIncreaseWeightInterval >>> 1;
                newIncreaseWeightInterval =
                        newIncreaseWeightInterval >= MIN_INCREASE_WEIGHT_INTERVAL
                                ? newIncreaseWeightInterval
                                : MIN_INCREASE_WEIGHT_INTERVAL;
            } else {
                newIncreaseWeightInterval = oldIncreaseWeightInterval;
            }

            return newIncreaseWeightInterval;
        }

        private void tryIncreaseProducerWeight(
                ProducerWrapper producer1, ProducerWrapper producer2) {
            int weight1 = producer1.getWeight();
            int weight2 = producer2.getWeight();

            if (weight1 == 5 && weight2 == 5) {
                return;
            }

            if (weight1 == 10 && weight2 == 0) {
                producer1.decreaseWeight();
                producer2.increaseWeight();
            } else if (weight1 == 0 && weight2 == 10) {
                producer1.increaseWeight();
                producer2.decreaseWeight();
            } else {
                producer1.setWeight(5);
                producer2.setWeight(5);
                isLastRoundRobin = true;
            }

            LOG.info(
                    "After weight recovery, {} weight:{}, {} weight:{}, Current increaseWeightInterval: {}",
                    producer1.getName(),
                    producer1.getWeight(),
                    producer2.getName(),
                    producer2.getWeight(),
                    increaseWeightInterval);
        }

        private void adjustProducerWeight(ProducerWrapper producer1, ProducerWrapper producer2)
                throws Exception {
            if (producer1.getWeight() == 10 && producer2.getWeight() == 0) {
                failover.getAndIncrement();
                lastFailoverTime = System.currentTimeMillis();
            }

            if (failover.get() * producerSendTimeout > failureInterval) {
                throw new Exception(
                        "Kafka producer failover "
                                + failover.get()
                                + " times in "
                                + failureInterval
                                + " ms",
                        producer1.getAsyncException());
            }

            if (producer1.getWeight() != 5 && producer2.getWeight() != 5) {
                isLastRoundRobin = false;
            }

            producer1.setWeight(0);
            producer2.setWeight(10);
            lastAdjustWeightTime = System.currentTimeMillis();

            LOG.info(
                    "After weight adjustment, {} weight:{}, {} weight:{}",
                    producer1.getName(),
                    producer1.getWeight(),
                    producer2.getName(),
                    producer2.getWeight());
        }

        private void findProducerToResend(ProducerWrapper producer1, ProducerWrapper producer2)
                throws Exception {
            if (producer1.isResendQueueEmpty()) {
                return;
            }

            producerLatch.block();

            adjustProducerWeight(producer1, producer2);

            ProducerRecordWrapper<T> producerRecordWrapper;
            while ((producerRecordWrapper = producer1.takeResendQueue()) != null) {
                ProducerRecord<byte[], byte[]> newRecord =
                        generateResendRecord(producerRecordWrapper, producer2);
                producer2.send(
                        newRecord,
                        new RecordCallBack(
                                new ProducerRecordWrapper<>(
                                        producerRecordWrapper.getValue(), newRecord),
                                producer2));
            }

            LOG.info(
                    "{} resend these records, now {} weight:{}, {} weight:{}",
                    producer2.getName(),
                    producer1.getName(),
                    producer1.getWeight(),
                    producer2.getName(),
                    producer2.getWeight());
        }
    }
}
