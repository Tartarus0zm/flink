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
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.GlobalConfiguration;
import org.apache.flink.connector.kafka.util.KwaiKafkaUtils;
import org.apache.flink.metrics.Gauge;
import org.apache.flink.metrics.MetricGroup;
import org.apache.flink.runtime.state.FunctionSnapshotContext;
import org.apache.flink.streaming.connectors.kafka.config.ProducerMode;
import org.apache.flink.streaming.connectors.kafka.internals.FlinkKafkaProducerStrategy;
import org.apache.flink.streaming.connectors.kafka.internals.ProducerLatch;
import org.apache.flink.streaming.connectors.kafka.internals.ProducerRecordWrapper;
import org.apache.flink.streaming.connectors.kafka.internals.ProducerWrapper;
import org.apache.flink.streaming.connectors.kafka.internals.metrics.KafkaMetricsWrapper;
import org.apache.flink.streaming.connectors.kafka.partitioner.FlinkKafkaPartitioner;
import org.apache.flink.streaming.util.serialization.KeyedSerializationSchema;
import org.apache.flink.util.KwaiConstants;

import org.apache.kafka.clients.producer.Callback;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.Metric;
import org.apache.kafka.common.MetricName;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Arrays;
import java.util.HashMap;
import java.util.Iterator;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;

import static java.util.Objects.requireNonNull;
import static org.apache.flink.util.Preconditions.checkArgument;
import static org.apache.flink.util.Preconditions.checkNotNull;
import static org.apache.flink.util.PropertiesUtil.getLong;

/**
 * Flink Sink to produce data into two Kafka topics with the same name but in different clusters.
 *
 * @param <IN> Type of the messages to write into Kafka.
 */
@Internal
public abstract class FlinkKafkaTwoClustersProducerBase<IN>
        extends AbstractFlinkKafkaProducerBase<IN> {

    protected static final Logger LOG =
            LoggerFactory.getLogger(FlinkKafkaTwoClustersProducerBase.class);

    private static final long serialVersionUID = 1L;

    /** User defined properties for the Producer. */
    protected final Properties producerConfig1;

    protected final Properties producerConfig2;

    // -------------------------------- Runtime fields ------------------------------------------

    /** KafkaProducer instance. */
    protected transient ProducerWrapper producer1;

    protected transient ProducerWrapper producer2;

    /** Flag indicating whether the producer is still running. */
    private volatile boolean running = true;

    /** interval to discover kafka topic partition change. */
    protected long partitionDiscoveryIntervalMillis1;

    protected long partitionDiscoveryIntervalMillis2;

    /** Discovery thread to probe whether the number of topic's partition has changed. */
    protected transient volatile Thread discoveryLoopThread1;

    protected transient volatile Thread discoveryLoopThread2;

    protected transient ResendRecordThread resendRecordThread;

    protected transient FlinkKafkaProducerStrategy<IN> flinkKafkaProducerStrategy;

    protected ProducerMode producerMode = ProducerMode.ROUND_ROBIN;

    protected final ProducerLatch producerLatch;

    protected final AtomicInteger failover = new AtomicInteger(0);

    protected volatile long lastFailoverTime = Long.MAX_VALUE;
    protected long failureInterval = 3 * 60 * 1000;
    protected long producerSendTimeout = 30 * 1000;
    protected long producerRecoveryInterval = 3 * 60 * 1000;

    /**
     * The main constructor for creating a FlinkKafkaTwoClustersProducer.
     *
     * @param defaultTopicId The default topic to write data to
     * @param serializationSchema A serializable serialization schema for turning user objects into
     *     a kafka-consumable byte[] supporting key/value messages
     * @param producerConfig1 Configuration properties for the KafkaProducer. 'bootstrap.servers.'
     *     is the only required argument.
     * @param producerConfig2 Configuration properties for the KafkaProducer. 'bootstrap.servers.'
     *     is the only required argument.
     * @param customPartitioner A serializable partitioner for assigning messages to Kafka
     *     partitions. Passing null will use Kafka's partitioner.
     */
    public FlinkKafkaTwoClustersProducerBase(
            String defaultTopicId,
            KeyedSerializationSchema<IN> serializationSchema,
            Properties producerConfig1,
            Properties producerConfig2,
            FlinkKafkaPartitioner<IN> customPartitioner) {
        super(defaultTopicId, serializationSchema, customPartitioner);

        requireNonNull(producerConfig1, "producerConfig1 not set");
        requireNonNull(producerConfig2, "producerConfig2 not set");
        requireNonNull(producerMode, "producerMode not set");

        Configuration conf = GlobalConfiguration.loadConfiguration();

        String topic1 =
                KwaiKafkaUtils.updateConfig(conf, producerConfig1, Arrays.asList(defaultTopicId))
                        .get(0);
        String topic2 =
                KwaiKafkaUtils.updateConfig(conf, producerConfig2, Arrays.asList(defaultTopicId))
                        .get(0);
        if (!topic1.equals(topic2)) {
            throw new IllegalArgumentException(
                    "The topics are different("
                            + topic1
                            + "、"
                            + topic2
                            + ") for Two cluster kafka producer");
        } else {
            this.defaultTopicId = topic1;
        }

        this.producerConfig1 = producerConfig1;
        this.producerConfig2 = producerConfig2;

        producerConfigInit(this.producerConfig1);
        producerConfigInit(this.producerConfig2);

        if (producerConfig1.equals(producerConfig2)) {
            throw new RuntimeException("producerConfig1 and producerConfig2 must not be the same.");
        }

        this.partitionDiscoveryIntervalMillis1 =
                getLong(
                        checkNotNull(producerConfig1, "producerConfig1"),
                        KEY_PARTITION_DISCOVERY_INTERVAL_MILLIS,
                        PARTITION_DISCOVERY_DEFAULT);
        checkArgument(
                partitionDiscoveryIntervalMillis1 == PARTITION_DISCOVERY_DISABLED
                        || partitionDiscoveryIntervalMillis1 > 0,
                "Cannot define a negative or zero value for the topic / partition discovery interval.");
        this.partitionDiscoveryIntervalMillis2 =
                getLong(
                        checkNotNull(producerConfig2, "producerConfig2"),
                        KEY_PARTITION_DISCOVERY_INTERVAL_MILLIS,
                        PARTITION_DISCOVERY_DEFAULT);
        checkArgument(
                partitionDiscoveryIntervalMillis2 == PARTITION_DISCOVERY_DISABLED
                        || partitionDiscoveryIntervalMillis2 > 0,
                "Cannot define a negative or zero value for the topic / partition discovery interval.");

        LOG.info(
                "FlinkKafkaTwoClustersProducerBase partitionDiscoveryIntervalMillis1: {}, partitionDiscoveryIntervalMillis1: {}",
                partitionDiscoveryIntervalMillis1,
                partitionDiscoveryIntervalMillis2);

        this.producerLatch = new ProducerLatch();
    }

    // ---------------------------------- Properties --------------------------

    public FlinkKafkaTwoClustersProducerBase<IN> setMasterSlaveStrategy() {
        this.producerMode = ProducerMode.MASTER_SLAVE;
        return this;
    }

    public FlinkKafkaTwoClustersProducerBase<IN> setRoundRobinStrategy() {
        this.producerMode = ProducerMode.ROUND_ROBIN;
        return this;
    }

    /** Define kafka producer call send() timeout. */
    public FlinkKafkaTwoClustersProducerBase<IN> setProducerSendTimeoutMs(
            long producerSendTimeout) {
        checkArgument(
                producerSendTimeout >= 5000L && producerSendTimeout <= 3 * 60 * 1000L,
                "Producer send timeout would better be in range [5000, 180000] ms");
        this.producerSendTimeout = producerSendTimeout;
        return this;
    }

    /** Define the period of trying to recover last send failure producer in round-robin case. */
    public FlinkKafkaTwoClustersProducerBase<IN> setProducerRecoveryIntervalMs(
            long producerRecoveryInterval) {
        checkArgument(
                producerRecoveryInterval >= 3 * 60 * 1000L,
                "Producer recovery interval must be greater than 180000 ms");
        this.producerRecoveryInterval = producerRecoveryInterval;
        return this;
    }

    /** Define when to reset failover times after last send failure. */
    public FlinkKafkaTwoClustersProducerBase<IN> setFailureIntervalMs(long failureInterval) {
        checkArgument(
                failureInterval >= 60 * 1000L, "Failure interval must be greater than 60000 ms");
        this.failureInterval = failureInterval;
        return this;
    }

    @Override
    public void close() throws Exception {
        running = false;
    }

    // ------------------- Logic for handling checkpoint flushing -------------------------- //

    protected void releasePendingRecordsLock() {
        if (flushOnCheckpoint) {
            synchronized (pendingRecordsLock) {
                pendingRecordsLock.notifyAll();
            }
        }
    }

    @Override
    public void snapshotState(FunctionSnapshotContext ctx) throws Exception {
        // wait for resending records thread and check for asynchronous errors
        producerLatch.waitUntilWakeup(true);

        if (flushOnCheckpoint) {
            // flushing is activated: We need to wait until pendingRecords is 0
            flush();
            synchronized (pendingRecordsLock) {
                if (pendingRecords != 0) {
                    pendingRecordsLock.wait();
                }
            }

            // if the flushed requests has errors, we should propagate it also and fail the
            // checkpoint
            // not in synchronized block in case deadlock
            producerLatch.waitUntilWakeup(true);

            synchronized (pendingRecordsLock) {
                if (pendingRecords != 0) {
                    throw new IllegalStateException(
                            "Pending record count must be zero at this point: " + pendingRecords);
                }
            }
        }
    }

    // ----------------------------------- Utilities --------------------------

    // TODO unify the way to capture data lineage.
    protected void registerKafkaMetrics() {
        this.getRuntimeContext()
                .getMetricGroup()
                .gauge(
                        "KafkaOutputTopic",
                        new Gauge<String>() {
                            @Override
                            public String getValue() {
                                return producerConfig1.getProperty(
                                                KwaiConstants.KWAI_KAFKA_TOPIC_CLUSTER)
                                        + KwaiConstants.DELIMITER
                                        + defaultTopicId
                                        + ","
                                        + producerConfig2.getProperty(
                                                KwaiConstants.KWAI_KAFKA_TOPIC_CLUSTER)
                                        + KwaiConstants.DELIMITER
                                        + defaultTopicId;
                            }
                        });

        // register Kafka metrics to Flink accumulators
        if (!Boolean.parseBoolean(producerConfig1.getProperty(KEY_DISABLE_METRICS, "false"))
                && !Boolean.parseBoolean(
                        producerConfig2.getProperty(KEY_DISABLE_METRICS, "false"))) {
            Map<MetricName, ? extends Metric> metrics1 = this.producer1.metrics();
            Map<MetricName, ? extends Metric> metrics2 = this.producer2.metrics();

            if (metrics1 == null || metrics2 == null) {
                // MapR's Kafka implementation returns null here.
                LOG.info("Producer implementation does not support metrics");
            } else {
                final MetricGroup kafkaMetricGroup =
                        getRuntimeContext().getMetricGroup().addGroup("KafkaProducer");
                for (Map.Entry<MetricName, ? extends Metric> metric : metrics1.entrySet()) {
                    Metric value1 = metric.getValue();
                    Metric value2 = metrics2.get(metric.getKey());

                    kafkaMetricGroup.gauge(
                            metric.getKey().name(), new KafkaMetricsWrapper(value1, value2));
                }
            }
        }
    }

    protected void resetFailover() {
        if (failover.get() != 0
                && System.currentTimeMillis() - lastFailoverTime > failureInterval) {
            failover.getAndSet(0);
            LOG.info("Reset Kafka producer failover times to 0");
        }
    }

    // ----------------------------------- Utility classes --------------------------

    /** simple producer discovery, only use by FlinkKafkaTwoClustersProducerBase. */
    protected class ProducerPartitionDiscoverer {

        private KafkaProducer<byte[], byte[]> kafkaProducer;

        private final String producerName;

        public ProducerPartitionDiscoverer(String producerName) {
            this.producerName = producerName;
        }

        public void initialize(Properties producerConfig) {
            kafkaProducer = getKafkaProducer(producerConfig);
        }

        public Map<String, int[]> discoverPartition() {
            Set<String> topics = getTopicNames();
            Iterator<String> iter = topics.iterator();
            Map<String, int[]> partitions = new HashMap<>(); // key: topic + producerName
            while (iter.hasNext()) {
                String topic = iter.next();
                if (!topic.contains(producerName)) {
                    continue;
                }
                LOG.info(
                        "ProducerPartitionDiscoverer start to probe topic = {}",
                        topic.replaceAll(producerName, ""));
                partitions.put(
                        topic,
                        getPartitionsByTopic(topic.replaceAll(producerName, ""), kafkaProducer));
            }
            return partitions;
        }

        public void close() {
            if (kafkaProducer != null) {
                kafkaProducer.close();
                kafkaProducer = null;
            }
        }
    }

    /** PartitionDiscovererThread. */
    protected class PartitionDiscovererThread implements Runnable {

        private final int subtaskIndex;
        private final long partitionDiscoveryIntervalMillis;
        private final Properties properties;
        private final String producerName;

        public PartitionDiscovererThread(
                int subtaskIndex,
                String producerName,
                long partitionDiscoveryIntervalMillis,
                Properties properties) {
            this.subtaskIndex = subtaskIndex;
            this.producerName = producerName;
            this.partitionDiscoveryIntervalMillis = partitionDiscoveryIntervalMillis;
            this.properties = properties;
        }

        @Override
        public void run() {
            LOG.info(
                    "FlinkKafkaTwoClustersProducer {} subtask {} partitionDiscovery thread is started",
                    producerName,
                    subtaskIndex);
            ProducerPartitionDiscoverer discoverer = new ProducerPartitionDiscoverer(producerName);
            discoverer.initialize(properties);
            Map<String, int[]> topics;
            while (running) {
                try {
                    Thread.sleep(partitionDiscoveryIntervalMillis);
                } catch (InterruptedException e) {
                    LOG.warn(
                            "FlinkKafkaTwoClustersProducer subtask {} partitionDiscovery is "
                                    + "interrupted, this mean producer is stopped",
                            subtaskIndex);
                    break;
                }

                try {
                    LOG.debug(
                            "FlinkKafkaTwoClustersProducer subtask {} partitionDiscovery start to "
                                    + "discover new partition",
                            subtaskIndex);
                    topics = discoverer.discoverPartition();
                    if (running && topics != null && !topics.isEmpty()) {
                        addTopicPartitions(topics);
                        LOG.debug(
                                "FlinkKafkaTwoClustersProducer subtask {} partitionDiscovery update topic succeed",
                                subtaskIndex);
                    }
                    topics = null;
                } catch (Exception e) {
                    LOG.warn(
                            "FlinkKafkaTwoClustersProducer subtask {} partitionDiscovery "
                                    + "discoverPartition failed, re-initialize discoverer and skip this time, "
                                    + "exception = {}",
                            subtaskIndex,
                            e);
                    discoverer.close();
                    discoverer.initialize(properties);
                }
            }
            LOG.info(
                    "FlinkKafkaTwoClustersProducer {} subtask {} partitionDiscovery exit, close discoverer",
                    producerName,
                    subtaskIndex);
            discoverer.close();
        }
    }

    /** RecordCallBack. */
    protected class RecordCallBack implements Callback {

        private final ProducerRecordWrapper producerRecordWrapper;

        private final ProducerWrapper producer;

        public RecordCallBack(
                ProducerRecordWrapper producerRecordWrapper, ProducerWrapper producer) {
            this.producerRecordWrapper = producerRecordWrapper;
            this.producer = producer;
        }

        public void onCompletion(RecordMetadata metadata, Exception e) {
            if (e != null) {
                if (logFailuresOnly) {
                    LOG.error("Error while sending record to Kafka", e);
                    return;
                }
                producer.setAsyncException(e);
                producer.putResendQueue(producerRecordWrapper);
            } else {
                acknowledgeMessage();
            }
        }
    }

    /** ResendRecordThread. */
    protected class ResendRecordThread extends Thread {

        private final ProducerLatch producerLatch;

        private volatile boolean running;

        public ResendRecordThread(ProducerLatch producerLatch) {
            super("Kafka Record Resend for " + getRuntimeContext().getTaskNameWithSubtasks());
            this.producerLatch = producerLatch;
            this.running = true;
        }

        @Override
        public void run() {
            if (!running) {
                return;
            }

            LOG.info("FlinkKafkaTwoClustersProducer resendRecordThread start.");
            ProducerLatch producerLatch = this.producerLatch;
            try {
                while (running) {
                    flinkKafkaProducerStrategy.resend();

                    resetFailover();

                    producerLatch.wakeup();

                    try {
                        Thread.sleep(5000);
                    } catch (InterruptedException e) {
                        // may be interrupted, just ignore
                    }
                }
            } catch (Throwable t) {
                LOG.error("FlinkKafkaTwoClustersProducer resendRecordThread got Exception", t);
                producerLatch.reportError(t);
            } finally {
                producerLatch.wakeup();
                releasePendingRecordsLock();
            }

            LOG.info("FlinkKafkaTwoClustersProducer resendRecordThread exit.");
        }

        public void close() {
            running = false;
        }
    }
}
