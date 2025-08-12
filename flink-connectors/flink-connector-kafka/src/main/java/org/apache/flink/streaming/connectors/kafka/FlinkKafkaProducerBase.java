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
import org.apache.flink.api.common.functions.RuntimeContext;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.KwaiKafkaOptions;
import org.apache.flink.connector.kafka.util.KwaiKafkaUtils;
import org.apache.flink.metrics.Gauge;
import org.apache.flink.metrics.MetricGroup;
import org.apache.flink.runtime.metrics.RecordLatency;
import org.apache.flink.runtime.state.FunctionSnapshotContext;
import org.apache.flink.streaming.api.operators.StreamingRuntimeContext;
import org.apache.flink.streaming.connectors.kafka.internals.metrics.KafkaMetricWrapper;
import org.apache.flink.streaming.connectors.kafka.partitioner.FlinkKafkaDelegatePartitioner;
import org.apache.flink.streaming.connectors.kafka.partitioner.FlinkKafkaPartitioner;
import org.apache.flink.streaming.util.serialization.KeyedSerializationSchema;
import org.apache.flink.util.KwaiConstants;
import org.apache.flink.util.NetUtils;

import org.apache.kafka.clients.producer.Callback;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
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

import static java.util.Objects.requireNonNull;
import static org.apache.flink.util.Preconditions.checkArgument;
import static org.apache.flink.util.Preconditions.checkNotNull;
import static org.apache.flink.util.PropertiesUtil.getLong;

/**
 * Flink Sink to produce data into a Kafka topic.
 *
 * <p>Please note that this producer provides at-least-once reliability guarantees when checkpoints
 * are enabled and setFlushOnCheckpoint(true) is set. Otherwise, the producer doesn't provide any
 * reliability guarantees.
 *
 * @param <IN> Type of the messages to write into Kafka.
 */
@Internal
public abstract class FlinkKafkaProducerBase<IN> extends AbstractFlinkKafkaProducerBase<IN> {

    private static final Logger LOG = LoggerFactory.getLogger(FlinkKafkaProducerBase.class);

    private static final long serialVersionUID = 1L;

    /** User defined properties for the Producer. */
    protected final Properties producerConfig;

    // -------------------------------- Runtime fields ------------------------------------------

    /** KafkaProducer instance. */
    protected transient KafkaProducer<byte[], byte[]> producer;

    /** The callback than handles error propagation or logging callbacks. */
    protected transient Callback callback;

    /** Errors encountered in the async producer are stored here. */
    protected transient volatile Exception asyncException;

    /** interval to discover kafka topic partition change. */
    protected long partitionDiscoveryIntervalMillis;

    /** Discovery thread to probe whether the number of topic's partition has changed. */
    private transient volatile Thread discoveryLoopThread;

    /** Flag indicating whether the producer is still running. */
    private volatile boolean running = true;

    protected KafkaProducerSampleReplayFunction<IN> kafkaProducerSampleReplayFunction;

    protected volatile long producerDropRecords;
    protected volatile RecordLatency producerSendLatency;

    /**
     * The main constructor for creating a FlinkKafkaProducer.
     *
     * @param defaultTopicId The default topic to write data to
     * @param serializationSchema A serializable serialization schema for turning user objects into
     *     a kafka-consumable byte[] supporting key/value messages
     * @param producerConfig Configuration properties for the KafkaProducer. 'bootstrap.servers.' is
     *     the only required argument.
     * @param customPartitioner A serializable partitioner for assigning messages to Kafka
     *     partitions. Passing null will use Kafka's partitioner.
     */
    public FlinkKafkaProducerBase(
            String defaultTopicId,
            KeyedSerializationSchema<IN> serializationSchema,
            Properties producerConfig,
            FlinkKafkaPartitioner<IN> customPartitioner) {
        super(defaultTopicId, serializationSchema, customPartitioner);

        this.defaultTopicId =
                KwaiKafkaUtils.updateConfig(conf, producerConfig, Arrays.asList(defaultTopicId))
                        .get(0);

        requireNonNull(producerConfig, "producerConfig not set");

        this.producerConfig = producerConfig;

        producerConfigInit(this.producerConfig);

        this.partitionDiscoveryIntervalMillis =
                getLong(
                        checkNotNull(producerConfig, "producerConfig"),
                        KEY_PARTITION_DISCOVERY_INTERVAL_MILLIS,
                        PARTITION_DISCOVERY_DEFAULT);
        checkArgument(
                partitionDiscoveryIntervalMillis == PARTITION_DISCOVERY_DISABLED
                        || partitionDiscoveryIntervalMillis > 0,
                "Cannot define a negative or zero value for the topic / partition discovery interval.");
        LOG.info(
                "FlinkKafkaProducerBase partitionDiscoveryIntervalMillis: {}",
                partitionDiscoveryIntervalMillis);
    }

    // ----------------------------------- Utilities --------------------------

    /** Initializes the connection to Kafka. */
    @Override
    public void open(Configuration configuration) {
        checkAndAddDefaultClientID(this.producerConfig);

        producer = getKafkaProducer(this.producerConfig);

        RuntimeContext ctx = getRuntimeContext();
        initArgs(ctx);
        initMetrics(ctx, this.producer.metrics());
        initCallback();
        initDiscoverThread();

        setRateLimiter(
                conf.getDouble(KwaiKafkaOptions.JOB_SINK_LIMIT_QPS)
                        / ctx.getNumberOfParallelSubtasks());
    }

    public void initArgs(RuntimeContext ctx) {
        if (null != flinkKafkaPartitioner) {
            if (flinkKafkaPartitioner instanceof FlinkKafkaDelegatePartitioner) {
                ((FlinkKafkaDelegatePartitioner) flinkKafkaPartitioner)
                        .setPartitions(getPartitionsByTopic(this.defaultTopicId, this.producer));
            }
            flinkKafkaPartitioner.open(
                    ctx.getIndexOfThisSubtask(), ctx.getNumberOfParallelSubtasks());
        }
        if (flushOnCheckpoint
                && !((StreamingRuntimeContext) this.getRuntimeContext()).isCheckpointingEnabled()) {
            LOG.warn(
                    "Flushing on checkpoint is enabled, but checkpointing is not enabled. Disabling flushing.");
            flushOnCheckpoint = false;
        }
    }

    public void initKafkaLineageMetric() {
        this.getRuntimeContext()
                .getMetricGroup()
                .gauge(
                        "KafkaOutputTopic",
                        new Gauge<String>() {
                            @Override
                            public String getValue() {
                                return producerConfig.getProperty(
                                                KwaiConstants.KWAI_KAFKA_TOPIC_CLUSTER)
                                        + KwaiConstants.DELIMITER
                                        + defaultTopicId;
                            }
                        });
    }

    public void initMetrics(RuntimeContext ctx, Map<MetricName, ? extends Metric> metrics) {
        initKafkaLineageMetric();

        this.getRuntimeContext()
                .getMetricGroup()
                .gauge(
                        "ProducerDropRecords",
                        new Gauge<Long>() {
                            @Override
                            public Long getValue() {
                                return producerDropRecords;
                            }
                        });

        producerSendLatency =
                this.getRuntimeContext()
                        .getMetricGroup()
                        .gauge("producerSendLatency", new RecordLatency(128));

        LOG.info(
                "Starting FlinkKafkaProducer ({}/{}) to produce into default topic {}",
                ctx.getIndexOfThisSubtask() + 1,
                ctx.getNumberOfParallelSubtasks(),
                defaultTopicId);

        // register Kafka metrics to Flink accumulators
        if (!Boolean.parseBoolean(producerConfig.getProperty(KEY_DISABLE_METRICS, "false"))) {

            if (metrics == null) {
                // MapR's Kafka implementation returns null here.
                LOG.info("Producer implementation does not support metrics");
            } else {
                final MetricGroup kafkaMetricGroup =
                        getRuntimeContext().getMetricGroup().addGroup("KafkaProducer");
                for (Map.Entry<MetricName, ? extends Metric> metric : metrics.entrySet()) {
                    kafkaMetricGroup.gauge(
                            metric.getKey().name(), new KafkaMetricWrapper(metric.getValue()));
                }
            }
        }
    }

    public void initCallback() {
        if (logFailuresOnly) {
            callback =
                    new Callback() {
                        @Override
                        public void onCompletion(RecordMetadata metadata, Exception e) {
                            if (e != null) {
                                producerDropRecords++;
                                LOG.error(
                                        "Error while sending record to Kafka: " + e.getMessage(),
                                        e);
                            }
                            acknowledgeMessage();
                        }
                    };
        } else {
            callback =
                    new Callback() {
                        @Override
                        public void onCompletion(RecordMetadata metadata, Exception exception) {
                            if (exception != null && asyncException == null) {
                                asyncException = exception;
                            }
                            acknowledgeMessage();
                        }
                    };
        }
    }

    public void initDiscoverThread() {
        if (partitionDiscoveryIntervalMillis != PARTITION_DISCOVERY_DISABLED) {
            int subtaskIndex = getRuntimeContext().getIndexOfThisSubtask();
            LOG.info(
                    "FlinkKafkaProducer subtask {} enable partitionDiscovery, discovery interval = {}ms",
                    subtaskIndex,
                    partitionDiscoveryIntervalMillis);

            discoveryLoopThread =
                    new Thread(
                            new Runnable() {
                                @Override
                                public void run() {
                                    LOG.info(
                                            "FlinkKafkaProducer subtask {} partitionDiscovery thread is started",
                                            subtaskIndex);
                                    ProducerPartitionDiscoverer discoverer =
                                            getProducerPartitionDiscovery();
                                    discoverer.initialize();
                                    Map<String, int[]> topics;
                                    while (running) {
                                        try {
                                            Thread.sleep(partitionDiscoveryIntervalMillis);
                                        } catch (InterruptedException e) {
                                            LOG.warn(
                                                    "FlinkKafkaProducer subtask {} partitionDiscovery is "
                                                            + "interrupted, this mean producer is stopped",
                                                    subtaskIndex);
                                            break;
                                        }

                                        try {
                                            LOG.debug(
                                                    "FlinkKafkaProducer subtask {} partitionDiscovery start to "
                                                            + "discover new partition",
                                                    subtaskIndex);
                                            topics = discoverer.discoverPartition();
                                            if (running && topics != null && !topics.isEmpty()) {
                                                addTopicPartitions(topics);
                                                LOG.debug(
                                                        "FlinkKafkaProducer subtask {} partitionDiscovery update topic succeed",
                                                        subtaskIndex);
                                            }
                                            topics = null;
                                        } catch (Exception e) {
                                            LOG.warn(
                                                    "FlinkKafkaProducer subtask {} partitionDiscovery "
                                                            + "discoverPartition failed, re-initialize discoverer and skip this time, "
                                                            + "exception = {}",
                                                    subtaskIndex,
                                                    e);
                                            discoverer.close();
                                            discoverer.initialize();
                                        }
                                    }
                                    LOG.info(
                                            "FlinkKafkaProducer subtask {} partitionDiscovery exit, close discoverer",
                                            subtaskIndex);
                                    discoverer.close();
                                }
                            });
            discoveryLoopThread.start();
        }
    }

    public ProducerPartitionDiscoverer getProducerPartitionDiscovery() {
        ProducerPartitionDiscoverer discoverer = new ProducerPartitionDiscoverer();
        return discoverer;
    }

    /**
     * Called when new data arrives to the sink, and forwards it to Kafka.
     *
     * @param next The incoming data
     */
    @Override
    public void invoke(IN next, Context context) throws Exception {
        // propagate asynchronous errors
        checkErroneous();

        if (kafkaProducerSampleReplayFunction != null) {
            next = kafkaProducerSampleReplayFunction.replaySample(next);
        }

        byte[] serializedKey = schema.serializeKey(next);
        byte[] serializedValue = schema.serializeValue(next);
        String targetTopic = schema.getTargetTopic(next);
        if (targetTopic == null) {
            targetTopic = defaultTopicId;
        }

        int[] partitions = getTopicPartitions(targetTopic);
        if (null == partitions) {
            partitions = getPartitionsByTopic(targetTopic, producer);
            addTopicPartitions(targetTopic, partitions);
        }

        ProducerRecord<byte[], byte[]> record;
        if (flinkKafkaPartitioner == null) {
            record = new ProducerRecord<>(targetTopic, serializedKey, serializedValue);
        } else {
            record =
                    new ProducerRecord<>(
                            targetTopic,
                            flinkKafkaPartitioner.partition(
                                    next, serializedKey, serializedValue, targetTopic, partitions),
                            serializedKey,
                            serializedValue);
        }
        if (flushOnCheckpoint) {
            synchronized (pendingRecordsLock) {
                pendingRecords++;
            }
        }
        producer.send(record, callback);
    }

    public String getName() {
        return "KafkaProducer("
                + producerConfig.getProperty(KwaiConstants.KWAI_KAFKA_TOPIC_CLUSTER)
                + ";"
                + defaultTopicId
                + ")";
    }

    @Override
    public void close() throws Exception {
        running = false;
        if (producer != null) {
            producer.close();
        }
        closeDynamicProduer();

        if (discoveryLoopThread != null) {
            discoveryLoopThread.interrupt();
            // TODO: should call join with timeout?
            discoveryLoopThread.join();
            discoveryLoopThread = null;
        }

        // make sure we propagate pending errors
        checkErroneous();
    }

    public void closeDynamicProduer() {
        // do nothing
    }

    @Override
    public void snapshotState(FunctionSnapshotContext ctx) throws Exception {
        // check for asynchronous errors and fail the checkpoint if necessary
        checkErroneous();

        if (flushOnCheckpoint) {
            // flushing is activated: We need to wait until pendingRecords is 0
            flush();
            synchronized (pendingRecordsLock) {
                if (pendingRecords != 0) {
                    throw new IllegalStateException(
                            "Pending record count must be zero at this point: " + pendingRecords);
                }

                // if the flushed requests has errors, we should propagate it also and fail the
                // checkpoint
                checkErroneous();
            }
        }
    }

    public void setKafkaSourceSampleReplayFunction(
            KafkaProducerSampleReplayFunction<IN> kafkaProducerSampleReplayFunction) {
        this.kafkaProducerSampleReplayFunction = kafkaProducerSampleReplayFunction;
    }

    // ----------------------------------- Utilities --------------------------

    protected void checkErroneous() throws Exception {
        Exception e = asyncException;
        if (e != null) {
            // prevent double throwing
            asyncException = null;
            throw new Exception("Failed to send data to Kafka: " + e.getMessage(), e);
        }
    }

    public static Properties getPropertiesFromBrokerList(String brokerList) {
        String[] elements = brokerList.split(",");

        // validate the broker addresses
        for (String broker : elements) {
            NetUtils.getCorrectHostnamePort(broker);
        }

        Properties props = new Properties();
        props.setProperty(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, brokerList);
        return props;
    }

    /** simple producer discovery, only use by FlinkKafkaProducerBase. */
    public class ProducerPartitionDiscoverer {
        private KafkaProducer<byte[], byte[]> kafkaProducer;

        public void initialize() {
            LOG.info("initialize ProducerPartitionDiscoverer kafkaProducer");
            kafkaProducer = getKafkaProducer(producerConfig);
        }

        public Map<String, int[]> discoverPartition() {
            Set<String> topics = getTopicNames();
            Iterator<String> iter = topics.iterator();
            Map<String, int[]> partitions = new HashMap<>();
            while (iter.hasNext()) {
                String topic = iter.next();
                LOG.debug("ProducerPartitionDiscoverer start to probe topic = {}", topic);
                partitions.put(topic, getPartitionsByTopic(topic, kafkaProducer));
            }
            return partitions;
        }

        public void close() {
            // TODO: should we call close with timeout?
            if (kafkaProducer != null) {
                kafkaProducer.close();
                kafkaProducer = null;
            }
        }
    }
}
