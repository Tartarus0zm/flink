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
import org.apache.flink.metrics.Gauge;
import org.apache.flink.streaming.connectors.kafka.internals.KeyedSerializationSchemaWrapper;
import org.apache.flink.streaming.connectors.kafka.partitioner.FlinkKafkaPartitioner;
import org.apache.flink.streaming.util.serialization.KeyedSerializationSchema;
import org.apache.flink.util.KwaiConstants;

import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.kuaishou.producer.KsDynamicProducer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.ThreadPoolExecutor;

/** Flink Sink to produce data into a Kafka topic. This producer is compatible with Kafka 0.10.x */
@PublicEvolving
public abstract class FlinkKafkaAsyncProducerBase010<T> extends FlinkKafkaProducerBase<T> {
    private static final Logger LOG = LoggerFactory.getLogger(FlinkKafkaAsyncProducerBase010.class);

    private static final long serialVersionUID = 1L;

    /** L3 kafka producer instance. */
    protected transient KsDynamicProducer<byte[], byte[]> dynamicProducer;

    /** Flag controlling whether we are writing the Flink record's timestamp into Kafka. */
    protected boolean writeTimestampToKafka = false;

    /**
     * Flag indicating whether the producer will use the new send interface with unlimited retry.
     */
    protected boolean enableSendWithUnlimitedRetry = true;

    protected int queueSize;
    protected int kafkaProducerThreadNum;
    protected transient ThreadPoolExecutor executor;
    protected transient List<FlinkKafkaAsyncProducerThread> producerThreads;

    /** Errors encountered in the async producer are stored here. */
    protected transient volatile Throwable asyncThrowable;

    // ---------------------- Regular constructors------------------

    /**
     * Creates a FlinkKafkaProducer for a given topic. The sink produces its input to the topic. It
     * accepts a key-less {@link SerializationSchema} and possibly a custom {@link
     * FlinkKafkaPartitioner}.
     *
     * <p>Since a key-less {@link SerializationSchema} is used, all records sent to Kafka will not
     * have an attached key. Therefore, if a partitioner is also not provided, records will be
     * distributed to Kafka partitions in a round-robin fashion.
     *
     * @param topicId The topic to write data to
     * @param serializationSchema A key-less serializable serialization schema for turning user
     *     objects into a kafka-consumable byte[]
     * @param producerConfig Configuration properties for the KafkaProducer. 'bootstrap.servers.' is
     *     the only required argument.
     * @param customPartitioner A serializable partitioner for assigning messages to Kafka
     *     partitions. If set to {@code null}, records will be distributed to Kafka partitions in a
     *     round-robin fashion.
     */
    public FlinkKafkaAsyncProducerBase010(
            String topicId,
            SerializationSchema<T> serializationSchema,
            Properties producerConfig,
            @Nullable FlinkKafkaPartitioner<T> customPartitioner,
            int queueSize,
            int kafkaProducerThreadNum) {
        this(
                topicId,
                new KeyedSerializationSchemaWrapper<>(serializationSchema),
                producerConfig,
                customPartitioner,
                queueSize,
                kafkaProducerThreadNum);
    }

    /**
     * Creates a FlinkKafkaProducer for a given topic. The sink produces its input to the topic. It
     * accepts a keyed {@link KeyedSerializationSchema} and possibly a custom {@link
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
     * @param producerConfig Configuration properties for the KafkaProducer. 'bootstrap.servers.' is
     *     the only required argument.
     * @param customPartitioner A serializable partitioner for assigning messages to Kafka
     *     partitions. If set to {@code null}, records will be partitioned by the key of each record
     *     (determined by {@link KeyedSerializationSchema#serializeKey(Object)}). If the keys are
     *     {@code null}, then records will be distributed to Kafka partitions in a round-robin
     *     fashion.
     */
    public FlinkKafkaAsyncProducerBase010(
            String topicId,
            KeyedSerializationSchema<T> serializationSchema,
            Properties producerConfig,
            @Nullable FlinkKafkaPartitioner<T> customPartitioner,
            int queueSize,
            int kafkaProducerThreadNum) {
        super(topicId, serializationSchema, producerConfig, customPartitioner);
        this.queueSize = queueSize;
        this.kafkaProducerThreadNum = kafkaProducerThreadNum;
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

    public FlinkKafkaAsyncProducerBase010<T> disableSendWithUnlimitedRetry() {
        this.enableSendWithUnlimitedRetry = false;
        return this;
    }

    /** Initializes the connection to Kafka. */
    @Override
    public void open(Configuration configuration) {
        checkAndAddDefaultClientID(this.producerConfig);
        KwaiKafkaUtils.initKafkaAuthProperties(this.producerConfig);

        initAsyncKafkaProducer();
        RuntimeContext ctx = getRuntimeContext();
        initArgs(ctx);
        initMetrics(ctx, dynamicProducer.metrics());
        initCallback();
        initDiscoverThread();
        initAsyncMetrics();

        setRateLimiter(
                conf.getDouble(KwaiKafkaOptions.JOB_SINK_LIMIT_QPS)
                        / ctx.getNumberOfParallelSubtasks());
    }

    abstract void initAsyncKafkaProducer();

    @Override
    public void initKafkaLineageMetric() {
        LOG.info("FlinkKafkaAsyncProducer initKafkaLineageMetric");
        this.getRuntimeContext()
                .getMetricGroup()
                .gauge(
                        "KafkaOutputTopic",
                        new Gauge<String>() {
                            @Override
                            public String getValue() {
                                return dynamicProducer.getProduceCluster()
                                        + KwaiConstants.DELIMITER
                                        + defaultTopicId;
                            }
                        });
    }

    abstract void initAsyncMetrics();

    public ProducerPartitionDiscoverer getProducerPartitionDiscovery() {
        ProducerPartitionDiscoverer discoverer = new ProducerPartitionDiscoverer010();
        return discoverer;
    }

    // ----------------------------- Generic element processing  ---------------------------

    @Override
    protected void checkErroneous() throws Exception {
        Throwable e = asyncThrowable;
        if (e != null) {
            // prevent double throwing
            asyncThrowable = null;
            throw new Exception("Failed to send data to Kafka: " + e.getMessage(), e);
        }
    }

    protected int[] getPartitionsByTopic(String topic) {
        // the fetched list is immutable, so we're creating a mutable copy in order to sort it
        List<PartitionInfo> partitionsList = new ArrayList<>(dynamicProducer.partitionsFor(topic));

        // sort the partitions by partition id to make sure the fetched partition list is the same
        // across subtasks
        Collections.sort(
                partitionsList,
                new Comparator<PartitionInfo>() {
                    @Override
                    public int compare(PartitionInfo o1, PartitionInfo o2) {
                        return Integer.compare(o1.partition(), o2.partition());
                    }
                });

        int[] partitions = new int[partitionsList.size()];
        for (int i = 0; i < partitions.length; i++) {
            partitions[i] = partitionsList.get(i).partition();
        }

        return partitions;
    }

    @Override
    public void closeDynamicProduer() {
        if (dynamicProducer != null) {
            this.dynamicProducer.close();
        }
        // will miss data
        executor.shutdownNow();
        flush();
    }

    @Override
    protected void flush() {
        if (this.dynamicProducer != null) {
            dynamicProducer.flush();
        }
    }

    class ProducerPartitionDiscoverer010 extends ProducerPartitionDiscoverer {
        private KsDynamicProducer<byte[], byte[]> dynamicProducer;

        @Override
        public void initialize() {
            LOG.info("initialize ProducerPartitionDiscoverer010 dynamicProducer");
            dynamicProducer = new KsDynamicProducer<>(producerConfig, defaultTopicId);
        }

        @Override
        public Map<String, int[]> discoverPartition() {
            Set<String> topics = getTopicNames();
            Iterator<String> iter = topics.iterator();
            Map<String, int[]> partitions = new HashMap<>();
            while (iter.hasNext()) {
                String topic = iter.next();
                LOG.debug("ProducerPartitionDiscoverer010 start to probe topic = {}", topic);
                partitions.put(topic, getPartitionsByTopic(topic));
            }
            return partitions;
        }

        @Override
        public void close() {
            // TODO: should we call close with timeout?
            if (dynamicProducer != null) {
                dynamicProducer.close();
                dynamicProducer = null;
            }
        }
    }
}
