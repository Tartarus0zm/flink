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
import org.apache.flink.api.common.serialization.SerializationSchema;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.metrics.Gauge;
import org.apache.flink.runtime.state.FunctionSnapshotContext;
import org.apache.flink.streaming.connectors.kafka.internals.KeyedSerializationSchemaWrapper;
import org.apache.flink.streaming.connectors.kafka.partitioner.FlinkKafkaPartitioner;
import org.apache.flink.streaming.util.serialization.KeyedSerializationSchema;
import org.apache.flink.util.InstantiationUtil;
import org.apache.flink.util.KwaiConstants;

import org.apache.flink.shaded.guava31.com.google.common.util.concurrent.ThreadFactoryBuilder;

import org.apache.kafka.kuaishou.producer.KsDynamicProducer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.util.LinkedList;
import java.util.Properties;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.ThreadPoolExecutor;

/** Flink Sink to produce data into a Kafka topic. This producer is compatible with Kafka 0.10.x */
@PublicEvolving
public class FlinkKafkaAsyncProducer010<T> extends FlinkKafkaAsyncProducerBase010<T> {
    private static final Logger LOG = LoggerFactory.getLogger(FlinkKafkaAsyncProducer010.class);

    private static final long serialVersionUID = 1L;

    protected transient BlockingQueue<Tuple2<T, Long>> bufferQueue;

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
    public FlinkKafkaAsyncProducer010(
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
    public FlinkKafkaAsyncProducer010(
            String topicId,
            KeyedSerializationSchema<T> serializationSchema,
            Properties producerConfig,
            @Nullable FlinkKafkaPartitioner<T> customPartitioner,
            int queueSize,
            int kafkaProducerThreadNum) {
        super(
                topicId,
                serializationSchema,
                producerConfig,
                customPartitioner,
                queueSize,
                kafkaProducerThreadNum);
    }

    @Override
    public void initAsyncKafkaProducer() {
        ThreadFactory threadFactory =
                new ThreadFactoryBuilder()
                        .setDaemon(true)
                        .setNameFormat("Flink Kafka Async Producer Thread %d")
                        .build();
        dynamicProducer = new KsDynamicProducer<>(this.producerConfig, this.defaultTopicId);
        bufferQueue = new LinkedBlockingQueue<Tuple2<T, Long>>(queueSize);
        executor =
                (ThreadPoolExecutor)
                        Executors.newFixedThreadPool(kafkaProducerThreadNum, threadFactory);
        producerThreads = new LinkedList<>();
        try {
            byte[] schemaBytes = InstantiationUtil.serializeObject(schema);
            for (int i = 0; i < kafkaProducerThreadNum; i++) {
                FlinkKafkaAsyncProducerThread producerThread =
                        new FlinkKafkaAsyncProducerThread<T>(
                                dynamicProducer,
                                this,
                                InstantiationUtil.deserializeObject(
                                        schemaBytes, schema.getClass().getClassLoader()),
                                bufferQueue);
                producerThreads.add(producerThread);
                executor.execute(producerThread);
            }
        } catch (Exception e) {
            throw new RuntimeException("initAsyncKafkaProducer failed", e);
        }
    }

    @Override
    protected void initAsyncMetrics() {
        LOG.info("FlinkKafkaAsyncProducer010 initAsyncMetrics");
        this.getRuntimeContext()
                .getMetricGroup()
                .gauge(
                        "AsyncKafkaProducerBufferCount",
                        new Gauge<Integer>() {
                            @Override
                            public Integer getValue() {
                                return bufferQueue.size();
                            }
                        });
    }

    // ----------------------------- Generic element processing  ---------------------------

    @Override
    public void invoke(T value, Context context) throws Exception {
        checkErroneous();
        bufferQueue.put(new Tuple2<>(value, context.timestamp()));
    }

    @Override
    public void snapshotState(FunctionSnapshotContext ctx) throws Exception {
        // check for asynchronous errors and fail the checkpoint if necessary
        checkErroneous();

        if (flushOnCheckpoint) {
            // flushing is activated: We need to wait until pendingRecords is 0
            while (!bufferQueue.isEmpty()) {
                // ignore
            }

            // make sure the data is sent to kafka
            try {
                Thread.sleep(1000);
            } catch (Throwable e) {
                // ignore
            }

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

    @Override
    public String getName() {
        return "KafkaAsyncProducer("
                + producerConfig.getProperty(KwaiConstants.KWAI_KAFKA_TOPIC_CLUSTER)
                + ";"
                + defaultTopicId
                + ")";
    }
}
