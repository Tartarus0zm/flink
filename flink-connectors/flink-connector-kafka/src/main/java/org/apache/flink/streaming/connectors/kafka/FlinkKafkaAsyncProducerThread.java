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

import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.streaming.connectors.kafka.internals.KeyedSerializationSchemaWrapper;
import org.apache.flink.streaming.util.serialization.KeyedSerializationSchema;

import org.apache.kafka.clients.producer.Callback;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.kuaishou.producer.KsDynamicProducer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.BlockingQueue;

/**
 * An asynchronous Kafka producer thread for Flink streaming.
 *
 * <p>This class is responsible for consuming messages from a buffer queue, serializing them, and
 * sending them to Kafka using a dynamic producer. It supports various configurations and features
 * such as message replay, partitioning, and error handling.
 */
public class FlinkKafkaAsyncProducerThread<T> implements Runnable {

    private static final Logger LOG = LoggerFactory.getLogger(FlinkKafkaAsyncProducerThread.class);

    private boolean isRunning = true;
    private final KsDynamicProducer<byte[], byte[]> dynamicProducer;
    private final FlinkKafkaAsyncProducerBase010<T> producer;
    private final KeyedSerializationSchema schema;
    private Callback callback;

    /** When checkpoint, we need to make sure the queue is empty. */
    private transient BlockingQueue<Tuple2<T, Long>> bufferQueue;

    public FlinkKafkaAsyncProducerThread(
            KsDynamicProducer<byte[], byte[]> dynamicProducer,
            FlinkKafkaAsyncProducerBase010<T> producer,
            KeyedSerializationSchema schema,
            BlockingQueue<Tuple2<T, Long>> bufferQueue) {
        this.dynamicProducer = dynamicProducer;
        this.producer = producer;
        this.schema = schema;
        this.bufferQueue = bufferQueue;
    }

    @Override
    public void run() {
        while (isRunning) {
            try {
                Tuple2<T, Long> data = bufferQueue.take();
                T value = data.f0;

                if (producer.kafkaProducerSampleReplayFunction != null) {
                    value = producer.kafkaProducerSampleReplayFunction.replaySample(value);
                }

                byte[] serializedKey = schema.serializeKey(value);
                byte[] serializedValue = schema.serializeValue(value);
                String targetTopic = schema.getTargetTopic(value);
                if (targetTopic == null) {
                    targetTopic = producer.defaultTopicId;
                }

                Long timestamp = null;
                if (producer.writeTimestampToKafka) {
                    timestamp = data.f1;
                }

                ProducerRecord<byte[], byte[]> record;
                int[] partitions = producer.getTopicPartitions(targetTopic);
                if (null == partitions) {
                    partitions = producer.getPartitionsByTopic(targetTopic);
                    producer.addTopicPartitions(targetTopic, partitions);
                }
                if (producer.flinkKafkaPartitioner == null) {
                    record =
                            new ProducerRecord<>(
                                    targetTopic, null, timestamp, serializedKey, serializedValue);
                } else {
                    record =
                            new ProducerRecord<>(
                                    targetTopic,
                                    producer.flinkKafkaPartitioner.partition(
                                            value,
                                            serializedKey,
                                            serializedValue,
                                            targetTopic,
                                            partitions),
                                    timestamp,
                                    serializedKey,
                                    serializedValue);
                }
                if (schema instanceof KeyedSerializationSchemaWrapper) {
                    ((KeyedSerializationSchemaWrapper<T>) schema).wrap(record, value);
                }
                if (producer.flushOnCheckpoint) {
                    synchronized (producer.pendingRecordsLock) {
                        producer.pendingRecords++;
                    }
                }

                callback = new CallbackWithTime(System.nanoTime(), producer.logFailuresOnly);

                if (producer.enableSendWithUnlimitedRetry) {
                    dynamicProducer.sendWithUnlimitedRetry(record, callback);
                } else {
                    dynamicProducer.send(record, callback);
                }
            } catch (Throwable e) {
                LOG.error("Flink Async Kafka Producer error", e);
                if (producer.asyncThrowable == null) {
                    producer.asyncThrowable = e;
                }
            }
        }
    }

    public BlockingQueue<Tuple2<T, Long>> getQueue() {
        return bufferQueue;
    }

    public int getQueueSize() {
        return bufferQueue.size();
    }

    public void flush() {
        // Ensure that the queue is empty
        while (!bufferQueue.isEmpty()) {
            // Blocking Return
        }
    }

    public void cancel() {
        isRunning = false;
    }

    private class CallbackWithTime implements Callback {
        private long start;
        private boolean logFailuresOnly;

        public CallbackWithTime(long start, boolean logFailuresOnly) {
            this.start = start;
            this.logFailuresOnly = logFailuresOnly;
        }

        @Override
        public void onCompletion(RecordMetadata metadata, Exception e) {
            long duration = (System.nanoTime() - start) / 1000000;
            producer.producerSendLatency.update(duration);

            if (logFailuresOnly) {
                if (e != null) {
                    producer.producerDropRecords++;
                    LOG.error("Error while sending record to Kafka.", e);
                }
            } else {
                if (e != null && producer.asyncThrowable == null) {
                    producer.asyncThrowable = e;
                }
            }
            producer.acknowledgeMessage();
        }
    }
}
