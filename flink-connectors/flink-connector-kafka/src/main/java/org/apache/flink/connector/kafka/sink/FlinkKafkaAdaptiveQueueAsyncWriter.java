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

package org.apache.flink.connector.kafka.sink;

import org.apache.flink.api.common.serialization.SerializationSchema;
import org.apache.flink.api.connector.sink2.Sink;
import org.apache.flink.metrics.Gauge;
import org.apache.flink.runtime.state.FunctionSnapshotContext;

import org.apache.flink.shaded.guava31.com.google.common.util.concurrent.ThreadFactoryBuilder;

import org.apache.kafka.clients.producer.ProducerRecord;

import java.io.IOException;
import java.util.LinkedList;
import java.util.Properties;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.ThreadPoolExecutor;

/** Flink Sink to produce data into a Kafka topic. This producer is compatible with Kafka 0.10.x. */
class FlinkKafkaAdaptiveQueueAsyncWriter<T> extends KafkaAsyncWriterBase<T> {

    FlinkKafkaAdaptiveQueueAsyncWriter(
            Properties kafkaProducerConfig,
            Sink.InitContext sinkInitContext,
            KafkaRecordSerializationSchema<T> recordSerializer,
            SerializationSchema.InitializationContext schemaContext,
            String fixedTopicName,
            int queueSize,
            int kafkaProducerThreadNum,
            boolean sendWithUnlimitedRetry,
            boolean logFailuresOnly) {
        super(
                kafkaProducerConfig,
                sinkInitContext,
                recordSerializer,
                schemaContext,
                fixedTopicName,
                queueSize,
                kafkaProducerThreadNum,
                sendWithUnlimitedRetry,
                logFailuresOnly);
    }

    @Override
    public void initAsyncThread() {
        ThreadFactory threadFactory =
                new ThreadFactoryBuilder()
                        .setDaemon(true)
                        .setNameFormat("Flink Kafka Adaptive Queue Async Producer Thread %d")
                        .build();
        executor =
                (ThreadPoolExecutor)
                        Executors.newFixedThreadPool(kafkaProducerThreadNum, threadFactory);
        producerThreads = new LinkedList<>();
        try {
            for (int i = 0; i < kafkaProducerThreadNum; i++) {
                FlinkKafkaAsyncProducerThread producerThread =
                        new FlinkKafkaAsyncProducerThread<T>(
                                currentProducer,
                                this,
                                new LinkedBlockingQueue<ProducerRecord>(queueSize));
                producerThreads.add(producerThread);
                executor.execute(producerThread);
            }
        } catch (Exception e) {
            throw new RuntimeException("initAsyncKafkaProducer failed", e);
        }
    }

    @Override
    protected void initAsyncMetrics() {
        logger.info("init buffer count metric for Adaptive AsyncMetrics");
        metricGroup.gauge(
                "AsyncKafkaProducerBufferCount",
                new Gauge<Integer>() {
                    @Override
                    public Integer getValue() {
                        int value = 0;
                        for (FlinkKafkaAsyncProducerThread thread : producerThreads) {
                            value += thread.getQueueSize();
                        }
                        return value;
                    }
                });
    }

    @Override
    public void write(T element, Context context) throws IOException, InterruptedException {
        checkAsyncException();
        final ProducerRecord<byte[], byte[]> record =
                recordSerializer.serialize(element, kafkaSinkContext, context.timestamp());
        FlinkKafkaAsyncProducerThread thread = null;
        int length = Integer.MAX_VALUE;
        for (int i = 0; i < producerThreads.size(); i++) {
            FlinkKafkaAsyncProducerThread producerThread = producerThreads.get(i);
            int currentLength = producerThread.getQueueSize();
            if (currentLength < length) {
                length = currentLength;
                thread = producerThread;
            }
        }
        thread.getQueue().put(record);
        numRecordsOutCounter.inc();
    }

    @Override
    public void snapshotState(FunctionSnapshotContext context) throws IOException {
        // check for asynchronous errors and fail the checkpoint if necessary
        checkAsyncException();

        // flushing is activated: We need to wait until pendingRecords is 0
        for (FlinkKafkaAsyncProducerThread thread : producerThreads) {
            thread.flush();
        }

        currentProducer.flush();
    }
}
