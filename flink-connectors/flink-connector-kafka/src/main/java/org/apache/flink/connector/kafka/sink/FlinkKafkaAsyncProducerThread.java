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

import org.apache.kafka.clients.producer.ProducerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.BlockingQueue;

/** This class is for Async Kafka Writer to send data. */
public class FlinkKafkaAsyncProducerThread<T> implements Runnable {

    private static final Logger LOG = LoggerFactory.getLogger(FlinkKafkaAsyncProducerThread.class);

    private boolean isRunning = true;
    private final FlinkKafkaInternalProducer<byte[], byte[]> dynamicProducer;
    private final KafkaAsyncWriterBase<T> producer;

    /** When checkpoint, we need to make sure the queue is empty. */
    private transient BlockingQueue<ProducerRecord> bufferQueue;

    public FlinkKafkaAsyncProducerThread(
            FlinkKafkaInternalProducer<byte[], byte[]> dynamicProducer,
            KafkaAsyncWriterBase<T> producer,
            BlockingQueue<ProducerRecord> bufferQueue) {
        this.dynamicProducer = dynamicProducer;
        this.producer = producer;
        this.bufferQueue = bufferQueue;
    }

    @Override
    public void run() {
        while (isRunning) {
            try {
                ProducerRecord<byte[], byte[]> record = bufferQueue.take();
                if (producer.sendWithUnlimitedRetry) {
                    dynamicProducer.sendWithUnlimitedRetry(record, producer.deliveryCallback);
                } else {
                    dynamicProducer.send(record, producer.deliveryCallback);
                }
            } catch (Throwable e) {
                LOG.error("Flink Async Kafka Producer error", e);
                if (producer.asyncProducerException == null) {
                    producer.asyncProducerException = e;
                }
            }
        }
    }

    public BlockingQueue<ProducerRecord> getQueue() {
        return bufferQueue;
    }

    public int getQueueSize() {
        return bufferQueue.size();
    }

    public void flush() {
        // ensure that the queue is empty
        while (!bufferQueue.isEmpty()) {
            // Blocking return
        }
    }

    public void cancel() {
        isRunning = false;
    }
}
