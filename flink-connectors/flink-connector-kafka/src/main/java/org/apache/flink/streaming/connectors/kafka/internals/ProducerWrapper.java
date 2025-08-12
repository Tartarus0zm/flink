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

package org.apache.flink.streaming.connectors.kafka.internals;

import org.apache.flink.annotation.Internal;

import org.apache.kafka.clients.producer.Callback;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.Metric;
import org.apache.kafka.common.MetricName;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Deque;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.ConcurrentLinkedDeque;
import java.util.concurrent.Future;

/** Wrapper of Kafka Producer. */
@Internal
public abstract class ProducerWrapper {

    protected static final Logger LOG = LoggerFactory.getLogger(ProducerWrapper.class);

    private final String name;

    private boolean isProducerCreated;

    private final Properties properties;

    /** KafkaProducer instance. */
    protected transient KafkaProducer<byte[], byte[]> producer;

    /** Errors encountered in the async producer are stored here. */
    private transient volatile Exception asyncException;

    private final Deque<ProducerRecordWrapper> resendQueue;

    private volatile int weight;

    public ProducerWrapper(String name, Properties props, int weight) {
        this.name = name;
        this.properties = props;
        ensureProducerValid();
        this.weight = weight;
        this.resendQueue = new ConcurrentLinkedDeque<>();
    }

    // Return true is producer is not null.
    // If this producer encounters error, the other one will send the message to the other cluster.
    private boolean ensureProducerValid() {
        if (isProducerCreated) {
            return true;
        } else {
            try {
                this.producer = new KafkaProducer<>(properties);
                isProducerCreated = true;
                return true;
            } catch (Exception e) {
                LOG.warn("Fail to init kafka producer.", e);
                return false;
            }
        }
    }

    public Future<RecordMetadata> send(ProducerRecord<byte[], byte[]> record, Callback callback) {
        if (ensureProducerValid()) {
            if (producer != null) {
                return producer.send(record, callback);
            }
            return null;
        } else {
            // Another kafka producer will send the message if this one throws exception.
            throw new KafkaException(
                    "The kafka producer is not ready. Please check whether the cluster is available.");
        }
    }

    public void close() {
        if (producer != null) {
            producer.close();
        }
    }

    public abstract void flush();

    public Map<MetricName, ? extends Metric> metrics() {
        return producer != null ? producer.metrics() : null;
    }

    public boolean putResendQueue(ProducerRecordWrapper record) {
        return resendQueue.offerLast(record);
    }

    public ProducerRecordWrapper takeResendQueue() {
        return resendQueue.pollFirst();
    }

    public boolean isResendQueueEmpty() {
        return resendQueue.isEmpty();
    }

    public int size() {
        return resendQueue.size();
    }

    public String getName() {
        return name;
    }

    public KafkaProducer<byte[], byte[]> getKafkaProducer() {
        return producer;
    }

    public Exception getAsyncException() {
        return asyncException;
    }

    public void setAsyncException(Exception e) {
        this.asyncException = e;
    }

    public int getWeight() {
        synchronized (this) {
            return weight;
        }
    }

    public void setWeight(int weight) {
        synchronized (this) {
            this.weight = weight;
        }
    }

    public void increaseWeight() {
        synchronized (this) {
            if (weight < 10) {
                weight++;
            }
        }
    }

    public void decreaseWeight() {
        synchronized (this) {
            if (weight > 0) {
                weight--;
            }
        }
    }
}
