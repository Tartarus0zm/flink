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

package org.apache.flink.runtime.util;

import org.apache.flink.util.FlinkRuntimeException;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.Serializable;
import java.lang.reflect.Constructor;
import java.lang.reflect.Method;
import java.util.Properties;

/**
 * Send flink info to kafka for future analysis. It is a common kafka sender. Kwai hadoop does not
 * support jdk11, so we uses reflection to send kafka messages.
 */
public abstract class KafkaSender<T> implements Serializable {

    private static final Logger LOG = LoggerFactory.getLogger(KafkaSender.class);

    private static final String KWAI_HADOOP_KAKFA_PRODUCER_CLASS =
            "org.apache.shaded.kafka.clients.producer.KafkaProducer";
    private static final String KWAI_HADOOP_KAKFA_PRODUCER_RECORD_CLASS =
            "org.apache.shaded.kafka.clients.producer.ProducerRecord";
    private static final String KWAI_HADOOP_KAFKA_SERIALIZER_CLASS =
            "org.apache.shaded.kafka.common.serialization.ByteArraySerializer";
    private final String topic;
    private final Object kafkaProducer;
    private final Constructor producerRecordConstructor;
    private final Method producerSendMethod;
    private final Method producerFlushMethod;

    public KafkaSender(String bootstrapServers, String topic) {
        this.topic = topic;
        try {
            Properties properties = new Properties();
            properties.put("key.serializer", KWAI_HADOOP_KAFKA_SERIALIZER_CLASS);
            properties.put("value.serializer", KWAI_HADOOP_KAFKA_SERIALIZER_CLASS);
            properties.setProperty("bootstrap.servers", bootstrapServers);
            Class kafkaProducerClazz = Class.forName(KWAI_HADOOP_KAKFA_PRODUCER_CLASS);
            Constructor constructor = kafkaProducerClazz.getConstructor(Properties.class);
            this.kafkaProducer = constructor.newInstance(properties);

            Class producerRecordClazz = Class.forName(KWAI_HADOOP_KAKFA_PRODUCER_RECORD_CLASS);
            this.producerRecordConstructor =
                    producerRecordClazz.getConstructor(String.class, Object.class);

            this.producerSendMethod =
                    kafkaProducerClazz.getDeclaredMethod("send", producerRecordClazz);
            this.producerSendMethod.setAccessible(true);

            this.producerFlushMethod = kafkaProducerClazz.getDeclaredMethod("flush");
            this.producerFlushMethod.setAccessible(true);
        } catch (Exception e) {
            throw new FlinkRuntimeException("init KafkaSender fail", e);
        }
    }

    protected void sendToKafka(byte[] bytes) {
        try {
            producerSendMethod.invoke(
                    kafkaProducer, producerRecordConstructor.newInstance(topic, bytes));
            producerFlushMethod.invoke(kafkaProducer);
        } catch (Exception e) {
            LOG.warn("Send failover exception to kafka failed, ignore", e);
        }
    }

    public abstract void send(T value);
}
