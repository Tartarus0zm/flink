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

import org.apache.flink.annotation.PublicEvolving;
import org.apache.flink.api.common.ExecutionConfig;
import org.apache.flink.api.java.ClosureCleaner;

import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Arrays;
import java.util.Properties;

import static org.apache.flink.util.Preconditions.checkArgument;
import static org.apache.flink.util.Preconditions.checkNotNull;

/**
 * Builder to construct {@link KafkaAsyncSink}.
 *
 * <p>The following example shows the minimum setup to create a KafkaAsyncSink that writes String
 * values to a Kafka topic.
 *
 * <pre>{@code
 * KafkaAsyncSink<String> sink = KafkaAsyncSink
 *     .<String>builder
 *     .setBootstrapServers(MY_BOOTSTRAP_SERVERS)
 *     .setRecordSerializer(MY_RECORD_SERIALIZER)
 *     .setQueueSize(5)
 *     .setKafkaProducerThreadNum(2)
 *     .build();
 * }</pre>
 *
 * @see KafkaAsyncSink for a more detailed explanation.
 * @param <IN> type of the records written to Kafka
 */
@PublicEvolving
public class KafkaAsyncSinkBuilder<IN> {

    private static final Logger LOG = LoggerFactory.getLogger(KafkaAsyncSinkBuilder.class);

    private static final String[] warnKeys =
            new String[] {
                ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG,
                ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG
            };

    private final Properties kafkaProducerConfig;
    private KafkaRecordSerializationSchema<IN> recordSerializer;
    private int queueSize = 0;
    private int kafkaProducerThreadNum = 0;
    private boolean isAdaptiveAsyncProducer = false;
    private boolean sendWithUnlimitedRetry = true;
    private boolean logFailuresOnly = false;

    KafkaAsyncSinkBuilder() {
        kafkaProducerConfig = new Properties();
        kafkaProducerConfig.put(
                ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        kafkaProducerConfig.put(
                ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
    }

    /**
     * Sets the configuration which used to instantiate all used {@link
     * org.apache.kafka.clients.producer.KafkaProducer}.
     *
     * @param props
     * @return {@link KafkaAsyncSinkBuilder}
     */
    public KafkaAsyncSinkBuilder<IN> setKafkaProducerConfig(Properties props) {
        checkNotNull(props);
        Arrays.stream(warnKeys)
                .filter(props::containsKey)
                .forEach(k -> LOG.warn("Overwriting the '{}' is not recommended", k));

        kafkaProducerConfig.putAll(props);
        return this;
    }

    public KafkaAsyncSinkBuilder<IN> setProperty(String key, String value) {
        checkNotNull(key);
        Arrays.stream(warnKeys)
                .filter(key::equals)
                .forEach(k -> LOG.warn("Overwriting the '{}' is not recommended", k));

        kafkaProducerConfig.setProperty(key, value);
        return this;
    }

    /**
     * Sets the {@link KafkaRecordSerializationSchema} that transforms incoming records to {@link
     * org.apache.kafka.clients.producer.ProducerRecord}s.
     *
     * @param recordSerializer
     * @return {@link KafkaAsyncSinkBuilder}
     */
    public KafkaAsyncSinkBuilder<IN> setRecordSerializer(
            KafkaRecordSerializationSchema<IN> recordSerializer) {
        this.recordSerializer = checkNotNull(recordSerializer, "recordSerializer");
        ClosureCleaner.clean(
                this.recordSerializer, ExecutionConfig.ClosureCleanerLevel.RECURSIVE, true);
        return this;
    }

    /**
     * Sets the Kafka bootstrap servers.
     *
     * @param bootstrapServers a comma separated list of valid URIs to reach the Kafka broker
     * @return {@link KafkaSinkBuilder}
     */
    public KafkaAsyncSinkBuilder<IN> setBootstrapServers(String bootstrapServers) {
        return setProperty(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
    }

    public KafkaAsyncSinkBuilder<IN> setQueueSize(int queueSize) {
        this.queueSize = queueSize;
        return this;
    }

    public KafkaAsyncSinkBuilder<IN> setKafkaProducerThreadNum(int kafkaProducerThreadNum) {
        this.kafkaProducerThreadNum = kafkaProducerThreadNum;
        return this;
    }

    public KafkaAsyncSinkBuilder<IN> enableAdaptiveAsyncProducer() {
        this.isAdaptiveAsyncProducer = true;
        return this;
    }

    public KafkaAsyncSinkBuilder<IN> disableSendWithUnlimitedRetry() {
        this.sendWithUnlimitedRetry = false;
        return this;
    }

    public KafkaAsyncSinkBuilder<IN> setLogFailuresOnly(boolean logFailuresOnly) {
        this.logFailuresOnly = logFailuresOnly;
        return this;
    }

    private void sanityCheck() {
        checkNotNull(
                kafkaProducerConfig.getProperty(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG),
                "bootstrapServers");
        checkNotNull(recordSerializer, "recordSerializer");

        checkArgument(queueSize > 0, "Async queue size must > 0");
        checkArgument(kafkaProducerThreadNum > 0, "Async producer thread num must > 0");
    }

    /**
     * Constructs the {@link KafkaAsyncSink} with the configured properties.
     *
     * @return {@link KafkaAsyncSink}
     */
    public KafkaAsyncSink<IN> build() {
        sanityCheck();
        return new KafkaAsyncSink<>(
                kafkaProducerConfig,
                recordSerializer,
                queueSize,
                kafkaProducerThreadNum,
                isAdaptiveAsyncProducer,
                sendWithUnlimitedRetry,
                logFailuresOnly);
    }
}
