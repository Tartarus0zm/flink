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

import org.apache.flink.annotation.Internal;
import org.apache.flink.annotation.PublicEvolving;
import org.apache.flink.api.connector.sink2.Sink;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.GlobalConfiguration;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.kafka.util.KwaiKafkaUtils;
import org.apache.flink.util.KwaiConstants;

import java.io.IOException;
import java.util.Collections;
import java.util.Properties;

/**
 * Flink Sink to produce data into a Kafka topic. The sink only supports AT_LEAST_ONCE described by
 * {@link DeliveryGuarantee}.
 *
 * @param <IN> type of the records written to Kafka
 * @see KafkaAsyncSinkBuilder on how to construct a KafkaAsyncSink
 */
@PublicEvolving
public class KafkaAsyncSink<IN> implements Sink<IN> {
    private final KafkaRecordSerializationSchema<IN> recordSerializer;
    private final Properties kafkaProducerConfig;
    private final Configuration flinkConfig;
    private final int queueSize;
    private final int kafkaProducerThreadNum;
    private final boolean isAdaptiveAsyncProducer;
    private final boolean sendWithUnlimitedRetry;

    private final boolean logFailuresOnly;

    KafkaAsyncSink(
            Properties kafkaProducerConfig,
            KafkaRecordSerializationSchema<IN> recordSerializer,
            int queueSize,
            int kafkaProducerThreadNum,
            boolean isAdaptiveAsyncProducer,
            boolean sendWithUnlimitedRetry,
            boolean logFailuresOnly) {
        this.kafkaProducerConfig = kafkaProducerConfig;
        this.recordSerializer = recordSerializer;
        this.queueSize = queueSize;
        this.kafkaProducerThreadNum = kafkaProducerThreadNum;
        this.isAdaptiveAsyncProducer = isAdaptiveAsyncProducer;
        this.sendWithUnlimitedRetry = sendWithUnlimitedRetry;
        this.logFailuresOnly = logFailuresOnly;
        this.flinkConfig = GlobalConfiguration.loadConfiguration();
        KwaiKafkaUtils.updateConfig(
                flinkConfig,
                this.kafkaProducerConfig,
                Collections.singletonList(this.recordSerializer.getFixedTopic()));
    }

    /**
     * Create a {@link KafkaAsyncSinkBuilder} to construct a new {@link KafkaAsyncSink}.
     *
     * @param <IN> type of incoming records
     * @return {@link KafkaAsyncSinkBuilder}
     */
    public static <IN> KafkaAsyncSinkBuilder<IN> builder() {
        return new KafkaAsyncSinkBuilder<>();
    }

    @Internal
    @Override
    public KafkaAsyncWriterBase<IN> createWriter(InitContext context) throws IOException {
        if (isAdaptiveAsyncProducer) {
            return new FlinkKafkaAdaptiveQueueAsyncWriter<>(
                    kafkaProducerConfig,
                    context,
                    recordSerializer,
                    context.asSerializationSchemaInitializationContext(),
                    recordSerializer.getFixedTopic(),
                    queueSize,
                    kafkaProducerThreadNum,
                    sendWithUnlimitedRetry,
                    logFailuresOnly);
        } else {
            return new FlinkKafkaAsyncWriter<>(
                    kafkaProducerConfig,
                    context,
                    recordSerializer,
                    context.asSerializationSchemaInitializationContext(),
                    recordSerializer.getFixedTopic(),
                    queueSize,
                    kafkaProducerThreadNum,
                    sendWithUnlimitedRetry,
                    logFailuresOnly);
        }
    }

    @Override
    public String getName() {
        String prefix = isAdaptiveAsyncProducer ? KwaiConstants.KWAI_ADAPTIVE : "";
        return prefix
                + KwaiConstants.KWAI_ASYNC
                + KwaiConstants.KWAI_KAFKA_SINK_NAME_PREFIX
                + "("
                + kafkaProducerConfig.getProperty(KwaiConstants.KWAI_KAFKA_TOPIC_CLUSTER)
                + KwaiConstants.SEMICOLON
                + this.recordSerializer.getFixedTopic()
                + ")";
    }
}
