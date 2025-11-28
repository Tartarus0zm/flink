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

import org.apache.flink.api.common.ExecutionConfig;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.serialization.DeserializationSchema;
import org.apache.flink.api.java.ClosureCleaner;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.functions.AssignerWithPeriodicWatermarks;
import org.apache.flink.streaming.api.functions.source.MultipleSourceFunctions;
import org.apache.flink.streaming.api.functions.source.SourceFunction;
import org.apache.flink.streaming.connectors.kafka.internals.KafkaConsumerThread010;
import org.apache.flink.streaming.connectors.kafka.internals.KafkaTopicPartition;
import org.apache.flink.streaming.runtime.operators.util.AssignerWithPeriodicWatermarksAdapter;

import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Properties;

/**
 * Consume the same topic in different clusters. You can use getKafkaConsumer0 and getKafkaConsumer1
 * which is standard FlinkKafkaConsumer010 for more.
 *
 * @param <T>
 */
public class FlinkKafkaTwoClustersConsumer010<T> extends MultipleSourceFunctions<T> {
    private static final Duration DEFAULT_PARTITION_IDLE_TIMEOUT = Duration.ofMillis(60 * 1000L);

    private FlinkKafkaConsumer010<T> kafkaConsumer0;
    private FlinkKafkaConsumer010<T> kafkaConsumer1;
    private Duration idleTimeout;

    public FlinkKafkaTwoClustersConsumer010(
            String topic,
            DeserializationSchema<T> deserializer,
            Properties props0,
            Properties props1,
            int parallelism) {
        this(topic, deserializer, props0, props1);
        setParallelism(parallelism);
    }

    public FlinkKafkaTwoClustersConsumer010(
            String topic,
            DeserializationSchema<T> deserializer,
            Properties props0,
            Properties props1) {
        checkAndSetProperties(props0, props1);

        kafkaConsumer0 = new FlinkKafkaConsumer010<>(topic, deserializer, props0);
        kafkaConsumer1 = new FlinkKafkaConsumer010<>(topic, deserializer, props1);
    }

    private void checkAndSetProperties(Properties props0, Properties props1) {
        if (!Objects.equals(
                props0.getProperty(KafkaConsumerThread010.KAFKA_CONSUMER_FAIL_CHECK_THRESHOLD),
                props1.getProperty(KafkaConsumerThread010.KAFKA_CONSUMER_FAIL_CHECK_THRESHOLD))) {
            throw new IllegalArgumentException(
                    KafkaConsumerThread010.KAFKA_CONSUMER_FAIL_CHECK_THRESHOLD + " not equals.");
        }
        if (!Objects.equals(
                props0.getProperty(KafkaConsumerThread010.KAFKA_CONSUMER_FAIL_CHECK_INTERVAL),
                props1.getProperty(KafkaConsumerThread010.KAFKA_CONSUMER_FAIL_CHECK_INTERVAL))) {
            throw new IllegalArgumentException(
                    KafkaConsumerThread010.KAFKA_CONSUMER_FAIL_CHECK_INTERVAL + " not equals.");
        }

        props0.setProperty(FlinkKafkaConsumerBase.TWO_CLUSTERS_CONSUMER, "true");
        props1.setProperty(FlinkKafkaConsumerBase.TWO_CLUSTERS_CONSUMER, "true");
    }

    @Override
    public List<SourceFunction<T>> getSourceFunctions() {
        return Arrays.asList(kafkaConsumer0, kafkaConsumer1);
    }

    public FlinkKafkaConsumer010<T> getKafkaConsumer0() {
        return kafkaConsumer0;
    }

    public FlinkKafkaConsumer010<T> getKafkaConsumer1() {
        return kafkaConsumer1;
    }

    public FlinkKafkaTwoClustersConsumer010<T> assignTimestampsAndWatermarks(
            AssignerWithPeriodicWatermarks<T> assigner) {

        ClosureCleaner.clean(assigner, ExecutionConfig.ClosureCleanerLevel.RECURSIVE, true);
        final WatermarkStrategy<T> wmsWithoutIdle =
                new AssignerWithPeriodicWatermarksAdapter.Strategy<>(assigner);
        final WatermarkStrategy<T> wms;
        if (idleTimeout != null) {
            wms = wmsWithoutIdle.withIdleness(idleTimeout);
        } else {
            wms = wmsWithoutIdle.withIdleness(DEFAULT_PARTITION_IDLE_TIMEOUT);
        }
        kafkaConsumer0.assignTimestampsAndWatermarks(wms);
        kafkaConsumer1.assignTimestampsAndWatermarks(wms);
        return this;
    }

    public FlinkKafkaTwoClustersConsumer010<T> assignWatermarkStrategy(
            WatermarkStrategy<T> watermarkStrategy) {
        if (!watermarkStrategy.isIdleness()) {
            watermarkStrategy.withIdleness(DEFAULT_PARTITION_IDLE_TIMEOUT);
        }

        kafkaConsumer0.assignTimestampsAndWatermarks(watermarkStrategy);
        kafkaConsumer1.assignTimestampsAndWatermarks(watermarkStrategy);
        return this;
    }

    // Be careful that the earliest position may be different for two clusters's topics.
    public FlinkKafkaTwoClustersConsumer010<T> setStartFromEarliest() {
        kafkaConsumer0.setStartFromEarliest();
        kafkaConsumer1.setStartFromEarliest();
        return this;
    }

    public FlinkKafkaTwoClustersConsumer010<T> setStartFromLatest() {
        kafkaConsumer0.setStartFromLatest();
        kafkaConsumer1.setStartFromLatest();
        return this;
    }

    public FlinkKafkaTwoClustersConsumer010<T> setStartFromTimestamp(long startupOffsetsTimestamp) {
        kafkaConsumer0.setStartFromTimestamp(startupOffsetsTimestamp);
        kafkaConsumer1.setStartFromTimestamp(startupOffsetsTimestamp);
        return this;
    }

    public FlinkKafkaTwoClustersConsumer010<T> setStartFromSpecificOffsets(
            Map<KafkaTopicPartition, Long> specificStartupOffsets0,
            Map<KafkaTopicPartition, Long> specificStartupOffsets1) {
        kafkaConsumer0.setStartFromSpecificOffsets(specificStartupOffsets0);
        kafkaConsumer1.setStartFromSpecificOffsets(specificStartupOffsets1);
        return this;
    }

    public FlinkKafkaTwoClustersConsumer010<T> setStartFromGroupOffsets() {
        kafkaConsumer0.setStartFromGroupOffsets();
        kafkaConsumer1.setStartFromGroupOffsets();
        return this;
    }

    public FlinkKafkaTwoClustersConsumer010<T> enableDataDecryption() {
        kafkaConsumer0.enableDataDecryption();
        kafkaConsumer1.enableDataDecryption();
        return this;
    }

    public FlinkKafkaTwoClustersConsumer010<T> setPartitionIdleTimeout(long partitionIdleTimeout) {
        idleTimeout = Duration.ofMillis(partitionIdleTimeout);
        return this;
    }

    public FlinkKafkaTwoClustersConsumer010<T> setCommitOffsetsOnCheckpoints(
            boolean commitOnCheckpoints) {
        kafkaConsumer0.setCommitOffsetsOnCheckpoints(commitOnCheckpoints);
        kafkaConsumer1.setCommitOffsetsOnCheckpoints(commitOnCheckpoints);
        return this;
    }

    public FlinkKafkaTwoClustersConsumer010<T> enableKafkaSourceMetric(
            KafkaSourceMetricConfig<T> kafkaSourceMetricConfig) {
        kafkaConsumer0.enableKafkaSourceMetric(kafkaSourceMetricConfig);
        kafkaConsumer1.enableKafkaSourceMetric(kafkaSourceMetricConfig);
        return this;
    }

    public FlinkKafkaTwoClustersConsumer010<T> setKafkaSourceSampleFunction(
            KafkaSourceSampleFunction<T> kafkaSourceSampleFunction) {
        kafkaConsumer0.setKafkaSourceSampleFunction(kafkaSourceSampleFunction);
        kafkaConsumer1.setKafkaSourceSampleFunction(kafkaSourceSampleFunction);
        return this;
    }

    public FlinkKafkaTwoClustersConsumer010<T> setBounded(OffsetsInitializer offsetsInitializer) {
        kafkaConsumer0.setBounded(offsetsInitializer);
        kafkaConsumer1.setBounded(offsetsInitializer);
        return this;
    }
}
