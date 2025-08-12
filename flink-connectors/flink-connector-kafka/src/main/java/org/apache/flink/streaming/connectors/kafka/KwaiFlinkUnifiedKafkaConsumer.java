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
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.IterationRuntimeContext;
import org.apache.flink.api.common.functions.RuntimeContext;
import org.apache.flink.api.common.io.ratelimiting.FlinkConnectorRateLimiter;
import org.apache.flink.api.common.serialization.DeserializationSchema;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.java.typeutils.ResultTypeQueryable;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.GlobalConfiguration;
import org.apache.flink.connector.kafka.util.KwaiKafkaUtils;
import org.apache.flink.runtime.state.CheckpointListener;
import org.apache.flink.runtime.state.FunctionInitializationContext;
import org.apache.flink.runtime.state.FunctionSnapshotContext;
import org.apache.flink.streaming.api.checkpoint.CheckpointedFunction;
import org.apache.flink.streaming.api.functions.AssignerWithPeriodicWatermarks;
import org.apache.flink.streaming.api.functions.AssignerWithPunctuatedWatermarks;
import org.apache.flink.streaming.api.functions.source.RichParallelSourceFunction;
import org.apache.flink.streaming.connectors.kafka.internals.KafkaDeserializationSchemaWrapper;
import org.apache.flink.streaming.connectors.kafka.internals.KafkaTopicPartition;

import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.regex.Pattern;

import static org.apache.flink.util.Preconditions.checkArgument;

/**
 * A unified Kafka consumer that supports both low-level and high-level configurations.
 *
 * <p>This class provides methods for setting up various configurations such as offset recovery
 * strategies, watermark assignment, checkpointing, rate limiting, and metric collection.
 */
public class KwaiFlinkUnifiedKafkaConsumer<T> extends RichParallelSourceFunction<T>
        implements CheckpointListener,
                ResultTypeQueryable<T>,
                CheckpointedFunction,
                FlinkUnifiedKafkaConsumer<T> {

    private static final long serialVersionUID = 1L;

    private final FlinkUnifiedKafkaConsumer<T> proxyConsumer;

    /**
     * Creates a new Kafka streaming source consumer for Kafka 0.10.x.
     *
     * @param topic The name of the topic that should be consumed.
     * @param valueDeserializer The de-/serializer used to convert between Kafka's byte messages and
     *     Flink's objects.
     * @param props The properties used to configure the Kafka consumer client, and the ZooKeeper
     *     client.
     */
    public KwaiFlinkUnifiedKafkaConsumer(
            String topic, DeserializationSchema<T> valueDeserializer, Properties props) {
        this(Collections.singletonList(topic), valueDeserializer, props);
    }

    /**
     * Creates a new Kafka streaming source consumer for Kafka 0.10.x
     *
     * <p>This constructor allows passing a {@see KafkaDeserializationSchema} for reading key/value
     * pairs, offsets, and topic names from Kafka.
     *
     * @param topic The name of the topic that should be consumed.
     * @param deserializer The keyed de-/serializer used to convert between Kafka's byte messages
     *     and Flink's objects.
     * @param props The properties used to configure the Kafka consumer client, and the ZooKeeper
     *     client.
     */
    public KwaiFlinkUnifiedKafkaConsumer(
            String topic, KafkaDeserializationSchema<T> deserializer, Properties props) {
        this(Collections.singletonList(topic), deserializer, props);
    }

    /**
     * Creates a new Kafka streaming source consumer for Kafka 0.10.x
     *
     * <p>This constructor allows passing multiple topics to the consumer.
     *
     * @param topics The Kafka topics to read from.
     * @param deserializer The de-/serializer used to convert between Kafka's byte messages and
     *     Flink's objects.
     * @param props The properties that are used to configure both the fetcher and the offset
     *     handler.
     */
    public KwaiFlinkUnifiedKafkaConsumer(
            List<String> topics, DeserializationSchema<T> deserializer, Properties props) {
        this(topics, new KafkaDeserializationSchemaWrapper<>(deserializer), props);
    }

    /**
     * Creates a new Kafka streaming source consumer for Kafka 0.10.x
     *
     * <p>This constructor allows passing multiple topics and a key/value deserialization schema.
     *
     * @param topics The Kafka topics to read from.
     * @param deserializer The keyed de-/serializer used to convert between Kafka's byte messages
     *     and Flink's objects.
     * @param props The properties that are used to configure both the fetcher and the offset
     *     handler.
     */
    public KwaiFlinkUnifiedKafkaConsumer(
            List<String> topics, KafkaDeserializationSchema<T> deserializer, Properties props) {
        proxyConsumer =
                getConsumer(getConsumerStrategy(topics, props), topics, deserializer, props);
    }

    /**
     * Creates a new Kafka streaming source consumer for Kafka 0.10.x. Use this constructor to
     * subscribe to multiple topics based on a regular expression pattern.
     *
     * <p>If partition discovery is enabled (by setting a non-negative value for {@link
     * FlinkKafkaConsumer010#KEY_PARTITION_DISCOVERY_INTERVAL_MILLIS} in the properties), topics
     * with names matching the pattern will also be subscribed to as they are created on the fly.
     *
     * @param subscriptionPattern The regular expression for a pattern of topic names to subscribe
     *     to.
     * @param valueDeserializer The de-/serializer used to convert between Kafka's byte messages and
     *     Flink's objects.
     * @param props The properties used to configure the Kafka consumer client, and the ZooKeeper
     *     client.
     */
    @PublicEvolving
    public KwaiFlinkUnifiedKafkaConsumer(
            Pattern subscriptionPattern,
            DeserializationSchema<T> valueDeserializer,
            Properties props) {
        this(
                subscriptionPattern,
                new KafkaDeserializationSchemaWrapper<>(valueDeserializer),
                props);
    }

    /**
     * Creates a new Kafka streaming source consumer for Kafka 0.10.x. Use this constructor to
     * subscribe to multiple topics based on a regular expression pattern.
     *
     * <p>If partition discovery is enabled (by setting a non-negative value for {@link
     * FlinkKafkaConsumer010#KEY_PARTITION_DISCOVERY_INTERVAL_MILLIS} in the properties), topics
     * with names matching the pattern will also be subscribed to as they are created on the fly.
     *
     * <p>This constructor allows passing a {@see KafkaDeserializationSchema} for reading key/value
     * pairs, offsets, and topic names from Kafka.
     *
     * @param subscriptionPattern The regular expression for a pattern of topic names to subscribe
     *     to.
     * @param deserializer The keyed de-/serializer used to convert between Kafka's byte messages
     *     and Flink's objects.
     * @param props The properties used to configure the Kafka consumer client, and the ZooKeeper
     *     client.
     */
    @PublicEvolving
    public KwaiFlinkUnifiedKafkaConsumer(
            Pattern subscriptionPattern,
            KafkaDeserializationSchema<T> deserializer,
            Properties props) {
        proxyConsumer =
                getConsumer(
                        getConsumerStrategy(
                                Collections.singletonList(subscriptionPattern.pattern()), props),
                        subscriptionPattern,
                        deserializer,
                        props);
    }

    /** offset recovery strategy at job start. */
    public FlinkUnifiedKafkaConsumer<T> setStartFromTimestamp(long startupOffsetsTimestamp) {
        return proxyConsumer.setStartFromTimestamp(startupOffsetsTimestamp);
    }

    public FlinkUnifiedKafkaConsumer<T> setStartFromEarliest() {
        return proxyConsumer.setStartFromEarliest();
    }

    public FlinkUnifiedKafkaConsumer<T> setStartFromLatest() {
        return proxyConsumer.setStartFromLatest();
    }

    public FlinkUnifiedKafkaConsumer<T> setStartFromGroupOffsets() {
        return proxyConsumer.setStartFromGroupOffsets();
    }

    public FlinkUnifiedKafkaConsumer<T> setStartFromSpecificOffsets(
            Map<KafkaTopicPartition, Long> specificStartupOffsets) {
        return proxyConsumer.setStartFromSpecificOffsets(specificStartupOffsets);
    }

    /** Watermark Strategy. */
    public FlinkUnifiedKafkaConsumer<T> assignTimestampsAndWatermarks(
            WatermarkStrategy<T> watermarkStrategy) {
        return proxyConsumer.assignTimestampsAndWatermarks(watermarkStrategy);
    }

    @Deprecated
    public FlinkUnifiedKafkaConsumer<T> assignTimestampsAndWatermarks(
            AssignerWithPunctuatedWatermarks<T> assigner) {
        return proxyConsumer.assignTimestampsAndWatermarks(assigner);
    }

    @Deprecated
    public FlinkUnifiedKafkaConsumer<T> assignTimestampsAndWatermarks(
            AssignerWithPeriodicWatermarks<T> assigner) {
        return proxyConsumer.assignTimestampsAndWatermarks(assigner);
    }

    /** checkpoint. */
    public FlinkUnifiedKafkaConsumer<T> disableFilterRestoredPartitionsWithSubscribedTopics() {
        return proxyConsumer.disableFilterRestoredPartitionsWithSubscribedTopics();
    }

    public FlinkUnifiedKafkaConsumer<T> setCommitOffsetsPeriodAfterCheckpointDynamicDisabled(
            long commitOffsetsPeriod) {
        return proxyConsumer.setCommitOffsetsPeriodAfterCheckpointDynamicDisabled(
                commitOffsetsPeriod);
    }

    public FlinkUnifiedKafkaConsumer<T> setCommitOffsetsOnCheckpoints(boolean commitOnCheckpoints) {
        return proxyConsumer.setCommitOffsetsOnCheckpoints(commitOnCheckpoints);
    }

    /** Rate Limiter & Sample Strategy. */
    public void setKafkaSourceSampleFunction(
            KafkaSourceSampleFunction<T> kafkaSourceSampleFunction) {
        proxyConsumer.setKafkaSourceSampleFunction(kafkaSourceSampleFunction);
    }

    public void setRateLimiter(FlinkConnectorRateLimiter kafkaRateLimiter) {
        proxyConsumer.setRateLimiter(kafkaRateLimiter);
    }

    public FlinkConnectorRateLimiter getRateLimiter() {
        return proxyConsumer.getRateLimiter();
    }

    /** */
    public FlinkUnifiedKafkaConsumer<T> enableDataDecryption() {
        return proxyConsumer.enableDataDecryption();
    }

    public FlinkUnifiedKafkaConsumer<T> enableKafkaSourceMetric(
            KafkaSourceMetricConfig<T> kafkaSourceMetricConfig) {
        return proxyConsumer.enableKafkaSourceMetric(kafkaSourceMetricConfig);
    }

    /** flink Framework CheckpointedFunction method. */
    @Override
    public void initializeState(FunctionInitializationContext context) throws Exception {
        ((CheckpointedFunction) proxyConsumer).initializeState(context);
    }

    public void snapshotState(FunctionSnapshotContext context) throws Exception {
        ((CheckpointedFunction) proxyConsumer).snapshotState(context);
    }

    /** flink Framework RichParallelSourceFunction method. */
    @Override
    public void setRuntimeContext(RuntimeContext t) {
        ((RichParallelSourceFunction) proxyConsumer).setRuntimeContext(t);
    }

    public void open(Configuration parameters) throws Exception {
        ((RichParallelSourceFunction) proxyConsumer).open(parameters);
    }

    public void run(SourceContext<T> sourceContext) throws Exception {
        ((RichParallelSourceFunction) proxyConsumer).run(sourceContext);
    }

    public void cancel() {
        ((RichParallelSourceFunction) proxyConsumer).cancel();
    }

    public void close() throws Exception {
        ((RichParallelSourceFunction) proxyConsumer).close();
    }

    public void configureCommitOffsetsHandler(boolean enable) throws Exception {
        ((RichParallelSourceFunction) proxyConsumer).configureCommitOffsetsHandler(enable);
    }

    @Override
    public void triggerSourceControl(String key, String value) {
        ((RichParallelSourceFunction) proxyConsumer).triggerSourceControl(key, value);
    }

    public String getName() {
        return "Unified" + ((RichParallelSourceFunction) proxyConsumer).getName();
    }

    public RuntimeContext getRuntimeContext() {
        return ((RichParallelSourceFunction) proxyConsumer).getRuntimeContext();
    }

    public IterationRuntimeContext getIterationRuntimeContext() {
        return ((RichParallelSourceFunction) proxyConsumer).getIterationRuntimeContext();
    }

    /** flink Framework CheckpointListener method. */
    public void notifyCheckpointComplete(long checkpointId) throws Exception {
        ((CheckpointListener) proxyConsumer).notifyCheckpointComplete(checkpointId);
    }

    @Override
    public void notifyCheckpointAborted(long checkpointId) throws Exception {
        ((CheckpointListener) proxyConsumer).notifyCheckpointAborted(checkpointId);
    }

    public TypeInformation<T> getProducedType() {
        return ((ResultTypeQueryable) proxyConsumer).getProducedType();
    }

    /** Constructing a real Consumer. */
    public static final String FLINK_KAFKA_CONSUMER010 = "FlinkKafkaConsumer010";

    public static final String FLINK_HIGH_LEVEL_KAFKA_CONSUMER = "FlinkHighLevelKafkaConsumer";

    private FlinkUnifiedKafkaConsumer getConsumer(
            String consumerStrategy,
            List<String> topics,
            KafkaDeserializationSchema<T> deserializer,
            Properties props) {
        switch (consumerStrategy) {
            case FLINK_KAFKA_CONSUMER010:
                return new FlinkKafkaConsumer010(topics, deserializer, props);
            case FLINK_HIGH_LEVEL_KAFKA_CONSUMER:
                return new FlinkHighLevelKafkaConsumer(topics, deserializer, props);
            default:
                throw new UnsupportedOperationException();
        }
    }

    private FlinkUnifiedKafkaConsumer getConsumer(
            String consumerStrategy,
            Pattern subscriptionPattern,
            KafkaDeserializationSchema<T> deserializer,
            Properties props) {
        switch (consumerStrategy) {
            case FLINK_KAFKA_CONSUMER010:
                return new FlinkKafkaConsumer010(subscriptionPattern, deserializer, props);
            case FLINK_HIGH_LEVEL_KAFKA_CONSUMER:
                return new FlinkHighLevelKafkaConsumer(subscriptionPattern, deserializer, props);
            default:
                throw new UnsupportedOperationException();
        }
    }

    private String getConsumerStrategy(List<String> topics, Properties props) {
        checkArgument(
                topics.size() == 1,
                "Kwai Kafka Unified Consumer Only Support Subscribe one topic!");
        Configuration flinkConfig = GlobalConfiguration.loadConfiguration();
        KwaiKafkaUtils.updateConfig(flinkConfig, props, topics);
        return KwaiKafkaUtils.getConsumerStrategy(topics.get(0), props, flinkConfig);
    }
}
