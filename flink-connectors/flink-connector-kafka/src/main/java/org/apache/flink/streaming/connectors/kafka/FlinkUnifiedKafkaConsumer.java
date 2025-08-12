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

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.io.ratelimiting.FlinkConnectorRateLimiter;
import org.apache.flink.streaming.api.functions.AssignerWithPeriodicWatermarks;
import org.apache.flink.streaming.api.functions.AssignerWithPunctuatedWatermarks;
import org.apache.flink.streaming.connectors.kafka.internals.KafkaTopicPartition;

import java.util.Map;

/**
 * A unified Kafka consumer that supports both low-level and high-level configurations.
 *
 * <p>This interface provides methods for setting up various configurations such as offset recovery
 * strategies, watermark assignment, checkpointing, rate limiting, and metric collection.
 */
public interface FlinkUnifiedKafkaConsumer<T> {
    /** offset recovery strategy at job start. */
    FlinkUnifiedKafkaConsumer<T> setStartFromTimestamp(long startupOffsetsTimestamp);

    FlinkUnifiedKafkaConsumer<T> setStartFromEarliest();

    FlinkUnifiedKafkaConsumer<T> setStartFromLatest();

    FlinkUnifiedKafkaConsumer<T> setStartFromGroupOffsets();

    FlinkUnifiedKafkaConsumer<T> setStartFromSpecificOffsets(
            Map<KafkaTopicPartition, Long> specificStartupOffsets);

    /** Watermark Strategy. */
    FlinkUnifiedKafkaConsumer<T> assignTimestampsAndWatermarks(
            WatermarkStrategy<T> watermarkStrategy);

    @Deprecated
    FlinkUnifiedKafkaConsumer<T> assignTimestampsAndWatermarks(
            AssignerWithPunctuatedWatermarks<T> assigner);

    @Deprecated
    FlinkUnifiedKafkaConsumer<T> assignTimestampsAndWatermarks(
            AssignerWithPeriodicWatermarks<T> assigner);

    /** checkpoint. */
    FlinkUnifiedKafkaConsumer<T> disableFilterRestoredPartitionsWithSubscribedTopics();

    FlinkUnifiedKafkaConsumer<T> setCommitOffsetsPeriodAfterCheckpointDynamicDisabled(
            long commitOffsetsPeriod);

    FlinkUnifiedKafkaConsumer<T> setCommitOffsetsOnCheckpoints(boolean commitOnCheckpoints);

    /** Rate Limiter & Sample Strategy. */
    void setKafkaSourceSampleFunction(KafkaSourceSampleFunction<T> kafkaSourceSampleFunction);

    default void setRateLimiter(FlinkConnectorRateLimiter kafkaRateLimiter) {
        throw new UnsupportedOperationException();
    }

    default FlinkConnectorRateLimiter getRateLimiter() {
        throw new UnsupportedOperationException();
    }

    FlinkUnifiedKafkaConsumer<T> enableDataDecryption();

    FlinkUnifiedKafkaConsumer<T> enableKafkaSourceMetric(
            KafkaSourceMetricConfig<T> kafkaSourceMetricConfig);
}
