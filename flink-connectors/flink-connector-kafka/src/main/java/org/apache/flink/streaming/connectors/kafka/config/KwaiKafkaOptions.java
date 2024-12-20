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

package org.apache.flink.streaming.connectors.kafka.config;

import org.apache.flink.configuration.ConfigOption;
import org.apache.flink.configuration.ConfigOptions;
import org.apache.flink.util.KwaiConstants;

import java.time.Duration;

/** This class is for kwai define kafka options. */
public class KwaiKafkaOptions {

    /** control kafka connector call qingteng kafka rest. */
    public static final ConfigOption<Boolean> CONNECTOR_CALL_QINGTENG_KAFKA_REST =
            ConfigOptions.key("connector.call.qingteng-kafka-rest")
                    .booleanType()
                    .defaultValue(true)
                    .withDescription("Whether connector call qingteng kafka rest.");

    /**
     * Use final.kafka.identifier to specify the cluster and topic which is separated by comma. If
     * you need specify multi keys, add suffix .{index} (index is a number) after the key to
     * distinguish between each other. The configs which prefix is final.kafka. and suffix is
     * .{index} belong to the same identifier. A comprehensive and suggested example is as follow:
     * final.kafka.identifier.0: af-log1,flink-default-sink final.kafka.cluster-topic.0:
     * af-log1,hdp_for_ljg final.kafka.properties.0: max.request.size:5242880
     */
    public static final ConfigOption<String> KAFKA_IDENTIFIER =
            ConfigOptions.key(KwaiConstants.KAFKA_FINAL_PREFIX + "identifier")
                    .stringType()
                    .noDefaultValue();

    /**
     * Use final.kafka.cluster-topic to specify the final cluster and topic. If you need specify
     * multi keys, add suffix .{index} (index is a number) after the key to distinguish between each
     * other. The configs which prefix is final.kafka. and suffix is .{index} belong to the same
     * identifier.
     */
    public static final ConfigOption<String> KAFKA_CLUSTER_TOPIC =
            ConfigOptions.key(KwaiConstants.KAFKA_FINAL_PREFIX + "cluster-topic")
                    .stringType()
                    .noDefaultValue();

    /**
     * Use final.kafka.properties to specify the final properties. If you need specify multi keys,
     * add suffix .{index} (index is a number) after the key to distinguish between each other. The
     * config value can be key-value pair separated by comma. The configs which prefix is
     * final.kafka. and suffix is .{index} belong to the same identifier. For common property
     * configs, use final.kafka.properties only and do not specify final.kafka.identifier Note: The
     * properties can not distinguish consumer and producer for simplify since they do not effect
     * each other.
     */
    public static final ConfigOption<String> KAFKA_PROPERTIES =
            ConfigOptions.key(KwaiConstants.KAFKA_FINAL_PREFIX + "properties")
                    .stringType()
                    .noDefaultValue();

    public static final ConfigOption<Duration> KWAI_KAFKA_AUTO_COMMIT_OFFSET_PERIOD =
            ConfigOptions.key("kwai.kafka.auto.commit.offset.period")
                    .durationType()
                    .defaultValue(Duration.ofSeconds(30))
                    .withDescription(
                            "when disable checkpoint via rest, kafka reader will auto commit offset.");

    public static final ConfigOption<Boolean> CHECK_GROUP_ID_PREFIX =
            ConfigOptions.key("kafka.consumer.topic.check-groupId-prefix")
                    .booleanType()
                    .defaultValue(true)
                    .withDescription("Whether to check kafka consumer groupId's prefix 'flink-'.");

    public static final ConfigOption<Duration> KWAI_KAFKA_START_TURN_BACK_TIME =
            ConfigOptions.key("kwai.kafka.start.turn-back-time")
                    .durationType()
                    .noDefaultValue()
                    .withDescription(
                            "When user set StartFromTimestamp and set this option, "
                                    + "the timestamp will be reset to current timestamp - this option.");
}
