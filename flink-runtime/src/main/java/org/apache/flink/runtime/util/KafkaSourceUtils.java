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

import org.apache.flink.api.connector.source.Source;
import org.apache.flink.configuration.KwaiOptions;
import org.apache.flink.configuration.ReadableConfig;
import org.apache.flink.util.HttpUtils;
import org.apache.flink.util.KwaiConstants;
import org.apache.flink.util.KwaiJsonUtils;

import org.apache.commons.lang3.StringUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Utils for kafka source. */
public class KafkaSourceUtils {

    private static final Logger LOG = LoggerFactory.getLogger(KafkaSourceUtils.class);

    private static int getKafkaTopicPartitions(String sourceName, ReadableConfig flinkConfig) {
        int finalPartitions = -1;
        String jobDomain = flinkConfig.get(KwaiOptions.JOB_RUNNTIME_DOMAIN);
        if (StringUtils.isEmpty(jobDomain)) {
            LOG.warn("Kafka Source getKafkaTopicPartitions got illegal domain:{}", jobDomain);
            return finalPartitions;
        }

        if (StringUtils.isEmpty(sourceName)
                || !sourceName.matches(KwaiConstants.SOURCE_NAME_REGEX)) {
            return finalPartitions;
        }

        String[] sourceNameRaw = sourceName.split(KwaiConstants.SEMICOLON);
        if (sourceNameRaw.length < 3) {
            return finalPartitions;
        }

        String cluster = sourceNameRaw[0].replaceAll(KwaiConstants.TOPIC_NAME_REPLACE_REGEX, "");
        String[] topics = sourceNameRaw[1].split(KwaiConstants.COMMA);

        if ("null".equals(cluster) || KwaiConstants.UNKNOWN.equals(cluster)) {
            return finalPartitions;
        }

        for (String topic : topics) {
            try {
                String payload = "cluster=" + cluster.trim() + "&topic=" + topic.trim();
                String response =
                        HttpUtils.sendQingtengHttpGet(
                                jobDomain,
                                flinkConfig,
                                KwaiConstants.CHECK_KAFKA_TOPIC_PARTITIONS_API + payload);
                String responsePartitions =
                        KwaiJsonUtils.getValueByKeyFromDataParam(response, "kpartition");
                if (StringUtils.isNotEmpty(responsePartitions)) {
                    finalPartitions =
                            Math.max(finalPartitions, Integer.parseInt(responsePartitions));
                }
            } catch (Throwable t) {
                LOG.warn("Get kafka cluster: {} topic: {} partitions failed.", cluster, topic, t);
            }
        }

        return finalPartitions;
    }

    public static int computeSourceParallelismAccordingToKafkaTopicPartitions(
            Source<?, ?, ?> source, int parallelism, final ReadableConfig flinkConfig) {
        String sourceClassName = source.getClass().getCanonicalName();
        String sourceName = source.getName();
        return computeSourceParallelismAccordingToKafkaTopicPartitions(
                sourceClassName, sourceName, parallelism, flinkConfig);
    }

    public static int computeSourceParallelismAccordingToKafkaTopicPartitions(
            String sourceClassName,
            String sourceName,
            int parallelism,
            final ReadableConfig flinkConfig) {
        if (needSourceParallelismNormalization(sourceClassName, flinkConfig)) {
            int kafkaTopicPartitions = getKafkaTopicPartitions(sourceName, flinkConfig);
            if (kafkaTopicPartitions > 0) {
                if (parallelism > kafkaTopicPartitions) {
                    LOG.info(
                            "Optimize source parallelism from {} to {} because "
                                    + "current source parallelism > topic partitions",
                            parallelism,
                            kafkaTopicPartitions);
                    return kafkaTopicPartitions;
                } else {
                    LOG.info(
                            "Don't need to optimize source parallelism because "
                                    + "current source parallelism: {} <= topic partitions: {}",
                            parallelism,
                            kafkaTopicPartitions);
                }
            } else {
                LOG.warn(
                        "Could not get the topic's partitions, so keep the original source parallelism.");
            }
        }
        return -1;
    }

    private static boolean needSourceParallelismNormalization(
            String sourceClassName, final ReadableConfig flinkConfig) {
        return (KwaiConstants.FLINK_KAFKA_SOURCE_FULL_NAME.equals(sourceClassName)
                        || KwaiConstants.FLINK_AURON_KAFKA_SOURCE_CLASS_NAME.equals(sourceClassName)
                        || KwaiConstants.FLINK_KAFKA_LEGACY_CONSUMER010_CLASS_NAME.equals(
                                sourceClassName))
                && flinkConfig.get(KwaiOptions.KWAI_KAFKA_SOURCE_PARALLELISM_NORMALIZATION_ENABLED);
    }
}
