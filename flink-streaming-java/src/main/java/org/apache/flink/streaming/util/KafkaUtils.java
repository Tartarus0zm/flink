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

package org.apache.flink.streaming.util;

import org.apache.flink.api.common.KafkaConfig;

import org.apache.commons.lang3.StringUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Properties;
import java.util.Random;

import static org.apache.flink.streaming.util.HttpUtil.CHECK_KAFKA_TOPIC_PARTITIONS_API;
import static org.apache.flink.util.Preconditions.checkNotNull;

/**
 * Kwai kafka related.
 */
public class KafkaUtils {

	private static final Logger LOG = LoggerFactory.getLogger(KafkaUtils.class);

	public static final String UNKNOWN = "unknown";
	public static final String KWAI_KAFKA_TOPIC_CLUSTER = "kwai.kafka.topic.cluster";
	public static final String DELIMITER = ":";
	public static final String BOOTSTRAP_SERVERS = "bootstrap.servers";
	public static final String SOURCE_NAME_PREFIX = "KafkaConsumer";

	public static final String FLINK_KAFKA_CONSUMER08_CLASS_NAME = "FlinkKafkaConsumer08";
	public static final String FLINK_KAFKA_CONSUMER09_CLASS_NAME = "FlinkKafkaConsumer09";
	public static final String FLINK_KAFKA_CONSUMER010_CLASS_NAME = "FlinkKafkaConsumer010";
	public static final String FLINK_KAFKA_CONSUMER011_CLASS_NAME = "FlinkKafkaConsumer011";

	private static final String SOURCE_NAME_REGEX = SOURCE_NAME_PREFIX + "\\(.*;.*;.*\\)";

	private KafkaUtils() {}

	public static String getKafkaClusterResult(String brokerList) throws Exception {
		checkNotNull(brokerList);
		String response  = HttpUtil.sendGet(HttpUtil.QINGTENG_KAFKA_CLUSTER_URL, "/broker/cluster?brokers=" + brokerList);
		return JsonUtil.parseKafkaClusterResult(response);
	}

	public static String getKafkaClusterBrokers(String cluster) throws Exception {
		checkNotNull(cluster);
		String response = HttpUtil.sendGet(HttpUtil.QINGTENG_KAFKA_CLUSTER_URL, "/brokers_c?clusterName=" + cluster);
		return JsonUtil.parseKafkaClusterBrokers(response);
	}

	public static void updateClusterAndBrokers(Properties properties) {
		String brokers = properties.getProperty(BOOTSTRAP_SERVERS);
		if (brokers == null) {
			LOG.warn("Brokers should not be null.");
			if (!properties.contains(KWAI_KAFKA_TOPIC_CLUSTER)) {
				properties.setProperty(KWAI_KAFKA_TOPIC_CLUSTER, UNKNOWN);
			}
			return;
		}

		String topicCluster = getTopicCluster(brokers); // Meanwhile, test brokers' validation.

		if (UNKNOWN.equals(topicCluster)) {
			// Brokers may change.
			updateCluster(properties);
			updateBrokersByCluster(properties);
		} else {
			properties.setProperty(KWAI_KAFKA_TOPIC_CLUSTER, topicCluster);
		}
	}

	private static void updateCluster(Properties properties) {
		if (!properties.contains(KWAI_KAFKA_TOPIC_CLUSTER)) {
			String[] singleBrokers = properties.getProperty(BOOTSTRAP_SERVERS).split(",");
			properties.setProperty(KWAI_KAFKA_TOPIC_CLUSTER,
				getTopicCluster(singleBrokers[new Random().nextInt(singleBrokers.length)]));
		}
	}

	private static String getTopicCluster(String brokerList) {
		String cluster = null;
		try {
			cluster = getKafkaClusterResult(brokerList);
		} catch (Exception e) {
			LOG.warn("Fail to get kafka topic's cluster with brokers {}", brokerList, e);
		}
		return StringUtils.isNotEmpty(cluster)
			? cluster : UNKNOWN;
	}

	private static void updateBrokersByCluster(Properties properties) {
		String topicCluster = properties.getProperty(KWAI_KAFKA_TOPIC_CLUSTER);
		if (!UNKNOWN.equals(topicCluster)) {
			String newBrokers = null;
			try {
				newBrokers = getKafkaClusterBrokers(topicCluster);
				LOG.info("FlinkKafkaConsumer get cluster:{} newBrokers:{}", topicCluster, newBrokers);
			} catch (Exception e2) {
				LOG.warn("FlinkKafkaConsumer get cluster:{} newBrokers got Exception.", topicCluster, e2);
			}
			if (!StringUtils.isEmpty(newBrokers)) {
				properties.setProperty(BOOTSTRAP_SERVERS, newBrokers);
			}
		}
	}

	/**
	 * sourceName: KafkaConsumer(cluster;topics;group_id).
	 * topics: topic1,topic2,topic3.
	 */
	public static int getKafkaTopicPartitions(String sourceName, KafkaConfig kafkaConfig) {
		int finalPartitions = -1;
		String jobDomain = kafkaConfig.getJobRuntimeDomain();
		if (StringUtils.isEmpty(jobDomain)) {
			LOG.warn("getKafkaTopicPartitions got illegal domain:{}", jobDomain);
			return finalPartitions;
		}

		if (StringUtils.isEmpty(sourceName) || !sourceName.matches(SOURCE_NAME_REGEX)) {
			return finalPartitions;
		}

		String[] sourceNameRaw = sourceName.split(";");
		if (sourceNameRaw.length < 3) {
			return finalPartitions;
		}

		String cluster = sourceNameRaw[0].replaceAll(SOURCE_NAME_PREFIX + "\\(", "");
		String[] topics = sourceNameRaw[1].split(",");

		if ("null".equals(cluster)) {
			return finalPartitions;
		}

		for (String topic : topics) {
			try {
				String payload = "cluster=" + cluster + "&topic=" + topic;
				String response = HttpUtil.qingtengHttpGet(jobDomain , CHECK_KAFKA_TOPIC_PARTITIONS_API + payload);
				int partitions = JsonUtil.parseKafkaClusterTopicPartitionsResult(response);
				finalPartitions = Math.max(finalPartitions, partitions);
			} catch (Throwable t) {
				LOG.warn("Get kafka cluster: {} topic: {} partitions failed.", cluster, topic, t);
			}
		}

		return finalPartitions;
	}
}
