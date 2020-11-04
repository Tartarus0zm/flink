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
import org.apache.flink.streaming.connectors.kafka.internals.authorization.HttpUtil;
import org.apache.flink.streaming.connectors.kafka.internals.authorization.JsonUtil;
import org.apache.flink.streaming.connectors.kafka.internals.authorization.KafkaClusterResult;

import static org.apache.flink.util.Preconditions.checkNotNull;

/**
 * Utils used for kafka.
 */
@Internal
public class KafkaUtils {

	public static final String UNKNOWN = "unknown";
	public static final String KWAI_KAFKA_TOPIC_CLUSTER = "kwai.kafka.topic.cluster";
	public static final String DELIMITER = ":";

	public static KafkaClusterResult getKafkaClusterResult(String brokerList) throws Exception {
		checkNotNull(brokerList);
		String response  = HttpUtil.sendGet(HttpUtil.QINGTENG_KAFKA_CLUSTER_URL, "/broker/cluster?brokers=" + brokerList);
		return JsonUtil.parseKafkaClusterResult(response);
	}

	public static String getKafkaClusterBrokers(String cluster) throws Exception {
		checkNotNull(cluster);
		String response = HttpUtil.sendGet(HttpUtil.QINGTENG_KAFKA_CLUSTER_URL, "/brokers_c?clusterName=" + cluster);
		return JsonUtil.parseKafkaClusterBrokers(response);
	}

	private KafkaUtils() {}
}
