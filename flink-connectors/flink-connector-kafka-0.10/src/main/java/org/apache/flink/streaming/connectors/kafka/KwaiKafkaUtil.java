/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.flink.streaming.connectors.kafka;

import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.KafkaOptions;
import org.apache.flink.streaming.connectors.kafka.internals.util.KafkaUtils;

import java.util.Properties;

public class KwaiKafkaUtil {

	public static String getConsumerStrategy(String topic, Properties props, Configuration flinkConfig) {
		String kafkaCluster = props.getProperty(KafkaUtils.KWAI_KAFKA_TOPIC_CLUSTER);
		return props.getProperty(KafkaOptions.KWAI_KAFKA_CONSUMER_STRATEGY.key(),
			flinkConfig.getString(KafkaOptions.KWAI_KAFKA_CONSUMER_STRATEGY.key()
					+ "." + kafkaCluster + "." + topic,
				flinkConfig.get(KafkaOptions.KWAI_KAFKA_CONSUMER_STRATEGY)));
	}

}
