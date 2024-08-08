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
import org.junit.Test;

import java.util.Properties;

import static org.junit.Assert.assertEquals;

public class TestKwaiKafkaUtil {

	@Test
	public void testGetConsumerStrategy() {
		Properties kafkaProp = new Properties();
		Configuration flinkConfig = new Configuration();
		String topic = "zm-test";

		//not set strategy
		String strategy = KwaiKafkaUtil.getConsumerStrategy(topic, kafkaProp, flinkConfig);
		assertEquals(KwaiFlinkUnifiedKafkaConsumer.FLINK_KAFKA_CONSUMER010, strategy);

		// set strategy in flink config
		flinkConfig.setString(KafkaOptions.KWAI_KAFKA_CONSUMER_STRATEGY,
			KwaiFlinkUnifiedKafkaConsumer.FLINK_HIGH_LEVEL_KAFKA_CONSUMER);
		strategy = KwaiKafkaUtil.getConsumerStrategy(topic, kafkaProp, flinkConfig);
		assertEquals(KwaiFlinkUnifiedKafkaConsumer.FLINK_HIGH_LEVEL_KAFKA_CONSUMER, strategy);

		// set topic strategy in flink config
		flinkConfig.setString(KafkaOptions.KWAI_KAFKA_CONSUMER_STRATEGY.key() + ".null." + topic,
			KwaiFlinkUnifiedKafkaConsumer.FLINK_KAFKA_CONSUMER010);
		strategy = KwaiKafkaUtil.getConsumerStrategy(topic, kafkaProp, flinkConfig);
		assertEquals(KwaiFlinkUnifiedKafkaConsumer.FLINK_KAFKA_CONSUMER010, strategy);

		// set strategy in properties
		kafkaProp.put(KafkaOptions.KWAI_KAFKA_CONSUMER_STRATEGY.key(),
			KwaiFlinkUnifiedKafkaConsumer.FLINK_HIGH_LEVEL_KAFKA_CONSUMER);
		strategy = KwaiKafkaUtil.getConsumerStrategy(topic, kafkaProp, flinkConfig);
		assertEquals(KwaiFlinkUnifiedKafkaConsumer.FLINK_HIGH_LEVEL_KAFKA_CONSUMER, strategy);
	}

}
