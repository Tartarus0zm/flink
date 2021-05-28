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

import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.util.TestLogger;

import org.apache.kafka.clients.producer.ProducerConfig;
import org.junit.Test;

import java.util.Properties;

import static org.junit.Assert.assertEquals;

/**
 * Test KafkaProducer09.
 */
public class KafkaProducer09Test extends TestLogger {

	/**
	 * Test producer properties.
	 */
	@Test
	public void testProducerProperties() {
		String fakeBrokerList = "127.0.0.1:2020,127.0.0.1:2021";
		String fakeBootStrapServerList = fakeBrokerList;
		String fakeTopicID = "fakeBrokerID";
		// case 1: we use default property
		{
			FlinkKafkaProducer09<String> producer09 =
				new FlinkKafkaProducer09<String>(fakeBrokerList, fakeTopicID, new SimpleStringSchema());
			assertEquals(producer09.producerConfig.getProperty(ProducerConfig.RETRIES_CONFIG),
				FlinkKafkaProducer09.RETRIES_DEFAULT_VALUE);
			assertEquals(producer09.producerConfig.getProperty(ProducerConfig.RETRY_BACKOFF_MS_CONFIG),
				FlinkKafkaProducer09.RETRY_BACKOFF_MS_DEFAULT_VALUE);
		}
		// case 2: user custom property
		{
			Properties properties = new Properties();
			String retries = "3";
			String retryBackOffMS = "1";
			properties.setProperty(ProducerConfig.RETRIES_CONFIG, retries);
			properties.setProperty(ProducerConfig.RETRY_BACKOFF_MS_CONFIG, retryBackOffMS);
			properties.setProperty(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, fakeBootStrapServerList);
			properties.setProperty("kwai.kafka.topic.cluster", "dummy");

			FlinkKafkaProducer09<String> producer09 =
				new FlinkKafkaProducer09<String>(fakeTopicID, new SimpleStringSchema(), properties);
			assertEquals(producer09.producerConfig.getProperty(ProducerConfig.RETRIES_CONFIG), retries);
			assertEquals(producer09.producerConfig.getProperty(ProducerConfig.RETRY_BACKOFF_MS_CONFIG), retryBackOffMS);
		}
	}
}
