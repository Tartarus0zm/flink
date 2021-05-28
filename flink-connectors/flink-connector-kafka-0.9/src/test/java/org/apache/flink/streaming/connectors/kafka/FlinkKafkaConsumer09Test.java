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

import org.apache.flink.api.common.serialization.DeserializationSchema;
import org.apache.flink.api.common.serialization.SerializationSchema;
import org.apache.flink.api.common.typeinfo.BasicTypeInfo;
import org.apache.flink.api.common.typeinfo.TypeInformation;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.junit.Test;

import java.io.IOException;
import java.util.Properties;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

/**
 * Test FlinkKafkaConsumer09.
 */
public class FlinkKafkaConsumer09Test {

	@Test
	public void testCheckAndAddDefaultClientID() throws Throwable {
		final String fakeBootstrapServer = "localhost:9092";
		final String fakeTopicName = "fakeTopic";
		// null client.id
		{
			Properties properties = new Properties();
			properties.setProperty(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, fakeBootstrapServer);
			properties.setProperty(ConsumerConfig.GROUP_ID_CONFIG, "flink-test");
			properties.setProperty("kwai.kafka.topic.cluster", "dummy");
			FlinkKafkaConsumer09<String> consumer09 =
				new FlinkKafkaConsumer09<String>(fakeTopicName, new FakeDeserializationSchema(), properties);

			assertNull(properties.getProperty(ConsumerConfig.CLIENT_ID_CONFIG));

			consumer09.checkAndAddDefaultClientID();

			assertNotNull(properties.getProperty(ConsumerConfig.CLIENT_ID_CONFIG));
			assertTrue(properties.getProperty(ConsumerConfig.CLIENT_ID_CONFIG).length() > 0);
		}

		// empty client.id
		{
			Properties properties = new Properties();
			properties.setProperty(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, fakeBootstrapServer);
			properties.setProperty(ConsumerConfig.CLIENT_ID_CONFIG, "");
			properties.setProperty(ConsumerConfig.GROUP_ID_CONFIG, "flink-test");
			properties.setProperty("kwai.kafka.topic.cluster", "dummy");
			FlinkKafkaConsumer09<String> consumer09 =
				new FlinkKafkaConsumer09<String>(fakeTopicName, new FakeDeserializationSchema(), properties);

			assertNotNull(properties.getProperty(ConsumerConfig.CLIENT_ID_CONFIG));
			assertEquals(properties.getProperty(ConsumerConfig.CLIENT_ID_CONFIG).length(), 0);

			consumer09.checkAndAddDefaultClientID();

			assertNotNull(properties.getProperty(ConsumerConfig.CLIENT_ID_CONFIG));
			assertTrue(properties.getProperty(ConsumerConfig.CLIENT_ID_CONFIG).length() > 0);
		}

		// non-empty client.id
		{
			final String clientID = "test.client.id";
			Properties properties = new Properties();
			properties.setProperty(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, fakeBootstrapServer);
			properties.setProperty(ConsumerConfig.CLIENT_ID_CONFIG, clientID);
			properties.setProperty(ConsumerConfig.GROUP_ID_CONFIG, "flink-test");
			properties.setProperty("kwai.kafka.topic.cluster", "dummy");
			FlinkKafkaConsumer09<String> consumer09 =
				new FlinkKafkaConsumer09<String>(fakeTopicName, new FakeDeserializationSchema(), properties);

			assertNotNull(properties.getProperty(ConsumerConfig.CLIENT_ID_CONFIG));
			assertEquals(properties.getProperty(ConsumerConfig.CLIENT_ID_CONFIG), clientID);

			consumer09.checkAndAddDefaultClientID();

			assertNotNull(properties.getProperty(ConsumerConfig.CLIENT_ID_CONFIG));
			assertEquals(properties.getProperty(ConsumerConfig.CLIENT_ID_CONFIG), clientID);
		}
	}

	static final class FakeDeserializationSchema implements DeserializationSchema<String>, SerializationSchema<String> {
		// DeserializationSchema functions
		@Override
		public String deserialize(byte[] message) throws IOException {
			return "fakeString";
		}

		@Override
		public boolean isEndOfStream(String nextElement) {
			return true;
		}

		@Override
		public TypeInformation<String> getProducedType() {
			return BasicTypeInfo.STRING_TYPE_INFO;
		}

		// SerializationSchema functions
		public byte[] serialize(String element) {
			return element.getBytes();
		}
	}
}
