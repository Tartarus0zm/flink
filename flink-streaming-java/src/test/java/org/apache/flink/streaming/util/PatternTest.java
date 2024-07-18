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

import org.apache.flink.util.TestLogger;
import org.junit.Assert;
import org.junit.Test;

/**
 * Tests for the Pattern.
 */
public class PatternTest extends TestLogger {

	private static final String KAFKA_CONSUMER010_NAME =
		"KafkaConsumer(kafka-cluster;flink-topic;flink-kafka-group-id)";
	private static final String HIGH_LEVEL_KAFKA_CONSUMER_NAME =
		"FlinkHighLevelKafkaConsumer(kafka-cluster;flink-topic;flink-kafka-group-id)";
	private static final String UNIFIED_KAFKA_CONSUMER010_NAME =
		"UnifiedKafkaConsumer(kafka-cluster;flink-topic;flink-kafka-group-id)";
	private static final String UNIFIED_HIGH_LEVEL_KAFKA_CONSUMER_NAME =
		"UnifiedFlinkHighLevelKafkaConsumer(kafka-cluster;flink-topic;flink-kafka-group-id)";

	@Test
	public void testKafkaSourceNamePattern() {
		String errorName = "KafkaNameBadCase(kafka-cluster;flink-topic;flink-kafka-group-id)";
		Assert.assertEquals(true, KAFKA_CONSUMER010_NAME.matches(
			KafkaUtils.SOURCE_NAME_REGEX));
		Assert.assertEquals(true, HIGH_LEVEL_KAFKA_CONSUMER_NAME.matches(
			KafkaUtils.SOURCE_NAME_REGEX));
		Assert.assertEquals(true, UNIFIED_KAFKA_CONSUMER010_NAME.matches(
			KafkaUtils.SOURCE_NAME_REGEX));
		Assert.assertEquals(true, UNIFIED_HIGH_LEVEL_KAFKA_CONSUMER_NAME.matches(
			KafkaUtils.SOURCE_NAME_REGEX));
		Assert.assertEquals(false, errorName.matches(
			KafkaUtils.SOURCE_NAME_REGEX));
	}

	@Test
	public void testKafkaClusterViaSourceName() {
		String[] sourceNameRaw = KAFKA_CONSUMER010_NAME.split(";");
		Assert.assertEquals("kafka-cluster",
			sourceNameRaw[0].replaceAll(KafkaUtils.TOPIC_NAME_REPLACE_REGEX, ""));

		sourceNameRaw = HIGH_LEVEL_KAFKA_CONSUMER_NAME.split(";");
		Assert.assertEquals("kafka-cluster",
			sourceNameRaw[0].replaceAll(KafkaUtils.TOPIC_NAME_REPLACE_REGEX, ""));

		sourceNameRaw = UNIFIED_KAFKA_CONSUMER010_NAME.split(";");
		Assert.assertEquals("kafka-cluster",
			sourceNameRaw[0].replaceAll(KafkaUtils.TOPIC_NAME_REPLACE_REGEX, ""));

		sourceNameRaw = UNIFIED_HIGH_LEVEL_KAFKA_CONSUMER_NAME.split(";");
		Assert.assertEquals("kafka-cluster",
			sourceNameRaw[0].replaceAll(KafkaUtils.TOPIC_NAME_REPLACE_REGEX, ""));
	}

}
