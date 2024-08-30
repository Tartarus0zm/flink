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

package org.apache.flink.streaming.connectors.kafka.config;

import org.apache.flink.configuration.ConfigOption;
import org.apache.flink.configuration.ConfigOptions;

import java.time.Duration;

/**
 * Kafka connector config options.
 */

public class KafkaConnectorConfig {

	/**
	 * control kafka connector call qingteng kafka rest.
	 */
	public static final ConfigOption<Boolean> CONNECTOR_CALL_QINGTENG_KAFKA_REST =
		ConfigOptions.key("connector.call.qingteng-kafka-rest")
			.booleanType()
			.defaultValue(true)
			.withDescription("Whether connector call qingteng kafka rest.");

	public static final ConfigOption<Duration> KWAI_KAFKA_START_TURN_BACK_TIME =
		ConfigOptions.key("kwai.kafka.start.turn-back-time")
			.durationType()
			.noDefaultValue()
			.withDescription("When user set StartFromTimestamp and set this option, " +
				"the timestamp will be reset to current timestamp - this option.");

	public static final ConfigOption<String> KWAI_AUTH_TYPE =
		ConfigOptions.key("kwai.auth.type")
			.stringType()
			.defaultValue("PROJECT")
			.withDescription(" USER/PROJECT.");

}
