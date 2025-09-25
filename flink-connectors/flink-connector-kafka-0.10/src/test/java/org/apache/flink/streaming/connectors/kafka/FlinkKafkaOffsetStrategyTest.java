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
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.KafkaOptions;
import org.apache.flink.streaming.api.environment.LocalStreamEnvironment;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.junit.Test;

import java.util.Properties;

import static kafka.perf.shaded.org.junit.jupiter.api.Assertions.assertThrows;


public class FlinkKafkaOffsetStrategyTest {

	/**
	 * Tests that an {@link IllegalArgumentException} is thrown when a consume offset strategy is configured
	 * but checkpoint is not enabled and checkpoint requirement check is enabled.
	 *
	 * <p>The test simulates three different offset strategies on Kafka consumers:
	 * <ul>
	 *     <li>Timestamp-based (with a specific long value)</li>
	 *     <li>"latest"</li>
	 *     <li>"earliest"</li>
	 * </ul>
	 *
	 * <p>The expected behavior is to fail the job initialization due to checkpointing being disabled.
	 */
	@Test
	public void testConsumeOffsetStrategyFailsWithoutCheckpoint() {
		IllegalArgumentException exception = assertThrows(
			IllegalArgumentException.class,
			() -> {
				final String topic = "test-consume-offset-strategy-topic";
				final String groupId = "flink-test-group";
				Configuration configuration = new Configuration();
				configuration.set(KafkaOptions.CONSUME_OFFSET_STRATEGY, "1751020158486");
				LocalStreamEnvironment env = StreamExecutionEnvironment.createLocalEnvironment(1, configuration);
				Properties properties = new Properties();
				properties.setProperty("group.id", groupId);
				FlinkKafkaConsumer010<String> consumer =
					new FlinkKafkaConsumer010<>(topic, new SimpleStringSchema(), properties);
				env.addSource(consumer).map(s -> s);
				env.getStreamGraph();
			}
		);
		assert exception.getMessage().contains("Checkpoint is disabled, but a consumeOffsetStrategy is configured. " +
			"If you're aware of the risk, you may disable the checkpoint check");

		IllegalArgumentException exception1 = assertThrows(
			IllegalArgumentException.class,
			() -> {
				final String topic = "test-consume-offset-strategy-topic";
				final String groupId = "flink-test-group";
				Configuration configuration = new Configuration();
				configuration.set(KafkaOptions.CONSUME_OFFSET_STRATEGY, "latest");
				LocalStreamEnvironment env = StreamExecutionEnvironment.createLocalEnvironment(1, configuration);
				Properties properties = new Properties();
				properties.setProperty("group.id", groupId);
				FlinkKafkaConsumer010<String> consumer =
					new FlinkKafkaConsumer010<>(topic, new SimpleStringSchema(), properties);
				env.addSource(consumer).map(s -> s);
				env.getStreamGraph();
			}
		);
		assert exception1.getMessage().contains("Checkpoint is disabled, but a consumeOffsetStrategy is configured. " +
			"If you're aware of the risk, you may disable the checkpoint check");

		IllegalArgumentException exception2 = assertThrows(
			IllegalArgumentException.class,
			() -> {
				final String topic = "test-consume-offset-strategy-topic";
				final String groupId = "flink-test-group";
				Configuration configuration = new Configuration();
				configuration.set(KafkaOptions.CONSUME_OFFSET_STRATEGY, "earliest");
				LocalStreamEnvironment env = StreamExecutionEnvironment.createLocalEnvironment(1, configuration);
				Properties properties = new Properties();
				properties.setProperty("group.id", groupId);
				FlinkKafkaConsumer010<String> consumer =
					new FlinkKafkaConsumer010<>(topic, new SimpleStringSchema(), properties);
				env.addSource(consumer).map(s -> s);
				env.getStreamGraph();
			}
		);
		assert exception2.getMessage().contains("Checkpoint is disabled, but a consumeOffsetStrategy is configured. " +
			"If you're aware of the risk, you may disable the checkpoint check");
	}

	/**
	 * Tests that configuring a consume offset strategy works correctly when checkpoint is enabled.
	 *
	 * <p>This test sets the offset strategy to "earliest" and enables checkpoint. The expected
	 * behavior is that the job initialization proceeds without error since checkpoint is set,
	 * it will be restored from the state first.
	 */
	@Test
	public void testConsumeOffsetStrategyWithCheckpoint() {
		final String topic = "test-consume-offset-strategy-topic";
		final String groupId = "flink-test-group";
		Configuration configuration = new Configuration();
		configuration.set(KafkaOptions.CONSUME_OFFSET_STRATEGY, "earliest");
		LocalStreamEnvironment env = StreamExecutionEnvironment.createLocalEnvironment(1, configuration);
		Properties properties = new Properties();
		properties.setProperty("group.id", groupId);
		FlinkKafkaConsumer010<String> consumer =
			new FlinkKafkaConsumer010<>(topic, new SimpleStringSchema(), properties);
		env.enableCheckpointing(5000);
		env.addSource(consumer).map(s -> s);
		env.getStreamGraph();
	}

	/**
	 * Tests that a {@link RuntimeException} is thrown when a specific offset strategy is configured
	 * for a {@link FlinkHighLevelKafkaConsumer}, which does not support consuming from a specific offset.
	 *
	 * <p>The test configures a timestamp-based offset strategy and enables checkpoint, but uses
	 * a high-level Kafka consumer that explicitly does not support this feature.
	 *
	 * <p>The expected behavior is for the job initialization to fail with a clear exception message.
	 */
	@Test
	public void testConsumeOffsetStrategyFailsWithHighLevel() {
		RuntimeException exception = assertThrows(
			RuntimeException.class,
			() -> {
				final String topic = "test-consume-offset-strategy-topic";
				final String groupId = "flink-test-group";
				Configuration configuration = new Configuration();
				configuration.set(KafkaOptions.CONSUME_OFFSET_STRATEGY, "1751020158486");
				LocalStreamEnvironment env = StreamExecutionEnvironment.createLocalEnvironment(1, configuration);
				Properties properties = new Properties();
				properties.setProperty("group.id", groupId);
				FlinkHighLevelKafkaConsumer<String> consumer =
					new FlinkHighLevelKafkaConsumer<>(topic, new SimpleStringSchema(), properties);
				env.enableCheckpointing(5000);
				env.addSource(consumer).map(s -> s);
				env.getStreamGraph();
			}
		);
		assert exception.getMessage().contains("FlinkHighLevelKafkaConsumer " +
			"does not support consuming from a specific offset strategy.");
	}

	/**
	 * Verifies that a timestamp-based consume offset strategy can be applied when
	 * checkpoint requirement check is explicitly disabled.
	 *
	 * <p>This test ensures that no exception is thrown when using a timestamp strategy
	 * without enabling checkpointing.
	 */
	@Test
	public void testTimestampStrategyWithoutCheckpointCheck() {
		final String topic = "test-consume-offset-strategy-topic";
		final String groupId = "flink-test-group";
		Configuration configuration = new Configuration();
		configuration.set(KafkaOptions.ENABLE_CHECKPOINT_REQUIREMENT_FOR_OFFSET_STRATEGY, false);
		configuration.set(KafkaOptions.CONSUME_OFFSET_STRATEGY, "1751020158486");
		LocalStreamEnvironment env = StreamExecutionEnvironment.createLocalEnvironment(1, configuration);
		Properties properties = new Properties();
		properties.setProperty("group.id", groupId);
		FlinkKafkaConsumer010<String> consumer =
			new FlinkKafkaConsumer010<>(topic, new SimpleStringSchema(), properties);
		env.addSource(consumer).map(s -> s);
		env.getStreamGraph();
	}
}
