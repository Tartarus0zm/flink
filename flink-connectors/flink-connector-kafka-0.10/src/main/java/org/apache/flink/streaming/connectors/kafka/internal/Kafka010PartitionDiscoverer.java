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

package org.apache.flink.streaming.connectors.kafka.internal;

import org.apache.flink.annotation.Internal;
import org.apache.flink.streaming.connectors.kafka.internals.KafkaTopicPartition;
import org.apache.flink.streaming.connectors.kafka.internals.KafkaTopicsDescriptor;

import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.kuaishou.consumer.KsDynamicSimpleConsumer;

import java.util.ArrayList;
import java.util.LinkedList;
import java.util.List;
import java.util.Properties;

/**
 * A partition discoverer that can be used to discover topics and partitions metadata
 * from Kafka brokers via the Kafka 0.10 high-level consumer API.
 */
@Internal
public class Kafka010PartitionDiscoverer extends Kafka09PartitionDiscoverer {

	private  KsDynamicSimpleConsumer<byte[], byte[]> dynamicConsumer;

	public Kafka010PartitionDiscoverer(
		KafkaTopicsDescriptor topicsDescriptor,
		int indexOfThisSubtask,
		int numParallelSubtasks,
		int jobIndexForSharingTopic,
		int jobNumForSharingTopic,
		Properties kafkaProperties) {

		super(topicsDescriptor, indexOfThisSubtask, numParallelSubtasks, jobIndexForSharingTopic, jobNumForSharingTopic,
			kafkaProperties);
	}

	@Override
	protected void initializeConnections() {
		this.dynamicConsumer = new KsDynamicSimpleConsumer<>(getKafkaProperties(), getTopicsDescriptor().getFixedTopics().get(0));
	}

	@Override
	protected List<String> getAllTopics() throws WakeupException {
		//only called when topic pattern mode, so l3 client should not visit here
		try {
			return new ArrayList<>(dynamicConsumer.listTopics().keySet());
		} catch (org.apache.kafka.common.errors.WakeupException e) {
			// rethrow our own wakeup exception
			throw new WakeupException();
		}
	}

	@Override
	protected List<KafkaTopicPartition> getAllPartitionsForTopics(List<String> topics) throws WakeupException, RuntimeException {
		List<KafkaTopicPartition> partitions = new LinkedList<>();

		try {
			for (String topic : topics) {
				final List<PartitionInfo> kafkaPartitions = dynamicConsumer.partitionsFor(topic);

				if (kafkaPartitions == null) {
					throw new RuntimeException(String.format("Could not fetch partitions for %s. Make sure that the topic exists.", topic));
				}

				LOG.debug("Fetch all partitions {} for {}.", kafkaPartitions, topic);

				for (PartitionInfo partitionInfo : kafkaPartitions) {
					partitions.add(new KafkaTopicPartition(partitionInfo.topic(), partitionInfo.partition()));
				}
			}
		} catch (org.apache.kafka.common.errors.WakeupException e) {
			// rethrow our own wakeup exception
			throw new WakeupException();
		}

		return partitions;
	}

	@Override
	protected void wakeupConnections() {
		if (this.dynamicConsumer != null) {
			this.dynamicConsumer.wakeup();
		}
	}

	@Override
	protected void closeConnections() throws Exception {
		if (this.dynamicConsumer != null) {
			this.dynamicConsumer.close();

			// de-reference the consumer to avoid closing multiple times
			this.dynamicConsumer = null;
		}
	}
}
