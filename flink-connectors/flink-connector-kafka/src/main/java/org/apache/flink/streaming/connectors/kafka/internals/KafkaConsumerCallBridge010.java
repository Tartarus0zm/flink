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

package org.apache.flink.streaming.connectors.kafka.internals;

import org.apache.flink.annotation.Internal;
import org.apache.flink.runtime.metrics.RecordLatency;

import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;

import java.util.Collections;
import java.util.List;
import java.util.Optional;

/**
 * The ConsumerCallBridge simply calls the {@link KafkaConsumer#assign(java.util.Collection)}
 * method.
 *
 * <p>This indirection is necessary, because Kafka broke binary compatibility between 0.9 and 0.10,
 * changing {@code assign(List)} to {@code assign(Collection)}.
 *
 * <p>Because of that, we need two versions whose compiled code goes against different method
 * signatures.
 */
@Internal
public class KafkaConsumerCallBridge010 {
    public void assignPartitions(KafkaConsumer<?, ?> consumer, List<TopicPartition> topicPartitions)
            throws Exception {
        consumer.assign(topicPartitions);
    }

    public void seekPartitionToBeginning(KafkaConsumer<?, ?> consumer, TopicPartition partition) {
        consumer.seekToBeginning(Collections.singletonList(partition));
    }

    public void seekPartitionToEnd(KafkaConsumer<?, ?> consumer, TopicPartition partition) {
        consumer.seekToEnd(Collections.singletonList(partition));
    }

    public void getTopicMetadata(KafkaConsumer<?, ?> consumer, String topic) {
        consumer.getTopicMetadata(topic);
    }

    public ConsumerRecords<byte[], byte[]> pollRecords(
            KafkaConsumer<?, ?> consumer,
            long pollTimeout,
            RecordLatency kafkaPollCostFetchedRecords1,
            RecordLatency kafkaPollCostFetchedRecords2,
            RecordLatency kafkaPollCostCoordinatorPoll,
            RecordLatency kafkaPollCostSendFetches) {
        ConsumerRecords<byte[], byte[]> records =
                (ConsumerRecords<byte[], byte[]>) consumer.pollWithCostInfo(pollTimeout);
        Optional.ofNullable(records.getTimeCostMap())
                .ifPresent(
                        map ->
                                map.forEach(
                                        (item, cost) -> {
                                            if (item != null && cost != null) {
                                                switch (item) {
                                                    case fetcher_fetchedRecords1:
                                                        kafkaPollCostFetchedRecords1.update(cost);
                                                        break;
                                                    case fetcher_fetchedRecords2:
                                                        kafkaPollCostFetchedRecords2.update(cost);
                                                        break;
                                                    case coordinator_poll:
                                                        kafkaPollCostCoordinatorPoll.update(cost);
                                                        break;
                                                    case fetcher_sendFetches:
                                                        kafkaPollCostSendFetches.update(cost);
                                                        break;
                                                }
                                            }
                                        }));
        return records;
    }
}
