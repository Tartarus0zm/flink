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
import org.apache.flink.streaming.connectors.kafka.FlinkKafkaConsumerBase;

import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.kuaishou.consumer.KsDynamicSimpleConsumer;

import java.util.ArrayList;
import java.util.LinkedList;
import java.util.List;
import java.util.Properties;

import static org.apache.flink.util.Preconditions.checkNotNull;

/**
 * A partition discoverer that can be used to discover topics and partitions metadata from Kafka
 * brokers via the Kafka 0.10 high-level consumer API.
 */
@Internal
public class Kafka010PartitionDiscoverer extends AbstractPartitionDiscoverer {

    private KsDynamicSimpleConsumer<byte[], byte[]> dynamicConsumer;
    private final boolean enableKafkaClusterFailover;
    private final Properties kafkaProperties;

    public Kafka010PartitionDiscoverer(
            KafkaTopicsDescriptor topicsDescriptor,
            int indexOfThisSubtask,
            int numParallelSubtasks,
            Properties kafkaProperties) {

        super(topicsDescriptor, indexOfThisSubtask, numParallelSubtasks);
        this.enableKafkaClusterFailover =
                FlinkKafkaConsumerBase.isEnableKafkaClusterFailover(kafkaProperties);
        this.kafkaProperties = checkNotNull(kafkaProperties);
    }

    public Kafka010PartitionDiscoverer(
            KafkaTopicsDescriptor topicsDescriptor,
            int indexOfThisSubtask,
            int numParallelSubtasks,
            int jobIndexForSharingTopic,
            int jobNumForSharingTopic,
            Properties kafkaProperties) {

        super(
                topicsDescriptor,
                indexOfThisSubtask,
                numParallelSubtasks,
                jobIndexForSharingTopic,
                jobNumForSharingTopic,
                FlinkKafkaConsumerBase.isEnableKafkaClusterFailover(kafkaProperties));
        this.enableKafkaClusterFailover =
                FlinkKafkaConsumerBase.isEnableKafkaClusterFailover(kafkaProperties);
        this.kafkaProperties = checkNotNull(kafkaProperties);
    }

    @Override
    protected void initializeConnections() {
        ensureDynamicConsumerValid();
    }

    // Return true if dynamicConsumer is not null.
    // The dynamicConsumer may be inited later if enableKafkaClusterFailover.
    private boolean ensureDynamicConsumerValid() {
        if (dynamicConsumer != null) {
            return true;
        } else {
            try {
                this.dynamicConsumer =
                        new KsDynamicSimpleConsumer<>(
                                getKafkaProperties(),
                                getTopicsDescriptor().getFixedTopics().get(0));
                return true;
            } catch (Exception e) {
                if (enableKafkaClusterFailover) {
                    LOG.warn("Fail to construct KafkaConsumer for cluster failover.", e);
                    return false;
                } else {
                    throw e;
                }
            }
        }
    }

    @Override
    protected List<String> getAllTopics() throws WakeupException {
        if (ensureDynamicConsumerValid()) {
            // only called when topic pattern mode, so l3 client should not visit here
            try {
                return new ArrayList<>(dynamicConsumer.listTopics().keySet());
            } catch (Exception e) {
                if (enableKafkaClusterFailover) {
                    LOG.warn(
                            "Fail to get all topics. Ignore it if enableKafkaClusterFailover is true.",
                            e);
                } else {
                    throw e;
                }
            }
        }
        return new ArrayList<>();
    }

    @Override
    protected List<KafkaTopicPartition> getAllPartitionsForTopics(List<String> topics)
            throws WakeupException, RuntimeException {
        List<KafkaTopicPartition> partitions = new LinkedList<>();

        if (ensureDynamicConsumerValid()) {
            try {
                for (String topic : topics) {
                    final List<PartitionInfo> kafkaPartitions =
                            dynamicConsumer.partitionsFor(topic);

                    if (kafkaPartitions == null) {
                        throw new RuntimeException(
                                String.format(
                                        "Could not fetch partitions for %s. Make sure that the topic exists.",
                                        topic));
                    }

                    LOG.debug("Fetch all partitions {} for {}.", kafkaPartitions, topic);

                    for (PartitionInfo partitionInfo : kafkaPartitions) {
                        partitions.add(
                                new KafkaTopicPartition(
                                        partitionInfo.topic(), partitionInfo.partition()));
                    }
                }
            } catch (Exception e) {
                if (enableKafkaClusterFailover) {
                    LOG.warn(
                            "Fail to get partitions for topics {}. Ignore it if enableKafkaClusterFailover is true.",
                            String.join(", ", topics),
                            e);
                } else {
                    throw e;
                }
            }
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

    public Properties getKafkaProperties() {
        return kafkaProperties;
    }
}
