/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.flink.connector.kafka.dynamic.metadata;

import org.apache.flink.util.Preconditions;

import org.apache.kafka.clients.consumer.ConsumerConfig;

import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * A builder class to make it easier for users to construct a {@link
 * KwaiMultiClusterKafkaMetadataService}.
 *
 * <p>The following example shows the minimum setup to create a
 * KwaiMultiClusterKafkaMetadataService.
 *
 * <pre>{@code
 * KwaiMultiClusterKafkaMetadataService metaService =
 * KwaiMultiClusterKafkaMetadataService.builder()
 * .setTopicName(TOPIC_NAME)
 * .setStreamIds(MY_STREAM_ID) // this MY_STREAM_ID must same with DynamicKafkaSourceBuilder
 * .setBootstrapServers(MY_STREAM_ID, CLUSTER1, BROKER_LIST1)
 * .setBootstrapServers(MY_STREAM_ID, CLUSTER2, BROKER_LIST2)
 * .build();
 * }</pre>
 */
public class KwaiMultiClusterKafkaMetadataServiceBuilder {

    private Set<String> streamIdsSet;

    // <streamId, <kafka_cluster, consumer_properties>
    private Map<String, Map<String, Properties>> propsMap;
    // only support same name topic
    private String topicName;

    KwaiMultiClusterKafkaMetadataServiceBuilder() {
        this.streamIdsSet = new HashSet<>();
        this.propsMap = new HashMap<>();
    }

    public KwaiMultiClusterKafkaMetadataServiceBuilder setTopicName(String topicName) {
        this.topicName = topicName;
        return this;
    }

    public KwaiMultiClusterKafkaMetadataServiceBuilder setStreamIds(String... streamIds) {
        streamIdsSet.addAll(Arrays.stream(streamIds).collect(Collectors.toSet()));
        return this;
    }

    public KwaiMultiClusterKafkaMetadataServiceBuilder setBootstrapServers(
            String streamId, String kafkaCluster, String bootstrapServers) {
        if (!streamIdsSet.contains(streamId)) {
            throw new IllegalArgumentException(
                    streamId + " does not exist, you should call setStreamIds first!");
        }
        propsMap.computeIfAbsent(streamId, stream -> new HashMap<>())
                .computeIfAbsent(kafkaCluster, cluster -> new Properties())
                .put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        return this;
    }

    public KwaiMultiClusterKafkaMetadataServiceBuilder setProperty(
            String streamId, String kafkaCluster, String key, String value) {
        if (!streamIdsSet.contains(streamId)) {
            throw new IllegalArgumentException(
                    streamId + " does not exist, you should call setStreamIds first!");
        }
        propsMap.computeIfAbsent(streamId, stream -> new HashMap<>())
                .computeIfAbsent(kafkaCluster, cluster -> new Properties())
                .put(key, value);
        return this;
    }

    public KwaiMultiClusterKafkaMetadataService build() {
        sanityCheck();
        return new KwaiMultiClusterKafkaMetadataService(topicName, propsMap);
    }

    private void sanityCheck() {
        Preconditions.checkNotNull(topicName, "topic name is null.");
        Set<String> propsMapKeys = propsMap.keySet();
        Set<String> cloneStreamIdsSet = streamIdsSet.stream().collect(Collectors.toSet());
        cloneStreamIdsSet.removeAll(propsMapKeys);
        if (cloneStreamIdsSet.size() != 0) {
            throw new IllegalArgumentException(
                    cloneStreamIdsSet + " does not set kafka cluster params!");
        }
        propsMap.values()
                .forEach(
                        map -> {
                            map.forEach(
                                    (key, props) -> {
                                        if (!props.containsKey(
                                                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG)) {
                                            throw new RuntimeException(
                                                    "Kafka Cluster "
                                                            + key
                                                            + " does not contain '"
                                                            + ConsumerConfig
                                                                    .BOOTSTRAP_SERVERS_CONFIG
                                                            + "'");
                                        }
                                    });
                        });
    }
}
