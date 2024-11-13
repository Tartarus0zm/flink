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

package org.apache.flink.connector.kafka.dynamic.source.metadata;

import org.apache.flink.connector.kafka.dynamic.metadata.ClusterMetadata;
import org.apache.flink.connector.kafka.dynamic.metadata.KafkaStream;
import org.apache.flink.connector.kafka.dynamic.metadata.KwaiMultiClusterKafkaMetadataService;
import org.apache.flink.connector.kafka.dynamic.metadata.KwaiMultiClusterKafkaMetadataServiceBuilder;

import org.apache.flink.shaded.guava31.com.google.common.collect.ImmutableMap;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.junit.jupiter.api.Test;

import java.util.Collections;
import java.util.Map;
import java.util.Properties;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

/** This class is for test KwaiMultiClusterKafkaMetadataService. */
public class KwaiMultiClusterKafkaMetadataServiceTest {

    private static final String TEST_STREAM_ID = "test-stream-id";
    private static final String TEST_TOPIC_NAME = "test-topic";
    private static final String TEST_CLUSTER_1 = "kafka-cluster-1";
    private static final String TEST_CLUSTER_BROKER_1 = "kafka-broker-1:9092";
    private static final String TEST_CLUSTER_2 = "kafka-cluster-2";
    private static final String TEST_CLUSTER_BROKER_2 = "kafka-broker-2:9092";

    @Test
    void testBuilder() throws Exception {
        createMetadataService().close();
    }

    @Test
    void getAllStreams() throws Exception {
        KwaiMultiClusterKafkaMetadataService metadataService = createMetadataService();
        Set<KafkaStream> allStreams = metadataService.getAllStreams();
        assertThat(allStreams).containsExactlyInAnyOrder(createKafkaStream());
        metadataService.close();
    }

    @Test
    void describeStreams() throws Exception {
        KwaiMultiClusterKafkaMetadataService metadataService = createMetadataService();
        Map<String, KafkaStream> streamMap =
                metadataService.describeStreams(Collections.singletonList(TEST_STREAM_ID));

        assertThat(streamMap)
                .containsExactlyInAnyOrderEntriesOf(
                        ImmutableMap.of(TEST_STREAM_ID, createKafkaStream()));

        assertThat(metadataService.describeStreams(Collections.singleton("unknown-stream")))
                .hasSize(0);
        metadataService.close();
    }

    private KwaiMultiClusterKafkaMetadataService createMetadataService() {
        KwaiMultiClusterKafkaMetadataServiceBuilder builder =
                KwaiMultiClusterKafkaMetadataService.builder();
        builder.setStreamIds(TEST_STREAM_ID)
                .setTopicName(TEST_TOPIC_NAME)
                .setBootstrapServers(TEST_STREAM_ID, TEST_CLUSTER_1, TEST_CLUSTER_BROKER_1)
                .setBootstrapServers(TEST_STREAM_ID, TEST_CLUSTER_2, TEST_CLUSTER_BROKER_2);
        return builder.build();
    }

    private Properties createBootstrapProperties(String brokers) {
        Properties properties = new Properties();
        properties.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, brokers);
        return properties;
    }

    private KafkaStream createKafkaStream() {
        return new KafkaStream(
                TEST_STREAM_ID,
                ImmutableMap.of(
                        TEST_CLUSTER_1,
                        new ClusterMetadata(
                                Collections.singleton(TEST_TOPIC_NAME),
                                createBootstrapProperties(TEST_CLUSTER_BROKER_1)),
                        TEST_CLUSTER_2,
                        new ClusterMetadata(
                                Collections.singleton(TEST_TOPIC_NAME),
                                createBootstrapProperties(TEST_CLUSTER_BROKER_2))));
    }
}
