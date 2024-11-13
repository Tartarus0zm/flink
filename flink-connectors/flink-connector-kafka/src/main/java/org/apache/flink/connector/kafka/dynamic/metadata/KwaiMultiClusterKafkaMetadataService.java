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

import org.apache.flink.shaded.guava31.com.google.common.collect.ImmutableMap;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Properties;
import java.util.Set;

/** This class is for kwai kafka multi-cluster. */
public class KwaiMultiClusterKafkaMetadataService implements KafkaMetadataService {

    private static final Logger LOG =
            LoggerFactory.getLogger(KwaiMultiClusterKafkaMetadataService.class);

    private final String topicName;
    // <streamId, <kafka_cluster, consumer_properties>
    private final Map<String, Map<String, Properties>> propsMap;

    // current metadata should be accessed from #getAllStreams()
    private transient Set<KafkaStream> streamMetadata;
    private transient Set<String> clusters;

    KwaiMultiClusterKafkaMetadataService(
            String topicName, Map<String, Map<String, Properties>> propsMap) {
        this.topicName = topicName;
        this.propsMap = propsMap;
    }

    public static KwaiMultiClusterKafkaMetadataServiceBuilder builder() {
        return new KwaiMultiClusterKafkaMetadataServiceBuilder();
    }

    @Override
    public Set<KafkaStream> getAllStreams() {
        if (streamMetadata == null) {
            streamMetadata = createStreamMetadata();
        }
        return streamMetadata;
    }

    @Override
    public Map<String, KafkaStream> describeStreams(Collection<String> streamIds) {
        ImmutableMap.Builder<String, KafkaStream> builder = ImmutableMap.builder();
        Set<KafkaStream> streams = getAllStreams();
        for (KafkaStream stream : streams) {
            if (streamIds.contains(stream.getStreamId())) {
                builder.put(stream.getStreamId(), stream);
            }
        }
        return builder.build();
    }

    private Set<KafkaStream> createStreamMetadata() {
        Set<KafkaStream> kafkaStreams = new HashSet<>();
        Set<String> topicSet = new HashSet<>();
        topicSet.add(topicName);
        clusters = new HashSet<>();
        for (Map.Entry<String, Map<String, Properties>> streamEntry : propsMap.entrySet()) {
            String streamId = streamEntry.getKey();
            Map<String, ClusterMetadata> clusterMetadataMap = new HashMap<>();
            for (Map.Entry<String, Properties> clusterEntry : streamEntry.getValue().entrySet()) {
                clusterMetadataMap.put(
                        clusterEntry.getKey(),
                        new ClusterMetadata(
                                Collections.unmodifiableSet(topicSet), clusterEntry.getValue()));
                clusters.add(clusterEntry.getKey());
            }
            kafkaStreams.add(new KafkaStream(streamId, clusterMetadataMap));
        }
        LOG.info("All kafka stream is {}", kafkaStreams);
        return kafkaStreams;
    }

    @Override
    public boolean isClusterActive(String kafkaClusterId) {
        if (clusters.contains(kafkaClusterId)) {
            return true;
        }
        return false;
    }

    @Override
    public void close() throws Exception {
        // ignore
    }
}
