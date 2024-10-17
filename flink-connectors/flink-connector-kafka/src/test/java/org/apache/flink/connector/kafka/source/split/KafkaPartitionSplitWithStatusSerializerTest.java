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

package org.apache.flink.connector.kafka.source.split;

import org.apache.flink.api.connector.source.SplitsAssignment;

import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.util.HashMap;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/** Tests for {@link KafkaPartitionSplitWithStatusSerializerTest}. */
public class KafkaPartitionSplitWithStatusSerializerTest {

    @Test
    public void testSerializer() throws IOException {
        String topic = "topic";
        TopicPartition topicPartition1 = new TopicPartition(topic, 1);
        TopicPartition topicPartition2 = new TopicPartition(topic, 2);

        Map<String, SplitsAssignment.SplitAssignmentStatus> splitWithStatus = new HashMap<>();

        splitWithStatus.put(
                topicPartition1.toString(), SplitsAssignment.SplitAssignmentStatus.FINISHED);
        splitWithStatus.put(
                topicPartition2.toString(), SplitsAssignment.SplitAssignmentStatus.ASSIGNED);

        KafkaPartitionSplitWithStatusSerializer splitWithStatusSerializer =
                new KafkaPartitionSplitWithStatusSerializer();
        byte[] serialize = splitWithStatusSerializer.serialize(splitWithStatus);
        Map<String, SplitsAssignment.SplitAssignmentStatus> deserializeSplitWithStatus =
                splitWithStatusSerializer.deserialize(
                        splitWithStatusSerializer.getVersion(), serialize);
        assertThat(deserializeSplitWithStatus).containsExactlyInAnyOrderEntriesOf(splitWithStatus);
    }
}
