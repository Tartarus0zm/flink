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

package org.apache.flink.table;

import org.apache.flink.configuration.KwaiOptions;
import org.apache.flink.runtime.jobgraph.JobGraph;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.sink.DiscardingSink;
import org.apache.flink.streaming.api.graph.StreamGraph;
import org.apache.flink.streaming.api.graph.StreamNode;
import org.apache.flink.streaming.api.operators.ChainingStrategy;
import org.apache.flink.streaming.connectors.kafka.table.KafkaConnectorOptions;
import org.apache.flink.streaming.connectors.kafka.table.KafkaDynamicTableFactory;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.apache.flink.table.data.RowData;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

/** IT case for Kafka source chain options. */
class KafkaSourceChainITCase {

    static Stream<Arguments> parameters() {
        return Stream.of(
                Arguments.of(true, true),
                Arguments.of(true, false),
                Arguments.of(false, true),
                Arguments.of(false, false));
    }

    @ParameterizedTest(name = "disableChaining={0}, legacySource={1}")
    @MethodSource("parameters")
    void testKafkaSourceChain(boolean disableChaining, boolean legacySource) {
        final String createTable =
                String.format(
                        "CREATE TABLE kafka (\n"
                                + "  `user_id` INT,\n"
                                + "  `item_id` INT,\n"
                                + "  `behavior` STRING\n"
                                + ") WITH (\n"
                                + "  'connector' = '%s',\n"
                                + "  'scan.source.type' = '%s',\n"
                                + "  'topic' = 'test_topic',\n"
                                + "  '"
                                + KwaiOptions.KWAI_KAFKA_SOURCE_OPERATOR_DISABLE_CHAINING.key()
                                + "' = '%s',\n"
                                + " 'format' = '%s',\n"
                                + "  'properties.bootstrap.servers' = 'test',\n"
                                + "  'properties.group.id' = 'flink-000',\n"
                                + "  'scan.startup.mode' = 'earliest-offset',\n"
                                + "  'scan.bounded.mode' = 'specific-offsets',\n"
                                + "  'scan.bounded.specific-offsets' = 'partition:0,offset:2'\n"
                                + ")\n",
                        KafkaDynamicTableFactory.IDENTIFIER,
                        legacySource
                                ? KafkaConnectorOptions.ScanSourceType.LEGACY_HIGH_LEVEL
                                : KafkaConnectorOptions.ScanSourceType.KAFKA,
                        disableChaining,
                        "json");

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        StreamTableEnvironment tEnv = StreamTableEnvironment.create(env);
        tEnv.executeSql(createTable);

        String query = "SELECT * FROM kafka";
        DataStream<RowData> result = tEnv.toAppendStream(tEnv.sqlQuery(query), RowData.class);
        result.addSink(new DiscardingSink<>());

        StreamGraph streamGraph = env.getStreamGraph();
        JobGraph jobGraph = streamGraph.getJobGraph();

        assertThat(streamGraph.getSourceIDs()).hasSize(1);
        StreamNode source = streamGraph.getStreamNode(streamGraph.getSourceIDs().iterator().next());
        if (disableChaining) {
            assertThat(source.getOperatorFactory().getChainingStrategy())
                    .isEqualTo(ChainingStrategy.NEVER);
            assertThat(jobGraph.getVertices()).hasSize(2);
        } else {
            assertThat(source.getOperatorFactory().getChainingStrategy())
                    .isNotEqualTo(ChainingStrategy.NEVER);
            assertThat(jobGraph.getVertices()).hasSize(1);
        }
    }
}
