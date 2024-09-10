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

package org.apache.flink.metrics.kafka.gateway;

import org.apache.flink.api.common.JobID;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.metrics.Gauge;
import org.apache.flink.metrics.Meter;
import org.apache.flink.metrics.MetricGroup;
import org.apache.flink.metrics.SimpleCounter;
import org.apache.flink.metrics.groups.OperatorMetricGroup;
import org.apache.flink.metrics.kafka.gateway.info.MetricDimensionType;
import org.apache.flink.metrics.kafka.gateway.info.MetricInfo;
import org.apache.flink.metrics.kafka.gateway.info.dimension.BaseDimension;
import org.apache.flink.metrics.kafka.gateway.info.dimension.TaskManagerJobDimension;
import org.apache.flink.metrics.kafka.gateway.proto.KafkaMessageAggProto;
import org.apache.flink.metrics.reporter.MetricReporter;
import org.apache.flink.runtime.clusterframework.types.ResourceID;
import org.apache.flink.runtime.executiongraph.ExecutionGraphTestUtils;
import org.apache.flink.runtime.jobgraph.JobVertexID;
import org.apache.flink.runtime.metrics.DescriptiveStatisticsHistogram;
import org.apache.flink.runtime.metrics.MetricRegistryConfiguration;
import org.apache.flink.runtime.metrics.MetricRegistryImpl;
import org.apache.flink.runtime.metrics.ReporterSetup;
import org.apache.flink.runtime.metrics.groups.TaskManagerJobMetricGroup;
import org.apache.flink.runtime.metrics.groups.TaskManagerMetricGroup;
import org.apache.flink.runtime.metrics.groups.TaskMetricGroup;
import org.apache.flink.runtime.metrics.scope.ScopeFormat;

import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.core.JsonProcessingException;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.JsonNode;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.PropertyNamingStrategy;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.SerializationFeature;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.node.ObjectNode;

import com.google.protobuf.ByteString;
import com.google.protobuf.InvalidProtocolBufferException;
import org.junit.BeforeClass;
import org.junit.Ignore;
import org.junit.Test;

import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/** This is test for kafka gateway reporter. */
public class KafkaGatewayTest {
    private static ObjectMapper objectMapper;
    private static BaseDimension baseDimension;

    @BeforeClass
    public static void init() {
        objectMapper =
                new ObjectMapper()
                        .disable(SerializationFeature.FAIL_ON_EMPTY_BEANS)
                        .disable(SerializationFeature.FAIL_ON_UNWRAPPED_TYPE_IDENTIFIERS)
                        .setPropertyNamingStrategy(PropertyNamingStrategy.LOWER_CAMEL_CASE);
        baseDimension = KafkaGatewayReporter.initBaseDimension();
    }

    @Test
    public void testProto() throws JsonProcessingException, InvalidProtocolBufferException {
        ObjectNode root = objectMapper.createObjectNode();
        ObjectNode child = objectMapper.createObjectNode();
        root.put("k1", "v1");
        child.put("k2", 2L);
        child.put("k3", false);
        root.put("child1", child);
        String json = objectMapper.writeValueAsString(root);

        KafkaMessageAggProto.KafkaMessageAgg.Builder builder =
                KafkaMessageAggProto.KafkaMessageAgg.newBuilder();

        KafkaMessageAggProto.KafkaMessageAgg kafkaMessageAgg =
                builder.addMessages(ByteString.copyFromUtf8(json)).build();

        assertEquals(
                json,
                KafkaMessageAggProto.KafkaMessageAgg.parseFrom(kafkaMessageAgg.toByteArray())
                        .getMessages(0)
                        .toStringUtf8());
    }

    @Ignore
    @Test
    /**
     * This method is used to quickly test the connectivity of kafka gateway, It is necessary to
     * ensure that has connected to the Kuaishou office network.
     */
    public void testClient() {
        System.out.println("in KafkaGatewayTest testClient");
        KafkaGatewayClient client =
                new KafkaGatewayClient(
                        "gzip",
                        "flink-k8s-test",
                        "http://kafka-gateway.internal",
                        "/forward",
                        5000,
                        5000);
        try {
            String topicName = "flink_test_2022_spring";
            MetricInfo metricInfo = new MetricInfo();
            ObjectNode root = metricInfo.getObjectNode();
            root.put("job_id", "test");
            root.put("time", System.currentTimeMillis());
            String s2 =
                    "{\"dimension_type\":\"OPERATOR\","
                            + "\"dimension_info\":{\"appName\":null,\"appId\":null,\"queue\":null,\"cluster\":null,\"containerId\":null,\"hostname\":null,\"host\":\"my-host1\",\"tm_id\":\"my-tm1\",\"role\":\"taskmanager\",\"job_id\":\"743cf68b30fb9819058c6920b754c4ce\",\"job_name\":\"my-job1\",\"task_name\":\"my-task1\",\"task_id\":\"ffe03cf37a9476a6d3ecc92406d12bd0\",\"subtask_index\":\"0\",\"operator_name\":\"my-operator1\",\"operator_id\":\"65d1e3778df0bc7f9595b1481cc274aa\"},\"metric_info\":{\"numRecordsOut\":0,\"timestampTag.my-count1\":0,\"numRecordsIn\":0,\"operatorCheckpointSyncDurationMillis\":0,\"timestampTag.my-gauge1\":{\"p0.1\":0.1,\"p1\":1.0,\"min\":0.0,\"p99.9\":99.9},\"rawCheckpointSyncDurationMillis\":0,\"keyedCheckpointSyncDurationMillis\":0,\"numRecordsOutPerSecond\":0.0,\"numRecordsInPerSecond\":0.0,\"timestampTag.my-histogram1\":{\"p99\":10.0,\"avg\":10.0,\"min\":10.0,\"max\":10.0,\"count\":1.0,\"p50\":10.0,\"p999\":10.0,\"stddev\":0.0,\"p95\":10.0,\"p98\":10.0,\"p75\":10.0}},"
                            + "\"timestamp\":1689061990002}\n";
            String json = metricInfo.getJsonString(root);
            root.put("time2", System.currentTimeMillis());
            String json2 = metricInfo.getJsonString(root);
            Boolean result = client.send(Arrays.asList(new String[] {json, json2, s2}), topicName);
            assertTrue(result);
        } catch (Exception e) {
            e.printStackTrace();
        }
    }

    private Configuration getKafkaGateConfig() {
        Configuration configuration = new Configuration();
        configuration.setString(
                "metrics.reporter.kafka-gateway.class",
                "org.apache.flink.metrics.kafkagateway.KafkaGatewayReporter");
        configuration.setString("metrics.reporter.kafka-gateway.uri", "/forward");
        configuration.setString(
                "metrics.reporter.kafka-gateway.url", "http://kafka-gateway.internal");
        configuration.setString(
                "metrics.reporter.kafka-gateway.client-identity", "flink-kafka-gateway");
        configuration.setString("metrics.reporter.kafka-gateway.topic", "flink_test_2022_spring");
        configuration.setInteger("metrics.reporter.kafka-gateway.connect-timeout-ms", 5000);
        configuration.setInteger("metrics.reporter.kafka-gateway.read-timeout-ms", 10000);
        configuration.setInteger("metrics.reporter.kafka-gateway.interval-ms", 30000);
        return configuration;
    }

    @Test
    public void testBaseDimension() {
        HashMap<String, String> groupVariables = new HashMap<>();
        groupVariables.put(ScopeFormat.asVariable("job_id"), "job_id_1");
        groupVariables.put(ScopeFormat.asVariable("job_name"), "job_name_1");

        HashMap<String, String> groupVariables2 = new HashMap<>();
        groupVariables2.put(ScopeFormat.asVariable("job_id"), "job_id_1");
        groupVariables.put(ScopeFormat.asVariable("job_name"), "job_name_1");
        groupVariables2.put(ScopeFormat.asVariable("tm_id"), "tm_id_1");
        groupVariables2.put(ScopeFormat.asVariable("host"), "host2");

        TaskManagerJobDimension dimension1 =
                new TaskManagerJobDimension(groupVariables, baseDimension);

        TaskManagerJobDimension dimension2 =
                new TaskManagerJobDimension(groupVariables2, baseDimension);

        ConcurrentHashMap<BaseDimension, String> dimensionStringHashMap = new ConcurrentHashMap<>();
        dimensionStringHashMap.put(dimension1, "s1");
        assertEquals(dimensionStringHashMap.get(dimension2), null);

        assertTrue(!dimension1.equals(dimension2));
        assertTrue(dimension1.hashCode() != dimension2.hashCode());
    }

    @Test
    public void testReporter() {
        Configuration configuration = getKafkaGateConfig();
        List<ReporterSetup> reporterSetupList =
                ReporterSetup.fromConfiguration(configuration, null);
        assertEquals(reporterSetupList.size(), 1);
        MetricRegistryImpl registry =
                new MetricRegistryImpl(
                        MetricRegistryConfiguration.fromConfiguration(configuration, 10485760),
                        reporterSetupList);
        List<MetricReporter> reporters = registry.getReporters();
        assertEquals(reporters.size(), 1);

        MetricReporter reporter = reporters.get(0);
        assertTrue(reporter instanceof KafkaGatewayReporter);
        KafkaGatewayReporter kafkaGatewayReporter = (KafkaGatewayReporter) reporter;
        assertTrue(kafkaGatewayReporter.getInterval() == 60000);

        TaskManagerMetricGroup taskManagerMetricGroup =
                TaskManagerMetricGroup.createTaskManagerMetricGroup(
                        registry, "my,host1", new ResourceID("my,tm1"));
        MetricGroup group1 = taskManagerMetricGroup.addGroup("my group1");
        group1.meter("my meter1", new MyMeter());
        TaskManagerJobMetricGroup taskManagerJobMetricGroup =
                new TaskManagerJobMetricGroup(
                        registry, taskManagerMetricGroup, new JobID(), "my job1");
        TaskMetricGroup taskMetricGroup =
                taskManagerJobMetricGroup.addTask(
                        ExecutionGraphTestUtils.createExecutionAttemptId(new JobVertexID(), 0, 1),
                        "my-task1");
        OperatorMetricGroup operatorMetricGroup = taskMetricGroup.getOrAddOperator("my-operator1");
        MetricGroup group2 = operatorMetricGroup.addGroup("timestampTag");
        group2.gauge("my-gauge1", new MyMapGauge());
        DescriptiveStatisticsHistogram histogram = new DescriptiveStatisticsHistogram(2);
        histogram.update(10);
        group2.histogram("my-histogram1", histogram);
        group2.counter("my-count1", new SimpleCounter());

        Map<MetricDimensionType, Map<BaseDimension, MetricInfo>> metricInfoMap =
                kafkaGatewayReporter.getMetricInfoMap();
        assertTrue(metricInfoMap.size() == 3);
        assertTrue(metricInfoMap.get(MetricDimensionType.TASK_MANAGER).size() == 1);
        assertTrue(metricInfoMap.get(MetricDimensionType.OPERATOR).size() == 1);
        metricInfoMap
                .get(MetricDimensionType.TASK_MANAGER)
                .forEach(
                        (key, value) -> {
                            try {
                                String jsonStr =
                                        value.getMetricInfoJson(
                                                MetricDimensionType.TASK_MANAGER,
                                                key,
                                                System.currentTimeMillis());
                                JsonNode jsonNode = objectMapper.readTree(jsonStr);
                                assertEquals(
                                        jsonNode.get("dimension_type").asText(),
                                        MetricDimensionType.TASK_MANAGER.toString());
                                assertTrue(
                                        jsonNode.get("metric_info")
                                                        .get("my_group1.my_meter1")
                                                        .asDouble()
                                                == 1D);
                                assertEquals(
                                        jsonNode.get("dimension_info").get("tmId").asText(),
                                        "my-tm1");
                            } catch (JsonProcessingException e) {
                                e.printStackTrace();
                            }
                        });

        metricInfoMap
                .get(MetricDimensionType.OPERATOR)
                .forEach(
                        (key, value) -> {
                            try {
                                String jsonStr =
                                        value.getMetricInfoJson(
                                                MetricDimensionType.OPERATOR,
                                                key,
                                                System.currentTimeMillis());
                                JsonNode jsonNode = objectMapper.readTree(jsonStr);
                                assertEquals(
                                        jsonNode.get("dimension_type").asText(),
                                        MetricDimensionType.OPERATOR.toString());
                                assertTrue(
                                        jsonNode.get("metric_info")
                                                        .get("timestampTag.my-histogram1")
                                                        .get("p99")
                                                        .asDouble()
                                                == 10D);
                                assertEquals(
                                        jsonNode.get("dimension_info").get("operatorName").asText(),
                                        "my-operator1");
                            } catch (JsonProcessingException e) {
                                e.printStackTrace();
                            }
                        });
    }

    private class MyMeter implements Meter {

        @Override
        public void markEvent() {}

        @Override
        public void markEvent(long n) {}

        @Override
        public double getRate() {
            return 1D;
        }

        @Override
        public long getCount() {
            return 1L;
        }
    }

    private class MyMapGauge implements Gauge<HashMap<String, Double>> {
        private HashMap<String, Double> map;

        public MyMapGauge() {
            map = new HashMap<>();
            map.put("min", 0D);
            map.put("p0.1", 0.1D);
            map.put("p1", 1D);
            map.put("p99.9", 99.9D);
        }

        @Override
        public HashMap<String, Double> getValue() {
            return map;
        }
    }
}
