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

package org.apache.flink.streaming.connectors.kafka.table;

import org.apache.flink.api.common.restartstrategy.RestartStrategies;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.connectors.kafka.KafkaTestCluster;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.apache.flink.test.util.AbstractTestBase;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.After;
import org.junit.Before;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Timer;
import java.util.TimerTask;

/** Base class for Kafka Table IT Cases. */
public abstract class KafkaTableTestBase extends AbstractTestBase {

    private static final Logger LOG = LoggerFactory.getLogger(KafkaTableTestBase.class);

    protected StreamExecutionEnvironment env;
    protected StreamTableEnvironment tEnv;

    // Timer for scheduling logging task if the test hangs
    private final Timer loggingTimer = new Timer("Debug Logging Timer");

    protected static KafkaTestCluster testCluster;
    private static volatile boolean clusterIsRunning = false;

    public static synchronized void startClusters(
            boolean isTransactional, int numKafkaServers, Properties kafkaServerProperties)
            throws Exception {
        while (!clusterIsRunning) {
            LOG.info("-------------------------------------------------------------------------");
            LOG.info("    Starting KafkaTestCluster ");
            LOG.info("-------------------------------------------------------------------------");
            testCluster =
                    new KafkaTestCluster(isTransactional, numKafkaServers, kafkaServerProperties);
            testCluster.start();
            clusterIsRunning = true;
        }
    }

    public static synchronized void stopClusters() throws Exception {
        if (testCluster != null) {
            testCluster.stop();
            clusterIsRunning = false;
        }
        LOG.info("-------------------------------------------------------------------------");
        LOG.info("    Shut down KafkaTestCluster ");
        LOG.info("-------------------------------------------------------------------------");
    }

    @Before
    public void setup() throws Throwable {
        startClusters(true, 1, new Properties());
        env = StreamExecutionEnvironment.getExecutionEnvironment();
        tEnv = StreamTableEnvironment.create(env);
        env.getConfig().setRestartStrategy(RestartStrategies.noRestart());

        // Probe Kafka broker status per 30 seconds
        scheduleTimeoutLogger(
                Duration.ofSeconds(30),
                () -> {
                    // List all non-internal topics
                    final Map<String, List<PartitionInfo>> topicDescriptions =
                            describeExternalTopics();
                    LOG.info("Current existing topics: {}", topicDescriptions.keySet());

                    // Log status of topics
                    logTopicPartitionStatus(topicDescriptions);
                });
    }

    @After
    public void after() throws Throwable {
        // Cancel timer for debug logging
        cancelTimeoutLogger();
        stopClusters();
    }

    public Properties getStandardProps() {
        Properties props = new Properties();
        props.putAll(testCluster.getClientProperties());
        return props;
    }

    public String getBootstrapServers() {
        return testCluster.getKafkaConnectionString();
    }

    public void createTestTopic(String topic, int numPartitions, int replicationFactor) {
        testCluster.createTopic(topic, numPartitions, replicationFactor, new Properties());
        getKafkaConsumer().getTopicMetadata(topic);
    }

    public Map<TopicPartition, OffsetAndMetadata> getConsumerOffset(String topic, String groupId) {
        KafkaConsumer consumer = getKafkaConsumer(groupId);
        List<PartitionInfo> partitionInfoList = consumer.getTopicMetadata(topic);
        Map<TopicPartition, OffsetAndMetadata> offsets = new HashMap<>();
        partitionInfoList.forEach(
                partitionInfo -> {
                    TopicPartition tp =
                            new TopicPartition(partitionInfo.topic(), partitionInfo.partition());
                    offsets.put(tp, consumer.committed(tp));
                });
        consumer.close();
        return offsets;
    }

    public void deleteTestTopic(String topic) {
        testCluster.deleteTopic(topic);
    }

    public boolean topicExists(String topic) {
        return testCluster.topicExists(topic);
    }

    public int getTopicPartitionLeader(String topic) throws Exception {
        return testCluster.getTopicPartitionLeader(topic, 0);
    }

    // ------------------------ For Debug Logging Purpose ----------------------------------

    private void scheduleTimeoutLogger(Duration period, Runnable loggingAction) {
        TimerTask timeoutLoggerTask =
                new TimerTask() {
                    @Override
                    public void run() {
                        try {
                            loggingAction.run();
                        } catch (Exception e) {
                            throw new RuntimeException("Failed to execute logging action", e);
                        }
                    }
                };
        loggingTimer.schedule(timeoutLoggerTask, 0L, period.toMillis());
    }

    private void cancelTimeoutLogger() {
        loggingTimer.cancel();
    }

    private Map<String, List<PartitionInfo>> describeExternalTopics() {
        KafkaConsumer consumer = getKafkaConsumer();
        Map<String, List<PartitionInfo>> topics = consumer.listTopics();
        consumer.close();
        return topics;
    }

    private KafkaConsumer<?, ?> getKafkaConsumer() {
        return getKafkaConsumer("flink-tests-debugging");
    }

    private KafkaConsumer<?, ?> getKafkaConsumer(String groupId) {
        final Properties properties = new Properties();
        properties.putAll(testCluster.getClientProperties());
        properties.setProperty(ConsumerConfig.GROUP_ID_CONFIG, groupId);
        properties.setProperty(
                ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG,
                StringDeserializer.class.getCanonicalName());
        properties.setProperty(
                ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG,
                StringDeserializer.class.getCanonicalName());
        return new KafkaConsumer<String, String>(properties);
    }

    private void logTopicPartitionStatus(Map<String, List<PartitionInfo>> topicDescriptions) {
        final Properties properties = getStandardProps();
        properties.setProperty(ConsumerConfig.GROUP_ID_CONFIG, "flink-tests-debugging");
        properties.setProperty(
                ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG,
                StringDeserializer.class.getCanonicalName());
        properties.setProperty(
                ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG,
                StringDeserializer.class.getCanonicalName());
        final KafkaConsumer<?, ?> consumer = new KafkaConsumer<String, String>(properties);
        List<TopicPartition> partitions = new ArrayList<>();
        topicDescriptions.forEach(
                (topic, description) ->
                        description.forEach(
                                tpInfo ->
                                        partitions.add(
                                                new TopicPartition(topic, tpInfo.partition()))));
        final Map<TopicPartition, Long> beginningOffsets = consumer.beginningOffsets(partitions);
        final Map<TopicPartition, Long> endOffsets = consumer.endOffsets(partitions);
        partitions.forEach(
                partition ->
                        LOG.info(
                                "TopicPartition \"{}\": starting offset: {}, stopping offset: {}",
                                partition,
                                beginningOffsets.get(partition),
                                endOffsets.get(partition)));
    }
}
