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

package org.apache.flink.streaming.connectors.kafka;

import org.apache.flink.api.connector.sink2.SinkWriter;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.testutils.junit.RetryOnFailure;
import org.apache.flink.util.TestLogger;

import org.apache.flink.shaded.guava31.com.google.common.base.MoreObjects;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashSet;
import java.util.List;
import java.util.Properties;
import java.util.Set;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.Assert.fail;

/**
 * The base for Kafka tests. It brings up
 *
 * <ul>
 *   <li>A Zookeeper mini cluster.
 *   <li>Three Kafka brokers (mini clusters).
 *   <li>A Flink mini cluster.
 * </ul>
 *
 * <p>Code in this test is based on the following GitHub repository: <a
 * href="https://github.com/sakserv/hadoop-mini-clusters">
 * https://github.com/sakserv/hadoop-mini-clusters</a> (ASL licensed), as per commit
 * <i>bc6b2b2d5f6424d5f377aa6c0871e82a956462ef</i>
 */
@SuppressWarnings("serial")
@RetryOnFailure(times = 3)
public abstract class DynamicKafkaTestBase extends TestLogger {
    private static final Logger LOG = LoggerFactory.getLogger(DynamicKafkaTestBase.class);
    protected static List<KafkaTestCluster> testClusters = new ArrayList<>();
    private static volatile boolean clusterIsRunning = false;

    public static List<KafkaClusterTestEnvMetadata> kafkaClusters = new ArrayList<>();

    public static synchronized void startClusters(
            boolean isTransactional, int numKafkaCluster, Properties kafkaServerProperties)
            throws Exception {
        while (!clusterIsRunning && testClusters.size() < numKafkaCluster) {
            LOG.info("-------------------------------------------------------------------------");
            LOG.info("    Starting Kafka Test Clusters [{}]", numKafkaCluster);
            LOG.info("-------------------------------------------------------------------------");
            KafkaTestCluster testCluster =
                    new KafkaTestCluster(
                            isTransactional, 1, kafkaServerProperties, testClusters.size());
            testCluster.start();
            testClusters.add(testCluster);
            KafkaClusterTestEnvMetadata kafkaClusterTestEnvMetadata =
                    new KafkaClusterTestEnvMetadata(
                            kafkaClusters.size(),
                            testCluster,
                            testCluster.getClientProperties(),
                            testCluster.getKafkaConnectionString(),
                            testCluster.getClientProperties());
            kafkaClusters.add(kafkaClusterTestEnvMetadata);
            if (testClusters.size() == numKafkaCluster) {
                clusterIsRunning = true;
            }
        }
    }

    public static synchronized void stopClusters() throws Exception {
        if (testClusters != null) {
            for (KafkaTestCluster testCluster : testClusters) {
                testCluster.stop();
            }
            clusterIsRunning = false;
        }
        LOG.info("-------------------------------------------------------------------------");
        LOG.info("    Shut down KafkaTestCluster ");
        LOG.info("-------------------------------------------------------------------------");
    }

    // --------------------------------------------------------------------------
    // Execution utilities
    // --------------------------------------------------------------------------

    /** Serializer for TestRecord. */
    protected static class TestRecordSerializer implements KafkaRecordSerializationSchema<Integer> {
        private final String topic;

        public TestRecordSerializer(String topic) {
            this.topic = topic;
        }

        @Nullable
        @Override
        public ProducerRecord<byte[], byte[]> serialize(
                Integer element, KafkaSinkContext context, Long timestamp) {
            if (element == null) {
                return null;
            }
            byte[] bytes = ByteBuffer.allocate(4).putInt(element).array();
            return new ProducerRecord<>(topic, bytes);
        }
    }

    /** SinkWriter Context for test. */
    public static class TestSinkWriterContext implements SinkWriter.Context {
        @Override
        public long currentWatermark() {
            return 0;
        }

        @Override
        public Long timestamp() {
            return null;
        }
    }

    protected void assertAtLeastOnceForTopic(
            Properties properties,
            String topic,
            int partition,
            Set<Integer> expectedElements,
            long timeout) {
        Set<Integer> actualElements = new HashSet<>();
        Properties consumerProperties = new Properties();
        consumerProperties.putAll(properties);
        consumerProperties.put(
                "key.deserializer", "org.apache.kafka.common.serialization.IntegerDeserializer");
        consumerProperties.put(
                "value.deserializer", "org.apache.kafka.common.serialization.IntegerDeserializer");
        // We need to set these two properties so that they are lower than request.timeout.ms.
        // This is required for some old KafkaConsumer versions.
        consumerProperties.put("session.timeout.ms", "2000");
        consumerProperties.put("heartbeat.interval.ms", "500");
        long startMillis = System.currentTimeMillis();
        while (System.currentTimeMillis() < startMillis + timeout) {
            Collection<ConsumerRecord<Integer, Integer>> records =
                    testClusters
                            .get(0)
                            .getRecordsFromTopicPartitions(
                                    consumerProperties, topic, p -> p == partition);
            for (ConsumerRecord<Integer, Integer> record : records) {
                actualElements.add(record.value());
            }
            if (actualElements.containsAll(expectedElements)) {
                return;
            }
        }
        fail(
                String.format(
                        "Expected to contain %s, but was %s",
                        formatElements(expectedElements), formatElements(actualElements)));
    }

    protected void assertExactlyOnceForTopic(
            Properties properties,
            String topic,
            int partition,
            List<Integer> expectedElements,
            long timeout) {
        List<Integer> actualElements = new ArrayList<>();
        Properties consumerProperties = new Properties();
        consumerProperties.putAll(properties);
        consumerProperties.put(
                "key.deserializer", "org.apache.kafka.common.serialization.IntegerDeserializer");
        consumerProperties.put(
                "value.deserializer", "org.apache.kafka.common.serialization.IntegerDeserializer");
        consumerProperties.put("isolation.level", "read_committed");
        long startMillis = System.currentTimeMillis();
        while (System.currentTimeMillis() < startMillis + timeout) {
            Collection<ConsumerRecord<Integer, Integer>> records =
                    testClusters
                            .get(0)
                            .getRecordsFromTopicPartitions(
                                    consumerProperties, topic, p -> p == partition);
            for (ConsumerRecord<Integer, Integer> record : records) {
                actualElements.add(record.value());
            }
            // succeed if we got all expected elements
            if (actualElements.equals(expectedElements)) {
                return;
            }
            // fail early if we already have too many elements
            if (actualElements.size() > expectedElements.size()) {
                break;
            }
        }
        fail(
                String.format(
                        "Expected to be %s, but was: %s",
                        formatElements(expectedElements), formatElements(actualElements)));
    }

    protected void assertNumTransactions(
            String transactionalIdPrefix, int numExpectedTransactions) {
        List<KafkaTransactionRecord> transactionRecords =
                testClusters
                        .get(0)
                        .getTransactionRecords(id -> id.startsWith(transactionalIdPrefix));
        Set<String> transactionalIds =
                transactionRecords.stream()
                        .map(KafkaTransactionRecord::getTransactionalId)
                        .collect(Collectors.toSet());
        assertThat(transactionalIds).hasSize(numExpectedTransactions);
    }

    protected void assertNumRecords(Properties properties, String topic, int numExpectedRecords) {
        List<ConsumerRecord<Object, Object>> records =
                testClusters.get(0).getRecordsFromTopic(properties, topic);
        assertThat(records).hasSize(numExpectedRecords);
    }

    private static String formatElements(Collection<Integer> elements) {
        if (elements.size() > 50) {
            return String.format("number of elements: <%s>", elements.size());
        } else {
            return String.format("elements: <%s>", elements);
        }
    }

    /** Metadata generated by this test utility. */
    public static class KafkaClusterTestEnvMetadata {

        private final String kafkaClusterId;
        private final KafkaTestCluster kafkaTestCluster;
        private final Properties standardProperties;
        private final String brokerConnectionStrings;
        private final Properties secureProperties;

        private KafkaClusterTestEnvMetadata(
                int kafkaClusterIdx,
                KafkaTestCluster kafkaTestCluster,
                Properties standardProperties,
                String brokerConnectionStrings,
                Properties secureProperties) {
            this.kafkaClusterId = "kafka-cluster-" + kafkaClusterIdx;
            this.kafkaTestCluster = kafkaTestCluster;
            this.standardProperties = standardProperties;
            this.brokerConnectionStrings = brokerConnectionStrings;
            this.secureProperties = secureProperties;
        }

        public String getKafkaClusterId() {
            return kafkaClusterId;
        }

        public KafkaTestCluster getKafkaTestCluster() {
            return kafkaTestCluster;
        }

        public Properties getStandardProperties() {
            return standardProperties;
        }

        public String getBrokerConnectionStrings() {
            return brokerConnectionStrings;
        }

        public Properties getSecureProperties() {
            return secureProperties;
        }

        @Override
        public String toString() {
            return MoreObjects.toStringHelper(this)
                    .add("kafkaClusterId", kafkaClusterId)
                    .add("KafkaTestCluster", kafkaTestCluster)
                    .add("standardProperties", standardProperties)
                    .add("brokerConnectionStrings", brokerConnectionStrings)
                    .add("secureProperties", secureProperties)
                    .toString();
        }
    }
}
