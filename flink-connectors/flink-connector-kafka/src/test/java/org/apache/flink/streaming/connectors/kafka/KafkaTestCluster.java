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

import org.apache.flink.core.testutils.CommonTestUtils;

import kafka.admin.AdminUtils;
import kafka.cluster.Broker;
import kafka.utils.ZkUtils;
import org.I0Itec.zkclient.ZkClient;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.network.ListenerName;
import org.apache.kafka.common.requests.MetadataResponse;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.function.Predicate;
import java.util.stream.Collectors;

import scala.collection.JavaConverters;

import static org.apache.flink.util.Preconditions.checkState;
import static org.junit.Assert.fail;

/** A kafka cluster for testing. */
public class KafkaTestCluster {
    private static final Logger LOG = LoggerFactory.getLogger(KafkaTestCluster.class);
    private static final int DEFAULT_ZOOKEEPER_TIMEOUT = 30000;
    private static final String KAFKA_TRANSACTION_STATE_TOPIC = "__transaction_state";
    private static final short KAFKA_SUPPORTED_SCHEMA_VERSION = 0;
    private static final Integer WAIT_INTERVAL = 5000;
    private final File lockFile;
    private final boolean isTransactional;
    private final ZookeeperTestServer zookeeperServer;
    private final Map<Integer, KafkaTestServer> kafkaServers;
    private volatile boolean running;
    private ZkClient zkClient;
    private String zookeeperConnectionString;

    public KafkaTestCluster(
            boolean isTransactional, int numKafkaServers, Properties kafkaServerProperties)
            throws Exception {
        this(isTransactional, numKafkaServers, kafkaServerProperties, 0);
    }

    public KafkaTestCluster(
            boolean isTransactional,
            int numKafkaServers,
            Properties kafkaServerProperties,
            int kafkaClusterIndex)
            throws Exception {

        lockFile =
                new File(
                        System.getProperty("java.io.tmpdir")
                                + "/kafka_cluster_lock"
                                + kafkaClusterIndex);

        // Use file locks to avoid port conflicts caused by running multiple Kafka clusters within
        // the same JVM process.
        synchronized (lockFile) {
            while (isLocked()) {
                LOG.info("The previous cluster is still running, please wait for a while.");
                Thread.sleep(WAIT_INTERVAL);
            }
            lock();
        }
        this.isTransactional = isTransactional;
        this.zookeeperServer = new ZookeeperTestServer();
        File kafkaHomePath = getKafkaHomePath();
        this.kafkaServers = new HashMap<>();
        for (int i = 0; i < numKafkaServers; ++i) {
            KafkaTestServer kafkaServer =
                    new KafkaTestServer(i, isTransactional, kafkaServerProperties, kafkaHomePath);
            kafkaServers.put(i, kafkaServer);
        }
        this.running = false;
    }

    public synchronized boolean isLocked() {
        LOG.debug("check lock file {},{}.", lockFile.getAbsolutePath(), lockFile.exists());
        return lockFile.exists();
    }

    public synchronized void lock() throws IOException {
        LOG.debug("create lock file {}.", lockFile.getAbsolutePath());
        lockFile.createNewFile();
    }

    public synchronized void unlock() throws IOException {
        LOG.debug("delete lock file {}.", lockFile.getAbsolutePath());
        lockFile.delete();
    }

    public static String getTransactionStateTopic() {
        return KAFKA_TRANSACTION_STATE_TOPIC;
    }

    public String getKafkaConnectionString() {
        return kafkaServers.values().stream()
                .map(KafkaTestServer::getConnectionString)
                .collect(Collectors.joining(","));
    }

    public Properties getClientProperties() {
        Properties properties = new Properties();
        properties.setProperty("bootstrap.servers", getKafkaConnectionString());
        properties.setProperty("group.id", "flink-tests");
        properties.setProperty("enable.auto.commit", "false");
        properties.setProperty("auto.offset.reset", "earliest"); // read from the beginning.
        properties.setProperty("max.partition.fetch.bytes", "256"); // make a lot of fetches
        if (isTransactional) {
            properties.setProperty("isolation.level", "read_committed");
        }
        return properties;
    }

    public synchronized void start() throws Exception {
        checkState(!running, "The kafka cluster is already running.");
        zookeeperServer.start();
        zookeeperConnectionString = zookeeperServer.getConnectionString();
        zkClient =
                new ZkClient(
                        zookeeperConnectionString,
                        DEFAULT_ZOOKEEPER_TIMEOUT,
                        DEFAULT_ZOOKEEPER_TIMEOUT,
                        new ZookeeperStringSerializer());
        for (KafkaTestServer kafkaServer : kafkaServers.values()) {
            kafkaServer.start(zookeeperConnectionString);
        }
        CommonTestUtils.waitUtil(
                () -> {
                    try {
                        List<Integer> brokerIds = getLiveBrokerIds();
                        return brokerIds.containsAll(kafkaServers.keySet());
                    } catch (Exception e) {
                        return false;
                    }
                },
                Duration.ofSeconds(120),
                Duration.ofSeconds(1),
                "The kafka servers do not start in 120s.");
        running = true;
        LOG.info("The kafka cluster successfully starts.");
    }

    public synchronized void stop() throws IOException {
        if (!running) {
            return;
        }
        LOG.info("Stopping the kafka cluster...");
        running = false;
        for (KafkaTestServer kafkaServer : kafkaServers.values()) {
            kafkaServer.stop();
        }
        kafkaServers.clear();
        if (zkClient != null) {
            zkClient.close();
        }
        if (zookeeperServer != null) {
            zookeeperServer.stop();
        }
        unlock();
    }

    public List<Integer> getLiveBrokerIds() {
        ZkUtils zkUtils = ZkUtils.apply(zkClient, false);
        List<Broker> brokers = JavaConverters.seqAsJavaList(zkUtils.getAllBrokersInCluster());
        List<Integer> brokerIds = new ArrayList<>();
        for (Broker broker : brokers) {
            brokerIds.add(broker.id());
        }
        return brokerIds;
    }

    public int getTopicPartitionLeader(String topic, int partition) throws Exception {
        int retries = 5;
        ZkUtils zkUtils = ZkUtils.apply(zkClient, false);
        MetadataResponse.PartitionMetadata partitionMetadata = null;
        do {
            if (partitionMetadata != null) {
                LOG.info("Unable to find leader, errcode {}.", partitionMetadata.error().code());
                retries--;
                if (retries <= 0) {
                    throw new IOException(
                            String.format("Cannot find the leader for topic %s.", topic));
                }
                Thread.sleep(150);
            }
            ListenerName listenerName =
                    isTransactional
                            ? ListenerName.normalised("TRANSACTIONAL")
                            : ListenerName.normalised("PLAINTEXT");
            MetadataResponse.TopicMetadata topicMetadata =
                    AdminUtils.fetchTopicMetadataFromZk(
                                    JavaConverters.asScalaSet(Collections.singleton(topic)),
                                    zkUtils,
                                    listenerName)
                            .last();
            checkState(topicMetadata.partitionMetadata().size() > partition);
            partitionMetadata = topicMetadata.partitionMetadata().get(partition);
        } while (partitionMetadata.error().code() != 0);
        return partitionMetadata.leader().id();
    }

    public void restartBroker(int brokerId) throws Exception {
        KafkaTestServer kafkaServer = kafkaServers.get(brokerId);
        if (kafkaServer == null) {
            throw new IllegalStateException("Cannot find the broker with id " + brokerId + ".");
        }
        //        kafkaServer.stop();
        kafkaServer.start(zookeeperConnectionString);
        CommonTestUtils.waitUtil(
                () -> {
                    try {
                        List<Integer> brokerIds = getLiveBrokerIds();
                        return brokerIds.contains(brokerId);
                    } catch (Exception e) {
                        LOG.warn("Could not properly obtain the brokers.", e);
                        return false;
                    }
                },
                Duration.ofSeconds(60),
                Duration.ofMillis(100),
                String.format("The paused broker-%d is not recovered within timeout", brokerId));
    }

    public void stopBroker(int brokerId) {
        KafkaTestServer kafkaServer = kafkaServers.get(brokerId);
        if (kafkaServer == null) {
            throw new IllegalStateException("Cannot find the broker with id " + brokerId + ".");
        }
        kafkaServer.stop();
    }

    public void createTopic(String topic, int numPartitions, int numReplicas) {
        createTopic(topic, numPartitions, numReplicas, new Properties());
    }

    public void createTopic(
            String topic, int numPartitions, int numReplicas, Properties properties) {
        LOG.info("Creating topic {}.", topic);
        ZkUtils zkUtils = ZkUtils.apply(zkClient, false);
        AdminUtils.createTopic(
                zkUtils,
                topic,
                numPartitions,
                numReplicas,
                properties,
                kafka.admin.RackAwareMode.Disabled$.MODULE$);
        // Validate that the topic has been created.
        final long deadline = System.currentTimeMillis() + 30000L;
        do {
            try {
                Thread.sleep(100);
            } catch (InterruptedException e) {
                // restore interrupted state
            }
            // We could use AdminUtils.topicExists(zkUtils, topic) here, but its results are
            // not always correct.
            if (AdminUtils.topicExists(zkUtils, topic)) {
                return;
            }
        } while (System.currentTimeMillis() < deadline);
        fail("Test topic could not be created");
    }

    public void addPartition(String topic, int targetPartitionNum) {
        LOG.info("Add partition for topic {} to {}", topic, targetPartitionNum);
        ZkUtils zkUtils = ZkUtils.apply(zkClient, false);
        AdminUtils.addPartitions(
                zkUtils,
                topic,
                targetPartitionNum,
                "",
                true,
                kafka.admin.RackAwareMode.Disabled$.MODULE$);

        // Validate that the partition has been added.
        final long deadline = System.currentTimeMillis() + 30000L;
        do {
            try {
                Thread.sleep(100);
            } catch (InterruptedException e) {
                // restore interrupted state
            }
            // We could use AdminUtils.topicExists(zkUtils, topic) here, but its results are
            // not always correct.
            if (AdminUtils.fetchTopicMetadataFromZk(topic, zkUtils).partitionMetadata().size()
                    == targetPartitionNum) {
                return;
            }
        } while (System.currentTimeMillis() < deadline);
        fail("Add partition failed");
    }

    public boolean topicExists(String topicName) {
        LOG.info("Check topic exists {}", topicName);
        ZkUtils zkUtils = ZkUtils.apply(zkClient, false);
        return AdminUtils.topicExists(zkUtils, topicName);
    }

    public boolean isConsumerGroupActive(String topicName) {
        LOG.info("Check topic exists {}", topicName);
        ZkUtils zkUtils = ZkUtils.apply(zkClient, false);
        return AdminUtils.isConsumerGroupActive(zkUtils, topicName);
    }

    public void deleteTopic(String topic) {
        LOG.info("Deleting topic {}.", topic);
        ZkUtils zkUtils = ZkUtils.apply(zkClient, false);
        AdminUtils.deleteTopic(zkUtils, topic);
    }

    public <K, V> List<ConsumerRecord<K, V>> getRecordsFromTopic(
            Properties properties, String topic) {
        return getRecordsFromTopicPartitions(properties, topic, p -> true);
    }

    public <K, V> List<ConsumerRecord<K, V>> getRecordsFromTopicPartitions(
            Properties properties, String topic, Predicate<Integer> partitionPredicate) {
        List<ConsumerRecord<K, V>> result = new ArrayList<>();
        try (KafkaConsumer<K, V> consumer = new KafkaConsumer<>(properties)) {
            List<PartitionInfo> partitionInfos = consumer.partitionsFor(topic);
            List<TopicPartition> topicPartitions = new ArrayList<>();
            for (PartitionInfo partitionInfo : partitionInfos) {
                if (partitionPredicate.test(partitionInfo.partition())) {
                    topicPartitions.add(partitionInfo.topicPartition());
                }
            }
            Map<TopicPartition, Long> endOffsets = consumer.endOffsets(topicPartitions);
            consumer.assign(topicPartitions);
            consumer.seekToBeginning(topicPartitions);
            while (!topicPartitions.isEmpty()) {
                for (ConsumerRecord<K, V> record : consumer.poll(1000)) {
                    result.add(record);
                }
                List<TopicPartition> finishedTopicPartitions = new ArrayList<>();
                for (TopicPartition topicPartition : topicPartitions) {
                    long position = consumer.position(topicPartition);
                    long endOffset = endOffsets.get(topicPartition);
                    if (endOffset - position <= 0) {
                        finishedTopicPartitions.add(topicPartition);
                    }
                }
                if (topicPartitions.removeAll(finishedTopicPartitions)) {
                    consumer.assign(topicPartitions);
                }
            }
            consumer.commitSync();
        }
        return Collections.unmodifiableList(result);
    }

    public List<KafkaTransactionRecord> getTransactionRecords(
            Predicate<String> transactionalIdPredicate) {
        Properties properties = getClientProperties();
        properties.put("exclude.internal.topics", "false");
        properties.put("key.deserializer", ByteArrayDeserializer.class.getName());
        properties.put("value.deserializer", ByteArrayDeserializer.class.getName());
        properties.put("enable.auto.commit", false);
        properties.put("isolation.level", "read_committed");
        Collection<ConsumerRecord<byte[], byte[]>> records =
                getRecordsFromTopic(properties, KAFKA_TRANSACTION_STATE_TOPIC);
        List<KafkaTransactionRecord> transactionRecords = new ArrayList<>();
        for (ConsumerRecord<byte[], byte[]> record : records) {
            ByteBuffer keyBuffer = ByteBuffer.wrap(record.key());
            short keyVersion = keyBuffer.getShort();
            if (keyVersion != KAFKA_SUPPORTED_SCHEMA_VERSION) {
                throw new IllegalStateException(
                        String.format(
                                "Unsupported kafka schema version, expected %s but was %s",
                                KAFKA_SUPPORTED_SCHEMA_VERSION, keyVersion));
            }
            keyBuffer.getShort();
            String transactionalId = StandardCharsets.UTF_8.decode(keyBuffer).toString();
            if (!transactionalIdPredicate.test(transactionalId)) {
                continue;
            }
            ByteBuffer valueBuffer = ByteBuffer.wrap(record.value());
            short valueVersion = valueBuffer.getShort();
            if (valueVersion != KAFKA_SUPPORTED_SCHEMA_VERSION) {
                throw new IllegalStateException(
                        String.format(
                                "Unsupported kafka schema version, expected %s but was %s",
                                KAFKA_SUPPORTED_SCHEMA_VERSION, valueVersion));
            }
            long producerId = valueBuffer.getLong();
            short epoch = valueBuffer.getShort();
            valueBuffer.getInt(); // transactionTimeout
            KafkaTransactionState state = KafkaTransactionState.fromByte(valueBuffer.get());
            KafkaTransactionRecord transactionRecord =
                    new KafkaTransactionRecord(transactionalId, producerId, epoch, state);
            transactionRecords.add(transactionRecord);
        }
        return transactionRecords;
    }

    private static File getKafkaHomePath() {
        File targetDir = new File("target");
        File[] targetFiles = targetDir.listFiles();
        if (targetFiles != null) {
            for (File targetFile : targetFiles) {
                if (targetFile.isDirectory() && targetFile.getName().startsWith("kafka_")) {
                    return targetFile;
                }
            }
        }
        throw new RuntimeException(
                String.format(
                        "Cannot find the kafka home path under %s.", targetDir.getAbsolutePath()));
    }
}
