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

import org.apache.flink.annotation.Internal;
import org.apache.flink.annotation.VisibleForTesting;
import org.apache.flink.api.common.ExecutionConfig;
import org.apache.flink.api.java.ClosureCleaner;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.GlobalConfiguration;
import org.apache.flink.runtime.state.FunctionInitializationContext;
import org.apache.flink.streaming.api.checkpoint.CheckpointedFunction;
import org.apache.flink.streaming.api.functions.sink.RichSinkFunction;
import org.apache.flink.streaming.connectors.kafka.partitioner.FlinkKafkaPartitioner;
import org.apache.flink.streaming.util.serialization.KeyedSerializationSchema;
import org.apache.flink.util.SerializableObject;

import org.apache.flink.shaded.guava31.com.google.common.util.concurrent.RateLimiter;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.locks.ReadWriteLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;

import static java.util.Objects.requireNonNull;

/**
 * Flink Sink to produce data into a Kafka topic.
 *
 * <p>Please note that this producer provides at-least-once reliability guarantees when checkpoints
 * are enabled and setFlushOnCheckpoint(true) is set. Otherwise, the producer doesn't provide any
 * reliability guarantees.
 *
 * @param <IN> Type of the messages to write into Kafka.
 */
@Internal
public abstract class AbstractFlinkKafkaProducerBase<IN> extends RichSinkFunction<IN>
        implements CheckpointedFunction {

    private static final Logger LOG = LoggerFactory.getLogger(AbstractFlinkKafkaProducerBase.class);

    private static final long serialVersionUID = 8421698148687954789L;

    /** Configuration key for disabling the metrics reporting. */
    public static final String KEY_DISABLE_METRICS = "flink.disable-metrics";

    /** The name of the default topic this producer is writing data to. */
    protected String defaultTopicId;

    /**
     * (Serializable) SerializationSchema for turning objects used with Flink into. byte[] for
     * Kafka.
     */
    protected final KeyedSerializationSchema<IN> schema;

    /** User-provided partitioner for assigning an object to a Kafka partition for each topic. */
    protected final FlinkKafkaPartitioner<IN> flinkKafkaPartitioner;

    /** ReadWrite lock to protect topicPartitionsMap. */
    // TODO: rwlock may be a potential performance bottleneck
    protected final ReadWriteLock rwLock = new ReentrantReadWriteLock();

    /** Partitions of each topic. key: topic */
    protected final Map<String, int[]> topicPartitionsMap;

    /** Flag indicating whether to accept failures (and log them), or to fail on failures. */
    protected boolean logFailuresOnly;

    /**
     * If true, the producer will wait until all outstanding records have been send to the broker.
     */
    protected boolean flushOnCheckpoint = true;

    // -------------------------------- Runtime fields ------------------------------------------

    /** Lock for accessing the pending records. */
    protected final SerializableObject pendingRecordsLock = new SerializableObject();

    /** Number of unacknowledged records. */
    protected long pendingRecords;

    /**
     * Configuration key to define the producer's partition discovery interval, in milliseconds. The
     * default interval to execute partition discovery is 60s. ({@code Long.MIN_VALUE} is disabled
     * ).
     */
    public static final String KEY_PARTITION_DISCOVERY_INTERVAL_MILLIS =
            "flink.partition-discovery.interval-millis";

    public static final long PARTITION_DISCOVERY_DISABLED = -1L;

    public static final long PARTITION_DISCOVERY_DEFAULT = 5 * 60 * 1000;

    /** Default value for kafka producer. */
    protected static final String RETRIES_DEFAULT_VALUE = "100";

    protected static final String RETRY_BACKOFF_MS_DEFAULT_VALUE = "500";

    protected final Configuration conf;
    protected RateLimiter rateLimiter;

    /**
     * The main constructor for creating a AbstractFlinkKafkaProducer.
     *
     * @param defaultTopicId The default topic to write data to
     * @param serializationSchema A serializable serialization schema for turning user objects into
     *     a kafka-consumable byte[] supporting key/value messages
     * @param customPartitioner A serializable partitioner for assigning messages to Kafka
     *     partitions. Passing null will use Kafka's partitioner.
     */
    public AbstractFlinkKafkaProducerBase(
            String defaultTopicId,
            KeyedSerializationSchema<IN> serializationSchema,
            FlinkKafkaPartitioner<IN> customPartitioner) {
        requireNonNull(defaultTopicId, "TopicID not set");
        requireNonNull(serializationSchema, "serializationSchema not set");

        ClosureCleaner.clean(
                customPartitioner, ExecutionConfig.ClosureCleanerLevel.RECURSIVE, true);
        ClosureCleaner.ensureSerializable(serializationSchema);

        this.defaultTopicId = defaultTopicId;
        this.schema = serializationSchema;
        this.flinkKafkaPartitioner = customPartitioner;

        this.topicPartitionsMap = new HashMap<>();
        this.conf = GlobalConfiguration.loadConfiguration();
    }

    protected void setRateLimiter(double permitsPerSecond) {
        if (permitsPerSecond < 0) {
            LOG.warn("No need to limit when permitsPerSecond is negative {}.", permitsPerSecond);
            rateLimiter = null;
        } else if (Double.compare(permitsPerSecond, 0) == 0) {
            // 0 is illegal for RateLimiter, create RateLimiter with nealy 0.
            LOG.info("Set rateLimiter to 0.000001 if permitsPerSecond is 0");
            rateLimiter = RateLimiter.create(0.000001);
        } else {
            rateLimiter = RateLimiter.create(permitsPerSecond);
        }
        LOG.info("New rateLimiter is {}", rateLimiter);
    }

    // ---------------------------------- Properties --------------------------

    /**
     * Defines whether the producer should log them. If this is set to true, then exceptions will be
     * logged, if set to false, exceptions will not be logged.
     *
     * @param logFailures The flag to indicate logging on exceptions.
     */
    public void setLogFailuresOnly(boolean logFailures) {
        this.logFailuresOnly = logFailures;
    }

    /**
     * If set to true, the Flink producer will wait for all outstanding messages in the Kafka
     * buffers to be acknowledged by the Kafka producer on a checkpoint. This way, the producer can
     * guarantee that messages in the Kafka buffers are part of the checkpoint.
     *
     * @param flush Flag indicating the flushing mode (true = flush on checkpoint)
     */
    public void setFlushOnCheckpoint(boolean flush) {
        this.flushOnCheckpoint = flush;
    }

    /** Used for testing only. */
    @VisibleForTesting
    protected <K, V> KafkaProducer<K, V> getKafkaProducer(Properties props) {
        return new KafkaProducer<>(props);
    }

    // ------------------- Logic for handling checkpoint flushing -------------------------- //

    protected void acknowledgeMessage() {
        if (flushOnCheckpoint) {
            synchronized (pendingRecordsLock) {
                pendingRecords--;
                if (pendingRecords == 0) {
                    pendingRecordsLock.notifyAll();
                }
            }
        }
    }

    // ----------------------------------- Utilities --------------------------

    /** Flush pending records. */
    protected abstract void flush();

    @Override
    public void initializeState(FunctionInitializationContext context) throws Exception {
        // nothing to do
    }

    @VisibleForTesting
    protected long numPendingRecords() {
        synchronized (pendingRecordsLock) {
            return pendingRecords;
        }
    }

    protected void producerConfigInit(Properties producerConfig) {
        // set the producer configuration properties for kafka record key value serializers.
        if (!producerConfig.containsKey(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG)) {
            producerConfig.put(
                    ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG,
                    ByteArraySerializer.class.getName());
        } else {
            LOG.warn(
                    "Overwriting the '{}' is not recommended",
                    ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG);
        }

        if (!producerConfig.containsKey(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG)) {
            producerConfig.put(
                    ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG,
                    ByteArraySerializer.class.getName());
        } else {
            LOG.warn(
                    "Overwriting the '{}' is not recommended",
                    ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG);
        }

        if (!producerConfig.containsKey(ProducerConfig.RETRIES_CONFIG)) {
            LOG.warn(
                    "Kafka Producer use default {} = {}",
                    ProducerConfig.RETRIES_CONFIG,
                    RETRIES_DEFAULT_VALUE);
            producerConfig.setProperty(ProducerConfig.RETRIES_CONFIG, RETRIES_DEFAULT_VALUE);
        }
        if (!producerConfig.containsKey(ProducerConfig.RETRY_BACKOFF_MS_CONFIG)) {
            LOG.warn(
                    "Kafka Producer use default {} = {}",
                    ProducerConfig.RETRY_BACKOFF_MS_CONFIG,
                    RETRY_BACKOFF_MS_DEFAULT_VALUE);
            producerConfig.setProperty(
                    ProducerConfig.RETRY_BACKOFF_MS_CONFIG, RETRY_BACKOFF_MS_DEFAULT_VALUE);
        }

        // eagerly ensure that bootstrap servers are set.
        if (!producerConfig.containsKey(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG)
                || producerConfig.getProperty(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG) == null
                || producerConfig.getProperty(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG).isEmpty()) {
            throw new IllegalArgumentException(
                    ProducerConfig.BOOTSTRAP_SERVERS_CONFIG
                            + " must be supplied in the producer config properties.");
        }
    }

    public void checkAndAddDefaultClientID(Properties producerConfig) {
        if (!producerConfig.containsKey(ProducerConfig.CLIENT_ID_CONFIG)
                || producerConfig.getProperty(ProducerConfig.CLIENT_ID_CONFIG).length() <= 0) {
            String defaultClientID =
                    "producer-" + Thread.currentThread().getId() + "_" + System.currentTimeMillis();
            LOG.warn(
                    "User doesn't specify client.id for producer, use defaultClientID = {}",
                    defaultClientID);
            producerConfig.setProperty(ProducerConfig.CLIENT_ID_CONFIG, defaultClientID);
        }
    }

    protected static int[] getPartitionsByTopic(
            String topic, KafkaProducer<byte[], byte[]> producer) {
        // the fetched list is immutable, so we're creating a mutable copy in order to sort it
        List<PartitionInfo> partitionsList = new ArrayList<>(producer.partitionsFor(topic));

        // sort the partitions by partition id to make sure the fetched partition list is the same
        // across subtasks
        Collections.sort(
                partitionsList,
                new Comparator<PartitionInfo>() {
                    @Override
                    public int compare(PartitionInfo o1, PartitionInfo o2) {
                        return Integer.compare(o1.partition(), o2.partition());
                    }
                });

        int[] partitions = new int[partitionsList.size()];
        for (int i = 0; i < partitions.length; i++) {
            partitions[i] = partitionsList.get(i).partition();
        }

        return partitions;
    }

    public void addTopicPartitions(String topicName, int[] partitions) {
        rwLock.writeLock().lock();
        topicPartitionsMap.put(topicName, partitions);
        rwLock.writeLock().unlock();
    }

    public void addTopicPartitions(Map<String, int[]> topics) {
        rwLock.writeLock().lock();
        for (Map.Entry<String, int[]> entry : topics.entrySet()) {
            int[] previous = topicPartitionsMap.put(entry.getKey(), entry.getValue());
            // Order is guaranteed when fetch.
            if (!Arrays.equals(previous, entry.getValue())) {
                LOG.info(
                        "For {}, new partitions are {} to replace old ones {}.",
                        entry.getKey(),
                        entry.getValue(),
                        previous);
            }
        }
        rwLock.writeLock().unlock();
    }

    public int[] getTopicPartitions(String topicName) {
        rwLock.readLock().lock();
        int[] partitions = topicPartitionsMap.get(topicName);
        rwLock.readLock().unlock();
        return partitions;
    }

    public Set<String> getTopicNames() {
        rwLock.readLock().lock();
        Set<String> topics = this.topicPartitionsMap.keySet();
        rwLock.readLock().unlock();
        return topics;
    }
}
