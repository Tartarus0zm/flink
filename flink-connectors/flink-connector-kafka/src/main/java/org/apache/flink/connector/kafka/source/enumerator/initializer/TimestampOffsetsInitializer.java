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

package org.apache.flink.connector.kafka.source.enumerator.initializer;

import org.apache.flink.configuration.GlobalConfiguration;
import org.apache.flink.configuration.KwaiKafkaOptions;

import org.apache.kafka.clients.consumer.OffsetAndTimestamp;
import org.apache.kafka.clients.consumer.OffsetResetStrategy;
import org.apache.kafka.common.TopicPartition;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.Collection;
import java.util.HashMap;
import java.util.Map;

/**
 * An implementation of {@link OffsetsInitializer} to initialize the offsets based on a timestamp.
 * If the message meeting the requirement of the timestamp have not been produced to Kafka yet, just
 * use the latest offset.
 *
 * <p>Package private and should be instantiated via {@link OffsetsInitializer}.
 */
class TimestampOffsetsInitializer implements OffsetsInitializer {
    private static final long serialVersionUID = 2932230571773627233L;
    private static final Logger LOG = LoggerFactory.getLogger(TimestampOffsetsInitializer.class);
    private final long startingTimestamp;
    private final Duration turnBackTime;

    TimestampOffsetsInitializer(long startingTimestamp) {
        this.startingTimestamp = startingTimestamp;
        turnBackTime =
                GlobalConfiguration.loadConfiguration()
                        .get(KwaiKafkaOptions.KWAI_KAFKA_START_TURN_BACK_TIME);
    }

    @Override
    public Map<TopicPartition, Long> getPartitionOffsets(
            Collection<TopicPartition> partitions,
            PartitionOffsetsRetriever partitionOffsetsRetriever) {
        Map<TopicPartition, Long> startingTimestamps = new HashMap<>();
        Map<TopicPartition, Long> initialOffsets = new HashMap<>();

        // First get the current end offsets of the partitions. This is going to be used
        // in case we cannot find a suitable offsets based on the timestamp, i.e. the message
        // meeting the requirement of the timestamp have not been produced to Kafka yet, in
        // this case, we just use the latest offset.
        // We need to get the latest offsets before querying offsets by time to ensure that
        // no message is going to be missed.
        Map<TopicPartition, Long> endOffsets = partitionOffsetsRetriever.endOffsets(partitions);
        long currentStartupOffsetsTimestamp;
        if (turnBackTime != null && turnBackTime.toMillis() > 0) {
            currentStartupOffsetsTimestamp = System.currentTimeMillis() - turnBackTime.toMillis();
            LOG.warn(
                    "Turn back time is enabled, timestamp reset from {} to {}",
                    startingTimestamp,
                    currentStartupOffsetsTimestamp);
        } else {
            currentStartupOffsetsTimestamp = startingTimestamp;
            LOG.warn(
                    "Turn back time is disabled, start from timestamp {}",
                    currentStartupOffsetsTimestamp);
        }
        partitions.forEach(tp -> startingTimestamps.put(tp, currentStartupOffsetsTimestamp));
        Map<TopicPartition, OffsetAndTimestamp> topicPartitionOffsetAndTimestampMap =
                partitionOffsetsRetriever.offsetsForTimes(startingTimestamps);

        for (TopicPartition tp : partitions) {
            // There is a special case where kafka will return null when there is no offset's
            // timestamp greater than or equal to the specific timestamp, such as specific a future
            // bounded timestamp
            if (topicPartitionOffsetAndTimestampMap.get(tp) != null) {
                initialOffsets.put(tp, topicPartitionOffsetAndTimestampMap.get(tp).offset());
            } else {
                LOG.warn(
                        "Partition {} specific timestamp {} out of range, falling back to end offset {}",
                        tp,
                        currentStartupOffsetsTimestamp,
                        endOffsets.get(tp));
                initialOffsets.put(tp, endOffsets.get(tp));
            }
        }

        return initialOffsets;
    }

    @Override
    public OffsetResetStrategy getAutoOffsetResetStrategy() {
        return OffsetResetStrategy.LATEST;
    }

    @Override
    public boolean isDynamicStartOffset() {
        if (turnBackTime != null && turnBackTime.toMillis() > 0) {
            return true;
        }
        return false;
    }
}
