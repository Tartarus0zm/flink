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

package org.apache.flink.runtime.io.network.api.writer;

import org.apache.flink.annotation.VisibleForTesting;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.KwaiOptions;
import org.apache.flink.core.io.IOReadableWritable;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.nio.ByteBuffer;

import static org.apache.flink.util.Preconditions.checkArgument;
import static org.apache.flink.util.Preconditions.checkNotNull;

/**
 * A regular record-oriented runtime result writer.
 *
 * <p>The ChannelSelectorRecordWriter extends the {@link RecordWriter} and emits records to the
 * channel selected by the {@link ChannelSelector} for regular {@link #emit(IOReadableWritable)}.
 *
 * @param <T> the type of the record that can be emitted with this record writer
 */
public final class ChannelSelectorRecordWriter<T extends IOReadableWritable>
        extends RecordWriter<T> {
    private static final Logger LOG = LoggerFactory.getLogger(ChannelSelectorRecordWriter.class);

    private final ChannelSelector<T> channelSelector;
    private final int maxTraverseSize;
    private final boolean adaptiveChannelSelectEnabled;
    private int currentChannel = -1;

    ChannelSelectorRecordWriter(
            ResultPartitionWriter writer,
            ChannelSelector<T> channelSelector,
            long timeout,
            String taskName,
            Configuration config,
            boolean enableSerializationInLocalTransfer) {
        super(writer, timeout, taskName, enableSerializationInLocalTransfer);

        this.channelSelector = checkNotNull(channelSelector);
        this.channelSelector.setup(numberOfChannels);
        final boolean isRescale = "RESCALE".equals(channelSelector.toString());
        final boolean isRebalance = "REBALANCE".equals(channelSelector.toString());
        this.maxTraverseSize =
                Math.min(
                        config.getInteger(KwaiOptions.KWAI_ADAPTIVE_PARTITIONER_MAX_TRAVERSE_SIZE),
                        numberOfChannels);
        this.adaptiveChannelSelectEnabled =
                config.getBoolean(KwaiOptions.KWAI_ADAPTIVE_PARTITIONER_ENABLED)
                        && (isRebalance || isRescale)
                        && maxTraverseSize > 0;
        LOG.info(
                "enable adaptive channel selector : {} for {}, maxTraverseSize = {}",
                adaptiveChannelSelectEnabled,
                channelSelector,
                maxTraverseSize);
        if (adaptiveChannelSelectEnabled) {
            this.currentChannel = channelSelector.selectChannel(null);
            LOG.info(
                    "adaptive channel selector start with {} for {}",
                    currentChannel,
                    getTargetPartition());
            checkArgument(
                    currentChannel >= 0,
                    "currentChannel[" + currentChannel + "] must be non-negative.");
        }
    }

    @Override
    public void emit(T record) throws IOException {
        if (adaptiveChannelSelectEnabled) {
            chooseLessLoadedSubPartition();
            emit(record, currentChannel);
        } else {
            emit(record, channelSelector.selectChannel(record));
        }
    }

    private void chooseLessLoadedSubPartition() {
        int minQueueSize = Integer.MAX_VALUE;
        int candidateChannel = ++currentChannel % numberOfChannels;
        for (int i = 0; i < maxTraverseSize; i++) {
            int channel = (currentChannel + i) % numberOfChannels;
            int queueSize = targetPartition.getQueueSizeUnsafe(channel);
            if (queueSize == 0) {
                currentChannel = channel;
                return;
            }
            if (queueSize < minQueueSize) {
                candidateChannel = channel;
                minQueueSize = queueSize;
            }
        }
        currentChannel = candidateChannel;
    }

    @VisibleForTesting
    int getCurrentChannel() {
        return currentChannel;
    }

    @Override
    public void broadcastEmit(T record) throws IOException {
        checkErroneous();

        // Emitting to all channels in a for loop can be better than calling
        // ResultPartitionWriter#broadcastRecord because the broadcastRecord
        // method incurs extra overhead.
        ByteBuffer serializedRecord = serializeRecord(serializer, record);
        for (int channelIndex = 0; channelIndex < numberOfChannels; channelIndex++) {
            serializedRecord.rewind();
            emit(serializedRecord, channelIndex);
        }

        if (flushAlways) {
            flushAll();
        }
    }

    @VisibleForTesting
    public ChannelSelector<T> getChannelSelector() {
        return channelSelector;
    }
}
