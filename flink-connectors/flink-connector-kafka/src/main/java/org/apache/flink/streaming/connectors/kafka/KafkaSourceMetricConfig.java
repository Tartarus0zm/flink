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

import org.apache.commons.lang3.StringUtils;

import java.io.Serializable;
import java.util.HashMap;
import java.util.Map;

import static org.apache.flink.util.Preconditions.checkArgument;
import static org.apache.flink.util.Preconditions.checkNotNull;

/**
 * A config to define sample number, sync tolerance time and how to extract timestamp from the
 * record.
 */
public class KafkaSourceMetricConfig<T> implements Serializable {
    private static final long serialVersionUID = 241913102847571044L;

    private int sampleNumberPerMinute;

    private long syncToleranceTime;

    private Map<String, ExtractTimestampFunction<T>> extractTimestampFunctionMap;

    private KafkaSourceMetricConfig(
            int sampleNumberPerMinute,
            long syncToleranceTime,
            Map<String, ExtractTimestampFunction<T>> extractTimestampFunctionMap) {
        this.sampleNumberPerMinute = sampleNumberPerMinute;
        this.syncToleranceTime = syncToleranceTime;
        this.extractTimestampFunctionMap = extractTimestampFunctionMap;
    }

    public int getSampleNumberPerMinute() {
        return sampleNumberPerMinute;
    }

    public long getSyncToleranceTime() {
        return syncToleranceTime;
    }

    public Map<String, ExtractTimestampFunction<T>> getExtractTimestampFunctionMap() {
        return extractTimestampFunctionMap;
    }

    public static <T> Builder<T> builder() {
        return new Builder<>();
    }

    /** Builder for the {@link KafkaSourceMetricConfig}. */
    public static final class Builder<T> {
        private int sampleNumberPerMinute = 128;

        private long syncToleranceTime = 5 * 1000;

        private Map<String, ExtractTimestampFunction<T>> extractTimestampFunctionMap;

        private Builder() {
            extractTimestampFunctionMap = new HashMap<>();
        }

        public Builder<T> setSampleNumberPerMinute(int sampleNumberPerMinute) {
            checkArgument(
                    sampleNumberPerMinute > 0 && sampleNumberPerMinute <= 8000,
                    "sampleNumber must be in range (0, 8000]");
            this.sampleNumberPerMinute = sampleNumberPerMinute;
            return this;
        }

        public Builder<T> setSyncToleranceTimeMs(long syncToleranceTime) {
            checkArgument(syncToleranceTime > 0, "syncToleranceTime must be greater than 0");
            this.syncToleranceTime = syncToleranceTime;
            return this;
        }

        public Builder<T> addExtractTimestampFunction(
                String timestampTag, ExtractTimestampFunction<T> extractTimestampFunction) {
            checkNotNull(extractTimestampFunction, "extractTimestampFunction must not be null");
            checkArgument(
                    StringUtils.isNotEmpty(timestampTag), "timestampTag must not be null or empty");
            extractTimestampFunctionMap.put(timestampTag, extractTimestampFunction);
            return this;
        }

        public KafkaSourceMetricConfig<T> build() {
            checkArgument(
                    !extractTimestampFunctionMap.isEmpty(),
                    "timestampTag and extractTimestampFunction must be set");
            return new KafkaSourceMetricConfig<>(
                    sampleNumberPerMinute, syncToleranceTime, extractTimestampFunctionMap);
        }
    }
}
