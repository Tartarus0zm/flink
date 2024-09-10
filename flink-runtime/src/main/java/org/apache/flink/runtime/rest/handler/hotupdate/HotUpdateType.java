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

package org.apache.flink.runtime.rest.handler.hotupdate;

import java.util.Arrays;

/** Supported hot update operation type. */
public enum HotUpdateType {
    // Supported
    JOB_SOURCE_LIMIT_RATE("jobSourceLimitRate", false, true, false),
    JOB_SOURCE_LIMIT_QPS("jobSourceLimitQPS", false, true, false),
    JOB_SOURCE_SAMPLING_LOSS_RATE("jobSourceSamplingLossRate", false, true, false),
    SEEK_TO_END("seekToEnd", false, true, false),

    MAX_SOURCE_WATERMARK_DIFF("maxSourceWatermarkDiff", true, true, false),
    MAX_KAFKA_TIMESTAMP_DIFF("maxKafkaTimestampDiff", true, true, false),
    SOURCE_PROGRESS_RATE("sourceProgressRate", true, true, false),

    CHECKPOINT_TIMEOUT("checkpointTimeout", false, false, true),
    ENABLE_CHECKPOINT("enableCheckpoint", false, true, true),

    CHANGE_LOG_LEVEL("changeLogLevel", false, false, false),

    // Not Supported

    TOTAL_BAD_HOST("totalBadHost", false, false, false),
    ARCHIVE_JOB("archiveJob", false, false, false),

    PARALLELISM("parallelism", false, false, false);

    private final String name;

    private final boolean shouldSourceCoordinatorAware;
    private final boolean shouldSourceOperatorAware;
    private final boolean shouldCheckpointCoordinatorAware;

    HotUpdateType(
            String name,
            boolean shouldSourceCoordinatorAware,
            boolean shouldSourceOperatorAware,
            boolean shouldCheckpointCoordinatorAware) {
        this.name = name;
        this.shouldSourceCoordinatorAware = shouldSourceCoordinatorAware;
        this.shouldSourceOperatorAware = shouldSourceOperatorAware;
        this.shouldCheckpointCoordinatorAware = shouldCheckpointCoordinatorAware;
    }

    public static boolean hasType(String name) {
        return Arrays.stream(HotUpdateType.values())
                .anyMatch(hotUpdateType -> hotUpdateType.name.equals(name));
    }

    public static HotUpdateType getType(String name) {
        return Arrays.stream(HotUpdateType.values())
                .filter(hotUpdateType -> hotUpdateType.name.equals(name))
                .findFirst()
                .orElse(null);
    }

    public static boolean sourceCoordinatorAware(String key) {
        return hasType(key) && HotUpdateType.getType(key).shouldSourceCoordinatorAware;
    }

    public static boolean checkpointCoordinatorAware(String key) {
        return hasType(key) && HotUpdateType.getType(key).shouldCheckpointCoordinatorAware;
    }

    public static boolean sourceOperatorAware(String key) {
        return hasType(key) && HotUpdateType.getType(key).shouldSourceOperatorAware;
    }

    public String getName() {
        return name;
    }

    @Override
    public String toString() {
        return name;
    }
}
