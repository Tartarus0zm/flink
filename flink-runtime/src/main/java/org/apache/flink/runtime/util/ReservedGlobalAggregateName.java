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

package org.apache.flink.runtime.util;

import java.util.HashMap;
import java.util.Map;

/** ReservedGlobalAggregateName is used by system for inner control */
public enum ReservedGlobalAggregateName {
    SOURCE_STATUS("SourceStatus"),
    TWO_CLUSTERS_CONSUMER_TASK_NUM("twoClustersConsumerTaskNum"),
    FAILED_KAFKA_CONSUMER("failedKafkaConsumer"),
    TOTAL_FAIL_DESERIALIZED_RECORD_NUM("totalFailDeserializedRecordNum");

    private final String name;

    private static final Map<String, ReservedGlobalAggregateName> LOOK_UP = new HashMap<>();

    static {
        for (ReservedGlobalAggregateName reservedGlobalAggregateName :
                ReservedGlobalAggregateName.values()) {
            LOOK_UP.put(reservedGlobalAggregateName.toString(), reservedGlobalAggregateName);
        }
    }

    ReservedGlobalAggregateName(String name) {
        this.name = name;
    }

    public static ReservedGlobalAggregateName get(String name) {
        return LOOK_UP.get(name);
    }

    @Override
    public String toString() {
        return name;
    }
}
