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

import org.apache.flink.runtime.metrics.IncrementRecordLatency;
import org.apache.flink.runtime.metrics.IncrementRecordLatencyDistributions;

import static org.apache.flink.util.Preconditions.checkNotNull;

/** A collection of kafka source latency metrics. */
public class KafkaSourceMetrics {
    private IncrementRecordLatency kafkaSourceLatency;
    private IncrementRecordLatencyDistributions kafkaSourceLatencyDistributions;
    private IncrementRecordLatency kafkaSourceOutOfOrderLatency;
    private IncrementRecordLatencyDistributions kafkaSourceOutOfOrderLatencyDistributions;

    public KafkaSourceMetrics(
            IncrementRecordLatency kafkaSourceLatency,
            IncrementRecordLatencyDistributions kafkaSourceLatencyDistributions,
            IncrementRecordLatency kafkaSourceOutOfOrderLatency,
            IncrementRecordLatencyDistributions kafkaSourceOutOfOrderLatencyDistributions) {
        this.kafkaSourceLatency = checkNotNull(kafkaSourceLatency);
        this.kafkaSourceLatencyDistributions = checkNotNull(kafkaSourceLatencyDistributions);
        this.kafkaSourceOutOfOrderLatency = checkNotNull(kafkaSourceOutOfOrderLatency);
        this.kafkaSourceOutOfOrderLatencyDistributions =
                checkNotNull(kafkaSourceOutOfOrderLatencyDistributions);
    }

    public void updateKafkaSourceLatency(long value) {
        kafkaSourceLatency.update(value);
    }

    public void updateKafkaSourceLatencyDistributions(long value) {
        kafkaSourceLatencyDistributions.update(value);
    }

    public void updateKafkaSourceOutOfOrderLatency(long value) {
        kafkaSourceOutOfOrderLatency.update(value);
    }

    public void updateKafkaSourceOutOfOrderLatencyDistributions(long value) {
        kafkaSourceOutOfOrderLatencyDistributions.update(value);
    }
}
