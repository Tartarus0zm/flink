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

import java.io.Serializable;

/**
 * Implement the interface and setKafkaProducerSampleReplayFunction in FlinkKafkaProducer010 or
 * FlinkKafkaTwoClustersProducer010.
 *
 * @param <T>
 */
public interface KafkaProducerSampleReplayFunction<T> extends Serializable {
    /**
     * Replay the field which is sampled. For example, sample data by rate 0.1, you may want to
     * replay the data by multiply 10 (1/0.1).
     *
     * @param value sampled data.
     * @return replayed data.
     */
    T replaySample(T value);
}
