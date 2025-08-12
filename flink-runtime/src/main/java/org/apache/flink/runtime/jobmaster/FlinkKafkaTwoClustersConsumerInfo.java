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

package org.apache.flink.runtime.jobmaster;

import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.api.java.tuple.Tuple3;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.HashMap;
import java.util.Map;

/** FlinkKafkaTwoClustersConsumerInfo is handled by JobMaster for global fail. */
public class FlinkKafkaTwoClustersConsumerInfo {
    private static final Logger LOG =
            LoggerFactory.getLogger(FlinkKafkaTwoClustersConsumerInfo.class);

    // topicName, operatorId, consumerNumber
    private Map<String, Map<String, Integer>> topicConsumers = new HashMap<>();
    // topicName, windowTimeStart, failedConsumerNumber
    private Map<String, Tuple2<Long, Integer>> failedConsumers = new HashMap<>();

    /**
     * Update topic's consumer number.
     *
     * @param topicConsumerNum
     * @return topic's updated consumer number
     */
    public int updateTopicConsumers(Tuple3<String, String, Integer> topicConsumerNum) {
        String topicName = topicConsumerNum.f0;
        String operatorUniqueID = topicConsumerNum.f1;
        int parallel = topicConsumerNum.f2;

        Map<String, Integer> operatorConsumers =
                topicConsumers.getOrDefault(topicName, new HashMap<>());
        operatorConsumers.put(operatorUniqueID, parallel);
        topicConsumers.put(topicName, operatorConsumers);

        int consumerNum = getTotalConsumerNum(topicName);
        LOG.info(
                "For kafka az failover, topic: {}, operators: {}, total tasks num: {}",
                topicName,
                operatorConsumers.keySet(),
                consumerNum);

        return consumerNum;
    }

    private int getTotalConsumerNum(String topicName) {
        return topicConsumers.getOrDefault(topicName, new HashMap<>()).values().stream()
                .reduce(0, Integer::sum);
    }

    /**
     * update failed consumer's windowTimeStart.
     *
     * @param failedConsumer
     * @return whether the job should fail
     */
    public boolean updateFailedConsumers(Tuple2<String, Long> failedConsumer) {
        String topicName = failedConsumer.f0;
        long windowTimeStart = failedConsumer.f1;

        if (failedConsumers.get(topicName) == null
                || failedConsumers.get(topicName).f0 < windowTimeStart) {
            failedConsumers.put(topicName, Tuple2.of(windowTimeStart, 1));
            return isGlobalFailure(topicName);
        } else if (failedConsumers.get(topicName).f0 == windowTimeStart) {
            failedConsumers.put(
                    topicName, Tuple2.of(windowTimeStart, failedConsumers.get(topicName).f1 + 1));
            return isGlobalFailure(topicName);
        } else {
            LOG.warn("Failed consumer is expired.");
            return false;
        }
    }

    private boolean isGlobalFailure(String topicName) {
        int failedConsumerNum = failedConsumers.get(topicName).f1;
        LOG.warn(
                "failedConsumerNum is {} for topic {} which has {} consumers",
                failedConsumerNum,
                topicName,
                getTotalConsumerNum(topicName));
        return failedConsumerNum == getTotalConsumerNum(topicName);
    }
}
