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

package org.apache.flink.runtime.metrics;

import java.util.HashMap;

/**
 * The IncrementRecordLatency objects are used to store recent period latency information and will
 * reset latencyStats when calling getValue().
 */
public class IncrementRecordLatency extends RecordLatency {

    public IncrementRecordLatency(int historySize) {
        super(historySize);
    }

    @Override
    public HashMap<String, Double> getValue() {
        HashMap<String, Double> sourceStatistics = super.getValue();
        latencyStats.clear();
        return sourceStatistics;
    }
}
