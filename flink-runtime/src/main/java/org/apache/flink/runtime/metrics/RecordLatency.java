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

import org.apache.flink.metrics.Gauge;

import org.apache.commons.math3.stat.descriptive.DescriptiveStatistics;

import java.util.HashMap;

/**
 * The RecordLatency objects are used to store record latency information, such as tracking and
 * reporting on the process time of a record across a operator chain, kafka to flink record latency,
 * and record latency relative to system time.
 */
public class RecordLatency implements Gauge<HashMap<String, Double>> {
    protected DescriptiveStatistics latencyStats;
    private static final int DEFAULT_HISTORY_SIZE = 128;
    private final int historySize;

    public RecordLatency() {
        this(DEFAULT_HISTORY_SIZE);
    }

    public RecordLatency(int historySize) {
        this.historySize = historySize;
    }

    public void update(long value) {
        if (latencyStats == null) {
            latencyStats = new DescriptiveStatistics(this.historySize);
        }
        latencyStats.addValue(value);
    }

    @Override
    public HashMap<String, Double> getValue() {
        HashMap<String, Double> sourceStatistics = new HashMap<>(10);

        if (latencyStats != null) {
            sourceStatistics.put("max", latencyStats.getMax());
            sourceStatistics.put("mean", latencyStats.getMean());
            sourceStatistics.put("min", latencyStats.getMin());
            sourceStatistics.put("p0.1", latencyStats.getPercentile(0.1));
            sourceStatistics.put("p1", latencyStats.getPercentile(1));
            sourceStatistics.put("p50", latencyStats.getPercentile(50));
            sourceStatistics.put("p95", latencyStats.getPercentile(95));
            sourceStatistics.put("p98", latencyStats.getPercentile(98));
            sourceStatistics.put("p99", latencyStats.getPercentile(99));
            sourceStatistics.put("p99.9", latencyStats.getPercentile(99.9));
        }

        return sourceStatistics;
    }
}
