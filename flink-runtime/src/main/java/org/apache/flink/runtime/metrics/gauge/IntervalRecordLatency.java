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

package org.apache.flink.runtime.metrics.gauge;

import org.apache.flink.metrics.Gauge;

import org.apache.commons.math3.stat.descriptive.DescriptiveStatistics;

import java.time.Duration;
import java.util.HashMap;

/**
 * Calculate the Metric over an interval. Each time the data is updated, it is determined whether it
 * is from the same interval or not, clean up historical data first if not in the same interval. At
 * each getValue, if N interval have been exceeded, return empty map.
 */
public class IntervalRecordLatency implements Gauge<HashMap<String, Double>> {
    private static final Duration DEFAULT_INTERVAL = Duration.ofMinutes(1);
    private static final int DEFAULT_EXCEEDED_TIMES = 3;
    private static final int DEFAULT_HISTORY_SIZE = 128;
    private final int historySize;
    private final long intervalMs;
    private final int exceededTimes;

    private DescriptiveStatistics latencyStats;
    private long lastUpdateIntervalMs;

    public IntervalRecordLatency() {
        this(DEFAULT_INTERVAL, DEFAULT_EXCEEDED_TIMES, DEFAULT_HISTORY_SIZE);
    }

    public IntervalRecordLatency(int historySize) {
        this(DEFAULT_INTERVAL, DEFAULT_EXCEEDED_TIMES, historySize);
    }

    public IntervalRecordLatency(Duration interval, int exceededTimes, int historySize) {
        this.intervalMs = interval.toMillis();
        this.exceededTimes = exceededTimes;
        this.historySize = historySize;
    }

    public void update(long value) {
        if (latencyStats == null) {
            latencyStats = new DescriptiveStatistics(this.historySize);
            lastUpdateIntervalMs = System.currentTimeMillis();
        }
        long currentMs = System.currentTimeMillis();
        if (currentMs - lastUpdateIntervalMs > intervalMs) {
            latencyStats.clear();
            lastUpdateIntervalMs = currentMs;
        }
        latencyStats.addValue(value);
    }

    @Override
    public HashMap<String, Double> getValue() {
        HashMap<String, Double> sourceStatistics = new HashMap<>(10);
        if ((System.currentTimeMillis() - lastUpdateIntervalMs) > (exceededTimes * intervalMs)) {
            return sourceStatistics;
        }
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
