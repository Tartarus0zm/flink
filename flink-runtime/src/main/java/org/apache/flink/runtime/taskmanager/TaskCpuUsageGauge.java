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

package org.apache.flink.runtime.taskmanager;

import org.apache.flink.metrics.Gauge;
import org.apache.flink.metrics.View;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.lang.management.ManagementFactory;

/** A utility class to monitor the cpu usage of task threads. */
public class TaskCpuUsageGauge implements Gauge<Double>, View {

    private static final Logger LOG = LoggerFactory.getLogger(TaskCpuUsageGauge.class);

    /** The identifier of the thread. */
    private final long threadId;

    private long lastCpuTime;

    private long lastProbeTime;

    private double cpuUsage;

    public TaskCpuUsageGauge(long threadId) {
        this.threadId = threadId;
    }

    @Override
    public Double getValue() {
        return cpuUsage;
    }

    @Override
    public void update() {
        try {
            long currentCpuTime = ManagementFactory.getThreadMXBean().getThreadCpuTime(threadId);
            long currentProbeTime = System.nanoTime();

            if (lastProbeTime > 0) {
                cpuUsage =
                        100.0d
                                * (currentCpuTime - lastCpuTime)
                                / (currentProbeTime - lastProbeTime);
            }

            lastCpuTime = currentCpuTime;
            lastProbeTime = currentProbeTime;
        } catch (Exception e) {
            LOG.warn("Could not properly update the cpu usage for thread {}.", threadId, e);
        }
    }
}
