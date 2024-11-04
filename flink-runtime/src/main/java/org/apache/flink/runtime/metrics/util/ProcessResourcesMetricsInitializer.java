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

package org.apache.flink.runtime.metrics.util;

import org.apache.flink.api.common.time.Time;
import org.apache.flink.metrics.MetricGroup;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Utility class to initialize process resource metrics. */
public class ProcessResourcesMetricsInitializer {

    private static final Logger LOG =
            LoggerFactory.getLogger(ProcessResourcesMetricsInitializer.class);

    public static void instantiateProcessMetrics(MetricGroup metricGroup, Time probeInterval) {
        try {
            MetricGroup process = metricGroup.addGroup("Process");

            ProcessResourcesCounter processResourcesCounter =
                    new ProcessResourcesCounter(probeInterval);
            processResourcesCounter.start();

            instantiateProcessMetrics(process, processResourcesCounter);
            instantiateCPUMetrics(process.addGroup("CPU"), processResourcesCounter);
            instantiateMemoryMetrics(process.addGroup("Memory"), processResourcesCounter);
        } catch (NoClassDefFoundError ex) {
            LOG.warn(
                    "Failed to initialize process resource metrics because of missing class definitions."
                            + " Did you forget to explicitly add the oshi-core optional dependency?",
                    ex);
        }
    }

    private static void instantiateProcessMetrics(
            MetricGroup metricGroup, ProcessResourcesCounter processResourcesCounter) {
        // Flink's metrics split job use ProcessCpuUsed multiply 100 as taskmanager.cpu.used, so
        // need divide 100 here
        metricGroup.gauge("ProcessCpuUsed", () -> processResourcesCounter.getCpuUsage() / 100.0d);
        metricGroup.gauge("ProcessMemoryUsed", processResourcesCounter::getMemRss);
        metricGroup.gauge("ProcessMemoryUsage", processResourcesCounter::getMemRssUsage);
        metricGroup.gauge("ProcessCpuUsage", processResourcesCounter::getCpuUsage);
        metricGroup.gauge("ProcessThreadCount", processResourcesCounter::getThreadCount);
        metricGroup.gauge("ProcessFDCount", processResourcesCounter::getFDCount);
    }

    private static void instantiateCPUMetrics(
            MetricGroup metricGroup, ProcessResourcesCounter processResourcesCounter) {
        metricGroup.gauge("Usage", processResourcesCounter::getCpuUsage);
        metricGroup.gauge("User", processResourcesCounter::getCpuUser);
        metricGroup.gauge("Kernel", processResourcesCounter::getCpuKernel);
    }

    private static void instantiateMemoryMetrics(
            MetricGroup metricGroup, ProcessResourcesCounter processResourcesCounter) {
        metricGroup.gauge("RSS", processResourcesCounter::getMemRss);
        metricGroup.gauge("VSZ", processResourcesCounter::getMemVsz);
    }
}
