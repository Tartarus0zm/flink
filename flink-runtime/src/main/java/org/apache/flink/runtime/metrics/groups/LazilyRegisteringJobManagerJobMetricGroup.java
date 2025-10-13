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

package org.apache.flink.runtime.metrics.groups;

import org.apache.flink.annotation.Internal;
import org.apache.flink.api.common.JobID;
import org.apache.flink.metrics.Metric;
import org.apache.flink.runtime.metrics.MetricRegistry;

import javax.annotation.Nullable;

import java.util.HashMap;
import java.util.Map;

import static org.apache.flink.util.Preconditions.checkNotNull;

/**
 * Special {@link org.apache.flink.metrics.MetricGroup} representing everything belonging to a
 * specific job, running on the JobManager and lazy register.
 */
@Internal
public class LazilyRegisteringJobManagerJobMetricGroup extends JobManagerJobMetricGroup {

    private final Map<String, Metric> metricMap;

    private boolean lazilyRegister;

    LazilyRegisteringJobManagerJobMetricGroup(
            MetricRegistry registry,
            JobManagerMetricGroup parent,
            JobID jobId,
            @Nullable String jobName) {
        super(registry, checkNotNull(parent), jobId, jobName);
        this.metricMap = new HashMap<>();
        this.lazilyRegister = true;
    }

    @Override
    protected void addMetric(String name, Metric metric) {
        if (lazilyRegister) {
            metricMap.put(name, metric);
        } else {
            super.addMetric(name, metric);
        }
    }

    public void registerMetrics() {
        metricMap.forEach(super::addMetric);
        lazilyRegister = false;
    }
}
