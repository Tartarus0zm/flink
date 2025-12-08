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

package org.apache.flink.runtime.update.action;

import org.apache.flink.api.common.ExecutionConfig;
import org.apache.flink.runtime.jobgraph.JobGraph;
import org.apache.flink.runtime.jobgraph.JobVertex;
import org.apache.flink.runtime.update.JobUpdateOptions;

import org.slf4j.Logger;

import java.util.HashSet;
import java.util.Set;

import static org.apache.flink.util.Preconditions.checkNotNull;
import static org.apache.flink.util.Preconditions.checkState;

/** Action to rescale a JobGraph. */
public class JobRescaleAction implements JobUpdateAction {

    private int newParallelism;

    // Prevent JobVertexRescaleAction and JobRescaleAction repeatedly rescaling jobVertex to avoid
    // invalid rescale.
    private final Set<String> skipJobVertices;

    public JobRescaleAction(int newParallelism, Set<String> skipJobVertices) {
        checkState(newParallelism > 0);
        checkNotNull(skipJobVertices);
        this.newParallelism = newParallelism;
        this.skipJobVertices = new HashSet<>(skipJobVertices);
    }

    private static final Logger log = org.slf4j.LoggerFactory.getLogger(JobRescaleAction.class);

    @Override
    public boolean updateJobGraph(JobGraph jobGraph, ClassLoader userClassLoader, Context context)
            throws Exception {
        checkNotNull(jobGraph);
        ExecutionConfig executionConfig =
                jobGraph.getSerializedExecutionConfig().deserializeValue(userClassLoader);
        executionConfig.setParallelism(newParallelism);
        jobGraph.setExecutionConfig(executionConfig);
        boolean isUpdated = false;
        for (JobVertex vertex : jobGraph.getVertices()) {
            if (!skipJobVertices.contains(vertex.getID().toHexString())) {
                boolean forceRescale;
                if (vertex.getInputs().isEmpty()) {
                    int parallelismAccordingToKafkaTopicPartitions =
                            context.computeSourceParallelismAccordingToKafkaTopicPartitions(
                                    vertex.getID(), newParallelism, jobGraph.getJobConfiguration());

                    if (parallelismAccordingToKafkaTopicPartitions > 0) {
                        newParallelism = parallelismAccordingToKafkaTopicPartitions;
                    }

                    forceRescale =
                            jobGraph.getJobConfiguration()
                                    .get(
                                            JobUpdateOptions
                                                    .HOT_UPDATE_FORCE_OVERRIDE_SOURCE_PARALLELISM);
                    log.info("Rescaling source vertex {}, forceRescale={}", vertex, forceRescale);
                } else {
                    forceRescale =
                            jobGraph.getJobConfiguration()
                                    .get(JobUpdateOptions.HOT_UPDATE_FORCE_OVERRIDE_PARALLELISM);
                    log.info(
                            "Rescaling vertex(non-source) {}, forceRescale={}",
                            vertex,
                            forceRescale);
                }
                isUpdated |=
                        JobVertexRescaleAction.rescaleVertex(vertex, newParallelism, forceRescale);
            }
        }
        return isUpdated;
    }

    @Override
    public boolean isJobRestartRequired() {
        return true;
    }

    public int getNewParallelism() {
        return newParallelism;
    }

    @Override
    public String toString() {
        return "JobRescaleAction{" + "newParallelism=" + newParallelism + '}';
    }
}
