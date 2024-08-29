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

package org.apache.flink.runtime.executiongraph;

import org.apache.flink.runtime.jobgraph.JobGraph;
import org.apache.flink.runtime.jobgraph.JobGraphBuilder;
import org.apache.flink.runtime.jobgraph.JobGreyscaleUpgradeInfos;
import org.apache.flink.runtime.jobgraph.JobVertex;
import org.apache.flink.runtime.jobgraph.JobVertexID;
import org.apache.flink.runtime.scheduler.strategy.ExecutionVertexID;
import org.apache.flink.runtime.testtasks.NoOpInvokable;
import org.apache.flink.testutils.TestingUtils;
import org.apache.flink.testutils.executor.TestExecutorExtension;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import java.util.Collections;
import java.util.concurrent.ScheduledExecutorService;

import static org.assertj.core.api.Assertions.assertThat;

/** Tests the greyscale upgrade behavior of the {@link ExecutionGraph}. */
class ExecutionGraphUpgradeInfoTest {
    @RegisterExtension
    public static final TestExecutorExtension<ScheduledExecutorService> EXECUTOR_RESOURCE =
            TestingUtils.defaultExecutorExtension();

    @Test
    void testInitInfo() throws Exception {
        final JobVertexID jobVertexID = new JobVertexID();
        JobVertex jobVertex = new JobVertex("jobVertex", jobVertexID);
        jobVertex.setInvokableClass(NoOpInvokable.class);
        jobVertex.setParallelism(2);
        final JobGraph jobGraph =
                JobGraphBuilder.newStreamingJobGraphBuilder().addJobVertex(jobVertex).build();
        final JobGreyscaleUpgradeInfos info = new JobGreyscaleUpgradeInfos();
        info.updateJobInfos(
                "1",
                Collections.singletonMap(jobVertexID, Collections.singletonList(1)),
                Collections.emptyMap(),
                "abc.jar");
        JobGreyscaleUpgradeInfos.writeToJobGraph(jobGraph, info);
        final DefaultExecutionGraph graph =
                TestingDefaultExecutionGraphBuilder.newBuilder()
                        .setJobGraph(jobGraph)
                        .build(EXECUTOR_RESOURCE.getExecutor());

        // verify the info in execution vertex
        assertThat(
                        graph.getExecutionVertexOrThrow(new ExecutionVertexID(jobVertexID, 0))
                                .getUpgradeInfo())
                .isNull();
        final JobGreyscaleUpgradeInfos.UpgradeInfo upgradeInfoOfExecutionVertex =
                graph.getExecutionVertexOrThrow(new ExecutionVertexID(jobVertexID, 1))
                        .getUpgradeInfo();
        assertThat(upgradeInfoOfExecutionVertex).isNotNull();
        assertThat(upgradeInfoOfExecutionVertex.getVersion()).isEqualTo("1");
        assertThat(upgradeInfoOfExecutionVertex.getConfigs()).isEmpty();
        assertThat(upgradeInfoOfExecutionVertex.getUserJar()).isEqualTo("abc.jar");
    }

    @Test
    void testUpgradeInfo() throws Exception {
        final JobVertexID jobVertexID = new JobVertexID();
        JobVertex jobVertex = new JobVertex("jobVertex", jobVertexID);
        jobVertex.setInvokableClass(NoOpInvokable.class);
        jobVertex.setParallelism(2);
        final JobGraph jobGraph =
                JobGraphBuilder.newStreamingJobGraphBuilder().addJobVertex(jobVertex).build();
        final DefaultExecutionGraph graph =
                TestingDefaultExecutionGraphBuilder.newBuilder()
                        .setJobGraph(jobGraph)
                        .build(EXECUTOR_RESOURCE.getExecutor());

        graph.updateJobUpgradeInfo(
                "1",
                Collections.singletonMap(jobVertexID, Collections.singletonList(1)),
                Collections.emptyMap(),
                "abc.jar");

        // verify the info in execution graph
        final JobGreyscaleUpgradeInfos infoOfGraph = graph.getJobGreyscaleUpgradeInfos();
        assertThat(infoOfGraph.getUpgradeInfosOfVertex(jobVertexID)).isNotEmpty();
        assertThat(infoOfGraph.getUpgradeInfosOfVertex(jobVertexID).get(1)).isNotNull();
        assertThat(infoOfGraph.getUpgradeInfosOfVertex(jobVertexID).get(1).getVersion())
                .isEqualTo("1");
        assertThat(infoOfGraph.getUpgradeInfosOfVertex(jobVertexID).get(1).getConfigs()).isEmpty();
        assertThat(infoOfGraph.getUpgradeInfosOfVertex(jobVertexID).get(1).getUserJar())
                .isEqualTo("abc.jar");

        // verify the info in execution vertex
        assertThat(
                        graph.getExecutionVertexOrThrow(new ExecutionVertexID(jobVertexID, 0))
                                .getUpgradeInfo())
                .isNull();
        final JobGreyscaleUpgradeInfos.UpgradeInfo upgradeInfoOfExecutionVertex =
                graph.getExecutionVertexOrThrow(new ExecutionVertexID(jobVertexID, 1))
                        .getUpgradeInfo();
        assertThat(upgradeInfoOfExecutionVertex).isNotNull();
        assertThat(upgradeInfoOfExecutionVertex.getVersion()).isEqualTo("1");
        assertThat(upgradeInfoOfExecutionVertex.getConfigs()).isEmpty();
        assertThat(upgradeInfoOfExecutionVertex.getUserJar()).isEqualTo("abc.jar");
    }
}
