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

package org.apache.flink.runtime.rest.handler.job;

import org.apache.flink.api.common.JobStatus;
import org.apache.flink.runtime.accumulators.StringifiedAccumulatorResult;
import org.apache.flink.runtime.clusterframework.types.ResourceID;
import org.apache.flink.runtime.clusterframework.types.ResourceProfile;
import org.apache.flink.runtime.execution.ExecutionState;
import org.apache.flink.runtime.executiongraph.ArchivedExecution;
import org.apache.flink.runtime.executiongraph.ArchivedExecutionJobVertex;
import org.apache.flink.runtime.executiongraph.ArchivedExecutionVertex;
import org.apache.flink.runtime.executiongraph.ExecutionHistory;
import org.apache.flink.runtime.jobgraph.JobVertexID;
import org.apache.flink.runtime.rest.handler.HandlerRequest;
import org.apache.flink.runtime.rest.handler.RestHandlerException;
import org.apache.flink.runtime.rest.handler.legacy.DefaultExecutionGraphCache;
import org.apache.flink.runtime.rest.handler.legacy.utils.ArchivedExecutionGraphBuilder;
import org.apache.flink.runtime.rest.messages.EmptyRequestBody;
import org.apache.flink.runtime.rest.messages.JobMessageParameters;
import org.apache.flink.runtime.rest.messages.job.JobDeploymentDetailsHeaders;
import org.apache.flink.runtime.rest.messages.job.JobDeploymentInfo;
import org.apache.flink.runtime.scheduler.ExecutionGraphInfo;
import org.apache.flink.runtime.taskmanager.TaskManagerLocation;
import org.apache.flink.testutils.TestingUtils;
import org.apache.flink.util.concurrent.Executors;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.net.InetAddress;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CompletableFuture;

import static org.apache.flink.runtime.executiongraph.ExecutionGraphTestUtils.createExecutionAttemptId;
import static org.assertj.core.api.Assertions.assertThat;

/** Tests the {@link JobDeploymentDetailsHandler} implementation. */
class JobDeploymentDetailsHandlerTest {

    private static final JobVertexID JOB_VERTEX_1 = new JobVertexID();
    private static final JobVertexID JOB_VERTEX_2 = new JobVertexID();
    private static final ResourceID TASKMANAGER_1 = new ResourceID("tm-abc");
    private static final ResourceID TASKMANAGER_2 = new ResourceID("tm-edg");
    private JobDeploymentDetailsHandler testInstance;
    private List<ArchivedExecutionJobVertex> vertices;

    @BeforeEach
    void setup() {
        testInstance =
                new JobDeploymentDetailsHandler(
                        () -> CompletableFuture.completedFuture(null),
                        TestingUtils.TIMEOUT,
                        Collections.emptyMap(),
                        JobDeploymentDetailsHeaders.getInstance(),
                        new DefaultExecutionGraphCache(TestingUtils.TIMEOUT, TestingUtils.TIMEOUT),
                        Executors.directExecutor());

        vertices = new ArrayList<>();
        ArchivedExecutionVertex executionVertex1 =
                new ArchivedExecutionVertex(
                        1,
                        "abc-0",
                        new ArchivedExecution(
                                new StringifiedAccumulatorResult[0],
                                null,
                                createExecutionAttemptId(JOB_VERTEX_1),
                                ExecutionState.CANCELED,
                                null,
                                new TaskManagerLocation(
                                        TASKMANAGER_1, InetAddress.getLoopbackAddress(), 41),
                                null,
                                new long[ExecutionState.values().length],
                                new long[ExecutionState.values().length],
                                "1"),
                        new ExecutionHistory(0));
        ArchivedExecutionVertex executionVertex2 =
                new ArchivedExecutionVertex(
                        2,
                        "edg-0",
                        new ArchivedExecution(
                                new StringifiedAccumulatorResult[0],
                                null,
                                createExecutionAttemptId(JOB_VERTEX_2),
                                ExecutionState.CANCELED,
                                null,
                                new TaskManagerLocation(
                                        TASKMANAGER_2, InetAddress.getLoopbackAddress(), 42),
                                null,
                                new long[ExecutionState.values().length],
                                new long[ExecutionState.values().length],
                                "2"),
                        new ExecutionHistory(0));
        vertices.add(
                new ArchivedExecutionJobVertex(
                        new ArchivedExecutionVertex[] {executionVertex1},
                        JOB_VERTEX_1,
                        "abc",
                        1,
                        1,
                        ResourceProfile.UNKNOWN,
                        new StringifiedAccumulatorResult[] {}));
        vertices.add(
                new ArchivedExecutionJobVertex(
                        new ArchivedExecutionVertex[] {executionVertex2},
                        JOB_VERTEX_2,
                        "edg",
                        1,
                        1,
                        ResourceProfile.UNKNOWN,
                        new StringifiedAccumulatorResult[] {}));
    }

    @Test
    void testHandleRequestJobNotRunning() throws RestHandlerException {
        JobDeploymentInfo result =
                testInstance.handleRequest(
                        HandlerRequest.create(
                                EmptyRequestBody.getInstance(),
                                new JobMessageParameters(),
                                Collections.emptyList()),
                        new ExecutionGraphInfo(
                                new ArchivedExecutionGraphBuilder()
                                        .setState(JobStatus.INITIALIZING)
                                        .setVerticesInCreationOrder(vertices)
                                        .build()));
        assertThat(result.getAllocationInfos()).isEmpty();
    }

    @Test
    void testHandleRequestJobRunning() throws RestHandlerException {
        JobDeploymentInfo result =
                testInstance.handleRequest(
                        HandlerRequest.create(
                                EmptyRequestBody.getInstance(),
                                new JobMessageParameters(),
                                Collections.emptyList()),
                        new ExecutionGraphInfo(
                                new ArchivedExecutionGraphBuilder()
                                        .setState(JobStatus.RUNNING)
                                        .setVerticesInCreationOrder(vertices)
                                        .build()));
        assertThat(result.getAllocationInfos()).hasSize(2);
        assertThat(result.getAllocationInfos())
                .containsExactlyInAnyOrder(
                        new JobDeploymentInfo.TaskManagerAllocationInfo(
                                TASKMANAGER_1,
                                Collections.singletonMap(
                                        JOB_VERTEX_1, Collections.singletonList(1))),
                        new JobDeploymentInfo.TaskManagerAllocationInfo(
                                TASKMANAGER_2,
                                Collections.singletonMap(
                                        JOB_VERTEX_2, Collections.singletonList(2))));
    }
}
