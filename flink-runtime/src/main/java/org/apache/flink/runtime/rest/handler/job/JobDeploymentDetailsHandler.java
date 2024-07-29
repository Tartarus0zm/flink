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
import org.apache.flink.api.common.time.Time;
import org.apache.flink.runtime.clusterframework.types.ResourceID;
import org.apache.flink.runtime.executiongraph.AccessExecution;
import org.apache.flink.runtime.executiongraph.AccessExecutionGraph;
import org.apache.flink.runtime.jobgraph.JobVertexID;
import org.apache.flink.runtime.rest.handler.HandlerRequest;
import org.apache.flink.runtime.rest.handler.RestHandlerException;
import org.apache.flink.runtime.rest.handler.legacy.ExecutionGraphCache;
import org.apache.flink.runtime.rest.messages.EmptyRequestBody;
import org.apache.flink.runtime.rest.messages.JobMessageParameters;
import org.apache.flink.runtime.rest.messages.MessageHeaders;
import org.apache.flink.runtime.rest.messages.job.JobDeploymentInfo;
import org.apache.flink.runtime.webmonitor.RestfulGateway;
import org.apache.flink.runtime.webmonitor.retriever.GatewayRetriever;
import org.apache.flink.util.Preconditions;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executor;
import java.util.stream.Collectors;

/** Handler returning the details for the specified job's deployment status. */
public class JobDeploymentDetailsHandler
        extends AbstractAccessExecutionGraphHandler<JobDeploymentInfo, JobMessageParameters> {

    public JobDeploymentDetailsHandler(
            GatewayRetriever<? extends RestfulGateway> leaderRetriever,
            Time timeout,
            Map<String, String> responseHeaders,
            MessageHeaders<EmptyRequestBody, JobDeploymentInfo, JobMessageParameters>
                    messageHeaders,
            ExecutionGraphCache executionGraphCache,
            Executor executor) {
        super(
                leaderRetriever,
                timeout,
                responseHeaders,
                messageHeaders,
                executionGraphCache,
                executor);
    }

    @Override
    protected JobDeploymentInfo handleRequest(
            HandlerRequest<EmptyRequestBody> request, AccessExecutionGraph executionGraph)
            throws RestHandlerException {
        return createJobDeploymentInfo(executionGraph);
    }

    private static JobDeploymentInfo createJobDeploymentInfo(AccessExecutionGraph executionGraph) {
        if (!executionGraph.getState().equals(JobStatus.RUNNING)) {
            return new JobDeploymentInfo(Collections.emptyList());
        }
        Map<ResourceID, Map<JobVertexID, List<Integer>>> taskVerticesDeploymentInfo =
                new HashMap<>();
        executionGraph
                .getAllExecutionVertices()
                .forEach(
                        accessExecutionVertex -> {
                            final int subIndex = accessExecutionVertex.getParallelSubtaskIndex();
                            final List<AccessExecution> accessExecution =
                                    new ArrayList<>(accessExecutionVertex.getCurrentExecutions());
                            Preconditions.checkState(accessExecution.size() == 1);
                            JobVertexID jobVertexId =
                                    accessExecution.get(0).getAttemptId().getJobVertexId();
                            ResourceID taskManagerId =
                                    accessExecution
                                            .get(0)
                                            .getAssignedResourceLocation()
                                            .getResourceID();
                            taskVerticesDeploymentInfo
                                    .computeIfAbsent(taskManagerId, ignored -> new HashMap<>())
                                    .computeIfAbsent(jobVertexId, ignored -> new ArrayList<>())
                                    .add(subIndex);
                        });
        List<JobDeploymentInfo.TaskManagerAllocationInfo> allocationInfos =
                taskVerticesDeploymentInfo.entrySet().stream()
                        .map(
                                entry ->
                                        new JobDeploymentInfo.TaskManagerAllocationInfo(
                                                entry.getKey(), entry.getValue()))
                        .collect(Collectors.toList());
        return new JobDeploymentInfo(allocationInfos);
    }
}
