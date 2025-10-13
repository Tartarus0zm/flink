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

package org.apache.flink.runtime.rest.handler.job.update;

import org.apache.flink.api.common.JobID;
import org.apache.flink.api.common.time.Time;
import org.apache.flink.runtime.jobgraph.JobGraph;
import org.apache.flink.runtime.jobgraph.JobGraphTestUtils;
import org.apache.flink.runtime.jobgraph.JobVertex;
import org.apache.flink.runtime.rest.handler.HandlerRequest;
import org.apache.flink.runtime.rest.handler.HandlerRequestException;
import org.apache.flink.runtime.rest.messages.EmptyRequestBody;
import org.apache.flink.runtime.rest.messages.JobIDPathParameter;
import org.apache.flink.runtime.rest.messages.job.metrics.JobUpdateHistoryMessageParameters;
import org.apache.flink.runtime.rest.messages.job.update.JobBatchUpdateHeaders;
import org.apache.flink.runtime.rest.messages.job.update.JobBatchUpdateRequest;
import org.apache.flink.runtime.rest.messages.job.update.JobConfigUpdateRequestV2;
import org.apache.flink.runtime.rest.messages.job.update.JobReplaceRequest;
import org.apache.flink.runtime.rest.messages.job.update.JobRescaleRequestV2;
import org.apache.flink.runtime.rest.messages.job.update.JobUpdateHistoryV2;
import org.apache.flink.runtime.rest.messages.job.update.JobUpdateRequestAndStatusV2;
import org.apache.flink.runtime.rest.messages.job.update.JobUpdateRequestIdFilterParameter;
import org.apache.flink.runtime.rest.messages.job.update.JobUpdateRequestStatus;
import org.apache.flink.runtime.rest.messages.job.update.JobUpdateRequestV2;
import org.apache.flink.runtime.rest.messages.job.update.JobUpdateResponseV2;
import org.apache.flink.runtime.rest.messages.job.update.JobUpdateStatusMessageParametersV2;
import org.apache.flink.runtime.update.JobUpdateActionsAndStatus;
import org.apache.flink.runtime.update.JobUpdateRequestResult;
import org.apache.flink.runtime.update.JobUpdateStatus;
import org.apache.flink.runtime.webmonitor.RestfulGateway;
import org.apache.flink.runtime.webmonitor.TestingRestfulGateway;
import org.apache.flink.runtime.webmonitor.retriever.GatewayRetriever;
import org.apache.flink.util.TestLogger;

import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.io.File;
import java.io.ObjectOutputStream;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;

/**
 * Test for {@link JobBatchUpdateHandler}, {@link JobUpdateRequestAndStatusV2Handler} and {@link
 * JobUpdateHistoryV2Handler} .
 */
public class JobBatchUpdateHandlersTest extends TestLogger {

    private static final Time TIMEOUT = Time.seconds(10);

    private static final JobID JOB_ID = new JobID();
    @Rule public final TemporaryFolder tempFolder = new TemporaryFolder();
    private GatewayRetriever<RestfulGateway> leaderRetriever;
    private JobUpdateRequestAndStatusV2Handler jobUpdateRequestAndStatusHandler;
    private JobUpdateHistoryV2Handler jobUpdateHistoryHandler;
    private Map<Integer, JobUpdateActionsAndStatus> jobUpdateActionsMap;
    private AtomicInteger nextJobUpdateRequestId;
    private TestingRestfulGateway testingRestfulGateway;
    private JobBatchUpdateHandler jobBatchUpdateHandler;

    private static void writeJobGraphToFile(JobGraph jobGraph, File file) throws Exception {
        try (ObjectOutputStream oos =
                new ObjectOutputStream(Files.newOutputStream(file.toPath()))) {
            oos.writeObject(jobGraph);
        }
    }

    private static HandlerRequest<JobBatchUpdateRequest> triggerUpdateRequest(
            JobBatchUpdateRequest jobBatchUpdateRequest) throws HandlerRequestException {
        return HandlerRequest.resolveParametersAndCreate(
                jobBatchUpdateRequest,
                new JobUpdateStatusMessageParametersV2(),
                Collections.singletonMap(JobIDPathParameter.KEY, JOB_ID.toString()),
                Collections.emptyMap(),
                Collections.emptyList());
    }

    private static HandlerRequest<JobBatchUpdateRequest> triggerUpdateRequest(
            JobBatchUpdateRequest jobBatchUpdateRequest, Collection<File> uploadFiles)
            throws HandlerRequestException {
        return HandlerRequest.resolveParametersAndCreate(
                jobBatchUpdateRequest,
                new JobUpdateStatusMessageParametersV2(),
                Collections.singletonMap(JobIDPathParameter.KEY, JOB_ID.toString()),
                Collections.emptyMap(),
                uploadFiles);
    }

    private static HandlerRequest<EmptyRequestBody> getJobUpdateStatusHandlerRequest(int requestId)
            throws HandlerRequestException {
        final Map<String, List<String>> queryParameters = new HashMap<>();
        queryParameters.put(
                JobUpdateRequestIdFilterParameter.QUERY_PARAMETER_NAME,
                Collections.singletonList(String.valueOf(requestId)));

        return HandlerRequest.resolveParametersAndCreate(
                EmptyRequestBody.getInstance(),
                new JobUpdateStatusMessageParametersV2(),
                Collections.emptyMap(),
                queryParameters,
                Collections.emptyList());
    }

    private static HandlerRequest<EmptyRequestBody> getJobUpdateHistoryHandlerRequest()
            throws HandlerRequestException {
        final Map<String, List<String>> queryParameters = new HashMap<>();
        queryParameters.put("jobId", Collections.emptyList());
        queryParameters.put("size", Collections.emptyList());

        return HandlerRequest.resolveParametersAndCreate(
                EmptyRequestBody.getInstance(),
                new JobUpdateHistoryMessageParameters(),
                Collections.emptyMap(),
                queryParameters,
                Collections.emptyList());
    }

    private static HandlerRequest<EmptyRequestBody> getJobUpdateHistoryHandlerRequest(
            JobID jobId, int size) throws HandlerRequestException {
        final Map<String, List<String>> queryParameters = new HashMap<>();
        queryParameters.put("jobId", Collections.singletonList(jobId.toHexString()));
        queryParameters.put("size", Collections.singletonList(String.valueOf(size)));

        return HandlerRequest.resolveParametersAndCreate(
                EmptyRequestBody.getInstance(),
                new JobUpdateHistoryMessageParameters(),
                Collections.emptyMap(),
                queryParameters,
                Collections.emptyList());
    }

    @Before
    public void setUp() throws Exception {
        leaderRetriever = () -> CompletableFuture.completedFuture(null);

        jobUpdateRequestAndStatusHandler =
                new JobUpdateRequestAndStatusV2Handler(
                        leaderRetriever, TIMEOUT, Collections.emptyMap());
        jobUpdateHistoryHandler =
                new JobUpdateHistoryV2Handler(leaderRetriever, TIMEOUT, Collections.emptyMap());
        jobUpdateActionsMap = new LinkedHashMap<>();
        nextJobUpdateRequestId = new AtomicInteger(0);
        testingRestfulGateway =
                new TestingRestfulGateway.Builder()
                        .setUpdateJobFunction(
                                (jobId, actions) -> {
                                    int requestId = nextJobUpdateRequestId.getAndIncrement();
                                    jobUpdateActionsMap.put(
                                            requestId,
                                            new JobUpdateActionsAndStatus(actions, requestId));
                                    return CompletableFuture.completedFuture(
                                            new JobUpdateRequestResult(
                                                    0, JobUpdateRequestStatus.SUCCEEDED));
                                })
                        .setGetJobUpdateActionsFunctionV2(
                                requestId ->
                                        CompletableFuture.completedFuture(
                                                jobUpdateActionsMap.get(requestId)))
                        .setGetAllJobUpdateActionsFunction(
                                (id, size) ->
                                        CompletableFuture.completedFuture(
                                                jobUpdateActionsMap.entrySet().stream()
                                                        .sorted(
                                                                Comparator.comparingInt(
                                                                        Map.Entry::getKey))
                                                        .limit(size)
                                                        .map(Map.Entry::getValue)
                                                        .collect(Collectors.toList())))
                        .setGetAllJobUpdateActionsFunctionV2(
                                () ->
                                        CompletableFuture.completedFuture(
                                                jobUpdateActionsMap.values()))
                        .build();

        jobBatchUpdateHandler =
                new JobBatchUpdateHandler(
                        leaderRetriever,
                        TIMEOUT,
                        Collections.emptyMap(),
                        JobBatchUpdateHeaders.getInstance());
    }

    @Test
    public void testJobRescaleRequest() throws Exception {
        JobRescaleRequestV2 jobRescaleRequest = new JobRescaleRequestV2(10, Collections.emptyMap());
        JobBatchUpdateRequest request =
                new JobBatchUpdateRequest(
                        "requestFrom",
                        "reason",
                        Collections.singletonList(jobRescaleRequest),
                        JOB_ID.toString(),
                        new HashMap<>());
        CompletableFuture<JobUpdateResponseV2> updateFuture =
                jobBatchUpdateHandler.handleRequest(
                        triggerUpdateRequest(request), testingRestfulGateway);

        JobUpdateResponseV2 responseV2 = updateFuture.get();
        assertEquals(responseV2.getRequestStatus(), JobUpdateRequestStatus.SUCCEEDED);
        assertNull(responseV2.getRejectionCause());
        assertNull(responseV2.getRejectionReason());
        int requestId = responseV2.getRequestId();

        JobUpdateRequestAndStatusV2 jobUpdateRequestAndStatus =
                jobUpdateRequestAndStatusHandler
                        .handleRequest(
                                getJobUpdateStatusHandlerRequest(requestId), testingRestfulGateway)
                        .get();
        JobUpdateHistoryV2 jobUpdateHistory =
                jobUpdateHistoryHandler
                        .handleRequest(getJobUpdateHistoryHandlerRequest(), testingRestfulGateway)
                        .get();
        // verify JobUpdateRequest
        JobBatchUpdateRequest batchUpdateRequest =
                jobUpdateRequestAndStatus.getJobBatchUpdateRequest();
        JobUpdateRequestV2 request1 = batchUpdateRequest.getRequests().get(0);
        assertEquals(request1, jobRescaleRequest);
        assertEquals(jobUpdateRequestAndStatus.getStatus(), JobUpdateStatus.IN_PROGRESS.name());

        // verify JobUpdateRequestHistory
        List<JobUpdateRequestAndStatusV2> jobUpdateRequests =
                jobUpdateHistory.getJobUpdateRequests();
        assertEquals(jobUpdateRequests.size(), 1);
        JobUpdateRequestAndStatusV2 requestAndStatus = jobUpdateRequests.get(0);
        JobUpdateRequestV2 request2 =
                requestAndStatus.getJobBatchUpdateRequest().getRequests().get(0);
        assertEquals(request1, request2);
        assertEquals(
                jobUpdateRequestAndStatus.getRequestId(), jobUpdateRequests.get(0).getRequestId());
        assertEquals(jobUpdateRequestAndStatus.getStatus(), requestAndStatus.getStatus());
    }

    @Test
    public void testJobConfigUpdateRequest() throws Exception {
        Map<String, String> config = new HashMap<>();
        config.put("execution.checkpointing.interval", "5min");
        JobConfigUpdateRequestV2 configUpdateRequest = new JobConfigUpdateRequestV2(config);
        JobBatchUpdateRequest request =
                new JobBatchUpdateRequest(
                        "requestFrom",
                        "reason",
                        Collections.singletonList(configUpdateRequest),
                        JOB_ID.toString(),
                        new HashMap<>());
        CompletableFuture<JobUpdateResponseV2> updateFuture =
                jobBatchUpdateHandler.handleRequest(
                        triggerUpdateRequest(request), testingRestfulGateway);

        JobUpdateResponseV2 responseV2 = updateFuture.get();
        assertEquals(responseV2.getRequestStatus(), JobUpdateRequestStatus.SUCCEEDED);
        assertNull(responseV2.getRejectionCause());
        assertNull(responseV2.getRejectionReason());

        int requestId = responseV2.getRequestId();
        JobUpdateRequestAndStatusV2 jobUpdateRequestAndStatus =
                jobUpdateRequestAndStatusHandler
                        .handleRequest(
                                getJobUpdateStatusHandlerRequest(requestId), testingRestfulGateway)
                        .get();
        JobUpdateHistoryV2 jobUpdateHistory =
                jobUpdateHistoryHandler
                        .handleRequest(getJobUpdateHistoryHandlerRequest(), testingRestfulGateway)
                        .get();

        // verify JobUpdateRequest
        JobUpdateRequestV2 request1 =
                jobUpdateRequestAndStatus.getJobBatchUpdateRequest().getRequests().get(0);
        assertEquals(request1, request.getRequests().get(0));
        assertEquals(jobUpdateRequestAndStatus.getStatus(), JobUpdateStatus.IN_PROGRESS.name());

        // verify JobUpdateRequestHistory
        List<JobUpdateRequestAndStatusV2> jobUpdateRequests =
                jobUpdateHistory.getJobUpdateRequests();
        assertEquals(jobUpdateRequests.size(), 1);
        JobUpdateRequestAndStatusV2 requestAndStatus = jobUpdateRequests.get(0);
        JobUpdateRequestV2 request2 =
                requestAndStatus.getJobBatchUpdateRequest().getRequests().get(0);
        assertEquals(request1, request2);
        assertEquals(
                jobUpdateRequestAndStatus.getRequestId(), jobUpdateRequests.get(0).getRequestId());
        assertEquals(jobUpdateRequestAndStatus.getStatus(), requestAndStatus.getStatus());
    }

    @Test
    public void testJobReplaceRequest() throws Exception {
        File file = tempFolder.newFile();
        JobGraph jobGraph = createJobGraph();
        writeJobGraphToFile(jobGraph, file);
        JobReplaceRequest replaceRequest = new JobReplaceRequest(file.getName());
        JobBatchUpdateRequest request =
                new JobBatchUpdateRequest(
                        "requestFrom",
                        "reason",
                        Collections.singletonList(replaceRequest),
                        jobGraph.getJobID().toHexString(),
                        new HashMap<>());
        CompletableFuture<JobUpdateResponseV2> updateFuture =
                jobBatchUpdateHandler.handleRequest(
                        triggerUpdateRequest(request, Collections.singleton(file)),
                        testingRestfulGateway);

        JobUpdateResponseV2 responseV2 = updateFuture.get();
        assertEquals(responseV2.getRequestStatus(), JobUpdateRequestStatus.SUCCEEDED);
        assertNull(responseV2.getRejectionCause());
        assertNull(responseV2.getRejectionReason());

        int requestId = responseV2.getRequestId();
        JobUpdateRequestAndStatusV2 jobUpdateRequestAndStatus =
                jobUpdateRequestAndStatusHandler
                        .handleRequest(
                                getJobUpdateStatusHandlerRequest(requestId), testingRestfulGateway)
                        .get();
        JobUpdateHistoryV2 jobUpdateHistory =
                jobUpdateHistoryHandler
                        .handleRequest(getJobUpdateHistoryHandlerRequest(), testingRestfulGateway)
                        .get();

        // verify JobUpdateRequest
        JobUpdateRequestV2 request1 =
                jobUpdateRequestAndStatus.getJobBatchUpdateRequest().getRequests().get(0);
        assertEquals(request1, request.getRequests().get(0));
        assertEquals(jobUpdateRequestAndStatus.getStatus(), JobUpdateStatus.IN_PROGRESS.name());

        // verify JobUpdateRequestHistory
        List<JobUpdateRequestAndStatusV2> jobUpdateRequests =
                jobUpdateHistory.getJobUpdateRequests();
        assertEquals(jobUpdateRequests.size(), 1);
        JobUpdateRequestAndStatusV2 requestAndStatus = jobUpdateRequests.get(0);
        JobUpdateRequestV2 request2 =
                requestAndStatus.getJobBatchUpdateRequest().getRequests().get(0);
        assertEquals(request1, request2);
        assertEquals(
                jobUpdateRequestAndStatus.getRequestId(), jobUpdateRequests.get(0).getRequestId());
        assertEquals(jobUpdateRequestAndStatus.getStatus(), requestAndStatus.getStatus());
    }

    @Test
    public void testJobBatchUpdateRequest() throws Exception {
        Map<String, String> config = new HashMap<>();
        config.put("execution.checkpointing.interval", "5min");
        JobConfigUpdateRequestV2 configUpdateRequest = new JobConfigUpdateRequestV2(config);
        JobRescaleRequestV2 jobRescaleRequest = new JobRescaleRequestV2(10, Collections.emptyMap());
        File file = tempFolder.newFile();
        JobGraph jobGraph = createJobGraph();
        writeJobGraphToFile(jobGraph, file);
        JobReplaceRequest replaceRequest = new JobReplaceRequest(file.getName());

        List<JobUpdateRequestV2> requestList = new ArrayList<>();
        requestList.add(configUpdateRequest);
        requestList.add(jobRescaleRequest);
        requestList.add(replaceRequest);
        JobBatchUpdateRequest request =
                new JobBatchUpdateRequest(
                        "requestFrom",
                        "reason",
                        requestList,
                        jobGraph.getJobID().toHexString(),
                        new HashMap<>());
        CompletableFuture<JobUpdateResponseV2> updateFuture =
                jobBatchUpdateHandler.handleRequest(
                        triggerUpdateRequest(request, Collections.singleton(file)),
                        testingRestfulGateway);

        JobUpdateResponseV2 responseV2 = updateFuture.get();
        assertEquals(responseV2.getRequestStatus(), JobUpdateRequestStatus.SUCCEEDED);
        assertNull(responseV2.getRejectionCause());
        assertNull(responseV2.getRejectionReason());

        int requestId = responseV2.getRequestId();
        JobUpdateRequestAndStatusV2 jobUpdateRequestAndStatus =
                jobUpdateRequestAndStatusHandler
                        .handleRequest(
                                getJobUpdateStatusHandlerRequest(requestId), testingRestfulGateway)
                        .get();
        JobUpdateHistoryV2 jobUpdateHistory =
                jobUpdateHistoryHandler
                        .handleRequest(getJobUpdateHistoryHandlerRequest(), testingRestfulGateway)
                        .get();

        // verify JobUpdateRequest
        JobBatchUpdateRequest request1 = jobUpdateRequestAndStatus.getJobBatchUpdateRequest();
        assertEquals(request1, request);
        assertEquals(jobUpdateRequestAndStatus.getStatus(), JobUpdateStatus.IN_PROGRESS.name());

        // verify JobUpdateRequestHistory
        List<JobUpdateRequestAndStatusV2> jobUpdateRequests =
                jobUpdateHistory.getJobUpdateRequests();
        assertEquals(jobUpdateRequests.size(), 1);
        JobUpdateRequestAndStatusV2 requestAndStatus = jobUpdateRequests.get(0);
        JobBatchUpdateRequest request2 = requestAndStatus.getJobBatchUpdateRequest();
        assertEquals(request1, request2);
        assertEquals(
                jobUpdateRequestAndStatus.getRequestId(), jobUpdateRequests.get(0).getRequestId());
        assertEquals(jobUpdateRequestAndStatus.getStatus(), requestAndStatus.getStatus());
    }

    @Test
    public void testJobUpdateHistoryRequestWithParameters() throws Exception {
        JobRescaleRequestV2 jobRescaleRequest = new JobRescaleRequestV2(10, Collections.emptyMap());
        JobBatchUpdateRequest request1 =
                new JobBatchUpdateRequest(
                        "requestFrom",
                        "reason",
                        Collections.singletonList(jobRescaleRequest),
                        JOB_ID.toString(),
                        new HashMap<>());
        jobBatchUpdateHandler
                .handleRequest(triggerUpdateRequest(request1), testingRestfulGateway)
                .get();

        Map<String, String> config = new HashMap<>();
        config.put("execution.checkpointing.interval", "5min");
        JobConfigUpdateRequestV2 configUpdateRequest = new JobConfigUpdateRequestV2(config);
        JobBatchUpdateRequest request2 =
                new JobBatchUpdateRequest(
                        "requestFrom",
                        "reason",
                        Collections.singletonList(configUpdateRequest),
                        JOB_ID.toString(),
                        new HashMap<>());
        jobBatchUpdateHandler
                .handleRequest(triggerUpdateRequest(request2), testingRestfulGateway)
                .get();

        // verify no parameters
        JobUpdateHistoryV2 jobUpdateHistory =
                jobUpdateHistoryHandler
                        .handleRequest(getJobUpdateHistoryHandlerRequest(), testingRestfulGateway)
                        .get();
        List<JobUpdateRequestAndStatusV2> jobUpdateRequests =
                jobUpdateHistory.getJobUpdateRequests();
        assertEquals(jobUpdateRequests.size(), 2);
        assertEquals(jobUpdateRequests.get(0).getJobBatchUpdateRequest(), request1);
        assertEquals(jobUpdateRequests.get(1).getJobBatchUpdateRequest(), request2);

        // verify size lower than requests
        jobUpdateHistory =
                jobUpdateHistoryHandler
                        .handleRequest(
                                getJobUpdateHistoryHandlerRequest(JOB_ID, 1), testingRestfulGateway)
                        .get();
        jobUpdateRequests = jobUpdateHistory.getJobUpdateRequests();
        assertEquals(jobUpdateRequests.size(), 1);
        assertEquals(jobUpdateRequests.get(0).getJobBatchUpdateRequest(), request1);

        // verify size higher than requests
        jobUpdateHistory =
                jobUpdateHistoryHandler
                        .handleRequest(
                                getJobUpdateHistoryHandlerRequest(JOB_ID, 3), testingRestfulGateway)
                        .get();
        jobUpdateRequests = jobUpdateHistory.getJobUpdateRequests();
        assertEquals(jobUpdateRequests.size(), 2);
        assertEquals(jobUpdateRequests.get(0).getJobBatchUpdateRequest(), request1);
        assertEquals(jobUpdateRequests.get(1).getJobBatchUpdateRequest(), request2);
    }

    private JobGraph createJobGraph() {
        JobVertex jobVertex = new JobVertex("v1");
        return JobGraphTestUtils.streamingJobGraph(jobVertex);
    }
}
