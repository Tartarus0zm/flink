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
import org.apache.flink.configuration.Configuration;
import org.apache.flink.runtime.jobgraph.JobGraph;
import org.apache.flink.runtime.jobgraph.JobGraphTestUtils;
import org.apache.flink.runtime.jobgraph.JobVertex;
import org.apache.flink.runtime.jobgraph.JobVertexID;
import org.apache.flink.runtime.rest.handler.RestHandlerException;
import org.apache.flink.runtime.rest.handler.job.JobUpdateActionTranslator;
import org.apache.flink.runtime.rest.messages.job.update.JobBatchUpdateRequest;
import org.apache.flink.runtime.rest.messages.job.update.JobConfigUpdateRequestV2;
import org.apache.flink.runtime.rest.messages.job.update.JobReplaceRequest;
import org.apache.flink.runtime.rest.messages.job.update.JobRescaleRequestV2;
import org.apache.flink.runtime.rest.messages.job.update.JobUpdateRequestAndStatusV2;
import org.apache.flink.runtime.rest.messages.job.update.JobUpdateRequestV2;
import org.apache.flink.runtime.update.FailureSeverity;
import org.apache.flink.runtime.update.JobUpdateActions;
import org.apache.flink.runtime.update.JobUpdateActionsAndStatus;
import org.apache.flink.runtime.update.JobUpdateOptions;
import org.apache.flink.runtime.update.action.JobConfigUpdateAction;
import org.apache.flink.runtime.update.action.JobRescaleAction;
import org.apache.flink.runtime.update.action.JobUpdateAction;
import org.apache.flink.runtime.update.action.JobVertexRescaleAction;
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
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;

/** Test for {@link JobUpdateActionTranslator}. */
public class JobUpdateActionTranslatorTest extends TestLogger {

    @Rule public final TemporaryFolder tempFolder = new TemporaryFolder();
    private Map<String, Integer> vertexParallelism;
    private JobVertexID jobVertexId;
    private Map<String, String> configuration;
    private Map<String, String> requestConfig;

    private static void writeJobGraphToFile(JobGraph jobGraph, File file) throws Exception {
        try (ObjectOutputStream oos =
                new ObjectOutputStream(Files.newOutputStream(file.toPath()))) {
            oos.writeObject(jobGraph);
        }
    }

    @Before
    public void setUp() throws Exception {
        vertexParallelism = new HashMap<>();
        jobVertexId = new JobVertexID();
        vertexParallelism.put(jobVertexId.toHexString(), 15);
        configuration = new HashMap<>();
        configuration.put("parallelism.default", "10");
        configuration.put("execution.checkpointing.interval", "10min");
        requestConfig = new HashMap<>();
        requestConfig.put(JobUpdateOptions.FIELD_NAME_PRE_ALLOCATE_RESOURCES_TIMEOUT, "1");
        requestConfig.put(JobUpdateOptions.FIELD_NAME_PRE_ALLOCATE_RESOURCES_ENABLED, "true");
        requestConfig.put(JobUpdateOptions.FIELD_NAME_TRIGGER_CHECKPOINT, "FORCED");
        requestConfig.put(JobUpdateOptions.FIELD_NAME_LAZY_RESTORE_STATE_ENABLED, "false");
    }

    @Test
    public void testTranslateToActionsV2() throws Exception {
        JobRescaleRequestV2 rescaleRequest = new JobRescaleRequestV2(10, vertexParallelism);
        JobConfigUpdateRequestV2 configUpdateRequest = new JobConfigUpdateRequestV2(configuration);

        File file = tempFolder.newFile();
        writeJobGraphToFile(createJobGraph(), file);

        JobReplaceRequest replaceRequest = new JobReplaceRequest(file.getName());
        List<JobUpdateRequestV2> list = new ArrayList<>();
        list.add(rescaleRequest);
        list.add(configUpdateRequest);
        list.add(replaceRequest);
        JobBatchUpdateRequest request =
                new JobBatchUpdateRequest(
                        "requestFrom", "reason", list, new JobID().toString(), requestConfig);
        testTranslateToActionsInternal(request, Collections.singleton(file));
    }

    private JobGraph createJobGraph() {
        JobVertex jobVertex = new JobVertex("v1");
        return JobGraphTestUtils.streamingJobGraph(jobVertex);
    }

    private void testTranslateToActionsInternal(
            JobBatchUpdateRequest request, Collection<File> uploadFiles)
            throws RestHandlerException {
        JobUpdateActions actions =
                JobUpdateActionTranslator.translateToActions(request, uploadFiles);
        assertEquals(request.getRequestFrom(), actions.getRequestFrom());
        assertEquals(request.getReason(), actions.getReason());
        Configuration config = actions.getConfiguration();
        assertNotNull(actions.getReplacementJobGraph());
        assertEquals(
                config.getBoolean(JobUpdateOptions.HOT_UPDATE_LAZY_RESTORE_STATE_ENABLED),
                Boolean.valueOf(
                        requestConfig.get(JobUpdateOptions.FIELD_NAME_LAZY_RESTORE_STATE_ENABLED)));
        assertEquals(
                config.getBoolean(JobUpdateOptions.HOT_UPDATE_PRE_ALLOCATE_RESOURCES_ENABLED),
                Boolean.valueOf(
                        requestConfig.get(
                                JobUpdateOptions.FIELD_NAME_PRE_ALLOCATE_RESOURCES_ENABLED)));
        assertEquals(
                config.get(JobUpdateOptions.HOT_UPDATE_TRIGGER_CHECKPOINT),
                Enum.valueOf(
                        JobUpdateOptions.CheckpointTriggerType.class,
                        requestConfig.get(JobUpdateOptions.FIELD_NAME_TRIGGER_CHECKPOINT)));
        assertEquals(
                config.getLong(JobUpdateOptions.HOT_UPDATE_PRE_ALLOCATE_RESOURCES_TIMEOUT),
                Long.parseLong(
                        requestConfig.get(
                                JobUpdateOptions.FIELD_NAME_PRE_ALLOCATE_RESOURCES_TIMEOUT)));
        for (JobUpdateRequestV2 requestRequest : request.getRequests()) {
            if (requestRequest instanceof JobRescaleRequestV2) {
                JobRescaleRequestV2 rescaleRequest = (JobRescaleRequestV2) requestRequest;
                Map<String, Integer> vertexMap = new HashMap<>();
                for (JobUpdateAction updateAction : actions.getUpdateActions()) {
                    if (updateAction instanceof JobVertexRescaleAction) {
                        JobVertexRescaleAction vertexRescaleAction =
                                (JobVertexRescaleAction) updateAction;
                        vertexMap.put(
                                vertexRescaleAction.getJobVertexId().toHexString(),
                                vertexRescaleAction.getNewParallelism());
                    } else if (updateAction instanceof JobRescaleAction) {
                        JobRescaleAction jobRescaleAction = (JobRescaleAction) updateAction;
                        assertNotNull(rescaleRequest.getJobParallelism());
                        assertEquals(
                                (int) rescaleRequest.getJobParallelism(),
                                jobRescaleAction.getNewParallelism());
                    }
                }
                assertEquals(vertexMap, rescaleRequest.getVertexParallelism());
            } else if (requestRequest instanceof JobConfigUpdateRequestV2) {
                for (JobUpdateAction updateAction : actions.getUpdateActions()) {
                    if (updateAction instanceof JobConfigUpdateAction) {
                        assertEquals(
                                ((JobConfigUpdateAction) updateAction).getConfiguration().toMap(),
                                configuration);
                    }
                }
            }
        }
    }

    @Test
    public void testTranslateToRequestV2() {
        List<JobUpdateAction> list = new ArrayList<>();
        HashSet<String> skipJobVertices = new HashSet<>();
        skipJobVertices.add(jobVertexId.toHexString());
        list.add(new JobRescaleAction(10, skipJobVertices));
        list.add(new JobVertexRescaleAction(jobVertexId, 15));
        list.add(new JobConfigUpdateAction(configuration));
        testTranslateToRequestV2Internal(list);
    }

    private void testTranslateToRequestV2Internal(List<JobUpdateAction> list) {
        JobUpdateActions jobUpdateActions =
                new JobUpdateActions(
                        "requestFrom",
                        "reason",
                        new JobID(),
                        list,
                        Collections.emptyList(),
                        new Configuration());
        JobUpdateActionsAndStatus jobUpdateActionsAndStatus =
                new JobUpdateActionsAndStatus(jobUpdateActions, 123);
        jobUpdateActionsAndStatus.setFailure(new Throwable("test"), FailureSeverity.CRITICAL);
        validateRequest(jobUpdateActions, jobUpdateActionsAndStatus);
    }

    private void validateRequest(
            JobUpdateActions jobUpdateActions,
            JobUpdateActionsAndStatus jobUpdateActionsAndStatus) {
        JobUpdateRequestAndStatusV2 requestAndStatusV2 =
                JobUpdateActionTranslator.translateToJobUpdateRequestAndStatusV2(
                        jobUpdateActionsAndStatus);

        JobBatchUpdateRequest batchUpdateRequest = requestAndStatusV2.getJobBatchUpdateRequest();

        assertNotNull(batchUpdateRequest);
        assertEquals(batchUpdateRequest.getRequestFrom(), jobUpdateActions.getRequestFrom());
        assertEquals(batchUpdateRequest.getReason(), jobUpdateActions.getReason());
        for (JobUpdateRequestV2 request : batchUpdateRequest.getRequests()) {
            if (request instanceof JobRescaleRequestV2) {
                JobRescaleRequestV2 rescaleRequest = (JobRescaleRequestV2) request;
                assertNotNull(rescaleRequest.getJobParallelism());
                assertEquals(10, (int) rescaleRequest.getJobParallelism());
                assertEquals(rescaleRequest.getVertexParallelism(), vertexParallelism);
            } else if (request instanceof JobConfigUpdateRequestV2) {
                JobConfigUpdateRequestV2 configUpdateRequest = (JobConfigUpdateRequestV2) request;
                assertEquals(configUpdateRequest.getConfig(), configuration);
            }
        }

        // validate JobUpdateRequestAndStatusV2
        assertEquals(requestAndStatusV2.getRequestId(), jobUpdateActionsAndStatus.getRequestId());
        assertEquals(requestAndStatusV2.getStatus(), jobUpdateActionsAndStatus.getStatus().name());
        assertEquals(requestAndStatusV2.getTimestamp(), jobUpdateActionsAndStatus.getTimestamp());
        assertEquals(
                requestAndStatusV2.getJobUpdateDuration(),
                jobUpdateActionsAndStatus.getJobUpdateDuration());
        assertEquals(
                requestAndStatusV2.getJobDowntimeDuration(),
                jobUpdateActionsAndStatus.getJobDowntimeDuration());
        assertEquals(requestAndStatusV2.getFailureSeverity(), FailureSeverity.CRITICAL);
    }
}
