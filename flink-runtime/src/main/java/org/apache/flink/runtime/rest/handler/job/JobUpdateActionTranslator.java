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

import org.apache.flink.configuration.Configuration;
import org.apache.flink.core.fs.Path;
import org.apache.flink.runtime.jobgraph.JobGraph;
import org.apache.flink.runtime.jobgraph.JobVertexID;
import org.apache.flink.runtime.rest.handler.RestHandlerException;
import org.apache.flink.runtime.rest.messages.job.update.JobBatchUpdateRequest;
import org.apache.flink.runtime.rest.messages.job.update.JobConfigUpdateRequestV2;
import org.apache.flink.runtime.rest.messages.job.update.JobReplaceRequest;
import org.apache.flink.runtime.rest.messages.job.update.JobRescaleRequestV2;
import org.apache.flink.runtime.rest.messages.job.update.JobUpdateRequestAndStatusV2;
import org.apache.flink.runtime.rest.messages.job.update.JobUpdateRequestV2;
import org.apache.flink.runtime.update.JobUpdateActions;
import org.apache.flink.runtime.update.JobUpdateActionsAndStatus;
import org.apache.flink.runtime.update.JobUpdateOptions;
import org.apache.flink.runtime.update.JobUpdateRequestType;
import org.apache.flink.runtime.update.action.JobConfigUpdateAction;
import org.apache.flink.runtime.update.action.JobGraphReplaceAction;
import org.apache.flink.runtime.update.action.JobRescaleAction;
import org.apache.flink.runtime.update.action.JobUpdateAction;
import org.apache.flink.runtime.update.action.JobVertexRescaleAction;
import org.apache.flink.util.ExceptionUtils;
import org.apache.flink.util.Preconditions;

import org.apache.flink.shaded.netty4.io.netty.handler.codec.http.HttpResponseStatus;

import java.io.File;
import java.io.ObjectInputStream;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletionException;

/** Utils class for the transformation of JobUpdateRequest and JobUpdateActions. */
public class JobUpdateActionTranslator {
    public static JobUpdateActions translateToActions(
            JobBatchUpdateRequest batchRequest, Collection<File> uploadFiles)
            throws RestHandlerException {
        List<JobUpdateAction> actionList = new ArrayList<>();
        for (JobUpdateRequestV2 request : batchRequest.getRequests()) {
            translateToActionsInternal(request, actionList, uploadFiles);
        }
        Preconditions.checkState(
                actionList.stream().filter(action -> action instanceof JobRescaleAction).count()
                        <= 1);
        Preconditions.checkState(
                actionList.stream()
                                .filter(action -> action instanceof JobConfigUpdateAction)
                                .count()
                        <= 1);
        Preconditions.checkState(
                actionList.stream()
                                .filter(action -> action instanceof JobGraphReplaceAction)
                                .count()
                        <= 1);

        Configuration requestConfig =
                JobUpdateOptions.createRequestConfiguration(batchRequest.getConfiguration());
        return new JobUpdateActions(
                batchRequest.getRequestFrom(),
                batchRequest.getReason(),
                batchRequest.getJobId(),
                actionList,
                batchRequest.getRequests(),
                requestConfig);
    }

    private static void translateToActionsInternal(
            JobUpdateRequestV2 request,
            List<JobUpdateAction> actionList,
            Collection<File> uploadFiles)
            throws RestHandlerException {
        if (request.getType() == JobUpdateRequestType.RESCALE_JOB) {
            translateToJobRescale((JobRescaleRequestV2) request, actionList);
        } else if (request.getType() == JobUpdateRequestType.UPDATE_CONFIG) {
            translateToJobConfigUpdate((JobConfigUpdateRequestV2) request, actionList);
        } else if (request.getType() == JobUpdateRequestType.REPLACE_JOB) {
            translateToJobReplace((JobReplaceRequest) request, actionList, uploadFiles);
        } else {
            throw new IllegalArgumentException("Unknown job update request: " + request);
        }
    }

    private static void translateToJobRescale(
            JobRescaleRequestV2 request, List<JobUpdateAction> actionList) {
        Integer jobParallelism = request.getJobParallelism();
        final Map<String, Integer> vertexParallelisms = request.getVertexParallelism();
        translateToJobRescaleActions(actionList, jobParallelism, vertexParallelisms);
    }

    private static void translateToJobRescaleActions(
            List<JobUpdateAction> actionList,
            Integer jobParallelism,
            Map<String, Integer> vertexParallelisms) {
        if (jobParallelism != null) {
            actionList.add(
                    new JobRescaleAction(
                            jobParallelism,
                            vertexParallelisms != null
                                    ? vertexParallelisms.keySet()
                                    : new HashSet<>()));
        }
        if (vertexParallelisms != null && !vertexParallelisms.isEmpty()) {
            for (Map.Entry<String, Integer> vertexParallelism : vertexParallelisms.entrySet()) {
                JobVertexID jobVertexId = JobVertexID.fromHexString(vertexParallelism.getKey());
                int newParallelism = vertexParallelism.getValue();
                actionList.add(new JobVertexRescaleAction(jobVertexId, newParallelism));
            }
        }
    }

    private static void translateToJobConfigUpdate(
            JobConfigUpdateRequestV2 request, List<JobUpdateAction> actionList) {
        actionList.add(new JobConfigUpdateAction(request.getConfig()));
    }

    private static void translateToJobReplace(
            JobReplaceRequest request,
            List<JobUpdateAction> actionList,
            Collection<File> uploadedFiles)
            throws RestHandlerException {
        JobGraph jobGraph = loadJobGraph(request, uploadedFiles);
        actionList.add(new JobGraphReplaceAction(jobGraph));
    }

    private static JobGraph loadJobGraph(
            JobReplaceRequest replaceRequest, Collection<File> uploadedFiles)
            throws RestHandlerException {
        String jobGraphFileName = replaceRequest.getJobGraphFileName();
        if (uploadedFiles.size() != 1) {
            throw new RestHandlerException(
                    "Now only support single file to hot update job",
                    HttpResponseStatus.BAD_REQUEST);
        }
        File jobGraphFile = uploadedFiles.iterator().next();
        if (!jobGraphFile.getName().equals(jobGraphFileName)) {
            throw new RestHandlerException(
                    String.format("Could not find the job graph file %s", jobGraphFileName),
                    HttpResponseStatus.BAD_REQUEST);
        }

        JobGraph jobGraph;
        Path path = Path.fromLocalFile(jobGraphFile);
        try (ObjectInputStream objectIn = new ObjectInputStream(path.getFileSystem().open(path))) {
            jobGraph = (JobGraph) objectIn.readObject();
        } catch (Exception e) {
            throw new CompletionException("Failed to deserialize JobGraph.", e);
        }
        return jobGraph;
    }

    public static JobUpdateRequestAndStatusV2 translateToJobUpdateRequestAndStatusV2(
            JobUpdateActionsAndStatus actionsAndStatus) {
        JobUpdateActions actions = actionsAndStatus.getJobUpdateActions();
        List<JobUpdateRequestV2> requests = actions.getRequests();
        JobBatchUpdateRequest request = null;
        if (requests != null) {
            request =
                    new JobBatchUpdateRequest(
                            actions.getRequestFrom(),
                            actions.getReason(),
                            requests,
                            actions.getJobId().toString(),
                            actions.getConfiguration().toMap());
        }

        return new JobUpdateRequestAndStatusV2(
                request,
                actionsAndStatus.getTimestamp(),
                actionsAndStatus.getFailure() != null
                        ? ExceptionUtils.stringifyException(actionsAndStatus.getFailure())
                        : null,
                actionsAndStatus.getStatus().name(),
                actionsAndStatus.getRequestId(),
                actionsAndStatus.getJobUpdateDuration(),
                actionsAndStatus.getFailureSeverity(),
                actionsAndStatus.getJobDowntimeDuration());
    }
}
