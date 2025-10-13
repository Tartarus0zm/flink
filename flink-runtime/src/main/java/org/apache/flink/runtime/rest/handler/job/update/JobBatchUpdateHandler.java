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
import org.apache.flink.runtime.rest.handler.AbstractRestHandler;
import org.apache.flink.runtime.rest.handler.HandlerRequest;
import org.apache.flink.runtime.rest.handler.RestHandlerException;
import org.apache.flink.runtime.rest.handler.job.JobUpdateActionTranslator;
import org.apache.flink.runtime.rest.messages.EmptyMessageParameters;
import org.apache.flink.runtime.rest.messages.MessageHeaders;
import org.apache.flink.runtime.rest.messages.job.update.JobBatchUpdateRequest;
import org.apache.flink.runtime.rest.messages.job.update.JobUpdateResponseV2;
import org.apache.flink.runtime.update.JobUpdateActions;
import org.apache.flink.runtime.webmonitor.RestfulGateway;
import org.apache.flink.runtime.webmonitor.retriever.GatewayRetriever;
import org.apache.flink.util.ExceptionUtils;

import javax.annotation.Nonnull;

import java.util.Map;
import java.util.concurrent.CompletableFuture;

/** Handler which triggers the batch update of the specified job. */
public class JobBatchUpdateHandler
        extends AbstractRestHandler<
                RestfulGateway,
                JobBatchUpdateRequest,
                JobUpdateResponseV2,
                EmptyMessageParameters> {

    public JobBatchUpdateHandler(
            GatewayRetriever<? extends RestfulGateway> leaderRetriever,
            Time timeout,
            Map<String, String> responseHeaders,
            MessageHeaders<JobBatchUpdateRequest, JobUpdateResponseV2, EmptyMessageParameters>
                    messageHeaders) {
        super(leaderRetriever, timeout, responseHeaders, messageHeaders);
    }

    @Override
    protected CompletableFuture<JobUpdateResponseV2> handleRequest(
            @Nonnull HandlerRequest<JobBatchUpdateRequest> request, @Nonnull RestfulGateway gateway)
            throws RestHandlerException {
        JobID jobId = request.getRequestBody().getJobId();
        JobUpdateActions jobUpdateActions =
                JobUpdateActionTranslator.translateToActions(
                        request.getRequestBody(), request.getUploadedFiles());
        return gateway.updateJob(jobId, jobUpdateActions)
                .thenApply(
                        result ->
                                new JobUpdateResponseV2(
                                        result.getRequestId(),
                                        result.getStatus(),
                                        result.getException() == null
                                                ? null
                                                : result.getException().getRejectionType(),
                                        result.getException() == null
                                                ? null
                                                : ExceptionUtils.stringifyException(
                                                        result.getException())));
    }
}
