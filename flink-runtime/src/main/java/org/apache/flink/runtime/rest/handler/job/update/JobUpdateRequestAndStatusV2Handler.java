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

import org.apache.flink.api.common.time.Time;
import org.apache.flink.runtime.rest.handler.AbstractRestHandler;
import org.apache.flink.runtime.rest.handler.HandlerRequest;
import org.apache.flink.runtime.rest.handler.RestHandlerException;
import org.apache.flink.runtime.rest.handler.job.JobUpdateActionTranslator;
import org.apache.flink.runtime.rest.messages.EmptyRequestBody;
import org.apache.flink.runtime.rest.messages.job.update.JobUpdateRequestAndStatusV2;
import org.apache.flink.runtime.rest.messages.job.update.JobUpdateRequestAndStatusV2Headers;
import org.apache.flink.runtime.rest.messages.job.update.JobUpdateRequestIdFilterParameter;
import org.apache.flink.runtime.rest.messages.job.update.JobUpdateStatusMessageParametersV2;
import org.apache.flink.runtime.update.JobUpdateActionsAndStatus;
import org.apache.flink.runtime.webmonitor.RestfulGateway;
import org.apache.flink.runtime.webmonitor.retriever.GatewayRetriever;

import org.apache.flink.shaded.netty4.io.netty.handler.codec.http.HttpResponseStatus;

import javax.annotation.Nonnull;

import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;

/** Handler which reports the status of the specified updating request. */
public class JobUpdateRequestAndStatusV2Handler
        extends AbstractRestHandler<
                RestfulGateway,
                EmptyRequestBody,
                JobUpdateRequestAndStatusV2,
                JobUpdateStatusMessageParametersV2> {
    public JobUpdateRequestAndStatusV2Handler(
            GatewayRetriever<? extends RestfulGateway> leaderRetriever,
            Time timeout,
            Map<String, String> responseHeaders) {
        super(
                leaderRetriever,
                timeout,
                responseHeaders,
                JobUpdateRequestAndStatusV2Headers.getInstance());
    }

    @Override
    protected CompletableFuture<JobUpdateRequestAndStatusV2> handleRequest(
            @Nonnull HandlerRequest<EmptyRequestBody> request, @Nonnull RestfulGateway gateway)
            throws RestHandlerException {
        List<Integer> requestIds =
                request.getQueryParameter(JobUpdateRequestIdFilterParameter.class);
        if (requestIds.size() != 1) {
            throw new RestHandlerException(
                    "The request id is not set or there are multiple request ids.",
                    HttpResponseStatus.BAD_REQUEST);
        }
        int requestId = requestIds.get(0);
        return gateway.getJobUpdateActions(requestId)
                .handleAsync(
                        (JobUpdateActionsAndStatus actionsAndStatus, Throwable throwable) -> {
                            if (throwable != null) {
                                throw new CompletionException(throwable);
                            } else {
                                return JobUpdateActionTranslator
                                        .translateToJobUpdateRequestAndStatusV2(actionsAndStatus);
                            }
                        });
    }
}
