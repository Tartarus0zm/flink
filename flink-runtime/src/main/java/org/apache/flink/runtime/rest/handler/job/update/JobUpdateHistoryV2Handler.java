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
import org.apache.flink.runtime.rest.messages.EmptyRequestBody;
import org.apache.flink.runtime.rest.messages.job.metrics.JobIdFilterQueryParameter;
import org.apache.flink.runtime.rest.messages.job.metrics.JobUpdateHistoryMessageParameters;
import org.apache.flink.runtime.rest.messages.job.metrics.JobUpdateHistorySizeParameter;
import org.apache.flink.runtime.rest.messages.job.update.JobUpdateHistoryV2;
import org.apache.flink.runtime.rest.messages.job.update.JobUpdateHistoryV2Headers;
import org.apache.flink.runtime.update.JobUpdateActionsAndStatus;
import org.apache.flink.runtime.webmonitor.RestfulGateway;
import org.apache.flink.runtime.webmonitor.retriever.GatewayRetriever;

import org.apache.flink.shaded.netty4.io.netty.handler.codec.http.HttpResponseStatus;

import javax.annotation.Nonnull;

import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.stream.Collectors;

/** Handler which reports the update history of flink cluster. */
public class JobUpdateHistoryV2Handler
        extends AbstractRestHandler<
                RestfulGateway,
                EmptyRequestBody,
                JobUpdateHistoryV2,
                JobUpdateHistoryMessageParameters> {
    public JobUpdateHistoryV2Handler(
            GatewayRetriever<? extends RestfulGateway> leaderRetriever,
            Time timeout,
            Map<String, String> responseHeaders) {
        super(leaderRetriever, timeout, responseHeaders, JobUpdateHistoryV2Headers.getInstance());
    }

    @Override
    protected CompletableFuture<JobUpdateHistoryV2> handleRequest(
            @Nonnull HandlerRequest<EmptyRequestBody> request, @Nonnull RestfulGateway gateway)
            throws RestHandlerException {
        List<JobID> requestIds = request.getQueryParameter(JobIdFilterQueryParameter.class);
        if (requestIds.size() > 1) {
            throw new RestHandlerException(
                    "Multiple request job ids is not supported.", HttpResponseStatus.BAD_REQUEST);
        }

        List<Integer> historySizes = request.getQueryParameter(JobUpdateHistorySizeParameter.class);
        if (historySizes.size() > 1) {
            throw new RestHandlerException(
                    "Multiple request sizes is not supported.", HttpResponseStatus.BAD_REQUEST);
        }

        CompletableFuture<Collection<JobUpdateActionsAndStatus>> jobUpdateActions;
        if (requestIds.isEmpty()) {
            jobUpdateActions = gateway.getAllJobUpdateActions();
        } else {
            jobUpdateActions =
                    gateway.getAllJobUpdateActions(
                            requestIds.get(0),
                            historySizes.isEmpty() ? Integer.MAX_VALUE : historySizes.get(0));
        }

        return jobUpdateActions.handleAsync(
                (Collection<JobUpdateActionsAndStatus> actions, Throwable throwable) -> {
                    if (throwable != null) {
                        throw new CompletionException(throwable);
                    } else {
                        return new JobUpdateHistoryV2(
                                actions.stream()
                                        .map(
                                                JobUpdateActionTranslator
                                                        ::translateToJobUpdateRequestAndStatusV2)
                                        .collect(Collectors.toList()));
                    }
                });
    }
}
