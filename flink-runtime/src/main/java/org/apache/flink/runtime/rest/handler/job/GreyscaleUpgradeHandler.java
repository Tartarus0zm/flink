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

import org.apache.flink.api.common.JobID;
import org.apache.flink.api.common.time.Time;
import org.apache.flink.runtime.jobgraph.JobVertexID;
import org.apache.flink.runtime.rest.handler.AbstractRestHandler;
import org.apache.flink.runtime.rest.handler.HandlerRequest;
import org.apache.flink.runtime.rest.handler.RestHandlerException;
import org.apache.flink.runtime.rest.messages.JobIDPathParameter;
import org.apache.flink.runtime.rest.messages.JobMessageParameters;
import org.apache.flink.runtime.rest.messages.MessageHeaders;
import org.apache.flink.runtime.rest.messages.job.GreyscaleUpgradeRequestBody;
import org.apache.flink.runtime.rest.messages.job.GreyscaleUpgradeResponseBody;
import org.apache.flink.runtime.webmonitor.RestfulGateway;
import org.apache.flink.runtime.webmonitor.retriever.GatewayRetriever;
import org.apache.flink.util.ExceptionUtils;
import org.apache.flink.util.Preconditions;
import org.apache.flink.util.StringUtils;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nonnull;

import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;

/** Handler which triggers the greyscale upgrade of the specified job. */
public class GreyscaleUpgradeHandler
        extends AbstractRestHandler<
                RestfulGateway,
                GreyscaleUpgradeRequestBody,
                GreyscaleUpgradeResponseBody,
                JobMessageParameters> {
    private static final Logger LOG = LoggerFactory.getLogger(GreyscaleUpgradeHandler.class);

    public GreyscaleUpgradeHandler(
            GatewayRetriever<? extends RestfulGateway> leaderRetriever,
            Time timeout,
            Map<String, String> responseHeaders,
            MessageHeaders<
                            GreyscaleUpgradeRequestBody,
                            GreyscaleUpgradeResponseBody,
                            JobMessageParameters>
                    messageHeaders) {
        super(leaderRetriever, timeout, responseHeaders, messageHeaders);
    }

    @Override
    protected CompletableFuture<GreyscaleUpgradeResponseBody> handleRequest(
            @Nonnull final HandlerRequest<GreyscaleUpgradeRequestBody> request,
            @Nonnull final RestfulGateway gateway)
            throws RestHandlerException {
        final JobID jobId =
                Preconditions.checkNotNull(request.getPathParameter(JobIDPathParameter.class));
        final String version = Preconditions.checkNotNull(request.getRequestBody().version);
        final Map<JobVertexID, List<Integer>> tasks =
                Preconditions.checkNotNull(request.getRequestBody().tasks);
        final Map<String, String> configs =
                Preconditions.checkNotNull(request.getRequestBody().configs);
        final String userJar = Preconditions.checkNotNull(request.getRequestBody().userJar);

        if (StringUtils.isNullOrWhitespaceOnly(version)) {
            return CompletableFuture.completedFuture(
                    new GreyscaleUpgradeResponseBody(false, "Version should not be empty."));
        }

        if (tasks.isEmpty()) {
            return CompletableFuture.completedFuture(
                    new GreyscaleUpgradeResponseBody(false, "No tasks found to be upgraded."));
        }

        if (StringUtils.isNullOrWhitespaceOnly(userJar) && configs.isEmpty()) {
            return CompletableFuture.completedFuture(
                    new GreyscaleUpgradeResponseBody(false, "Nothing found to be upgraded."));
        }

        LOG.info(
                "Start greyscale upgrade for job {} with version {} and tasks {}, userJar: {} config: {}.",
                jobId,
                version,
                tasks,
                configs,
                userJar);

        return gateway.greyscaleUpgradeJob(jobId, version, tasks, configs, userJar, timeout)
                .handle(
                        (ack, cause) -> {
                            if (cause != null) {
                                LOG.info(
                                        "Greyscale upgrade for job {} failed {}.",
                                        jobId,
                                        ExceptionUtils.stringifyException(cause));
                                return new GreyscaleUpgradeResponseBody(
                                        false, ExceptionUtils.stringifyException(cause));
                            }
                            return new GreyscaleUpgradeResponseBody(true, "none");
                        });
    }
}
