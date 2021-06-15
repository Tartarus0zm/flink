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

package org.apache.flink.runtime.rest.handler.job.checkpoints;

import org.apache.flink.api.common.JobID;
import org.apache.flink.api.common.time.Time;
import org.apache.flink.runtime.rest.handler.AbstractRestHandler;
import org.apache.flink.runtime.rest.handler.HandlerRequest;
import org.apache.flink.runtime.rest.handler.RestHandlerException;
import org.apache.flink.runtime.rest.messages.EmptyRequestBody;
import org.apache.flink.runtime.rest.messages.ErrorResponseBody;
import org.apache.flink.runtime.rest.messages.JobIDPathParameter;
import org.apache.flink.runtime.rest.messages.checkpoints.CheckpointTimeoutConfigQueryParameter;
import org.apache.flink.runtime.webmonitor.RestfulGateway;
import org.apache.flink.runtime.webmonitor.retriever.GatewayRetriever;

import javax.annotation.Nonnull;

import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;

/**
 * Handler which serves the checkpoint timeout configuration.
 */
public class CheckpointTimeoutHandler extends AbstractRestHandler<RestfulGateway, EmptyRequestBody, ErrorResponseBody, CheckpointTimeoutConfigMessageParameters> {

	public CheckpointTimeoutHandler(
		GatewayRetriever<? extends RestfulGateway> leaderRetriever,
		Time timeout,
		Map<String, String> responseHeaders) {
		super(
			leaderRetriever,
			timeout,
			responseHeaders,
			CheckpointTimeoutConfigHeaders.getInstance());
	}

	@Override
	protected CompletableFuture<ErrorResponseBody> handleRequest(@Nonnull HandlerRequest<EmptyRequestBody, CheckpointTimeoutConfigMessageParameters> request, @Nonnull RestfulGateway gateway) throws RestHandlerException {
		final JobID jobId = request.getPathParameter(JobIDPathParameter.class);
		final List<Long> queryParameter = request.getQueryParameter(CheckpointTimeoutConfigQueryParameter.class);

		if (queryParameter.isEmpty()) {
			return CompletableFuture.completedFuture(new ErrorResponseBody("No checkpointTimeout was specified."));
		}

		final long checkpointTimeout = queryParameter.get(0);

		CompletableFuture<ErrorResponseBody> resultFuture = gateway.configureJobCheckpointTimeout(jobId, checkpointTimeout, timeout);
		return resultFuture;
	}
}
