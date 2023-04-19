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

package org.apache.flink.runtime.rest.handler.job.upgrade;

import org.apache.flink.api.common.JobID;
import org.apache.flink.api.common.time.Time;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.runtime.jobgraph.JobVertexID;
import org.apache.flink.runtime.messages.Acknowledge;
import org.apache.flink.runtime.messages.FlinkJobNotFoundException;
import org.apache.flink.runtime.rest.handler.AbstractRestHandler;
import org.apache.flink.runtime.rest.handler.HandlerRequest;
import org.apache.flink.runtime.rest.handler.RestHandlerException;
import org.apache.flink.runtime.rest.messages.EmptyResponseBody;
import org.apache.flink.runtime.rest.messages.JobIDPathParameter;
import org.apache.flink.runtime.rest.messages.JobMessageParameters;
import org.apache.flink.runtime.rest.messages.job.upgrade.VertexUpgradeHeaders;
import org.apache.flink.runtime.rest.messages.job.upgrade.VertexUpgradeRequestBody;
import org.apache.flink.runtime.webmonitor.RestfulGateway;
import org.apache.flink.runtime.webmonitor.retriever.GatewayRetriever;
import org.apache.flink.shaded.netty4.io.netty.handler.codec.http.HttpResponseStatus;
import org.apache.flink.util.ExceptionUtils;
import org.apache.flink.util.Preconditions;
import org.apache.flink.util.StringUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nonnull;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeoutException;

public class VertexUpgradeHandler extends AbstractRestHandler<RestfulGateway, VertexUpgradeRequestBody, EmptyResponseBody, JobMessageParameters> {

	protected final Logger LOG = LoggerFactory.getLogger(VertexUpgradeHandler.class);

	private final Executor executor;
	private final Configuration configuration;

	public VertexUpgradeHandler(GatewayRetriever<? extends RestfulGateway> leaderRetriever,
								Time timeout,
								Map<String, String> headers,
								Executor executor,
								Configuration configuration) {
		super(leaderRetriever, timeout, headers, VertexUpgradeHeaders.getInstance());
		this.executor = executor;
		this.configuration = configuration;
	}

	@Override
	protected CompletableFuture<EmptyResponseBody> handleRequest(@Nonnull HandlerRequest<VertexUpgradeRequestBody, JobMessageParameters> request, @Nonnull RestfulGateway gateway) throws RestHandlerException {
		final JobID jobID = request.getPathParameter(JobIDPathParameter.class);
		final VertexUpgradeRequestBody requestBody = request.getRequestBody();
		LOG.warn("Kwai upgrade hdfs files job {}, request body = {}", jobID, requestBody);
		Map<JobVertexID, Tuple2<Integer, Integer>> jobVertexSubtasksToUpgrade = parseSubTaskRange(requestBody.subTaskRange);
		CompletableFuture<Acknowledge> upgradeFuture = gateway.triggerUpgradeUserHdfsFiles(jobID, jobVertexSubtasksToUpgrade, requestBody.userHdfsFiles, timeout);
		return upgradeFuture.handle(
			(Acknowledge ack, Throwable throwable) -> {
				if (throwable != null) {
					Throwable error = ExceptionUtils.stripCompletionException(throwable);

					if (error instanceof TimeoutException) {
						throw new CompletionException(
							new RestHandlerException(
								"Job upgrade vertex timed out.",
								HttpResponseStatus.REQUEST_TIMEOUT, error));
					} else if (error instanceof FlinkJobNotFoundException) {
						throw new CompletionException(
							new RestHandlerException(
								"Job could not be found.",
								HttpResponseStatus.NOT_FOUND, error));
					} else {
						throw new CompletionException(
							new RestHandlerException(
								"Job upgrade vertex failed: " + error.getMessage(),
								HttpResponseStatus.INTERNAL_SERVER_ERROR, error));
					}
				} else {
					return EmptyResponseBody.getInstance();
				}
			});
	}

	public Map<JobVertexID, Tuple2<Integer, Integer>> parseSubTaskRange(String taskRange) {
		Map<JobVertexID, Tuple2<Integer, Integer>> jobVertexSubtasksToUpgrade = new HashMap<>();
		for (String kv: taskRange.split(",")) {
			String[] subtasks = kv.split(":");
			JobVertexID jobVertexID = JobVertexID.fromHexString(subtasks[0]);
			Tuple2<Integer, Integer> range = getRange(subtasks[1].trim());
			jobVertexSubtasksToUpgrade.put(jobVertexID, range);
		}
		return jobVertexSubtasksToUpgrade;
	}

	/**
	 * Transfer the str to integer range.
	 * @param rangeStr, such as [0-9], [0-10) or 0-9
	 * @return The integer range which include the start and not include the end.
	 */
	public Tuple2<Integer, Integer> getRange(String rangeStr) {
		if (StringUtils.isNullOrWhitespaceOnly(rangeStr)) {
			throw new IllegalArgumentException("The range is null or empty.");
		}

		rangeStr = rangeStr.trim();
		boolean includeStart = true;
		if (rangeStr.charAt(0) == '[' || rangeStr.charAt(0) == '(') {
			includeStart = rangeStr.charAt(0) == '[';
			rangeStr = rangeStr.substring(1);
		}

		int length = rangeStr.length();
		boolean includeEnd = true;
		if (rangeStr.charAt(length - 1) == ']' || rangeStr.charAt(length - 1) == ')') {
			includeEnd = rangeStr.charAt(length - 1) == ']';
			rangeStr = rangeStr.substring(0, length - 1);
		}

		String[] range = rangeStr.split("-");
		int start = includeStart ? Integer.parseInt(range[0].trim()) : Integer.parseInt(range[0].trim()) + 1;
		int end = includeEnd ? Integer.parseInt(range[1].trim()) : Integer.parseInt(range[1].trim()) - 1;

		Preconditions.checkArgument(start <= end, "The range start shouldn't be bigger than end.");
		return Tuple2.of(start, end + 1);
	}
}
