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

import org.apache.flink.runtime.rest.HttpMethodWrapper;
import org.apache.flink.runtime.rest.messages.EmptyRequestBody;
import org.apache.flink.runtime.rest.messages.ErrorResponseBody;
import org.apache.flink.runtime.rest.messages.JobIDPathParameter;
import org.apache.flink.runtime.rest.messages.MessageHeaders;

import org.apache.flink.shaded.netty4.io.netty.handler.codec.http.HttpResponseStatus;

/**
 * Message headers for configuring the checkpoint timeout configuration operation.
 */
public class CheckpointTimeoutConfigHeaders implements MessageHeaders<EmptyRequestBody, ErrorResponseBody, CheckpointTimeoutConfigMessageParameters> {

	private static final CheckpointTimeoutConfigHeaders INSTANCE = new CheckpointTimeoutConfigHeaders();

	private static final String URL = String.format(
		"/jobs/:%s/checkpoints/timeout",
		JobIDPathParameter.KEY);

	public static CheckpointTimeoutConfigHeaders getInstance() {
		return INSTANCE;
	}

	@Override
	public Class<ErrorResponseBody> getResponseClass() {
		return ErrorResponseBody.class;
	}

	@Override
	public HttpResponseStatus getResponseStatusCode() {
		return HttpResponseStatus.OK;
	}

	@Override
	public String getDescription() {
		return "dynamic config checkpoint timeout";
	}

	@Override
	public Class<EmptyRequestBody> getRequestClass() {
		return EmptyRequestBody.class;
	}

	@Override
	public CheckpointTimeoutConfigMessageParameters getUnresolvedMessageParameters() {
		return new CheckpointTimeoutConfigMessageParameters();
	}

	@Override
	public HttpMethodWrapper getHttpMethod() {
		return HttpMethodWrapper.PATCH;
	}

	@Override
	public String getTargetRestEndpointURL() {
		return URL;
	}
}
