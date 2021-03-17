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

package org.apache.flink.runtime.rest.handler.dynamicconfig;

import org.apache.flink.api.common.time.Time;
import org.apache.flink.runtime.dispatcher.ReservedDynamicConfig;
import org.apache.flink.runtime.messages.Acknowledge;
import org.apache.flink.runtime.rest.handler.AbstractRestHandler;
import org.apache.flink.runtime.rest.handler.HandlerRequest;
import org.apache.flink.runtime.rest.handler.RestHandlerException;
import org.apache.flink.runtime.rest.handler.async.AbstractAsynchronousOperationHandlers;
import org.apache.flink.runtime.rest.handler.async.AsynchronousOperationInfo;
import org.apache.flink.runtime.rest.handler.async.OperationKey;
import org.apache.flink.runtime.rest.handler.util.HandlerRequestUtils;
import org.apache.flink.runtime.rest.messages.EmptyMessageParameters;
import org.apache.flink.runtime.rest.messages.EmptyRequestBody;
import org.apache.flink.runtime.rest.messages.MessageHeaders;
import org.apache.flink.runtime.rest.messages.TriggerId;
import org.apache.flink.runtime.rest.messages.TriggerIdPathParameter;
import org.apache.flink.runtime.rpc.RpcUtils;
import org.apache.flink.runtime.webmonitor.RestfulGateway;
import org.apache.flink.runtime.webmonitor.retriever.GatewayRetriever;
import org.apache.flink.util.SerializedThrowable;

import org.apache.flink.shaded.netty4.io.netty.handler.codec.http.HttpResponseStatus;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nonnull;

import java.util.Map;
import java.util.concurrent.CompletableFuture;

import static org.apache.flink.configuration.ConfigConstants.DEFAULT_DYNAMIC_CONF_PREFIX;

/**
 * Unified entryPoint for dynamic config.
 */
public class DynamicConfigHandlers extends AbstractAsynchronousOperationHandlers<OperationKey, Acknowledge> {

	private static final Logger LOG = LoggerFactory.getLogger(DynamicConfigHandlers.class);

	private static final int MAX_KEY_SIZE = 30;

	/**
	 * @param operationCacheCloseTimeout CompletedOperationCache Asynchronous close via configurable timeout in seconds.
	 */
	public DynamicConfigHandlers(final long operationCacheCloseTimeout) {
		super(operationCacheCloseTimeout);
	}

	/**
	 * Trigger dynamic config.
	 */
	public class DynamicConfigTriggerHandler extends TriggerHandler<RestfulGateway, EmptyRequestBody, DynamicConfigMessageParameters> {
		public DynamicConfigTriggerHandler(GatewayRetriever<? extends RestfulGateway> leaderRetriever, Time timeout, Map<String, String> responseHeaders) {
			super(leaderRetriever, timeout, responseHeaders, DynamicConfigTriggerHeaders.getInstance());
		}

		@Override
		protected CompletableFuture<Acknowledge> triggerOperation(HandlerRequest<EmptyRequestBody,
			DynamicConfigMessageParameters> request, RestfulGateway gateway) throws RestHandlerException {
			// Based on key, scopeId may be jobId, taskManagerId and so on.
			final String scopeId = HandlerRequestUtils.getQueryParameter(request, ScopeIdMessageQueryParameter.class);
			final String key = HandlerRequestUtils.getQueryParameter(request, KeyMessageQueryParameter.class);
			final String value = HandlerRequestUtils.getQueryParameter(request, ValueMessageQueryParameter.class);
			check(scopeId, key, value);

			LOG.info("Dynamic config received key {}, value {}, scopeId {}", key, value, scopeId);
			return gateway.triggerDynamicConfig(scopeId, key, value, RpcUtils.INF_TIMEOUT);
		}

		private void check(String scopeId, String key, String value) throws RestHandlerException {
			if (key == null || ReservedDynamicConfig.get(key) == null
								&& !key.startsWith(DEFAULT_DYNAMIC_CONF_PREFIX)) {
				throw new RestHandlerException("Unsupported dynamic key " + key + ". The key should be started with " +
					DEFAULT_DYNAMIC_CONF_PREFIX + " or reserved.", HttpResponseStatus.BAD_REQUEST);
			} else if (key.length() > MAX_KEY_SIZE || value != null && value.length() > MAX_KEY_SIZE) {
				throw new RestHandlerException("key length " + key.length() +
					" or value length " + value.length() + "is bigger than permitted " + MAX_KEY_SIZE, HttpResponseStatus.BAD_REQUEST);
			}

			if (ReservedDynamicConfig.get(key) != null) {
				switch (ReservedDynamicConfig.get(key)) {
					case JOB_SOURCE_LIMIT_RATE:
						try {
							Double.parseDouble(value);
						} catch (NumberFormatException e) {
							throw new RestHandlerException("jobSourceLimitRate's value type must be double",
								HttpResponseStatus.BAD_REQUEST);
						}
						break;
				}
			}
		}

		@Override
		protected OperationKey createOperationKey(HandlerRequest<EmptyRequestBody,
			DynamicConfigMessageParameters> request) {
			// TODO support query single key.
			return new OperationKey(new TriggerId());
		}
	}

	/**
	 * Query dynamic config.
	 */
	public class DynamicConfigInfoHandler
		extends AbstractRestHandler<RestfulGateway, EmptyRequestBody, DynamicConfigInfo, EmptyMessageParameters> {
		public DynamicConfigInfoHandler(GatewayRetriever<? extends RestfulGateway> leaderRetriever,
										Time timeout,
										Map<String, String> responseHeaders,
										MessageHeaders<EmptyRequestBody, DynamicConfigInfo, EmptyMessageParameters> messageHeaders) {
			super(leaderRetriever, timeout, responseHeaders, messageHeaders);
		}

		@Override
		protected CompletableFuture<DynamicConfigInfo> handleRequest(
			@Nonnull HandlerRequest<EmptyRequestBody, EmptyMessageParameters> request,
			@Nonnull RestfulGateway gateway) throws RestHandlerException {
			return CompletableFuture.completedFuture(DynamicConfigInfo.from(gateway.getDynamicConfig(RpcUtils.INF_TIMEOUT)));
		}
	}

	/**
	 * Handler which reports the status of the dynamic config.
	 */
	public class DynamicConfigStatusHandler extends StatusHandler<RestfulGateway, AsynchronousOperationInfo, DynamicConfigStatusMessageParameters> {

		public DynamicConfigStatusHandler(
			GatewayRetriever<? extends RestfulGateway> leaderRetriever,
			Time timeout,
			Map<String, String> responseHeaders) {
			super(
				leaderRetriever,
				timeout,
				responseHeaders,
				DynamicConfigStatusHeaders.getInstance());
		}

		@Override
		protected OperationKey getOperationKey(HandlerRequest<EmptyRequestBody, DynamicConfigStatusMessageParameters> request) {
			final TriggerId triggerId = request.getPathParameter(TriggerIdPathParameter.class);
			return new OperationKey(triggerId);
		}

		@Override
		protected AsynchronousOperationInfo exceptionalOperationResultResponse(Throwable throwable) {
			return AsynchronousOperationInfo.completeExceptional(new SerializedThrowable(throwable));
		}

		@Override
		protected AsynchronousOperationInfo operationResultResponse(Acknowledge operationResult) {
			return AsynchronousOperationInfo.complete();
		}
	}
}
