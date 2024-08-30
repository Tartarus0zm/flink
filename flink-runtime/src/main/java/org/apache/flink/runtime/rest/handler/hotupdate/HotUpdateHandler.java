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

package org.apache.flink.runtime.rest.handler.hotupdate;

import org.apache.flink.api.common.time.Time;
import org.apache.flink.runtime.rest.handler.AbstractRestHandler;
import org.apache.flink.runtime.rest.handler.HandlerRequest;
import org.apache.flink.runtime.rest.handler.RestHandlerException;
import org.apache.flink.runtime.rest.handler.util.HandlerRequestUtils;
import org.apache.flink.runtime.rest.messages.EmptyRequestBody;
import org.apache.flink.runtime.rest.messages.MessageHeaders;
import org.apache.flink.runtime.rest.messages.hotupdate.HotUpdateMessageParameters;
import org.apache.flink.runtime.rest.messages.hotupdate.HotUpdateResponseBody;
import org.apache.flink.runtime.rest.messages.hotupdate.KeyMessageQueryParameter;
import org.apache.flink.runtime.rest.messages.hotupdate.ScopeIdMessageQueryParameter;
import org.apache.flink.runtime.rest.messages.hotupdate.ValueMessageQueryParameter;
import org.apache.flink.runtime.webmonitor.RestfulGateway;
import org.apache.flink.runtime.webmonitor.retriever.GatewayRetriever;

import org.apache.flink.shaded.netty4.io.netty.handler.codec.http.HttpResponseStatus;

import org.apache.commons.lang3.EnumUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nonnull;

import java.util.Map;
import java.util.concurrent.CompletableFuture;

import static org.apache.flink.runtime.rest.handler.hotupdate.HotUpdateType.DEFAULT_DYNAMIC_CONF_PREFIX;

/** Unified hot update operation handler. See {@link HotUpdateType} for supported operations. */
public class HotUpdateHandler
        extends AbstractRestHandler<
                RestfulGateway,
                EmptyRequestBody,
                HotUpdateResponseBody,
                HotUpdateMessageParameters> {
    private static final Logger LOG = LoggerFactory.getLogger(HotUpdateHandler.class);
    private static final int MAX_KEY_LEN = 100;

    public HotUpdateHandler(
            GatewayRetriever<? extends RestfulGateway> leaderRetriever,
            Time timeout,
            Map<String, String> responseHeaders,
            MessageHeaders<EmptyRequestBody, HotUpdateResponseBody, HotUpdateMessageParameters>
                    messageHeaders) {
        super(leaderRetriever, timeout, responseHeaders, messageHeaders);
    }

    @Override
    protected CompletableFuture<HotUpdateResponseBody> handleRequest(
            @Nonnull HandlerRequest<EmptyRequestBody> request, @Nonnull RestfulGateway gateway)
            throws RestHandlerException {
        final String scopeId =
                HandlerRequestUtils.getQueryParameter(request, ScopeIdMessageQueryParameter.class);
        final String key =
                HandlerRequestUtils.getQueryParameter(request, KeyMessageQueryParameter.class);
        final String value =
                HandlerRequestUtils.getQueryParameter(request, ValueMessageQueryParameter.class);
        sanityCheck(scopeId, key, value);
        LOG.info("Trigger hot update with scopeId {} key {} and value {}", scopeId, key, value);
        return gateway.hotUpdateConfig(scopeId, key, value, timeout)
                .thenApply(
                        ack ->
                                new HotUpdateResponseBody(
                                        "Query all dynamic configs by restful url /dynamicConfig"));
    }

    private void sanityCheck(String scopeId, String key, String value) throws RestHandlerException {
        if (!HotUpdateType.isUserConfig(key)
                && EnumUtils.getEnum(HotUpdateType.class, key) != null) {
            throw new RestHandlerException(
                    "Unsupported dynamic key "
                            + key
                            + ". The key should be started with "
                            + DEFAULT_DYNAMIC_CONF_PREFIX
                            + " or reserved.",
                    HttpResponseStatus.BAD_REQUEST);
        } else if (key.length() > MAX_KEY_LEN || value != null && value.length() > MAX_KEY_LEN) {
            throw new RestHandlerException(
                    "key length "
                            + key.length()
                            + " or value length "
                            + value.length()
                            + "is bigger than permitted "
                            + MAX_KEY_LEN,
                    HttpResponseStatus.BAD_REQUEST);
        }
    }
}
