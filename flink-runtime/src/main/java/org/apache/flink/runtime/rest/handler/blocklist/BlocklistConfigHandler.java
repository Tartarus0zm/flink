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

package org.apache.flink.runtime.rest.handler.blocklist;

import org.apache.flink.api.common.time.Time;
import org.apache.flink.runtime.blocklist.BlocklistContext;
import org.apache.flink.runtime.clusterframework.types.ResourceID;
import org.apache.flink.runtime.rest.handler.AbstractRestHandler;
import org.apache.flink.runtime.rest.handler.HandlerRequest;
import org.apache.flink.runtime.rest.handler.RestHandlerException;
import org.apache.flink.runtime.rest.messages.EmptyMessageParameters;
import org.apache.flink.runtime.rest.messages.MessageHeaders;
import org.apache.flink.runtime.rest.messages.blocklist.BlocklistRequestBody;
import org.apache.flink.runtime.rest.messages.blocklist.BlocklistResponseBody;
import org.apache.flink.runtime.webmonitor.RestfulGateway;
import org.apache.flink.runtime.webmonitor.retriever.GatewayRetriever;
import org.apache.flink.util.ExceptionUtils;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nonnull;

import java.time.Duration;
import java.util.Map;
import java.util.concurrent.CompletableFuture;

/** Handler to add the node or taskManager to the blocklist. */
public class BlocklistConfigHandler
        extends AbstractRestHandler<
                RestfulGateway,
                BlocklistRequestBody,
                BlocklistResponseBody,
                EmptyMessageParameters> {
    private static final Logger LOG = LoggerFactory.getLogger(BlocklistConfigHandler.class);

    private final Duration blockedDuration;

    public BlocklistConfigHandler(
            GatewayRetriever<? extends RestfulGateway> leaderRetriever,
            Time timeout,
            Map<String, String> responseHeaders,
            MessageHeaders<BlocklistRequestBody, BlocklistResponseBody, EmptyMessageParameters>
                    messageHeaders,
            Duration blockedDuration) {
        super(leaderRetriever, timeout, responseHeaders, messageHeaders);
        this.blockedDuration = blockedDuration;
    }

    @Override
    public CompletableFuture<BlocklistResponseBody> handleRequest(
            @Nonnull HandlerRequest<BlocklistRequestBody> request, @Nonnull RestfulGateway gateway)
            throws RestHandlerException {
        BlocklistRequestBody requestBody = request.getRequestBody();
        Map<String, BlocklistContext.BlockedType> blockNodeMap = requestBody.getBlockNodeMap();
        Map<ResourceID, BlocklistContext.BlockedType> blockedTaskManagerMap =
                requestBody.getBlockedTaskManagerMap();
        LOG.info(
                "Received blocklist request: {}, blockNodeMap: {}, blockedTaskManagerMap: {}",
                requestBody,
                blockNodeMap,
                blockedTaskManagerMap);

        return gateway.addBlocklistConfig(
                        blockNodeMap,
                        blockedTaskManagerMap,
                        "Blocked by REST API externally.",
                        System.currentTimeMillis() + blockedDuration.toMillis())
                .handle(
                        (ack, cause) -> {
                            if (cause != null) {
                                LOG.info("Add the node or taskmanager to the blocklist failed.");
                                return new BlocklistResponseBody(
                                        false, ExceptionUtils.stringifyException(cause));
                            }
                            return new BlocklistResponseBody(
                                    true, "Action processed successfully.");
                        });
    }
}
