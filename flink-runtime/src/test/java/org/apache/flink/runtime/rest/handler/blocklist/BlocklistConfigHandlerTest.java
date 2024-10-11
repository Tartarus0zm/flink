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

import org.apache.flink.configuration.BlocklistOptions;
import org.apache.flink.runtime.blocklist.BlocklistContext;
import org.apache.flink.runtime.clusterframework.types.ResourceID;
import org.apache.flink.runtime.dispatcher.DispatcherGateway;
import org.apache.flink.runtime.rest.handler.HandlerRequest;
import org.apache.flink.runtime.rest.messages.EmptyMessageParameters;
import org.apache.flink.runtime.rest.messages.blocklist.BlocklistHeaders;
import org.apache.flink.runtime.rest.messages.blocklist.BlocklistRequestBody;
import org.apache.flink.runtime.rest.messages.blocklist.BlocklistResponseBody;
import org.apache.flink.runtime.rpc.RpcUtils;
import org.apache.flink.runtime.webmonitor.TestingDispatcherGateway;

import org.junit.jupiter.api.Test;

import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.CompletableFuture;

import static org.assertj.core.api.Assertions.assertThat;

/** Tests of the {@link BlocklistConfigHandler}. */
class BlocklistConfigHandlerTest {
    private final String nodeId = "node1";
    private final ResourceID resourceID1 = new ResourceID("resourceId1", "meta1");
    private final ResourceID resourceID2 = new ResourceID("resourceId2", "meta2");

    @Test
    void testOperationSuccess() throws Exception {
        DispatcherGateway mockGateway = TestingDispatcherGateway.newBuilder().build();

        BlocklistConfigHandler handler =
                new BlocklistConfigHandler(
                        () -> CompletableFuture.completedFuture(mockGateway),
                        RpcUtils.INF_TIMEOUT,
                        Collections.emptyMap(),
                        BlocklistHeaders.getInstance(),
                        BlocklistOptions.BLOCKLIST_RESOURCE_TIMEOUT_DURATION.defaultValue());

        Map<String, BlocklistContext.BlockedType> blockedNodeMap = new HashMap<>();
        blockedNodeMap.put(nodeId, BlocklistContext.BlockedType.FORBID_REQUEST);

        Map<ResourceID, BlocklistContext.BlockedType> blockedTaskManagerMap = new HashMap<>();
        blockedTaskManagerMap.put(resourceID1, BlocklistContext.BlockedType.PENDING);
        blockedTaskManagerMap.put(resourceID2, BlocklistContext.BlockedType.EVICT);

        BlocklistRequestBody request =
                new BlocklistRequestBody(blockedNodeMap, blockedTaskManagerMap);

        CompletableFuture<BlocklistResponseBody> blocklistFuture =
                handler.handleRequest(
                        HandlerRequest.create(
                                request,
                                EmptyMessageParameters.getInstance(),
                                Collections.emptyList()),
                        mockGateway);

        assertThat(blocklistFuture).isCompleted();
        assertThat(blocklistFuture.get().getSuccess()).isEqualTo(true);
        assertThat(blocklistFuture.get().getMessage()).isEqualTo("Action processed successfully.");
    }
}
